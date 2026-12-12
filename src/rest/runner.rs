//! Execução de jobs e persistência do registro.
//!
//! Jobs com `kind = "ndjson"` são executados pelo `StreamRuntime` sobre um arquivo NDJSON do diretório de
//! dados (`stream-engine serve --data-dir`). Labels do job: `input` (obrigatório), `output` (padrão
//! `job-<id>.out.jsonl`), `window_ms` (padrão 1000) e `agg` (`count|sum|min|max|avg`, padrão `sum`).
//! Nomes de arquivo são validados: nenhum job lê ou escreve fora de `data_dir`.
//!
//! Execução sequencial: um worker processa um job por vez. O estado é gravado em `jobs.json` a cada
//! mudança (submit, cancel, transição). Jobs `queued` ou `running` ao reiniciar são restaurados como `failed`.
//! Jobs `ndjson` sem `--data-dir` não têm worker: ficam em `queued`.
//!
//! Cancelamento: um job `running` recebe a flag de cancelamento; a fonte para de produzir registros, o
//! pipeline termina e o estado final permanece `cancelled` (a transição para `succeeded` é recusada).

use std::collections::{BTreeMap, HashMap};
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{mpsc, Arc, Mutex};
use std::thread;

use serde_json::Value;

use crate::offset::OffsetStore;
use crate::operator::AggregateFn;
use crate::pipeline::{RuntimeConfig, StreamRuntime};
use crate::rest::jobs::{InMemoryJobRegistry, Job, JobRegistry, JobSpec, JobState, RegistryError};
use crate::sink::FileSink;
use crate::source::{FileSource, Source};
use crate::types::StreamElement;

/// Tipo de job executado pelo runner.
pub const JOB_KIND_NDJSON: &str = "ndjson";
const JOBS_FILE: &str = "jobs.json";

/// Aceita somente nomes simples: sem separadores, sem `..`, sem ponto inicial, sem `:`, até 128 caracteres.
pub fn safe_file_name(name: &str) -> Result<&str, String> {
    let bad = name.is_empty()
        || name.len() > 128
        || name.starts_with('.')
        || name.contains("..")
        || name.chars().any(|c| matches!(c, '/' | '\\' | '\0' | ':'));
    if bad {
        Err(format!("nome de arquivo inválido: {name:?}"))
    } else {
        Ok(name)
    }
}

/// Fonte que para (fim de stream) assim que a flag de cancelamento é ativada.
struct CancellableSource<S> {
    inner: S,
    cancel: Arc<AtomicBool>,
}

impl<S: Source<String, String>> Source<String, String> for CancellableSource<S> {
    fn next_element(&mut self) -> crate::error::Result<Option<StreamElement<String, String>>> {
        if self.cancel.load(Ordering::SeqCst) {
            return Ok(None);
        }
        self.inner.next_element()
    }

    fn name(&self) -> &str {
        self.inner.name()
    }
}

type RunningMap = Arc<Mutex<HashMap<u64, Arc<AtomicBool>>>>;

/// Registro com persistência em `jobs.json` e execução de jobs `ndjson` por um worker sequencial.
pub struct PersistentJobRegistry {
    inner: Arc<InMemoryJobRegistry>,
    data_dir: PathBuf,
    queue: Mutex<mpsc::Sender<Job>>,
    running: RunningMap,
}

impl PersistentJobRegistry {
    /// Inicia o worker de execução sobre `inner`, gravando o estado em `data_dir`.
    pub fn open(inner: Arc<InMemoryJobRegistry>, data_dir: PathBuf) -> io::Result<Self> {
        let (tx, rx) = mpsc::channel::<Job>();
        let running: RunningMap = Arc::new(Mutex::new(HashMap::new()));
        let worker_inner = Arc::clone(&inner);
        let worker_dir = data_dir.clone();
        let worker_running = Arc::clone(&running);
        thread::Builder::new()
            .name("stream-engine-jobs".into())
            .spawn(move || {
                for job in rx {
                    run_one(worker_inner.as_ref(), &worker_dir, job, &worker_running);
                }
            })?;
        Ok(Self {
            inner,
            data_dir,
            queue: Mutex::new(tx),
            running,
        })
    }

    fn persist(&self) {
        if let Err(e) = save_jobs(self.inner.as_ref(), &self.data_dir) {
            eprintln!("falha ao gravar {JOBS_FILE}: {e}");
        }
    }
}

impl JobRegistry for PersistentJobRegistry {
    fn submit(&self, spec: JobSpec) -> Result<Job, RegistryError> {
        let ndjson = spec.kind == JOB_KIND_NDJSON;
        let job = self.inner.submit(spec)?;
        self.persist();
        if ndjson {
            let sent = self
                .queue
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .send(job.clone());
            if sent.is_err() {
                let _ = self.inner.transition(job.id, JobState::Failed);
                self.persist();
            }
        }
        Ok(job)
    }

    fn get(&self, id: u64) -> Option<Job> {
        self.inner.get(id)
    }

    fn list(&self) -> Vec<Job> {
        self.inner.list()
    }

    fn cancel(&self, id: u64) -> Result<Job, RegistryError> {
        let job = self.inner.cancel(id)?;
        if let Some(flag) = self
            .running
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&id)
        {
            flag.store(true, Ordering::SeqCst);
        }
        self.persist();
        Ok(job)
    }

    fn transition(&self, id: u64, to: JobState) -> Result<Job, RegistryError> {
        let job = self.inner.transition(id, to)?;
        self.persist();
        Ok(job)
    }
}

/// Executa um job: registra a flag de cancelamento, marca `running`, roda o pipeline e marca o estado final.
fn run_one(registry: &dyn JobRegistry, data_dir: &Path, job: Job, running: &RunningMap) {
    let cancel = Arc::new(AtomicBool::new(false));
    running
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .insert(job.id, Arc::clone(&cancel));
    let outcome = if registry.transition(job.id, JobState::Running).is_err() {
        None // cancelado antes de iniciar
    } else {
        Some(execute_job(data_dir, &job, cancel))
    };
    running
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .remove(&job.id);
    if let Some(result) = outcome {
        let final_state = match result {
            Ok(()) => JobState::Succeeded,
            Err(msg) => {
                eprintln!("job {} falhou: {msg}", job.id);
                JobState::Failed
            }
        };
        // Se o job foi cancelado durante a execução, a transição é recusada e o estado `cancelled` permanece.
        let _ = registry.transition(job.id, final_state);
    }
    if let Err(e) = save_jobs(registry, data_dir) {
        eprintln!("falha ao gravar {JOBS_FILE}: {e}");
    }
}

fn execute_job(data_dir: &Path, job: &Job, cancel: Arc<AtomicBool>) -> Result<(), String> {
    let input_name = job.labels.get("input").ok_or("label 'input' é obrigatória")?;
    let output_name = job
        .labels
        .get("output")
        .cloned()
        .unwrap_or_else(|| format!("job-{}.out.jsonl", job.id));
    let input = data_dir.join(safe_file_name(input_name)?);
    let output = data_dir.join(safe_file_name(&output_name)?);
    let window_ms = match job.labels.get("window_ms") {
        Some(v) => v
            .parse::<i64>()
            .map_err(|_| format!("window_ms inválido: {v}"))?,
        None => 1000,
    };
    if window_ms <= 0 {
        return Err("window_ms deve ser > 0".into());
    }
    let agg = match job.labels.get("agg").map(String::as_str).unwrap_or("sum") {
        "count" => AggregateFn::Count,
        "sum" => AggregateFn::Sum,
        "min" => AggregateFn::Min,
        "max" => AggregateFn::Max,
        "avg" => AggregateFn::Avg,
        other => return Err(format!("agg inválido: {other}")),
    };
    let offsets = OffsetStore::open(data_dir.join(format!("job-{}.offsets.json", job.id)))
        .map_err(|e| e.to_string())?;
    let config = RuntimeConfig {
        window_ms,
        agg,
        ..RuntimeConfig::default()
    };
    let mut runtime = StreamRuntime::new(config, offsets);
    let source_offsets = runtime.offsets.clone();
    let mut source = CancellableSource {
        inner: FileSource::open(&input, &source_offsets).map_err(|e| e.to_string())?,
        cancel,
    };
    let mut sink = FileSink::create(&output).map_err(|e| e.to_string())?;
    runtime
        .execute(&mut source, &mut sink)
        .map_err(|e| e.to_string())?;
    Ok(())
}

/// Grava o estado de todos os jobs em `data_dir/jobs.json` (escrita atômica por renomeação).
pub fn save_jobs(registry: &dyn JobRegistry, data_dir: &Path) -> io::Result<()> {
    let doc = Value::Array(registry.list().iter().map(Job::to_json).collect());
    let tmp = data_dir.join("jobs.json.tmp");
    std::fs::write(&tmp, serde_json::to_vec_pretty(&doc)?)?;
    std::fs::rename(&tmp, data_dir.join(JOBS_FILE))
}

/// Restaura jobs de `data_dir/jobs.json`. Jobs não terminais viram `failed` (interrompidos pelo reinício).
/// Devolve quantos jobs foram restaurados. Sem arquivo, não faz nada.
pub fn restore_jobs(registry: &InMemoryJobRegistry, data_dir: &Path) -> io::Result<usize> {
    let path = data_dir.join(JOBS_FILE);
    if !path.exists() {
        return Ok(0);
    }
    let doc: Value = serde_json::from_slice(&std::fs::read(&path)?)?;
    let items = doc
        .as_array()
        .ok_or_else(|| invalid("jobs.json deve conter um array"))?;
    let mut jobs = Vec::with_capacity(items.len());
    for item in items {
        let id = item
            .get("id")
            .and_then(Value::as_u64)
            .ok_or_else(|| invalid("job sem id válido"))?;
        let labels: BTreeMap<String, String> = item
            .get("labels")
            .and_then(Value::as_object)
            .map(|m| {
                m.iter()
                    .filter_map(|(k, v)| v.as_str().map(|s| (k.clone(), s.to_string())))
                    .collect()
            })
            .unwrap_or_default();
        let stored = item
            .get("state")
            .and_then(Value::as_str)
            .and_then(JobState::parse)
            .ok_or_else(|| invalid("estado de job inválido"))?;
        let state = if stored.is_terminal() {
            stored
        } else {
            JobState::Failed
        };
        jobs.push(Job {
            id,
            name: str_field(item, "name")?,
            kind: str_field(item, "kind")?,
            labels,
            state,
        });
    }
    let count = jobs.len();
    registry.restore(jobs);
    Ok(count)
}

fn invalid(msg: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, msg.to_string())
}

fn str_field(v: &Value, key: &str) -> io::Result<String> {
    v.get(key)
        .and_then(Value::as_str)
        .map(str::to_string)
        .ok_or_else(|| invalid("campo obrigatório ausente em job"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_path_traversal_and_separators() {
        for bad in ["", "../x", "a/b", "a\\b", ".oculto", "c:x", "x\0y"] {
            assert!(safe_file_name(bad).is_err(), "{bad:?} deveria ser recusado");
        }
        assert!(safe_file_name("vendas-2026.jsonl").is_ok());
    }

    #[test]
    fn restore_marks_interrupted_jobs_as_failed() {
        let dir = std::env::temp_dir().join(format!("se-jobs-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(
            dir.join(JOBS_FILE),
            r#"[{"id":1,"name":"a","kind":"ndjson","labels":{"input":"x.jsonl"},"state":"running"},
               {"id":2,"name":"b","kind":"ndjson","labels":{},"state":"succeeded"}]"#,
        )
        .unwrap();
        let reg = InMemoryJobRegistry::default();
        assert_eq!(restore_jobs(&reg, &dir).unwrap(), 2);
        assert_eq!(reg.get(1).unwrap().state, JobState::Failed);
        assert_eq!(reg.get(2).unwrap().state, JobState::Succeeded);
        std::fs::remove_dir_all(&dir).ok();
    }

    /// Fonte que falha se for consultada: o wrapper cancelado não pode chegar até ela.
    struct PanicSource;

    impl Source<String, String> for PanicSource {
        fn next_element(&mut self) -> crate::error::Result<Option<StreamElement<String, String>>> {
            panic!("a fonte não deveria ser consultada após o cancelamento");
        }

        fn name(&self) -> &str {
            "panic"
        }
    }

    #[test]
    fn cancelled_source_stops_without_reading_inner() {
        let mut src = CancellableSource {
            inner: PanicSource,
            cancel: Arc::new(AtomicBool::new(true)),
        };
        assert!(src.next_element().unwrap().is_none());
    }
}
