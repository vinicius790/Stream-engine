//! Registro de jobs: trait [`JobRegistry`] e implementação em memória limitada.
//!
//! Nenhum relógio é lido aqui: a ordem dos jobs é dada pelo identificador monotônico.

use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::fmt;
use std::sync::{Mutex, MutexGuard};
use thiserror::Error;

/// Tamanho máximo do nome de um job (em bytes).
pub const MAX_NAME_LEN: usize = 128;
/// Tamanho máximo do tipo de um job (em bytes).
pub const MAX_KIND_LEN: usize = 64;
/// Máximo de rótulos por job.
pub const MAX_LABELS: usize = 16;
/// Tamanho máximo de chave ou valor de rótulo (em bytes).
pub const MAX_LABEL_LEN: usize = 128;

/// Erro do registro de jobs.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum RegistryError {
    /// Job inexistente.
    #[error("job {0} não encontrado")]
    NotFound(u64),
    /// Registro cheio (capacidade máxima atingida).
    #[error("registro cheio (máximo de {0} jobs)")]
    Full(usize),
    /// Especificação de job inválida.
    #[error("especificação inválida: {0}")]
    InvalidSpec(String),
    /// Transição de estado não permitida.
    #[error("job {id}: transição inválida de {from} para {to}")]
    InvalidTransition {
        /// Identificador do job.
        id: u64,
        /// Estado atual.
        from: JobState,
        /// Estado pedido.
        to: JobState,
    },
}

impl RegistryError {
    /// Status HTTP adequado para o erro.
    pub fn status(&self) -> u16 {
        match self {
            RegistryError::NotFound(_) => 404,
            RegistryError::Full(_) => 503,
            RegistryError::InvalidSpec(_) => 400,
            RegistryError::InvalidTransition { .. } => 409,
        }
    }
}

/// Estado do ciclo de vida de um job.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum JobState {
    /// Aguardando execução.
    Queued,
    /// Em execução.
    Running,
    /// Concluído com sucesso.
    Succeeded,
    /// Concluído com falha.
    Failed,
    /// Cancelado.
    Cancelled,
}

impl JobState {
    /// Todos os estados, em ordem estável.
    pub const ALL: [JobState; 5] = [
        JobState::Queued,
        JobState::Running,
        JobState::Succeeded,
        JobState::Failed,
        JobState::Cancelled,
    ];

    /// Nome textual em minúsculas.
    pub fn as_str(&self) -> &'static str {
        match self {
            JobState::Queued => "queued",
            JobState::Running => "running",
            JobState::Succeeded => "succeeded",
            JobState::Failed => "failed",
            JobState::Cancelled => "cancelled",
        }
    }

    /// Interpreta o nome textual.
    pub fn parse(s: &str) -> Option<JobState> {
        JobState::ALL.into_iter().find(|st| st.as_str() == s)
    }

    /// `true` para estados finais.
    pub fn is_terminal(&self) -> bool {
        matches!(
            self,
            JobState::Succeeded | JobState::Failed | JobState::Cancelled
        )
    }

    /// `true` se a transição `self -> to` é permitida.
    pub fn can_transition_to(&self, to: JobState) -> bool {
        matches!(
            (self, to),
            (JobState::Queued, JobState::Running)
                | (JobState::Queued, JobState::Cancelled)
                | (JobState::Queued, JobState::Failed)
                | (JobState::Running, JobState::Succeeded)
                | (JobState::Running, JobState::Failed)
                | (JobState::Running, JobState::Cancelled)
        )
    }
}

impl fmt::Display for JobState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Especificação de um job a ser submetido.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct JobSpec {
    /// Nome legível.
    pub name: String,
    /// Tipo do job (ex.: `"pipeline"`).
    pub kind: String,
    /// Rótulos livres.
    pub labels: BTreeMap<String, String>,
}

fn has_control(s: &str) -> bool {
    s.chars().any(|c| c.is_control())
}

impl JobSpec {
    /// Valida tamanhos e caracteres.
    pub fn validate(&self) -> Result<(), RegistryError> {
        let bad = |m: &str| Err(RegistryError::InvalidSpec(m.to_string()));
        if self.name.trim().is_empty() || self.name.len() > MAX_NAME_LEN || has_control(&self.name)
        {
            return bad("name deve ter 1..=128 bytes sem caracteres de controle");
        }
        if self.kind.trim().is_empty() || self.kind.len() > MAX_KIND_LEN || has_control(&self.kind)
        {
            return bad("kind deve ter 1..=64 bytes sem caracteres de controle");
        }
        if self.labels.len() > MAX_LABELS {
            return bad("labels demais (máximo 16)");
        }
        for (k, v) in &self.labels {
            let invalid = k.is_empty()
                || k.len() > MAX_LABEL_LEN
                || v.len() > MAX_LABEL_LEN
                || has_control(k)
                || has_control(v);
            if invalid {
                return bad("label inválido");
            }
        }
        Ok(())
    }

    /// Constrói e valida uma especificação a partir de JSON
    /// `{"name": str, "kind"?: str, "labels"?: {str: str}}`.
    pub fn from_json(v: &Value) -> Result<JobSpec, RegistryError> {
        let bad = |m: &str| RegistryError::InvalidSpec(m.to_string());
        let obj = v
            .as_object()
            .ok_or_else(|| bad("corpo deve ser um objeto"))?;
        let name = obj
            .get("name")
            .and_then(|x| x.as_str())
            .ok_or_else(|| bad("name é obrigatório e deve ser texto"))?
            .to_string();
        let kind = match obj.get("kind") {
            None => "generic".to_string(),
            Some(k) => k
                .as_str()
                .ok_or_else(|| bad("kind deve ser texto"))?
                .to_string(),
        };
        let mut labels = BTreeMap::new();
        if let Some(l) = obj.get("labels") {
            let lo = l.as_object().ok_or_else(|| bad("labels deve ser objeto"))?;
            for (k, val) in lo.iter() {
                let s = val
                    .as_str()
                    .ok_or_else(|| bad("valores de labels devem ser texto"))?;
                labels.insert(k.to_string(), s.to_string());
            }
        }
        let spec = JobSpec { name, kind, labels };
        spec.validate()?;
        Ok(spec)
    }
}

/// Job registrado.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Job {
    /// Identificador único e crescente (começa em 1).
    pub id: u64,
    /// Nome.
    pub name: String,
    /// Tipo.
    pub kind: String,
    /// Rótulos.
    pub labels: BTreeMap<String, String>,
    /// Estado atual.
    pub state: JobState,
}

impl Job {
    /// Representação JSON do job.
    pub fn to_json(&self) -> Value {
        json!({
            "id": self.id,
            "name": self.name,
            "kind": self.kind,
            "labels": self.labels,
            "state": self.state.as_str(),
        })
    }
}

/// Abstração do registro de jobs usado pelos endpoints.
pub trait JobRegistry: Send + Sync {
    /// Registra um job novo no estado `Queued`.
    fn submit(&self, spec: JobSpec) -> Result<Job, RegistryError>;
    /// Busca um job por id.
    fn get(&self, id: u64) -> Option<Job>;
    /// Lista todos os jobs em ordem crescente de id.
    fn list(&self) -> Vec<Job>;
    /// Cancela um job (idempotente se já cancelado; `InvalidTransition` se já concluído).
    fn cancel(&self, id: u64) -> Result<Job, RegistryError>;
    /// Move o job para `to`, validando a transição.
    fn transition(&self, id: u64, to: JobState) -> Result<Job, RegistryError>;
    /// Contagem de jobs por estado (todos os estados presentes, inclusive zeros).
    fn counts(&self) -> BTreeMap<JobState, u64> {
        let mut m: BTreeMap<JobState, u64> = JobState::ALL.into_iter().map(|s| (s, 0)).collect();
        for j in self.list() {
            let c = m.entry(j.state).or_insert(0);
            *c = c.saturating_add(1);
        }
        m
    }
}

#[derive(Debug, Default)]
struct Inner {
    next_id: u64,
    jobs: BTreeMap<u64, Job>,
}

/// Registro em memória com capacidade máxima configurável.
#[derive(Debug)]
pub struct InMemoryJobRegistry {
    max_jobs: usize,
    inner: Mutex<Inner>,
}

impl Default for InMemoryJobRegistry {
    fn default() -> Self {
        Self::new(10_000)
    }
}

impl InMemoryJobRegistry {
    /// Cria um registro que aceita no máximo `max_jobs` jobs.
    pub fn new(max_jobs: usize) -> Self {
        Self {
            max_jobs,
            inner: Mutex::new(Inner::default()),
        }
    }

    /// Restaura jobs persistidos preservando os ids (usado na inicialização do `serve --data-dir`).
    pub fn restore(&self, jobs: Vec<Job>) {
        let mut g = self.lock();
        for job in jobs {
            g.next_id = g.next_id.max(job.id);
            g.jobs.insert(job.id, job);
        }
    }

    /// Capacidade máxima.
    pub fn capacity(&self) -> usize {
        self.max_jobs
    }

    fn lock(&self) -> MutexGuard<'_, Inner> {
        self.inner.lock().unwrap_or_else(|e| e.into_inner())
    }
}

impl JobRegistry for InMemoryJobRegistry {
    fn submit(&self, spec: JobSpec) -> Result<Job, RegistryError> {
        spec.validate()?;
        let mut g = self.lock();
        if g.jobs.len() >= self.max_jobs {
            return Err(RegistryError::Full(self.max_jobs));
        }
        let id = g
            .next_id
            .checked_add(1)
            .ok_or(RegistryError::Full(self.max_jobs))?;
        g.next_id = id;
        let job = Job {
            id,
            name: spec.name,
            kind: spec.kind,
            labels: spec.labels,
            state: JobState::Queued,
        };
        g.jobs.insert(id, job.clone());
        Ok(job)
    }

    fn get(&self, id: u64) -> Option<Job> {
        self.lock().jobs.get(&id).cloned()
    }

    fn list(&self) -> Vec<Job> {
        self.lock().jobs.values().cloned().collect()
    }

    fn cancel(&self, id: u64) -> Result<Job, RegistryError> {
        let mut g = self.lock();
        let job = g.jobs.get_mut(&id).ok_or(RegistryError::NotFound(id))?;
        if job.state == JobState::Cancelled {
            return Ok(job.clone());
        }
        if !job.state.can_transition_to(JobState::Cancelled) {
            return Err(RegistryError::InvalidTransition {
                id,
                from: job.state,
                to: JobState::Cancelled,
            });
        }
        job.state = JobState::Cancelled;
        Ok(job.clone())
    }

    fn transition(&self, id: u64, to: JobState) -> Result<Job, RegistryError> {
        let mut g = self.lock();
        let job = g.jobs.get_mut(&id).ok_or(RegistryError::NotFound(id))?;
        if !job.state.can_transition_to(to) {
            return Err(RegistryError::InvalidTransition {
                id,
                from: job.state,
                to,
            });
        }
        job.state = to;
        Ok(job.clone())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn spec(name: &str) -> JobSpec {
        JobSpec {
            name: name.into(),
            kind: "pipeline".into(),
            labels: BTreeMap::new(),
        }
    }

    #[test]
    fn submit_assigns_increasing_ids() {
        let r = InMemoryJobRegistry::default();
        let a = r.submit(spec("a")).unwrap();
        let b = r.submit(spec("b")).unwrap();
        assert_eq!((a.id, b.id), (1, 2));
        assert_eq!(a.state, JobState::Queued);
        assert_eq!(r.list().len(), 2);
        assert_eq!(r.get(2).unwrap().name, "b");
        assert!(r.get(3).is_none());
    }

    #[test]
    fn capacity_is_enforced() {
        let r = InMemoryJobRegistry::new(2);
        assert_eq!(r.capacity(), 2);
        r.submit(spec("a")).unwrap();
        r.submit(spec("b")).unwrap();
        let e = r.submit(spec("c")).unwrap_err();
        assert_eq!(e, RegistryError::Full(2));
        assert_eq!(e.status(), 503);
        let z = InMemoryJobRegistry::new(0);
        assert!(z.submit(spec("a")).is_err());
    }

    #[test]
    fn id_overflow_is_an_error() {
        let r = InMemoryJobRegistry::default();
        r.lock().next_id = u64::MAX;
        assert!(matches!(r.submit(spec("a")), Err(RegistryError::Full(_))));
    }

    #[test]
    fn cancel_flow() {
        let r = InMemoryJobRegistry::default();
        let j = r.submit(spec("a")).unwrap();
        assert_eq!(r.cancel(j.id).unwrap().state, JobState::Cancelled);
        // idempotente
        assert_eq!(r.cancel(j.id).unwrap().state, JobState::Cancelled);
        assert_eq!(r.cancel(99).unwrap_err(), RegistryError::NotFound(99));
        let k = r.submit(spec("b")).unwrap();
        r.transition(k.id, JobState::Running).unwrap();
        r.transition(k.id, JobState::Succeeded).unwrap();
        let e = r.cancel(k.id).unwrap_err();
        assert_eq!(e.status(), 409);
    }

    #[test]
    fn transitions_are_validated() {
        let r = InMemoryJobRegistry::default();
        let j = r.submit(spec("a")).unwrap();
        assert!(r.transition(j.id, JobState::Succeeded).is_err());
        assert!(r.transition(j.id, JobState::Queued).is_err());
        r.transition(j.id, JobState::Running).unwrap();
        assert!(r.transition(j.id, JobState::Running).is_err());
        r.transition(j.id, JobState::Failed).unwrap();
        for s in JobState::ALL {
            assert!(r.transition(j.id, s).is_err());
        }
        assert_eq!(
            r.transition(7, JobState::Running).unwrap_err(),
            RegistryError::NotFound(7)
        );
    }

    #[test]
    fn counts_include_all_states() {
        let r = InMemoryJobRegistry::default();
        let a = r.submit(spec("a")).unwrap();
        r.submit(spec("b")).unwrap();
        r.transition(a.id, JobState::Running).unwrap();
        let c = r.counts();
        assert_eq!(c.len(), 5);
        assert_eq!(c[&JobState::Queued], 1);
        assert_eq!(c[&JobState::Running], 1);
        assert_eq!(c[&JobState::Failed], 0);
    }

    #[test]
    fn state_parse_and_terminal() {
        for s in JobState::ALL {
            assert_eq!(JobState::parse(s.as_str()), Some(s));
            assert_eq!(s.to_string(), s.as_str());
        }
        assert_eq!(JobState::parse("nope"), None);
        assert!(!JobState::Queued.is_terminal());
        assert!(!JobState::Running.is_terminal());
        assert!(JobState::Cancelled.is_terminal());
    }

    #[test]
    fn spec_validation() {
        assert!(spec("ok").validate().is_ok());
        assert!(spec("").validate().is_err());
        assert!(spec("   ").validate().is_err());
        assert!(spec("a\nb").validate().is_err());
        assert!(spec(&"x".repeat(MAX_NAME_LEN + 1)).validate().is_err());
        assert!(spec(&"x".repeat(MAX_NAME_LEN)).validate().is_ok());
        let mut s = spec("a");
        s.kind = String::new();
        assert!(s.validate().is_err());
        let mut s = spec("a");
        for i in 0..=MAX_LABELS {
            s.labels.insert(format!("k{i}"), "v".into());
        }
        assert!(s.validate().is_err());
        let mut s = spec("a");
        s.labels.insert(String::new(), "v".into());
        assert!(s.validate().is_err());
        let mut s = spec("a");
        s.labels.insert("k".into(), "v".repeat(MAX_LABEL_LEN + 1));
        assert!(s.validate().is_err());
    }

    #[test]
    fn poisoned_lock_is_recovered() {
        let r = std::sync::Arc::new(InMemoryJobRegistry::default());
        let r2 = r.clone();
        let _ = std::thread::spawn(move || {
            let _g = r2.inner.lock().unwrap();
            panic!("envenena o mutex");
        })
        .join();
        assert!(r.submit(spec("a")).is_ok());
    }

    #[test]
    fn job_to_json_has_fields() {
        let r = InMemoryJobRegistry::default();
        let j = r.submit(spec("a")).unwrap();
        let v = j.to_json();
        assert!(v.is_object());
        assert_eq!(v["id"], 1);
        assert_eq!(v["state"], "queued");
    }
}
