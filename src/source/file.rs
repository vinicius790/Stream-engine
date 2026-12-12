//! Fonte de arquivo NDJSON (leitura em streaming).
//!
//! - O arquivo é lido linha a linha (nunca carregado inteiro em memória); cada linha é limitada
//!   a [`DEFAULT_MAX_LINE_BYTES`] (configurável com [`FileSource::with_max_line_bytes`]).
//! - Linhas vazias e comentários (`#`) não consomem offset. Toda outra linha — inclusive
//!   malformada — consome um offset, de modo que as posições são estáveis para resume.
//! - Linhas malformadas (JSON inválido, UTF-8 inválido, longas demais) seguem
//!   [`MalformedPolicy`]: `Strict` (padrão desta fonte) devolve erro com o número da linha
//!   física e o offset, e a leitura pode continuar na linha seguinte; `Skip` conta e segue.
//! - `event_time` ausente vira `base_time + offset * 1000` (aritmética saturante).

use crate::error::{Result, StreamError};
use crate::offset::OffsetStore;
use crate::source::socket::{read_bounded_line, LineRead};
use crate::source::{MalformedPolicy, Source, DEFAULT_MAX_LINE_BYTES};
use crate::types::{Offset, Record, StreamElement};
use std::fs::File;
use std::io::{BufRead, BufReader, Read};
use std::path::{Path, PathBuf};
use std::time::Duration;

#[derive(Debug, serde::Deserialize)]
struct FileLine {
    key: String,
    value: serde_json::Value,
    #[serde(default)]
    event_time: Option<i64>,
}

/// Fonte NDJSON de arquivo com resume por offset (partição 0).
pub struct FileSource {
    path: PathBuf,
    name: String,
    reader: BufReader<File>,
    buf: Vec<u8>,
    /// Próximo offset (índice de linha de dados) a ser atribuído.
    next_idx: u64,
    /// Linhas físicas lidas (para mensagens de erro, base 1).
    physical_line: u64,
    /// Primeiro offset ainda não commitado (resume).
    start: u64,
    base_time: i64,
    eof_watermark: bool,
    max_event_time: Option<i64>,
    eof_wm_emitted: bool,
    done: bool,
    max_line_bytes: usize,
    policy: MalformedPolicy,
    malformed: u64,
    /// Intervalo de verificação no modo follow (`None` = batch).
    follow: Option<Duration>,
    /// Bytes de uma linha ainda incompleta (modo follow).
    partial: Vec<u8>,
}

impl FileSource {
    /// Abre `path` retomando a partir do offset seguinte ao commitado na partição 0.
    pub fn open(path: impl AsRef<Path>, offsets: &OffsetStore) -> Result<Self> {
        let path = path.as_ref().to_path_buf();
        let file = File::open(&path)
            .map_err(|e| StreamError::Source(format!("abrir {}: {e}", path.display())))?;
        Ok(Self {
            name: format!("file:{}", path.display()),
            path,
            reader: BufReader::new(file),
            buf: Vec::new(),
            next_idx: 0,
            physical_line: 0,
            start: offsets.next_offset(0),
            base_time: 1_000_000,
            eof_watermark: false,
            max_event_time: None,
            eof_wm_emitted: false,
            done: false,
            max_line_bytes: DEFAULT_MAX_LINE_BYTES,
            policy: MalformedPolicy::Strict,
            malformed: 0,
            follow: None,
            partial: Vec::new(),
        })
    }

    /// Emite `Watermark(max_event_time + 1)` no EOF (igual a `MemorySource`).
    pub fn with_eof_watermark(mut self) -> Self {
        self.eof_watermark = true;
        self
    }

    /// Limite de bytes por linha (mínimo 1).
    pub fn with_max_line_bytes(mut self, max: usize) -> Self {
        self.max_line_bytes = max.max(1);
        self
    }

    /// Política para linhas malformadas (padrão: [`MalformedPolicy::Strict`]).
    pub fn with_malformed_policy(mut self, policy: MalformedPolicy) -> Self {
        self.policy = policy;
        self
    }

    /// Timestamp base para linhas sem `event_time` (padrão `1_000_000`).
    pub fn with_base_time(mut self, base_time: i64) -> Self {
        self.base_time = base_time;
        self
    }

    /// Modo `follow` (como `tail -F`): no fim do arquivo, aguarda novas linhas em vez de terminar.
    /// `poll` é o intervalo entre verificações. Linhas parciais esperam o `\n` antes de serem processadas.
    pub fn with_follow(mut self, poll: Duration) -> Self {
        self.follow = Some(poll.max(Duration::from_millis(1)));
        self
    }

    /// Lê uma linha completa no modo follow, aguardando dados novos no EOF. Linha que excede
    /// `max_line_bytes` sem terminador encerra a fonte com erro (o restante dela não é recuperável).
    fn read_follow(&mut self, buf: &mut Vec<u8>) -> std::io::Result<LineRead> {
        let poll = self.follow.unwrap_or(Duration::from_millis(200));
        loop {
            let remaining = (self.max_line_bytes + 1).saturating_sub(self.partial.len()).max(1);
            let n = (&mut self.reader)
                .take(remaining as u64)
                .read_until(b'\n', &mut self.partial)?;
            if self.partial.last() == Some(&b'\n') {
                let mut line = std::mem::take(&mut self.partial);
                line.pop();
                if line.last() == Some(&b'\r') {
                    line.pop();
                }
                *buf = line;
                return Ok(if buf.len() > self.max_line_bytes {
                    LineRead::TooLong
                } else {
                    LineRead::Line
                });
            }
            if self.partial.len() > self.max_line_bytes {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "linha excede max_line_bytes no modo follow",
                ));
            }
            if n == 0 {
                std::thread::sleep(poll);
            }
        }
    }

    /// Caminho do arquivo.
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Linhas malformadas ignoradas (política `Skip`).
    pub fn malformed(&self) -> u64 {
        self.malformed
    }

    fn take_idx(&mut self) -> u64 {
        let idx = self.next_idx;
        self.next_idx = idx.saturating_add(1);
        idx
    }

    /// `Some(erro)` no modo estrito; `None` (após contar) no modo `Skip`.
    fn malformed_line(&mut self, idx: u64, why: &str) -> Option<StreamError> {
        match self.policy {
            MalformedPolicy::Skip => {
                self.malformed = self.malformed.saturating_add(1);
                None
            }
            MalformedPolicy::Strict => Some(StreamError::Source(format!(
                "{}: linha {} (offset {idx}): {why}",
                self.path.display(),
                self.physical_line
            ))),
        }
    }

    /// Processa a linha em `line`: `Ok(Some(record))`, `Ok(None)` (ignorar) ou erro.
    fn parse_line(&mut self, line: &[u8]) -> Result<Option<Record<String, String>>> {
        let Ok(text) = std::str::from_utf8(line) else {
            let idx = self.take_idx();
            if idx < self.start {
                return Ok(None);
            }
            return self
                .malformed_line(idx, "UTF-8 inválido")
                .map_or(Ok(None), Err);
        };
        let trimmed = text.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') {
            return Ok(None);
        }
        let idx = self.take_idx();
        if idx < self.start {
            return Ok(None); // resume: já commitado
        }
        let parsed: FileLine = match serde_json::from_str(trimmed) {
            Ok(p) => p,
            Err(e) => {
                return self
                    .malformed_line(idx, &e.to_string())
                    .map_or(Ok(None), Err)
            }
        };
        let value = match parsed.value {
            serde_json::Value::String(s) => s,
            other => other.to_string(),
        };
        let default_ts = i64::try_from(idx)
            .unwrap_or(i64::MAX)
            .saturating_mul(1000)
            .saturating_add(self.base_time);
        let event_time = parsed.event_time.unwrap_or(default_ts);
        self.max_event_time = Some(
            self.max_event_time
                .map_or(event_time, |m| m.max(event_time)),
        );
        Ok(Some(Record::new(
            parsed.key,
            value,
            event_time,
            Offset::new(0, idx),
        )))
    }
}

impl Source<String, String> for FileSource {
    fn name(&self) -> &str {
        &self.name
    }

    fn next_element(&mut self) -> Result<Option<StreamElement<String, String>>> {
        while !self.done {
            let mut buf = std::mem::take(&mut self.buf);
            let read = if self.follow.is_some() {
                self.read_follow(&mut buf)
            } else {
                read_bounded_line(&mut self.reader, &mut buf, self.max_line_bytes)
            };
            let outcome = match read {
                Ok(LineRead::Eof) => {
                    self.done = true;
                    Ok(None)
                }
                Ok(LineRead::TooLong) => {
                    self.physical_line = self.physical_line.saturating_add(1);
                    let idx = self.take_idx();
                    if idx < self.start {
                        Ok(None)
                    } else {
                        let why = format!("linha excede {} bytes", self.max_line_bytes);
                        self.malformed_line(idx, &why).map_or(Ok(None), Err)
                    }
                }
                Ok(LineRead::Line) => {
                    self.physical_line = self.physical_line.saturating_add(1);
                    self.parse_line(&buf)
                }
                Err(e) => Err(StreamError::Source(format!(
                    "{}: leitura após a linha {}: {e}",
                    self.path.display(),
                    self.physical_line
                ))),
            };
            self.buf = buf;
            if let Some(record) = outcome? {
                return Ok(Some(StreamElement::Record(record)));
            }
        }
        if self.eof_watermark && !self.eof_wm_emitted {
            if let Some(m) = self.max_event_time {
                self.eof_wm_emitted = true;
                return Ok(Some(StreamElement::Watermark(m.saturating_add(1))));
            }
        }
        Ok(None)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::source::drain_records;
    use std::io::Write;
    use tempfile::NamedTempFile;

    fn file_with(bytes: &[u8]) -> NamedTempFile {
        let mut f = NamedTempFile::new().unwrap();
        f.write_all(bytes).unwrap();
        f.flush().unwrap();
        f
    }

    #[test]
    fn read_ndjson() {
        let f = file_with(b"{\"key\":\"u1\",\"value\":\"ping\",\"event_time\":10}\n{\"key\":\"u2\",\"value\":42}\n");
        let store = OffsetStore::in_memory();
        let mut src = FileSource::open(f.path(), &store).unwrap();
        let recs = drain_records(&mut src).unwrap();
        assert_eq!(recs.len(), 2);
        assert_eq!(recs[0].event_time, 10);
        assert_eq!(recs[1].value, "42");
        assert_eq!(recs[1].event_time, 1_000_000 + 1000);
    }

    #[test]
    fn eof_watermark() {
        let f = file_with(b"{\"key\":\"u1\",\"value\":\"a\",\"event_time\":10}\n{\"key\":\"u1\",\"value\":\"b\",\"event_time\":7}\n");
        let store = OffsetStore::in_memory();
        let mut src = FileSource::open(f.path(), &store)
            .unwrap()
            .with_eof_watermark();
        let mut last = None;
        while let Some(el) = src.next_element().unwrap() {
            last = Some(el);
        }
        assert!(matches!(last, Some(StreamElement::Watermark(11))));
    }

    #[test]
    fn non_utf8_line_is_per_line_error_with_line_number_not_open_failure() {
        let f = file_with(
            b"# cabecalho\n{\"key\":\"a\",\"value\":1}\n\xff\xfe\n{\"key\":\"b\",\"value\":2}\n",
        );
        let store = OffsetStore::in_memory();
        let mut src = FileSource::open(f.path(), &store).expect("open não lê o conteúdo");
        let first = src.next_element().unwrap().unwrap();
        assert_eq!(first.as_record().unwrap().key, "a");
        let err = src.next_element().unwrap_err().to_string();
        assert!(err.contains("linha 3") && err.contains("offset 1"), "{err}");
        // A leitura continua após o erro; a linha ruim consumiu o offset 1.
        let next = src.next_element().unwrap().unwrap();
        assert_eq!(next.as_record().unwrap().offset, Offset::new(0, 2));
        assert!(src.next_element().unwrap().is_none());
    }

    #[test]
    fn skip_policy_counts_malformed_and_overlong_lines() {
        let long = format!("{{\"key\":\"{}\",\"value\":1}}\n", "x".repeat(500));
        let mut bytes = b"not json\n".to_vec();
        bytes.extend_from_slice(long.as_bytes());
        bytes.extend_from_slice(b"{\"key\":\"ok\",\"value\":5}");
        let f = file_with(&bytes);
        let store = OffsetStore::in_memory();
        let mut src = FileSource::open(f.path(), &store)
            .unwrap()
            .with_max_line_bytes(100)
            .with_malformed_policy(MalformedPolicy::Skip);
        let recs = drain_records(&mut src).unwrap();
        assert_eq!(recs.len(), 1);
        assert_eq!(
            (recs[0].key.as_str(), recs[0].offset),
            ("ok", Offset::new(0, 2))
        );
        assert_eq!(src.malformed(), 2);
    }

    #[test]
    fn resume_skips_committed_offsets_including_bad_lines() {
        let f = file_with(b"{\"key\":\"a\",\"value\":1}\nbroken\n\n{\"key\":\"c\",\"value\":3}\n");
        let mut store = OffsetStore::in_memory();
        store.commit(Offset::new(0, 1)).unwrap();
        let mut src = FileSource::open(f.path(), &store).unwrap();
        let recs = drain_records(&mut src).expect("linha ruim já commitada não reaparece");
        assert_eq!(recs.len(), 1);
        assert_eq!(
            (recs[0].key.as_str(), recs[0].offset),
            ("c", Offset::new(0, 2))
        );
    }

    #[test]
    fn default_event_time_saturates() {
        let f = file_with(b"{\"key\":\"a\",\"value\":1}\n{\"key\":\"b\",\"value\":1}\n");
        let store = OffsetStore::in_memory();
        let mut src = FileSource::open(f.path(), &store)
            .unwrap()
            .with_base_time(i64::MAX - 10);
        let recs = drain_records(&mut src).unwrap();
        assert_eq!(recs[0].event_time, i64::MAX - 10);
        assert_eq!(recs[1].event_time, i64::MAX);
    }
}

#[cfg(test)]
mod follow_tests {
    use super::*;
    use std::io::Write;
    use tempfile::NamedTempFile;

    #[test]
    fn follow_waits_for_appended_and_partial_lines() {
        let mut f = NamedTempFile::new().unwrap();
        f.write_all(b"{\"key\":\"a\",\"value\":1,\"event_time\":1}\n{\"key\":\"b\"").unwrap();
        f.flush().unwrap();
        let path = f.path().to_path_buf();
        let store = OffsetStore::in_memory();
        let mut src = FileSource::open(&path, &store)
            .unwrap()
            .with_follow(Duration::from_millis(5));
        let first = src.next_element().unwrap();
        assert!(matches!(first, Some(StreamElement::Record(_))));
        // A segunda linha está parcial: só deve ser processada depois que o restante for escrito.
        let writer_path = path.clone();
        let writer = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(50));
            let mut w = std::fs::OpenOptions::new().append(true).open(&writer_path).unwrap();
            w.write_all(b",\"value\":2,\"event_time\":2}\n").unwrap();
        });
        let second = src.next_element().unwrap();
        writer.join().unwrap();
        assert!(matches!(second, Some(StreamElement::Record(_))));
    }
}
