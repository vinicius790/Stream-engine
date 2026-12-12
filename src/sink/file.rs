use crate::error::Result;
use crate::sink::Sink;
use crate::types::WindowResult;
use serde::Serialize;
use std::fs::{File, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};

/// Sink de arquivo NDJSON com suporte a criação (`create`), anexação (`append`)
/// e rotação automática opcional por tamanho (`with_max_bytes`).
pub struct FileSink {
    path: PathBuf,
    file: File,
    name: String,
    count: u64,
    bytes_written: u64,
    max_bytes: Option<u64>,
    rotations: u64,
    append_mode: bool,
}

impl FileSink {
    /// Cria (ou trunca) o arquivo de saída.
    pub fn create(path: impl AsRef<Path>) -> Result<Self> {
        Self::open_internal(path.as_ref(), false, None)
    }

    /// Abre o arquivo em modo `append` (cria se não existir, preservando linhas anteriores).
    pub fn append(path: impl AsRef<Path>) -> Result<Self> {
        Self::open_internal(path.as_ref(), true, None)
    }

    /// Abre o arquivo com rotação automática quando o arquivo ativo ultrapassar `max_bytes`.
    ///
    /// Ao rotacionar, o arquivo corrente é sincronizado e renomeado atomicamente para
    /// `<stem>.<seq>.<ext>` antes de abrir um novo arquivo ativo no caminho original.
    pub fn with_max_bytes(path: impl AsRef<Path>, max_bytes: u64, append: bool) -> Result<Self> {
        let limit = if max_bytes == 0 {
            None
        } else {
            Some(max_bytes)
        };
        Self::open_internal(path.as_ref(), append, limit)
    }

    fn open_internal(path: &Path, append: bool, max_bytes: Option<u64>) -> Result<Self> {
        let path = path.to_path_buf();
        if let Some(parent) = path.parent() {
            if !parent.as_os_str().is_empty() {
                std::fs::create_dir_all(parent)?;
            }
        }
        let file = open_file(&path, append)?;
        let initial_bytes = if append { file.metadata()?.len() } else { 0 };
        Ok(Self {
            name: format!("file-sink:{}", path.display()),
            path,
            file,
            count: 0,
            bytes_written: initial_bytes,
            max_bytes,
            rotations: 0,
            append_mode: append,
        })
    }

    fn rotate_if_needed(&mut self, incoming_len: u64) -> Result<()> {
        let Some(limit) = self.max_bytes else {
            return Ok(());
        };
        if self.bytes_written == 0 || self.bytes_written.saturating_add(incoming_len) <= limit {
            return Ok(());
        }
        self.file.flush()?;
        self.file.sync_all()?;

        self.rotations += 1;
        let rotated = rotated_path(&self.path, self.rotations);
        let temp_path = self.path.with_extension("rot.tmp");
        let placeholder = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(&temp_path)?;
        let old = std::mem::replace(&mut self.file, placeholder);
        drop(old);
        crate::fs_support::rename_durable(&self.path, &rotated)?;
        let _ = std::fs::remove_file(&temp_path);

        self.file = open_file(&self.path, self.append_mode)?;
        self.bytes_written = 0;
        Ok(())
    }

    pub fn count(&self) -> u64 {
        self.count
    }

    pub fn bytes_written(&self) -> u64 {
        self.bytes_written
    }

    pub fn rotations(&self) -> u64 {
        self.rotations
    }

    pub fn path(&self) -> &Path {
        &self.path
    }
}

fn open_file(path: &Path, append: bool) -> std::io::Result<File> {
    if append {
        OpenOptions::new().create(true).append(true).open(path)
    } else {
        OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(path)
    }
}

fn rotated_path(base: &Path, seq: u64) -> PathBuf {
    let stem = base
        .file_stem()
        .and_then(|s| s.to_str())
        .unwrap_or("output");
    let file_name = match base.extension().and_then(|e| e.to_str()) {
        Some(ext) => format!("{stem}.{seq}.{ext}"),
        None => format!("{stem}.{seq}"),
    };
    base.with_file_name(file_name)
}

impl<K: Serialize, V: Serialize> Sink<K, V> for FileSink {
    fn invoke(&mut self, result: &WindowResult<K, V>) -> Result<()> {
        let line = serde_json::to_string(result)?;
        let needed = (line.len() as u64).saturating_add(1);
        self.rotate_if_needed(needed)?;
        self.file.write_all(line.as_bytes())?;
        self.file.write_all(b"\n")?;
        self.bytes_written = self.bytes_written.saturating_add(needed);
        self.count += 1;
        Ok(())
    }

    fn flush(&mut self) -> Result<()> {
        self.file.flush()?;
        self.file.sync_all()?;
        Ok(())
    }

    fn name(&self) -> &str {
        &self.name
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::Offset;

    fn sample(k: &str, agg: i64, off: u64) -> WindowResult<String, i64> {
        WindowResult {
            key: k.to_string(),
            window_start: 0,
            window_end: 1000,
            aggregate: agg,
            max_offset: Offset::new(0, off),
        }
    }

    #[test]
    fn append_preserves_previous_lines() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("out.jsonl");
        {
            let mut s1 = FileSink::create(&path).unwrap();
            s1.invoke(&sample("a", 1, 0)).unwrap();
            s1.flush().unwrap();
        }
        {
            let mut s2 = FileSink::append(&path).unwrap();
            s2.invoke(&sample("b", 2, 1)).unwrap();
            s2.flush().unwrap();
        }
        let lines: Vec<String> = std::fs::read_to_string(&path)
            .unwrap()
            .lines()
            .map(String::from)
            .collect();
        assert_eq!(lines.len(), 2);
    }

    #[test]
    fn with_max_bytes_rotates_active_file() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("rot.jsonl");
        let mut sink = FileSink::with_max_bytes(&path, 80, false).unwrap();
        sink.invoke(&sample("key-alpha", 10, 0)).unwrap();
        sink.invoke(&sample("key-beta", 20, 1)).unwrap();
        sink.flush().unwrap();
        assert!(sink.rotations() >= 1);
        assert!(dir.path().join("rot.1.jsonl").exists());
        assert!(path.exists());
    }
}
