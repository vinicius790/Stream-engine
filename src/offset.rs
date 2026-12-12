//! Commit de offset at-least-once (arquivo JSON opcional).
//!
//! A persistência é atômica: o JSON é gravado num temporário exclusivo no
//! mesmo diretório, sincronizado (`sync_all`), renomeado sobre o arquivo final
//! e, em Unix, o diretório pai também é sincronizado. Um crash nunca deixa um
//! arquivo de offsets parcial.

use crate::error::{Result, StreamError};
use crate::types::Offset;
use std::collections::HashMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

/// Contador para nomes de temporários únicos dentro do processo.
static TMP_SEQ: AtomicU64 = AtomicU64::new(0);

/// Offsets commitados por partição, opcionalmente persistidos em JSON.
#[derive(Debug, Clone, Default, serde::Serialize, serde::Deserialize)]
pub struct OffsetStore {
    committed: HashMap<u32, u64>,
    #[serde(skip)]
    path: Option<PathBuf>,
}

impl OffsetStore {
    /// Store volátil (sem arquivo).
    pub fn in_memory() -> Self {
        Self::default()
    }

    /// Abre (ou prepara para criar) o store persistido em `path`.
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        let path = path.as_ref().to_path_buf();
        if path.exists() {
            let raw = fs::read_to_string(&path)?;
            let mut store: OffsetStore = serde_json::from_str(&raw)?;
            store.path = Some(path);
            Ok(store)
        } else {
            if let Some(parent) = path.parent() {
                fs::create_dir_all(parent)?;
            }
            Ok(Self {
                committed: HashMap::new(),
                path: Some(path),
            })
        }
    }

    /// Último offset commitado da partição.
    pub fn committed(&self, partition: u32) -> Option<u64> {
        self.committed.get(&partition).copied()
    }

    /// Próximo offset a ler na partição (`committed + 1`, ou 0).
    pub fn next_offset(&self, partition: u32) -> u64 {
        self.committed
            .get(&partition)
            .map(|o| o.saturating_add(1))
            .unwrap_or(0)
    }

    /// Commita `offset` (idempotente; rejeita regressão). Em falha de
    /// persistência, o estado em memória é revertido.
    pub fn commit(&mut self, offset: Offset) -> Result<()> {
        let prev = self.committed.get(&offset.partition).copied();
        if let Some(current) = prev {
            if offset.offset < current {
                return Err(StreamError::Offset(format!(
                    "commit regressivo p{}: {} < {}",
                    offset.partition, offset.offset, current
                )));
            }
            if offset.offset == current {
                return Ok(()); // idempotente
            }
        }
        self.committed.insert(offset.partition, offset.offset);
        if let Err(e) = self.persist() {
            match prev {
                Some(p) => self.committed.insert(offset.partition, p),
                None => self.committed.remove(&offset.partition),
            };
            return Err(e);
        }
        Ok(())
    }

    /// Commita o maior offset por partição; offsets já cobertos são ignorados
    /// (idempotente, nunca regride) e há uma única persistência.
    pub fn commit_max(&mut self, offsets: &[Offset]) -> Result<()> {
        let mut by_part: HashMap<u32, u64> = HashMap::new();
        for o in offsets {
            by_part
                .entry(o.partition)
                .and_modify(|m| *m = (*m).max(o.offset))
                .or_insert(o.offset);
        }
        let old = self.committed.clone();
        let mut changed = false;
        for (partition, off) in by_part {
            match self.committed.get(&partition) {
                Some(&cur) if cur >= off => {}
                _ => {
                    self.committed.insert(partition, off);
                    changed = true;
                }
            }
        }
        if changed {
            if let Err(e) = self.persist() {
                self.committed = old;
                return Err(e);
            }
        }
        Ok(())
    }

    /// Cópia dos offsets commitados.
    pub fn snapshot(&self) -> HashMap<u32, u64> {
        self.committed.clone()
    }

    fn persist(&self) -> Result<()> {
        use std::io::Write;
        let Some(path) = &self.path else {
            return Ok(());
        };
        // Nome exclusivo (pid + sequência) evita colisão entre stores/processos.
        let mut name = path.as_os_str().to_owned();
        name.push(format!(
            ".{}.{}.tmp",
            std::process::id(),
            TMP_SEQ.fetch_add(1, Ordering::Relaxed)
        ));
        let tmp = PathBuf::from(name);
        let raw = serde_json::to_string_pretty(self)?;
        let written = (|| -> std::io::Result<()> {
            let mut f = fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&tmp)?;
            f.write_all(raw.as_bytes())?;
            f.sync_all()?;
            drop(f);
            // `rename` substitui o destino existente também no Windows
            // (MoveFileExW com REPLACE_EXISTING).
            fs::rename(&tmp, path)?;
            sync_parent_dir(path)
        })();
        if let Err(e) = written {
            let _ = fs::remove_file(&tmp);
            return Err(e.into());
        }
        Ok(())
    }
}

/// Sincroniza o diretório pai para tornar o `rename` durável (Unix). No
/// Windows diretórios não podem ser abertos como `File`; o NTFS registra o
/// rename no journal de metadados.
fn sync_parent_dir(path: &Path) -> std::io::Result<()> {
    #[cfg(unix)]
    {
        let parent = match path.parent() {
            Some(p) if !p.as_os_str().is_empty() => p,
            _ => Path::new("."),
        };
        fs::File::open(parent)?.sync_all()?;
    }
    #[cfg(not(unix))]
    {
        let _ = path;
    }
    Ok(())
}
#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    #[test]
    fn commit_and_resume() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("offsets.json");
        {
            let mut store = OffsetStore::open(&path).unwrap();
            store.commit(Offset::new(0, 5)).unwrap();
            assert_eq!(store.next_offset(0), 6);
        }
        let store = OffsetStore::open(&path).unwrap();
        assert_eq!(store.committed(0), Some(5));
        // Nenhum temporário sobra no diretório após commits bem-sucedidos.
        let leftovers = std::fs::read_dir(dir.path())
            .unwrap()
            .filter_map(|e| e.ok())
            .filter(|e| e.file_name().to_string_lossy().ends_with(".tmp"))
            .count();
        assert_eq!(leftovers, 0);
    }

    #[test]
    fn reject_regressive() {
        let mut store = OffsetStore::in_memory();
        store.commit(Offset::new(0, 10)).unwrap();
        assert!(store.commit(Offset::new(0, 9)).is_err());
    }

    #[test]
    fn commit_max_idempotent() {
        let mut store = OffsetStore::in_memory();
        store
            .commit_max(&[Offset::new(0, 7), Offset::new(0, 3)])
            .unwrap();
        store.commit_max(&[Offset::new(0, 2)]).unwrap();
        store.commit(Offset::new(0, 7)).unwrap();
        assert_eq!(store.committed(0), Some(7));
    }
}
