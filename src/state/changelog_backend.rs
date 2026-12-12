//! Backend de estado em duas camadas (`SECL` append-only changelog com LSN + CRC-32
//! e materialização incremental para `DiskLsmStateBackend` `SST2`).

use std::collections::BTreeMap;
use std::fmt::Debug;
use std::fs::{File, OpenOptions};
use std::hash::Hash;
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};

use crate::error::{Result, StreamError};
use crate::fs_support::rename_durable;
use crate::state::backend::OwnedStateBackend;
use crate::state::lsm_disk::{DiskLsmConfig, DiskLsmStateBackend};

pub const CHANGELOG_MAGIC: &[u8; 4] = b"SECL";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum StateMutationOp {
    Put,
    Delete,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StateChangelogEntry<K, V> {
    pub lsn: u64,
    pub op: StateMutationOp,
    pub key: K,
    pub value: Option<V>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ChangelogBackendStats {
    pub next_lsn: u64,
    pub materialized_lsn: u64,
    pub pending_changelog_entries: usize,
    pub total_mutations_logged: u64,
    pub materializations: u64,
}

pub struct ChangelogStateBackend<K, V> {
    dir: PathBuf,
    log_path: PathBuf,
    lsm: DiskLsmStateBackend<K, V>,
    pending_entries: Vec<StateChangelogEntry<K, V>>,
    overlay: BTreeMap<Vec<u8>, Option<V>>,
    next_lsn: u64,
    materialized_lsn: u64,
    total_mutations_logged: u64,
    materializations: u64,
    auto_materialize_threshold: usize,
}

impl<K, V> ChangelogStateBackend<K, V>
where
    K: Eq + Hash + Clone + Serialize + DeserializeOwned + Debug,
    V: Clone + Serialize + DeserializeOwned + Debug,
{
    pub fn open(dir: impl AsRef<Path>, auto_materialize_threshold: usize) -> Result<Self> {
        let dir = dir.as_ref().to_path_buf();
        std::fs::create_dir_all(&dir)?;
        let lsm = DiskLsmStateBackend::open_with_config(
            dir.join("materialized_lsm"),
            DiskLsmConfig::default(),
        )?;
        let log_path = dir.join("state_changelog.bin");
        let (mut pending_entries, mut overlay, mut next_lsn) = (Vec::new(), BTreeMap::new(), 1u64);

        if log_path.exists() {
            let mut f = File::open(&log_path)?;
            let mut raw = Vec::new();
            f.read_to_end(&mut raw)?;
            let mut cur = raw.as_slice();
            while !cur.is_empty() {
                if cur.len() < 12 || &cur[0..4] != CHANGELOG_MAGIC {
                    return Err(StreamError::State("frame inválido no ChangelogStateBackend".into()));
                }
                let expected_crc = u32::from_le_bytes(cur[4..8].try_into().unwrap());
                let payload_len = u32::from_le_bytes(cur[8..12].try_into().unwrap()) as usize;
                if cur.len() < 12 + payload_len {
                    return Err(StreamError::State("payload truncado no ChangelogStateBackend".into()));
                }
                let payload = &cur[12..12 + payload_len];
                if crc32fast::hash(payload) != expected_crc {
                    return Err(StreamError::State("CRC32 inválido no ChangelogStateBackend".into()));
                }
                let entry: StateChangelogEntry<K, V> = bincode::deserialize(payload)
                    .map_err(|e| StreamError::Serialization(e.to_string()))?;
                let kb = bincode::serialize(&entry.key)
                    .map_err(|e| StreamError::Serialization(e.to_string()))?;
                overlay.insert(kb, entry.value.clone());
                next_lsn = entry.lsn.saturating_add(1);
                pending_entries.push(entry);
                cur = &cur[12 + payload_len..];
            }
        }

        let materialized_lsn = next_lsn.saturating_sub(1 + pending_entries.len() as u64);
        Ok(Self {
            dir,
            log_path,
            lsm,
            pending_entries,
            overlay,
            next_lsn,
            materialized_lsn,
            total_mutations_logged: 0,
            materializations: 0,
            auto_materialize_threshold: auto_materialize_threshold.max(1),
        })
    }

    pub fn stats(&self) -> ChangelogBackendStats {
        ChangelogBackendStats {
            next_lsn: self.next_lsn,
            materialized_lsn: self.materialized_lsn,
            pending_changelog_entries: self.pending_entries.len(),
            total_mutations_logged: self.total_mutations_logged,
            materializations: self.materializations,
        }
    }

    pub fn delta_since(&self, from_lsn: u64) -> Vec<StateChangelogEntry<K, V>> {
        self.pending_entries
            .iter()
            .filter(|e| e.lsn > from_lsn)
            .cloned()
            .collect()
    }

    fn append_entry(&mut self, entry: StateChangelogEntry<K, V>) -> Result<()> {
        let payload = bincode::serialize(&entry)
            .map_err(|e| StreamError::Serialization(e.to_string()))?;
        let mut frame = Vec::with_capacity(12 + payload.len());
        frame.extend_from_slice(CHANGELOG_MAGIC);
        frame.extend_from_slice(&crc32fast::hash(&payload).to_le_bytes());
        frame.extend_from_slice(&(payload.len() as u32).to_le_bytes());
        frame.extend_from_slice(&payload);
        let mut f = OpenOptions::new().create(true).append(true).open(&self.log_path)?;
        f.seek(SeekFrom::End(0))?;
        f.write_all(&frame)?;
        f.sync_data()?;
        self.pending_entries.push(entry);
        self.total_mutations_logged += 1;
        if self.pending_entries.len() >= self.auto_materialize_threshold {
            let _ = self.materialize_to_lsm()?;
        }
        Ok(())
    }

    pub fn materialize_to_lsm(&mut self) -> Result<usize> {
        let count = self.pending_entries.len();
        if count == 0 {
            return Ok(0);
        }
        for entry in std::mem::take(&mut self.pending_entries) {
            match entry.op {
                StateMutationOp::Put => {
                    if let Some(val) = entry.value {
                        let _ = self.lsm.put(entry.key, val)?;
                    }
                }
                StateMutationOp::Delete => {
                    let _ = self.lsm.remove(&entry.key)?;
                }
            }
            self.materialized_lsn = entry.lsn;
        }
        self.lsm.flush()?;
        self.overlay.clear();
        let tmp = self.dir.join("state_changelog.bin.tmp");
        {
            let f = File::create(&tmp)?;
            f.sync_all()?;
        }
        rename_durable(&tmp, &self.log_path)?;
        self.materializations += 1;
        Ok(count)
    }

    pub fn lsm(&self) -> &DiskLsmStateBackend<K, V> {
        &self.lsm
    }
}

impl<K, V> OwnedStateBackend<K, V> for ChangelogStateBackend<K, V>
where
    K: Eq + Hash + Clone + Serialize + DeserializeOwned + Debug,
    V: Clone + Serialize + DeserializeOwned + Debug,
{
    fn get_owned(&mut self, key: &K) -> Result<Option<V>> {
        let kb = bincode::serialize(key).map_err(|e| StreamError::Serialization(e.to_string()))?;
        if let Some(ov) = self.overlay.get(&kb) {
            return Ok(ov.clone());
        }
        self.lsm.get_owned(key)
    }

    fn put_owned(&mut self, key: K, value: V) -> Result<Option<V>> {
        let prev = self.get_owned(&key)?;
        let kb = bincode::serialize(&key).map_err(|e| StreamError::Serialization(e.to_string()))?;
        let lsn = self.next_lsn;
        self.next_lsn += 1;
        self.overlay.insert(kb, Some(value.clone()));
        self.append_entry(StateChangelogEntry {
            lsn,
            op: StateMutationOp::Put,
            key,
            value: Some(value),
        })?;
        Ok(prev)
    }

    fn remove_owned(&mut self, key: &K) -> Result<Option<V>> {
        let prev = self.get_owned(key)?;
        if prev.is_none() {
            return Ok(None);
        }
        let kb = bincode::serialize(key).map_err(|e| StreamError::Serialization(e.to_string()))?;
        let lsn = self.next_lsn;
        self.next_lsn += 1;
        self.overlay.insert(kb, None);
        self.append_entry(StateChangelogEntry {
            lsn,
            op: StateMutationOp::Delete,
            key: key.clone(),
            value: None,
        })?;
        Ok(prev)
    }

    fn clear_owned(&mut self) -> Result<()> {
        self.pending_entries.clear();
        self.overlay.clear();
        self.lsm.clear()?;
        let tmp = self.dir.join("state_changelog.bin.tmp");
        {
            let f = File::create(&tmp)?;
            f.sync_all()?;
        }
        rename_durable(&tmp, &self.log_path)?;
        Ok(())
    }

    fn flush_owned(&mut self) -> Result<()> {
        let _ = self.materialize_to_lsm()?;
        Ok(())
    }
}
