//! LSM-Tree persistente real em disco com arquivos `.sst` imutáveis (`SST1`),
//! manifesto atômico (`manifest.json`), rotação de WAL v1 e cache LRU limitado.
//!
//! Diferente do [`crate::state::LsmStateBackend`] (que reconstrói segmentos em memória
//! a partir do WAL), o [`DiskLsmStateBackend`] persiste cada flush da MemTable como um
//! segmento `.sst` independente em disco (protegido por CRC-32 IEEE 802.3), registra o
//! conjunto ativo de segmentos no arquivo `manifest.json` com gravação atômica
//! (`tmp` + `fsync` + `rename_durable`), e rotaciona o WAL ativo somente depois que o
//! manifesto é persistido. Leituras usam um cache LRU limitado ([`LruValueCache`]),
//! evitando espelhar 100% das chaves em RAM.

use std::collections::{BTreeMap, HashMap};
use std::fmt::Debug;
use std::fs::File;
use std::hash::Hash;
use std::io::Write;
use std::path::{Path, PathBuf};

use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};

use crate::error::{Result, StreamError};
use crate::fs_support::{rename_durable, ExclusiveFileLock};
use crate::state::durable::DurableKeyedState;
use crate::state::lsm::{LsmEntry, SsTableSegment};

/// Versão do formato do arquivo `manifest.json` do LSM em disco.
pub const DISK_LSM_MANIFEST_VERSION: u32 = 1;

/// Cache LRU simples, determinístico e com teto estrito de entradas (zero `unsafe`).
#[derive(Debug, Clone)]
pub struct LruValueCache<K, V> {
    capacity: usize,
    tick: u64,
    entries: HashMap<K, (V, u64)>,
    hits: u64,
    misses: u64,
}

impl<K, V> LruValueCache<K, V>
where
    K: Eq + Hash + Clone,
    V: Clone,
{
    /// Cria um cache com capacidade máxima de `capacity` entradas (0 desativa o cache).
    pub fn new(capacity: usize) -> Self {
        Self {
            capacity,
            tick: 0,
            entries: HashMap::with_capacity(capacity.min(1024)),
            hits: 0,
            misses: 0,
        }
    }

    /// Consulta e atualiza o carimbo de uso se presente.
    pub fn get(&mut self, key: &K) -> Option<V> {
        if self.capacity == 0 {
            self.misses = self.misses.saturating_add(1);
            return None;
        }
        if let Some((val, last_used)) = self.entries.get_mut(key) {
            self.tick = self.tick.saturating_add(1);
            *last_used = self.tick;
            self.hits = self.hits.saturating_add(1);
            Some(val.clone())
        } else {
            self.misses = self.misses.saturating_add(1);
            None
        }
    }

    /// Insere ou atualiza `key`, despejando a entrada menos recentemente usada se cheio.
    pub fn put(&mut self, key: K, value: V) {
        if self.capacity == 0 {
            return;
        }
        self.tick = self.tick.saturating_add(1);
        if self.entries.contains_key(&key) {
            self.entries.insert(key, (value, self.tick));
            return;
        }
        if self.entries.len() >= self.capacity {
            if let Some(oldest_key) = self
                .entries
                .iter()
                .min_by_key(|(_, (_, ts))| *ts)
                .map(|(k, _)| k.clone())
            {
                self.entries.remove(&oldest_key);
            }
        }
        self.entries.insert(key, (value, self.tick));
    }

    /// Remove uma entrada específica do cache.
    pub fn invalidate(&mut self, key: &K) {
        self.entries.remove(key);
    }

    /// Limpa o cache preservando estatísticas acumuladas.
    pub fn clear(&mut self) {
        self.entries.clear();
    }

    /// Entradas atualmente em cache.
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    /// `true` se o cache está vazio.
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Total de acertos do cache.
    pub fn hits(&self) -> u64 {
        self.hits
    }

    /// Total de faltas do cache.
    pub fn misses(&self) -> u64 {
        self.misses
    }
}

/// Metadados duráveis do diretório LSM (`manifest.json`).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct DiskLsmManifest {
    pub version: u32,
    pub next_segment_id: u64,
    /// Arquivos `.sst` do nível 0 em ordem cronológica (mais antigo → mais recente).
    pub l0_files: Vec<String>,
    /// Arquivos `.sst` do nível 1 (compactados e sem tombstones).
    pub l1_files: Vec<String>,
    pub flushes: u64,
    pub compactions: u64,
    pub tombstones_purged: u64,
}

impl Default for DiskLsmManifest {
    fn default() -> Self {
        Self {
            version: DISK_LSM_MANIFEST_VERSION,
            next_segment_id: 1,
            l0_files: Vec::new(),
            l1_files: Vec::new(),
            flushes: 0,
            compactions: 0,
            tombstones_purged: 0,
        }
    }
}

/// Estatísticas de execução do [`DiskLsmStateBackend`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct DiskLsmStats {
    pub memtable_entries: usize,
    pub l0_segments: usize,
    pub l1_segments: usize,
    pub flushes: u64,
    pub compactions: u64,
    pub tombstones_purged: u64,
    pub cache_hits: u64,
    pub cache_misses: u64,
}

/// Motor LSM persistente em disco com `.sst` imutáveis, `manifest.json` atômico,
/// rotação de WAL v1 e cache LRU limitado.
#[derive(Debug)]
pub struct DiskLsmStateBackend<K, V> {
    dir: PathBuf,
    _lock: ExclusiveFileLock,
    wal: DurableKeyedState<K, Option<V>>,
    memtable: BTreeMap<Vec<u8>, LsmEntry>,
    manifest: DiskLsmManifest,
    cache: LruValueCache<K, Option<V>>,
    memtable_capacity: usize,
    l0_compaction_trigger: usize,
}

impl<K, V> DiskLsmStateBackend<K, V>
where
    K: Eq + Hash + Clone + Serialize + DeserializeOwned + Debug,
    V: Clone + Serialize + DeserializeOwned + Debug,
{
    /// Abre (ou cria) um diretório LSM persistente com exclusividade de escritor.
    ///
    /// Valida integridade CRC-32 de todos os `.sst` referenciados no `manifest.json`
    /// e aplica o replay do WAL ativo (`active.wal`) na MemTable.
    pub fn open<P: AsRef<Path>>(
        dir: P,
        memtable_capacity: usize,
        l0_compaction_trigger: usize,
        cache_capacity: usize,
    ) -> Result<Self> {
        let dir = dir.as_ref().to_path_buf();
        std::fs::create_dir_all(&dir)?;
        let lock = ExclusiveFileLock::acquire(&dir.join("lsm.lock"))?;

        let manifest_path = dir.join("manifest.json");
        let manifest: DiskLsmManifest = if manifest_path.exists() {
            let raw = std::fs::read(&manifest_path)?;
            let parsed: DiskLsmManifest = serde_json::from_slice(&raw)?;
            if parsed.version != DISK_LSM_MANIFEST_VERSION {
                return Err(StreamError::State(format!(
                    "manifest LSM incompatível: versão {} != {}",
                    parsed.version, DISK_LSM_MANIFEST_VERSION
                )));
            }
            // Verifica integridade CRC-32 de cada arquivo SST listado no manifesto.
            for fname in parsed.l0_files.iter().chain(parsed.l1_files.iter()) {
                let bytes = std::fs::read(dir.join(fname))?;
                let _ = SsTableSegment::decode_bytes(&bytes)?;
            }
            parsed
        } else {
            let fresh = DiskLsmManifest::default();
            write_manifest_atomic(&dir, &fresh)?;
            fresh
        };

        let wal: DurableKeyedState<K, Option<V>> =
            DurableKeyedState::open(dir.join("active.wal"))?;
        let mut memtable = BTreeMap::new();
        for (key, opt_val) in wal.iter() {
            let kb = encode_key(key)?;
            let entry = match opt_val {
                Some(v) => LsmEntry::Value(encode_val(v)?),
                None => LsmEntry::Tombstone,
            };
            memtable.insert(kb, entry);
        }

        Ok(Self {
            dir,
            _lock: lock,
            wal,
            memtable,
            manifest,
            cache: LruValueCache::new(cache_capacity),
            memtable_capacity: memtable_capacity.max(1),
            l0_compaction_trigger: l0_compaction_trigger.max(1),
        })
    }

    /// Diretório raiz do backend em disco.
    pub fn dir(&self) -> &Path {
        &self.dir
    }

    /// Retorna snapshot das estatísticas do motor LSM em disco.
    pub fn stats(&self) -> DiskLsmStats {
        DiskLsmStats {
            memtable_entries: self.memtable.len(),
            l0_segments: self.manifest.l0_files.len(),
            l1_segments: self.manifest.l1_files.len(),
            flushes: self.manifest.flushes,
            compactions: self.manifest.compactions,
            tombstones_purged: self.manifest.tombstones_purged,
            cache_hits: self.cache.hits(),
            cache_misses: self.cache.misses(),
        }
    }

    /// Retorna cópia do manifesto atual.
    pub fn manifest(&self) -> &DiskLsmManifest {
        &self.manifest
    }

    /// Insere ou atualiza `key`, gravando no WAL ativo e disparando flush/compactação se necessário.
    pub fn put(&mut self, key: K, value: V) -> Result<Option<V>> {
        let prev = self.get_owned(&key)?;
        let kb = encode_key(&key)?;
        let vb = encode_val(&value)?;
        self.wal.put(key.clone(), Some(value.clone()))?;
        self.memtable.insert(kb, LsmEntry::Value(vb));
        self.cache.put(key, Some(value));

        if self.memtable.len() >= self.memtable_capacity {
            self.flush_memtable()?;
        }
        Ok(prev)
    }

    /// Remove `key` gravando um marcador tombstone durável.
    pub fn remove(&mut self, key: &K) -> Result<Option<V>> {
        let prev = self.get_owned(key)?;
        if prev.is_none() {
            return Ok(None);
        }
        let kb = encode_key(key)?;
        self.wal.put(key.clone(), None)?;
        self.memtable.insert(kb, LsmEntry::Tombstone);
        self.cache.put(key.clone(), None);

        if self.memtable.len() >= self.memtable_capacity {
            self.flush_memtable()?;
        }
        Ok(prev)
    }

    /// Lê o valor associado a `key` consultando MemTable → Cache LRU → L0 (mais novo) → L1.
    pub fn get_owned(&mut self, key: &K) -> Result<Option<V>> {
        let kb = encode_key(key)?;
        if let Some(entry) = self.memtable.get(&kb) {
            return match entry {
                LsmEntry::Value(bytes) => Ok(Some(decode_val(bytes)?)),
                LsmEntry::Tombstone => Ok(None),
            };
        }

        if let Some(cached) = self.cache.get(key) {
            return Ok(cached);
        }

        // Procura em L0 do segmento mais recente ao mais antigo.
        for fname in self.manifest.l0_files.iter().rev() {
            let seg = self.load_segment(fname)?;
            if !seg.may_contain_key(&kb) {
                continue;
            }
            if let Some(entry) = seg.entries.get(&kb) {
                let res = match entry {
                    LsmEntry::Value(bytes) => Some(decode_val(bytes)?),
                    LsmEntry::Tombstone => None,
                };
                self.cache.put(key.clone(), res.clone());
                return Ok(res);
            }
        }

        // Procura em L1.
        for fname in &self.manifest.l1_files {
            let seg = self.load_segment(fname)?;
            if !seg.may_contain_key(&kb) {
                continue;
            }
            if let Some(entry) = seg.entries.get(&kb) {
                let res = match entry {
                    LsmEntry::Value(bytes) => Some(decode_val(bytes)?),
                    LsmEntry::Tombstone => None,
                };
                self.cache.put(key.clone(), res.clone());
                return Ok(res);
            }
        }

        self.cache.put(key.clone(), None);
        Ok(None)
    }

    /// Persiste a MemTable atual em um arquivo `.sst` imutável (L0), atualiza `manifest.json`
    /// atomicamente e rotaciona o WAL ativo.
    pub fn flush_memtable(&mut self) -> Result<Option<u64>> {
        if self.memtable.is_empty() {
            return Ok(None);
        }
        let seg_id = self.manifest.next_segment_id;
        let fname = format!("sst-{seg_id:08}.sst");
        let entries = std::mem::take(&mut self.memtable);
        let segment = SsTableSegment::new(seg_id, 0, entries);
        write_bytes_atomic(&self.dir.join(&fname), &segment.encode_bytes())?;

        self.manifest.next_segment_id += 1;
        self.manifest.l0_files.push(fname);
        self.manifest.flushes += 1;
        write_manifest_atomic(&self.dir, &self.manifest)?;

        // WAL só é limpo/compactado DEPOIS que o .sst foi registrado duravelmente no MANIFEST.
        self.wal.clear()?;
        let _ = self.wal.compact()?;

        if self.manifest.l0_files.len() >= self.l0_compaction_trigger {
            self.compact_l0_to_l1()?;
        }
        Ok(Some(seg_id))
    }

    /// Compacta todos os `.sst` de L0 com L1 em um novo `.sst` de L1 sem tombstones,
    /// atualiza `manifest.json` atomicamente e remove os `.sst` antigos somente após o commit.
    pub fn compact_l0_to_l1(&mut self) -> Result<usize> {
        if self.manifest.l0_files.is_empty() {
            return Ok(0);
        }
        let l0_count = self.manifest.l0_files.len();
        let old_l1 = self.manifest.l1_files.clone();
        let old_l0 = self.manifest.l0_files.clone();

        let mut merged: BTreeMap<Vec<u8>, LsmEntry> = BTreeMap::new();
        for fname in &old_l1 {
            let seg = self.load_segment(fname)?;
            for (k, entry) in seg.entries {
                merged.insert(k, entry);
            }
        }
        for fname in &old_l0 {
            let seg = self.load_segment(fname)?;
            for (k, entry) in seg.entries {
                merged.insert(k, entry);
            }
        }

        let mut purged = 0u64;
        let mut live = BTreeMap::new();
        for (k, entry) in merged {
            match entry {
                LsmEntry::Value(v) => {
                    live.insert(k, LsmEntry::Value(v));
                }
                LsmEntry::Tombstone => {
                    purged += 1;
                }
            }
        }

        let new_l1_files = if live.is_empty() {
            Vec::new()
        } else {
            let new_id = self.manifest.next_segment_id;
            self.manifest.next_segment_id += 1;
            let new_fname = format!("sst-{new_id:08}.sst");
            let new_seg = SsTableSegment::new(new_id, 1, live);
            write_bytes_atomic(&self.dir.join(&new_fname), &new_seg.encode_bytes())?;
            vec![new_fname]
        };

        self.manifest.l0_files.clear();
        self.manifest.l1_files = new_l1_files;
        self.manifest.compactions += 1;
        self.manifest.tombstones_purged += purged;
        write_manifest_atomic(&self.dir, &self.manifest)?;

        for obsolete in old_l0.iter().chain(old_l1.iter()) {
            let _ = std::fs::remove_file(self.dir.join(obsolete));
        }

        Ok(l0_count)
    }

    /// Conta todas as chaves vivas mesclando L1, L0 e MemTable.
    pub fn count_live_keys(&self) -> Result<usize> {
        let mut merged: BTreeMap<Vec<u8>, bool> = BTreeMap::new();
        for fname in self.manifest.l1_files.iter().chain(self.manifest.l0_files.iter()) {
            let seg = self.load_segment(fname)?;
            for (k, e) in seg.entries {
                merged.insert(k, !e.is_tombstone());
            }
        }
        for (k, e) in &self.memtable {
            merged.insert(k.clone(), !e.is_tombstone());
        }
        Ok(merged.values().filter(|alive| **alive).count())
    }

    /// Limpa completamente o estado em disco (MemTable, WAL, `.sst` e `manifest.json`).
    pub fn clear(&mut self) -> Result<()> {
        let obsolete: Vec<String> = self
            .manifest
            .l0_files
            .iter()
            .chain(self.manifest.l1_files.iter())
            .cloned()
            .collect();
        self.memtable.clear();
        self.cache.clear();
        self.manifest.l0_files.clear();
        self.manifest.l1_files.clear();
        write_manifest_atomic(&self.dir, &self.manifest)?;
        self.wal.clear()?;
        let _ = self.wal.compact()?;
        for fname in obsolete {
            let _ = std::fs::remove_file(self.dir.join(fname));
        }
        Ok(())
    }

    /// Garante durabilidade fazendo flush da MemTable e `fsync` do WAL.
    pub fn flush(&mut self) -> Result<()> {
        self.flush_memtable()?;
        self.wal.sync()?;
        Ok(())
    }

    fn load_segment(&self, fname: &str) -> Result<SsTableSegment> {
        let bytes = std::fs::read(self.dir.join(fname))?;
        SsTableSegment::decode_bytes(&bytes)
    }
}

fn encode_key<K: Serialize>(key: &K) -> Result<Vec<u8>> {
    bincode::serialize(key).map_err(|e| StreamError::Serialization(e.to_string()))
}

fn encode_val<V: Serialize>(val: &V) -> Result<Vec<u8>> {
    bincode::serialize(val).map_err(|e| StreamError::Serialization(e.to_string()))
}

fn decode_val<V: DeserializeOwned>(bytes: &[u8]) -> Result<V> {
    bincode::deserialize(bytes).map_err(|e| StreamError::Serialization(e.to_string()))
}

fn write_bytes_atomic(target: &Path, bytes: &[u8]) -> Result<()> {
    let tmp = target.with_extension("tmp");
    {
        let mut f = File::create(&tmp)?;
        f.write_all(bytes)?;
        f.sync_all()?;
    }
    rename_durable(&tmp, target)?;
    Ok(())
}

fn write_manifest_atomic(dir: &Path, manifest: &DiskLsmManifest) -> Result<()> {
    let bytes = serde_json::to_vec_pretty(manifest)?;
    write_bytes_atomic(&dir.join("manifest.json"), &bytes)
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    #[test]
    fn disk_lsm_persists_sst_files_and_reopens_without_wal_replay() {
        let dir = tempdir().unwrap();
        {
            let mut db: DiskLsmStateBackend<String, i64> =
                DiskLsmStateBackend::open(dir.path(), 4, 2, 16).unwrap();
            for i in 0..10 {
                db.put(format!("k{i:02}"), i * 10).unwrap();
            }
            db.remove(&"k03".to_string()).unwrap();
            db.flush().unwrap();
            assert!(db.stats().flushes >= 2);
            assert!(db.stats().compactions >= 1);
            assert_eq!(db.get_owned(&"k03".to_string()).unwrap(), None);
            assert_eq!(db.get_owned(&"k09".to_string()).unwrap(), Some(90));
        }

        // Reabre a partir de manifest.json + arquivos .sst em disco.
        let mut reopened: DiskLsmStateBackend<String, i64> =
            DiskLsmStateBackend::open(dir.path(), 4, 2, 4).unwrap();
        assert_eq!(reopened.count_live_keys().unwrap(), 9);
        assert_eq!(reopened.get_owned(&"k00".to_string()).unwrap(), Some(0));
        assert_eq!(reopened.get_owned(&"k03".to_string()).unwrap(), None);
        assert_eq!(reopened.get_owned(&"k09".to_string()).unwrap(), Some(90));
        // Segunda leitura da mesma chave deve acertar o cache LRU.
        assert_eq!(reopened.get_owned(&"k09".to_string()).unwrap(), Some(90));
        assert!(reopened.stats().cache_hits >= 1);
    }

    #[test]
    fn disk_lsm_detects_corrupted_sst_on_reopen() {
        let dir = tempdir().unwrap();
        let sst_name = {
            let mut db: DiskLsmStateBackend<String, i64> =
                DiskLsmStateBackend::open(dir.path(), 2, 8, 8).unwrap();
            db.put("a".to_string(), 1).unwrap();
            db.put("b".to_string(), 2).unwrap();
            db.manifest().l0_files[0].clone()
        };

        let sst_path = dir.path().join(&sst_name);
        let mut bytes = std::fs::read(&sst_path).unwrap();
        let mid = bytes.len() / 2;
        bytes[mid] ^= 0xFF;
        std::fs::write(&sst_path, &bytes).unwrap();

        let err = DiskLsmStateBackend::<String, i64>::open(dir.path(), 2, 8, 8);
        assert!(err.is_err());
    }
}
