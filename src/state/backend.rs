//! Trait unificado de backend de estado particionado por chave ([`StateBackend`])
//! e implementações para memória ([`KeyedState`]) e arquivo durável
//! ([`DurableKeyedState`], WAL v1).
//!
//! Atende ao requisito `AC-STATE-FILE` do `qa/CANONICAL-AC-PACK.md`.
//!
//! **Atenção à resolução de métodos:** `DurableKeyedState` tem um método
//! inerente `get` que retorna `Result<Option<V>>`; para obter `Option<&V>` via
//! o trait use `StateBackend::get(&backend, &k)` (ou código genérico sobre
//! `B: StateBackend<K, V>`).

use std::fmt::Debug;
use std::hash::Hash;
use std::path::Path;

use serde::de::DeserializeOwned;
use serde::Serialize;

use crate::error::StreamError;
use crate::state::durable::DurableKeyedState;
use crate::state::keyed::KeyedState;

/// Contrato polimórfico para backends de estado keyed (`K -> V`).
///
/// Permite alternar entre armazenamento volátil em RAM ([`MemoryStateBackend`])
/// e persistente baseado em WAL ([`FileStateBackend`]). Mutações retornam
/// `Result` porque, no backend em arquivo, só são confirmadas após a gravação
/// (e o `fsync`, conforme a política) do registro no WAL.
pub trait StateBackend<K, V> {
    /// Referência ao valor associado a `key`, se existir.
    fn get(&self, key: &K) -> Option<&V>;

    /// Insere ou atualiza `key`; retorna o valor anterior, se havia.
    fn put(&mut self, key: K, value: V) -> Result<Option<V>, StreamError>;

    /// Remove `key`; retorna o valor associado, se havia.
    fn remove(&mut self, key: &K) -> Result<Option<V>, StreamError>;

    /// Se `key` está presente.
    fn contains_key(&self, key: &K) -> bool {
        self.get(key).is_some()
    }

    /// Número de chaves vivas.
    fn len(&self) -> usize;

    /// Se não há chaves vivas.
    fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Remove todas as chaves.
    fn clear(&mut self) -> Result<(), StreamError>;

    /// Garante a durabilidade das mutações já confirmadas (no backend em
    /// arquivo: `fsync` das escritas pendentes). No-op em memória.
    fn flush(&mut self) -> Result<(), StreamError> {
        Ok(())
    }
}

/// Alias semântico para o backend de estado em memória.
pub type MemoryStateBackend<K, V> = KeyedState<K, V>;

/// Alias semântico para o backend de estado persistente em arquivo (WAL).
pub type FileStateBackend<K, V> = DurableKeyedState<K, V>;

/// Alias compatível com a nomenclatura do Flink (`FsStateBackend`).
pub type FsStateBackend<K, V> = DurableKeyedState<K, V>;

impl<K, V> StateBackend<K, V> for KeyedState<K, V>
where
    K: Eq + Hash,
{
    fn get(&self, key: &K) -> Option<&V> {
        KeyedState::get(self, key)
    }

    fn put(&mut self, key: K, value: V) -> Result<Option<V>, StreamError> {
        Ok(KeyedState::insert(self, key, value))
    }

    fn remove(&mut self, key: &K) -> Result<Option<V>, StreamError> {
        Ok(KeyedState::remove(self, key))
    }

    fn contains_key(&self, key: &K) -> bool {
        KeyedState::contains_key(self, key)
    }

    fn len(&self) -> usize {
        KeyedState::len(self)
    }

    fn clear(&mut self) -> Result<(), StreamError> {
        KeyedState::clear_all(self);
        Ok(())
    }
}

impl<K, V> StateBackend<K, V> for DurableKeyedState<K, V>
where
    K: Eq + Hash + Clone + Serialize + DeserializeOwned + Debug,
    V: Clone + Serialize + DeserializeOwned + Debug,
{
    fn get(&self, key: &K) -> Option<&V> {
        self.get_ref(key)
    }

    fn put(&mut self, key: K, value: V) -> Result<Option<V>, StreamError> {
        DurableKeyedState::put(self, key, value)
    }

    fn remove(&mut self, key: &K) -> Result<Option<V>, StreamError> {
        DurableKeyedState::remove(self, key)
    }

    fn contains_key(&self, key: &K) -> bool {
        DurableKeyedState::contains_key(self, key)
    }

    fn len(&self) -> usize {
        DurableKeyedState::len(self)
    }

    fn clear(&mut self) -> Result<(), StreamError> {
        DurableKeyedState::clear(self)
    }

    fn flush(&mut self) -> Result<(), StreamError> {
        DurableKeyedState::sync(self)
    }
}

/// Abre um [`FileStateBackend`] (`DurableKeyedState`) em `path`, com as
/// políticas padrão (truncar cauda incompleta; `fsync` a cada escrita).
pub fn open_file_state_backend<K, V, P: AsRef<Path>>(
    path: P,
) -> Result<FileStateBackend<K, V>, StreamError>
where
    K: Eq + Hash + Clone + Serialize + DeserializeOwned + Debug,
    V: Clone + Serialize + DeserializeOwned + Debug,
{
    DurableKeyedState::open(path)
}

/// Backend de estado baseado em LSM-Tree (Log-Structured Merge-tree).
///
/// `new` cria um backend volátil para demos/testes. `open` mantém as mutações
/// em um WAL durável e reconstrói a árvore LSM ao reabrir. A cópia tipada em
/// memória é mantida para cumprir o contrato `StateBackend::get -> Option<&V>`.
#[derive(Debug)]
pub struct LsmStateBackend<K, V> {
    tree: crate::state::lsm::LsmStateTree,
    mem: std::collections::HashMap<K, V>,
    durable: Option<DurableKeyedState<K, V>>,
    memtable_capacity: usize,
    l0_compaction_trigger: usize,
}

impl<K, V> LsmStateBackend<K, V>
where
    K: Eq + Hash + Clone + Serialize + DeserializeOwned,
    V: Clone + Serialize + DeserializeOwned,
{
    /// Cria um novo `LsmStateBackend` com capacidade de MemTable e limiar de compactação L0.
    pub fn new(memtable_capacity: usize, l0_compaction_trigger: usize) -> Self {
        Self {
            tree: crate::state::lsm::LsmStateTree::new(memtable_capacity, l0_compaction_trigger),
            mem: std::collections::HashMap::new(),
            durable: None,
            memtable_capacity,
            l0_compaction_trigger,
        }
    }

    /// Abre um backend LSM persistente. O WAL é a fonte de recuperação; a
    /// árvore LSM e o índice tipado são reconstruídos a partir dos registros vivos.
    pub fn open<P: AsRef<Path>>(
        path: P,
        memtable_capacity: usize,
        l0_compaction_trigger: usize,
    ) -> Result<Self, StreamError>
    where
        K: Debug,
        V: Debug,
    {
        let durable: DurableKeyedState<K, V> = DurableKeyedState::open(path)?;
        let mut backend = Self::new(memtable_capacity, l0_compaction_trigger);
        for (key, value) in durable.iter() {
            let key_bytes =
                bincode::serialize(key).map_err(|e| StreamError::Serialization(e.to_string()))?;
            let val_bytes =
                bincode::serialize(value).map_err(|e| StreamError::Serialization(e.to_string()))?;
            backend.tree.put(key_bytes, val_bytes);
            backend.mem.insert(key.clone(), value.clone());
        }
        backend.tree.flush();
        backend.tree.compact_l0_to_l1();
        backend.durable = Some(durable);
        Ok(backend)
    }

    /// Retorna uma referência à árvore LSM subjacente.
    pub fn tree(&self) -> &crate::state::lsm::LsmStateTree {
        &self.tree
    }

    /// Retorna acesso mutável à árvore subjacente.
    ///
    /// Mutações diretas não atualizam o índice tipado nem o WAL; use apenas
    /// para diagnóstico/testes, não para alterar estado persistente.
    pub fn tree_mut(&mut self) -> &mut crate::state::lsm::LsmStateTree {
        &mut self.tree
    }

    /// Retorna uma cópia das métricas acumuladas de operações na LSM-Tree.
    pub fn metrics(&self) -> crate::state::lsm::LsmMetrics {
        self.tree.metrics()
    }

    /// Executa varredura por prefixo na árvore LSM.
    pub fn scan_prefix(&self, prefix: &[u8]) -> Vec<(Vec<u8>, Vec<u8>)> {
        self.tree.scan_prefix(prefix)
    }

    /// Executa varredura por intervalo [start, end) na árvore LSM.
    pub fn range_scan(&self, start: &[u8], end: &[u8]) -> Vec<(Vec<u8>, Vec<u8>)> {
        self.tree.range_scan(start, end)
    }

    /// Caminho do WAL, ou `None` no modo volátil.
    pub fn persistent_path(&self) -> Option<&Path> {
        self.durable.as_ref().map(|durable| durable.path())
    }
}

impl<K, V> StateBackend<K, V> for LsmStateBackend<K, V>
where
    K: Eq + Hash + Clone + Serialize + DeserializeOwned + Debug,
    V: Clone + Serialize + DeserializeOwned + Debug,
{
    fn get(&self, key: &K) -> Option<&V> {
        self.mem.get(key)
    }

    fn put(&mut self, key: K, value: V) -> Result<Option<V>, StreamError> {
        let key_bytes =
            bincode::serialize(&key).map_err(|e| StreamError::Serialization(e.to_string()))?;
        let val_bytes =
            bincode::serialize(&value).map_err(|e| StreamError::Serialization(e.to_string()))?;
        if let Some(durable) = self.durable.as_mut() {
            durable.put(key.clone(), value.clone())?;
        }
        self.tree.put(key_bytes, val_bytes);
        Ok(self.mem.insert(key, value))
    }

    fn remove(&mut self, key: &K) -> Result<Option<V>, StreamError> {
        let key_bytes =
            bincode::serialize(key).map_err(|e| StreamError::Serialization(e.to_string()))?;
        let old = match self.durable.as_mut() {
            Some(durable) => durable.remove(key)?,
            None => self.mem.get(key).cloned(),
        };
        self.tree.delete(key_bytes);
        self.mem.remove(key);
        Ok(old)
    }

    fn contains_key(&self, key: &K) -> bool {
        self.mem.contains_key(key)
    }

    fn len(&self) -> usize {
        self.mem.len()
    }

    fn clear(&mut self) -> Result<(), StreamError> {
        if let Some(durable) = self.durable.as_mut() {
            durable.clear()?;
        }
        self.tree = crate::state::lsm::LsmStateTree::new(
            self.memtable_capacity,
            self.l0_compaction_trigger,
        );
        self.mem.clear();
        Ok(())
    }

    fn flush(&mut self) -> Result<(), StreamError> {
        self.tree.flush();
        self.tree.compact_l0_to_l1();
        if let Some(durable) = self.durable.as_mut() {
            durable.sync()?;
        }
        Ok(())
    }
}

/// Cria um backend LSM volátil com capacidade padrão de MemTable (64) e limiar L0 (4).
pub fn open_lsm_state_backend<K, V>() -> LsmStateBackend<K, V>
where
    K: Eq + Hash + Clone + Serialize + DeserializeOwned,
    V: Clone + Serialize + DeserializeOwned,
{
    LsmStateBackend::new(64, 4)
}

/// Abre um [`LsmStateBackend`] persistente com capacidades padrão (64/4).
pub fn open_persistent_lsm_state_backend<K, V, P: AsRef<Path>>(
    path: P,
) -> Result<LsmStateBackend<K, V>, StreamError>
where
    K: Eq + Hash + Clone + Serialize + DeserializeOwned + Debug,
    V: Clone + Serialize + DeserializeOwned + Debug,
{
    LsmStateBackend::open(path, 64, 4)
}


/// Contrato polimórfico owned (`get_owned -> Result<Option<V>>`) para backends
/// em disco que não precisam espelhar 100% dos valores em RAM para devolver `&V`.
pub trait OwnedStateBackend<K, V> {
    /// Lê o valor associado a `key` (pode consultar disco/cache LRU).
    fn get_owned(&mut self, key: &K) -> Result<Option<V>, StreamError>;

    /// Insere ou atualiza `key`, retornando o valor anterior se existia.
    fn put_owned(&mut self, key: K, value: V) -> Result<Option<V>, StreamError>;

    /// Remove `key`, retornando o valor anterior se existia.
    fn remove_owned(&mut self, key: &K) -> Result<Option<V>, StreamError>;

    /// Limpa todas as chaves.
    fn clear_owned(&mut self) -> Result<(), StreamError>;

    /// Persiste/sincroniza mutações pendentes.
    fn flush_owned(&mut self) -> Result<(), StreamError> {
        Ok(())
    }
}

impl<K, V> OwnedStateBackend<K, V> for KeyedState<K, V>
where
    K: Eq + Hash,
    V: Clone,
{
    fn get_owned(&mut self, key: &K) -> Result<Option<V>, StreamError> {
        Ok(KeyedState::get(self, key).cloned())
    }

    fn put_owned(&mut self, key: K, value: V) -> Result<Option<V>, StreamError> {
        Ok(KeyedState::insert(self, key, value))
    }

    fn remove_owned(&mut self, key: &K) -> Result<Option<V>, StreamError> {
        Ok(KeyedState::remove(self, key))
    }

    fn clear_owned(&mut self) -> Result<(), StreamError> {
        KeyedState::clear_all(self);
        Ok(())
    }
}

impl<K, V> OwnedStateBackend<K, V> for DurableKeyedState<K, V>
where
    K: Eq + Hash + Clone + Serialize + DeserializeOwned + Debug,
    V: Clone + Serialize + DeserializeOwned + Debug,
{
    fn get_owned(&mut self, key: &K) -> Result<Option<V>, StreamError> {
        DurableKeyedState::get(self, key)
    }

    fn put_owned(&mut self, key: K, value: V) -> Result<Option<V>, StreamError> {
        DurableKeyedState::put(self, key, value)
    }

    fn remove_owned(&mut self, key: &K) -> Result<Option<V>, StreamError> {
        DurableKeyedState::remove(self, key)
    }

    fn clear_owned(&mut self) -> Result<(), StreamError> {
        DurableKeyedState::clear(self)
    }

    fn flush_owned(&mut self) -> Result<(), StreamError> {
        DurableKeyedState::sync(self)
    }
}

impl<K, V> OwnedStateBackend<K, V> for LsmStateBackend<K, V>
where
    K: Eq + Hash + Clone + Serialize + DeserializeOwned + Debug,
    V: Clone + Serialize + DeserializeOwned + Debug,
{
    fn get_owned(&mut self, key: &K) -> Result<Option<V>, StreamError> {
        Ok(self.mem.get(key).cloned())
    }

    fn put_owned(&mut self, key: K, value: V) -> Result<Option<V>, StreamError> {
        StateBackend::put(self, key, value)
    }

    fn remove_owned(&mut self, key: &K) -> Result<Option<V>, StreamError> {
        StateBackend::remove(self, key)
    }

    fn clear_owned(&mut self) -> Result<(), StreamError> {
        StateBackend::clear(self)
    }

    fn flush_owned(&mut self) -> Result<(), StreamError> {
        StateBackend::flush(self)
    }
}

impl<K, V> OwnedStateBackend<K, V> for crate::state::lsm_disk::DiskLsmStateBackend<K, V>
where
    K: Eq + Hash + Clone + Serialize + DeserializeOwned + Debug,
    V: Clone + Serialize + DeserializeOwned + Debug,
{
    fn get_owned(&mut self, key: &K) -> Result<Option<V>, StreamError> {
        crate::state::lsm_disk::DiskLsmStateBackend::get_owned(self, key)
    }

    fn put_owned(&mut self, key: K, value: V) -> Result<Option<V>, StreamError> {
        crate::state::lsm_disk::DiskLsmStateBackend::put(self, key, value)
    }

    fn remove_owned(&mut self, key: &K) -> Result<Option<V>, StreamError> {
        crate::state::lsm_disk::DiskLsmStateBackend::remove(self, key)
    }

    fn clear_owned(&mut self) -> Result<(), StreamError> {
        crate::state::lsm_disk::DiskLsmStateBackend::clear(self)
    }

    fn flush_owned(&mut self) -> Result<(), StreamError> {
        crate::state::lsm_disk::DiskLsmStateBackend::flush(self)
    }
}

/// Abre um [`crate::state::DiskLsmStateBackend`] real em disco (`.sst` + `manifest.json` + WAL + cache LRU).
pub fn open_disk_lsm_state_backend<K, V, P: AsRef<Path>>(
    dir: P,
) -> Result<crate::state::lsm_disk::DiskLsmStateBackend<K, V>, StreamError>
where
    K: Eq + Hash + Clone + Serialize + DeserializeOwned + Debug,
    V: Clone + Serialize + DeserializeOwned + Debug,
{
    crate::state::lsm_disk::DiskLsmStateBackend::open(dir, 64, 4, 1024)
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    fn k(s: &str) -> String {
        s.to_string()
    }

    fn exercise_backend<B: StateBackend<String, i64>>(backend: &mut B) {
        assert!(backend.is_empty());
        assert_eq!(backend.put(k("alpha"), 10).unwrap(), None);
        assert_eq!(backend.put(k("beta"), 20).unwrap(), None);
        assert_eq!(backend.len(), 2);
        assert!(backend.contains_key(&k("alpha")));
        assert_eq!(backend.get(&k("alpha")), Some(&10));

        assert_eq!(backend.put(k("alpha"), 42).unwrap(), Some(10));
        assert_eq!(backend.get(&k("alpha")), Some(&42));

        assert_eq!(backend.remove(&k("beta")).unwrap(), Some(20));
        assert_eq!(backend.remove(&k("beta")).unwrap(), None);
        assert_eq!(backend.len(), 1);
        backend.flush().unwrap();
    }

    #[test]
    fn state_backend_memory_and_durable_file_roundtrip() {
        let mut mem: MemoryStateBackend<String, i64> = KeyedState::new();
        exercise_backend(&mut mem);
        assert_eq!(StateBackend::get(&mem, &k("alpha")), Some(&42));

        let dir = tempdir().unwrap();
        let wal_path = dir.path().join("state_backend.wal");
        {
            let mut file_backend: FileStateBackend<String, i64> =
                open_file_state_backend(&wal_path).unwrap();
            exercise_backend(&mut file_backend);
        }

        let reopened: FileStateBackend<String, i64> = open_file_state_backend(&wal_path).unwrap();
        assert_eq!(StateBackend::len(&reopened), 1);
        assert_eq!(StateBackend::get(&reopened, &k("alpha")), Some(&42));
        assert_eq!(StateBackend::get(&reopened, &k("beta")), None);
    }

    #[test]
    fn file_state_backend_durable_clear_survives_reopen() {
        let dir = tempdir().unwrap();
        let wal_path = dir.path().join("clear_backend.wal");
        {
            let mut backend: FsStateBackend<String, String> =
                open_file_state_backend(&wal_path).unwrap();
            StateBackend::put(&mut backend, k("k1"), k("v1")).unwrap();
            StateBackend::put(&mut backend, k("k2"), k("v2")).unwrap();
            backend.compact().unwrap();
            assert_eq!(StateBackend::len(&backend), 2);

            StateBackend::clear(&mut backend).unwrap();
            assert!(StateBackend::is_empty(&backend));
            StateBackend::put(&mut backend, k("k3"), k("v3")).unwrap();
        }
        let backend: FsStateBackend<String, String> = open_file_state_backend(&wal_path).unwrap();
        assert_eq!(StateBackend::len(&backend), 1);
        assert_eq!(StateBackend::get(&backend, &k("k3")), Some(&k("v3")));
    }

    #[test]
    fn lsm_state_backend_exercise() {
        let mut backend: LsmStateBackend<String, i64> = open_lsm_state_backend();
        exercise_backend(&mut backend);
        assert!(backend.tree().segment_count() > 0);
    }

    #[test]
    fn persistent_lsm_backend_reopens_updates_deletes_and_clear() {
        let dir = tempdir().unwrap();
        let wal_path = dir.path().join("lsm.wal");
        {
            let mut backend: LsmStateBackend<String, i64> =
                LsmStateBackend::open(&wal_path, 2, 2).unwrap();
            backend.put(k("alpha"), 10).unwrap();
            backend.put(k("beta"), 20).unwrap();
            backend.put(k("alpha"), 42).unwrap();
            backend.remove(&k("beta")).unwrap();
            backend.flush().unwrap();
        }

        {
            let mut backend: LsmStateBackend<String, i64> =
                LsmStateBackend::open(&wal_path, 2, 2).unwrap();
            assert_eq!(backend.get(&k("alpha")), Some(&42));
            assert_eq!(backend.get(&k("beta")), None);
            assert!(backend.tree().segment_count() > 0);
            backend.clear().unwrap();
            backend.put(k("gamma"), 7).unwrap();
            backend.flush().unwrap();
        }

        let backend: LsmStateBackend<String, i64> = LsmStateBackend::open(&wal_path, 2, 2).unwrap();
        assert_eq!(backend.len(), 1);
        assert_eq!(backend.get(&k("gamma")), Some(&7));
        assert_eq!(backend.get(&k("alpha")), None);
    }
}
