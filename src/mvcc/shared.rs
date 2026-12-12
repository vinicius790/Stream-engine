//! Wrapper thread-safe (`Arc<RwLock<..>>`) sobre [`MvccStore`].

use std::ops::Bound;
use std::sync::{Arc, RwLock, RwLockReadGuard, RwLockWriteGuard};

use super::store::{GcStats, MvccStore, StoreStats};
use super::{LogicalOracle, MvccConfig, MvccError, Oracle, Result, Ts, TxnId};

/// Store multi-versão compartilhável entre threads. Clonar é barato (conta de referência).
#[derive(Debug)]
pub struct SharedStore<O: Oracle = LogicalOracle> {
    inner: Arc<RwLock<MvccStore<O>>>,
}

impl<O: Oracle> Clone for SharedStore<O> {
    fn clone(&self) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
        }
    }
}

impl SharedStore<LogicalOracle> {
    /// Cria um store compartilhado com oráculo lógico.
    pub fn new(config: MvccConfig) -> Result<Self> {
        Ok(Self::from_store(MvccStore::new(config)?))
    }

    /// Cria um store compartilhado com a configuração padrão.
    pub fn with_defaults() -> Self {
        Self::from_store(MvccStore::default())
    }
}

impl<O: Oracle> SharedStore<O> {
    /// Envolve um store existente.
    pub fn from_store(store: MvccStore<O>) -> Self {
        Self {
            inner: Arc::new(RwLock::new(store)),
        }
    }

    fn read(&self) -> Result<RwLockReadGuard<'_, MvccStore<O>>> {
        self.inner.read().map_err(|_| MvccError::Poisoned)
    }

    fn write(&self) -> Result<RwLockWriteGuard<'_, MvccStore<O>>> {
        self.inner.write().map_err(|_| MvccError::Poisoned)
    }

    /// Inicia uma transação de leitura/escrita (aborta automaticamente ao sair de escopo).
    pub fn begin(&self) -> Result<SharedTxn<O>> {
        let id = self.write()?.begin()?;
        Ok(SharedTxn {
            store: self.clone(),
            id,
            done: false,
        })
    }

    /// Inicia um snapshot somente-leitura (liberado ao sair de escopo).
    pub fn snapshot(&self) -> Result<SharedTxn<O>> {
        let id = self.write()?.snapshot()?;
        Ok(SharedTxn {
            store: self.clone(),
            id,
            done: false,
        })
    }

    /// Executa coleta de lixo.
    pub fn gc(&self) -> Result<GcStats> {
        Ok(self.write()?.gc())
    }

    /// Leitura do estado confirmado mais recente.
    pub fn get_committed(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        Ok(self.read()?.get_committed(key))
    }

    /// Estatísticas instantâneas.
    pub fn stats(&self) -> Result<StoreStats> {
        Ok(self.read()?.stats())
    }

    /// Número de versões retidas para a chave.
    pub fn version_count(&self, key: &[u8]) -> Result<usize> {
        Ok(self.read()?.version_count(key))
    }
}

/// Transação ou snapshot sobre um [`SharedStore`]; aborta no `Drop` se não finalizada.
#[derive(Debug)]
pub struct SharedTxn<O: Oracle = LogicalOracle> {
    store: SharedStore<O>,
    id: TxnId,
    done: bool,
}

impl<O: Oracle> SharedTxn<O> {
    /// Identificador da transação.
    pub fn id(&self) -> TxnId {
        self.id
    }

    /// Timestamp de leitura.
    pub fn read_ts(&self) -> Result<Ts> {
        self.store.read()?.read_ts(self.id)
    }

    /// Lê uma chave no snapshot.
    pub fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        self.store.read()?.get(self.id, key)
    }

    /// Bufferiza uma escrita.
    pub fn put(&mut self, key: &[u8], value: &[u8]) -> Result<()> {
        self.store.write()?.put(self.id, key, value)
    }

    /// Bufferiza uma remoção.
    pub fn delete(&mut self, key: &[u8]) -> Result<()> {
        self.store.write()?.delete(self.id, key)
    }

    /// Varredura por intervalo no snapshot.
    #[allow(clippy::type_complexity)]
    pub fn scan(
        &self,
        start: Bound<&[u8]>,
        end: Bound<&[u8]>,
        limit: Option<usize>,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
        self.store.read()?.scan(self.id, start, end, limit)
    }

    /// Confirma a transação.
    pub fn commit(mut self) -> Result<Ts> {
        self.done = true;
        self.store.write()?.commit(self.id)
    }

    /// Aborta explicitamente.
    pub fn abort(mut self) -> Result<()> {
        self.done = true;
        self.store.write()?.abort(self.id)
    }
}

impl<O: Oracle> Drop for SharedTxn<O> {
    fn drop(&mut self) {
        if !self.done {
            if let Ok(mut g) = self.store.inner.write() {
                let _ = g.abort(self.id);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::thread;

    #[test]
    fn roundtrip() {
        let s = SharedStore::with_defaults();
        let mut t = s.begin().unwrap();
        t.put(b"k", b"v").unwrap();
        assert_eq!(t.get(b"k").unwrap(), Some(b"v".to_vec()));
        assert_eq!(t.commit().unwrap(), 1);
        assert_eq!(s.get_committed(b"k").unwrap(), Some(b"v".to_vec()));
    }

    #[test]
    fn drop_releases_snapshot() {
        let s = SharedStore::with_defaults();
        {
            let _snap = s.snapshot().unwrap();
            assert_eq!(s.stats().unwrap().active_txns, 1);
        }
        assert_eq!(s.stats().unwrap().active_txns, 0);
    }

    #[test]
    fn explicit_abort_and_scan() {
        let s = SharedStore::with_defaults();
        let mut t = s.begin().unwrap();
        t.put(b"a", b"1").unwrap();
        t.put(b"b", b"2").unwrap();
        let rows = t.scan(Bound::Unbounded, Bound::Unbounded, None).unwrap();
        assert_eq!(rows.len(), 2);
        t.abort().unwrap();
        assert_eq!(s.stats().unwrap().total_versions, 0);
    }

    fn decode(v: &[u8]) -> u64 {
        let mut b = [0u8; 8];
        b.copy_from_slice(v);
        u64::from_le_bytes(b)
    }

    #[test]
    fn concurrent_counter_with_retry_is_exact() {
        let s = SharedStore::with_defaults();
        let mut t = s.begin().unwrap();
        t.put(b"c", &0u64.to_le_bytes()).unwrap();
        t.commit().unwrap();
        let mut handles = Vec::new();
        for _ in 0..4 {
            let s = s.clone();
            handles.push(thread::spawn(move || {
                for _ in 0..25 {
                    loop {
                        let mut t = s.begin().unwrap();
                        let n = decode(&t.get(b"c").unwrap().unwrap()) + 1;
                        t.put(b"c", &n.to_le_bytes()).unwrap();
                        match t.commit() {
                            Ok(_) => break,
                            Err(MvccError::Conflict { .. }) => continue,
                            Err(e) => panic!("erro inesperado: {e}"),
                        }
                    }
                    s.gc().unwrap();
                }
            }));
        }
        for h in handles {
            h.join().unwrap();
        }
        let v = s.get_committed(b"c").unwrap().unwrap();
        assert_eq!(decode(&v), 100);
    }

    #[test]
    fn clone_shares_state() {
        let a = SharedStore::with_defaults();
        let b = a.clone();
        let mut t = a.begin().unwrap();
        t.put(b"k", b"v").unwrap();
        t.commit().unwrap();
        assert_eq!(b.get_committed(b"k").unwrap(), Some(b"v".to_vec()));
        assert_eq!(b.version_count(b"k").unwrap(), 1);
    }
}
