//! Núcleo single-thread do store multi-versão.

use std::collections::{BTreeMap, HashMap};
use std::ops::Bound;

use super::{LogicalOracle, MvccConfig, MvccError, Oracle, Result, Ts, TxnId};

type Versions = BTreeMap<Ts, Option<Vec<u8>>>;

/// Estado interno de uma transação ou snapshot.
#[derive(Debug, Clone, PartialEq, Eq)]
struct TxnState {
    read_ts: Ts,
    read_only: bool,
    writes: BTreeMap<Vec<u8>, Option<Vec<u8>>>,
}

/// Resultado de uma coleta de lixo.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct GcStats {
    /// Versões removidas.
    pub versions_removed: usize,
    /// Chaves removidas por ficarem sem versões visíveis.
    pub keys_removed: usize,
    /// Marca d'água usada (snapshot ativo mais antigo).
    pub watermark: Ts,
}

/// Estatísticas instantâneas do store.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct StoreStats {
    /// Chaves com ao menos uma versão retida.
    pub keys: usize,
    /// Total de versões retidas (incluindo tombstones).
    pub total_versions: usize,
    /// Transações e snapshots ativos.
    pub active_txns: usize,
    /// Timestamp do último commit.
    pub last_commit: Ts,
    /// Marca d'água atual de GC.
    pub watermark: Ts,
}

/// Store multi-versão com isolamento por snapshot (single-thread).
///
/// Para uso concorrente, veja [`super::SharedStore`].
#[derive(Debug, Clone)]
pub struct MvccStore<O: Oracle = LogicalOracle> {
    config: MvccConfig,
    oracle: O,
    data: BTreeMap<Vec<u8>, Versions>,
    txns: HashMap<TxnId, TxnState>,
    snapshots: BTreeMap<Ts, usize>,
    next_txn: TxnId,
    last_commit: Ts,
    total_versions: usize,
    commits_since_gc: u64,
}

impl Default for MvccStore<LogicalOracle> {
    fn default() -> Self {
        Self {
            config: MvccConfig::default(),
            oracle: LogicalOracle::default(),
            data: BTreeMap::new(),
            txns: HashMap::new(),
            snapshots: BTreeMap::new(),
            next_txn: 1,
            last_commit: 0,
            total_versions: 0,
            commits_since_gc: 0,
        }
    }
}

impl MvccStore<LogicalOracle> {
    /// Cria um store com oráculo lógico padrão.
    pub fn new(config: MvccConfig) -> Result<Self> {
        Self::with_oracle(config, LogicalOracle::default())
    }
}

/// Verifica se os limites são aceitos por `BTreeMap::range` (que entra em pânico caso contrário).
fn bounds_valid(start: &Bound<&[u8]>, end: &Bound<&[u8]>) -> bool {
    let (a, a_excl) = match start {
        Bound::Included(a) => (*a, false),
        Bound::Excluded(a) => (*a, true),
        Bound::Unbounded => return true,
    };
    let (b, b_excl) = match end {
        Bound::Included(b) => (*b, false),
        Bound::Excluded(b) => (*b, true),
        Bound::Unbounded => return true,
    };
    a < b || (a == b && !(a_excl && b_excl))
}

/// Versão visível em `ts`: a mais nova com `commit_ts <= ts`.
fn visible(versions: &Versions, ts: Ts) -> Option<&Vec<u8>> {
    versions
        .range(..=ts)
        .next_back()
        .and_then(|(_, v)| v.as_ref())
}

/// Remove versões inalcançáveis a partir da marca d'água. Devolve quantas removeu.
fn gc_versions(versions: &mut Versions, watermark: Ts) -> usize {
    let Some(&keep_ts) = versions.range(..=watermark).next_back().map(|(t, _)| t) else {
        return 0;
    };
    let keep = versions.split_off(&keep_ts);
    let mut removed = versions.len();
    *versions = keep;
    if matches!(versions.get(&keep_ts), Some(None)) {
        versions.remove(&keep_ts);
        removed += 1;
    }
    removed
}

impl<O: Oracle> MvccStore<O> {
    /// Cria um store com oráculo injetado.
    pub fn with_oracle(config: MvccConfig, oracle: O) -> Result<Self> {
        config.validate()?;
        let last_commit = oracle.last_ts();
        Ok(Self {
            config,
            oracle,
            data: BTreeMap::new(),
            txns: HashMap::new(),
            snapshots: BTreeMap::new(),
            next_txn: 1,
            last_commit,
            total_versions: 0,
            commits_since_gc: 0,
        })
    }

    /// Configuração em uso.
    pub fn config(&self) -> &MvccConfig {
        &self.config
    }

    /// Timestamp do último commit.
    pub fn last_commit_ts(&self) -> Ts {
        self.last_commit
    }

    fn open(&mut self, read_only: bool) -> Result<TxnId> {
        if self.txns.len() >= self.config.max_active_txns {
            return Err(MvccError::TooManyTxns {
                cap: self.config.max_active_txns,
            });
        }
        let id = self.next_txn;
        self.next_txn = id.checked_add(1).ok_or(MvccError::Overflow)?;
        let read_ts = self.last_commit;
        *self.snapshots.entry(read_ts).or_insert(0) += 1;
        self.txns.insert(
            id,
            TxnState {
                read_ts,
                read_only,
                writes: BTreeMap::new(),
            },
        );
        Ok(id)
    }

    /// Inicia uma transação de leitura/escrita sobre o estado confirmado atual.
    pub fn begin(&mut self) -> Result<TxnId> {
        self.open(false)
    }

    /// Inicia um snapshot somente-leitura (estado consultável).
    pub fn snapshot(&mut self) -> Result<TxnId> {
        self.open(true)
    }

    /// Timestamp de leitura de uma transação ou snapshot.
    pub fn read_ts(&self, id: TxnId) -> Result<Ts> {
        self.txns
            .get(&id)
            .map(|t| t.read_ts)
            .ok_or(MvccError::UnknownTxn(id))
    }

    fn release(&mut self, read_ts: Ts) {
        if let Some(c) = self.snapshots.get_mut(&read_ts) {
            *c = c.saturating_sub(1);
            if *c == 0 {
                self.snapshots.remove(&read_ts);
            }
        }
    }

    /// Lê uma chave no snapshot da transação (enxerga as próprias escritas).
    pub fn get(&self, id: TxnId, key: &[u8]) -> Result<Option<Vec<u8>>> {
        let t = self.txns.get(&id).ok_or(MvccError::UnknownTxn(id))?;
        if let Some(w) = t.writes.get(key) {
            return Ok(w.clone());
        }
        Ok(self
            .data
            .get(key)
            .and_then(|v| visible(v, t.read_ts))
            .cloned())
    }

    /// Bufferiza uma escrita.
    pub fn put(&mut self, id: TxnId, key: &[u8], value: &[u8]) -> Result<()> {
        self.buffer(id, key, Some(value.to_vec()))
    }

    /// Bufferiza uma remoção (tombstone).
    pub fn delete(&mut self, id: TxnId, key: &[u8]) -> Result<()> {
        self.buffer(id, key, None)
    }

    fn buffer(&mut self, id: TxnId, key: &[u8], value: Option<Vec<u8>>) -> Result<()> {
        let cap = self.config.max_txn_writes;
        let t = self.txns.get_mut(&id).ok_or(MvccError::UnknownTxn(id))?;
        if t.read_only {
            return Err(MvccError::ReadOnly);
        }
        if !t.writes.contains_key(key) && t.writes.len() >= cap {
            return Err(MvccError::TxnWriteCap { cap });
        }
        t.writes.insert(key.to_vec(), value);
        Ok(())
    }

    /// Varredura ordenada por intervalo no snapshot da transação, incluindo suas escritas.
    ///
    /// `limit` limita o número de pares devolvidos.
    #[allow(clippy::type_complexity)]
    pub fn scan(
        &self,
        id: TxnId,
        start: Bound<&[u8]>,
        end: Bound<&[u8]>,
        limit: Option<usize>,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
        let t = self.txns.get(&id).ok_or(MvccError::UnknownTxn(id))?;
        if !bounds_valid(&start, &end) {
            return Err(MvccError::InvalidRange);
        }
        let mut merged: BTreeMap<Vec<u8>, Vec<u8>> = BTreeMap::new();
        for (k, versions) in self.data.range::<[u8], _>((start, end)) {
            if let Some(v) = visible(versions, t.read_ts) {
                merged.insert(k.clone(), v.clone());
            }
        }
        for (k, w) in t.writes.range::<[u8], _>((start, end)) {
            match w {
                Some(v) => {
                    merged.insert(k.clone(), v.clone());
                }
                None => {
                    merged.remove(k);
                }
            }
        }
        let n = limit.unwrap_or(usize::MAX);
        Ok(merged.into_iter().take(n).collect())
    }

    /// Descarta a transação e libera seu snapshot.
    pub fn abort(&mut self, id: TxnId) -> Result<()> {
        let t = self.txns.remove(&id).ok_or(MvccError::UnknownTxn(id))?;
        self.release(t.read_ts);
        Ok(())
    }

    /// Confirma a transação. Devolve o timestamp de commit (o `read_ts` se não houve escritas).
    ///
    /// Em qualquer erro a transação é encerrada (equivale a `abort`) e nada é aplicado.
    pub fn commit(&mut self, id: TxnId) -> Result<Ts> {
        let t = self.txns.remove(&id).ok_or(MvccError::UnknownTxn(id))?;
        self.release(t.read_ts);
        if t.writes.is_empty() {
            return Ok(t.read_ts);
        }
        // First-committer-wins.
        for key in t.writes.keys() {
            let newest = self
                .data
                .get(key)
                .and_then(|v| v.keys().next_back().copied());
            if matches!(newest, Some(ts) if ts > t.read_ts) {
                return Err(MvccError::Conflict { key: key.clone() });
            }
        }
        self.ensure_capacity(&t.writes)?;
        let ts = self.oracle.next_ts()?;
        if ts <= self.last_commit {
            return Err(MvccError::NonMonotonicOracle {
                last: self.last_commit,
                got: ts,
            });
        }
        for (key, value) in t.writes {
            self.data.entry(key).or_default().insert(ts, value);
            self.total_versions += 1;
        }
        self.last_commit = ts;
        self.commits_since_gc = self.commits_since_gc.saturating_add(1);
        if self.config.gc_every_commits > 0 && self.commits_since_gc >= self.config.gc_every_commits
        {
            self.gc();
        }
        Ok(ts)
    }

    /// Garante espaço para as escritas, coletando lixo seguro antes de recusar.
    fn ensure_capacity(&mut self, writes: &BTreeMap<Vec<u8>, Option<Vec<u8>>>) -> Result<()> {
        let cap = self.config.max_total_versions;
        if self.total_versions.saturating_add(writes.len()) > cap {
            self.gc();
            if self.total_versions.saturating_add(writes.len()) > cap {
                return Err(MvccError::TotalVersionCap { cap });
            }
        }
        let kcap = self.config.max_versions_per_key;
        let wm = self.watermark();
        for key in writes.keys() {
            let len = self.data.get(key).map_or(0, |v| v.len());
            if len < kcap {
                continue;
            }
            if let Some(v) = self.data.get_mut(key) {
                let removed = gc_versions(v, wm);
                self.total_versions = self.total_versions.saturating_sub(removed);
            }
            let len = self.data.get(key).map_or(0, |v| v.len());
            if len >= kcap {
                return Err(MvccError::KeyVersionCap {
                    key: key.clone(),
                    cap: kcap,
                });
            }
        }
        Ok(())
    }

    /// Marca d'água de GC: snapshot ativo mais antigo ou o último commit.
    pub fn watermark(&self) -> Ts {
        self.snapshots
            .keys()
            .next()
            .copied()
            .unwrap_or(self.last_commit)
    }

    /// Coleta versões inalcançáveis por qualquer snapshot ativo ou futuro.
    ///
    /// Para cada chave mantém a versão mais nova com `ts <= marca d'água` e todas as posteriores.
    pub fn gc(&mut self) -> GcStats {
        let wm = self.watermark();
        let mut stats = GcStats {
            watermark: wm,
            ..GcStats::default()
        };
        self.data.retain(|_, v| {
            stats.versions_removed += gc_versions(v, wm);
            if v.is_empty() {
                stats.keys_removed += 1;
                false
            } else {
                true
            }
        });
        self.total_versions = self.total_versions.saturating_sub(stats.versions_removed);
        self.commits_since_gc = 0;
        stats
    }

    /// Leitura do estado confirmado mais recente, fora de transações.
    pub fn get_committed(&self, key: &[u8]) -> Option<Vec<u8>> {
        self.data
            .get(key)
            .and_then(|v| visible(v, self.last_commit))
            .cloned()
    }

    /// Número de versões retidas para a chave (incluindo tombstones).
    pub fn version_count(&self, key: &[u8]) -> usize {
        self.data.get(key).map_or(0, |v| v.len())
    }

    /// Estatísticas instantâneas.
    pub fn stats(&self) -> StoreStats {
        StoreStats {
            keys: self.data.len(),
            total_versions: self.total_versions,
            active_txns: self.txns.len(),
            last_commit: self.last_commit,
            watermark: self.watermark(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn store() -> MvccStore {
        MvccStore::new(MvccConfig::default()).unwrap()
    }

    fn put_commit(s: &mut MvccStore, k: &[u8], v: &[u8]) -> Ts {
        let t = s.begin().unwrap();
        s.put(t, k, v).unwrap();
        s.commit(t).unwrap()
    }

    #[test]
    fn basic_put_get_commit() {
        let mut s = store();
        let ts = put_commit(&mut s, b"a", b"1");
        assert_eq!(ts, 1);
        let t = s.begin().unwrap();
        assert_eq!(s.get(t, b"a").unwrap(), Some(b"1".to_vec()));
        assert_eq!(s.get(t, b"zz").unwrap(), None);
    }

    #[test]
    fn read_your_writes_and_no_dirty_read() {
        let mut s = store();
        let t1 = s.begin().unwrap();
        let t2 = s.begin().unwrap();
        s.put(t1, b"k", b"v").unwrap();
        assert_eq!(s.get(t1, b"k").unwrap(), Some(b"v".to_vec()));
        assert_eq!(s.get(t2, b"k").unwrap(), None);
        assert_eq!(s.get_committed(b"k"), None);
    }

    #[test]
    fn snapshot_ignores_later_commits() {
        let mut s = store();
        put_commit(&mut s, b"k", b"1");
        let snap = s.snapshot().unwrap();
        put_commit(&mut s, b"k", b"2");
        assert_eq!(s.get(snap, b"k").unwrap(), Some(b"1".to_vec()));
        assert_eq!(s.get_committed(b"k"), Some(b"2".to_vec()));
    }

    #[test]
    fn write_write_conflict_first_committer_wins() {
        let mut s = store();
        put_commit(&mut s, b"k", b"0");
        let a = s.begin().unwrap();
        let b = s.begin().unwrap();
        s.put(a, b"k", b"A").unwrap();
        s.put(b, b"k", b"B").unwrap();
        s.commit(a).unwrap();
        assert_eq!(s.commit(b), Err(MvccError::Conflict { key: b"k".to_vec() }));
        assert_eq!(s.get_committed(b"k"), Some(b"A".to_vec()));
        assert_eq!(s.stats().active_txns, 0);
    }

    #[test]
    fn disjoint_writes_do_not_conflict() {
        let mut s = store();
        let a = s.begin().unwrap();
        let b = s.begin().unwrap();
        s.put(a, b"x", b"1").unwrap();
        s.put(b, b"y", b"2").unwrap();
        s.commit(a).unwrap();
        s.commit(b).unwrap();
        assert_eq!(s.get_committed(b"y"), Some(b"2".to_vec()));
    }

    #[test]
    fn read_only_rejects_writes() {
        let mut s = store();
        let snap = s.snapshot().unwrap();
        assert_eq!(s.put(snap, b"k", b"v"), Err(MvccError::ReadOnly));
        assert_eq!(s.delete(snap, b"k"), Err(MvccError::ReadOnly));
        assert_eq!(s.commit(snap), Ok(0));
    }

    #[test]
    fn tombstone_hides_value_but_not_from_old_snapshot() {
        let mut s = store();
        put_commit(&mut s, b"k", b"v");
        let old = s.snapshot().unwrap();
        let t = s.begin().unwrap();
        s.delete(t, b"k").unwrap();
        assert_eq!(s.get(t, b"k").unwrap(), None);
        s.commit(t).unwrap();
        assert_eq!(s.get_committed(b"k"), None);
        assert_eq!(s.get(old, b"k").unwrap(), Some(b"v".to_vec()));
        assert_eq!(s.version_count(b"k"), 2);
    }

    #[test]
    fn scan_ranges_and_overlay() {
        let mut s = store();
        for (k, v) in [("a", "1"), ("b", "2"), ("c", "3"), ("d", "4")] {
            put_commit(&mut s, k.as_bytes(), v.as_bytes());
        }
        let t = s.begin().unwrap();
        s.put(t, b"bb", b"X").unwrap();
        s.delete(t, b"c").unwrap();
        let all = s.scan(t, Bound::Unbounded, Bound::Unbounded, None).unwrap();
        let keys: Vec<&[u8]> = all.iter().map(|(k, _)| k.as_slice()).collect();
        assert_eq!(keys, vec![&b"a"[..], b"b", b"bb", b"d"]);
        let r = s
            .scan(
                t,
                Bound::Included(&b"b"[..]),
                Bound::Excluded(&b"d"[..]),
                None,
            )
            .unwrap();
        assert_eq!(r.len(), 2);
        let l = s
            .scan(t, Bound::Unbounded, Bound::Unbounded, Some(1))
            .unwrap();
        assert_eq!(l, vec![(b"a".to_vec(), b"1".to_vec())]);
    }

    #[test]
    fn scan_respects_snapshot() {
        let mut s = store();
        put_commit(&mut s, b"a", b"1");
        let snap = s.snapshot().unwrap();
        put_commit(&mut s, b"b", b"2");
        let r = s
            .scan(snap, Bound::Unbounded, Bound::Unbounded, None)
            .unwrap();
        assert_eq!(r.len(), 1);
    }

    #[test]
    fn scan_invalid_range_errors_instead_of_panicking() {
        let mut s = store();
        let t = s.snapshot().unwrap();
        let bad = s.scan(
            t,
            Bound::Included(&b"z"[..]),
            Bound::Included(&b"a"[..]),
            None,
        );
        assert_eq!(bad, Err(MvccError::InvalidRange));
        let bad = s.scan(
            t,
            Bound::Excluded(&b"a"[..]),
            Bound::Excluded(&b"a"[..]),
            None,
        );
        assert_eq!(bad, Err(MvccError::InvalidRange));
        let ok = s.scan(
            t,
            Bound::Included(&b"a"[..]),
            Bound::Included(&b"a"[..]),
            None,
        );
        assert_eq!(ok, Ok(vec![]));
    }

    #[test]
    fn gc_respects_active_snapshot() {
        let mut s = store();
        put_commit(&mut s, b"k", b"1");
        let snap = s.snapshot().unwrap();
        put_commit(&mut s, b"k", b"2");
        put_commit(&mut s, b"k", b"3");
        assert_eq!(s.version_count(b"k"), 3);
        let g = s.gc();
        assert_eq!(g.versions_removed, 0);
        assert_eq!(s.get(snap, b"k").unwrap(), Some(b"1".to_vec()));
        s.abort(snap).unwrap();
        let g = s.gc();
        assert_eq!(g.versions_removed, 2);
        assert_eq!(s.version_count(b"k"), 1);
        assert_eq!(s.get_committed(b"k"), Some(b"3".to_vec()));
    }

    #[test]
    fn gc_removes_dead_tombstoned_keys() {
        let mut s = store();
        put_commit(&mut s, b"k", b"1");
        let t = s.begin().unwrap();
        s.delete(t, b"k").unwrap();
        s.commit(t).unwrap();
        let g = s.gc();
        assert_eq!(g.keys_removed, 1);
        assert_eq!(g.versions_removed, 2);
        assert_eq!(s.stats().total_versions, 0);
        assert_eq!(s.stats().keys, 0);
    }

    #[test]
    fn gc_keeps_tombstone_needed_by_snapshot_mid_chain() {
        let mut s = store();
        put_commit(&mut s, b"k", b"1");
        let t = s.begin().unwrap();
        s.delete(t, b"k").unwrap();
        s.commit(t).unwrap();
        let snap = s.snapshot().unwrap();
        put_commit(&mut s, b"k", b"3");
        s.gc();
        assert_eq!(s.get(snap, b"k").unwrap(), None);
        assert_eq!(s.get_committed(b"k"), Some(b"3".to_vec()));
    }

    #[test]
    fn conflict_detection_survives_gc() {
        let mut s = store();
        put_commit(&mut s, b"k", b"0");
        let a = s.begin().unwrap();
        put_commit(&mut s, b"k", b"1");
        s.gc();
        s.put(a, b"k", b"A").unwrap();
        assert!(matches!(s.commit(a), Err(MvccError::Conflict { .. })));
    }

    #[test]
    fn per_key_cap_gcs_then_rejects() {
        let cfg = MvccConfig {
            max_versions_per_key: 2,
            ..Default::default()
        };
        let mut s = MvccStore::new(cfg).unwrap();
        put_commit(&mut s, b"k", b"1");
        put_commit(&mut s, b"k", b"2");
        put_commit(&mut s, b"k", b"3");
        assert!(s.version_count(b"k") <= 2);
        let snap = s.snapshot().unwrap();
        put_commit(&mut s, b"k", b"4");
        let t = s.begin().unwrap();
        s.put(t, b"k", b"5").unwrap();
        assert!(matches!(
            s.commit(t),
            Err(MvccError::KeyVersionCap { cap: 2, .. })
        ));
        assert_eq!(s.get(snap, b"k").unwrap(), Some(b"3".to_vec()));
        assert_eq!(s.get_committed(b"k"), Some(b"4".to_vec()));
    }

    #[test]
    fn total_cap_rejects_atomically() {
        let cfg = MvccConfig {
            max_total_versions: 3,
            ..Default::default()
        };
        let mut s = MvccStore::new(cfg).unwrap();
        let snap = s.snapshot().unwrap();
        put_commit(&mut s, b"a", b"1");
        put_commit(&mut s, b"b", b"1");
        put_commit(&mut s, b"c", b"1");
        let t = s.begin().unwrap();
        s.put(t, b"d", b"1").unwrap();
        s.put(t, b"a", b"2").unwrap();
        assert_eq!(s.commit(t), Err(MvccError::TotalVersionCap { cap: 3 }));
        assert_eq!(s.get_committed(b"d"), None);
        assert_eq!(s.stats().total_versions, 3);
        s.abort(snap).unwrap();
    }

    #[test]
    fn total_cap_recovers_via_gc() {
        let cfg = MvccConfig {
            max_total_versions: 2,
            ..Default::default()
        };
        let mut s = MvccStore::new(cfg).unwrap();
        for i in 0..10u8 {
            put_commit(&mut s, b"k", &[i]);
        }
        assert_eq!(s.get_committed(b"k"), Some(vec![9]));
        assert!(s.stats().total_versions <= 2);
    }

    #[test]
    fn txn_and_write_caps() {
        let cfg = MvccConfig {
            max_active_txns: 2,
            max_txn_writes: 1,
            ..Default::default()
        };
        let mut s = MvccStore::new(cfg).unwrap();
        let a = s.begin().unwrap();
        let _b = s.snapshot().unwrap();
        assert_eq!(s.begin(), Err(MvccError::TooManyTxns { cap: 2 }));
        s.put(a, b"x", b"1").unwrap();
        s.put(a, b"x", b"2").unwrap();
        assert_eq!(s.put(a, b"y", b"1"), Err(MvccError::TxnWriteCap { cap: 1 }));
        s.abort(a).unwrap();
        assert!(s.begin().is_ok());
    }

    #[test]
    fn unknown_txn_errors() {
        let mut s = store();
        assert_eq!(s.get(9, b"k"), Err(MvccError::UnknownTxn(9)));
        assert_eq!(s.commit(9), Err(MvccError::UnknownTxn(9)));
        assert_eq!(s.abort(9), Err(MvccError::UnknownTxn(9)));
        let t = s.begin().unwrap();
        s.commit(t).unwrap();
        assert_eq!(s.commit(t), Err(MvccError::UnknownTxn(t)));
    }

    #[test]
    fn auto_gc_runs() {
        let cfg = MvccConfig {
            gc_every_commits: 3,
            ..Default::default()
        };
        let mut s = MvccStore::new(cfg).unwrap();
        for i in 0..6u8 {
            put_commit(&mut s, b"k", &[i]);
        }
        assert!(s.version_count(b"k") <= 3);
    }

    struct BadOracle;
    impl Oracle for BadOracle {
        fn next_ts(&mut self) -> Result<Ts> {
            Ok(0)
        }
        fn last_ts(&self) -> Ts {
            0
        }
    }

    #[test]
    fn non_monotonic_oracle_is_rejected() {
        let mut s = MvccStore::with_oracle(MvccConfig::default(), BadOracle).unwrap();
        let t = s.begin().unwrap();
        s.put(t, b"k", b"v").unwrap();
        assert!(matches!(
            s.commit(t),
            Err(MvccError::NonMonotonicOracle { .. })
        ));
        assert_eq!(s.stats().total_versions, 0);
    }

    #[test]
    fn oracle_resume_offset() {
        let mut s =
            MvccStore::with_oracle(MvccConfig::default(), LogicalOracle::starting_at(100)).unwrap();
        assert_eq!(s.last_commit_ts(), 100);
        let t = s.begin().unwrap();
        s.put(t, b"k", b"v").unwrap();
        assert_eq!(s.commit(t), Ok(101));
    }

    #[test]
    fn default_store_works() {
        let mut s = MvccStore::default();
        let t = s.begin().unwrap();
        assert_eq!(s.read_ts(t), Ok(0));
        assert_eq!(s.config().max_versions_per_key, 64);
    }

    #[test]
    fn watermark_tracks_oldest_snapshot() {
        let mut s = store();
        put_commit(&mut s, b"k", b"1");
        let old = s.snapshot().unwrap();
        put_commit(&mut s, b"k", b"2");
        assert_eq!(s.watermark(), 1);
        s.abort(old).unwrap();
        assert_eq!(s.watermark(), 2);
    }
}
