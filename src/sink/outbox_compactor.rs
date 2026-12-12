//! Transactional Outbox Sink with In-Memory Idempotency and Watermark Log Compaction.
//!
//! This module implements the Transactional Outbox pattern tailored for event-driven stream processing,
//! high-throughput write-ahead staging, watermark-based atomic commits, and deduplicated log compaction.
//!
//! ### Core Architectural Principles
//! - **Idempotent Staging**: Each mutation is tagged with an `idempotency_id`. In-flight and historical
//!   identifiers are maintained in an eviction-capable ledger to prevent duplicate state corruption.
//! - **Two-Phase Staged Commits**: Mutations remain uncommitted until downstream watermarks progress
//!   (`commit_up_to`). Uncommitted stages can be discarded safely via `rollback_uncommitted`.
//! - **Log Compaction with Tombstones**: Committed entries are reduced to the most recent version per key.
//!   `None` values act as tombstones that evict matching keys and are tracked in operational metrics.
//! - **Bounded Ledger Memory**: Stale idempotency records can be pruned before a low-watermark threshold
//!   without compromising live staging integrity.

use std::collections::{BTreeMap, HashMap};

/// Represents an individual staged or committed mutation in the outbox.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OutboxEntry<K, V> {
    /// Global or client-assigned idempotency identifier.
    pub idempotency_id: u64,
    /// Partition or entity key for routing and compaction.
    pub key: K,
    /// Value payload. `None` indicates a tombstone (deletion marker).
    pub value: Option<V>,
    /// Logical or physical event timestamp in milliseconds.
    pub timestamp_ms: i64,
    /// Whether this entry has met the watermark and been committed.
    pub committed: bool,
}

/// Operational statistics tracking outbox staging, deduplication, and compaction metrics.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct OutboxCompactionStats {
    /// Cumulative count of successfully staged mutations.
    pub total_staged: u64,
    /// Count of stage attempts rejected due to duplicate idempotency IDs.
    pub duplicates_rejected: u64,
    /// Cumulative count of entries transitioned from uncommitted to committed.
    pub total_committed: u64,
    /// Count of keys deleted/evicted during compaction via tombstones (`value == None`).
    pub tombstones_evicted: u64,
    /// Count of active unique keys retained in the most recent compaction pass.
    pub keys_compacted: usize,
}

/// A transactional outbox sink providing idempotent staging, watermark commits, and log compaction.
#[derive(Debug, Clone)]
pub struct TransactionalOutboxSink<K: Eq + std::hash::Hash + Clone + Ord, V: Clone> {
    /// In-order staged entries buffer.
    staged: Vec<OutboxEntry<K, V>>,
    /// Idempotency ledger mapping idempotency IDs to their submission timestamps.
    idempotency_ledger: HashMap<u64, i64>,
    /// Aggregated compaction and lifecycle statistics.
    stats: OutboxCompactionStats,
}

impl<K: Eq + std::hash::Hash + Clone + Ord, V: Clone> Default for TransactionalOutboxSink<K, V> {
    fn default() -> Self {
        Self::new()
    }
}

impl<K: Eq + std::hash::Hash + Clone + Ord, V: Clone> TransactionalOutboxSink<K, V> {
    /// Creates a new, empty `TransactionalOutboxSink`.
    pub fn new() -> Self {
        Self {
            staged: Vec::new(),
            idempotency_ledger: HashMap::new(),
            stats: OutboxCompactionStats::default(),
        }
    }

    /// Stages a mutation into the outbox buffer guarded by an idempotency check.
    ///
    /// Returns `true` if the entry was staged, or `false` if rejected as a duplicate.
    pub fn stage(
        &mut self,
        idempotency_id: u64,
        key: K,
        value: Option<V>,
        timestamp_ms: i64,
    ) -> bool {
        if self.idempotency_ledger.contains_key(&idempotency_id) {
            self.stats.duplicates_rejected += 1;
            return false;
        }

        self.idempotency_ledger.insert(idempotency_id, timestamp_ms);
        self.staged.push(OutboxEntry {
            idempotency_id,
            key,
            value,
            timestamp_ms,
            committed: false,
        });
        self.stats.total_staged += 1;
        true
    }

    /// Marks all uncommitted entries with `timestamp_ms <= watermark_ms` as committed.
    ///
    /// Returns the number of newly committed entries.
    pub fn commit_up_to(&mut self, watermark_ms: i64) -> usize {
        let mut committed_count = 0;
        for entry in &mut self.staged {
            if !entry.committed && entry.timestamp_ms <= watermark_ms {
                entry.committed = true;
                committed_count += 1;
            }
        }
        self.stats.total_committed += committed_count as u64;
        committed_count
    }

    /// Discards all uncommitted entries from the buffer and removes their IDs from the ledger.
    ///
    /// Returns the count of rolled-back entries.
    pub fn rollback_uncommitted(&mut self) -> usize {
        let mut rolled_back = 0;
        self.staged.retain(|entry| {
            if !entry.committed {
                self.idempotency_ledger.remove(&entry.idempotency_id);
                rolled_back += 1;
                false
            } else {
                true
            }
        });
        rolled_back
    }

    /// Compacts all committed entries into a deduplicated state map.
    ///
    /// - Retains only the latest state for each key based on timestamp (and staging order on tie).
    /// - Evicts keys whose latest state is a tombstone (`value == None`), incrementing `tombstones_evicted`.
    /// - Removes compacted entries from the staged buffer while preserving uncommitted records.
    /// - Updates `stats.keys_compacted` with the count of active compacted keys.
    pub fn compact_committed(&mut self) -> BTreeMap<K, V> {
        let mut uncommitted = Vec::new();
        let mut committed = Vec::new();

        for entry in self.staged.drain(..) {
            if entry.committed {
                committed.push(entry);
            } else {
                uncommitted.push(entry);
            }
        }
        self.staged = uncommitted;

        let mut latest_per_key: BTreeMap<K, OutboxEntry<K, V>> = BTreeMap::new();
        for entry in committed {
            match latest_per_key.get_mut(&entry.key) {
                Some(existing) => {
                    if entry.timestamp_ms >= existing.timestamp_ms {
                        *existing = entry;
                    }
                }
                None => {
                    latest_per_key.insert(entry.key.clone(), entry);
                }
            }
        }

        let mut compacted = BTreeMap::new();
        for (key, entry) in latest_per_key {
            if let Some(val) = entry.value {
                compacted.insert(key, val);
            } else {
                self.stats.tombstones_evicted += 1;
            }
        }

        self.stats.keys_compacted = compacted.len();
        compacted
    }

    /// Prunes entries from the idempotency ledger that are strictly older than `watermark_ms`.
    ///
    /// Returns the number of pruned ledger entries.
    pub fn prune_idempotency_ledger_before(&mut self, watermark_ms: i64) -> usize {
        let initial_len = self.idempotency_ledger.len();
        self.idempotency_ledger
            .retain(|_, &mut ts| ts >= watermark_ms);
        initial_len - self.idempotency_ledger.len()
    }

    /// Returns the total number of currently staged (committed and uncommitted) entries.
    pub fn staged_len(&self) -> usize {
        self.staged.len()
    }

    /// Returns a shared reference to the compaction and outbox statistics.
    pub fn stats(&self) -> &OutboxCompactionStats {
        &self.stats
    }

    /// Returns `true` if there are no staged entries in the outbox.
    pub fn is_empty(&self) -> bool {
        self.staged.is_empty()
    }

    /// Returns the number of uncommitted entries awaiting watermark progression.
    pub fn uncommitted_len(&self) -> usize {
        self.staged.iter().filter(|e| !e.committed).count()
    }

    /// Returns the number of committed entries awaiting compaction.
    pub fn committed_len(&self) -> usize {
        self.staged.iter().filter(|e| e.committed).count()
    }

    /// Returns the count of active tracking records in the idempotency ledger.
    pub fn ledger_len(&self) -> usize {
        self.idempotency_ledger.len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_stage_and_duplicate_rejection() {
        let mut sink: TransactionalOutboxSink<String, i32> = TransactionalOutboxSink::new();
        assert!(sink.stage(101, "key-a".to_string(), Some(10), 1_000));
        assert!(sink.stage(102, "key-b".to_string(), Some(20), 1_050));

        // Attempt duplicate stage with same idempotency ID
        assert!(!sink.stage(101, "key-a".to_string(), Some(99), 1_100));

        assert_eq!(sink.staged_len(), 2);
        assert_eq!(sink.stats().total_staged, 2);
        assert_eq!(sink.stats().duplicates_rejected, 1);
        assert_eq!(sink.ledger_len(), 2);
    }

    #[test]
    fn test_commit_up_to_watermark() {
        let mut sink: TransactionalOutboxSink<String, String> = TransactionalOutboxSink::new();
        sink.stage(1, "k1".into(), Some("v1".into()), 100);
        sink.stage(2, "k2".into(), Some("v2".into()), 200);
        sink.stage(3, "k3".into(), Some("v3".into()), 300);
        sink.stage(4, "k4".into(), Some("v4".into()), 400);

        let committed = sink.commit_up_to(250);
        assert_eq!(committed, 2);
        assert_eq!(sink.committed_len(), 2);
        assert_eq!(sink.uncommitted_len(), 2);
        assert_eq!(sink.stats().total_committed, 2);

        // Advancing watermark further commits remaining eligible records
        let committed_second = sink.commit_up_to(400);
        assert_eq!(committed_second, 2);
        assert_eq!(sink.committed_len(), 4);
        assert_eq!(sink.uncommitted_len(), 0);
        assert_eq!(sink.stats().total_committed, 4);

        // Subsumed watermark commits zero
        assert_eq!(sink.commit_up_to(500), 0);
    }

    #[test]
    fn test_rollback_uncommitted() {
        let mut sink: TransactionalOutboxSink<String, i32> = TransactionalOutboxSink::new();
        sink.stage(1, "k1".into(), Some(10), 100);
        sink.stage(2, "k2".into(), Some(20), 200);
        sink.stage(3, "k3".into(), Some(30), 300);

        sink.commit_up_to(150); // Only k1 is committed
        assert_eq!(sink.committed_len(), 1);
        assert_eq!(sink.uncommitted_len(), 2);

        let rolled_back = sink.rollback_uncommitted();
        assert_eq!(rolled_back, 2);
        assert_eq!(sink.staged_len(), 1);
        assert_eq!(sink.uncommitted_len(), 0);

        // Rolled-back idempotency IDs must be allowed to be re-staged
        assert!(sink.stage(2, "k2".into(), Some(200), 250));
        assert_eq!(sink.staged_len(), 2);
    }

    #[test]
    fn test_compact_committed_basic() {
        let mut sink: TransactionalOutboxSink<String, String> = TransactionalOutboxSink::new();
        sink.stage(1, "metric".into(), Some("v1".into()), 100);
        sink.stage(2, "metric".into(), Some("v2".into()), 200);
        sink.stage(3, "metric".into(), Some("v1.5".into()), 150);
        sink.commit_up_to(300);

        let compacted = sink.compact_committed();
        assert_eq!(compacted.len(), 1);
        assert_eq!(compacted.get("metric"), Some(&"v2".to_string()));
        assert_eq!(sink.staged_len(), 0);
        assert_eq!(sink.stats().keys_compacted, 1);
        assert_eq!(sink.stats().tombstones_evicted, 0);
    }

    #[test]
    fn test_compact_committed_with_tombstone() {
        let mut sink: TransactionalOutboxSink<String, String> = TransactionalOutboxSink::new();
        sink.stage(1, "session-1".into(), Some("active".into()), 100);
        sink.stage(2, "session-1".into(), None, 200); // Tombstone delete
        sink.commit_up_to(250);

        let compacted = sink.compact_committed();
        assert!(compacted.is_empty());
        assert_eq!(sink.stats().tombstones_evicted, 1);
        assert_eq!(sink.stats().keys_compacted, 0);
        assert_eq!(sink.staged_len(), 0);
    }

    #[test]
    fn test_compact_ignores_uncommitted() {
        let mut sink: TransactionalOutboxSink<String, i32> = TransactionalOutboxSink::new();
        sink.stage(1, "k1".into(), Some(10), 100);
        sink.stage(2, "k1".into(), Some(20), 200);

        sink.commit_up_to(150); // Only first mutation committed
        let compacted = sink.compact_committed();

        assert_eq!(compacted.get("k1"), Some(&10));
        assert_eq!(sink.staged_len(), 1); // Uncommitted k1:20 remains staged
        assert_eq!(sink.uncommitted_len(), 1);
    }

    #[test]
    fn test_prune_idempotency_ledger() {
        let mut sink: TransactionalOutboxSink<String, i32> = TransactionalOutboxSink::new();
        sink.stage(1, "k1".into(), Some(10), 100);
        sink.stage(2, "k2".into(), Some(20), 200);
        sink.stage(3, "k3".into(), Some(30), 300);
        assert_eq!(sink.ledger_len(), 3);

        let pruned = sink.prune_idempotency_ledger_before(200);
        assert_eq!(pruned, 1);
        assert_eq!(sink.ledger_len(), 2);

        // Pruned ID can be reused safely
        assert!(sink.stage(1, "k1_recycled".into(), Some(99), 400));
        assert_eq!(sink.ledger_len(), 3);
    }

    #[test]
    fn test_outbox_ordering_and_deterministic_compaction() {
        let mut sink: TransactionalOutboxSink<String, &'static str> =
            TransactionalOutboxSink::new();
        sink.stage(1, "order".into(), Some("first"), 1_000);
        sink.stage(2, "order".into(), Some("second_same_ts"), 1_000);
        sink.commit_up_to(1_000);

        let compacted = sink.compact_committed();
        assert_eq!(compacted.get("order"), Some(&"second_same_ts"));
    }

    #[test]
    fn test_multi_stage_commit_compact_lifecycle() {
        let mut sink: TransactionalOutboxSink<&'static str, i64> = TransactionalOutboxSink::new();

        // Window 1
        sink.stage(1, "a", Some(10), 100);
        sink.stage(2, "b", Some(20), 120);
        sink.stage(3, "c", Some(30), 150);
        sink.commit_up_to(130); // Commits 'a' and 'b'

        let compacted1 = sink.compact_committed();
        assert_eq!(compacted1.len(), 2);
        assert_eq!(sink.staged_len(), 1); // 'c' is uncommitted

        // Window 2
        sink.stage(4, "b", Some(25), 180);
        sink.stage(5, "a", None, 190); // Evict 'a'
        sink.commit_up_to(200); // Commits 'c', 'b', 'a'

        let compacted2 = sink.compact_committed();
        assert_eq!(compacted2.get("b"), Some(&25));
        assert_eq!(compacted2.get("c"), Some(&30));
        assert_eq!(compacted2.get("a"), None);
        assert_eq!(sink.stats().tombstones_evicted, 1);
        assert_eq!(sink.staged_len(), 0);
    }

    #[test]
    fn test_staged_len_and_stats_consistency() {
        let mut sink: TransactionalOutboxSink<i32, i32> = TransactionalOutboxSink::new();
        assert!(sink.is_empty());
        assert_eq!(sink.staged_len(), 0);

        sink.stage(1, 10, Some(100), 10);
        sink.stage(1, 10, Some(200), 20); // Duplicate
        sink.stage(2, 20, None, 30); // Tombstone

        sink.commit_up_to(50);
        let _ = sink.compact_committed();

        let stats = sink.stats();
        assert_eq!(stats.total_staged, 2);
        assert_eq!(stats.duplicates_rejected, 1);
        assert_eq!(stats.total_committed, 2);
        assert_eq!(stats.tombstones_evicted, 1);
        assert_eq!(stats.keys_compacted, 1);
    }
}
