//! Changelog stream operator module.
//!
//! Provides core abstractions for changelog streams, retraction-based aggregations,
//! and table materialization following standard stream-table duality (CDC / Flink / Debezium semantics).
//!
//! # Architecture
//! - [`RowKind`]: Represents changelog operation types (`+I`, `-U`, `+U`, `-D`).
//! - [`ChangelogRecord`]: A keyed stream event tagged with row operation kind and timestamp.
//! - [`RetractSumAggregator`]: Dynamic retraction-aware sum aggregator maintaining count, sum,
//!   and exact min/max across updates and deletions.
//! - [`ChangelogMaterializer`]: Bidirectional engine that transforms upsert mutations into
//!   `-U`/`+U` changelog streams and materializes incoming changelog streams into a queryable table.

use std::collections::{BTreeMap, HashMap};
use std::fmt;

/// Represents the modification type of a row in a changelog stream.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum RowKind {
    /// Insertion of a new row (`+I`).
    Insert,
    /// Retraction of a row prior to an in-place update (`-U`).
    UpdateBefore,
    /// Accumulation of a row following an in-place update (`+U`).
    UpdateAfter,
    /// Retraction / deletion of an existing row (`-D`).
    Delete,
}

impl RowKind {
    /// Returns `true` if this row kind accumulates state into downstream views (`+I` or `+U`).
    #[inline]
    pub fn is_accumulate(&self) -> bool {
        matches!(self, Self::Insert | Self::UpdateAfter)
    }

    /// Returns `true` if this row kind retracts state from downstream views (`-U` or `-D`).
    #[inline]
    pub fn is_retract(&self) -> bool {
        matches!(self, Self::UpdateBefore | Self::Delete)
    }

    /// Returns the standard two-character abbreviation (`+I`, `-U`, `+U`, `-D`).
    #[inline]
    pub fn short_str(&self) -> &'static str {
        match self {
            Self::Insert => "+I",
            Self::UpdateBefore => "-U",
            Self::UpdateAfter => "+U",
            Self::Delete => "-D",
        }
    }
}

impl fmt::Display for RowKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.short_str())
    }
}

/// A discrete record in a changelog stream.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct ChangelogRecord<K, V> {
    /// The change operation type.
    pub kind: RowKind,
    /// Unique identifier / partition key.
    pub key: K,
    /// Payload value.
    pub value: V,
    /// Event or processing timestamp in milliseconds.
    pub timestamp: i64,
}

impl<K, V> ChangelogRecord<K, V> {
    /// Constructs a new changelog record.
    #[inline]
    pub fn new(kind: RowKind, key: K, value: V, timestamp: i64) -> Self {
        Self {
            kind,
            key,
            value,
            timestamp,
        }
    }

    /// Creates an Insert (`+I`) changelog record.
    #[inline]
    pub fn insert(key: K, value: V, timestamp: i64) -> Self {
        Self::new(RowKind::Insert, key, value, timestamp)
    }

    /// Creates an UpdateBefore (`-U`) changelog record.
    #[inline]
    pub fn update_before(key: K, value: V, timestamp: i64) -> Self {
        Self::new(RowKind::UpdateBefore, key, value, timestamp)
    }

    /// Creates an UpdateAfter (`+U`) changelog record.
    #[inline]
    pub fn update_after(key: K, value: V, timestamp: i64) -> Self {
        Self::new(RowKind::UpdateAfter, key, value, timestamp)
    }

    /// Creates a Delete (`-D`) changelog record.
    #[inline]
    pub fn delete(key: K, value: V, timestamp: i64) -> Self {
        Self::new(RowKind::Delete, key, value, timestamp)
    }

    /// Returns `true` if this record accumulates state.
    #[inline]
    pub fn is_accumulate(&self) -> bool {
        self.kind.is_accumulate()
    }

    /// Returns `true` if this record retracts state.
    #[inline]
    pub fn is_retract(&self) -> bool {
        self.kind.is_retract()
    }
}

impl<K: fmt::Display, V: fmt::Display> fmt::Display for ChangelogRecord<K, V> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{}(key={}, val={}, ts={})",
            self.kind, self.key, self.value, self.timestamp
        )
    }
}

/// Internal accumulator state per key for [`RetractSumAggregator`].
#[derive(Debug, Clone, Default)]
struct AggregateState {
    sum: i64,
    count: usize,
    /// Multiset frequency map for exact O(log N) min/max tracking under arbitrary retractions.
    values: BTreeMap<i64, usize>,
}

/// Stateful stream aggregation operator supporting retractions (`-U`, `-D`).
///
/// Computes running sum, count, min, and max for keyed streams. When the aggregate
/// sum updates, it emits standard changelog records (`+I`, `-U`/`+U`, or `-D`) downstream.
#[derive(Debug, Clone)]
pub struct RetractSumAggregator<K: Eq + std::hash::Hash + Clone> {
    state: HashMap<K, AggregateState>,
}

impl<K: Eq + std::hash::Hash + Clone> Default for RetractSumAggregator<K> {
    fn default() -> Self {
        Self::new()
    }
}

impl<K: Eq + std::hash::Hash + Clone> RetractSumAggregator<K> {
    /// Creates a new, empty retract sum aggregator.
    pub fn new() -> Self {
        Self {
            state: HashMap::new(),
        }
    }

    /// Creates a new aggregator with pre-allocated capacity for keys.
    pub fn with_capacity(capacity: usize) -> Self {
        Self {
            state: HashMap::with_capacity(capacity),
        }
    }

    /// Applies a changelog record to the running aggregation and returns emitted downstream changelogs.
    ///
    /// - For a new key: emits `[+I(new_sum)]`.
    /// - For an updated key sum: emits `[-U(old_sum), +U(new_sum)]`.
    /// - For a fully retracted key (count reaches 0): emits `[-D(old_sum)]`.
    /// - When state does not change: emits `[]`.
    pub fn apply(&mut self, rec: ChangelogRecord<K, i64>) -> Vec<ChangelogRecord<K, i64>> {
        let old_sum = self.current_sum(&rec.key);
        let key = rec.key;
        let ts = rec.timestamp;

        let entry = self.state.entry(key.clone()).or_default();

        if rec.kind.is_accumulate() {
            entry.sum = entry.sum.saturating_add(rec.value);
            entry.count += 1;
            *entry.values.entry(rec.value).or_insert(0) += 1;
        } else if rec.kind.is_retract() {
            entry.sum = entry.sum.saturating_sub(rec.value);
            if entry.count > 0 {
                entry.count -= 1;
            }
            if let std::collections::btree_map::Entry::Occupied(mut occ) =
                entry.values.entry(rec.value)
            {
                if *occ.get() <= 1 {
                    occ.remove();
                } else {
                    *occ.get_mut() -= 1;
                }
            }
        }

        let new_sum = if entry.count == 0 {
            self.state.remove(&key);
            None
        } else {
            Some(entry.sum)
        };

        let mut output = Vec::with_capacity(2);
        match (old_sum, new_sum) {
            (None, Some(new_val)) => {
                output.push(ChangelogRecord::insert(key, new_val, ts));
            }
            (Some(old_val), Some(new_val)) => {
                if old_val != new_val {
                    output.push(ChangelogRecord::update_before(key.clone(), old_val, ts));
                    output.push(ChangelogRecord::update_after(key, new_val, ts));
                }
            }
            (Some(old_val), None) => {
                output.push(ChangelogRecord::delete(key, old_val, ts));
            }
            (None, None) => {
                // Retraction on an unindexed or already empty key is a safe no-op.
            }
        }
        output
    }

    /// Returns the current running sum for the given key, or `None` if no active rows exist.
    pub fn current_sum(&self, key: &K) -> Option<i64> {
        self.state
            .get(key)
            .and_then(|s| if s.count > 0 { Some(s.sum) } else { None })
    }

    /// Returns the count of active rows aggregated under the specified key.
    pub fn current_count(&self, key: &K) -> usize {
        self.state.get(key).map(|s| s.count).unwrap_or(0)
    }

    /// Returns the minimum value currently present for the given key.
    pub fn current_min(&self, key: &K) -> Option<i64> {
        self.state
            .get(key)
            .and_then(|s| s.values.keys().next().copied())
    }

    /// Returns the maximum value currently present for the given key.
    pub fn current_max(&self, key: &K) -> Option<i64> {
        self.state
            .get(key)
            .and_then(|s| s.values.keys().next_back().copied())
    }

    /// Returns `true` if the aggregator contains no tracked keys.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.state.is_empty()
    }

    /// Returns the number of distinct keys currently tracked.
    #[inline]
    pub fn len(&self) -> usize {
        self.state.len()
    }

    /// Clears all internal aggregation state.
    pub fn clear(&mut self) {
        self.state.clear();
    }
}

/// Converts upsert mutations into `-U`/`+U` changelog streams and materializes
/// incoming changelog streams into a queryable in-memory table.
#[derive(Debug, Clone)]
pub struct ChangelogMaterializer<K: Eq + std::hash::Hash + Clone, V: Clone + PartialEq> {
    table: HashMap<K, V>,
}

impl<K: Eq + std::hash::Hash + Clone, V: Clone + PartialEq> Default
    for ChangelogMaterializer<K, V>
{
    fn default() -> Self {
        Self::new()
    }
}

impl<K: Eq + std::hash::Hash + Clone, V: Clone + PartialEq> ChangelogMaterializer<K, V> {
    /// Creates a new empty materializer.
    pub fn new() -> Self {
        Self {
            table: HashMap::new(),
        }
    }

    /// Creates a new materializer with pre-allocated table capacity.
    pub fn with_capacity(capacity: usize) -> Self {
        Self {
            table: HashMap::with_capacity(capacity),
        }
    }

    /// Processes an upsert operation. Emits `+I` for new keys, or `-U`/`+U` pairs when the value changes.
    pub fn upsert(&mut self, key: K, value: V, timestamp: i64) -> Vec<ChangelogRecord<K, V>> {
        self.process_upsert(key, value, timestamp)
    }

    /// Canonical implementation of upsert-to-changelog translation.
    pub fn process_upsert(
        &mut self,
        key: K,
        value: V,
        timestamp: i64,
    ) -> Vec<ChangelogRecord<K, V>> {
        match self.table.get(&key) {
            None => {
                self.table.insert(key.clone(), value.clone());
                vec![ChangelogRecord::insert(key, value, timestamp)]
            }
            Some(existing) => {
                if existing == &value {
                    Vec::new()
                } else {
                    let old_val = existing.clone();
                    self.table.insert(key.clone(), value.clone());
                    vec![
                        ChangelogRecord::update_before(key.clone(), old_val, timestamp),
                        ChangelogRecord::update_after(key, value, timestamp),
                    ]
                }
            }
        }
    }

    /// Processes a delete operation on the table, emitting `-D` if the key existed.
    pub fn delete(&mut self, key: &K, timestamp: i64) -> Vec<ChangelogRecord<K, V>> {
        self.process_delete(key, timestamp)
    }

    /// Canonical implementation of table delete translation.
    pub fn process_delete(&mut self, key: &K, timestamp: i64) -> Vec<ChangelogRecord<K, V>> {
        if let Some(old_val) = self.table.remove(key) {
            vec![ChangelogRecord::delete(key.clone(), old_val, timestamp)]
        } else {
            Vec::new()
        }
    }

    /// Materializes an incoming changelog record into the internal table.
    ///
    /// - `Insert` / `UpdateAfter`: inserts or replaces the key-value pair.
    /// - `Delete`: removes the entry.
    /// - `UpdateBefore`: acts as an idempotency assertion / no-op in key-value materialization.
    pub fn apply(&mut self, rec: ChangelogRecord<K, V>) -> Option<V> {
        self.apply_record(&rec)
    }

    /// Materializes a borrowed changelog record into the internal table.
    pub fn apply_record(&mut self, rec: &ChangelogRecord<K, V>) -> Option<V> {
        match rec.kind {
            RowKind::Insert | RowKind::UpdateAfter => {
                self.table.insert(rec.key.clone(), rec.value.clone())
            }
            RowKind::Delete => self.table.remove(&rec.key),
            RowKind::UpdateBefore => self.table.get(&rec.key).cloned(),
        }
    }

    /// Retrieves a reference to the value associated with `key`.
    #[inline]
    pub fn get(&self, key: &K) -> Option<&V> {
        self.table.get(key)
    }

    /// Returns `true` if the table contains an entry for `key`.
    #[inline]
    pub fn contains_key(&self, key: &K) -> bool {
        self.table.contains_key(key)
    }

    /// Returns the number of materialized rows in the table.
    #[inline]
    pub fn len(&self) -> usize {
        self.table.len()
    }

    /// Returns `true` if the materialized table contains no rows.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.table.is_empty()
    }

    /// Returns an iterator over all key-value pairs in the materialized view.
    pub fn iter(&self) -> std::collections::hash_map::Iter<'_, K, V> {
        self.table.iter()
    }

    /// Creates an isolated snapshot of the current materialized state.
    pub fn snapshot(&self) -> HashMap<K, V> {
        self.table.clone()
    }

    /// Clears all entries from the materialized table.
    pub fn clear(&mut self) {
        self.table.clear();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_row_kind_predicates_and_display() {
        assert!(RowKind::Insert.is_accumulate());
        assert!(!RowKind::Insert.is_retract());
        assert_eq!(RowKind::Insert.short_str(), "+I");
        assert_eq!(format!("{}", RowKind::Insert), "+I");

        assert!(!RowKind::UpdateBefore.is_accumulate());
        assert!(RowKind::UpdateBefore.is_retract());
        assert_eq!(RowKind::UpdateBefore.short_str(), "-U");

        assert!(RowKind::UpdateAfter.is_accumulate());
        assert!(!RowKind::UpdateAfter.is_retract());
        assert_eq!(RowKind::UpdateAfter.short_str(), "+U");

        assert!(!RowKind::Delete.is_accumulate());
        assert!(RowKind::Delete.is_retract());
        assert_eq!(RowKind::Delete.short_str(), "-D");
    }

    #[test]
    fn test_changelog_record_constructors() {
        let r1 = ChangelogRecord::insert("k1", 100, 1000);
        assert_eq!(r1.kind, RowKind::Insert);
        assert_eq!(r1.key, "k1");
        assert_eq!(r1.value, 100);
        assert_eq!(r1.timestamp, 1000);
        assert!(r1.is_accumulate());

        let r2 = ChangelogRecord::update_before("k1", 100, 1001);
        assert_eq!(r2.kind, RowKind::UpdateBefore);
        assert!(r2.is_retract());

        let r3 = ChangelogRecord::update_after("k1", 200, 1001);
        assert_eq!(r3.kind, RowKind::UpdateAfter);
        assert!(r3.is_accumulate());

        let r4 = ChangelogRecord::delete("k1", 200, 1002);
        assert_eq!(r4.kind, RowKind::Delete);
        assert!(r4.is_retract());

        assert_eq!(format!("{}", r1), "+I(key=k1, val=100, ts=1000)");
    }

    #[test]
    fn test_retract_sum_aggregator_basic_insert() {
        let mut agg = RetractSumAggregator::new();
        assert!(agg.is_empty());

        let emits1 = agg.apply(ChangelogRecord::insert("sensor_a", 15, 10));
        assert_eq!(emits1, vec![ChangelogRecord::insert("sensor_a", 15, 10)]);
        assert_eq!(agg.current_sum(&"sensor_a"), Some(15));
        assert_eq!(agg.current_count(&"sensor_a"), 1);
        assert_eq!(agg.current_min(&"sensor_a"), Some(15));
        assert_eq!(agg.current_max(&"sensor_a"), Some(15));

        let emits2 = agg.apply(ChangelogRecord::insert("sensor_a", 25, 20));
        assert_eq!(
            emits2,
            vec![
                ChangelogRecord::update_before("sensor_a", 15, 20),
                ChangelogRecord::update_after("sensor_a", 40, 20)
            ]
        );
        assert_eq!(agg.current_sum(&"sensor_a"), Some(40));
        assert_eq!(agg.current_count(&"sensor_a"), 2);
        assert_eq!(agg.current_min(&"sensor_a"), Some(15));
        assert_eq!(agg.current_max(&"sensor_a"), Some(25));
    }

    #[test]
    fn test_retract_sum_aggregator_retract_update() {
        let mut agg = RetractSumAggregator::new();
        agg.apply(ChangelogRecord::insert("k", 10, 1));
        agg.apply(ChangelogRecord::insert("k", 20, 2));
        assert_eq!(agg.current_sum(&"k"), Some(30));

        let ret = agg.apply(ChangelogRecord::update_before("k", 20, 3));
        assert_eq!(
            ret,
            vec![
                ChangelogRecord::update_before("k", 30, 3),
                ChangelogRecord::update_after("k", 10, 3)
            ]
        );
        assert_eq!(agg.current_sum(&"k"), Some(10));
        assert_eq!(agg.current_count(&"k"), 1);

        let acc = agg.apply(ChangelogRecord::update_after("k", 25, 4));
        assert_eq!(
            acc,
            vec![
                ChangelogRecord::update_before("k", 10, 4),
                ChangelogRecord::update_after("k", 35, 4)
            ]
        );
        assert_eq!(agg.current_sum(&"k"), Some(35));
        assert_eq!(agg.current_count(&"k"), 2);
    }

    #[test]
    fn test_retract_sum_aggregator_full_delete() {
        let mut agg = RetractSumAggregator::new();
        let emits1 = agg.apply(ChangelogRecord::insert("user_1", 100, 10));
        assert_eq!(emits1, vec![ChangelogRecord::insert("user_1", 100, 10)]);

        let emits2 = agg.apply(ChangelogRecord::delete("user_1", 100, 20));
        assert_eq!(emits2, vec![ChangelogRecord::delete("user_1", 100, 20)]);

        assert_eq!(agg.current_sum(&"user_1"), None);
        assert_eq!(agg.current_count(&"user_1"), 0);
        assert_eq!(agg.current_min(&"user_1"), None);
        assert_eq!(agg.current_max(&"user_1"), None);
        assert!(agg.is_empty());
    }

    #[test]
    fn test_retract_sum_aggregator_multiset_min_max() {
        let mut agg = RetractSumAggregator::new();
        agg.apply(ChangelogRecord::insert("k", 10, 1));
        agg.apply(ChangelogRecord::insert("k", 10, 2));
        agg.apply(ChangelogRecord::insert("k", 5, 3));
        agg.apply(ChangelogRecord::insert("k", 30, 4));

        assert_eq!(agg.current_sum(&"k"), Some(55));
        assert_eq!(agg.current_count(&"k"), 4);
        assert_eq!(agg.current_min(&"k"), Some(5));
        assert_eq!(agg.current_max(&"k"), Some(30));

        agg.apply(ChangelogRecord::delete("k", 5, 5));
        assert_eq!(agg.current_min(&"k"), Some(10));

        agg.apply(ChangelogRecord::delete("k", 10, 6));
        assert_eq!(agg.current_min(&"k"), Some(10));
        assert_eq!(agg.current_count(&"k"), 2);

        agg.apply(ChangelogRecord::delete("k", 30, 7));
        assert_eq!(agg.current_min(&"k"), Some(10));
        assert_eq!(agg.current_max(&"k"), Some(10));
        assert_eq!(agg.current_count(&"k"), 1);
    }

    #[test]
    fn test_retract_sum_aggregator_negative_values() {
        let mut agg = RetractSumAggregator::new();
        agg.apply(ChangelogRecord::insert("k", -20, 1));
        agg.apply(ChangelogRecord::insert("k", -5, 2));

        assert_eq!(agg.current_sum(&"k"), Some(-25));
        assert_eq!(agg.current_min(&"k"), Some(-20));
        assert_eq!(agg.current_max(&"k"), Some(-5));

        agg.apply(ChangelogRecord::update_before("k", -20, 3));
        assert_eq!(agg.current_sum(&"k"), Some(-5));
        assert_eq!(agg.current_min(&"k"), Some(-5));
        assert_eq!(agg.current_max(&"k"), Some(-5));
    }

    #[test]
    fn test_materializer_upsert_to_changelog() {
        let mut mat: ChangelogMaterializer<&str, &str> = ChangelogMaterializer::new();

        let r1 = mat.upsert("u1", "alice", 100);
        assert_eq!(r1, vec![ChangelogRecord::insert("u1", "alice", 100)]);

        let r2 = mat.upsert("u1", "alice", 101);
        assert!(r2.is_empty());

        let r3 = mat.upsert("u1", "bob", 102);
        assert_eq!(
            r3,
            vec![
                ChangelogRecord::update_before("u1", "alice", 102),
                ChangelogRecord::update_after("u1", "bob", 102)
            ]
        );

        let r4 = mat.delete(&"u1", 103);
        assert_eq!(r4, vec![ChangelogRecord::delete("u1", "bob", 103)]);

        let r5 = mat.delete(&"u1", 104);
        assert!(r5.is_empty());
    }

    #[test]
    fn test_materializer_apply_changelog_stream() {
        let mut mat: ChangelogMaterializer<String, i64> = ChangelogMaterializer::new();

        mat.apply(ChangelogRecord::insert("k1".to_string(), 10, 1));
        assert_eq!(mat.get(&"k1".to_string()), Some(&10));
        assert_eq!(mat.len(), 1);

        mat.apply(ChangelogRecord::update_before("k1".to_string(), 10, 2));
        assert_eq!(mat.get(&"k1".to_string()), Some(&10));

        mat.apply(ChangelogRecord::update_after("k1".to_string(), 25, 2));
        assert_eq!(mat.get(&"k1".to_string()), Some(&25));

        let snap = mat.snapshot();
        assert_eq!(snap.get("k1"), Some(&25));

        mat.apply(ChangelogRecord::delete("k1".to_string(), 25, 3));
        assert!(mat.is_empty());
        assert!(!mat.contains_key(&"k1".to_string()));
    }

    #[test]
    fn test_end_to_end_upsert_to_aggregate_pipeline() {
        let mut source_materializer = ChangelogMaterializer::new();
        let mut sum_aggregator = RetractSumAggregator::new();
        let mut sink_materializer = ChangelogMaterializer::new();

        // 1. Account 1 deposited 50
        for rec in source_materializer.upsert("acct_1", 50, 1000) {
            for agg_rec in sum_aggregator.apply(rec) {
                sink_materializer.apply(agg_rec);
            }
        }
        assert_eq!(sink_materializer.get(&"acct_1"), Some(&50));

        // 2. Account 1 updated balance to 70 (-U 50, +U 70)
        for rec in source_materializer.upsert("acct_1", 70, 2000) {
            for agg_rec in sum_aggregator.apply(rec) {
                sink_materializer.apply(agg_rec);
            }
        }
        assert_eq!(sink_materializer.get(&"acct_1"), Some(&70));

        // 3. Account 1 closed (delete)
        for rec in source_materializer.delete(&"acct_1", 3000) {
            for agg_rec in sum_aggregator.apply(rec) {
                sink_materializer.apply(agg_rec);
            }
        }
        assert_eq!(sink_materializer.get(&"acct_1"), None);
        assert!(sink_materializer.is_empty());
        assert!(sum_aggregator.is_empty());
    }
}
