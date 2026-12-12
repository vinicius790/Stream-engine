//! Temporal Table Join Operator for Stream Processing.
//!
//! A temporal table join enriches an append-only probe stream with records from a versioned
//! changelog (build table) evaluated as-of the event time of the probe record.
//!
//! # Semantics
//! - **Validity Intervals:** Each upsert at `version_ts` initiates a validity interval `[version_ts, next_version_ts)`.
//! - **Tombstone Deletion:** Calling `delete_version` closes the preceding validity interval at `tombstone_ts`,
//!   meaning queries at `ts >= tombstone_ts` observe a deleted (absent) state until a subsequent upsert.
//! - **As-of Lookup:** Finds the latest build version with `version_ts <= probe_ts`. If that latest entry is a tombstone
//!   or no version exists prior to `probe_ts`, lookup yields `None`.
//! - **Watermark Pruning:** Once event time advances to `watermark_ts`, historical versions strictly older
//!   than the latest version valid at `watermark_ts` are obsolete and safely garbage collected.

use std::collections::{BTreeMap, HashMap};

/// Result of a successful temporal table join between a probe record and a build table version.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TemporalJoinOutput<K, L, R> {
    /// Join key identifying the entity.
    pub key: K,
    /// Probe record payload.
    pub probe: L,
    /// Matching build table version snapshot as of `probe_ts`.
    pub build_version: R,
    /// Event timestamp of the probe record.
    pub probe_ts: i64,
    /// Effective event timestamp of the matched build version (`version_ts <= probe_ts`).
    pub version_ts: i64,
}

/// In-memory versioned temporal table supporting point-in-time "as-of" lookups,
/// tombstone-based invalidations, and watermark-driven state retention.
#[derive(Debug, Clone)]
pub struct TemporalTableJoin<K, R> {
    /// Maps each key to an ordered timeline of versions.
    /// `Some(value)` indicates an active version upsert.
    /// `None` indicates a tombstone deletion closing the validity interval.
    table: HashMap<K, BTreeMap<i64, Option<R>>>,
}

impl<K: Eq + std::hash::Hash + Clone, R: Clone> Default for TemporalTableJoin<K, R> {
    fn default() -> Self {
        Self::new()
    }
}

impl<K: Eq + std::hash::Hash + Clone, R: Clone> TemporalTableJoin<K, R> {
    /// Creates a new, empty temporal table join operator.
    pub fn new() -> Self {
        Self {
            table: HashMap::new(),
        }
    }

    /// Creates a new temporal table join with pre-allocated key capacity.
    pub fn with_capacity(capacity: usize) -> Self {
        Self {
            table: HashMap::with_capacity(capacity),
        }
    }

    /// Upserts a version for the specified key at `version_ts`.
    ///
    /// This opens or updates the validity interval starting at `version_ts`.
    /// If an entry already exists at the exact `version_ts`, it is replaced.
    pub fn upsert_version(&mut self, key: K, version_ts: i64, value: R) {
        self.table
            .entry(key)
            .or_default()
            .insert(version_ts, Some(value));
    }

    /// Registers a tombstone at `tombstone_ts`, closing the validity interval of the preceding version.
    ///
    /// Subsequent lookups with `probe_ts >= tombstone_ts` will return `None` unless a newer
    /// version is upserted at a timestamp greater than `tombstone_ts`.
    pub fn delete_version(&mut self, key: K, tombstone_ts: i64) {
        self.table
            .entry(key)
            .or_default()
            .insert(tombstone_ts, None);
    }

    /// Performs a point-in-time lookup for `key` as of `probe_ts`.
    ///
    /// Returns `Some((version_ts, &build_version))` for the latest active version with `version_ts <= probe_ts`.
    /// Returns `None` if no version exists prior to `probe_ts` or if the latest entry at or before `probe_ts`
    /// is a tombstone.
    pub fn lookup_as_of(&self, key: &K, probe_ts: i64) -> Option<(i64, &R)> {
        let timeline = self.table.get(key)?;
        let (&ts, entry) = timeline.range(..=probe_ts).next_back()?;
        match entry {
            Some(value) => Some((ts, value)),
            None => None,
        }
    }

    /// Joins an incoming probe record with the build table as of `probe_ts`.
    ///
    /// Returns `Some(TemporalJoinOutput)` if a valid active version exists as of `probe_ts`,
    /// or `None` if no version is found or the key is tombstoned.
    pub fn join_probe<L>(
        &self,
        key: K,
        probe: L,
        probe_ts: i64,
    ) -> Option<TemporalJoinOutput<K, L, R>> {
        let (version_ts, build_val) = self.lookup_as_of(&key, probe_ts)?;
        Some(TemporalJoinOutput {
            key,
            probe,
            build_version: build_val.clone(),
            probe_ts,
            version_ts,
        })
    }

    /// Prunes historical versions that are strictly obsolete with respect to `watermark_ts`.
    ///
    /// For every key, retains the latest version valid at or before `watermark_ts` (and all future
    /// versions), while discarding strictly older versions whose validity interval closed at or before
    /// the watermark.
    ///
    /// Returns the total number of pruned version entries across all keys.
    pub fn prune_before_watermark(&mut self, watermark_ts: i64) -> usize {
        let mut total_pruned = 0;

        for timeline in self.table.values_mut() {
            // Find the latest version entry valid as of watermark_ts
            let cutoff_ts = timeline
                .range(..=watermark_ts)
                .next_back()
                .map(|(&ts, _)| ts);

            if let Some(cutoff) = cutoff_ts {
                let to_remove: Vec<i64> = timeline.range(..cutoff).map(|(&ts, _)| ts).collect();

                for ts in to_remove {
                    timeline.remove(&ts);
                    total_pruned += 1;
                }
            }
        }

        self.table.retain(|_, timeline| !timeline.is_empty());
        total_pruned
    }

    /// Returns the number of version entries (active and tombstones) stored for a given `key`.
    pub fn version_count(&self, key: &K) -> usize {
        self.table.get(key).map_or(0, |timeline| timeline.len())
    }

    /// Returns the total number of stored version entries across all keys.
    pub fn total_versions(&self) -> usize {
        self.table.values().map(|timeline| timeline.len()).sum()
    }

    /// Returns the number of distinct keys currently tracked.
    pub fn key_count(&self) -> usize {
        self.table.len()
    }

    /// Returns `true` if the temporal table contains no keys or versions.
    pub fn is_empty(&self) -> bool {
        self.table.is_empty()
    }

    /// Returns `true` if the table contains any version history for `key`.
    pub fn contains_key(&self, key: &K) -> bool {
        self.table.contains_key(key)
    }

    /// Returns the latest timestamp recorded for `key`, regardless of whether it is active or a tombstone.
    pub fn latest_version_ts(&self, key: &K) -> Option<i64> {
        self.table
            .get(key)
            .and_then(|timeline| timeline.keys().next_back().copied())
    }

    /// Returns the earliest timestamp recorded for `key`.
    pub fn earliest_version_ts(&self, key: &K) -> Option<i64> {
        self.table
            .get(key)
            .and_then(|timeline| timeline.keys().next().copied())
    }

    /// Computes the validity interval `[valid_from, valid_to)` for the active version matching `probe_ts`.
    ///
    /// If valid, returns `Some((valid_from, Some(valid_to)))` or `Some((valid_from, None))` if unbounded.
    /// Returns `None` if the key is not active at `probe_ts`.
    pub fn validity_interval_as_of(&self, key: &K, probe_ts: i64) -> Option<(i64, Option<i64>)> {
        let timeline = self.table.get(key)?;
        let (&valid_from, entry) = timeline.range(..=probe_ts).next_back()?;
        if entry.is_none() {
            return None;
        }

        let valid_to = timeline
            .range((valid_from + 1)..)
            .next()
            .map(|(&next_ts, _)| next_ts);

        Some((valid_from, valid_to))
    }

    /// Clears all keys and version history from the temporal table.
    pub fn clear(&mut self) {
        self.table.clear();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_temporal_table_basic_upsert_and_lookup() {
        let mut join = TemporalTableJoin::new();
        join.upsert_version("USD_EUR", 100, 0.85);

        assert_eq!(join.lookup_as_of(&"USD_EUR", 50), None);
        assert_eq!(join.lookup_as_of(&"USD_EUR", 100), Some((100, &0.85)));
        assert_eq!(join.lookup_as_of(&"USD_EUR", 150), Some((100, &0.85)));
    }

    #[test]
    fn test_temporal_table_multiple_versions_point_in_time() {
        let mut join = TemporalTableJoin::new();
        join.upsert_version(1, 100, "v1");
        join.upsert_version(1, 200, "v2");
        join.upsert_version(1, 300, "v3");

        assert_eq!(join.lookup_as_of(&1, 50), None);
        assert_eq!(join.lookup_as_of(&1, 100), Some((100, &"v1")));
        assert_eq!(join.lookup_as_of(&1, 199), Some((100, &"v1")));
        assert_eq!(join.lookup_as_of(&1, 200), Some((200, &"v2")));
        assert_eq!(join.lookup_as_of(&1, 299), Some((200, &"v2")));
        assert_eq!(join.lookup_as_of(&1, 300), Some((300, &"v3")));
        assert_eq!(join.lookup_as_of(&1, 500), Some((300, &"v3")));
    }

    #[test]
    fn test_temporal_join_probe_success_and_miss() {
        let mut join = TemporalTableJoin::new();
        join.upsert_version("user_42", 1000, "Silver");
        join.upsert_version("user_42", 2000, "Gold");

        // Successful join against historical version
        let out1 = join.join_probe("user_42", "Order_1", 1500);
        assert_eq!(
            out1,
            Some(TemporalJoinOutput {
                key: "user_42",
                probe: "Order_1",
                build_version: "Silver",
                probe_ts: 1500,
                version_ts: 1000,
            })
        );

        // Successful join against newer version
        let out2 = join.join_probe("user_42", "Order_2", 2500);
        assert_eq!(
            out2,
            Some(TemporalJoinOutput {
                key: "user_42",
                probe: "Order_2",
                build_version: "Gold",
                probe_ts: 2500,
                version_ts: 2000,
            })
        );

        // Non-existent key
        assert_eq!(join.join_probe("unknown", "Order_3", 2500), None);

        // Probe before initial version
        assert_eq!(join.join_probe("user_42", "Order_0", 500), None);
    }

    #[test]
    fn test_delete_version_closes_validity_interval() {
        let mut join = TemporalTableJoin::new();
        join.upsert_version("prod_1", 100, 19.99);
        join.delete_version("prod_1", 200);

        assert_eq!(join.lookup_as_of(&"prod_1", 150), Some((100, &19.99)));
        assert_eq!(join.lookup_as_of(&"prod_1", 200), None);
        assert_eq!(join.lookup_as_of(&"prod_1", 250), None);
    }

    #[test]
    fn test_recreation_after_tombstone() {
        let mut join = TemporalTableJoin::new();
        join.upsert_version("entity", 10, "created");
        join.delete_version("entity", 20);
        join.upsert_version("entity", 30, "recreated");

        assert_eq!(join.lookup_as_of(&"entity", 15), Some((10, &"created")));
        assert_eq!(join.lookup_as_of(&"entity", 25), None);
        assert_eq!(join.lookup_as_of(&"entity", 30), Some((30, &"recreated")));
        assert_eq!(join.lookup_as_of(&"entity", 40), Some((30, &"recreated")));
    }

    #[test]
    fn test_prune_before_watermark_obsolete_history() {
        let mut join = TemporalTableJoin::new();
        join.upsert_version("k1", 10, 100);
        join.upsert_version("k1", 20, 200);
        join.upsert_version("k1", 30, 300);

        assert_eq!(join.total_versions(), 3);
        assert_eq!(join.version_count(&"k1"), 3);

        // Watermark at 25: version 10 is obsolete (closed at 20 <= 25)
        // Version 20 is the active version at watermark 25 (closed at 30 > 25), so retained.
        let pruned = join.prune_before_watermark(25);
        assert_eq!(pruned, 1);
        assert_eq!(join.total_versions(), 2);
        assert_eq!(join.version_count(&"k1"), 2);

        // Point-in-time lookups after pruning
        assert_eq!(join.lookup_as_of(&"k1", 25), Some((20, &200)));
        assert_eq!(join.lookup_as_of(&"k1", 30), Some((30, &300)));
    }

    #[test]
    fn test_prune_before_watermark_multi_key() {
        let mut join = TemporalTableJoin::new();
        join.upsert_version("a", 10, "a1");
        join.upsert_version("a", 20, "a2");
        join.upsert_version("a", 30, "a3");

        join.upsert_version("b", 15, "b1");
        join.upsert_version("b", 25, "b2");

        join.upsert_version("c", 40, "c1");

        // Watermark at 22:
        // Key 'a': latest <= 22 is 20, entries < 20 pruned: [10] (1)
        // Key 'b': latest <= 22 is 15, entries < 15 pruned: [] (0)
        // Key 'c': latest <= 22 is None, 0 pruned
        let pruned = join.prune_before_watermark(22);
        assert_eq!(pruned, 1);
        assert_eq!(join.version_count(&"a"), 2);
        assert_eq!(join.version_count(&"b"), 2);
        assert_eq!(join.version_count(&"c"), 1);
    }

    #[test]
    fn test_prune_idempotence_and_non_advancing_watermark() {
        let mut join = TemporalTableJoin::new();
        join.upsert_version("k", 10, "v1");
        join.upsert_version("k", 20, "v2");
        join.upsert_version("k", 30, "v3");

        assert_eq!(join.prune_before_watermark(25), 1);
        // Second call with same watermark prunes nothing
        assert_eq!(join.prune_before_watermark(25), 0);
        // Call with older watermark prunes nothing
        assert_eq!(join.prune_before_watermark(15), 0);
    }

    #[test]
    fn test_version_count_and_total_versions_accounting() {
        let mut join = TemporalTableJoin::new();
        assert_eq!(join.version_count(&"missing"), 0);
        assert_eq!(join.total_versions(), 0);
        assert!(join.is_empty());

        join.upsert_version("k1", 100, 1);
        join.upsert_version("k1", 200, 2);
        join.upsert_version("k2", 150, 3);
        join.delete_version("k2", 250);

        assert_eq!(join.version_count(&"k1"), 2);
        assert_eq!(join.version_count(&"k2"), 2);
        assert_eq!(join.total_versions(), 4);
        assert_eq!(join.key_count(), 2);
        assert!(!join.is_empty());
    }

    #[test]
    fn test_overwrite_same_timestamp() {
        let mut join = TemporalTableJoin::new();
        join.upsert_version("k", 100, "first");
        join.upsert_version("k", 100, "second");

        assert_eq!(join.version_count(&"k"), 1);
        assert_eq!(join.total_versions(), 1);
        assert_eq!(join.lookup_as_of(&"k", 100), Some((100, &"second")));
    }

    #[test]
    fn test_validity_interval_as_of() {
        let mut join = TemporalTableJoin::new();
        join.upsert_version("k", 100, "val1");
        join.upsert_version("k", 200, "val2");
        join.delete_version("k", 300);

        // Before first version
        assert_eq!(join.validity_interval_as_of(&"k", 50), None);
        // During val1: [100, 200)
        assert_eq!(
            join.validity_interval_as_of(&"k", 150),
            Some((100, Some(200)))
        );
        // During val2: [200, 300)
        assert_eq!(
            join.validity_interval_as_of(&"k", 250),
            Some((200, Some(300)))
        );
        // After tombstone: None
        assert_eq!(join.validity_interval_as_of(&"k", 350), None);
    }
}
