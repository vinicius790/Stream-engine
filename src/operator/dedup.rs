//! Production-grade stream deduplication operator for stateful stream processing engines.
//!
//! Provides time-based deduplication with configurable retention policies (`KeepFirst` vs `KeepLast`),
//! bounded memory capacities (`max_keys`), watermarked time eviction, and real-time operational metrics.

use std::collections::HashMap;
use std::fmt;
use std::hash::Hash;

/// The outcome of evaluating a stream event against deduplication state.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum DedupOutcome {
    /// The event is unique (first observation within the TTL window or previously expired).
    Unique,
    /// The event is a duplicate of a previously recorded event within the active TTL window.
    Duplicate,
}

impl DedupOutcome {
    /// Returns `true` if the outcome is [`DedupOutcome::Unique`].
    #[inline]
    pub fn is_unique(&self) -> bool {
        matches!(self, Self::Unique)
    }

    /// Returns `true` if the outcome is [`DedupOutcome::Duplicate`].
    #[inline]
    pub fn is_duplicate(&self) -> bool {
        matches!(self, Self::Duplicate)
    }
}

impl fmt::Display for DedupOutcome {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Unique => write!(f, "UNIQUE"),
            Self::Duplicate => write!(f, "DUPLICATE"),
        }
    }
}

/// Retention policy governing timestamp progression when duplicate events are observed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub enum DedupRetentionPolicy {
    /// Keep the timestamp of the first observed event. The deduplication TTL window
    /// expires at `first_timestamp + ttl_ms`, regardless of subsequent duplicate occurrences.
    #[default]
    KeepFirst,
    /// Update the timestamp to the most recent duplicate event. Each duplicate
    /// refreshes the deduplication TTL window, sliding it forward to `latest_timestamp + ttl_ms`.
    KeepLast,
}

impl fmt::Display for DedupRetentionPolicy {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::KeepFirst => write!(f, "KeepFirst"),
            Self::KeepLast => write!(f, "KeepLast"),
        }
    }
}

/// Metadata and tracking state for an individual deduplication key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DedupEntryStats {
    /// Active expiration anchor timestamp in milliseconds.
    pub timestamp: i64,
    /// Event timestamp when this key was first observed in the current active window.
    pub first_seen_ms: i64,
    /// Event timestamp of the most recent observation of this key.
    pub last_seen_ms: i64,
    /// Number of observations of this key in the current window (1 = unique, >1 = duplicates).
    pub occurrence_count: u64,
}

/// Stateful stream deduplication operator with time-to-live (TTL) tracking and bounded capacity.
///
/// # Type Parameters
/// * `K`: The key type used to identify distinct stream events. Must implement `Eq`, `Hash`, and `Clone`.
#[derive(Debug, Clone)]
pub struct DeduplicationOperator<K: Eq + Hash + Clone> {
    /// Time-to-live duration in milliseconds.
    ttl_ms: i64,
    /// Retention policy governing timestamp updates on duplicate events.
    policy: DedupRetentionPolicy,
    /// Maximum number of distinct keys tracked simultaneously. 0 or `usize::MAX` means unbounded.
    max_keys: usize,
    /// Map of tracked keys to their deduplication entry state.
    entries: HashMap<K, DedupEntryStats>,
    /// Cumulative counter of unique events processed.
    unique_count: u64,
    /// Cumulative counter of duplicate events detected.
    duplicate_count: u64,
}

impl<K: Eq + Hash + Clone> DeduplicationOperator<K> {
    /// Default capacity sentinel representing unbounded key tracking.
    pub const UNBOUNDED_CAPACITY: usize = usize::MAX;

    /// Creates a new `DeduplicationOperator` with the specified TTL and default settings.
    ///
    /// Defaults to `DedupRetentionPolicy::KeepFirst` and unbounded capacity (`usize::MAX`).
    ///
    /// # Arguments
    /// * `ttl_ms` - Time-to-live window in milliseconds.
    pub fn new(ttl_ms: i64) -> Self {
        Self::with_policy(
            ttl_ms,
            DedupRetentionPolicy::KeepFirst,
            Self::UNBOUNDED_CAPACITY,
        )
    }

    /// Creates a new `DeduplicationOperator` with custom policy and capacity bounds.
    ///
    /// # Arguments
    /// * `ttl_ms` - Time-to-live window in milliseconds.
    /// * `policy` - The [`DedupRetentionPolicy`] to apply upon duplicate arrival.
    /// * `max_keys` - Maximum tracked keys. Passing `0` or `usize::MAX` configures unbounded storage.
    pub fn with_policy(ttl_ms: i64, policy: DedupRetentionPolicy, max_keys: usize) -> Self {
        let effective_max = if max_keys == 0 {
            Self::UNBOUNDED_CAPACITY
        } else {
            max_keys
        };
        let initial_capacity = if effective_max < 1024 {
            effective_max
        } else {
            1024
        };

        Self {
            ttl_ms,
            policy,
            max_keys: effective_max,
            entries: HashMap::with_capacity(initial_capacity),
            unique_count: 0,
            duplicate_count: 0,
        }
    }

    /// Evaluates an incoming event against the active deduplication state.
    ///
    /// Records the event and updates metrics accordingly.
    ///
    /// # Arguments
    /// * `key` - The deduplication key identifying the event.
    /// * `event_time_ms` - The timestamp of the event in milliseconds.
    ///
    /// # Returns
    /// * `DedupOutcome::Unique` if the key is new or its previous entry expired.
    /// * `DedupOutcome::Duplicate` if the key exists within the active TTL window.
    pub fn check_and_record(&mut self, key: K, event_time_ms: i64) -> DedupOutcome {
        if let Some(entry) = self.entries.get_mut(&key) {
            // Check if existing record has timed out relative to incoming event time
            let is_expired = if self.ttl_ms <= 0 {
                true
            } else if event_time_ms >= entry.timestamp {
                event_time_ms.saturating_sub(entry.timestamp) >= self.ttl_ms
            } else {
                false
            };

            if is_expired {
                // Key expired: reset entry as a new unique stream event
                entry.timestamp = event_time_ms;
                entry.first_seen_ms = event_time_ms;
                entry.last_seen_ms = event_time_ms;
                entry.occurrence_count = 1;
                self.unique_count = self.unique_count.saturating_add(1);
                DedupOutcome::Unique
            } else {
                // Key is active within TTL: duplicate event
                entry.occurrence_count = entry.occurrence_count.saturating_add(1);
                entry.last_seen_ms = entry.last_seen_ms.max(event_time_ms);

                if self.policy == DedupRetentionPolicy::KeepLast && event_time_ms > entry.timestamp
                {
                    entry.timestamp = event_time_ms;
                }

                self.duplicate_count = self.duplicate_count.saturating_add(1);
                DedupOutcome::Duplicate
            }
        } else {
            // New key: enforce bounded capacity before insertion if configured
            if self.max_keys != Self::UNBOUNDED_CAPACITY && self.entries.len() >= self.max_keys {
                self.evict_oldest_key();
            }

            self.entries.insert(
                key,
                DedupEntryStats {
                    timestamp: event_time_ms,
                    first_seen_ms: event_time_ms,
                    last_seen_ms: event_time_ms,
                    occurrence_count: 1,
                },
            );
            self.unique_count = self.unique_count.saturating_add(1);
            DedupOutcome::Unique
        }
    }

    /// Evicts all tracked entries that have expired relative to the provided watermark.
    ///
    /// An entry expires when `entry.timestamp + ttl_ms <= watermark_ms`.
    ///
    /// # Arguments
    /// * `watermark_ms` - Monotonic watermark timestamp in milliseconds.
    ///
    /// # Returns
    /// The number of expired keys removed from state storage.
    pub fn evict_expired(&mut self, watermark_ms: i64) -> usize {
        let initial_count = self.entries.len();
        let ttl = self.ttl_ms;

        self.entries.retain(|_, entry| {
            if ttl <= 0 {
                false
            } else {
                entry.timestamp.saturating_add(ttl) > watermark_ms
            }
        });

        initial_count.saturating_sub(self.entries.len())
    }

    /// Evicts the single tracked entry with the oldest timestamp to satisfy capacity limits.
    fn evict_oldest_key(&mut self) -> bool {
        if let Some(oldest_key) = self
            .entries
            .iter()
            .min_by_key(|(_, entry)| entry.timestamp)
            .map(|(k, _)| k.clone())
        {
            self.entries.remove(&oldest_key);
            true
        } else {
            false
        }
    }

    /// Returns the total number of unique events recorded.
    #[inline]
    pub fn unique_count(&self) -> u64 {
        self.unique_count
    }

    /// Returns the total number of duplicate events detected.
    #[inline]
    pub fn duplicate_count(&self) -> u64 {
        self.duplicate_count
    }

    /// Returns the total number of events (unique + duplicate) evaluated.
    #[inline]
    pub fn total_processed(&self) -> u64 {
        self.unique_count.saturating_add(self.duplicate_count)
    }

    /// Returns the current number of keys actively tracked in state.
    #[inline]
    pub fn tracked_keys(&self) -> usize {
        self.entries.len()
    }

    /// Returns the ratio of duplicate events to total events processed (`duplicates / total`).
    ///
    /// Returns `0.0` if no events have been evaluated yet.
    pub fn duplicate_ratio(&self) -> f64 {
        let total = self.total_processed();
        if total == 0 {
            0.0
        } else {
            self.duplicate_count as f64 / total as f64
        }
    }

    /// Returns the configured time-to-live duration in milliseconds.
    #[inline]
    pub fn ttl_ms(&self) -> i64 {
        self.ttl_ms
    }

    /// Returns the configured duplicate retention policy.
    #[inline]
    pub fn policy(&self) -> DedupRetentionPolicy {
        self.policy
    }

    /// Returns the maximum key capacity limit.
    #[inline]
    pub fn max_keys(&self) -> usize {
        self.max_keys
    }

    /// Returns `true` if the given key is currently being tracked in state.
    #[inline]
    pub fn contains_key(&self, key: &K) -> bool {
        self.entries.contains_key(key)
    }

    /// Retrieves detailed statistics for a tracked key, if present.
    pub fn get_entry_stats(&self, key: &K) -> Option<&DedupEntryStats> {
        self.entries.get(key)
    }

    /// Clears all tracked keys from state without resetting lifetime counter metrics.
    pub fn clear_state(&mut self) {
        self.entries.clear();
    }

    /// Returns `true` if no keys are currently tracked in state.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Resets all unique, duplicate, and ratio counters to zero.
    pub fn reset_metrics(&mut self) {
        self.unique_count = 0;
        self.duplicate_count = 0;
    }

    /// Shrinks internal hash map allocation to fit current tracked keys.
    pub fn shrink_to_fit(&mut self) {
        self.entries.shrink_to_fit();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_basic_unique_and_duplicate() {
        let mut op = DeduplicationOperator::new(1000);
        assert_eq!(op.check_and_record("msg-1", 100), DedupOutcome::Unique);
        assert_eq!(op.check_and_record("msg-1", 200), DedupOutcome::Duplicate);
        assert_eq!(op.check_and_record("msg-2", 300), DedupOutcome::Unique);
        assert_eq!(op.unique_count(), 2);
        assert_eq!(op.duplicate_count(), 1);
        assert_eq!(op.tracked_keys(), 2);
        assert!(op.contains_key(&"msg-1"));
        assert!(op.contains_key(&"msg-2"));
    }

    #[test]
    fn test_ttl_expiration_via_event_time() {
        let mut op = DeduplicationOperator::new(500);
        assert_eq!(op.check_and_record("sensor-a", 100), DedupOutcome::Unique);
        assert_eq!(
            op.check_and_record("sensor-a", 300),
            DedupOutcome::Duplicate
        );
        // At t=650: 650 - 100 = 550 >= 500 (TTL exceeded)
        assert_eq!(op.check_and_record("sensor-a", 650), DedupOutcome::Unique);
        assert_eq!(op.unique_count(), 2);
        assert_eq!(op.duplicate_count(), 1);
    }

    #[test]
    fn test_watermark_eviction() {
        let mut op = DeduplicationOperator::new(1000);
        op.check_and_record("key-1", 100);
        op.check_and_record("key-2", 500);
        op.check_and_record("key-3", 1200);

        assert_eq!(op.tracked_keys(), 3);
        // Watermark 1099: key-1 expires at 100 + 1000 = 1100 > 1099, so none evicted
        assert_eq!(op.evict_expired(1099), 0);
        assert_eq!(op.tracked_keys(), 3);

        // Watermark 1100: key-1 has 1100 <= 1100 -> evicted
        assert_eq!(op.evict_expired(1100), 1);
        assert_eq!(op.tracked_keys(), 2);
        assert!(!op.contains_key(&"key-1"));
        assert!(op.contains_key(&"key-2"));

        // Watermark 2500: evicts key-2 (1500) and key-3 (2200)
        assert_eq!(op.evict_expired(2500), 2);
        assert_eq!(op.tracked_keys(), 0);
        assert!(op.is_empty());
    }

    #[test]
    fn test_keep_first_policy() {
        let mut op = DeduplicationOperator::with_policy(
            1000,
            DedupRetentionPolicy::KeepFirst,
            DeduplicationOperator::<&str>::UNBOUNDED_CAPACITY,
        );
        assert_eq!(op.check_and_record("id-1", 100), DedupOutcome::Unique);
        assert_eq!(op.check_and_record("id-1", 600), DedupOutcome::Duplicate);

        // With KeepFirst, anchor timestamp remains 100.
        // Therefore at event_time = 1100 (1100 - 100 = 1000 >= ttl), it is Unique!
        assert_eq!(op.check_and_record("id-1", 1100), DedupOutcome::Unique);
    }

    #[test]
    fn test_keep_last_policy() {
        let mut op = DeduplicationOperator::with_policy(
            1000,
            DedupRetentionPolicy::KeepLast,
            DeduplicationOperator::<&str>::UNBOUNDED_CAPACITY,
        );
        assert_eq!(op.check_and_record("id-1", 100), DedupOutcome::Unique);
        assert_eq!(op.check_and_record("id-1", 600), DedupOutcome::Duplicate);

        // With KeepLast, anchor timestamp updated to 600.
        // At event_time = 1100: 1100 - 600 = 500 < 1000, so it is still a Duplicate!
        assert_eq!(op.check_and_record("id-1", 1100), DedupOutcome::Duplicate);
        // At event_time = 2100: 2100 - 1100 = 1000 >= 1000, now it is Unique!
        assert_eq!(op.check_and_record("id-1", 2100), DedupOutcome::Unique);
    }

    #[test]
    fn test_max_keys_capacity_eviction() {
        let mut op = DeduplicationOperator::with_policy(
            10_000,
            DedupRetentionPolicy::KeepFirst,
            3, // Max 3 keys
        );
        assert_eq!(op.check_and_record("k1", 100), DedupOutcome::Unique);
        assert_eq!(op.check_and_record("k2", 200), DedupOutcome::Unique);
        assert_eq!(op.check_and_record("k3", 300), DedupOutcome::Unique);
        assert_eq!(op.tracked_keys(), 3);

        // Inserting 4th key should evict oldest ("k1" with timestamp 100)
        assert_eq!(op.check_and_record("k4", 400), DedupOutcome::Unique);
        assert_eq!(op.tracked_keys(), 3);
        assert!(!op.contains_key(&"k1"));
        assert!(op.contains_key(&"k2"));
        assert!(op.contains_key(&"k3"));
        assert!(op.contains_key(&"k4"));
    }

    #[test]
    fn test_duplicate_ratio_and_metrics() {
        let mut op = DeduplicationOperator::new(1000);
        assert_eq!(op.duplicate_ratio(), 0.0);

        op.check_and_record("k1", 100); // 1 Unique
        op.check_and_record("k1", 200); // 1 Duplicate
        assert_eq!(op.unique_count(), 1);
        assert_eq!(op.duplicate_count(), 1);
        assert_eq!(op.total_processed(), 2);
        assert!((op.duplicate_ratio() - 0.5).abs() < f64::EPSILON);

        op.check_and_record("k1", 300); // 2 Duplicates out of 3 total
        assert!((op.duplicate_ratio() - (2.0 / 3.0)).abs() < 1e-6);

        op.reset_metrics();
        assert_eq!(op.unique_count(), 0);
        assert_eq!(op.duplicate_count(), 0);
        assert_eq!(op.duplicate_ratio(), 0.0);
        // Tracked keys should remain untouched by metric reset
        assert_eq!(op.tracked_keys(), 1);
    }

    #[test]
    fn test_multiple_distinct_keys() {
        let mut op = DeduplicationOperator::new(1000);
        for i in 0..100 {
            let key = format!("user-{}", i % 10);
            let outcome = op.check_and_record(key, i as i64 * 5);
            if i < 10 {
                assert_eq!(outcome, DedupOutcome::Unique);
            } else {
                assert_eq!(outcome, DedupOutcome::Duplicate);
            }
        }
        assert_eq!(op.unique_count(), 10);
        assert_eq!(op.duplicate_count(), 90);
        assert_eq!(op.tracked_keys(), 10);
    }

    #[test]
    fn test_out_of_order_events() {
        let mut op = DeduplicationOperator::new(1000);
        assert_eq!(op.check_and_record("evt", 500), DedupOutcome::Unique);
        // Arrival with timestamp 300 (200ms in the past relative to 500, within 1000ms TTL)
        assert_eq!(op.check_and_record("evt", 300), DedupOutcome::Duplicate);
        // Timestamp should not regress
        let stats = op.get_entry_stats(&"evt").unwrap();
        assert_eq!(stats.timestamp, 500);
        assert_eq!(stats.occurrence_count, 2);
    }

    #[test]
    fn test_clear_and_repopulation() {
        let mut op = DeduplicationOperator::new(500);
        op.check_and_record("alpha", 100);
        op.check_and_record("beta", 200);
        assert_eq!(op.tracked_keys(), 2);

        op.clear_state();
        assert!(op.is_empty());
        assert_eq!(op.tracked_keys(), 0);

        // Recording "alpha" again at t=250 should now be Unique since state was cleared
        assert_eq!(op.check_and_record("alpha", 250), DedupOutcome::Unique);
        assert_eq!(op.tracked_keys(), 1);
        assert_eq!(op.unique_count(), 3);
    }
}
