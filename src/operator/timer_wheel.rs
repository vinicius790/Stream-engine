//! Hierarchical timing wheel for high-throughput, low-overhead event timer management.
//!
//! Implements a multi-level timing wheel (Varghese & Lauck) capable of scheduling,
//! cancelling, cascading, and advancing timer entries across dynamic hierarchies.

use std::collections::BTreeMap;

/// An individual timer entry scheduled on the hierarchical timer wheel.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct WheelTimerEntry<K> {
    /// Target timestamp in milliseconds at which this timer is scheduled to expire.
    pub timestamp_ms: i64,
    /// Identifier or payload associated with this timer.
    pub key: K,
}

/// Operational counters and diagnostics for the hierarchical timer wheel.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct TimerWheelMetrics {
    /// Total number of unique timers successfully scheduled.
    pub scheduled_total: u64,
    /// Total number of timers that reached expiration and fired.
    pub fired_total: u64,
    /// Total number of pending timers successfully cancelled before firing.
    pub cancelled_total: u64,
    /// Total number of duplicate timer scheduling attempts ignored.
    pub deduplicated_total: u64,
    /// Total number of timer migrations down the wheel hierarchy.
    pub cascades_total: u64,
}

/// Internal wheel level containing circular slots.
#[derive(Debug, Clone)]
struct WheelLevel<K> {
    /// Duration of each slot at this level in milliseconds.
    slot_duration: i64,
    /// Circular slots storing timer entries.
    slots: Vec<Vec<WheelTimerEntry<K>>>,
}

/// Hierarchical timing wheel managing timer lifecycle with O(1) amortized operations.
#[derive(Debug, Clone)]
pub struct HierarchicalTimerWheel<K: Ord + Clone> {
    /// Initial baseline start time in milliseconds.
    start_ms: i64,
    /// Current progressed time in milliseconds.
    current_time_ms: i64,
    /// Resolution of the lowest level (level 0) in milliseconds.
    tick_ms: i64,
    /// Number of slots per wheel level.
    wheel_slots: usize,
    /// Dynamic hierarchy of timing wheels.
    levels: Vec<WheelLevel<K>>,
    /// Fast index mapping `(timestamp_ms, key)` to `(level_idx, slot_idx)`.
    timer_locations: BTreeMap<(i64, K), (usize, usize)>,
    /// Sorted multiset of active expiration timestamps for fast peeking.
    active_timestamps: BTreeMap<i64, usize>,
    /// Operational telemetry metrics.
    metrics: TimerWheelMetrics,
}

impl<K: Ord + Clone> HierarchicalTimerWheel<K> {
    /// Creates a new `HierarchicalTimerWheel` starting at `start_ms` with lowest
    /// resolution `tick_ms` and `wheel_slots` per wheel level.
    pub fn new(start_ms: i64, tick_ms: i64, wheel_slots: usize) -> Self {
        let tick_ms = tick_ms.max(1);
        let wheel_slots = wheel_slots.max(2);
        let mut levels = Vec::with_capacity(4);
        let mut duration = tick_ms;

        for _ in 0..4 {
            levels.push(WheelLevel {
                slot_duration: duration,
                slots: vec![Vec::new(); wheel_slots],
            });
            match duration.checked_mul(wheel_slots as i64) {
                Some(next) if next > 0 => duration = next,
                _ => break,
            }
        }

        Self {
            start_ms,
            current_time_ms: start_ms,
            tick_ms,
            wheel_slots,
            levels,
            timer_locations: BTreeMap::new(),
            active_timestamps: BTreeMap::new(),
            metrics: TimerWheelMetrics::default(),
        }
    }

    /// Schedules a timer for `key` to fire at `timestamp_ms`.
    ///
    /// If an identical `(timestamp_ms, key)` pair is already scheduled, it is
    /// deduplicated and `metrics.deduplicated_total` is incremented.
    pub fn schedule(&mut self, timestamp_ms: i64, key: K) {
        if self
            .timer_locations
            .contains_key(&(timestamp_ms, key.clone()))
        {
            self.metrics.deduplicated_total += 1;
            return;
        }

        self.metrics.scheduled_total += 1;
        *self.active_timestamps.entry(timestamp_ms).or_default() += 1;

        self.insert_timer(timestamp_ms, key, self.current_time_ms);
    }

    /// Cancels a pending timer matching `timestamp_ms` and `key`.
    ///
    /// Returns `true` if the timer was found and cancelled, `false` otherwise.
    pub fn cancel(&mut self, timestamp_ms: i64, key: &K) -> bool {
        if let Some((level_idx, slot_idx)) =
            self.timer_locations.remove(&(timestamp_ms, key.clone()))
        {
            if level_idx < self.levels.len() && slot_idx < self.wheel_slots {
                if let Some(pos) = self.levels[level_idx].slots[slot_idx]
                    .iter()
                    .position(|e| e.timestamp_ms == timestamp_ms && e.key == *key)
                {
                    self.levels[level_idx].slots[slot_idx].swap_remove(pos);
                    self.decrement_active_ts(timestamp_ms);
                    self.metrics.cancelled_total += 1;
                    return true;
                }
            }
        }
        false
    }

    /// Advances the wheel's time to `now_ms`, cascading higher-level wheels and
    /// returning all expired timer entries sorted by `timestamp_ms` and `key`.
    pub fn advance_to(&mut self, now_ms: i64) -> Vec<WheelTimerEntry<K>> {
        if now_ms < self.current_time_ms {
            return Vec::new();
        }

        let mut fired = Vec::new();

        // 1. Cascade down from higher levels (top-down)
        let num_levels = self.levels.len();
        for l in (1..num_levels).rev() {
            let d_l = self.levels[l].slot_duration;
            for s in 0..self.wheel_slots {
                if self.levels[l].slots[s].is_empty() {
                    continue;
                }

                let sample_ts = self.levels[l].slots[s][0].timestamp_ms;
                let tick = (sample_ts - self.start_ms).div_euclid(d_l);
                let bucket_start = self.start_ms + tick * d_l;

                if bucket_start <= now_ms {
                    let drained: Vec<WheelTimerEntry<K>> =
                        std::mem::take(&mut self.levels[l].slots[s]);
                    for entry in drained {
                        self.metrics.cascades_total += 1;
                        if entry.timestamp_ms <= now_ms {
                            self.timer_locations
                                .remove(&(entry.timestamp_ms, entry.key.clone()));
                            self.decrement_active_ts(entry.timestamp_ms);
                            self.metrics.fired_total += 1;
                            fired.push(entry);
                        } else {
                            self.insert_timer(entry.timestamp_ms, entry.key, now_ms);
                        }
                    }
                }
            }
        }

        // 2. Fire expired timers from Level 0
        for s in 0..self.wheel_slots {
            if self.levels[0].slots[s].is_empty() {
                continue;
            }

            let mut remaining = Vec::new();
            let entries: Vec<WheelTimerEntry<K>> = std::mem::take(&mut self.levels[0].slots[s]);
            for entry in entries {
                if entry.timestamp_ms <= now_ms {
                    self.timer_locations
                        .remove(&(entry.timestamp_ms, entry.key.clone()));
                    self.decrement_active_ts(entry.timestamp_ms);
                    self.metrics.fired_total += 1;
                    fired.push(entry);
                } else {
                    remaining.push(entry);
                }
            }
            self.levels[0].slots[s] = remaining;
        }

        self.current_time_ms = now_ms;
        fired.sort_by(|a, b| {
            a.timestamp_ms
                .cmp(&b.timestamp_ms)
                .then_with(|| a.key.cmp(&b.key))
        });
        fired
    }

    /// Peeks the earliest scheduled expiration timestamp among all pending timers.
    pub fn peek_next_expiration(&self) -> Option<i64> {
        self.active_timestamps.keys().next().copied()
    }

    /// Returns the current simulated time of the wheel in milliseconds.
    pub fn current_time_ms(&self) -> i64 {
        self.current_time_ms
    }

    /// Returns the count of pending timers currently held in the wheel.
    pub fn pending_len(&self) -> usize {
        self.timer_locations.len()
    }

    /// Returns `true` if there are no pending timers in the wheel.
    pub fn is_empty(&self) -> bool {
        self.timer_locations.is_empty()
    }

    /// Returns a reference to the wheel's cumulative operational metrics.
    pub fn metrics(&self) -> &TimerWheelMetrics {
        &self.metrics
    }

    /// Dynamically expands the wheel hierarchy if `timestamp_ms` exceeds existing span.
    fn ensure_level_for_timestamp(&mut self, timestamp_ms: i64) {
        while let Some(last_level) = self.levels.last() {
            let d_last = last_level.slot_duration;
            let current_tick = (self.current_time_ms - self.start_ms).div_euclid(d_last);
            let limit = match (current_tick + self.wheel_slots as i64).checked_mul(d_last) {
                Some(prod) => self.start_ms.checked_add(prod).unwrap_or(i64::MAX),
                None => i64::MAX,
            };

            if timestamp_ms < limit {
                break;
            }

            match d_last.checked_mul(self.wheel_slots as i64) {
                Some(next_duration) if next_duration > 0 => {
                    self.levels.push(WheelLevel {
                        slot_duration: next_duration,
                        slots: vec![Vec::new(); self.wheel_slots],
                    });
                }
                _ => break,
            }
        }
    }

    /// Places a timer entry into the appropriate level and slot relative to `ref_time_ms`.
    fn insert_timer(&mut self, timestamp_ms: i64, key: K, ref_time_ms: i64) {
        if timestamp_ms <= ref_time_ms {
            let current_tick = (ref_time_ms - self.start_ms).div_euclid(self.tick_ms);
            let slot_idx = (current_tick.rem_euclid(self.wheel_slots as i64)) as usize;
            self.levels[0].slots[slot_idx].push(WheelTimerEntry {
                timestamp_ms,
                key: key.clone(),
            });
            self.timer_locations
                .insert((timestamp_ms, key), (0, slot_idx));
            return;
        }

        self.ensure_level_for_timestamp(timestamp_ms);

        let num_levels = self.levels.len();
        for l in 0..num_levels {
            let d_l = self.levels[l].slot_duration;
            let current_tick_l = (ref_time_ms - self.start_ms).div_euclid(d_l);
            let limit_l = match (current_tick_l + self.wheel_slots as i64).checked_mul(d_l) {
                Some(prod) => self.start_ms.checked_add(prod).unwrap_or(i64::MAX),
                None => i64::MAX,
            };

            if timestamp_ms < limit_l || l == num_levels - 1 {
                let tick = (timestamp_ms - self.start_ms).div_euclid(d_l);
                let slot_idx = (tick.rem_euclid(self.wheel_slots as i64)) as usize;
                self.levels[l].slots[slot_idx].push(WheelTimerEntry {
                    timestamp_ms,
                    key: key.clone(),
                });
                self.timer_locations
                    .insert((timestamp_ms, key), (l, slot_idx));
                return;
            }
        }
    }

    /// Decrements the reference count for an expiration timestamp in `active_timestamps`.
    fn decrement_active_ts(&mut self, timestamp_ms: i64) {
        if let std::collections::btree_map::Entry::Occupied(mut entry) =
            self.active_timestamps.entry(timestamp_ms)
        {
            if *entry.get() <= 1 {
                entry.remove();
            } else {
                *entry.get_mut() -= 1;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_basic_schedule_and_fire() {
        let mut wheel = HierarchicalTimerWheel::new(0, 10, 8);
        wheel.schedule(50, "k1");
        assert_eq!(wheel.pending_len(), 1);
        assert_eq!(wheel.peek_next_expiration(), Some(50));

        let fired = wheel.advance_to(40);
        assert!(fired.is_empty());
        assert_eq!(wheel.current_time_ms(), 40);

        let fired = wheel.advance_to(50);
        assert_eq!(fired.len(), 1);
        assert_eq!(fired[0].key, "k1");
        assert_eq!(fired[0].timestamp_ms, 50);
        assert_eq!(wheel.pending_len(), 0);
        assert_eq!(wheel.metrics().fired_total, 1);
    }

    #[test]
    fn test_deduplication() {
        let mut wheel = HierarchicalTimerWheel::new(0, 10, 8);
        wheel.schedule(100, "k1");
        wheel.schedule(100, "k1");
        wheel.schedule(100, "k2");

        assert_eq!(wheel.pending_len(), 2);
        assert_eq!(wheel.metrics().scheduled_total, 2);
        assert_eq!(wheel.metrics().deduplicated_total, 1);
    }

    #[test]
    fn test_cancellation() {
        let mut wheel = HierarchicalTimerWheel::new(0, 10, 8);
        wheel.schedule(60, "k1");
        wheel.schedule(70, "k2");

        assert!(wheel.cancel(60, &"k1"));
        assert!(!wheel.cancel(60, &"k1"));
        assert!(!wheel.cancel(60, &"nonexistent"));

        assert_eq!(wheel.pending_len(), 1);
        assert_eq!(wheel.metrics().cancelled_total, 1);
        assert_eq!(wheel.peek_next_expiration(), Some(70));

        let fired = wheel.advance_to(100);
        assert_eq!(fired.len(), 1);
        assert_eq!(fired[0].key, "k2");
    }

    #[test]
    fn test_multi_level_cascading() {
        // level 0: tick 10, slots 4, span 40ms
        // level 1: tick 40, slots 4, span 160ms
        let mut wheel = HierarchicalTimerWheel::new(0, 10, 4);
        wheel.schedule(50, "k1"); // Lands in Level 1 (slot [40, 80))

        assert_eq!(wheel.metrics().cascades_total, 0);

        // Advance to 40 triggers bucket cascade from Level 1 down to Level 0
        let fired = wheel.advance_to(40);
        assert!(fired.is_empty());
        assert_eq!(wheel.metrics().cascades_total, 1);
        assert_eq!(wheel.pending_len(), 1);

        // Advance to 50 fires the cascaded timer
        let fired = wheel.advance_to(50);
        assert_eq!(fired.len(), 1);
        assert_eq!(fired[0].key, "k1");
        assert_eq!(wheel.metrics().fired_total, 1);
    }

    #[test]
    fn test_advance_ordering() {
        let mut wheel = HierarchicalTimerWheel::new(0, 5, 8);
        wheel.schedule(30, "b");
        wheel.schedule(20, "z");
        wheel.schedule(30, "a");
        wheel.schedule(15, "x");

        let fired = wheel.advance_to(35);
        assert_eq!(fired.len(), 4);
        assert_eq!(
            fired[0],
            WheelTimerEntry {
                timestamp_ms: 15,
                key: "x"
            }
        );
        assert_eq!(
            fired[1],
            WheelTimerEntry {
                timestamp_ms: 20,
                key: "z"
            }
        );
        assert_eq!(
            fired[2],
            WheelTimerEntry {
                timestamp_ms: 30,
                key: "a"
            }
        );
        assert_eq!(
            fired[3],
            WheelTimerEntry {
                timestamp_ms: 30,
                key: "b"
            }
        );
    }

    #[test]
    fn test_peek_next_expiration() {
        let mut wheel = HierarchicalTimerWheel::new(0, 10, 8);
        assert_eq!(wheel.peek_next_expiration(), None);

        wheel.schedule(120, "k1");
        assert_eq!(wheel.peek_next_expiration(), Some(120));

        wheel.schedule(80, "k2");
        assert_eq!(wheel.peek_next_expiration(), Some(80));

        wheel.cancel(80, &"k2");
        assert_eq!(wheel.peek_next_expiration(), Some(120));

        wheel.advance_to(150);
        assert_eq!(wheel.peek_next_expiration(), None);
    }

    #[test]
    fn test_past_and_immediate_timers() {
        let mut wheel = HierarchicalTimerWheel::new(50, 10, 8);
        wheel.schedule(30, "past");
        wheel.schedule(50, "now");

        assert_eq!(wheel.peek_next_expiration(), Some(30));

        let fired = wheel.advance_to(50);
        assert_eq!(fired.len(), 2);
        assert_eq!(fired[0].key, "past");
        assert_eq!(fired[1].key, "now");
    }

    #[test]
    fn test_multi_key_same_timestamp() {
        let mut wheel = HierarchicalTimerWheel::new(0, 10, 8);
        wheel.schedule(60, "alpha");
        wheel.schedule(60, "beta");
        wheel.schedule(60, "gamma");

        assert_eq!(wheel.pending_len(), 3);
        let fired = wheel.advance_to(60);
        assert_eq!(fired.len(), 3);
        assert_eq!(fired[0].key, "alpha");
        assert_eq!(fired[1].key, "beta");
        assert_eq!(fired[2].key, "gamma");
    }

    #[test]
    fn test_large_time_jump() {
        let mut wheel = HierarchicalTimerWheel::new(0, 10, 8);
        wheel.schedule(500, "t1");
        wheel.schedule(10_000, "t2");
        wheel.schedule(50_000, "t3");

        let fired = wheel.advance_to(100_000);
        assert_eq!(fired.len(), 3);
        assert_eq!(wheel.pending_len(), 0);
        assert_eq!(wheel.current_time_ms(), 100_000);
    }

    #[test]
    fn test_idempotent_advance_and_metrics_balance() {
        let mut wheel = HierarchicalTimerWheel::new(0, 10, 8);
        wheel.schedule(100, "a");
        wheel.schedule(200, "b");
        wheel.schedule(300, "c");

        // Advance before any expiration
        let fired = wheel.advance_to(50);
        assert!(fired.is_empty());

        // Cancel one
        wheel.cancel(200, &"b");

        // Fire one
        let fired = wheel.advance_to(150);
        assert_eq!(fired.len(), 1);

        let m = wheel.metrics();
        assert_eq!(
            wheel.pending_len() as u64,
            m.scheduled_total - m.fired_total - m.cancelled_total
        );
    }
}
