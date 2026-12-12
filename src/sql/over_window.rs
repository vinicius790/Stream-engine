//! Industrial SQL OVER Window Processing Engine
//!
//! Provides enterprise-grade streaming analytics for window specifications:
//! - Partitioning with independent state machines
//! - Rank and numbering: `ROW_NUMBER()`, `RANK()`, `DENSE_RANK()`
//! - Monotonic deques for amortized O(1) `MOVING_MIN`, `MOVING_MAX`, `MOVING_SUM`, `MOVING_AVG`
//! - Lookahead buffers for `LEAD(n)` and history tracking for `LAG(n)`
//! - Analytical distribution metrics: `PERCENT_RANK()`, `CUME_DIST()`, `NTILE(k)`
//! - Online statistical estimation: Welford running variance/std-dev and Exponential Moving Average (EMA)
//! - Temporal range windows: `RANGE BETWEEN interval_ms PRECEDING AND CURRENT ROW` handling out-of-order events via `BTreeMap`
//! - Idle partition eviction and deterministic snapshot/restore state management

#![allow(dead_code)]

use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap, VecDeque};

// ============================================================================
// 1. Core Data Models and Window Outputs
// ============================================================================

/// Output computed for an individual row processed through an `OVER (...)` window evaluator.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct OverWindowOutput {
    /// Identifier of the partition this row belongs to.
    pub partition_key: String,
    /// 1-based sequential row index within the current partition (`ROW_NUMBER()`).
    pub row_number: u64,
    /// Rank of the row based on ordering column (`RANK()`), ties share rank with gaps.
    pub rank: u64,
    /// Dense rank of the row (`DENSE_RANK()`), ties share rank without gaps.
    pub dense_rank: u64,
    /// Value from `offset` rows prior within the partition (`LAG()`).
    pub lag_value: Option<f64>,
    /// Value from `offset` rows ahead within the partition (`LEAD()`).
    pub lead_value: Option<f64>,
    /// Sliding window moving sum over the metric value.
    pub moving_sum: Option<f64>,
    /// Sliding window moving average over the metric value.
    pub moving_avg: Option<f64>,
    /// Sliding window moving minimum computed in amortized O(1) via monotonic deque.
    pub moving_min: Option<f64>,
    /// Sliding window moving maximum computed in amortized O(1) via monotonic deque.
    pub moving_max: Option<f64>,
    /// Relative rank evaluation: `(RANK - 1) / (TotalRows - 1)`.
    pub percent_rank: Option<f64>,
    /// Cumulative distribution: relative position of current order value.
    pub cume_dist: Option<f64>,
    /// Quantile bucket assignment `1..=k` based on row ordering.
    pub ntile: Option<u32>,
    /// Online Exponential Moving Average (EMA).
    pub ema: Option<f64>,
    /// Online running sample standard deviation using Welford's algorithm.
    pub running_std_dev: Option<f64>,
}

/// Output computed for an event evaluated under a `RANGE BETWEEN interval_ms PRECEDING AND CURRENT ROW` window.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RangeWindowOutput {
    /// Identifier of the partition.
    pub partition_key: String,
    /// Timestamp of the triggering event in milliseconds.
    pub current_timestamp_ms: u64,
    /// Inclusive lower bound timestamp of the active range window.
    pub window_start_ms: u64,
    /// Inclusive upper bound timestamp of the active range window.
    pub window_end_ms: u64,
    /// Total number of events falling within `[current_ts - interval_ms, current_ts]`.
    pub count: usize,
    /// Sum of all values within the active temporal range.
    pub sum: f64,
    /// Average of all values within the active temporal range.
    pub avg: Option<f64>,
    /// Minimum value observed in the active temporal range.
    pub min: Option<f64>,
    /// Maximum value observed in the active temporal range.
    pub max: Option<f64>,
    /// Value of the earliest event present in the range window.
    pub first_value: Option<f64>,
    /// Value of the latest event present in the range window.
    pub last_value: Option<f64>,
}

// ============================================================================
// 2. Monotonic Min-Max Queue (Amortized O(1) Sliding Window)
// ============================================================================

/// Double-ended monotonic queue maintaining exact moving minimum and maximum
/// over an arbitrary sliding window size in amortized O(1) operations per push.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct MonotonicMinMaxQueue {
    window_size: usize,
    head_index: u64,
    /// Deque holding `(index, value)` in monotonically increasing order of value.
    min_deque: VecDeque<(u64, f64)>,
    /// Deque holding `(index, value)` in monotonically decreasing order of value.
    max_deque: VecDeque<(u64, f64)>,
    /// FIFO buffer holding active elements within the window along with their absolute index.
    val_buffer: VecDeque<(u64, f64)>,
    /// Buffer holding lookahead items for `LEAD(n)` queries.
    lookahead_buffer: VecDeque<f64>,
    /// Running sum of values currently resident in `val_buffer`.
    running_sum: f64,
}

impl MonotonicMinMaxQueue {
    /// Creates a new monotonic sliding window queue with the specified window capacity.
    pub fn new(window_size: usize) -> Self {
        let size = if window_size == 0 { 1 } else { window_size };
        Self {
            window_size: size,
            head_index: 0,
            min_deque: VecDeque::with_capacity(size),
            max_deque: VecDeque::with_capacity(size),
            val_buffer: VecDeque::with_capacity(size),
            lookahead_buffer: VecDeque::new(),
            running_sum: 0.0,
        }
    }

    /// Pushes a new value into the sliding window.
    ///
    /// Amortized runtime is O(1) because each element is inserted into each monotonic
    /// deque exactly once and popped at most once over its entire lifetime.
    pub fn push(&mut self, val: f64) -> (Option<f64>, Option<f64>) {
        self.head_index += 1;
        let idx = self.head_index;

        // Maintain monotonic increasing deque for MIN: pop all back elements >= val
        while let Some(&(_, back_val)) = self.min_deque.back() {
            if back_val >= val || back_val.is_nan() {
                self.min_deque.pop_back();
            } else {
                break;
            }
        }
        self.min_deque.push_back((idx, val));

        // Maintain monotonic decreasing deque for MAX: pop all back elements <= val
        while let Some(&(_, back_val)) = self.max_deque.back() {
            if back_val <= val || back_val.is_nan() {
                self.max_deque.pop_back();
            } else {
                break;
            }
        }
        self.max_deque.push_back((idx, val));

        // Insert into FIFO buffer and update sum
        self.val_buffer.push_back((idx, val));
        self.running_sum += val;

        // Evict expired elements outside the sliding window
        if self.val_buffer.len() > self.window_size {
            if let Some((old_idx, old_val)) = self.val_buffer.pop_front() {
                self.running_sum -= old_val;

                // Evict from min_deque if expired
                if let Some(&(front_idx, _)) = self.min_deque.front() {
                    if front_idx <= old_idx {
                        self.min_deque.pop_front();
                    }
                }

                // Evict from max_deque if expired
                if let Some(&(front_idx, _)) = self.max_deque.front() {
                    if front_idx <= old_idx {
                        self.max_deque.pop_front();
                    }
                }
            }
        }

        (self.min(), self.max())
    }

    /// Returns the current minimum in the window in O(1) time.
    pub fn min(&self) -> Option<f64> {
        self.min_deque.front().map(|(_, v)| *v)
    }

    /// Returns the current maximum in the window in O(1) time.
    pub fn max(&self) -> Option<f64> {
        self.max_deque.front().map(|(_, v)| *v)
    }

    /// Returns the moving sum over elements in the active window.
    pub fn sum(&self) -> f64 {
        self.running_sum
    }

    /// Returns the moving average over elements in the active window.
    pub fn avg(&self) -> Option<f64> {
        if self.val_buffer.is_empty() {
            None
        } else {
            Some(self.running_sum / (self.val_buffer.len() as f64))
        }
    }

    /// Returns the number of elements currently resident in the window.
    pub fn len(&self) -> usize {
        self.val_buffer.len()
    }

    /// Returns true if the active window has no elements.
    pub fn is_empty(&self) -> bool {
        self.val_buffer.is_empty()
    }

    /// Retrieves `LAG(offset)`: the value `offset` elements prior to current head.
    pub fn lag_value(&self, offset: usize) -> Option<f64> {
        if offset == 0 || self.val_buffer.is_empty() || offset >= self.val_buffer.len() {
            None
        } else {
            let target_pos = self.val_buffer.len() - 1 - offset;
            self.val_buffer.get(target_pos).map(|(_, v)| *v)
        }
    }

    /// Appends an item to the future lookahead buffer.
    pub fn push_lookahead(&mut self, val: f64) {
        self.lookahead_buffer.push_back(val);
    }

    /// Retrieves `LEAD(offset)`: looks ahead `offset` elements from the lookahead buffer.
    pub fn lead_value(&self, offset: usize) -> Option<f64> {
        if offset == 0 || self.lookahead_buffer.is_empty() || offset > self.lookahead_buffer.len() {
            None
        } else {
            self.lookahead_buffer.get(offset - 1).copied()
        }
    }

    /// Clears internal buffers and resets indices.
    pub fn clear(&mut self) {
        self.head_index = 0;
        self.min_deque.clear();
        self.max_deque.clear();
        self.val_buffer.clear();
        self.lookahead_buffer.clear();
        self.running_sum = 0.0;
    }
}

// ============================================================================
// 3. Online Statistical Analytics (Welford StdDev & EMA)
// ============================================================================

/// Numerically stable online variance and standard deviation calculator via Welford's algorithm.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RunningStats {
    count: u64,
    mean: f64,
    m2: f64,
}

impl Default for RunningStats {
    fn default() -> Self {
        Self::new()
    }
}

impl RunningStats {
    /// Creates a new empty statistical accumulator.
    pub fn new() -> Self {
        Self {
            count: 0,
            mean: 0.0,
            m2: 0.0,
        }
    }

    /// Incorporates a new sample point into running statistics.
    pub fn update(&mut self, x: f64) {
        self.count += 1;
        let delta = x - self.mean;
        self.mean += delta / (self.count as f64);
        let delta2 = x - self.mean;
        self.m2 += delta * delta2;
    }

    /// Returns sample count.
    pub fn count(&self) -> u64 {
        self.count
    }

    /// Returns current running mean.
    pub fn mean(&self) -> Option<f64> {
        if self.count == 0 {
            None
        } else {
            Some(self.mean)
        }
    }

    /// Returns sample variance: s^2 = M2 / (n - 1).
    pub fn variance(&self) -> Option<f64> {
        if self.count < 2 {
            None
        } else {
            Some(self.m2 / ((self.count - 1) as f64))
        }
    }

    /// Returns sample standard deviation: s = sqrt(s^2).
    pub fn std_dev(&self) -> Option<f64> {
        self.variance().map(|v| v.max(0.0).sqrt())
    }
}

/// Online Exponential Moving Average (EMA) with configurable smoothing factor alpha.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ExponentialMovingAverage {
    alpha: f64,
    current_ema: Option<f64>,
}

impl ExponentialMovingAverage {
    /// Creates a new EMA calculator with given smoothing factor in range (0.0, 1.0].
    pub fn new(alpha: f64) -> Self {
        let clamped = if alpha <= 0.0 {
            0.001
        } else if alpha > 1.0 {
            1.0
        } else {
            alpha
        };
        Self {
            alpha: clamped,
            current_ema: None,
        }
    }

    /// Updates EMA with a new observation and returns updated value.
    pub fn update(&mut self, x: f64) -> f64 {
        let next_val = match self.current_ema {
            None => x,
            Some(prev) => self.alpha * x + (1.0 - self.alpha) * prev,
        };
        self.current_ema = Some(next_val);
        next_val
    }

    /// Returns current EMA value.
    pub fn value(&self) -> Option<f64> {
        self.current_ema
    }
}

// ============================================================================
// 4. Analytical Distribution Functions (PercentRank, CumeDist, Ntile)
// ============================================================================

/// Calculation helpers for standard SQL distribution functions.
pub struct AnalyticalDistribution;

impl AnalyticalDistribution {
    /// Computes SQL `PERCENT_RANK()`: `(rank - 1) / (total_rows - 1)`.
    pub fn percent_rank(rank: u64, total_rows: u64) -> f64 {
        if total_rows <= 1 || rank <= 1 {
            0.0
        } else {
            let num = (rank - 1) as f64;
            let den = (total_rows - 1) as f64;
            (num / den).clamp(0.0, 1.0)
        }
    }

    /// Computes SQL `CUME_DIST()`: `(rows with order_val <= current) / total_rows`.
    pub fn cume_dist(matching_or_less: usize, total_rows: usize) -> f64 {
        if total_rows == 0 {
            0.0
        } else {
            ((matching_or_less as f64) / (total_rows as f64)).clamp(0.0, 1.0)
        }
    }

    /// Computes standard SQL `NTILE(k)` bucket for an ordered row index.
    pub fn ntile(row_index: u64, total_rows: u64, buckets: u32) -> u32 {
        if buckets == 0 || total_rows == 0 || row_index == 0 {
            return 1;
        }
        let b = buckets as u64;
        let base_size = total_rows / b;
        let remainder = total_rows % b;
        let threshold = remainder * (base_size + 1);

        if row_index <= threshold {
            ((row_index - 1) / (base_size + 1)) as u32 + 1
        } else {
            let offset = row_index - threshold - 1;
            (remainder + (offset / base_size)) as u32 + 1
        }
    }
}

// ============================================================================
// 5. Temporal Range Window Engine (RANGE BETWEEN PRECEDING AND CURRENT ROW)
// ============================================================================

/// State engine managing `RANGE BETWEEN interval_ms PRECEDING AND CURRENT ROW`.
///
/// Uses `BTreeMap<(u64, u64), f64>` per partition to handle out-of-order stream
/// events deterministically and perform exact bounded temporal range scans.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RangeBetweenOverWindow {
    interval_ms: u64,
    /// Partition map: partition_key -> BTreeMap<(timestamp_ms, sequence_id), value>
    partitions: HashMap<String, BTreeMap<(u64, u64), f64>>,
    sequence_counter: u64,
}

impl RangeBetweenOverWindow {
    /// Creates a new temporal range window evaluator with the specified time interval in milliseconds.
    pub fn new(interval_ms: u64) -> Self {
        Self {
            interval_ms,
            partitions: HashMap::new(),
            sequence_counter: 0,
        }
    }

    /// Returns configured interval in milliseconds.
    pub fn interval_ms(&self) -> u64 {
        self.interval_ms
    }

    /// Ingests a new event into the partition, inserting in timestamp order, and computes window statistics.
    pub fn process_event(
        &mut self,
        partition_key: &str,
        timestamp_ms: u64,
        value: f64,
    ) -> RangeWindowOutput {
        self.sequence_counter += 1;
        let seq = self.sequence_counter;

        let btree = self
            .partitions
            .entry(partition_key.to_string())
            .or_default();

        btree.insert((timestamp_ms, seq), value);

        let window_start_ms = timestamp_ms.saturating_sub(self.interval_ms);
        let window_end_ms = timestamp_ms;

        let mut count = 0usize;
        let mut sum = 0.0f64;
        let mut min_val = f64::INFINITY;
        let mut max_val = f64::NEG_INFINITY;
        let mut first_val: Option<f64> = None;
        let mut last_val: Option<f64> = None;

        let start_bound = std::ops::Bound::Included((window_start_ms, 0));
        let end_bound = std::ops::Bound::Included((window_end_ms, u64::MAX));

        for (_, &val) in btree.range((start_bound, end_bound)) {
            count += 1;
            sum += val;
            if val < min_val {
                min_val = val;
            }
            if val > max_val {
                max_val = val;
            }
            if first_val.is_none() {
                first_val = Some(val);
            }
            last_val = Some(val);
        }

        RangeWindowOutput {
            partition_key: partition_key.to_string(),
            current_timestamp_ms: timestamp_ms,
            window_start_ms,
            window_end_ms,
            count,
            sum,
            avg: if count > 0 {
                Some(sum / count as f64)
            } else {
                None
            },
            min: if count > 0 { Some(min_val) } else { None },
            max: if count > 0 { Some(max_val) } else { None },
            first_value: first_val,
            last_value: last_val,
        }
    }

    /// Evicts events older than `watermark_ts - interval_ms` across all partitions.
    ///
    /// Returns total number of pruned historical events.
    pub fn evict_before(&mut self, watermark_ts: u64) -> usize {
        let cutoff_ts = watermark_ts.saturating_sub(self.interval_ms);
        let mut total_evicted = 0usize;

        for btree in self.partitions.values_mut() {
            let expired_keys: Vec<(u64, u64)> = btree
                .range((
                    std::ops::Bound::Unbounded,
                    std::ops::Bound::Excluded((cutoff_ts, 0)),
                ))
                .map(|(&k, _)| k)
                .collect();

            for k in expired_keys {
                btree.remove(&k);
                total_evicted += 1;
            }
        }

        total_evicted
    }

    /// Returns count of partitions currently tracked.
    pub fn partition_count(&self) -> usize {
        self.partitions.len()
    }

    /// Clears data for a specific partition.
    pub fn clear_partition(&mut self, partition_key: &str) -> bool {
        self.partitions.remove(partition_key).is_some()
    }
}

// ============================================================================
// 6. Partition State Machine and Evaluator
// ============================================================================

/// Internal state tracked for a single partition.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PartitionState {
    pub row_counter: u64,
    pub rank_counter: u64,
    pub dense_rank_counter: u64,
    pub last_order_val: Option<f64>,
    pub last_updated_ms: u64,
    pub min_max_queue: MonotonicMinMaxQueue,
    pub stats: RunningStats,
    pub ema: ExponentialMovingAverage,
    pub order_history: Vec<f64>,
}

impl PartitionState {
    pub fn new(window_size: usize, ema_alpha: f64) -> Self {
        Self {
            row_counter: 0,
            rank_counter: 0,
            dense_rank_counter: 0,
            last_order_val: None,
            last_updated_ms: 0,
            min_max_queue: MonotonicMinMaxQueue::new(window_size),
            stats: RunningStats::new(),
            ema: ExponentialMovingAverage::new(ema_alpha),
            order_history: Vec::new(),
        }
    }
}

/// Complete serializable snapshot of the `OverWindowEvaluator` state.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct OverWindowSnapshot {
    pub window_size: usize,
    pub ntile_buckets: u32,
    pub ema_alpha: f64,
    pub lag_offset: usize,
    pub lead_offset: usize,
    pub partitions: HashMap<String, PartitionState>,
}

/// High-throughput SQL OVER window evaluator supporting partitioned streaming data.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OverWindowEvaluator {
    window_size: usize,
    ntile_buckets: u32,
    ema_alpha: f64,
    lag_offset: usize,
    lead_offset: usize,
    partitions: HashMap<String, PartitionState>,
}

impl OverWindowEvaluator {
    /// Constructs a new `OverWindowEvaluator` with the specified row-count window size.
    pub fn new(window_size: usize) -> Self {
        Self::with_options(window_size, 4, 0.2, 1, 1)
    }

    /// Constructs an evaluator with custom analytical tuning parameters.
    pub fn with_options(
        window_size: usize,
        ntile_buckets: u32,
        ema_alpha: f64,
        lag_offset: usize,
        lead_offset: usize,
    ) -> Self {
        Self {
            window_size: if window_size == 0 { 1 } else { window_size },
            ntile_buckets: if ntile_buckets == 0 { 1 } else { ntile_buckets },
            ema_alpha,
            lag_offset,
            lead_offset,
            partitions: HashMap::new(),
        }
    }

    /// Configured sliding window size in rows.
    pub fn window_size(&self) -> usize {
        self.window_size
    }

    /// Returns the number of active partitions currently maintained in memory.
    pub fn partition_count(&self) -> usize {
        self.partitions.len()
    }

    /// Clears internal state for the specified partition key. Returns true if partition existed.
    pub fn clear_partition(&mut self, partition_key: &str) -> bool {
        self.partitions.remove(partition_key).is_some()
    }

    /// Ingests and processes a row with an implicit timestamp of 0.
    pub fn process_row(
        &mut self,
        partition_key: &str,
        order_val: f64,
        value: f64,
    ) -> OverWindowOutput {
        self.process_row_with_timestamp(partition_key, order_val, value, 0)
    }

    /// Ingests and processes a row within a partition, updating ranking, sliding aggregates,
    /// distributions, and statistical moments.
    pub fn process_row_with_timestamp(
        &mut self,
        partition_key: &str,
        order_val: f64,
        value: f64,
        timestamp_ms: u64,
    ) -> OverWindowOutput {
        let window_sz = self.window_size;
        let alpha = self.ema_alpha;

        let state = self
            .partitions
            .entry(partition_key.to_string())
            .or_insert_with(|| PartitionState::new(window_sz, alpha));

        state.row_counter += 1;
        state.last_updated_ms = timestamp_ms;
        let current_row = state.row_counter;

        // Rank and Dense Rank progression
        match state.last_order_val {
            None => {
                state.rank_counter = 1;
                state.dense_rank_counter = 1;
            }
            Some(prev_order) => {
                if (order_val - prev_order).abs() > 1e-9 {
                    state.rank_counter = current_row;
                    state.dense_rank_counter += 1;
                }
            }
        }
        state.last_order_val = Some(order_val);

        // Track order values for distribution analysis
        state.order_history.push(order_val);

        // LAG evaluation prior to inserting new element
        let lag_val = state.min_max_queue.lag_value(self.lag_offset);
        let lead_val = state.min_max_queue.lead_value(self.lead_offset);

        // Push into monotonic min-max queue (amortized O(1))
        let (min_opt, max_opt) = state.min_max_queue.push(value);
        let sum_val = state.min_max_queue.sum();
        let avg_opt = state.min_max_queue.avg();

        // Statistical aggregates
        state.stats.update(value);
        let std_dev_opt = if current_row == 1 {
            Some(0.0)
        } else {
            state.stats.std_dev().or(Some(0.0))
        };
        let ema_val = state.ema.update(value);

        // Distribution evaluations
        let pct_rank = AnalyticalDistribution::percent_rank(state.rank_counter, current_row);
        let matching_or_less = state
            .order_history
            .iter()
            .filter(|&&v| v <= order_val + 1e-9)
            .count();
        let cume = AnalyticalDistribution::cume_dist(matching_or_less, state.order_history.len());
        let ntile_val = AnalyticalDistribution::ntile(current_row, current_row, self.ntile_buckets);

        OverWindowOutput {
            partition_key: partition_key.to_string(),
            row_number: current_row,
            rank: state.rank_counter,
            dense_rank: state.dense_rank_counter,
            lag_value: lag_val,
            lead_value: lead_val,
            moving_sum: Some(sum_val),
            moving_avg: avg_opt,
            moving_min: min_opt,
            moving_max: max_opt,
            percent_rank: Some(pct_rank),
            cume_dist: Some(cume),
            ntile: Some(ntile_val),
            ema: Some(ema_val),
            running_std_dev: std_dev_opt,
        }
    }

    /// Automatically evicts partitions that have had no updates for longer than `max_idle_age_ms`.
    ///
    /// Returns the number of partitions purged from memory.
    pub fn evict_idle_partitions_older_than(
        &mut self,
        max_idle_age_ms: u64,
        current_time_ms: u64,
    ) -> usize {
        let mut keys_to_remove = Vec::new();

        for (k, state) in &self.partitions {
            let age = current_time_ms.saturating_sub(state.last_updated_ms);
            if age > max_idle_age_ms {
                keys_to_remove.push(k.clone());
            }
        }

        let evicted_count = keys_to_remove.len();
        for k in keys_to_remove {
            self.partitions.remove(&k);
        }

        evicted_count
    }

    /// Captures a point-in-time serializable snapshot of the entire evaluator state.
    pub fn snapshot(&self) -> OverWindowSnapshot {
        OverWindowSnapshot {
            window_size: self.window_size,
            ntile_buckets: self.ntile_buckets,
            ema_alpha: self.ema_alpha,
            lag_offset: self.lag_offset,
            lead_offset: self.lead_offset,
            partitions: self.partitions.clone(),
        }
    }

    /// Restores the evaluator state from a previously captured snapshot.
    pub fn restore(&mut self, snapshot: OverWindowSnapshot) {
        self.window_size = snapshot.window_size;
        self.ntile_buckets = snapshot.ntile_buckets;
        self.ema_alpha = snapshot.ema_alpha;
        self.lag_offset = snapshot.lag_offset;
        self.lead_offset = snapshot.lead_offset;
        self.partitions = snapshot.partitions;
    }
}

// ============================================================================
// 7. Comprehensive Unit Test Suite (14 In-Depth Industrial Tests)
// ============================================================================

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_row_number_rank_dense_rank_sequential() {
        let mut eval = OverWindowEvaluator::new(5);
        let out1 = eval.process_row("p1", 10.0, 100.0);
        let out2 = eval.process_row("p1", 20.0, 200.0);
        let out3 = eval.process_row("p1", 30.0, 300.0);

        assert_eq!(out1.row_number, 1);
        assert_eq!(out1.rank, 1);
        assert_eq!(out1.dense_rank, 1);

        assert_eq!(out2.row_number, 2);
        assert_eq!(out2.rank, 2);
        assert_eq!(out2.dense_rank, 2);

        assert_eq!(out3.row_number, 3);
        assert_eq!(out3.rank, 3);
        assert_eq!(out3.dense_rank, 3);
    }

    #[test]
    fn test_rank_and_dense_rank_with_ties() {
        let mut eval = OverWindowEvaluator::new(5);
        let o1 = eval.process_row("p1", 10.0, 1.0);
        let o2 = eval.process_row("p1", 10.0, 2.0); // tie
        let o3 = eval.process_row("p1", 20.0, 3.0); // new rank 3, dense rank 2
        let o4 = eval.process_row("p1", 20.0, 4.0); // tie
        let o5 = eval.process_row("p1", 30.0, 5.0); // new rank 5, dense rank 3

        assert_eq!(o1.rank, 1);
        assert_eq!(o1.dense_rank, 1);

        assert_eq!(o2.rank, 1);
        assert_eq!(o2.dense_rank, 1);

        assert_eq!(o3.rank, 3);
        assert_eq!(o3.dense_rank, 2);

        assert_eq!(o4.rank, 3);
        assert_eq!(o4.dense_rank, 2);

        assert_eq!(o5.rank, 5);
        assert_eq!(o5.dense_rank, 3);
    }

    #[test]
    fn test_monotonic_min_max_queue_sliding_window() {
        let mut q = MonotonicMinMaxQueue::new(3);

        q.push(5.0);
        assert_eq!(q.min(), Some(5.0));
        assert_eq!(q.max(), Some(5.0));
        assert_eq!(q.sum(), 5.0);

        q.push(2.0);
        assert_eq!(q.min(), Some(2.0));
        assert_eq!(q.max(), Some(5.0));
        assert_eq!(q.sum(), 7.0);

        q.push(8.0);
        assert_eq!(q.min(), Some(2.0));
        assert_eq!(q.max(), Some(8.0));
        assert_eq!(q.sum(), 15.0);

        // Window full: pushes 1.0 -> 5.0 slides out, active is [2.0, 8.0, 1.0]
        q.push(1.0);
        assert_eq!(q.min(), Some(1.0));
        assert_eq!(q.max(), Some(8.0));
        assert_eq!(q.sum(), 11.0);

        // Pushes 9.0 -> 2.0 slides out, active is [8.0, 1.0, 9.0]
        q.push(9.0);
        assert_eq!(q.min(), Some(1.0));
        assert_eq!(q.max(), Some(9.0));
        assert_eq!(q.sum(), 18.0);
    }

    #[test]
    fn test_monotonic_min_max_queue_o1_amortized_correctness() {
        let mut q = MonotonicMinMaxQueue::new(4);
        let stream = vec![42.0, 12.0, 85.0, 17.0, 9.0, 33.0, 64.0, 2.0, 99.0, 50.0];

        for i in 0..stream.len() {
            q.push(stream[i]);
            let start = if i >= 4 { i + 1 - 4 } else { 0 };
            let slice = &stream[start..=i];

            let expected_min = slice.iter().copied().fold(f64::INFINITY, f64::min);
            let expected_max = slice.iter().copied().fold(f64::NEG_INFINITY, f64::max);

            assert_eq!(q.min(), Some(expected_min));
            assert_eq!(q.max(), Some(expected_max));
        }
    }

    #[test]
    fn test_moving_sum_and_avg_window() {
        let mut eval = OverWindowEvaluator::new(3);

        let o1 = eval.process_row("dev", 1.0, 10.0);
        assert_eq!(o1.moving_sum, Some(10.0));
        assert_eq!(o1.moving_avg, Some(10.0));

        let o2 = eval.process_row("dev", 2.0, 20.0);
        assert_eq!(o2.moving_sum, Some(30.0));
        assert_eq!(o2.moving_avg, Some(15.0));

        let o3 = eval.process_row("dev", 3.0, 30.0);
        assert_eq!(o3.moving_sum, Some(60.0));
        assert_eq!(o3.moving_avg, Some(20.0));

        // 10.0 drops out, active is [20, 30, 40]
        let o4 = eval.process_row("dev", 4.0, 40.0);
        assert_eq!(o4.moving_sum, Some(90.0));
        assert_eq!(o4.moving_avg, Some(30.0));
    }

    #[test]
    fn test_lag_and_lookahead_lead() {
        let mut q = MonotonicMinMaxQueue::new(5);
        q.push_lookahead(999.0);

        q.push(10.0);
        assert_eq!(q.lag_value(1), None);
        assert_eq!(q.lead_value(1), Some(999.0));

        q.push(20.0);
        assert_eq!(q.lag_value(1), Some(10.0));

        q.push(30.0);
        assert_eq!(q.lag_value(1), Some(20.0));
        assert_eq!(q.lag_value(2), Some(10.0));
    }

    #[test]
    fn test_range_between_time_window_in_order() {
        let mut range_win = RangeBetweenOverWindow::new(1000);

        let o1 = range_win.process_event("host_a", 1000, 10.0);
        assert_eq!(o1.count, 1);
        assert_eq!(o1.sum, 10.0);
        assert_eq!(o1.min, Some(10.0));

        let o2 = range_win.process_event("host_a", 1500, 20.0);
        assert_eq!(o2.count, 2);
        assert_eq!(o2.sum, 30.0);
        assert_eq!(o2.avg, Some(15.0));

        let o3 = range_win.process_event("host_a", 2000, 30.0);
        assert_eq!(o3.count, 3);
        assert_eq!(o3.sum, 60.0);
        assert_eq!(o3.min, Some(10.0));
        assert_eq!(o3.max, Some(30.0));

        // Event at 2500 -> window is [1500, 2500], event at 1000 expired
        let o4 = range_win.process_event("host_a", 2500, 40.0);
        assert_eq!(o4.count, 3); // 1500, 2000, 2500
        assert_eq!(o4.sum, 90.0);
        assert_eq!(o4.min, Some(20.0));
        assert_eq!(o4.max, Some(40.0));
    }

    #[test]
    fn test_range_between_time_window_out_of_order() {
        let mut range_win = RangeBetweenOverWindow::new(2000);

        range_win.process_event("p1", 1000, 10.0);
        range_win.process_event("p1", 3000, 30.0);

        // Late event arriving with timestamp 2000
        let o_late = range_win.process_event("p1", 2000, 20.0);
        assert_eq!(o_late.count, 2); // 1000 and 2000 within [0, 2000]
        assert_eq!(o_late.sum, 30.0);

        // Re-evaluating at 3000 now includes late event 2000
        let o_after = range_win.process_event("p1", 3000, 0.0);
        // Range [1000, 3000] contains: 1000, 2000, 3000 (first), 3000 (second)
        assert_eq!(o_after.count, 4);
    }

    #[test]
    fn test_range_between_eviction() {
        let mut range_win = RangeBetweenOverWindow::new(1000);

        range_win.process_event("p1", 1000, 1.0);
        range_win.process_event("p1", 2000, 2.0);
        range_win.process_event("p1", 5000, 5.0);

        // Evict with watermark 5000: cutoff = 5000 - 1000 = 4000.
        // Events at 1000 and 2000 are evicted!
        let pruned = range_win.evict_before(5000);
        assert_eq!(pruned, 2);
    }

    #[test]
    fn test_percent_rank_and_cume_dist() {
        assert_eq!(AnalyticalDistribution::percent_rank(1, 1), 0.0);
        assert_eq!(AnalyticalDistribution::percent_rank(1, 5), 0.0);
        assert_eq!(AnalyticalDistribution::percent_rank(3, 5), 0.5);
        assert_eq!(AnalyticalDistribution::percent_rank(5, 5), 1.0);

        assert_eq!(AnalyticalDistribution::cume_dist(2, 4), 0.5);
        assert_eq!(AnalyticalDistribution::cume_dist(4, 4), 1.0);
    }

    #[test]
    fn test_ntile_distribution() {
        // NTILE(4) across 10 items: 10 / 4 = 2, rem = 2. First 2 buckets get 3 items, last 2 get 2 items.
        assert_eq!(AnalyticalDistribution::ntile(1, 10, 4), 1);
        assert_eq!(AnalyticalDistribution::ntile(3, 10, 4), 1);
        assert_eq!(AnalyticalDistribution::ntile(4, 10, 4), 2);
        assert_eq!(AnalyticalDistribution::ntile(6, 10, 4), 2);
        assert_eq!(AnalyticalDistribution::ntile(7, 10, 4), 3);
        assert_eq!(AnalyticalDistribution::ntile(8, 10, 4), 3);
        assert_eq!(AnalyticalDistribution::ntile(9, 10, 4), 4);
        assert_eq!(AnalyticalDistribution::ntile(10, 10, 4), 4);
    }

    #[test]
    fn test_ema_and_running_std_dev_welford() {
        let mut stats = RunningStats::new();
        stats.update(10.0);
        stats.update(20.0);
        stats.update(30.0);

        assert_eq!(stats.count(), 3);
        assert_eq!(stats.mean(), Some(20.0));
        assert_eq!(stats.variance(), Some(100.0));
        assert_eq!(stats.std_dev(), Some(10.0));

        let mut ema = ExponentialMovingAverage::new(0.5);
        assert_eq!(ema.update(10.0), 10.0);
        assert_eq!(ema.update(20.0), 15.0);
        assert_eq!(ema.update(30.0), 22.5);
    }

    #[test]
    fn test_evict_idle_partitions() {
        let mut eval = OverWindowEvaluator::new(10);
        eval.process_row_with_timestamp("idle_a", 1.0, 10.0, 1000);
        eval.process_row_with_timestamp("idle_b", 2.0, 20.0, 3000);
        eval.process_row_with_timestamp("active_c", 3.0, 30.0, 9500);

        assert_eq!(eval.partition_count(), 3);

        // At t=10000 with max_idle_age=5000:
        // idle_a age: 10000 - 1000 = 9000 > 5000 (evict)
        // idle_b age: 10000 - 3000 = 7000 > 5000 (evict)
        // active_c age: 10000 - 9500 = 500 <= 5000 (kept)
        let evicted = eval.evict_idle_partitions_older_than(5000, 10000);
        assert_eq!(evicted, 2);
        assert_eq!(eval.partition_count(), 1);
        assert!(eval.clear_partition("active_c"));
        assert_eq!(eval.partition_count(), 0);
    }

    #[test]
    fn test_snapshot_and_restore() {
        let mut eval = OverWindowEvaluator::new(3);
        eval.process_row("p1", 10.0, 100.0);
        eval.process_row("p1", 20.0, 200.0);
        eval.process_row("p2", 5.0, 50.0);

        let snap = eval.snapshot();

        let mut restored = OverWindowEvaluator::new(10);
        restored.restore(snap);

        assert_eq!(restored.partition_count(), 2);
        assert_eq!(restored.window_size(), 3);

        let next = restored.process_row("p1", 30.0, 300.0);
        assert_eq!(next.row_number, 3);
        assert_eq!(next.moving_sum, Some(600.0));
        assert_eq!(next.moving_avg, Some(200.0));
    }
}
