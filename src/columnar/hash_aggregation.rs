//! Vectorized Hash Aggregation Engine with Two-Phase Spill and Multi-Dimensional Grouping.
//!
//! This module provides a high-performance aggregation engine optimized for columnar stream processing.
//! It includes:
//! - Exact and vectorized hash aggregators for low-latency streaming ingestion.
//! - Two-phase aggregation with radix-partitioned spilling for high cardinality / memory pressure.
//! - Advanced statistical accumulators using Welford's algorithm for online variance/standard deviation,
//!   exact count-distinct tracking, and timestamp-ordered first/last value state.
//! - Multi-dimensional grouping engine supporting SQL `ROLLUP`, `CUBE`, and arbitrary `GROUPING SETS`
//!   with bitmask-encoded `grouping_id`.
//! - Fine-grained probe and spill telemetry for query optimization and diagnostics.

use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::hash::{Hash, Hasher};

/// Canonical grouping key representation for vectorized hash tables.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub enum GroupKey {
    /// 64-bit signed integer key (e.g., entity IDs, partitioned temporal buckets).
    Int64(i64),
    /// UTF-8 string key (e.g., categories, hostnames, ISO country codes).
    Utf8(String),
    /// Multi-column composite key for dimensional tuples.
    Composite(Vec<String>),
}

impl GroupKey {
    /// Returns the integer value if the key is an `Int64`.
    #[must_use]
    pub fn as_int64(&self) -> Option<i64> {
        match self {
            Self::Int64(v) => Some(*v),
            _ => None,
        }
    }

    /// Returns the string slice if the key is a `Utf8`.
    #[must_use]
    pub fn as_utf8(&self) -> Option<&str> {
        match self {
            Self::Utf8(s) => Some(s.as_str()),
            _ => None,
        }
    }

    /// Returns the slice of string values if the key is a `Composite`.
    #[must_use]
    pub fn as_composite(&self) -> Option<&[String]> {
        match self {
            Self::Composite(v) => Some(v.as_slice()),
            _ => None,
        }
    }
}

/// Baseline accumulator state tracking count, integer summation, bounds, and floating-point sum.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AccumulatorState {
    /// Total row count aggregated for this group.
    pub count: u64,
    /// Saturating sum of 64-bit integer values.
    pub sum_i64: i64,
    /// Minimum observed 64-bit integer value.
    pub min_i64: i64,
    /// Maximum observed 64-bit integer value.
    pub max_i64: i64,
    /// Cumulative floating-point sum (IEEE 754 f64).
    pub sum_f64: f64,
}

impl AccumulatorState {
    /// Constructs a clean initial accumulator with neutral elements.
    #[must_use]
    pub fn new() -> Self {
        Self {
            count: 0,
            sum_i64: 0,
            min_i64: i64::MAX,
            max_i64: i64::MIN,
            sum_f64: 0.0,
        }
    }

    /// Ingests a single observation into the accumulator.
    pub fn update(&mut self, val_i64: i64, val_f64: f64) {
        self.count = self.count.saturating_add(1);
        self.sum_i64 = self.sum_i64.saturating_add(val_i64);
        if val_i64 < self.min_i64 {
            self.min_i64 = val_i64;
        }
        if val_i64 > self.max_i64 {
            self.max_i64 = val_i64;
        }
        self.sum_f64 += val_f64;
    }

    /// Merges another accumulator into this accumulator state.
    pub fn merge(&mut self, other: &Self) {
        if other.count == 0 {
            return;
        }
        if self.count == 0 {
            *self = other.clone();
            return;
        }
        self.count = self.count.saturating_add(other.count);
        self.sum_i64 = self.sum_i64.saturating_add(other.sum_i64);
        if other.min_i64 < self.min_i64 {
            self.min_i64 = other.min_i64;
        }
        if other.max_i64 > self.max_i64 {
            self.max_i64 = other.max_i64;
        }
        self.sum_f64 += other.sum_f64;
    }

    /// Computes the arithmetic mean of the floating-point values, or `None` if count is zero.
    #[must_use]
    pub fn avg_f64(&self) -> Option<f64> {
        if self.count == 0 {
            None
        } else {
            Some(self.sum_f64 / (self.count as f64))
        }
    }
}

impl Default for AccumulatorState {
    fn default() -> Self {
        Self::new()
    }
}

/// Telemetry metrics tracking hash table probing, resizing, and spill behavior.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProbeTelemetry {
    /// Total hash lookups or insertion probe attempts performed.
    pub total_probes: u64,
    /// Maximum probe chain length encountered during lookups.
    pub max_probe_length: u64,
    /// Number of hash table resizes or rehash events triggered.
    pub resize_count: u64,
    /// Count of radix partitions flushed/spilled to secondary runs under memory pressure.
    pub spilled_partitions: u64,
}

impl ProbeTelemetry {
    /// Constructs a zeroed telemetry instance.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            total_probes: 0,
            max_probe_length: 0,
            resize_count: 0,
            spilled_partitions: 0,
        }
    }

    /// Records a probe event with its chain length.
    pub fn record_probe(&mut self, probe_len: u64) {
        self.total_probes = self.total_probes.saturating_add(1);
        if probe_len > self.max_probe_length {
            self.max_probe_length = probe_len;
        }
    }

    /// Records a rehash or table resize event.
    pub fn record_resize(&mut self) {
        self.resize_count = self.resize_count.saturating_add(1);
    }

    /// Records a partition spill event.
    pub fn record_spill(&mut self) {
        self.spilled_partitions = self.spilled_partitions.saturating_add(1);
    }
}

/// High-throughput vectorized in-memory hash aggregation table.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VectorizedHashAggregator {
    map: HashMap<GroupKey, AccumulatorState>,
    /// Diagnostics and probe telemetry.
    pub telemetry: ProbeTelemetry,
}

impl VectorizedHashAggregator {
    /// Allocates an aggregator with pre-allocated bucket capacity.
    #[must_use]
    pub fn with_capacity(capacity: usize) -> Self {
        Self {
            map: HashMap::with_capacity(capacity),
            telemetry: ProbeTelemetry::new(),
        }
    }

    /// Vectorized ingestion of aligned column vectors.
    pub fn ingest_batch(&mut self, keys: &[GroupKey], vals_i64: &[i64], vals_f64: &[f64]) {
        let n = keys.len().min(vals_i64.len()).min(vals_f64.len());
        for i in 0..n {
            self.telemetry.record_probe(1);
            self.map
                .entry(keys[i].clone())
                .or_default()
                .update(vals_i64[i], vals_f64[i]);
        }
    }

    /// Merges all entries and telemetry from another hash aggregator.
    pub fn merge_from(&mut self, other: Self) {
        for (k, v) in other.map {
            self.map.entry(k).or_default().merge(&v);
        }
        self.telemetry.total_probes = self
            .telemetry
            .total_probes
            .saturating_add(other.telemetry.total_probes);
        self.telemetry.max_probe_length = self
            .telemetry
            .max_probe_length
            .max(other.telemetry.max_probe_length);
        self.telemetry.resize_count = self
            .telemetry
            .resize_count
            .saturating_add(other.telemetry.resize_count);
        self.telemetry.spilled_partitions = self
            .telemetry
            .spilled_partitions
            .saturating_add(other.telemetry.spilled_partitions);
    }

    /// Retrieves a reference to the accumulator for a specific grouping key.
    #[must_use]
    pub fn get(&self, key: &GroupKey) -> Option<&AccumulatorState> {
        self.map.get(key)
    }

    /// Number of distinct active groups in the table.
    #[must_use]
    pub fn len(&self) -> usize {
        self.map.len()
    }

    /// Returns `true` if the aggregator holds no active groups.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.map.is_empty()
    }

    /// Drains all key-accumulator pairs out of the aggregator.
    pub fn drain_results(&mut self) -> Vec<(GroupKey, AccumulatorState)> {
        self.map.drain().collect()
    }
}

/// Numerically stable online variance and moment tracking via Welford's algorithm.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct WelfordOnlineStats {
    /// Sample size count.
    pub count: u64,
    /// Running online mean.
    pub mean: f64,
    /// Second central moment sum: sum of squared differences from the mean (M2).
    pub m2: f64,
}

impl WelfordOnlineStats {
    /// Constructs zeroed Welford statistics.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            count: 0,
            mean: 0.0,
            m2: 0.0,
        }
    }

    /// Ingests a sample value using Welford's recurrence relations.
    pub fn update(&mut self, x: f64) {
        self.count = self.count.saturating_add(1);
        let n = self.count as f64;
        let delta = x - self.mean;
        self.mean += delta / n;
        let delta2 = x - self.mean;
        self.m2 += delta * delta2;
    }

    /// Parallel merge of two independent Welford states (Chan et al., 1982).
    pub fn merge(&mut self, other: &Self) {
        if other.count == 0 {
            return;
        }
        if self.count == 0 {
            *self = other.clone();
            return;
        }
        let total_count = self.count.saturating_add(other.count);
        let n1 = self.count as f64;
        let n2 = other.count as f64;
        let n = total_count as f64;
        let delta = other.mean - self.mean;

        self.mean += delta * (n2 / n);
        self.m2 = self.m2 + other.m2 + (delta * delta) * ((n1 * n2) / n);
        self.count = total_count;
    }

    /// Sample variance (divided by N - 1), or `None` if count < 2.
    #[must_use]
    pub fn variance_sample(&self) -> Option<f64> {
        if self.count < 2 {
            None
        } else {
            Some(self.m2 / ((self.count - 1) as f64))
        }
    }

    /// Population variance (divided by N), or `None` if count < 1.
    #[must_use]
    pub fn variance_population(&self) -> Option<f64> {
        if self.count == 0 {
            None
        } else {
            Some(self.m2 / (self.count as f64))
        }
    }

    /// Sample standard deviation.
    #[must_use]
    pub fn std_dev_sample(&self) -> Option<f64> {
        self.variance_sample().map(f64::sqrt)
    }

    /// Population standard deviation.
    #[must_use]
    pub fn std_dev_population(&self) -> Option<f64> {
        self.variance_population().map(f64::sqrt)
    }
}

impl Default for WelfordOnlineStats {
    fn default() -> Self {
        Self::new()
    }
}

/// Timestamp-ordered observation wrapper for FirstValue / LastValue aggregation.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TimestampedValue {
    /// Temporal ordering key (e.g. Unix millisecond or microsecond timestamp).
    pub timestamp: i64,
    /// Observed metric value.
    pub value: f64,
}

/// Advanced statistical accumulator with Welford variance, distinct cardinality, and windowed extremes.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ExtendedAccumulator {
    /// Basic count, sums, and bounds.
    pub base: AccumulatorState,
    /// Second-order moments via Welford's algorithm.
    pub welford: WelfordOnlineStats,
    /// Exact distinct set of string tokens.
    pub distinct_strings: HashSet<String>,
    /// Earliest observed value based on timestamp.
    pub first_value: Option<TimestampedValue>,
    /// Latest observed value based on timestamp.
    pub last_value: Option<TimestampedValue>,
}

impl ExtendedAccumulator {
    /// Constructs a clean extended accumulator state.
    #[must_use]
    pub fn new() -> Self {
        Self {
            base: AccumulatorState::new(),
            welford: WelfordOnlineStats::new(),
            distinct_strings: HashSet::new(),
            first_value: None,
            last_value: None,
        }
    }

    /// Updates the accumulator with metric values, an optional distinct token, and an optional timestamp.
    pub fn update(
        &mut self,
        val_i64: i64,
        val_f64: f64,
        distinct_tag: Option<&str>,
        timestamp: Option<i64>,
    ) {
        self.base.update(val_i64, val_f64);
        self.welford.update(val_f64);

        if let Some(tag) = distinct_tag {
            self.distinct_strings.insert(tag.to_string());
        }

        if let Some(ts) = timestamp {
            let tv = TimestampedValue {
                timestamp: ts,
                value: val_f64,
            };
            match &mut self.first_value {
                None => self.first_value = Some(tv.clone()),
                Some(existing) if ts < existing.timestamp => *existing = tv.clone(),
                _ => {}
            }
            match &mut self.last_value {
                None => self.last_value = Some(tv),
                Some(existing) if ts >= existing.timestamp => *existing = tv,
                _ => {}
            }
        }
    }

    /// Merges another extended accumulator into this state.
    pub fn merge(&mut self, other: &Self) {
        self.base.merge(&other.base);
        self.welford.merge(&other.welford);
        for item in &other.distinct_strings {
            self.distinct_strings.insert(item.clone());
        }
        if let Some(other_first) = &other.first_value {
            match &mut self.first_value {
                None => self.first_value = Some(other_first.clone()),
                Some(existing) if other_first.timestamp < existing.timestamp => {
                    *existing = other_first.clone();
                }
                _ => {}
            }
        }
        if let Some(other_last) = &other.last_value {
            match &mut self.last_value {
                None => self.last_value = Some(other_last.clone()),
                Some(existing) if other_last.timestamp >= existing.timestamp => {
                    *existing = other_last.clone();
                }
                _ => {}
            }
        }
    }

    /// Number of unique distinct items recorded.
    #[must_use]
    pub fn count_distinct(&self) -> usize {
        self.distinct_strings.len()
    }
}

impl Default for ExtendedAccumulator {
    fn default() -> Self {
        Self::new()
    }
}

/// Two-phase hybrid aggregator combining an in-memory L1 hash cache with radix-partitioned spilling
/// and sort-based merge aggregation for high-cardinality workloads under fixed memory constraints.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TwoPhaseHashAggregator {
    max_l1_capacity: usize,
    num_partitions: usize,
    l1_cache: HashMap<GroupKey, AccumulatorState>,
    spill_partitions: Vec<Vec<(GroupKey, AccumulatorState)>>,
    /// Telemetry tracking probes and partition spill events.
    pub telemetry: ProbeTelemetry,
}

impl TwoPhaseHashAggregator {
    /// Constructs a two-phase aggregator with an L1 memory bound and radix partition count.
    #[must_use]
    pub fn new(max_l1_capacity: usize, num_partitions: usize) -> Self {
        let partitions = num_partitions.max(1);
        Self {
            max_l1_capacity: max_l1_capacity.max(4),
            num_partitions: partitions,
            l1_cache: HashMap::with_capacity(max_l1_capacity.min(4096)),
            spill_partitions: vec![Vec::new(); partitions],
            telemetry: ProbeTelemetry::new(),
        }
    }

    /// Computes the destination radix partition index for a group key.
    #[allow(dead_code)] // reserved helper; spill path currently partitions elsewhere
    fn partition_for(&self, key: &GroupKey) -> usize {
        let mut hasher = std::collections::hash_map::DefaultHasher::new();
        key.hash(&mut hasher);
        (hasher.finish() as usize) % self.num_partitions
    }

    /// Spills all entries in the L1 hash table into their designated radix spill partitions.
    fn spill_l1(&mut self) {
        if self.l1_cache.is_empty() {
            return;
        }
        let num_parts = self.num_partitions;
        for (key, acc) in self.l1_cache.drain() {
            let mut hasher = std::collections::hash_map::DefaultHasher::new();
            key.hash(&mut hasher);
            let part_idx = (hasher.finish() as usize) % num_parts;
            self.spill_partitions[part_idx].push((key, acc));
        }
        self.telemetry.record_spill();
    }

    /// Ingests a single observation, flushing L1 when capacity limits are hit.
    pub fn ingest(&mut self, key: GroupKey, val_i64: i64, val_f64: f64) {
        self.telemetry.record_probe(1);
        if !self.l1_cache.contains_key(&key) && self.l1_cache.len() >= self.max_l1_capacity {
            self.spill_l1();
        }
        self.l1_cache
            .entry(key)
            .or_default()
            .update(val_i64, val_f64);
    }

    /// Batch ingestion interface for aligned column vectors.
    pub fn ingest_batch(&mut self, keys: &[GroupKey], vals_i64: &[i64], vals_f64: &[f64]) {
        let n = keys.len().min(vals_i64.len()).min(vals_f64.len());
        for i in 0..n {
            self.ingest(keys[i].clone(), vals_i64[i], vals_f64[i]);
        }
    }

    /// Current count of keys residing in the fast L1 cache.
    #[must_use]
    pub fn l1_len(&self) -> usize {
        self.l1_cache.len()
    }

    /// Total count of spilled intermediate run elements across all radix partitions.
    #[must_use]
    pub fn spilled_runs_element_count(&self) -> usize {
        self.spill_partitions.iter().map(Vec::len).sum()
    }

    /// Finalizes the two-phase aggregation:
    /// 1. Flushes remaining L1 pre-aggregated state to radix partitions.
    /// 2. For each partition, runs sort-based merge aggregation.
    /// 3. Returns the deterministically sorted final aggregated dataset.
    pub fn finalize(&mut self) -> Vec<(GroupKey, AccumulatorState)> {
        self.spill_l1();

        let mut final_results = Vec::new();

        for partition in &mut self.spill_partitions {
            if partition.is_empty() {
                continue;
            }
            // Sort-based aggregation within the radix partition boundary
            partition.sort_by(|a, b| a.0.cmp(&b.0));

            let mut current_key: Option<GroupKey> = None;
            let mut current_acc = AccumulatorState::new();

            for (key, acc) in partition.drain(..) {
                match current_key {
                    None => {
                        current_key = Some(key);
                        current_acc = acc;
                    }
                    Some(ref k) if k == &key => {
                        current_acc.merge(&acc);
                    }
                    Some(k) => {
                        final_results.push((k, current_acc));
                        current_key = Some(key);
                        current_acc = acc;
                    }
                }
            }
            if let Some(k) = current_key {
                final_results.push((k, current_acc));
            }
        }

        final_results.sort_by(|a, b| a.0.cmp(&b.0));
        final_results
    }
}

/// Dimension grouping mode for multi-dimensional aggregation operations.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum GroupingMode {
    /// Explicit user-defined grouping sets.
    GroupingSets,
    /// Hierarchical prefix rollups (e.g., `[Year, Month, Day]`, `[Year, Month]`, `[Year]`, `[]`).
    Rollup,
    /// Complete power-set cube over all dimensions (2^N combinations).
    Cube,
}

/// Multi-dimensional aggregation engine supporting SQL `ROLLUP`, `CUBE`, and `GROUPING SETS`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GroupingSetsEngine {
    /// Active evaluation mode.
    pub mode: GroupingMode,
    /// Column names of the dimensions involved.
    pub dimension_names: Vec<String>,
    /// Explicit dimension indices for `GroupingMode::GroupingSets`.
    pub explicit_sets: Vec<Vec<usize>>,
}

impl GroupingSetsEngine {
    /// Creates a hierarchical `ROLLUP` engine for ordered dimensions.
    #[must_use]
    pub fn rollup(dimension_names: Vec<String>) -> Self {
        Self {
            mode: GroupingMode::Rollup,
            dimension_names,
            explicit_sets: Vec::new(),
        }
    }

    /// Creates a full Cartesian power-set `CUBE` engine.
    #[must_use]
    pub fn cube(dimension_names: Vec<String>) -> Self {
        Self {
            mode: GroupingMode::Cube,
            dimension_names,
            explicit_sets: Vec::new(),
        }
    }

    /// Creates an engine with custom explicit grouping sets.
    #[must_use]
    pub fn grouping_sets(dimension_names: Vec<String>, sets: Vec<Vec<usize>>) -> Self {
        Self {
            mode: GroupingMode::GroupingSets,
            dimension_names,
            explicit_sets: sets,
        }
    }

    /// Generates bitmask identifiers for all groups generated under this mode.
    /// Bit `i` is set to 1 if dimension `i` is aggregated away (NULL), matching standard SQL `GROUPING_ID()`.
    #[must_use]
    pub fn generate_masks(&self) -> Vec<u64> {
        let n = self.dimension_names.len();
        match self.mode {
            GroupingMode::Rollup => {
                let mut masks = Vec::with_capacity(n + 1);
                for i in 0..=n {
                    let mut mask = 0u64;
                    for bit in (n - i)..n {
                        mask |= 1u64 << bit;
                    }
                    masks.push(mask);
                }
                masks
            }
            GroupingMode::Cube => {
                let count = 1usize << n.min(63);
                let mut masks = Vec::with_capacity(count);
                for mask in 0..count {
                    masks.push(mask as u64);
                }
                masks
            }
            GroupingMode::GroupingSets => {
                let mut masks = Vec::with_capacity(self.explicit_sets.len());
                for set in &self.explicit_sets {
                    let mut mask = if n >= 64 { u64::MAX } else { (1u64 << n) - 1 };
                    for &dim_idx in set {
                        if dim_idx < n {
                            mask &= !(1u64 << dim_idx);
                        }
                    }
                    masks.push(mask);
                }
                masks
            }
        }
    }

    /// Expands a single dimensional row into multi-combination `(GroupKey::Composite, grouping_id)` tuples.
    #[must_use]
    pub fn expand_row(&self, values: &[String]) -> Vec<(GroupKey, u64)> {
        let n = self.dimension_names.len();
        let masks = self.generate_masks();
        let mut results = Vec::with_capacity(masks.len());

        for mask in masks {
            let mut comp = Vec::with_capacity(n);
            for i in 0..n {
                let is_null = (mask & (1u64 << i)) != 0;
                if is_null {
                    comp.push(format!("__ALL__{}", self.dimension_names[i]));
                } else if i < values.len() {
                    comp.push(values[i].clone());
                } else {
                    comp.push(format!("__NULL__{}", self.dimension_names[i]));
                }
            }
            results.push((GroupKey::Composite(comp), mask));
        }

        results
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_basic_group_key_variants() {
        let k1 = GroupKey::Int64(42);
        let k2 = GroupKey::Utf8("metrics_region_us".to_string());
        let k3 = GroupKey::Composite(vec!["europe".to_string(), "prod".to_string()]);

        assert_eq!(k1.as_int64(), Some(42));
        assert_eq!(k1.as_utf8(), None);
        assert_eq!(k2.as_utf8(), Some("metrics_region_us"));
        assert_eq!(k3.as_composite().map(|s| s.len()), Some(2));
        assert!(k1 < k2);
    }

    #[test]
    fn test_accumulator_state_update_and_avg() {
        let mut acc = AccumulatorState::new();
        assert_eq!(acc.count, 0);
        assert_eq!(acc.avg_f64(), None);

        acc.update(10, 10.5);
        acc.update(-5, 20.5);
        acc.update(100, 30.0);

        assert_eq!(acc.count, 3);
        assert_eq!(acc.sum_i64, 105);
        assert_eq!(acc.min_i64, -5);
        assert_eq!(acc.max_i64, 100);
        assert!((acc.sum_f64 - 61.0).abs() < 1e-6);
        assert!((acc.avg_f64().unwrap() - 20.33333333).abs() < 1e-4);
    }

    #[test]
    fn test_accumulator_merge() {
        let mut acc1 = AccumulatorState::new();
        acc1.update(50, 100.0);
        acc1.update(20, 50.0);

        let mut acc2 = AccumulatorState::new();
        acc2.update(10, 25.0);
        acc2.update(90, 150.0);

        acc1.merge(&acc2);
        assert_eq!(acc1.count, 4);
        assert_eq!(acc1.sum_i64, 170);
        assert_eq!(acc1.min_i64, 10);
        assert_eq!(acc1.max_i64, 90);
        assert!((acc1.sum_f64 - 325.0).abs() < 1e-6);

        let empty = AccumulatorState::new();
        acc1.merge(&empty);
        assert_eq!(acc1.count, 4);
    }

    #[test]
    fn test_vectorized_hash_aggregator_batch() {
        let mut agg = VectorizedHashAggregator::with_capacity(16);
        assert!(agg.is_empty());

        let keys = vec![
            GroupKey::Int64(1),
            GroupKey::Int64(2),
            GroupKey::Int64(1),
            GroupKey::Int64(3),
        ];
        let vals_i64 = vec![10, 20, 30, 40];
        let vals_f64 = vec![1.5, 2.5, 3.5, 4.5];

        agg.ingest_batch(&keys, &vals_i64, &vals_f64);
        assert_eq!(agg.len(), 3);
        assert!(!agg.is_empty());

        let g1 = agg.get(&GroupKey::Int64(1)).unwrap();
        assert_eq!(g1.count, 2);
        assert_eq!(g1.sum_i64, 40);
        assert!((g1.sum_f64 - 5.0).abs() < 1e-6);

        let results = agg.drain_results();
        assert_eq!(results.len(), 3);
        assert!(agg.is_empty());
    }

    #[test]
    fn test_vectorized_hash_aggregator_merge() {
        let mut agg1 = VectorizedHashAggregator::with_capacity(8);
        agg1.ingest_batch(&[GroupKey::Utf8("a".to_string())], &[100], &[10.0]);

        let mut agg2 = VectorizedHashAggregator::with_capacity(8);
        agg2.ingest_batch(
            &[
                GroupKey::Utf8("a".to_string()),
                GroupKey::Utf8("b".to_string()),
            ],
            &[50, 200],
            &[5.0, 20.0],
        );

        agg1.merge_from(agg2);
        assert_eq!(agg1.len(), 2);
        let item_a = agg1.get(&GroupKey::Utf8("a".to_string())).unwrap();
        assert_eq!(item_a.count, 2);
        assert_eq!(item_a.sum_i64, 150);
        assert!((item_a.sum_f64 - 15.0).abs() < 1e-6);
    }

    #[test]
    fn test_welford_stats_precision() {
        let mut w = WelfordOnlineStats::new();
        assert_eq!(w.variance_sample(), None);

        // Data: [2.0, 4.0, 4.0, 4.0, 5.0, 5.0, 7.0, 9.0]
        let dataset = [2.0, 4.0, 4.0, 4.0, 5.0, 5.0, 7.0, 9.0];
        for &x in &dataset {
            w.update(x);
        }

        assert_eq!(w.count, 8);
        assert!((w.mean - 5.0).abs() < 1e-6);
        // Population variance = 32.0 / 8 = 4.0
        assert!((w.variance_population().unwrap() - 4.0).abs() < 1e-6);
        assert!((w.std_dev_population().unwrap() - 2.0).abs() < 1e-6);
        // Sample variance = 32.0 / 7 = 4.5714285714
        assert!((w.variance_sample().unwrap() - (32.0 / 7.0)).abs() < 1e-6);
        assert!((w.std_dev_sample().unwrap() - (32.0 / 7.0_f64).sqrt()).abs() < 1e-6);
    }

    #[test]
    fn test_welford_stats_merge() {
        let mut full = WelfordOnlineStats::new();
        let mut p1 = WelfordOnlineStats::new();
        let mut p2 = WelfordOnlineStats::new();

        let s1 = [10.0, 20.0, 30.0, 40.0];
        let s2 = [50.0, 60.0, 70.0, 80.0, 90.0, 100.0];

        for &x in &s1 {
            full.update(x);
            p1.update(x);
        }
        for &x in &s2 {
            full.update(x);
            p2.update(x);
        }

        p1.merge(&p2);
        assert_eq!(p1.count, full.count);
        assert!((p1.mean - full.mean).abs() < 1e-6);
        assert!((p1.m2 - full.m2).abs() < 1e-6);
        assert!((p1.variance_sample().unwrap() - full.variance_sample().unwrap()).abs() < 1e-6);
    }

    #[test]
    fn test_extended_accumulator_first_last_and_distinct() {
        let mut ext = ExtendedAccumulator::new();
        ext.update(1, 10.0, Some("user_alpha"), Some(1000));
        ext.update(2, 5.0, Some("user_beta"), Some(500));
        ext.update(3, 20.0, Some("user_alpha"), Some(2500));

        assert_eq!(ext.count_distinct(), 2);
        assert_eq!(ext.first_value.as_ref().unwrap().timestamp, 500);
        assert!((ext.first_value.as_ref().unwrap().value - 5.0).abs() < 1e-6);
        assert_eq!(ext.last_value.as_ref().unwrap().timestamp, 2500);
        assert!((ext.last_value.as_ref().unwrap().value - 20.0).abs() < 1e-6);
    }

    #[test]
    fn test_extended_accumulator_merge() {
        let mut e1 = ExtendedAccumulator::new();
        e1.update(10, 100.0, Some("apple"), Some(100));

        let mut e2 = ExtendedAccumulator::new();
        e2.update(20, 200.0, Some("banana"), Some(50));
        e2.update(30, 300.0, Some("cherry"), Some(300));

        e1.merge(&e2);
        assert_eq!(e1.count_distinct(), 3);
        assert_eq!(e1.first_value.as_ref().unwrap().timestamp, 50);
        assert_eq!(e1.last_value.as_ref().unwrap().timestamp, 300);
        assert_eq!(e1.base.count, 3);
    }

    #[test]
    fn test_two_phase_no_spill_path() {
        let mut agg = TwoPhaseHashAggregator::new(100, 4);
        agg.ingest(GroupKey::Int64(10), 5, 2.5);
        agg.ingest(GroupKey::Int64(10), 15, 7.5);
        agg.ingest(GroupKey::Int64(20), 40, 10.0);

        assert_eq!(agg.l1_len(), 2);
        assert_eq!(agg.spilled_runs_element_count(), 0);

        let final_results = agg.finalize();
        assert_eq!(final_results.len(), 2);
        assert_eq!(final_results[0].0, GroupKey::Int64(10));
        assert_eq!(final_results[0].1.count, 2);
        assert_eq!(final_results[0].1.sum_i64, 20);
        assert!((final_results[0].1.sum_f64 - 10.0).abs() < 1e-6);
    }

    #[test]
    fn test_two_phase_spill_under_memory_pressure() {
        // Very small L1 capacity (4) to intentionally trigger repeated spilling
        let mut agg = TwoPhaseHashAggregator::new(4, 4);

        for i in 0..20 {
            agg.ingest(GroupKey::Int64(i % 5), 1, 1.0);
        }

        assert!(agg.telemetry.spilled_partitions > 0);

        let results = agg.finalize();
        assert_eq!(results.len(), 5);
        for (_k, acc) in results {
            assert_eq!(acc.count, 4);
            assert_eq!(acc.sum_i64, 4);
            assert!((acc.sum_f64 - 4.0).abs() < 1e-6);
        }
    }

    #[test]
    fn test_grouping_sets_rollup() {
        let engine = GroupingSetsEngine::rollup(vec![
            "country".to_string(),
            "state".to_string(),
            "city".to_string(),
        ]);
        let masks = engine.generate_masks();
        // 3 dimensions in rollup -> 4 masks: 0b000 (all kept), 0b100, 0b110, 0b111 (all dropped)
        assert_eq!(masks.len(), 4);
        assert_eq!(masks[0], 0b000);
        assert_eq!(masks[1], 0b100);
        assert_eq!(masks[2], 0b110);
        assert_eq!(masks[3], 0b111);

        let row = vec!["BR".to_string(), "SP".to_string(), "Campinas".to_string()];
        let expanded = engine.expand_row(&row);
        assert_eq!(expanded.len(), 4);
        if let GroupKey::Composite(ref cols) = expanded[0].0 {
            assert_eq!(cols, &["BR", "SP", "Campinas"]);
        }
        if let GroupKey::Composite(ref cols) = expanded[3].0 {
            assert_eq!(cols, &["__ALL__country", "__ALL__state", "__ALL__city"]);
        }
    }

    #[test]
    fn test_grouping_sets_cube() {
        let engine = GroupingSetsEngine::cube(vec![
            "tier".to_string(),
            "region".to_string(),
            "env".to_string(),
        ]);
        let masks = engine.generate_masks();
        // 2^3 = 8 masks
        assert_eq!(masks.len(), 8);
        for (i, &m) in masks.iter().enumerate() {
            assert_eq!(m, i as u64);
        }

        let row = vec![
            "gold".to_string(),
            "us-east".to_string(),
            "prod".to_string(),
        ];
        let expanded = engine.expand_row(&row);
        assert_eq!(expanded.len(), 8);
    }

    #[test]
    fn test_high_collision_hash_aggregator() {
        let mut agg = VectorizedHashAggregator::with_capacity(32);
        let mut keys = Vec::with_capacity(500);
        let mut vals_i64 = Vec::with_capacity(500);
        let mut vals_f64 = Vec::with_capacity(500);

        for i in 0..500 {
            // High key collision on 4 recurring groups
            keys.push(GroupKey::Utf8(format!("cluster_{}", i % 4)));
            vals_i64.push(1);
            vals_f64.push(0.5);
        }

        agg.ingest_batch(&keys, &vals_i64, &vals_f64);
        assert_eq!(agg.len(), 4);
        assert_eq!(agg.telemetry.total_probes, 500);

        for i in 0..4 {
            let key = GroupKey::Utf8(format!("cluster_{}", i));
            let state = agg.get(&key).unwrap();
            assert_eq!(state.count, 125);
            assert_eq!(state.sum_i64, 125);
            assert!((state.sum_f64 - 62.5).abs() < 1e-6);
        }
    }
}
