//! Vectorized Join Algorithms for High-Performance Columnar Execution
//!
//! Provides industrial-grade vectorized join engines:
//! 1. `VectorizedGraceHashJoin`: Cache-conscious partitioned hash join with
//!    radix bucketing, sideways information passing (Bloom filter),
//!    skew detection/handling, and full support for Inner, LeftOuter,
//!    RightOuter, FullOuter, Semi, and Anti joins.
//! 2. `VectorizedSortMergeJoin`: Vectorized dual-pointer merge join supporting
//!    sorted stream inputs with M:N duplicate keys (Cartesian product per tie group).

#![allow(dead_code)]

use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};

/// High-performance avalanche 64-bit integer mixer (SplitMix64).
#[inline]
fn hash_key_u64(mut x: u64) -> u64 {
    x = (x ^ (x >> 30)).wrapping_mul(0xbf58476d1ce4e5b9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94d049bb133111eb);
    x ^ (x >> 31)
}

/// Secondary 64-bit mixer for double hashing in Bloom filters.
#[inline]
fn hash_key_secondary_u64(mut x: u64) -> u64 {
    x ^= 0x517cc1b727220a95;
    x = (x ^ (x >> 30)).wrapping_mul(0xd6e8feb86659fd93);
    x = (x ^ (x >> 27)).wrapping_mul(0xaecadd37b561b369);
    (x ^ (x >> 31)) | 1
}

/// Supported relational join semantics.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum JoinType {
    /// Return rows where join key matches on both sides.
    Inner,
    /// Return all left rows, filling right side with nulls when no match.
    LeftOuter,
    /// Return all right rows, filling left side with nulls when no match.
    RightOuter,
    /// Return all rows from both sides, filling missing side with nulls.
    FullOuter,
    /// Return each left row at most once if a match exists on the right side.
    Semi,
    /// Return each left row if NO match exists on the right side.
    Anti,
}

/// A columnar row batch element representing a single row with an integer join key
/// and associated numerical payload values.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct BatchRow {
    pub key: u64,
    pub values: Vec<f64>,
}

impl BatchRow {
    /// Create a new batch row.
    pub fn new(key: u64, values: Vec<f64>) -> Self {
        Self { key, values }
    }

    /// Retrieve the join key.
    pub fn key(&self) -> u64 {
        self.key
    }

    /// Retrieve payload values.
    pub fn values(&self) -> &[f64] {
        &self.values
    }
}

/// A materialized result row after a join operation.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct JoinedRow {
    pub key: u64,
    pub left_values: Vec<f64>,
    pub right_values: Vec<f64>,
}

impl JoinedRow {
    /// Construct a joined row.
    pub fn new(key: u64, left_values: Vec<f64>, right_values: Vec<f64>) -> Self {
        Self {
            key,
            left_values,
            right_values,
        }
    }

    /// Returns true if left payload is null/empty.
    pub fn is_left_empty(&self) -> bool {
        self.left_values.is_empty()
    }

    /// Returns true if right payload is null/empty.
    pub fn is_right_empty(&self) -> bool {
        self.right_values.is_empty()
    }

    /// Returns true if both left and right payloads are present.
    pub fn is_inner_match(&self) -> bool {
        !self.left_values.is_empty() && !self.right_values.is_empty()
    }
}

/// Comprehensive telemetry metrics recorded during join processing.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct JoinMetrics {
    pub build_rows: usize,
    pub probe_rows: usize,
    pub output_rows: usize,
    pub partitions: usize,
    pub build_spill_count: usize,
    pub probe_spill_count: usize,
    pub filtered_probe_rows: usize,
    pub skewed_keys_count: usize,
}

impl JoinMetrics {
    /// Create empty metrics.
    pub fn new() -> Self {
        Self::default()
    }

    /// Reset all metric counters to zero.
    pub fn reset(&mut self) {
        *self = Self::default();
    }
}

/// Runtime Bloom Filter for Sideways Information Passing (SIP).
///
/// Constructed from build keys during the Build phase, this filter allows
/// early discarding of probe keys prior to partitioning or expensive hash lookups.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RuntimeBloomFilter {
    bitset: Vec<u64>,
    num_bits: usize,
    num_hashes: usize,
    count: usize,
}

impl RuntimeBloomFilter {
    /// Create a Bloom filter configured for expected item count and target false positive probability.
    pub fn new(capacity: usize, false_positive_rate: f64) -> Self {
        let cap = capacity.max(64);
        let fpr = false_positive_rate.clamp(0.0001, 0.5);
        let m = (-(cap as f64) * fpr.ln() / (2.0f64.ln().powi(2))).ceil() as usize;
        let num_bits = m.max(64);
        let k = ((num_bits as f64 / cap as f64) * 2.0f64.ln()).round() as usize;
        let num_hashes = k.clamp(1, 16);
        let num_words = num_bits.div_ceil(64);

        Self {
            bitset: vec![0u64; num_words],
            num_bits,
            num_hashes,
            count: 0,
        }
    }

    /// Create with explicit number of bits and hash iterations.
    pub fn with_dimensions(num_bits: usize, num_hashes: usize) -> Self {
        let bits = num_bits.max(64);
        let words = bits.div_ceil(64);
        Self {
            bitset: vec![0u64; words],
            num_bits: bits,
            num_hashes: num_hashes.clamp(1, 16),
            count: 0,
        }
    }

    /// Insert a key into the Bloom filter.
    pub fn insert(&mut self, key: u64) {
        let h1 = hash_key_u64(key);
        let h2 = hash_key_secondary_u64(key);

        for i in 0..self.num_hashes {
            let combined = h1.wrapping_add((i as u64).wrapping_mul(h2));
            let bit_idx = (combined as usize) % self.num_bits;
            let word_idx = bit_idx / 64;
            let bit_offset = bit_idx % 64;
            self.bitset[word_idx] |= 1u64 << bit_offset;
        }
        self.count += 1;
    }

    /// Test whether a key might be present in the build set.
    pub fn contains(&self, key: u64) -> bool {
        if self.count == 0 {
            return false;
        }
        let h1 = hash_key_u64(key);
        let h2 = hash_key_secondary_u64(key);

        for i in 0..self.num_hashes {
            let combined = h1.wrapping_add((i as u64).wrapping_mul(h2));
            let bit_idx = (combined as usize) % self.num_bits;
            let word_idx = bit_idx / 64;
            let bit_offset = bit_idx % 64;
            if (self.bitset[word_idx] & (1u64 << bit_offset)) == 0 {
                return false;
            }
        }
        true
    }

    /// Total number of items inserted.
    pub fn count(&self) -> usize {
        self.count
    }

    /// Total number of addressable bits.
    pub fn bit_count(&self) -> usize {
        self.num_bits
    }

    /// Reset filter state.
    pub fn clear(&mut self) {
        self.bitset.fill(0);
        self.count = 0;
    }
}

/// Skew detection and hot-key replication handler.
///
/// Analyzes build-side key frequencies. When a key occurs more than `skew_threshold`
/// times, it is flagged as a hot key to prevent hash partition overflow and stragglers.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SkewedJoinHandler {
    pub skew_threshold: usize,
    pub key_frequencies: HashMap<u64, usize>,
    pub hot_keys: HashSet<u64>,
}

impl SkewedJoinHandler {
    /// Construct skew handler with a frequency occurrence threshold.
    pub fn new(skew_threshold: usize) -> Self {
        Self {
            skew_threshold: skew_threshold.max(2),
            key_frequencies: HashMap::new(),
            hot_keys: HashSet::new(),
        }
    }

    /// Inspect a batch of build rows to record frequencies and identify hot keys.
    pub fn analyze_build_skew(&mut self, rows: &[BatchRow]) -> Vec<u64> {
        let mut newly_detected = Vec::new();
        for row in rows {
            let entry = self.key_frequencies.entry(row.key).or_insert(0);
            *entry += 1;
            if *entry >= self.skew_threshold && !self.hot_keys.contains(&row.key) {
                self.hot_keys.insert(row.key);
                newly_detected.push(row.key);
            }
        }
        newly_detected
    }

    /// Query if a specific key is classified as hot.
    pub fn is_hot_key(&self, key: u64) -> bool {
        self.hot_keys.contains(&key)
    }

    /// Retrieve all identified hot keys.
    pub fn hot_keys(&self) -> &HashSet<u64> {
        &self.hot_keys
    }

    /// Retrieve full frequency histogram.
    pub fn hot_key_distribution(&self) -> &HashMap<u64, usize> {
        &self.key_frequencies
    }

    /// Separate a batch into standard partitioned rows and hot-key rows.
    pub fn partition_skew_aware(
        &self,
        rows: &[BatchRow],
        num_partitions: usize,
    ) -> (Vec<Vec<BatchRow>>, Vec<BatchRow>) {
        let n_parts = num_partitions.max(1);
        let mut regular = vec![Vec::new(); n_parts];
        let mut hot = Vec::new();

        for row in rows {
            if self.is_hot_key(row.key) {
                hot.push(row.clone());
            } else {
                let part = (hash_key_u64(row.key) as usize) % n_parts;
                regular[part].push(row.clone());
            }
        }

        (regular, hot)
    }

    /// Reset skew handler state.
    pub fn clear(&mut self) {
        self.key_frequencies.clear();
        self.hot_keys.clear();
    }
}

/// Vectorized Grace Hash Join Engine.
///
/// Implements partitioned hash joins with:
/// - Radix hash partitioning of Build and Probe streams.
/// - Matched build bitmaps for RightOuter and FullOuter finalization.
/// - Integrated Runtime Bloom Filter for early probe discarding.
/// - Skew detection and telemetry tracking.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VectorizedGraceHashJoin {
    pub join_type: JoinType,
    pub num_partitions: usize,
    pub build_partitions: Vec<Vec<BatchRow>>,
    pub matched_build_flags: Vec<Vec<bool>>,
    pub partition_hash_tables: Vec<HashMap<u64, Vec<usize>>>,
    pub runtime_filter: Option<RuntimeBloomFilter>,
    pub skew_handler: SkewedJoinHandler,
    pub enable_bloom_filter: bool,
    pub metrics: JoinMetrics,
}

impl VectorizedGraceHashJoin {
    /// Construct a new Grace Hash Join engine.
    pub fn new(join_type: JoinType, num_partitions: usize) -> Self {
        let parts = num_partitions.max(1);
        Self {
            join_type,
            num_partitions: parts,
            build_partitions: vec![Vec::new(); parts],
            matched_build_flags: vec![Vec::new(); parts],
            partition_hash_tables: vec![HashMap::new(); parts],
            runtime_filter: None,
            skew_handler: SkewedJoinHandler::new(100),
            enable_bloom_filter: true,
            metrics: JoinMetrics {
                partitions: parts,
                ..Default::default()
            },
        }
    }

    /// Configure skew threshold for hot key identification.
    pub fn with_skew_threshold(mut self, threshold: usize) -> Self {
        self.skew_handler = SkewedJoinHandler::new(threshold);
        self
    }

    /// Enable or disable sideways information passing Bloom filter.
    pub fn with_bloom_filter(mut self, enabled: bool) -> Self {
        self.enable_bloom_filter = enabled;
        self
    }

    /// Compute partition index for a given join key.
    #[inline]
    pub fn partition_for_key(&self, key: u64) -> usize {
        (hash_key_u64(key) as usize) % self.num_partitions
    }

    /// Ingest a batch of build rows into radix partitions and update indices.
    pub fn build<B: AsRef<[BatchRow]>>(&mut self, batch: B) {
        let rows = batch.as_ref();
        if rows.is_empty() {
            return;
        }

        self.metrics.build_rows += rows.len();

        // Skew analysis
        let new_hot = self.skew_handler.analyze_build_skew(rows);
        self.metrics.skewed_keys_count += new_hot.len();

        // Bloom filter ingestion
        if self.enable_bloom_filter {
            let filter = self
                .runtime_filter
                .get_or_insert_with(|| RuntimeBloomFilter::new(rows.len().max(512), 0.01));
            for r in rows {
                filter.insert(r.key);
            }
        }

        // Radix partition assignment
        for r in rows {
            let p = self.partition_for_key(r.key);
            let row_idx = self.build_partitions[p].len();
            self.build_partitions[p].push(r.clone());
            self.matched_build_flags[p].push(false);
            self.partition_hash_tables[p]
                .entry(r.key)
                .or_default()
                .push(row_idx);
        }
    }

    /// Build and export an explicit Runtime Bloom Filter from current build state.
    pub fn build_runtime_filter(&mut self) -> RuntimeBloomFilter {
        let total_rows: usize = self.build_partitions.iter().map(|p| p.len()).sum();
        let mut filter = RuntimeBloomFilter::new(total_rows.max(128), 0.01);
        for partition in &self.build_partitions {
            for row in partition {
                filter.insert(row.key);
            }
        }
        self.runtime_filter = Some(filter.clone());
        filter
    }

    /// Pre-filter a probe batch using the Runtime Bloom Filter before partitioning.
    pub fn pre_filter_probe_batch<B: AsRef<[BatchRow]>>(&mut self, batch: B) -> Vec<BatchRow> {
        let rows = batch.as_ref();
        if let Some(ref filter) = self.runtime_filter {
            let mut passed = Vec::with_capacity(rows.len());
            let mut dropped = 0;
            for r in rows {
                // In LeftOuter and Anti, non-matches must be preserved, not dropped
                match self.join_type {
                    JoinType::Inner | JoinType::Semi | JoinType::RightOuter => {
                        if filter.contains(r.key) {
                            passed.push(r.clone());
                        } else {
                            dropped += 1;
                        }
                    }
                    _ => {
                        passed.push(r.clone());
                    }
                }
            }
            self.metrics.filtered_probe_rows += dropped;
            passed
        } else {
            rows.to_vec()
        }
    }

    /// Probe the hash tables with a batch of probe rows and produce joined output.
    pub fn probe<B: AsRef<[BatchRow]>>(&mut self, batch: B) -> Vec<JoinedRow> {
        let probe_rows = batch.as_ref();
        if probe_rows.is_empty() {
            return Vec::new();
        }

        self.metrics.probe_rows += probe_rows.len();
        let mut results = Vec::new();

        for probe_row in probe_rows {
            // Early skip using bloom filter for Inner/Semi
            if self.enable_bloom_filter {
                if let Some(ref filter) = self.runtime_filter {
                    if matches!(self.join_type, JoinType::Inner | JoinType::Semi)
                        && !filter.contains(probe_row.key)
                    {
                        self.metrics.filtered_probe_rows += 1;
                        continue;
                    }
                }
            }

            let p = self.partition_for_key(probe_row.key);
            let matches_opt = self.partition_hash_tables[p].get(&probe_row.key);

            match self.join_type {
                JoinType::Inner => {
                    if let Some(indices) = matches_opt {
                        for &build_idx in indices {
                            self.matched_build_flags[p][build_idx] = true;
                            let build_row = &self.build_partitions[p][build_idx];
                            results.push(JoinedRow::new(
                                probe_row.key,
                                probe_row.values.clone(),
                                build_row.values.clone(),
                            ));
                        }
                    }
                }
                JoinType::LeftOuter => {
                    if let Some(indices) = matches_opt {
                        for &build_idx in indices {
                            self.matched_build_flags[p][build_idx] = true;
                            let build_row = &self.build_partitions[p][build_idx];
                            results.push(JoinedRow::new(
                                probe_row.key,
                                probe_row.values.clone(),
                                build_row.values.clone(),
                            ));
                        }
                    } else {
                        results.push(JoinedRow::new(
                            probe_row.key,
                            probe_row.values.clone(),
                            Vec::new(),
                        ));
                    }
                }
                JoinType::RightOuter => {
                    if let Some(indices) = matches_opt {
                        for &build_idx in indices {
                            self.matched_build_flags[p][build_idx] = true;
                            let build_row = &self.build_partitions[p][build_idx];
                            results.push(JoinedRow::new(
                                probe_row.key,
                                probe_row.values.clone(),
                                build_row.values.clone(),
                            ));
                        }
                    }
                }
                JoinType::FullOuter => {
                    if let Some(indices) = matches_opt {
                        for &build_idx in indices {
                            self.matched_build_flags[p][build_idx] = true;
                            let build_row = &self.build_partitions[p][build_idx];
                            results.push(JoinedRow::new(
                                probe_row.key,
                                probe_row.values.clone(),
                                build_row.values.clone(),
                            ));
                        }
                    } else {
                        results.push(JoinedRow::new(
                            probe_row.key,
                            probe_row.values.clone(),
                            Vec::new(),
                        ));
                    }
                }
                JoinType::Semi => {
                    if let Some(indices) = matches_opt {
                        if !indices.is_empty() {
                            for &build_idx in indices {
                                self.matched_build_flags[p][build_idx] = true;
                            }
                            results.push(JoinedRow::new(
                                probe_row.key,
                                probe_row.values.clone(),
                                Vec::new(),
                            ));
                        }
                    }
                }
                JoinType::Anti => {
                    let has_match = matches_opt.is_some_and(|idx| !idx.is_empty());
                    if !has_match {
                        results.push(JoinedRow::new(
                            probe_row.key,
                            probe_row.values.clone(),
                            Vec::new(),
                        ));
                    }
                }
            }
        }

        self.metrics.output_rows += results.len();
        results
    }

    /// Finalize unmatched build rows for RightOuter and FullOuter joins.
    ///
    /// Scans the `matched_build_flags` across all partitions and emits rows
    /// that were never touched during the probe phase with empty left values.
    pub fn finalize_unmatched_build(&mut self) -> Vec<JoinedRow> {
        let mut unmatched = Vec::new();
        if !matches!(self.join_type, JoinType::RightOuter | JoinType::FullOuter) {
            return unmatched;
        }

        for p in 0..self.num_partitions {
            for i in 0..self.build_partitions[p].len() {
                if !self.matched_build_flags[p][i] {
                    self.matched_build_flags[p][i] = true; // Mark to avoid duplicate emit
                    let row = &self.build_partitions[p][i];
                    unmatched.push(JoinedRow::new(row.key, Vec::new(), row.values.clone()));
                }
            }
        }

        self.metrics.output_rows += unmatched.len();
        unmatched
    }

    /// Convenience execution: executes probe on the given batch and automatically
    /// finalizes any remaining unmatched build rows.
    pub fn probe_and_finalize_unmatched_build<B: AsRef<[BatchRow]>>(
        &mut self,
        batch: B,
    ) -> Vec<JoinedRow> {
        let mut output = self.probe(batch);
        let mut remaining = self.finalize_unmatched_build();
        output.append(&mut remaining);
        output
    }

    /// Retrieve active metrics.
    pub fn metrics(&self) -> &JoinMetrics {
        &self.metrics
    }

    /// Clear all internal state while preserving configuration.
    pub fn reset(&mut self) {
        for p in 0..self.num_partitions {
            self.build_partitions[p].clear();
            self.matched_build_flags[p].clear();
            self.partition_hash_tables[p].clear();
        }
        self.runtime_filter = None;
        self.skew_handler.clear();
        self.metrics.reset();
        self.metrics.partitions = self.num_partitions;
    }
}

/// Vectorized Sort-Merge Join Engine.
///
/// Executes cache-friendly joins on presorted streams with double-pointer advance.
/// Correctly handles M:N duplicate key ties via block scanning.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VectorizedSortMergeJoin {
    pub join_type: JoinType,
    pub metrics: JoinMetrics,
}

impl VectorizedSortMergeJoin {
    /// Construct a new Sort-Merge Join engine.
    pub fn new(join_type: JoinType) -> Self {
        Self {
            join_type,
            metrics: JoinMetrics::default(),
        }
    }

    /// Retrieve active metrics.
    pub fn metrics(&self) -> &JoinMetrics {
        &self.metrics
    }

    /// Reset metrics.
    pub fn reset_metrics(&mut self) {
        self.metrics.reset();
    }

    /// Sort inputs and execute join.
    pub fn sort_and_join(
        &mut self,
        mut left: Vec<BatchRow>,
        mut right: Vec<BatchRow>,
    ) -> Vec<JoinedRow> {
        left.sort_by_key(|r| r.key);
        right.sort_by_key(|r| r.key);
        self.join(&left, &right)
    }

    /// Execute merge join over pre-sorted left and right batches.
    pub fn join(&mut self, left: &[BatchRow], right: &[BatchRow]) -> Vec<JoinedRow> {
        self.metrics.probe_rows += left.len();
        self.metrics.build_rows += right.len();

        let mut results = Vec::new();
        let mut l_idx = 0;
        let mut r_idx = 0;

        while l_idx < left.len() && r_idx < right.len() {
            let left_key = left[l_idx].key;
            let right_key = right[r_idx].key;

            if left_key < right_key {
                match self.join_type {
                    JoinType::LeftOuter | JoinType::FullOuter | JoinType::Anti => {
                        results.push(JoinedRow::new(
                            left_key,
                            left[l_idx].values.clone(),
                            Vec::new(),
                        ));
                    }
                    _ => {}
                }
                l_idx += 1;
            } else if right_key < left_key {
                match self.join_type {
                    JoinType::RightOuter | JoinType::FullOuter => {
                        results.push(JoinedRow::new(
                            right_key,
                            Vec::new(),
                            right[r_idx].values.clone(),
                        ));
                    }
                    _ => {}
                }
                r_idx += 1;
            } else {
                // Keys match: determine extent of duplicate groups
                let mut l_end = l_idx + 1;
                while l_end < left.len() && left[l_end].key == left_key {
                    l_end += 1;
                }

                let mut r_end = r_idx + 1;
                while r_end < right.len() && right[r_end].key == right_key {
                    r_end += 1;
                }

                match self.join_type {
                    JoinType::Inner
                    | JoinType::LeftOuter
                    | JoinType::RightOuter
                    | JoinType::FullOuter => {
                        for lrow in &left[l_idx..l_end] {
                            for rrow in &right[r_idx..r_end] {
                                results.push(JoinedRow::new(
                                    left_key,
                                    lrow.values.clone(),
                                    rrow.values.clone(),
                                ));
                            }
                        }
                    }
                    JoinType::Semi => {
                        for lrow in &left[l_idx..l_end] {
                            results.push(JoinedRow::new(left_key, lrow.values.clone(), Vec::new()));
                        }
                    }
                    JoinType::Anti => {
                        // Matched key, do not emit in anti join
                    }
                }

                l_idx = l_end;
                r_idx = r_end;
            }
        }

        // Drain remaining left rows
        while l_idx < left.len() {
            match self.join_type {
                JoinType::LeftOuter | JoinType::FullOuter | JoinType::Anti => {
                    results.push(JoinedRow::new(
                        left[l_idx].key,
                        left[l_idx].values.clone(),
                        Vec::new(),
                    ));
                }
                _ => {}
            }
            l_idx += 1;
        }

        // Drain remaining right rows
        while r_idx < right.len() {
            match self.join_type {
                JoinType::RightOuter | JoinType::FullOuter => {
                    results.push(JoinedRow::new(
                        right[r_idx].key,
                        Vec::new(),
                        right[r_idx].values.clone(),
                    ));
                }
                _ => {}
            }
            r_idx += 1;
        }

        self.metrics.output_rows += results.len();
        results
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_grace_hash_join_inner() {
        let mut join = VectorizedGraceHashJoin::new(JoinType::Inner, 4);
        let build = vec![
            BatchRow::new(1, vec![10.0]),
            BatchRow::new(2, vec![20.0]),
            BatchRow::new(3, vec![30.0]),
        ];
        let probe = vec![
            BatchRow::new(2, vec![200.0]),
            BatchRow::new(3, vec![300.0]),
            BatchRow::new(4, vec![400.0]),
        ];

        join.build(&build);
        let res = join.probe(&probe);

        assert_eq!(res.len(), 2);
        let keys: Vec<u64> = res.iter().map(|r| r.key).collect();
        assert!(keys.contains(&2));
        assert!(keys.contains(&3));
        assert_eq!(join.metrics().build_rows, 3);
        assert_eq!(join.metrics().probe_rows, 3);
        assert_eq!(join.metrics().output_rows, 2);
    }

    #[test]
    fn test_grace_hash_join_left_outer() {
        let mut join = VectorizedGraceHashJoin::new(JoinType::LeftOuter, 4);
        join.build(vec![
            BatchRow::new(1, vec![10.0]),
            BatchRow::new(2, vec![20.0]),
        ]);
        let res = join.probe(vec![
            BatchRow::new(2, vec![200.0]),
            BatchRow::new(3, vec![300.0]),
        ]);

        assert_eq!(res.len(), 2);
        let r2 = res.iter().find(|r| r.key == 2).unwrap();
        assert_eq!(r2.left_values, vec![200.0]);
        assert_eq!(r2.right_values, vec![20.0]);

        let r3 = res.iter().find(|r| r.key == 3).unwrap();
        assert_eq!(r3.left_values, vec![300.0]);
        assert!(r3.is_right_empty());
    }

    #[test]
    fn test_grace_hash_join_right_outer() {
        let mut join = VectorizedGraceHashJoin::new(JoinType::RightOuter, 4);
        join.build(vec![
            BatchRow::new(1, vec![10.0]),
            BatchRow::new(2, vec![20.0]),
        ]);
        let res = join.probe_and_finalize_unmatched_build(vec![
            BatchRow::new(2, vec![200.0]),
            BatchRow::new(3, vec![300.0]),
        ]);

        // Key 2 matched, Key 1 unmatched right
        assert_eq!(res.len(), 2);
        let r2 = res.iter().find(|r| r.key == 2).unwrap();
        assert_eq!(r2.left_values, vec![200.0]);
        assert_eq!(r2.right_values, vec![20.0]);

        let r1 = res.iter().find(|r| r.key == 1).unwrap();
        assert!(r1.is_left_empty());
        assert_eq!(r1.right_values, vec![10.0]);
    }

    #[test]
    fn test_grace_hash_join_full_outer() {
        let mut join = VectorizedGraceHashJoin::new(JoinType::FullOuter, 4);
        join.build(vec![
            BatchRow::new(1, vec![10.0]),
            BatchRow::new(2, vec![20.0]),
        ]);
        let res = join.probe_and_finalize_unmatched_build(vec![
            BatchRow::new(2, vec![200.0]),
            BatchRow::new(3, vec![300.0]),
        ]);

        assert_eq!(res.len(), 3);
        let r1 = res.iter().find(|r| r.key == 1).unwrap();
        assert!(r1.is_left_empty());
        assert_eq!(r1.right_values, vec![10.0]);

        let r2 = res.iter().find(|r| r.key == 2).unwrap();
        assert_eq!(r2.left_values, vec![200.0]);
        assert_eq!(r2.right_values, vec![20.0]);

        let r3 = res.iter().find(|r| r.key == 3).unwrap();
        assert_eq!(r3.left_values, vec![300.0]);
        assert!(r3.is_right_empty());
    }

    #[test]
    fn test_grace_hash_join_semi() {
        let mut join = VectorizedGraceHashJoin::new(JoinType::Semi, 4);
        join.build(vec![
            BatchRow::new(2, vec![20.0]),
            BatchRow::new(3, vec![30.0]),
        ]);
        let res = join.probe(vec![
            BatchRow::new(1, vec![100.0]),
            BatchRow::new(2, vec![200.0]),
            BatchRow::new(2, vec![250.0]),
            BatchRow::new(4, vec![400.0]),
        ]);

        assert_eq!(res.len(), 2);
        for row in &res {
            assert_eq!(row.key, 2);
            assert!(row.is_right_empty());
        }
    }

    #[test]
    fn test_grace_hash_join_anti() {
        let mut join = VectorizedGraceHashJoin::new(JoinType::Anti, 4);
        join.build(vec![
            BatchRow::new(2, vec![20.0]),
            BatchRow::new(3, vec![30.0]),
        ]);
        let res = join.probe(vec![
            BatchRow::new(1, vec![100.0]),
            BatchRow::new(2, vec![200.0]),
            BatchRow::new(4, vec![400.0]),
        ]);

        assert_eq!(res.len(), 2);
        let keys: Vec<u64> = res.iter().map(|r| r.key).collect();
        assert!(keys.contains(&1));
        assert!(keys.contains(&4));
        assert!(!keys.contains(&2));
    }

    #[test]
    fn test_sort_merge_join_inner_simple() {
        let mut smj = VectorizedSortMergeJoin::new(JoinType::Inner);
        let left = vec![
            BatchRow::new(10, vec![1.0]),
            BatchRow::new(20, vec![2.0]),
            BatchRow::new(30, vec![3.0]),
        ];
        let right = vec![
            BatchRow::new(20, vec![20.0]),
            BatchRow::new(30, vec![30.0]),
            BatchRow::new(40, vec![40.0]),
        ];

        let res = smj.join(&left, &right);
        assert_eq!(res.len(), 2);
        assert_eq!(res[0].key, 20);
        assert_eq!(res[0].left_values, vec![2.0]);
        assert_eq!(res[0].right_values, vec![20.0]);
        assert_eq!(res[1].key, 30);
    }

    #[test]
    fn test_sort_merge_join_1_to_n_duplicates() {
        let mut smj = VectorizedSortMergeJoin::new(JoinType::Inner);
        let left = vec![BatchRow::new(10, vec![1.0])];
        let right = vec![
            BatchRow::new(10, vec![10.0]),
            BatchRow::new(10, vec![20.0]),
            BatchRow::new(10, vec![30.0]),
        ];

        let res = smj.join(&left, &right);
        assert_eq!(res.len(), 3);
        for row in &res {
            assert_eq!(row.key, 10);
            assert_eq!(row.left_values, vec![1.0]);
        }
    }

    #[test]
    fn test_sort_merge_join_m_to_n_duplicates() {
        let mut smj = VectorizedSortMergeJoin::new(JoinType::Inner);
        let left = vec![BatchRow::new(10, vec![1.0]), BatchRow::new(10, vec![2.0])];
        let right = vec![
            BatchRow::new(10, vec![100.0]),
            BatchRow::new(10, vec![200.0]),
            BatchRow::new(10, vec![300.0]),
        ];

        let res = smj.join(&left, &right);
        // Cartesian product: 2 * 3 = 6 rows
        assert_eq!(res.len(), 6);
        for row in &res {
            assert_eq!(row.key, 10);
        }
    }

    #[test]
    fn test_sort_merge_join_left_outer() {
        let mut smj = VectorizedSortMergeJoin::new(JoinType::LeftOuter);
        let left = vec![
            BatchRow::new(10, vec![1.0]),
            BatchRow::new(20, vec![2.0]),
            BatchRow::new(30, vec![3.0]),
        ];
        let right = vec![BatchRow::new(20, vec![200.0])];

        let res = smj.join(&left, &right);
        assert_eq!(res.len(), 3);
        assert_eq!(res[0].key, 10);
        assert!(res[0].is_right_empty());
        assert_eq!(res[1].key, 20);
        assert_eq!(res[1].right_values, vec![200.0]);
        assert_eq!(res[2].key, 30);
        assert!(res[2].is_right_empty());
    }

    #[test]
    fn test_sort_merge_join_right_and_full_outer() {
        let mut smj_right = VectorizedSortMergeJoin::new(JoinType::RightOuter);
        let left = vec![BatchRow::new(10, vec![1.0]), BatchRow::new(20, vec![2.0])];
        let right = vec![BatchRow::new(20, vec![20.0]), BatchRow::new(30, vec![30.0])];

        let res_right = smj_right.join(&left, &right);
        assert_eq!(res_right.len(), 2);
        assert_eq!(res_right[0].key, 20);
        assert_eq!(res_right[1].key, 30);
        assert!(res_right[1].is_left_empty());

        let mut smj_full = VectorizedSortMergeJoin::new(JoinType::FullOuter);
        let res_full = smj_full.join(&left, &right);
        assert_eq!(res_full.len(), 3);
        assert_eq!(res_full[0].key, 10);
        assert!(res_full[0].is_right_empty());
        assert_eq!(res_full[1].key, 20);
        assert_eq!(res_full[2].key, 30);
        assert!(res_full[2].is_left_empty());
    }

    #[test]
    fn test_sort_merge_join_semi_and_anti() {
        let left = vec![
            BatchRow::new(10, vec![1.0]),
            BatchRow::new(20, vec![2.0]),
            BatchRow::new(30, vec![3.0]),
        ];
        let right = vec![BatchRow::new(20, vec![200.0])];

        let mut smj_semi = VectorizedSortMergeJoin::new(JoinType::Semi);
        let res_semi = smj_semi.join(&left, &right);
        assert_eq!(res_semi.len(), 1);
        assert_eq!(res_semi[0].key, 20);

        let mut smj_anti = VectorizedSortMergeJoin::new(JoinType::Anti);
        let res_anti = smj_anti.join(&left, &right);
        assert_eq!(res_anti.len(), 2);
        assert_eq!(res_anti[0].key, 10);
        assert_eq!(res_anti[1].key, 30);
    }

    #[test]
    fn test_runtime_bloom_filter_membership_and_filtering() {
        let mut filter = RuntimeBloomFilter::new(100, 0.01);
        filter.insert(100);
        filter.insert(200);
        filter.insert(300);

        assert!(filter.contains(100));
        assert!(filter.contains(200));
        assert!(filter.contains(300));
        assert!(!filter.contains(999));
        assert_eq!(filter.count(), 3);

        let mut join = VectorizedGraceHashJoin::new(JoinType::Inner, 2);
        join.build(vec![
            BatchRow::new(100, vec![1.0]),
            BatchRow::new(200, vec![2.0]),
        ]);

        let probe = vec![
            BatchRow::new(100, vec![10.0]),
            BatchRow::new(999, vec![99.0]),
        ];
        let filtered = join.pre_filter_probe_batch(&probe);
        assert_eq!(filtered.len(), 1);
        assert_eq!(filtered[0].key, 100);
    }

    #[test]
    fn test_skew_handler_and_hot_key_detection() {
        let mut handler = SkewedJoinHandler::new(3);
        let rows = vec![
            BatchRow::new(42, vec![1.0]),
            BatchRow::new(42, vec![2.0]),
            BatchRow::new(42, vec![3.0]),
            BatchRow::new(7, vec![7.0]),
        ];

        let newly_hot = handler.analyze_build_skew(&rows);
        assert_eq!(newly_hot, vec![42]);
        assert!(handler.is_hot_key(42));
        assert!(!handler.is_hot_key(7));

        let (regular, hot) = handler.partition_skew_aware(&rows, 2);
        assert_eq!(hot.len(), 3);
        let regular_total: usize = regular.iter().map(|p| p.len()).sum();
        assert_eq!(regular_total, 1);
    }
}
