//! Industrial-grade Bloom Filter Semi-Join and Approximate Membership Query Engine.
//!
//! Provides high-performance semi-join filtering for stream processing engines,
//! including Counting Bloom Filters for Change Data Capture (CDC) updates/deletions,
//! compact Cuckoo Filters with fingerprint relocation, and a Star-Schema multi-dimension
//! join coordinator featuring dynamic Predicate Ordering Optimization.

use serde::{Deserialize, Serialize};
use std::collections::hash_map::DefaultHasher;
use std::collections::HashMap;
use std::hash::{Hash, Hasher};

// ============================================================================
// Optimal Parameter Calculations
// ============================================================================

/// Calculates the optimal number of bits `m` for a Bloom filter given the expected
/// capacity `n` and desired false positive probability `fpp`.
///
/// Formula: $m = -\frac{n \ln(\text{fpp})}{(\ln 2)^2}$
#[inline]
pub fn optimal_num_bits(n: usize, fpp: f64) -> usize {
    if n == 0 || fpp <= 0.0 || fpp >= 1.0 {
        return 64;
    }
    let ln2 = std::f64::consts::LN_2;
    let m = -(n as f64 * fpp.ln()) / (ln2 * ln2);
    (m.ceil() as usize).max(64)
}

/// Calculates the optimal number of hash functions `k` for a Bloom filter given
/// total bit size `m` and expected capacity `n`.
///
/// Formula: $k = \frac{m}{n} \ln 2$
#[inline]
pub fn optimal_num_hashes(m: usize, n: usize) -> u32 {
    if n == 0 || m == 0 {
        return 1;
    }
    let ln2 = std::f64::consts::LN_2;
    let k = (m as f64 / n as f64) * ln2;
    (k.round() as u32).clamp(1, 32)
}

/// Calculates the theoretical false positive probability given bit size `m`,
/// inserted items `n`, and hash functions `k`.
///
/// Formula: $\text{FPP} \approx \left(1 - e^{-k n / m}\right)^k$
#[inline]
pub fn theoretical_fpp(m: usize, n: usize, k: u32) -> f64 {
    if m == 0 || n == 0 || k == 0 {
        return 1.0;
    }
    let exponent = -(k as f64 * n as f64) / (m as f64);
    (1.0 - exponent.exp()).powi(k as i32)
}

/// Derives two independent 64-bit hashes using Kirsch-Mitzenmacher double hashing.
/// Any number of hash locations can be generated via: $g_i(x) = h_1(x) + i \cdot h_2(x) \pmod m$.
#[inline]
fn compute_hash_pair<T: Hash + ?Sized>(item: &T) -> (u64, u64) {
    let mut h1 = DefaultHasher::new();
    item.hash(&mut h1);
    let v1 = h1.finish();

    let mut h2 = DefaultHasher::new();
    v1.hash(&mut h2);
    0x517cc1b727220a95u64.hash(&mut h2);
    let v2 = h2.finish();

    let step = if v2 == 0 {
        0x9e3779b97f4a7c15u64
    } else {
        v2 | 1
    };
    (v1, step)
}

/// Computes bit index for the `i`-th hash function.
#[inline]
fn bloom_bit_index(h1: u64, h2: u64, i: u32, m: usize) -> usize {
    let combined = h1.wrapping_add((i as u64).wrapping_mul(h2));
    (combined as usize) % m
}

// ============================================================================
// Standard Bloom Filter Join Engine
// ============================================================================

/// Execution statistics for a Bloom-filtered semi-join operation.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct BloomJoinStats {
    /// Number of fact table rows inspected.
    pub fact_records_probed: u64,
    /// Number of fact rows that passed the Bloom filter test.
    pub bloom_filter_hits: u64,
    /// Number of fact rows pruned immediately by the Bloom filter without touching the hash table.
    pub bloom_filter_misses: u64,
    /// Number of fact rows that successfully matched an entry in the dimension table.
    pub hash_join_matches: u64,
    /// Number of Bloom hits that were false positives (not present in the dimension hash table).
    pub hash_join_misses: u64,
}

/// High-throughput Bloom-filtered dimension joiner.
///
/// Pre-filters streaming fact tuples using an in-memory bit vector before probing
/// the materialized dimension hash table, eliminating up to 99%+ of cache-invalidating
/// random memory reads on high-cardinality streams.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BloomFilteredJoin<V> {
    bit_vec: Vec<u64>,
    num_bits: usize,
    num_hashes: u32,
    dimension_table: HashMap<u64, V>,
    pub stats: BloomJoinStats,
}

impl<V> BloomFilteredJoin<V> {
    /// Creates a new Bloom-filtered join engine sized for the given expected capacity and FPP.
    pub fn new(capacity: usize, target_fpp: f64) -> Self {
        let num_bits = optimal_num_bits(capacity, target_fpp);
        let num_hashes = optimal_num_hashes(num_bits, capacity);
        let u64_count = num_bits.div_ceil(64);

        Self {
            bit_vec: vec![0u64; u64_count],
            num_bits,
            num_hashes,
            dimension_table: HashMap::with_capacity(capacity),
            stats: BloomJoinStats::default(),
        }
    }

    /// Loads a record into the dimension table and sets its corresponding bits in the Bloom filter.
    pub fn load_dimension(&mut self, key: u64, value: V) {
        let (h1, h2) = compute_hash_pair(&key);
        for i in 0..self.num_hashes {
            let idx = bloom_bit_index(h1, h2, i, self.num_bits);
            self.bit_vec[idx / 64] |= 1u64 << (idx % 64);
        }
        self.dimension_table.insert(key, value);
    }

    /// Tests membership in the Bloom filter without probing the hash table.
    #[inline]
    pub fn might_contain(&self, key: u64) -> bool {
        let (h1, h2) = compute_hash_pair(&key);
        for i in 0..self.num_hashes {
            let idx = bloom_bit_index(h1, h2, i, self.num_bits);
            if (self.bit_vec[idx / 64] & (1u64 << (idx % 64))) == 0 {
                return false;
            }
        }
        true
    }

    /// Probes a streaming fact record key against the dimension table.
    ///
    /// If the Bloom filter yields a miss, the method immediately returns `None` and
    /// increments `bloom_filter_misses`, bypassing hash table lookup entirely.
    pub fn probe_fact(&mut self, key: u64) -> Option<&V> {
        self.stats.fact_records_probed += 1;

        if !self.might_contain(key) {
            self.stats.bloom_filter_misses += 1;
            return None;
        }

        self.stats.bloom_filter_hits += 1;
        match self.dimension_table.get(&key) {
            Some(v) => {
                self.stats.hash_join_matches += 1;
                Some(v)
            }
            None => {
                self.stats.hash_join_misses += 1;
                None
            }
        }
    }

    /// Returns the fraction of probed fact records pruned before hitting the hash table.
    pub fn pruning_efficiency(&self) -> f64 {
        if self.stats.fact_records_probed == 0 {
            0.0
        } else {
            self.stats.bloom_filter_misses as f64 / self.stats.fact_records_probed as f64
        }
    }

    /// Returns the number of dimension rows stored in memory.
    pub fn dimension_size(&self) -> usize {
        self.dimension_table.len()
    }

    /// Returns the configured bit vector size in bits.
    pub fn num_bits(&self) -> usize {
        self.num_bits
    }

    /// Returns the configured number of hash functions.
    pub fn num_hashes(&self) -> u32 {
        self.num_hashes
    }

    /// Resets runtime join telemetry metrics.
    pub fn reset_stats(&mut self) {
        self.stats = BloomJoinStats::default();
    }
}

// ============================================================================
// Counting Bloom Filter (CDC Delete/Update Support)
// ============================================================================

/// Industrial Counting Bloom Filter with saturating 8-bit counters.
///
/// Unlike standard bitwise Bloom filters, the counting variant allows
/// real-time deletions and updates triggered by Change Data Capture (CDC) streams
/// without requiring a full rebuild of the filter index.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CountingBloomFilter {
    counters: Vec<u8>,
    num_counters: usize,
    num_hashes: u32,
    count_items: usize,
}

impl CountingBloomFilter {
    pub const MAX_COUNTER: u8 = 255;

    /// Creates a counting Bloom filter sized for capacity `n` and target `fpp`.
    pub fn new(capacity: usize, target_fpp: f64) -> Self {
        let num_counters = optimal_num_bits(capacity, target_fpp);
        let num_hashes = optimal_num_hashes(num_counters, capacity);

        Self {
            counters: vec![0u8; num_counters],
            num_counters,
            num_hashes,
            count_items: 0,
        }
    }

    /// Inserts a key by incrementing its hash position counters with saturation at 255.
    pub fn insert(&mut self, key: u64) {
        let (h1, h2) = compute_hash_pair(&key);
        for i in 0..self.num_hashes {
            let idx = bloom_bit_index(h1, h2, i, self.num_counters);
            self.counters[idx] = self.counters[idx].saturating_add(1);
        }
        self.count_items += 1;
    }

    /// Deletes a key by decrementing its hash position counters.
    ///
    /// Returns `true` if the key was possibly present and decremented, or `false`
    /// if the key definitely did not exist.
    pub fn delete(&mut self, key: u64) -> bool {
        if !self.might_contain(key) {
            return false;
        }

        let (h1, h2) = compute_hash_pair(&key);
        for i in 0..self.num_hashes {
            let idx = bloom_bit_index(h1, h2, i, self.num_counters);
            if self.counters[idx] > 0 && self.counters[idx] < Self::MAX_COUNTER {
                self.counters[idx] -= 1;
            }
        }
        self.count_items = self.count_items.saturating_sub(1);
        true
    }

    /// Checks if a key might be contained in the counting filter.
    #[inline]
    pub fn might_contain(&self, key: u64) -> bool {
        let (h1, h2) = compute_hash_pair(&key);
        for i in 0..self.num_hashes {
            let idx = bloom_bit_index(h1, h2, i, self.num_counters);
            if self.counters[idx] == 0 {
                return false;
            }
        }
        true
    }

    /// Returns the minimum counter value across all hash positions for this key.
    pub fn estimate_count(&self, key: u64) -> u8 {
        let (h1, h2) = compute_hash_pair(&key);
        let mut min_count = Self::MAX_COUNTER;
        for i in 0..self.num_hashes {
            let idx = bloom_bit_index(h1, h2, i, self.num_counters);
            let c = self.counters[idx];
            if c < min_count {
                min_count = c;
            }
            if min_count == 0 {
                break;
            }
        }
        min_count
    }

    /// Returns the estimated number of distinct active items in the filter.
    pub fn len(&self) -> usize {
        self.count_items
    }

    /// Checks if the filter contains zero items.
    pub fn is_empty(&self) -> bool {
        self.count_items == 0
    }

    /// Resets all counters to zero.
    pub fn clear(&mut self) {
        self.counters.fill(0);
        self.count_items = 0;
    }

    /// Returns the total number of counters allocated.
    pub fn num_counters(&self) -> usize {
        self.num_counters
    }

    /// Returns the configured number of hash functions.
    pub fn num_hashes(&self) -> u32 {
        self.num_hashes
    }

    /// Returns the ratio of non-zero counters to total counters.
    pub fn fill_ratio(&self) -> f64 {
        if self.num_counters == 0 {
            return 0.0;
        }
        let active = self.counters.iter().filter(|&&c| c > 0).count();
        active as f64 / self.num_counters as f64
    }
}

// ============================================================================
// Compact Cuckoo Dimension Filter
// ============================================================================

/// Number of fingerprint slots per Cuckoo bucket.
pub const CUCKOO_BUCKET_SIZE: usize = 4;
/// Maximum kicking hops before declaring insertion failure.
pub const CUCKOO_MAX_KICKS: usize = 500;

/// Errors that can occur during Cuckoo Filter operations.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CuckooError {
    FilterFull,
    InvalidFingerprint,
}

impl std::fmt::Display for CuckooError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            CuckooError::FilterFull => write!(f, "Cuckoo filter exceeded maximum kick depth"),
            CuckooError::InvalidFingerprint => write!(f, "Invalid cuckoo fingerprint derived"),
        }
    }
}

impl std::error::Error for CuckooError {}

/// A single Cuckoo filter bucket holding up to 4 16-bit fingerprints.
#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize)]
pub struct CuckooBucket {
    pub fingerprints: [u16; CUCKOO_BUCKET_SIZE],
}

impl CuckooBucket {
    #[inline]
    pub fn insert(&mut self, fp: u16) -> bool {
        for slot in self.fingerprints.iter_mut() {
            if *slot == 0 {
                *slot = fp;
                return true;
            }
        }
        false
    }

    #[inline]
    pub fn contains(&self, fp: u16) -> bool {
        self.fingerprints.contains(&fp)
    }

    #[inline]
    pub fn delete(&mut self, fp: u16) -> bool {
        for slot in self.fingerprints.iter_mut() {
            if *slot == fp {
                *slot = 0;
                return true;
            }
        }
        false
    }

    #[inline]
    pub fn swap_random_entry(&mut self, fp: u16, seed: usize) -> u16 {
        let idx = seed % CUCKOO_BUCKET_SIZE;
        let old = self.fingerprints[idx];
        self.fingerprints[idx] = fp;
        old
    }
}

/// Compact Cuckoo Filter supporting fast insertion, point lookup, and native deletions.
///
/// Implements partial-key cuckoo hashing over power-of-two bucket counts, ensuring
/// that alternate bucket locations can be computed via: $i_2 = (i_1 \oplus \text{hash}(\text{fp})) \pmod B$.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CuckooDimensionFilter {
    buckets: Vec<CuckooBucket>,
    num_buckets: usize,
    capacity: usize,
    count: usize,
    max_kicks: usize,
}

impl CuckooDimensionFilter {
    /// Creates a new Cuckoo Filter with target capacity.
    pub fn new(capacity: usize) -> Self {
        let min_buckets = capacity.div_ceil(CUCKOO_BUCKET_SIZE);
        let num_buckets = min_buckets.max(8).next_power_of_two();

        Self {
            buckets: vec![CuckooBucket::default(); num_buckets],
            num_buckets,
            capacity: num_buckets * CUCKOO_BUCKET_SIZE,
            count: 0,
            max_kicks: CUCKOO_MAX_KICKS,
        }
    }

    /// Computes a non-zero 16-bit fingerprint for a key.
    #[inline]
    fn fingerprint(key: u64) -> u16 {
        let mut hasher = DefaultHasher::new();
        key.hash(&mut hasher);
        0xa0761d6478bd642fu64.hash(&mut hasher);
        let h = hasher.finish();
        let fp = (h & 0xFFFF) as u16;
        if fp == 0 {
            1
        } else {
            fp
        }
    }

    /// Computes primary bucket index $i_1$.
    #[inline]
    fn primary_index(&self, key: u64) -> usize {
        let mut hasher = DefaultHasher::new();
        key.hash(&mut hasher);
        (hasher.finish() as usize) & (self.num_buckets - 1)
    }

    /// Computes alternate bucket index $i_2 = (i_1 \oplus \text{hash}(\text{fp})) \pmod B$.
    #[inline]
    fn alternate_index(&self, index: usize, fp: u16) -> usize {
        let mut hasher = DefaultHasher::new();
        fp.hash(&mut hasher);
        0xe7037ed1a0b428dbu64.hash(&mut hasher);
        let fp_hash = hasher.finish() as usize;
        (index ^ fp_hash) & (self.num_buckets - 1)
    }

    /// Inserts a key into the Cuckoo filter, relocating existing items if needed.
    pub fn insert(&mut self, key: u64) -> Result<(), CuckooError> {
        let fp = Self::fingerprint(key);
        let i1 = self.primary_index(key);
        let i2 = self.alternate_index(i1, fp);

        if self.buckets[i1].insert(fp) || self.buckets[i2].insert(fp) {
            self.count += 1;
            return Ok(());
        }

        // Kicking loop (cuckoo eviction)
        let mut curr_idx = if (key as usize & 1) == 0 { i1 } else { i2 };
        let mut curr_fp = fp;

        for kick in 0..self.max_kicks {
            curr_fp = self.buckets[curr_idx].swap_random_entry(curr_fp, kick);
            curr_idx = self.alternate_index(curr_idx, curr_fp);

            if self.buckets[curr_idx].insert(curr_fp) {
                self.count += 1;
                return Ok(());
            }
        }

        Err(CuckooError::FilterFull)
    }

    /// Tests if a key is present in the filter.
    #[inline]
    pub fn contains(&self, key: u64) -> bool {
        let fp = Self::fingerprint(key);
        let i1 = self.primary_index(key);
        let i2 = self.alternate_index(i1, fp);

        self.buckets[i1].contains(fp) || self.buckets[i2].contains(fp)
    }

    /// Deletes a key from the Cuckoo filter.
    pub fn delete(&mut self, key: u64) -> bool {
        let fp = Self::fingerprint(key);
        let i1 = self.primary_index(key);
        if self.buckets[i1].delete(fp) {
            self.count -= 1;
            return true;
        }

        let i2 = self.alternate_index(i1, fp);
        if self.buckets[i2].delete(fp) {
            self.count -= 1;
            return true;
        }

        false
    }

    /// Returns the number of items stored in the filter.
    pub fn len(&self) -> usize {
        self.count
    }

    /// Checks if the filter contains zero items.
    pub fn is_empty(&self) -> bool {
        self.count == 0
    }

    /// Returns the total capacity of the filter in slots.
    pub fn capacity(&self) -> usize {
        self.capacity
    }

    /// Returns the current load factor ($n / \text{capacity}$).
    pub fn load_factor(&self) -> f64 {
        if self.capacity == 0 {
            0.0
        } else {
            self.count as f64 / self.capacity as f64
        }
    }

    /// Clears all entries from the filter.
    pub fn clear(&mut self) {
        for bucket in self.buckets.iter_mut() {
            *bucket = CuckooBucket::default();
        }
        self.count = 0;
    }
}

// ============================================================================
// Star-Schema Multi-Dimension Join Coordinator
// ============================================================================

/// Telemetry metrics for multi-dimensional Star Schema joins.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct StarJoinStats {
    /// Total fact rows probed across all dimensions.
    pub fact_rows_probed: u64,
    /// Fact rows pruned early at dimension filter step $< K$ without reaching hash joins.
    pub fact_rows_pruned_early: u64,
    /// Fact rows where every single dimension Bloom filter tested positive.
    pub fact_rows_all_filters_passed: u64,
    /// Fact rows that matched valid dimension records in all joined dimensions.
    pub fact_rows_fully_joined: u64,
    /// False positive joins (all filters passed but at least one dimension lookup missed).
    pub false_positive_joins: u64,
    /// Number of probes received by each dimension filter.
    pub dimension_filter_probes: HashMap<String, u64>,
    /// Number of passes allowed through each dimension filter.
    pub dimension_filter_passes: HashMap<String, u64>,
}

/// A dimension registered inside the Star-Schema joiner.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StarDimension<V> {
    pub name: String,
    pub filter: BloomFilteredJoin<V>,
}

/// Industrial Star-Schema joiner supporting simultaneous joins against $K$ dimensions.
///
/// Features dynamic **Predicate Ordering Optimization**: continuously monitors pass rates
/// across dimension filters and evaluates dimensions with the lowest pass rate (highest selectivity)
/// first. This short-circuits evaluation on non-matching facts in $O(1)$ operations, saving
/// expensive downstream memory lookups.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StarSchemaBloomJoiner<V> {
    dimensions: HashMap<String, StarDimension<V>>,
    evaluation_order: Vec<String>,
    pub stats: StarJoinStats,
}

impl<V: Clone> Default for StarSchemaBloomJoiner<V> {
    fn default() -> Self {
        Self::new()
    }
}

impl<V: Clone> StarSchemaBloomJoiner<V> {
    /// Creates an empty Star-Schema Bloom joiner.
    pub fn new() -> Self {
        Self {
            dimensions: HashMap::new(),
            evaluation_order: Vec::new(),
            stats: StarJoinStats::default(),
        }
    }

    /// Adds a dimension with its expected capacity and Bloom FPP tolerance.
    pub fn add_dimension(&mut self, name: &str, capacity: usize, target_fpp: f64) {
        let dim = StarDimension {
            name: name.to_string(),
            filter: BloomFilteredJoin::new(capacity, target_fpp),
        };
        self.dimensions.insert(name.to_string(), dim);
        if !self.evaluation_order.contains(&name.to_string()) {
            self.evaluation_order.push(name.to_string());
        }
        self.stats
            .dimension_filter_probes
            .insert(name.to_string(), 0);
        self.stats
            .dimension_filter_passes
            .insert(name.to_string(), 0);
    }

    /// Loads a record into a specific dimension.
    pub fn load_dimension_row(&mut self, dimension_name: &str, key: u64, value: V) -> bool {
        if let Some(dim) = self.dimensions.get_mut(dimension_name) {
            dim.filter.load_dimension(key, value);
            true
        } else {
            false
        }
    }

    /// Evaluates a fact row against all dimensions using Predicate Ordering Optimization.
    ///
    /// Accepts a slice of key-value pairs representing dimension foreign keys `[("dim_name", key)]`.
    /// Immediately short-circuits when any dimension filter returns false.
    pub fn probe_fact_slice(&mut self, fact_keys: &[(&str, u64)]) -> Option<HashMap<String, V>> {
        self.stats.fact_rows_probed += 1;

        let key_map: HashMap<&str, u64> = fact_keys.iter().copied().collect();

        // 1. Evaluate Bloom filters in current selectivity order
        for dim_name in &self.evaluation_order {
            if let Some(&fk) = key_map.get(dim_name.as_str()) {
                *self
                    .stats
                    .dimension_filter_probes
                    .entry(dim_name.clone())
                    .or_insert(0) += 1;

                let dim = match self.dimensions.get(dim_name) {
                    Some(d) => d,
                    None => continue,
                };

                if !dim.filter.might_contain(fk) {
                    self.stats.fact_rows_pruned_early += 1;
                    return None;
                }

                *self
                    .stats
                    .dimension_filter_passes
                    .entry(dim_name.clone())
                    .or_insert(0) += 1;
            }
        }

        self.stats.fact_rows_all_filters_passed += 1;

        // 2. Perform exact hash joins across all dimensions
        let mut joined_result = HashMap::with_capacity(fact_keys.len());
        for (dim_name, &fk) in &key_map {
            if let Some(dim) = self.dimensions.get(*dim_name) {
                match dim.filter.dimension_table.get(&fk) {
                    Some(val) => {
                        joined_result.insert((*dim_name).to_string(), val.clone());
                    }
                    None => {
                        // Bloom filter false positive hit!
                        self.stats.false_positive_joins += 1;
                        return None;
                    }
                }
            }
        }

        self.stats.fact_rows_fully_joined += 1;
        Some(joined_result)
    }

    /// Reorders the evaluation pipeline dynamically based on empirical pass rate selectivity.
    ///
    /// Dimensions with the lowest pass rate (highest pruning selectivity) are placed first,
    /// minimizing the number of filter checks performed on incoming fact streams.
    pub fn reorder_predicates_by_selectivity(&mut self) {
        let stats = &self.stats;
        self.evaluation_order.sort_by(|a, b| {
            let probes_a = *stats.dimension_filter_probes.get(a).unwrap_or(&0);
            let passes_a = *stats.dimension_filter_passes.get(a).unwrap_or(&0);
            let rate_a = if probes_a == 0 {
                0.5
            } else {
                passes_a as f64 / probes_a as f64
            };

            let probes_b = *stats.dimension_filter_probes.get(b).unwrap_or(&0);
            let passes_b = *stats.dimension_filter_passes.get(b).unwrap_or(&0);
            let rate_b = if probes_b == 0 {
                0.5
            } else {
                passes_b as f64 / probes_b as f64
            };

            rate_a
                .partial_cmp(&rate_b)
                .unwrap_or(std::cmp::Ordering::Equal)
        });
    }

    /// Returns the current evaluation order of dimensions.
    pub fn evaluation_order(&self) -> &[String] {
        &self.evaluation_order
    }

    /// Returns the empirical pass rates for all registered dimensions.
    pub fn dimension_selectivities(&self) -> Vec<(String, f64)> {
        self.evaluation_order
            .iter()
            .map(|name| {
                let probes = *self.stats.dimension_filter_probes.get(name).unwrap_or(&0);
                let passes = *self.stats.dimension_filter_passes.get(name).unwrap_or(&0);
                let rate = if probes == 0 {
                    0.0
                } else {
                    passes as f64 / probes as f64
                };
                (name.clone(), rate)
            })
            .collect()
    }

    /// Ratio of fact rows pruned early before attempting any hash table lookup.
    pub fn early_pruning_ratio(&self) -> f64 {
        if self.stats.fact_rows_probed == 0 {
            0.0
        } else {
            self.stats.fact_rows_pruned_early as f64 / self.stats.fact_rows_probed as f64
        }
    }
}

// ============================================================================
// Comprehensive Unit Tests
// ============================================================================

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_optimal_parameters_calculation() {
        let n = 10_000;
        let fpp = 0.01;
        let m = optimal_num_bits(n, fpp);
        let k = optimal_num_hashes(m, n);

        assert!(m > 90_000 && m < 100_000, "m was {}", m);
        assert_eq!(k, 7, "k was {}", k);

        let calc_fpp = theoretical_fpp(m, n, k);
        assert!(
            (calc_fpp - fpp).abs() < 0.005,
            "Calculated FPP: {}",
            calc_fpp
        );
    }

    #[test]
    fn test_theoretical_fpp_bounds() {
        assert_eq!(theoretical_fpp(0, 100, 5), 1.0);
        assert_eq!(theoretical_fpp(1000, 0, 5), 1.0);
        assert_eq!(theoretical_fpp(1000, 100, 0), 1.0);

        let fpp_low = theoretical_fpp(100_000, 1_000, 7);
        let fpp_high = theoretical_fpp(10_000, 5_000, 7);
        assert!(fpp_low < fpp_high);
    }

    #[test]
    fn test_bloom_filtered_join_basic_operations() {
        let mut joiner = BloomFilteredJoin::<String>::new(1_000, 0.01);
        joiner.load_dimension(101, "Customer_Alpha".to_string());
        joiner.load_dimension(102, "Customer_Beta".to_string());

        assert!(joiner.might_contain(101));
        assert!(joiner.might_contain(102));

        let res1 = joiner.probe_fact(101);
        assert_eq!(res1, Some(&"Customer_Alpha".to_string()));

        let res2 = joiner.probe_fact(999);
        assert_eq!(res2, None);

        assert_eq!(joiner.stats.fact_records_probed, 2);
        assert_eq!(joiner.stats.hash_join_matches, 1);
        assert_eq!(joiner.stats.bloom_filter_misses, 1);
    }

    #[test]
    fn test_bloom_filtered_join_pruning_efficiency() {
        let mut joiner = BloomFilteredJoin::<u32>::new(500, 0.01);
        for i in 0..100 {
            joiner.load_dimension(i, (i * 10) as u32);
        }

        for i in 0..100 {
            let res = joiner.probe_fact(i);
            assert_eq!(res, Some(&((i * 10) as u32)));
        }

        for i in 1000..1900 {
            let _ = joiner.probe_fact(i);
        }

        assert_eq!(joiner.stats.fact_records_probed, 1000);
        assert_eq!(joiner.stats.hash_join_matches, 100);
        assert!(joiner.pruning_efficiency() > 0.85);
    }

    #[test]
    fn test_bloom_filtered_join_false_positive_tracking() {
        let mut joiner = BloomFilteredJoin::<&str>::new(100, 0.05);
        joiner.load_dimension(42, "Existing");

        // Manually simulate a false positive key by removing from dimension table
        // while keeping the Bloom filter bits set.
        joiner.dimension_table.remove(&42);

        let res = joiner.probe_fact(42);
        assert_eq!(res, None);
        assert_eq!(joiner.stats.bloom_filter_hits, 1);
        assert_eq!(joiner.stats.hash_join_misses, 1);
        assert_eq!(joiner.stats.hash_join_matches, 0);
    }

    #[test]
    fn test_counting_bloom_filter_insert_and_contains() {
        let mut cbf = CountingBloomFilter::new(1_000, 0.01);
        cbf.insert(42);
        cbf.insert(99);

        assert!(cbf.might_contain(42));
        assert!(cbf.might_contain(99));
        assert!(!cbf.might_contain(12345));

        assert_eq!(cbf.estimate_count(42), 1);
        assert_eq!(cbf.len(), 2);
    }

    #[test]
    fn test_counting_bloom_filter_cdc_delete() {
        let mut cbf = CountingBloomFilter::new(1_000, 0.01);
        cbf.insert(501);
        cbf.insert(502);

        assert!(cbf.might_contain(501));
        assert!(cbf.might_contain(502));

        // CDC DELETE operation
        let deleted = cbf.delete(501);
        assert!(deleted);
        assert!(!cbf.might_contain(501), "Deleted key must not be present");
        assert!(cbf.might_contain(502), "Sibling key must remain present");
        assert_eq!(cbf.len(), 1);

        let delete_non_existent = cbf.delete(9999);
        assert!(!delete_non_existent);
    }

    #[test]
    fn test_counting_bloom_filter_saturation() {
        let mut cbf = CountingBloomFilter::new(100, 0.01);
        for _ in 0..300 {
            cbf.insert(777);
        }
        // Counter saturates at 255 without wrapping to zero
        assert_eq!(cbf.estimate_count(777), CountingBloomFilter::MAX_COUNTER);
        assert!(cbf.might_contain(777));
    }

    #[test]
    fn test_counting_bloom_filter_clear() {
        let mut cbf = CountingBloomFilter::new(500, 0.01);
        cbf.insert(10);
        cbf.insert(20);
        assert_eq!(cbf.len(), 2);

        cbf.clear();
        assert!(cbf.is_empty());
        assert!(!cbf.might_contain(10));
        assert!(!cbf.might_contain(20));
        assert_eq!(cbf.fill_ratio(), 0.0);
    }

    #[test]
    fn test_cuckoo_filter_insert_lookup_delete() {
        let mut cf = CuckooDimensionFilter::new(500);
        assert!(cf.insert(1001).is_ok());
        assert!(cf.insert(1002).is_ok());
        assert!(cf.insert(1003).is_ok());

        assert!(cf.contains(1001));
        assert!(cf.contains(1002));
        assert!(cf.contains(1003));
        assert!(!cf.contains(9999));

        assert!(cf.delete(1002));
        assert!(!cf.contains(1002));
        assert!(cf.contains(1001));
        assert_eq!(cf.len(), 2);
    }

    #[test]
    fn test_cuckoo_filter_eviction_and_kicking() {
        let mut cf = CuckooDimensionFilter::new(64);
        let mut inserted = 0;
        for i in 1..=40 {
            if cf.insert(i).is_ok() {
                inserted += 1;
            }
        }
        assert!(
            inserted > 30,
            "Must successfully insert with cuckoo kicking"
        );
        for i in 1..=inserted {
            assert!(cf.contains(i as u64));
        }
    }

    #[test]
    fn test_cuckoo_filter_full_load() {
        let mut cf = CuckooDimensionFilter::new(32);
        for i in 0..1000 {
            let _ = cf.insert(i);
        }
        assert!(cf.load_factor() > 0.0);
        cf.clear();
        assert_eq!(cf.len(), 0);
        assert_eq!(cf.load_factor(), 0.0);
    }

    #[test]
    fn test_star_schema_join_all_dimensions_match() {
        let mut star = StarSchemaBloomJoiner::<String>::new();
        star.add_dimension("dim_customer", 1_000, 0.01);
        star.add_dimension("dim_store", 100, 0.01);
        star.add_dimension("dim_product", 5_000, 0.01);

        star.load_dimension_row("dim_customer", 10, "Customer_Alice".to_string());
        star.load_dimension_row("dim_store", 20, "Store_Downtown".to_string());
        star.load_dimension_row("dim_product", 30, "Product_Laptop".to_string());

        let fact_row = [
            ("dim_customer", 10u64),
            ("dim_store", 20u64),
            ("dim_product", 30u64),
        ];

        let result = star.probe_fact_slice(&fact_row);
        assert!(result.is_some());
        let map = result.unwrap();
        assert_eq!(map.get("dim_customer"), Some(&"Customer_Alice".to_string()));
        assert_eq!(map.get("dim_store"), Some(&"Store_Downtown".to_string()));
        assert_eq!(map.get("dim_product"), Some(&"Product_Laptop".to_string()));

        assert_eq!(star.stats.fact_rows_probed, 1);
        assert_eq!(star.stats.fact_rows_fully_joined, 1);
        assert_eq!(star.stats.fact_rows_pruned_early, 0);
    }

    #[test]
    fn test_star_schema_selectivity_reordering_and_pruning() {
        let mut star = StarSchemaBloomJoiner::<u32>::new();
        star.add_dimension("dim_broad", 1_000, 0.01);
        star.add_dimension("dim_selective", 10, 0.01);

        // Populate broad dimension with 100 keys
        for i in 0..100 {
            star.load_dimension_row("dim_broad", i, i as u32);
        }
        // Populate selective dimension with only 2 keys
        star.load_dimension_row("dim_selective", 1, 1001);
        star.load_dimension_row("dim_selective", 2, 1002);

        // Train selectivity stats with synthetic stream
        for i in 0..50 {
            let row = [
                ("dim_broad", i),
                ("dim_selective", i + 100), // Won't match selective
            ];
            let _ = star.probe_fact_slice(&row);
        }

        // Trigger dynamic Predicate Ordering Optimization
        star.reorder_predicates_by_selectivity();

        let order = star.evaluation_order();
        // The selective dimension (0% pass rate) must be evaluated first!
        assert_eq!(order[0], "dim_selective");

        // Now probe non-matching row: selective filter prunes it before broad dimension is checked
        let initial_broad_probes = *star
            .stats
            .dimension_filter_probes
            .get("dim_broad")
            .unwrap_or(&0);

        let non_matching = [("dim_broad", 50), ("dim_selective", 9999)];
        let res = star.probe_fact_slice(&non_matching);
        assert!(res.is_none());

        let final_broad_probes = *star
            .stats
            .dimension_filter_probes
            .get("dim_broad")
            .unwrap_or(&0);

        // dim_broad was never probed due to early short-circuit!
        assert_eq!(initial_broad_probes, final_broad_probes);
        assert!(star.early_pruning_ratio() > 0.0);
    }
}
