//! Probabilistic data structures and streaming sketches for high-throughput stream processing.
//!
//! This module provides three industrial-grade streaming sketches:
//! 1. [`HyperLogLog`]: Logarithmic space approximate distinct-count (cardinality) estimation.
//! 2. [`CountMinSketch`]: Frequency estimation and heavy hitter detection with conservative updates.
//! 3. [`StreamingQuantiles`]: Dynamic t-digest streaming quantiles, CDF, and summary statistics.

// ============================================================================
// Hashing Utilities
// ============================================================================

/// Murmur3 64-bit finalizer (fmix64) providing excellent avalanche characteristics.
#[inline]
fn fmix64(mut k: u64) -> u64 {
    k ^= k >> 33;
    k = k.wrapping_mul(0xff51afd7ed558ccd);
    k ^= k >> 33;
    k = k.wrapping_mul(0xc4ceb9fe1a85ec53);
    k ^= k >> 33;
    k
}

/// 64-bit FNV-1a hash combined with fmix64 avalanche mixing.
#[inline]
fn hash64_bytes(bytes: &[u8]) -> u64 {
    let mut h: u64 = 0xcbf29ce484222325;
    for &b in bytes {
        h ^= b as u64;
        h = h.wrapping_mul(0x100000001b3);
    }
    fmix64(h)
}

/// Seeded 64-bit FNV-1a hash with fmix64 avalanche mixing.
#[inline]
fn hash64_seeded(bytes: &[u8], seed: u64) -> u64 {
    let mut h: u64 = seed ^ 0xcbf29ce484222325;
    for &b in bytes {
        h ^= b as u64;
        h = h.wrapping_mul(0x100000001b3);
    }
    fmix64(h)
}

// ============================================================================
// 1. HyperLogLog
// ============================================================================

/// HyperLogLog sketch for distinct item counting (cardinality estimation) in streaming data.
///
/// Implements Flajolet et al. with 64-bit hashing and linear counting bias correction.
#[derive(Clone, Debug, PartialEq)]
pub struct HyperLogLog {
    precision: u8,
    m: usize,
    registers: Vec<u8>,
}

impl Default for HyperLogLog {
    fn default() -> Self {
        Self::new(14)
    }
}

impl HyperLogLog {
    /// Creates a new `HyperLogLog` sketch with register precision $p \in [4, 18]$.
    ///
    /// Number of registers $m = 2^p$. Standard error is approximately $1.04 / \sqrt{m}$.
    pub fn new(precision: u8) -> Self {
        let p = precision.clamp(4, 18);
        let m = 1usize << p;
        Self {
            precision: p,
            m,
            registers: vec![0; m],
        }
    }

    /// Returns the precision $p$.
    pub fn precision(&self) -> u8 {
        self.precision
    }

    /// Returns the number of registers $m = 2^p$.
    pub fn num_registers(&self) -> usize {
        self.m
    }

    /// Returns `true` if no elements have been observed.
    pub fn is_empty(&self) -> bool {
        self.registers.iter().all(|&r| r == 0)
    }

    /// Adds a byte slice to the sketch.
    pub fn add_bytes(&mut self, bytes: &[u8]) {
        let h = hash64_bytes(bytes);
        let j = (h >> (64 - self.precision)) as usize;
        let w = h << self.precision;
        let rho = if w == 0 {
            64 - self.precision as u32 + 1
        } else {
            w.leading_zeros() + 1
        };
        let rho_capped = rho.min(64 - self.precision as u32 + 1) as u8;
        if rho_capped > self.registers[j] {
            self.registers[j] = rho_capped;
        }
    }

    /// Helper to add a string slice.
    pub fn add_str(&mut self, s: &str) {
        self.add_bytes(s.as_bytes());
    }

    /// Merges another `HyperLogLog` sketch into this one.
    ///
    /// # Panics
    /// Panics if the two sketches have different precisions.
    pub fn merge(&mut self, other: &Self) {
        assert_eq!(
            self.precision, other.precision,
            "Cannot merge HyperLogLog sketches with different precision ({} vs {})",
            self.precision, other.precision
        );
        for (r_self, &r_other) in self.registers.iter_mut().zip(&other.registers) {
            if r_other > *r_self {
                *r_self = r_other;
            }
        }
    }

    /// Computes the estimated cardinality.
    pub fn estimate(&self) -> f64 {
        let m = self.m as f64;
        let alpha = match self.m {
            16 => 0.673,
            32 => 0.697,
            64 => 0.709,
            _ => 0.7213 / (1.0 + 1.079 / m),
        };

        let mut sum = 0.0;
        let mut zeros = 0usize;
        for &r in &self.registers {
            sum += 2.0f64.powi(-(r as i32));
            if r == 0 {
                zeros += 1;
            }
        }

        let raw_estimate = alpha * m * m / sum;
        if raw_estimate <= 2.5 * m {
            if zeros > 0 {
                m * (m / zeros as f64).ln()
            } else {
                raw_estimate
            }
        } else {
            let two_pow_64 = 18446744073709551616.0f64;
            if raw_estimate > two_pow_64 / 30.0 {
                -two_pow_64 * (1.0 - raw_estimate / two_pow_64).ln()
            } else {
                raw_estimate
            }
        }
    }

    /// Returns the theoretical relative standard error $\approx 1.04 / \sqrt{m}$.
    pub fn relative_error(&self) -> f64 {
        1.04 / (self.m as f64).sqrt()
    }
}

// ============================================================================
// 2. Count-Min Sketch
// ============================================================================

/// Count-Min Sketch for frequency estimation with optional conservative updates.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CountMinSketch {
    depth: usize,
    width: usize,
    table: Vec<u64>,
    seeds: Vec<u64>,
    total_count: u64,
}

impl Default for CountMinSketch {
    fn default() -> Self {
        Self::new(5, 2048)
    }
}

impl CountMinSketch {
    /// Creates a new `CountMinSketch` with specified depth (rows) and width (columns).
    pub fn new(depth: usize, width: usize) -> Self {
        let depth = depth.max(1);
        let width = width.max(1);
        let mut seeds = Vec::with_capacity(depth);
        let mut seed_val: u64 = 0x9e3779b97f4a7c15;
        for i in 0..depth {
            seed_val = seed_val.wrapping_add(0xbf58476d1ce4e5b9 ^ (i as u64));
            seeds.push(fmix64(seed_val));
        }

        Self {
            depth,
            width,
            table: vec![0; depth * width],
            seeds,
            total_count: 0,
        }
    }

    /// Depth of the sketch (number of hash functions).
    pub fn depth(&self) -> usize {
        self.depth
    }

    /// Width of the sketch (buckets per row).
    pub fn width(&self) -> usize {
        self.width
    }

    /// Returns `true` if no counts have been added.
    pub fn is_empty(&self) -> bool {
        self.total_count == 0
    }

    /// Adds a count for the specified key using standard update.
    pub fn add(&mut self, key: &[u8], count: u64) {
        if count == 0 {
            return;
        }
        for (r, &seed) in self.seeds.iter().enumerate() {
            let col = (hash64_seeded(key, seed) as usize) % self.width;
            let idx = r * self.width + col;
            self.table[idx] = self.table[idx].saturating_add(count);
        }
        self.total_count = self.total_count.saturating_add(count);
    }

    /// Adds a count using conservative update (Estan & Varghese).
    ///
    /// Only increments counters if their current value is below `current_estimate + count`.
    pub fn add_conservative(&mut self, key: &[u8], count: u64) {
        if count == 0 {
            return;
        }
        let current_est = self.estimate(key);
        let target = current_est.saturating_add(count);
        for (r, &seed) in self.seeds.iter().enumerate() {
            let col = (hash64_seeded(key, seed) as usize) % self.width;
            let idx = r * self.width + col;
            if self.table[idx] < target {
                self.table[idx] = target;
            }
        }
        self.total_count = self.total_count.saturating_add(count);
    }

    /// Returns the point frequency estimate for `key`.
    pub fn estimate(&self, key: &[u8]) -> u64 {
        let mut min_val = u64::MAX;
        for (r, &seed) in self.seeds.iter().enumerate() {
            let col = (hash64_seeded(key, seed) as usize) % self.width;
            let idx = r * self.width + col;
            min_val = min_val.min(self.table[idx]);
        }
        min_val
    }

    /// Merges another sketch of matching dimensions into this one.
    ///
    /// # Panics
    /// Panics if depth or width mismatch.
    pub fn merge(&mut self, other: &Self) {
        assert_eq!(
            self.depth, other.depth,
            "CountMinSketch depth mismatch ({} vs {})",
            self.depth, other.depth
        );
        assert_eq!(
            self.width, other.width,
            "CountMinSketch width mismatch ({} vs {})",
            self.width, other.width
        );
        for (t_self, &t_other) in self.table.iter_mut().zip(&other.table) {
            *t_self = t_self.saturating_add(t_other);
        }
        self.total_count = self.total_count.saturating_add(other.total_count);
    }

    /// Total sum of all counts added.
    pub fn total_count(&self) -> u64 {
        self.total_count
    }
}

// ============================================================================
// 3. StreamingQuantiles (T-Digest)
// ============================================================================

/// Centroid representation for quantile sketches.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Centroid {
    pub mean: f64,
    pub weight: f64,
}

/// Dynamic streaming quantile estimator inspired by the t-digest algorithm.
#[derive(Clone, Debug, PartialEq)]
pub struct StreamingQuantiles {
    centroids: Vec<Centroid>,
    buffer: Vec<f64>,
    compression: f64,
    total_count: usize,
    sum: f64,
    min: f64,
    max: f64,
}

impl Default for StreamingQuantiles {
    fn default() -> Self {
        Self::new()
    }
}

impl StreamingQuantiles {
    /// Creates a new streaming quantiles sketch with default compression parameter (100.0).
    pub fn new() -> Self {
        Self::with_compression(100.0)
    }

    /// Creates a new sketch with explicit compression factor $\delta$.
    pub fn with_compression(compression: f64) -> Self {
        let comp = if compression.is_nan() || compression < 10.0 {
            100.0
        } else {
            compression
        };
        Self {
            centroids: Vec::new(),
            buffer: Vec::with_capacity(256),
            compression: comp,
            total_count: 0,
            sum: 0.0,
            min: f64::INFINITY,
            max: f64::NEG_INFINITY,
        }
    }

    /// Inserts a floating-point value into the sketch. Ignores `NaN`.
    pub fn insert(&mut self, val: f64) {
        if val.is_nan() {
            return;
        }
        self.total_count += 1;
        self.sum += val;
        if val < self.min {
            self.min = val;
        }
        if val > self.max {
            self.max = val;
        }
        self.buffer.push(val);
        if self.buffer.len() >= 256 {
            self.flush();
        }
    }

    fn flush(&mut self) {
        if self.buffer.is_empty() {
            return;
        }
        self.centroids = Self::merge_to_centroids(&self.centroids, &self.buffer, self.compression);
        self.buffer.clear();
    }

    fn get_merged_centroids(&self) -> Vec<Centroid> {
        if self.buffer.is_empty() {
            self.centroids.clone()
        } else {
            Self::merge_to_centroids(&self.centroids, &self.buffer, self.compression)
        }
    }

    fn cluster_centroids(mut items: Vec<Centroid>, compression: f64) -> Vec<Centroid> {
        if items.is_empty() {
            return Vec::new();
        }
        items.sort_by(|a, b| {
            a.mean
                .partial_cmp(&b.mean)
                .unwrap_or(std::cmp::Ordering::Equal)
        });
        let total_weight: f64 = items.iter().map(|c| c.weight).sum();
        if total_weight <= 0.0 {
            return items;
        }

        let mut merged: Vec<Centroid> = Vec::with_capacity(items.len().min(512));
        let mut current = items[0];
        let mut weight_so_far = 0.0;

        for next in items.into_iter().skip(1) {
            let proposed_weight = current.weight + next.weight;
            let q = (weight_so_far + proposed_weight * 0.5) / total_weight;
            let max_weight = (4.0 * total_weight * q * (1.0 - q) / compression).max(1.0);

            if proposed_weight <= max_weight {
                current.mean =
                    (current.mean * current.weight + next.mean * next.weight) / proposed_weight;
                current.weight = proposed_weight;
            } else {
                weight_so_far += current.weight;
                merged.push(current);
                current = next;
            }
        }
        merged.push(current);
        merged
    }

    fn merge_to_centroids(
        centroids: &[Centroid],
        buffer: &[f64],
        compression: f64,
    ) -> Vec<Centroid> {
        let mut combined: Vec<Centroid> = Vec::with_capacity(centroids.len() + buffer.len());
        combined.extend_from_slice(centroids);
        for &val in buffer {
            combined.push(Centroid {
                mean: val,
                weight: 1.0,
            });
        }
        Self::cluster_centroids(combined, compression)
    }

    /// Merges another quantiles sketch into this one.
    pub fn merge(&mut self, other: &Self) {
        if other.total_count == 0 {
            return;
        }
        if self.total_count == 0 {
            self.centroids = other.get_merged_centroids();
            self.buffer.clear();
            self.compression = other.compression;
            self.total_count = other.total_count;
            self.sum = other.sum;
            self.min = other.min;
            self.max = other.max;
            return;
        }

        self.total_count += other.total_count;
        self.sum += other.sum;
        self.min = self.min.min(other.min);
        self.max = self.max.max(other.max);

        let mut all_centroids = self.get_merged_centroids();
        all_centroids.extend(other.get_merged_centroids());
        self.buffer.clear();
        self.centroids = Self::cluster_centroids(all_centroids, self.compression);
    }

    /// Evaluates the quantile for $q \in [0.0, 1.0]$. Returns `None` if sketch is empty or $q$ is out of bounds.
    pub fn quantile(&self, q: f64) -> Option<f64> {
        if self.total_count == 0 || q.is_nan() || !(0.0..=1.0).contains(&q) {
            return None;
        }
        if self.total_count == 1 || self.min == self.max {
            return Some(self.min);
        }
        if q <= 0.0 {
            return Some(self.min);
        }
        if q >= 1.0 {
            return Some(self.max);
        }

        let centroids = self.get_merged_centroids();
        if centroids.is_empty() {
            return None;
        }
        if centroids.len() == 1 {
            return Some(centroids[0].mean);
        }

        let total_weight = self.total_count as f64;
        let target_weight = q * total_weight;

        let first_center = centroids[0].weight * 0.5;
        if target_weight <= first_center {
            if first_center <= 0.0 {
                return Some(self.min);
            }
            let frac = (target_weight / first_center).clamp(0.0, 1.0);
            return Some(self.min + frac * (centroids[0].mean - self.min));
        }

        let last_idx = centroids.len() - 1;
        let last_center = total_weight - centroids[last_idx].weight * 0.5;
        if target_weight >= last_center {
            let span = total_weight - last_center;
            if span <= 0.0 {
                return Some(self.max);
            }
            let frac = ((target_weight - last_center) / span).clamp(0.0, 1.0);
            return Some(centroids[last_idx].mean + frac * (self.max - centroids[last_idx].mean));
        }

        let mut current_center = first_center;
        for i in 0..last_idx {
            let next_center =
                current_center + (centroids[i].weight + centroids[i + 1].weight) * 0.5;
            if target_weight <= next_center {
                let span = next_center - current_center;
                let frac = if span > 0.0 {
                    ((target_weight - current_center) / span).clamp(0.0, 1.0)
                } else {
                    0.0
                };
                return Some(
                    centroids[i].mean + frac * (centroids[i + 1].mean - centroids[i].mean),
                );
            }
            current_center = next_center;
        }

        Some(centroids[last_idx].mean)
    }

    /// Evaluates the empirical cumulative distribution function (CDF) for value $x$.
    pub fn cdf(&self, x: f64) -> Option<f64> {
        if self.total_count == 0 || x.is_nan() {
            return None;
        }
        if x < self.min {
            return Some(0.0);
        }
        if x >= self.max {
            return Some(1.0);
        }
        if self.min == self.max {
            return Some(1.0);
        }

        let centroids = self.get_merged_centroids();
        if centroids.is_empty() {
            return None;
        }

        let total_weight = self.total_count as f64;
        let first_center = centroids[0].weight * 0.5;

        if x <= centroids[0].mean {
            let span = centroids[0].mean - self.min;
            let frac = if span > 0.0 {
                ((x - self.min) / span).clamp(0.0, 1.0)
            } else {
                1.0
            };
            let weight = frac * first_center;
            return Some((weight / total_weight).clamp(0.0, 1.0));
        }

        let last_idx = centroids.len() - 1;
        let last_center = total_weight - centroids[last_idx].weight * 0.5;

        if x >= centroids[last_idx].mean {
            let span = self.max - centroids[last_idx].mean;
            let frac = if span > 0.0 {
                ((x - centroids[last_idx].mean) / span).clamp(0.0, 1.0)
            } else {
                0.0
            };
            let weight = last_center + frac * (centroids[last_idx].weight * 0.5);
            return Some((weight / total_weight).clamp(0.0, 1.0));
        }

        let mut current_center = first_center;
        for i in 0..last_idx {
            let next_center =
                current_center + (centroids[i].weight + centroids[i + 1].weight) * 0.5;
            if x <= centroids[i + 1].mean {
                let span = centroids[i + 1].mean - centroids[i].mean;
                let frac = if span > 0.0 {
                    ((x - centroids[i].mean) / span).clamp(0.0, 1.0)
                } else {
                    0.0
                };
                let weight = current_center + frac * (next_center - current_center);
                return Some((weight / total_weight).clamp(0.0, 1.0));
            }
            current_center = next_center;
        }

        Some(1.0)
    }

    /// Returns the exact streaming arithmetic mean.
    pub fn mean(&self) -> Option<f64> {
        if self.total_count == 0 {
            None
        } else {
            Some(self.sum / self.total_count as f64)
        }
    }

    /// Computes the Interquartile Range (IQR = Q(0.75) - Q(0.25)).
    pub fn iqr(&self) -> Option<f64> {
        match (self.quantile(0.75), self.quantile(0.25)) {
            (Some(q75), Some(q25)) => Some(q75 - q25),
            _ => None,
        }
    }

    /// Returns the total number of items inserted.
    pub fn count(&self) -> usize {
        self.total_count
    }

    /// Returns the minimum observed value.
    pub fn min(&self) -> Option<f64> {
        if self.total_count == 0 {
            None
        } else {
            Some(self.min)
        }
    }

    /// Returns the maximum observed value.
    pub fn max(&self) -> Option<f64> {
        if self.total_count == 0 {
            None
        } else {
            Some(self.max)
        }
    }

    /// Returns `true` if the sketch contains no values.
    pub fn is_empty(&self) -> bool {
        self.total_count == 0
    }
}

// ============================================================================
// Unit Tests
// ============================================================================

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_hll_cardinality_estimation() {
        let mut hll = HyperLogLog::new(14);
        let actual_count = 5000usize;
        for i in 0..actual_count {
            let key = format!("user_session_{}", i);
            hll.add_str(&key);
        }

        let estimate = hll.estimate();
        let error_ratio = (estimate - actual_count as f64).abs() / actual_count as f64;
        assert!(
            error_ratio < 0.05,
            "Estimate {} diverged from {} by {}",
            estimate,
            actual_count,
            error_ratio
        );
    }

    #[test]
    fn test_hll_merge() {
        let mut hll_a = HyperLogLog::new(12);
        let mut hll_b = HyperLogLog::new(12);

        // Same key prefix on both sketches so ids 1000..2000 overlap and the
        // union really holds 3000 distinct items (distinct prefixes would give 4000).
        for i in 0..2000 {
            hll_a.add_str(&format!("item_{}", i));
        }
        for i in 1000..3000 {
            hll_b.add_str(&format!("item_{}", i));
        }

        hll_a.merge(&hll_b);
        let est = hll_a.estimate();
        assert!(
            est > 2500.0 && est < 3500.0,
            "Expected ~3000 distinct items, got {}",
            est
        );
    }

    #[test]
    fn test_hll_empty_and_single() {
        let mut hll = HyperLogLog::new(10);
        assert_eq!(hll.estimate(), 0.0);
        assert!(hll.is_empty());

        hll.add_bytes(b"single_item");
        assert!(!hll.is_empty());
        assert!((hll.estimate() - 1.0).abs() < 0.5);
    }

    #[test]
    fn test_hll_relative_error() {
        let hll = HyperLogLog::new(14);
        let err = hll.relative_error();
        assert!((err - 1.04 / 128.0).abs() < 1e-6);
    }

    #[test]
    fn test_cms_point_query_and_accuracy() {
        let mut cms = CountMinSketch::new(5, 1024);
        cms.add(b"apple", 150);
        cms.add(b"banana", 45);
        cms.add(b"orange", 10);

        assert!(cms.estimate(b"apple") >= 150);
        assert!(cms.estimate(b"banana") >= 45);
        assert!(cms.estimate(b"orange") >= 10);
        assert_eq!(cms.estimate(b"pear"), 0);
        assert_eq!(cms.total_count(), 205);
    }

    #[test]
    fn test_cms_conservative_update() {
        let mut cms_std = CountMinSketch::new(4, 256);
        let mut cms_con = CountMinSketch::new(4, 256);

        for i in 0..500 {
            let key = format!("noise_{}", i % 50);
            cms_std.add(key.as_bytes(), 1);
            cms_con.add_conservative(key.as_bytes(), 1);
        }

        let target = b"heavy_key";
        cms_std.add(target, 50);
        cms_con.add_conservative(target, 50);

        let est_std = cms_std.estimate(target);
        let est_con = cms_con.estimate(target);

        assert!(est_con >= 50);
        assert!(
            est_con <= est_std,
            "Conservative update should be <= standard update"
        );
    }

    #[test]
    fn test_cms_merge() {
        let mut cms_a = CountMinSketch::new(4, 512);
        let mut cms_b = CountMinSketch::new(4, 512);

        cms_a.add(b"metric_cpu", 100);
        cms_b.add(b"metric_cpu", 150);
        cms_b.add(b"metric_mem", 50);

        cms_a.merge(&cms_b);
        assert!(cms_a.estimate(b"metric_cpu") >= 250);
        assert!(cms_a.estimate(b"metric_mem") >= 50);
        assert_eq!(cms_a.total_count(), 300);
    }

    #[test]
    fn test_streaming_quantiles_uniform() {
        let mut sq = StreamingQuantiles::new();
        for i in 1..=100 {
            sq.insert(i as f64);
        }

        assert_eq!(sq.count(), 100);
        let p50 = sq.quantile(0.50).expect("median present");
        assert!(
            (p50 - 50.5).abs() < 2.0,
            "Expected median near 50.5, got {}",
            p50
        );

        let p25 = sq.quantile(0.25).expect("p25 present");
        let p75 = sq.quantile(0.75).expect("p75 present");
        assert!(p25 < p50 && p50 < p75);

        assert_eq!(sq.min(), Some(1.0));
        assert_eq!(sq.max(), Some(100.0));
        assert!((sq.mean().unwrap() - 50.5).abs() < 1e-6);
    }

    #[test]
    fn test_streaming_quantiles_iqr_and_cdf() {
        let mut sq = StreamingQuantiles::new();
        for i in 1..=200 {
            sq.insert(i as f64);
        }

        let iqr = sq.iqr().expect("IQR present");
        assert!(
            (iqr - 100.0).abs() < 6.0,
            "Expected IQR near 100, got {}",
            iqr
        );

        let cdf_min = sq.cdf(0.0).expect("cdf lower");
        assert_eq!(cdf_min, 0.0);
        let cdf_max = sq.cdf(201.0).expect("cdf upper");
        assert_eq!(cdf_max, 1.0);
        let cdf_mid = sq.cdf(100.0).expect("cdf mid");
        assert!((cdf_mid - 0.50).abs() < 0.05);
    }

    #[test]
    fn test_streaming_quantiles_merge() {
        let mut sq_1 = StreamingQuantiles::new();
        let mut sq_2 = StreamingQuantiles::new();

        for i in 1..=100 {
            sq_1.insert(i as f64);
        }
        for i in 101..=200 {
            sq_2.insert(i as f64);
        }

        sq_1.merge(&sq_2);
        assert_eq!(sq_1.count(), 200);
        assert_eq!(sq_1.min(), Some(1.0));
        assert_eq!(sq_1.max(), Some(200.0));

        let median = sq_1.quantile(0.50).expect("median present");
        assert!(
            (median - 100.5).abs() < 3.0,
            "Expected median near 100.5, got {}",
            median
        );
    }

    #[test]
    fn test_streaming_quantiles_empty_and_nan() {
        let mut sq = StreamingQuantiles::new();
        assert!(sq.is_empty());
        assert_eq!(sq.quantile(0.5), None);
        assert_eq!(sq.cdf(10.0), None);
        assert_eq!(sq.mean(), None);
        assert_eq!(sq.iqr(), None);

        sq.insert(f64::NAN);
        assert!(sq.is_empty());
        assert_eq!(sq.count(), 0);
    }
}
