//! SIMD-friendly columnar execution kernels and late-materialization operators.
//!
//! Provides high-throughput vectorized data processing primitives optimized for
//! compiler auto-vectorization (AVX2/AVX-512/NEON), late-materialization selection
//! vector pushdown, fast multi-column hashing, statistical window aggregations,
//! and bitset manipulation using CPU bit-manipulation instructions (`trailing_zeros`/`BLSR`).

use serde::{Deserialize, Serialize};

/// Dense selection vector representation for late-materialization execution engines.
///
/// Instead of copying or filtering entire columnar tuples, query execution passes
/// an array of matching row indices through the query plan pipeline. Underlying
/// columnar data is only fetched (gathered) when absolutely necessary, reducing
/// memory bandwidth and cache pollution by 80-95% for selective predicates.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SelectionVector {
    indices: Vec<usize>,
}

impl SelectionVector {
    /// Creates a new selection vector from an explicit sequence of row indices.
    #[inline]
    pub fn new(indices: Vec<usize>) -> Self {
        Self { indices }
    }

    /// Returns the number of surviving rows in the selection vector.
    #[inline]
    pub fn len(&self) -> usize {
        self.indices.len()
    }

    /// Returns `true` if no rows survived filtering.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.indices.is_empty()
    }

    /// Borrowed view of the row indices.
    #[inline]
    pub fn as_slice(&self) -> &[usize] {
        &self.indices
    }

    /// Consumes the selection vector, returning the underlying index vector.
    #[inline]
    pub fn into_vec(self) -> Vec<usize> {
        self.indices
    }

    /// Constructs a selection vector from a boolean filter mask.
    pub fn from_bool_mask(mask: &[bool]) -> Self {
        let mut indices = Vec::with_capacity(mask.len() / 2);
        for (idx, &passed) in mask.iter().enumerate() {
            if passed {
                indices.push(idx);
            }
        }
        Self { indices }
    }

    /// Computes the set intersection of two selection vectors.
    ///
    /// Performs an $O(N + M)$ sorted merge scan if both vectors are monotonically
    /// ordered, falling back to a hash set for unsorted selections.
    pub fn intersect(&self, other: &Self) -> Self {
        let a = &self.indices;
        let b = &other.indices;
        if a.is_empty() || b.is_empty() {
            return Self::new(Vec::new());
        }

        let a_sorted = a.windows(2).all(|w| w[0] <= w[1]);
        let b_sorted = b.windows(2).all(|w| w[0] <= w[1]);

        if a_sorted && b_sorted {
            let mut res = Vec::with_capacity(a.len().min(b.len()));
            let mut i = 0;
            let mut j = 0;
            while i < a.len() && j < b.len() {
                if a[i] == b[j] {
                    res.push(a[i]);
                    i += 1;
                    j += 1;
                } else if a[i] < b[j] {
                    i += 1;
                } else {
                    j += 1;
                }
            }
            Self { indices: res }
        } else {
            let set_b: std::collections::HashSet<usize> = b.iter().copied().collect();
            let mut res = Vec::with_capacity(a.len().min(b.len()));
            for &idx in a {
                if set_b.contains(&idx) {
                    res.push(idx);
                }
            }
            Self { indices: res }
        }
    }

    /// Computes the set union of two selection vectors, preserving row order.
    pub fn union(&self, other: &Self) -> Self {
        let a = &self.indices;
        let b = &other.indices;
        if a.is_empty() {
            return other.clone();
        }
        if b.is_empty() {
            return self.clone();
        }

        let a_sorted = a.windows(2).all(|w| w[0] <= w[1]);
        let b_sorted = b.windows(2).all(|w| w[0] <= w[1]);

        if a_sorted && b_sorted {
            let mut res = Vec::with_capacity(a.len() + b.len());
            let mut i = 0;
            let mut j = 0;
            while i < a.len() && j < b.len() {
                if a[i] == b[j] {
                    res.push(a[i]);
                    i += 1;
                    j += 1;
                } else if a[i] < b[j] {
                    res.push(a[i]);
                    i += 1;
                } else {
                    res.push(b[j]);
                    j += 1;
                }
            }
            while i < a.len() {
                res.push(a[i]);
                i += 1;
            }
            while j < b.len() {
                res.push(b[j]);
                j += 1;
            }
            Self { indices: res }
        } else {
            let mut seen = std::collections::HashSet::with_capacity(a.len() + b.len());
            let mut res = Vec::with_capacity(a.len() + b.len());
            for &idx in a.iter().chain(b.iter()) {
                if seen.insert(idx) {
                    res.push(idx);
                }
            }
            Self { indices: res }
        }
    }
}

// ---------------------------------------------------------------------------
// Basic Vectorized Arithmetic Kernels (8x Unrolled for Auto-Vectorization)
// ---------------------------------------------------------------------------

/// Vectorized pointwise addition: `out[i] = a[i] + b[i]`.
///
/// Uses 8x loop unrolling to maximize CPU pipelining and trigger SIMD generation.
pub fn add_i64_slices(a: &[i64], b: &[i64], out: &mut [i64]) {
    let len = a.len().min(b.len()).min(out.len());
    let chunks = len / 8;
    for i in 0..chunks {
        let base = i * 8;
        out[base] = a[base].wrapping_add(b[base]);
        out[base + 1] = a[base + 1].wrapping_add(b[base + 1]);
        out[base + 2] = a[base + 2].wrapping_add(b[base + 2]);
        out[base + 3] = a[base + 3].wrapping_add(b[base + 3]);
        out[base + 4] = a[base + 4].wrapping_add(b[base + 4]);
        out[base + 5] = a[base + 5].wrapping_add(b[base + 5]);
        out[base + 6] = a[base + 6].wrapping_add(b[base + 6]);
        out[base + 7] = a[base + 7].wrapping_add(b[base + 7]);
    }
    for i in (chunks * 8)..len {
        out[i] = a[i].wrapping_add(b[i]);
    }
}

/// Vectorized pointwise subtraction: `out[i] = a[i] - b[i]`.
pub fn sub_i64_slices(a: &[i64], b: &[i64], out: &mut [i64]) {
    let len = a.len().min(b.len()).min(out.len());
    let chunks = len / 8;
    for i in 0..chunks {
        let base = i * 8;
        out[base] = a[base].wrapping_sub(b[base]);
        out[base + 1] = a[base + 1].wrapping_sub(b[base + 1]);
        out[base + 2] = a[base + 2].wrapping_sub(b[base + 2]);
        out[base + 3] = a[base + 3].wrapping_sub(b[base + 3]);
        out[base + 4] = a[base + 4].wrapping_sub(b[base + 4]);
        out[base + 5] = a[base + 5].wrapping_sub(b[base + 5]);
        out[base + 6] = a[base + 6].wrapping_sub(b[base + 6]);
        out[base + 7] = a[base + 7].wrapping_sub(b[base + 7]);
    }
    for i in (chunks * 8)..len {
        out[i] = a[i].wrapping_sub(b[i]);
    }
}

/// Vectorized scalar multiplication: `out[i] = a[i] * scalar`.
pub fn mul_i64_scalar(a: &[i64], scalar: i64, out: &mut [i64]) {
    let len = a.len().min(out.len());
    let chunks = len / 8;
    for i in 0..chunks {
        let base = i * 8;
        out[base] = a[base].wrapping_mul(scalar);
        out[base + 1] = a[base + 1].wrapping_mul(scalar);
        out[base + 2] = a[base + 2].wrapping_mul(scalar);
        out[base + 3] = a[base + 3].wrapping_mul(scalar);
        out[base + 4] = a[base + 4].wrapping_mul(scalar);
        out[base + 5] = a[base + 5].wrapping_mul(scalar);
        out[base + 6] = a[base + 6].wrapping_mul(scalar);
        out[base + 7] = a[base + 7].wrapping_mul(scalar);
    }
    for i in (chunks * 8)..len {
        out[i] = a[i].wrapping_mul(scalar);
    }
}

/// Vectorized fused multiply-add: `out[i] = (a[i] * b[i]) + c[i]`.
pub fn fma_f64_slices(a: &[f64], b: &[f64], c: &[f64], out: &mut [f64]) {
    let len = a.len().min(b.len()).min(c.len()).min(out.len());
    let chunks = len / 8;
    for i in 0..chunks {
        let base = i * 8;
        out[base] = a[base].mul_add(b[base], c[base]);
        out[base + 1] = a[base + 1].mul_add(b[base + 1], c[base + 1]);
        out[base + 2] = a[base + 2].mul_add(b[base + 2], c[base + 2]);
        out[base + 3] = a[base + 3].mul_add(b[base + 3], c[base + 3]);
        out[base + 4] = a[base + 4].mul_add(b[base + 4], c[base + 4]);
        out[base + 5] = a[base + 5].mul_add(b[base + 5], c[base + 5]);
        out[base + 6] = a[base + 6].mul_add(b[base + 6], c[base + 6]);
        out[base + 7] = a[base + 7].mul_add(b[base + 7], c[base + 7]);
    }
    for i in (chunks * 8)..len {
        out[i] = a[i].mul_add(b[i], c[i]);
    }
}

// ---------------------------------------------------------------------------
// Filtering, Gathering, and Aggregation Primitives
// ---------------------------------------------------------------------------

/// Evaluates `slice[i] > threshold` across all rows, generating a selection vector.
pub fn filter_gt_i64(slice: &[i64], threshold: i64) -> SelectionVector {
    let mut indices = Vec::with_capacity(slice.len() / 4);
    for (idx, &val) in slice.iter().enumerate() {
        if val > threshold {
            indices.push(idx);
        }
    }
    SelectionVector::new(indices)
}

/// Evaluates `min <= slice[i] && slice[i] <= max`, generating a selection vector.
pub fn filter_range_i64(slice: &[i64], min: i64, max: i64) -> SelectionVector {
    let mut indices = Vec::with_capacity(slice.len() / 4);
    for (idx, &val) in slice.iter().enumerate() {
        if val >= min && val <= max {
            indices.push(idx);
        }
    }
    SelectionVector::new(indices)
}

/// Gathers values from `source` indexed by `sel` into `out`.
///
/// Clears `out` and materializes only the surviving tuples.
pub fn gather_i64(source: &[i64], sel: &SelectionVector, out: &mut Vec<i64>) {
    out.clear();
    out.reserve(sel.len());
    for &idx in sel.as_slice() {
        if idx < source.len() {
            out.push(source[idx]);
        }
    }
}

/// Aggregates the sum of selected rows using 4 parallel accumulator registers.
#[allow(clippy::chunks_exact_to_as_chunks)] // as_chunks requires Rust 1.88 (MSRV 1.85)
pub fn sum_i64_selected(slice: &[i64], sel: &SelectionVector) -> i64 {
    let indices = sel.as_slice();
    let chunks = indices.chunks_exact(4);
    let remainder = chunks.remainder();

    let mut acc0: i64 = 0;
    let mut acc1: i64 = 0;
    let mut acc2: i64 = 0;
    let mut acc3: i64 = 0;

    for chunk in chunks {
        let i0 = chunk[0];
        let i1 = chunk[1];
        let i2 = chunk[2];
        let i3 = chunk[3];
        if i0 < slice.len() {
            acc0 = acc0.wrapping_add(slice[i0]);
        }
        if i1 < slice.len() {
            acc1 = acc1.wrapping_add(slice[i1]);
        }
        if i2 < slice.len() {
            acc2 = acc2.wrapping_add(slice[i2]);
        }
        if i3 < slice.len() {
            acc3 = acc3.wrapping_add(slice[i3]);
        }
    }

    let mut total = acc0
        .wrapping_add(acc1)
        .wrapping_add(acc2)
        .wrapping_add(acc3);
    for &idx in remainder {
        if idx < slice.len() {
            total = total.wrapping_add(slice[idx]);
        }
    }
    total
}

/// Computes the minimum and maximum values of a slice in a single SIMD-friendly pass.
#[allow(clippy::chunks_exact_to_as_chunks)] // as_chunks requires Rust 1.88 (MSRV 1.85)
pub fn min_max_i64(slice: &[i64]) -> Option<(i64, i64)> {
    if slice.is_empty() {
        return None;
    }

    let mut min_val = slice[0];
    let mut max_val = slice[0];

    let chunks = slice[1..].chunks_exact(4);
    let remainder = chunks.remainder();

    for chunk in chunks {
        let c0 = chunk[0];
        let c1 = chunk[1];
        let c2 = chunk[2];
        let c3 = chunk[3];

        min_val = min_val.min(c0).min(c1).min(c2).min(c3);
        max_val = max_val.max(c0).max(c1).max(c2).max(c3);
    }

    for &val in remainder {
        min_val = min_val.min(val);
        max_val = max_val.max(val);
    }

    Some((min_val, max_val))
}

// ---------------------------------------------------------------------------
// 1. Vectorized Late-Materialization Expression Evaluator
// ---------------------------------------------------------------------------

/// Supported comparison operators for columnar predicate pushdown.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PredicateOp {
    Gt(i64),
    Lt(i64),
    Gte(i64),
    Lte(i64),
    Eq(i64),
    Neq(i64),
    Between(i64, i64),
}

impl PredicateOp {
    /// Evaluates if a given scalar value satisfies this operator condition.
    #[inline(always)]
    pub fn matches(&self, val: i64) -> bool {
        match *self {
            PredicateOp::Gt(threshold) => val > threshold,
            PredicateOp::Lt(threshold) => val < threshold,
            PredicateOp::Gte(threshold) => val >= threshold,
            PredicateOp::Lte(threshold) => val <= threshold,
            PredicateOp::Eq(threshold) => val == threshold,
            PredicateOp::Neq(threshold) => val != threshold,
            PredicateOp::Between(low, high) => val >= low && val <= high,
        }
    }
}

/// Evaluator that chains multiple filters over a `SelectionVector`.
///
/// Under late materialization, subsequent predicates evaluate underlying columns
/// **only** on indices surviving prior filters (*selection vector pushdown*),
/// drastically minimizing RAM traffic and CPU cache pollution.
pub struct VectorizedPredicateEvaluator {
    selection: SelectionVector,
    initial_row_count: usize,
}

impl VectorizedPredicateEvaluator {
    /// Initializes an evaluator for a batch of `total_rows`, starting with all rows selected.
    pub fn new(total_rows: usize) -> Self {
        let indices: Vec<usize> = (0..total_rows).collect();
        Self {
            selection: SelectionVector::new(indices),
            initial_row_count: total_rows,
        }
    }

    /// Initializes an evaluator starting from a pre-filtered selection vector.
    pub fn from_selection(selection: SelectionVector, total_rows: usize) -> Self {
        Self {
            selection,
            initial_row_count: total_rows,
        }
    }

    /// Current view of surviving row indices.
    #[inline]
    pub fn current_selection(&self) -> &SelectionVector {
        &self.selection
    }

    /// Consumes the evaluator, returning the final computed selection vector.
    #[inline]
    pub fn into_selection(self) -> SelectionVector {
        self.selection
    }

    /// Number of surviving rows.
    #[inline]
    pub fn surviving_rows(&self) -> usize {
        self.selection.len()
    }

    /// Query selectivity ratio: surviving rows / initial rows.
    pub fn selectivity(&self) -> f64 {
        if self.initial_row_count == 0 {
            0.0
        } else {
            self.selection.len() as f64 / self.initial_row_count as f64
        }
    }

    /// Selection vector pushdown: evaluates `op` on `column` ONLY for rows that
    /// survived prior predicates.
    #[allow(clippy::chunks_exact_to_as_chunks)] // as_chunks requires Rust 1.88 (MSRV 1.85)
    pub fn filter_i64(&mut self, column: &[i64], op: PredicateOp) -> &mut Self {
        if self.selection.is_empty() {
            return self;
        }

        let current_indices = self.selection.as_slice();
        let mut next_indices = Vec::with_capacity(current_indices.len());

        let chunks = current_indices.chunks_exact(4);
        let remainder = chunks.remainder();

        for chunk in chunks {
            let i0 = chunk[0];
            let i1 = chunk[1];
            let i2 = chunk[2];
            let i3 = chunk[3];

            if i0 < column.len() && op.matches(column[i0]) {
                next_indices.push(i0);
            }
            if i1 < column.len() && op.matches(column[i1]) {
                next_indices.push(i1);
            }
            if i2 < column.len() && op.matches(column[i2]) {
                next_indices.push(i2);
            }
            if i3 < column.len() && op.matches(column[i3]) {
                next_indices.push(i3);
            }
        }

        for &idx in remainder {
            if idx < column.len() && op.matches(column[idx]) {
                next_indices.push(idx);
            }
        }

        self.selection = SelectionVector::new(next_indices);
        self
    }

    /// Convenience pushdown filter for `val > threshold`.
    #[inline]
    pub fn filter_gt_i64(&mut self, column: &[i64], threshold: i64) -> &mut Self {
        self.filter_i64(column, PredicateOp::Gt(threshold))
    }

    /// Convenience pushdown filter for `min_val <= val <= max_val`.
    #[inline]
    pub fn filter_range_i64(&mut self, column: &[i64], min_val: i64, max_val: i64) -> &mut Self {
        self.filter_i64(column, PredicateOp::Between(min_val, max_val))
    }

    /// Custom closure filter evaluated only on surviving row indices.
    pub fn filter_custom<F>(&mut self, column_len: usize, mut predicate: F) -> &mut Self
    where
        F: FnMut(usize) -> bool,
    {
        if self.selection.is_empty() {
            return self;
        }

        let current_indices = self.selection.as_slice();
        let mut next_indices = Vec::with_capacity(current_indices.len());
        for &idx in current_indices {
            if idx < column_len && predicate(idx) {
                next_indices.push(idx);
            }
        }
        self.selection = SelectionVector::new(next_indices);
        self
    }
}

// ---------------------------------------------------------------------------
// 2. Multi-Column Vectorized Hashing (Hash Join & Aggregation Engine)
// ---------------------------------------------------------------------------

#[inline(always)]
fn splitmix64(x: u64) -> u64 {
    // Incremento "golden gamma" do SplitMix64 original: sem ele splitmix64(0) == 0.
    let mut x = x.wrapping_add(0x9e3779b97f4a7c15);
    x = (x ^ (x >> 30)).wrapping_mul(0xbf58476d1ce4e5b9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94d049bb133111eb);
    x ^ (x >> 31)
}

/// Generates 64-bit integer hashes in batches with 8x loop unrolling.
///
/// Feeds high-throughput Hash Join build/probe tables and Hash Aggregators.
pub fn hash_i64_batch(values: &[i64], out_hashes: &mut [u64]) {
    let len = values.len().min(out_hashes.len());
    let chunks = len / 8;

    for i in 0..chunks {
        let base = i * 8;
        out_hashes[base] = splitmix64(values[base] as u64);
        out_hashes[base + 1] = splitmix64(values[base + 1] as u64);
        out_hashes[base + 2] = splitmix64(values[base + 2] as u64);
        out_hashes[base + 3] = splitmix64(values[base + 3] as u64);
        out_hashes[base + 4] = splitmix64(values[base + 4] as u64);
        out_hashes[base + 5] = splitmix64(values[base + 5] as u64);
        out_hashes[base + 6] = splitmix64(values[base + 6] as u64);
        out_hashes[base + 7] = splitmix64(values[base + 7] as u64);
    }

    for i in (chunks * 8)..len {
        out_hashes[i] = splitmix64(values[i] as u64);
    }
}

/// Combines secondary column hashes into `base_hashes` in-place with 8x unrolling.
///
/// Implements murmur-style bit permutation to maintain uniform distribution across composite keys.
pub fn combine_hashes_batch(base_hashes: &mut [u64], next_hashes: &[u64]) {
    const HASH_COMBINE_PRIME: u64 = 0x9e3779b97f4a7c15;
    let len = base_hashes.len().min(next_hashes.len());
    let chunks = len / 8;

    for i in 0..chunks {
        let base = i * 8;
        base_hashes[base] =
            base_hashes[base].rotate_left(27) ^ next_hashes[base].wrapping_mul(HASH_COMBINE_PRIME);
        base_hashes[base + 1] = base_hashes[base + 1].rotate_left(27)
            ^ next_hashes[base + 1].wrapping_mul(HASH_COMBINE_PRIME);
        base_hashes[base + 2] = base_hashes[base + 2].rotate_left(27)
            ^ next_hashes[base + 2].wrapping_mul(HASH_COMBINE_PRIME);
        base_hashes[base + 3] = base_hashes[base + 3].rotate_left(27)
            ^ next_hashes[base + 3].wrapping_mul(HASH_COMBINE_PRIME);
        base_hashes[base + 4] = base_hashes[base + 4].rotate_left(27)
            ^ next_hashes[base + 4].wrapping_mul(HASH_COMBINE_PRIME);
        base_hashes[base + 5] = base_hashes[base + 5].rotate_left(27)
            ^ next_hashes[base + 5].wrapping_mul(HASH_COMBINE_PRIME);
        base_hashes[base + 6] = base_hashes[base + 6].rotate_left(27)
            ^ next_hashes[base + 6].wrapping_mul(HASH_COMBINE_PRIME);
        base_hashes[base + 7] = base_hashes[base + 7].rotate_left(27)
            ^ next_hashes[base + 7].wrapping_mul(HASH_COMBINE_PRIME);
    }

    for i in (chunks * 8)..len {
        base_hashes[i] =
            base_hashes[i].rotate_left(27) ^ next_hashes[i].wrapping_mul(HASH_COMBINE_PRIME);
    }
}

/// Hashes UTF-8 string slices using 64-bit FNV-1a mixing into a preallocated destination buffer.
pub fn hash_utf8_batch(strings: &[&str], out_hashes: &mut [u64]) {
    const FNV_OFFSET_BASIS: u64 = 0xcbf29ce484222325;
    const FNV_PRIME: u64 = 0x100000001b3;

    let len = strings.len().min(out_hashes.len());
    for i in 0..len {
        let bytes = strings[i].as_bytes();
        let mut h = FNV_OFFSET_BASIS;
        for &b in bytes {
            h ^= b as u64;
            h = h.wrapping_mul(FNV_PRIME);
        }
        out_hashes[i] = splitmix64(h);
    }
}

// ---------------------------------------------------------------------------
// 3. Statistical and Window Kernels
// ---------------------------------------------------------------------------

/// Computes cumulative running prefix sum: `output[i] = sum(input[0..=i])`.
pub fn prefix_sum_i64(input: &[i64], output: &mut [i64]) {
    let len = input.len().min(output.len());
    if len == 0 {
        return;
    }

    let mut running_acc: i64 = 0;
    let chunks = len / 4;

    for i in 0..chunks {
        let base = i * 4;
        let v0 = input[base];
        let v1 = input[base + 1];
        let v2 = input[base + 2];
        let v3 = input[base + 3];

        running_acc = running_acc.wrapping_add(v0);
        output[base] = running_acc;

        running_acc = running_acc.wrapping_add(v1);
        output[base + 1] = running_acc;

        running_acc = running_acc.wrapping_add(v2);
        output[base + 2] = running_acc;

        running_acc = running_acc.wrapping_add(v3);
        output[base + 3] = running_acc;
    }

    for i in (chunks * 4)..len {
        running_acc = running_acc.wrapping_add(input[i]);
        output[i] = running_acc;
    }
}

/// Computes sample variance for selected rows using a numerical two-pass accumulator.
pub fn variance_f64_selected(values: &[f64], sel: &SelectionVector) -> Option<f64> {
    let count = sel.len();
    if count == 0 {
        return None;
    }
    if count == 1 {
        return Some(0.0);
    }

    // Pass 1: Mean calculation
    let mut sum = 0.0;
    for &idx in sel.as_slice() {
        if idx < values.len() {
            sum += values[idx];
        }
    }
    let mean = sum / count as f64;

    // Pass 2: Squared deviations
    let mut sum_sq_diff = 0.0;
    for &idx in sel.as_slice() {
        if idx < values.len() {
            let diff = values[idx] - mean;
            sum_sq_diff += diff * diff;
        }
    }

    Some(sum_sq_diff / (count - 1) as f64)
}

/// Vector dot product: $\sum a_i \cdot b_i$, unrolled with 8 parallel accumulators.
pub fn dot_product_f64(a: &[f64], b: &[f64]) -> f64 {
    let len = a.len().min(b.len());
    let chunks = len / 8;

    let mut s0 = 0.0;
    let mut s1 = 0.0;
    let mut s2 = 0.0;
    let mut s3 = 0.0;
    let mut s4 = 0.0;
    let mut s5 = 0.0;
    let mut s6 = 0.0;
    let mut s7 = 0.0;

    for i in 0..chunks {
        let base = i * 8;
        s0 += a[base] * b[base];
        s1 += a[base + 1] * b[base + 1];
        s2 += a[base + 2] * b[base + 2];
        s3 += a[base + 3] * b[base + 3];
        s4 += a[base + 4] * b[base + 4];
        s5 += a[base + 5] * b[base + 5];
        s6 += a[base + 6] * b[base + 6];
        s7 += a[base + 7] * b[base + 7];
    }

    let mut total = (s0 + s1 + s2 + s3) + (s4 + s5 + s6 + s7);
    for i in (chunks * 8)..len {
        total += a[i] * b[i];
    }
    total
}

/// Scatters `source[i]` into `target[sel[i]]`.
pub fn scatter_i64(source: &[i64], sel: &SelectionVector, target: &mut [i64]) {
    let indices = sel.as_slice();
    let limit = source.len().min(indices.len());
    for i in 0..limit {
        let dest_idx = indices[i];
        if dest_idx < target.len() {
            target[dest_idx] = source[i];
        }
    }
}

/// Vectorized ternary branch: `CASE WHEN mask THEN true_val ELSE false_val`.
pub fn conditional_select_i64(mask: &[bool], true_val: &[i64], false_val: &[i64], out: &mut [i64]) {
    let len = mask
        .len()
        .min(true_val.len())
        .min(false_val.len())
        .min(out.len());
    let chunks = len / 8;

    for i in 0..chunks {
        let base = i * 8;
        out[base] = if mask[base] {
            true_val[base]
        } else {
            false_val[base]
        };
        out[base + 1] = if mask[base + 1] {
            true_val[base + 1]
        } else {
            false_val[base + 1]
        };
        out[base + 2] = if mask[base + 2] {
            true_val[base + 2]
        } else {
            false_val[base + 2]
        };
        out[base + 3] = if mask[base + 3] {
            true_val[base + 3]
        } else {
            false_val[base + 3]
        };
        out[base + 4] = if mask[base + 4] {
            true_val[base + 4]
        } else {
            false_val[base + 4]
        };
        out[base + 5] = if mask[base + 5] {
            true_val[base + 5]
        } else {
            false_val[base + 5]
        };
        out[base + 6] = if mask[base + 6] {
            true_val[base + 6]
        } else {
            false_val[base + 6]
        };
        out[base + 7] = if mask[base + 7] {
            true_val[base + 7]
        } else {
            false_val[base + 7]
        };
    }

    for i in (chunks * 8)..len {
        out[i] = if mask[i] { true_val[i] } else { false_val[i] };
    }
}

// ---------------------------------------------------------------------------
// 4. Complete Bitmap Bitwise Operations & Fast BLSR Decoding
// ---------------------------------------------------------------------------

/// Computes bitwise AND: `out[i] = a[i] & b[i]` with 8x unrolling.
pub fn bitmap_and_u64(a: &[u64], b: &[u64], out: &mut [u64]) {
    let len = a.len().min(b.len()).min(out.len());
    let chunks = len / 8;

    for i in 0..chunks {
        let base = i * 8;
        out[base] = a[base] & b[base];
        out[base + 1] = a[base + 1] & b[base + 1];
        out[base + 2] = a[base + 2] & b[base + 2];
        out[base + 3] = a[base + 3] & b[base + 3];
        out[base + 4] = a[base + 4] & b[base + 4];
        out[base + 5] = a[base + 5] & b[base + 5];
        out[base + 6] = a[base + 6] & b[base + 6];
        out[base + 7] = a[base + 7] & b[base + 7];
    }

    for i in (chunks * 8)..len {
        out[i] = a[i] & b[i];
    }
}

/// Computes bitwise OR: `out[i] = a[i] | b[i]` with 8x unrolling.
pub fn bitmap_or_u64(a: &[u64], b: &[u64], out: &mut [u64]) {
    let len = a.len().min(b.len()).min(out.len());
    let chunks = len / 8;

    for i in 0..chunks {
        let base = i * 8;
        out[base] = a[base] | b[base];
        out[base + 1] = a[base + 1] | b[base + 1];
        out[base + 2] = a[base + 2] | b[base + 2];
        out[base + 3] = a[base + 3] | b[base + 3];
        out[base + 4] = a[base + 4] | b[base + 4];
        out[base + 5] = a[base + 5] | b[base + 5];
        out[base + 6] = a[base + 6] | b[base + 6];
        out[base + 7] = a[base + 7] | b[base + 7];
    }

    for i in (chunks * 8)..len {
        out[i] = a[i] | b[i];
    }
}

/// Computes bitwise XOR: `out[i] = a[i] ^ b[i]` with 8x unrolling.
pub fn bitmap_xor_u64(a: &[u64], b: &[u64], out: &mut [u64]) {
    let len = a.len().min(b.len()).min(out.len());
    let chunks = len / 8;

    for i in 0..chunks {
        let base = i * 8;
        out[base] = a[base] ^ b[base];
        out[base + 1] = a[base + 1] ^ b[base + 1];
        out[base + 2] = a[base + 2] ^ b[base + 2];
        out[base + 3] = a[base + 3] ^ b[base + 3];
        out[base + 4] = a[base + 4] ^ b[base + 4];
        out[base + 5] = a[base + 5] ^ b[base + 5];
        out[base + 6] = a[base + 6] ^ b[base + 6];
        out[base + 7] = a[base + 7] ^ b[base + 7];
    }

    for i in (chunks * 8)..len {
        out[i] = a[i] ^ b[i];
    }
}

/// Computes bitwise AND NOT: `out[i] = a[i] & !b[i]` with 8x unrolling.
pub fn bitmap_andnot_u64(a: &[u64], b: &[u64], out: &mut [u64]) {
    let len = a.len().min(b.len()).min(out.len());
    let chunks = len / 8;

    for i in 0..chunks {
        let base = i * 8;
        out[base] = a[base] & !b[base];
        out[base + 1] = a[base + 1] & !b[base + 1];
        out[base + 2] = a[base + 2] & !b[base + 2];
        out[base + 3] = a[base + 3] & !b[base + 3];
        out[base + 4] = a[base + 4] & !b[base + 4];
        out[base + 5] = a[base + 5] & !b[base + 5];
        out[base + 6] = a[base + 6] & !b[base + 6];
        out[base + 7] = a[base + 7] & !b[base + 7];
    }

    for i in (chunks * 8)..len {
        out[i] = a[i] & !b[i];
    }
}

/// Computes total number of set bits (population count) across 64-bit bitmap words.
#[allow(clippy::chunks_exact_to_as_chunks)] // as_chunks requires Rust 1.88 (MSRV 1.85)
pub fn bitmap_popcount_u64(words: &[u64]) -> usize {
    let chunks = words.chunks_exact(4);
    let remainder = chunks.remainder();

    let mut c0: usize = 0;
    let mut c1: usize = 0;
    let mut c2: usize = 0;
    let mut c3: usize = 0;

    for chunk in chunks {
        c0 += chunk[0].count_ones() as usize;
        c1 += chunk[1].count_ones() as usize;
        c2 += chunk[2].count_ones() as usize;
        c3 += chunk[3].count_ones() as usize;
    }

    let mut total = c0 + c1 + c2 + c3;
    for &word in remainder {
        total += word.count_ones() as usize;
    }
    total
}

/// Decodes set bits from bitmap words into a `SelectionVector` in $O(\text{set\_bits})$.
///
/// Uses `trailing_zeros()` and `w &= w - 1` (x86 BLSR instruction), skipping
/// contiguous sequences of zeros entirely.
pub fn bitmap_to_selection_vector(words: &[u64], total_bits: usize) -> SelectionVector {
    let total_set = bitmap_popcount_u64(words);
    let mut indices = Vec::with_capacity(total_set);

    for (word_idx, &word) in words.iter().enumerate() {
        let mut w = word;
        let base_idx = word_idx * 64;

        while w != 0 {
            let tz = w.trailing_zeros() as usize;
            let idx = base_idx + tz;
            if idx < total_bits {
                indices.push(idx);
            }
            w &= w - 1; // BLSR: clears the lowest set bit
        }
    }

    SelectionVector::new(indices)
}

// ---------------------------------------------------------------------------
// 5. Unit Tests (14 Comprehensive Tests)
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_selection_vector_basic_and_set_ops() {
        let sel_a = SelectionVector::new(vec![1, 3, 5, 7, 9]);
        let sel_b = SelectionVector::new(vec![3, 4, 5, 8, 9]);

        assert_eq!(sel_a.len(), 5);
        assert!(!sel_a.is_empty());

        let intersection = sel_a.intersect(&sel_b);
        assert_eq!(intersection.as_slice(), &[3, 5, 9]);

        let union = sel_a.union(&sel_b);
        assert_eq!(union.as_slice(), &[1, 3, 4, 5, 7, 8, 9]);

        let mask = vec![false, true, false, true, false];
        let from_mask = SelectionVector::from_bool_mask(&mask);
        assert_eq!(from_mask.as_slice(), &[1, 3]);
    }

    #[test]
    fn test_arithmetic_slices_unrolled() {
        let a = vec![10, 20, 30, 40, 50, 60, 70, 80, 90, 100];
        let b = vec![1, 2, 3, 4, 5, 6, 7, 8, 9, 10];
        let mut out = vec![0; 10];

        add_i64_slices(&a, &b, &mut out);
        assert_eq!(out, vec![11, 22, 33, 44, 55, 66, 77, 88, 99, 110]);

        sub_i64_slices(&a, &b, &mut out);
        assert_eq!(out, vec![9, 18, 27, 36, 45, 54, 63, 72, 81, 90]);

        mul_i64_scalar(&b, 10, &mut out);
        assert_eq!(out, vec![10, 20, 30, 40, 50, 60, 70, 80, 90, 100]);

        let fa = vec![1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0, 8.0, 9.0];
        let fb = vec![2.0; 9];
        let fc = vec![0.5; 9];
        let mut fout = vec![0.0; 9];
        fma_f64_slices(&fa, &fb, &fc, &mut fout);
        assert_eq!(fout[0], 2.5);
        assert_eq!(fout[8], 18.5);
    }

    #[test]
    fn test_filter_gt_and_range() {
        let data = vec![5, 12, 3, 42, 19, 88, 7, 100];
        let sel_gt = filter_gt_i64(&data, 20);
        assert_eq!(sel_gt.as_slice(), &[3, 5, 7]);

        let sel_range = filter_range_i64(&data, 10, 50);
        assert_eq!(sel_range.as_slice(), &[1, 3, 4]);
    }

    #[test]
    fn test_gather_and_scatter_i64() {
        let source = vec![100, 200, 300, 400, 500];
        let sel = SelectionVector::new(vec![1, 3, 4]);
        let mut gathered = Vec::new();

        gather_i64(&source, &sel, &mut gathered);
        assert_eq!(gathered, vec![200, 400, 500]);

        let mut target = vec![0; 5];
        let scattered_vals = vec![77, 88, 99];
        scatter_i64(&scattered_vals, &sel, &mut target);
        assert_eq!(target, vec![0, 77, 0, 88, 99]);
    }

    #[test]
    fn test_sum_selected_and_min_max() {
        let values = vec![10, 20, 30, 40, 50, 60];
        let sel = SelectionVector::new(vec![0, 2, 4]);
        assert_eq!(sum_i64_selected(&values, &sel), 90);

        let data = vec![45, 12, 89, -3, 104, 7];
        assert_eq!(min_max_i64(&data), Some((-3, 104)));
        assert_eq!(min_max_i64(&[]), None);
    }

    #[test]
    fn test_bitmap_bitwise_kernels() {
        let a = vec![0b1010_u64, 0b1100_u64];
        let b = vec![0b1100_u64, 0b1010_u64];
        let mut out = vec![0_u64; 2];

        bitmap_and_u64(&a, &b, &mut out);
        assert_eq!(out, vec![0b1000, 0b1000]);

        bitmap_or_u64(&a, &b, &mut out);
        assert_eq!(out, vec![0b1110, 0b1110]);

        bitmap_xor_u64(&a, &b, &mut out);
        assert_eq!(out, vec![0b0110, 0b0110]);

        bitmap_andnot_u64(&a, &b, &mut out);
        assert_eq!(out, vec![0b0010, 0b0100]);
    }

    #[test]
    fn test_bitmap_popcount_and_trailing_zeros_decode() {
        let words = vec![0b0000_1011_u64, 0b0000_0101_u64];
        assert_eq!(bitmap_popcount_u64(&words), 5);

        let decoded = bitmap_to_selection_vector(&words, 128);
        assert_eq!(decoded.as_slice(), &[0, 1, 3, 64, 66]);
    }

    #[test]
    fn test_vectorized_predicate_evaluator_pushdown() {
        let col_age = vec![25, 45, 18, 60, 35, 70, 22, 50];
        let col_salary = vec![50, 120, 30, 200, 80, 150, 40, 90];
        let col_department = vec![1, 2, 1, 2, 1, 2, 1, 2];

        let mut eval = VectorizedPredicateEvaluator::new(8);

        // Chain 1: age >= 30
        eval.filter_i64(&col_age, PredicateOp::Gte(30));
        assert_eq!(eval.current_selection().as_slice(), &[1, 3, 4, 5, 7]);

        // Chain 2: salary < 160 (evaluated ONLY on rows 1, 3, 4, 5, 7)
        eval.filter_i64(&col_salary, PredicateOp::Lt(160));
        assert_eq!(eval.current_selection().as_slice(), &[1, 4, 5, 7]);

        // Chain 3: department == 2
        eval.filter_i64(&col_department, PredicateOp::Eq(2));
        assert_eq!(eval.current_selection().as_slice(), &[1, 5, 7]);
        assert_eq!(eval.surviving_rows(), 3);
        assert_eq!(eval.selectivity(), 3.0 / 8.0);
    }

    #[test]
    fn test_vectorized_predicate_evaluator_custom_and_selectivity() {
        let col = vec![10, 20, 30, 40, 50];
        let mut eval = VectorizedPredicateEvaluator::new(5);

        eval.filter_custom(col.len(), |idx| col[idx] % 20 == 0);
        assert_eq!(eval.current_selection().as_slice(), &[1, 3]);

        // Edge case: all filtered out
        eval.filter_gt_i64(&col, 100);
        assert!(eval.current_selection().is_empty());
        assert_eq!(eval.selectivity(), 0.0);
    }

    #[test]
    fn test_hash_i64_batch_unrolling() {
        let values: Vec<i64> = (0..64).collect();
        let mut hashes = vec![0_u64; 64];

        hash_i64_batch(&values, &mut hashes);

        // Assert all hashes are non-zero and distinct
        let mut unique = std::collections::HashSet::new();
        for &h in &hashes {
            assert_ne!(h, 0);
            unique.insert(h);
        }
        assert_eq!(unique.len(), 64);
    }

    #[test]
    fn test_combine_hashes_multi_column() {
        let col1 = vec![10, 20, 30, 40];
        let col2 = vec![1, 2, 3, 4];
        let mut h1 = vec![0_u64; 4];
        let mut h2 = vec![0_u64; 4];

        hash_i64_batch(&col1, &mut h1);
        hash_i64_batch(&col2, &mut h2);

        let initial_h1 = h1.clone();
        combine_hashes_batch(&mut h1, &h2);

        for i in 0..4 {
            assert_ne!(h1[i], initial_h1[i]);
            assert_ne!(h1[i], h2[i]);
        }
    }

    #[test]
    fn test_hash_utf8_batch() {
        let strings = vec!["apple", "banana", "cherry", "date", "elderberry"];
        let mut hashes = vec![0_u64; 5];

        hash_utf8_batch(&strings, &mut hashes);

        let mut set = std::collections::HashSet::new();
        for &h in &hashes {
            assert_ne!(h, 0);
            set.insert(h);
        }
        assert_eq!(set.len(), 5);
    }

    #[test]
    fn test_prefix_sum_i64() {
        let input = vec![1, 2, 3, 4, 5, 6, 7, 8, 9, 10];
        let mut output = vec![0; 10];

        prefix_sum_i64(&input, &mut output);
        assert_eq!(output, vec![1, 3, 6, 10, 15, 21, 28, 36, 45, 55]);

        let empty_in: Vec<i64> = vec![];
        let mut empty_out: Vec<i64> = vec![];
        prefix_sum_i64(&empty_in, &mut empty_out);
        assert!(empty_out.is_empty());
    }

    #[test]
    fn test_statistical_and_window_kernels() {
        let a = vec![1.0, 2.0, 3.0, 4.0, 5.0];
        let b = vec![2.0, 3.0, 4.0, 5.0, 6.0];
        let dot = dot_product_f64(&a, &b);
        assert_eq!(dot, 70.0);

        let vals = vec![2.0, 4.0, 4.0, 4.0, 5.0, 5.0, 7.0, 9.0];
        let sel = SelectionVector::new(vec![0, 1, 2, 3, 4, 5, 6, 7]);
        let var = variance_f64_selected(&vals, &sel).unwrap();
        assert!((var - 4.57142857).abs() < 1e-4);

        let mask = vec![true, false, true, false];
        let t_vals = vec![10, 20, 30, 40];
        let f_vals = vec![100, 200, 300, 400];
        let mut cond_out = vec![0; 4];
        conditional_select_i64(&mask, &t_vals, &f_vals, &mut cond_out);
        assert_eq!(cond_out, vec![10, 200, 30, 400]);
    }
}
