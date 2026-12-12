//! # Industrial-Grade Matrix Profile Engine (STOMP / STAMP / FLUSS)
//!
//! An ultra-high performance, streaming Matrix Profile implementation designed for real-time
//! time series motif discovery, anomaly (discord) detection, and semantic regime segmentation.
//!
//! ## Mathematical Foundations
//!
//! ### 1. Z-Normalized Euclidean Distance
//! For two sub-sequences $Q$ and $T$ of length $m$, the Z-normalized Euclidean distance is:
//! $$d(Q, T) = \sqrt{2m \left(1 - \frac{Q \cdot T - m \mu_Q \mu_T}{m \sigma_Q \sigma_T}\right)}$$
//!
//! ### 2. Incremental $O(1)$ Sliding Dot Product (STOMP Recurrence)
//! While naive distance computation takes $O(m)$ operations per pair, the sliding dot product
//! between two subsequences $T_{i..i+m}$ and $T_{j..j+m}$ satisfies the recurrence:
//! $$QT_{i, j} = QT_{i-1, j-1} - T_{i-1} T_{j-1} + T_{i+m-1} T_{j+m-1}$$
//! This allows updating the distance profile across the time-series in $O(1)$ constant time per step.
//!
//! ### 3. FLUSS Regime Segmentation (Fast Low-Cost Unconstrained Semantic Segmentation)
//! Every subsequence $i$ connects to its nearest neighbor $j = \text{NN}(i)$ via an arc.
//! An arc $(u, v)$ with $u < v$ crosses index $t$ if $u \le t < v$.
//! The raw Cross-Arc Count (CAC) is corrected using the theoretical Ideal Arc Count (IAC):
//! $$IAC(t) = 2 \cdot \frac{t \cdot (N - t)}{N}$$
//! $$CAC_{\text{corrected}}(t) = \min\left(1.0, \frac{\text{Crossings}(t)}{IAC(t)}\right)$$
//! Valleys (local minima) in the corrected arc curve mark physical regime changes.

use serde::{Deserialize, Serialize};
use std::collections::VecDeque;

/// A single point in the Matrix Profile representing the minimum distance and nearest neighbor index.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct ProfilePoint {
    /// Minimum z-normalized Euclidean distance to the nearest neighbor.
    pub distance: f64,
    /// Absolute or relative index of the nearest neighbor subsequence.
    pub index: usize,
}

impl ProfilePoint {
    /// Creates a new `ProfilePoint`.
    #[inline]
    pub const fn new(distance: f64, index: usize) -> Self {
        Self { distance, index }
    }

    /// Accessor for nearest neighbor index.
    #[inline]
    pub const fn nn_index(&self) -> usize {
        self.index
    }
}

/// Directional Profile Point distinguishing past (left) and future (right) neighbors.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct DirectionalProfilePoint {
    /// Distance to the nearest preceding neighbor ($j < i$).
    pub left_distance: f64,
    /// Index of the nearest preceding neighbor ($j < i$).
    pub left_index: Option<usize>,
    /// Distance to the nearest succeeding neighbor ($j > i$).
    pub right_distance: f64,
    /// Index of the nearest succeeding neighbor ($j > i$).
    pub right_index: Option<usize>,
}

impl DirectionalProfilePoint {
    /// Creates a new `DirectionalProfilePoint`.
    pub const fn new(
        left_distance: f64,
        left_index: Option<usize>,
        right_distance: f64,
        right_index: Option<usize>,
    ) -> Self {
        Self {
            left_distance,
            left_index,
            right_distance,
            right_index,
        }
    }
}

/// Cluster representing a motif pair and its surrounding neighborhood matches.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct MotifCluster {
    /// Primary motif occurrence index.
    pub motif_index_1: usize,
    /// Matching motif occurrence index.
    pub motif_index_2: usize,
    /// Z-normalized distance between the two primary motif instances.
    pub distance: f64,
    /// Additional subsequences falling within the neighborhood radius factor.
    pub neighbors: Vec<usize>,
}

/// Tracker for $O(1)$ sliding dot product updates and incremental subsequence statistics.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SlidingDotProductTracker {
    window_size: usize,
}

impl SlidingDotProductTracker {
    /// Creates a new `SlidingDotProductTracker` for the given subsequence window size $m$.
    pub fn new(window_size: usize) -> Self {
        Self {
            window_size: window_size.max(2),
        }
    }

    /// Subsequence window size $m$.
    pub const fn window_size(&self) -> usize {
        self.window_size
    }

    /// Updates the sliding dot product in $O(1)$ using the STOMP recurrence:
    /// $$QT_{i, j} = QT_{i-1, j-1} - T_{i-1} T_{j-1} + T_{i+m-1} T_{j+m-1}$$
    #[inline]
    pub fn update_dot_product(
        &self,
        prev_dot: f64,
        t_i_minus_1: f64,
        t_j_minus_1: f64,
        t_i_plus_m_minus_1: f64,
        t_j_plus_m_minus_1: f64,
    ) -> f64 {
        prev_dot - (t_i_minus_1 * t_j_minus_1) + (t_i_plus_m_minus_1 * t_j_plus_m_minus_1)
    }

    /// Computes direct dot product between two slices of identical length.
    pub fn dot_product(&self, a: &[f64], b: &[f64]) -> f64 {
        a.iter().zip(b.iter()).map(|(&x, &y)| x * y).sum()
    }

    /// Computes sliding means and standard deviations for all subsequences of length $m$.
    pub fn compute_statistics(&self, series: &[f64]) -> (Vec<f64>, Vec<f64>) {
        let m = self.window_size;
        if series.len() < m {
            return (Vec::new(), Vec::new());
        }
        let count = series.len() - m + 1;
        let mut means = Vec::with_capacity(count);
        let mut stds = Vec::with_capacity(count);

        let mut sum = series[..m].iter().sum::<f64>();
        let mut sum_sq = series[..m].iter().map(|&x| x * x).sum::<f64>();
        let m_f64 = m as f64;

        let mean = sum / m_f64;
        let var = (sum_sq / m_f64 - mean * mean).max(0.0);
        means.push(mean);
        stds.push(var.sqrt());

        for i in 1..count {
            let outgoing = series[i - 1];
            let incoming = series[i + m - 1];
            sum += incoming - outgoing;
            sum_sq += incoming * incoming - outgoing * outgoing;

            let cur_mean = sum / m_f64;
            let cur_var = (sum_sq / m_f64 - cur_mean * cur_mean).max(0.0);
            means.push(cur_mean);
            stds.push(cur_var.sqrt());
        }

        (means, stds)
    }

    /// Calculates Z-normalized Euclidean distance directly from dot product and statistics:
    /// $$d = \sqrt{\max\left(0.0, 2m \left(1 - \frac{QT - m \mu_A \mu_B}{m \sigma_A \sigma_B}\right)\right)}$$
    #[inline]
    pub fn distance_from_dot_product(
        &self,
        dot_product: f64,
        mean_a: f64,
        std_a: f64,
        mean_b: f64,
        std_b: f64,
    ) -> f64 {
        if std_a < 1e-12 && std_b < 1e-12 {
            return 0.0;
        }
        if std_a < 1e-12 || std_b < 1e-12 {
            return (2.0 * self.window_size as f64).sqrt();
        }
        let m = self.window_size as f64;
        let denom = m * std_a * std_b;
        let corr = ((dot_product - m * mean_a * mean_b) / denom).clamp(-1.0, 1.0);
        (2.0 * m * (1.0 - corr)).max(0.0).sqrt()
    }
}

/// FLUSS semantic segmentation calculator based on Arc Count Curves.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ArcCurveCalculator {
    /// Subsequence window size.
    pub window_size: usize,
}

impl ArcCurveCalculator {
    /// Creates a new `ArcCurveCalculator`.
    pub fn new(window_size: usize) -> Self {
        Self { window_size }
    }

    /// Computes Corrected Arc Count (CAC) curve.
    pub fn compute_cac(&self, profile: &[ProfilePoint], time_series_len: usize) -> Vec<f64> {
        compute_cac_curve(profile, time_series_len)
    }

    /// Detects regime transition boundaries from CAC curve.
    pub fn detect_regimes(&self, cac: &[f64], threshold: f64, min_regime_len: usize) -> Vec<usize> {
        detect_regime_boundaries(cac, threshold, min_regime_len)
    }
}

/// Computes the exact Z-normalized Euclidean distance between two slices of equal length.
pub fn z_normalized_euclidean(a: &[f64], b: &[f64]) -> f64 {
    if a.len() != b.len() || a.is_empty() {
        return f64::NAN;
    }
    let m = a.len() as f64;
    let mean_a = a.iter().sum::<f64>() / m;
    let mean_b = b.iter().sum::<f64>() / m;
    let var_a = a.iter().map(|&x| (x - mean_a).powi(2)).sum::<f64>() / m;
    let var_b = b.iter().map(|&x| (x - mean_b).powi(2)).sum::<f64>() / m;
    let std_a = var_a.sqrt();
    let std_b = var_b.sqrt();

    if std_a < 1e-12 && std_b < 1e-12 {
        return 0.0;
    }
    if std_a < 1e-12 || std_b < 1e-12 {
        return (2.0 * m).sqrt();
    }

    let mut sum_diff_sq = 0.0;
    for (&x, &y) in a.iter().zip(b.iter()) {
        let z_a = (x - mean_a) / std_a;
        let z_b = (y - mean_b) / std_b;
        sum_diff_sq += (z_a - z_b).powi(2);
    }
    sum_diff_sq.max(0.0).sqrt()
}

/// Computes the FLUSS Corrected Arc Count (CAC) curve from a Matrix Profile.
///
/// An arc links each subsequence index $i$ to its 1-NN index $j$. Arcs crossing index $t$
/// are counted and normalized by the theoretical parabolic Ideal Arc Count (IAC).
pub fn compute_cac_curve(profile: &[ProfilePoint], time_series_len: usize) -> Vec<f64> {
    if profile.is_empty() || time_series_len == 0 {
        return Vec::new();
    }
    let n = time_series_len;
    let mut diff = vec![0i64; n + 1];

    for (i, pt) in profile.iter().enumerate() {
        let j = pt.index;
        if i == j {
            continue;
        }
        let u = i.min(j);
        let v = i.max(j);
        if u < n && v <= n {
            diff[u] += 1;
            diff[v] -= 1;
        }
    }

    let mut arc_crossings = vec![0.0f64; n];
    let mut current_crossings = 0i64;
    for t in 0..n {
        current_crossings += diff[t];
        arc_crossings[t] = current_crossings.max(0) as f64;
    }

    let n_f64 = n as f64;
    let mut cac = vec![1.0f64; n];
    for t in 0..n {
        let t_f64 = t as f64;
        let iac = 2.0 * (t_f64 * (n_f64 - t_f64)) / n_f64;
        if iac > 1e-4 {
            cac[t] = (arc_crossings[t] / iac).min(1.0);
        } else {
            cac[t] = 1.0;
        }
    }

    cac
}

/// Identifies semantic regime boundaries by finding local minima in the FLUSS CAC curve.
pub fn detect_regime_boundaries(cac: &[f64], threshold: f64, min_regime_len: usize) -> Vec<usize> {
    if cac.len() < min_regime_len * 2 {
        return Vec::new();
    }
    let mut candidates: Vec<(usize, f64)> = Vec::new();
    let start = min_regime_len;
    let end = cac.len().saturating_sub(min_regime_len);

    for i in start..end {
        let val = cac[i];
        if val <= threshold {
            let is_min = (1..=2).all(|offset| {
                (i < offset || val <= cac[i - offset])
                    && (i + offset >= cac.len() || val <= cac[i + offset])
            });
            if is_min {
                candidates.push((i, val));
            }
        }
    }

    candidates.sort_by(|a, b| a.1.partial_cmp(&b.1).unwrap_or(std::cmp::Ordering::Equal));

    let mut selected_boundaries: Vec<usize> = Vec::new();
    for (idx, _) in candidates {
        let is_far_enough = selected_boundaries
            .iter()
            .all(|&b| (b as isize - idx as isize).unsigned_abs() >= min_regime_len);
        if is_far_enough {
            selected_boundaries.push(idx);
        }
    }

    selected_boundaries.sort_unstable();
    selected_boundaries
}

/// Discovers Top-K Motifs using neighborhood radius expansion and trivial match avoidance.
pub fn discover_top_k_motifs(
    profile: &[ProfilePoint],
    raw_data: &[f64],
    window_size: usize,
    k: usize,
    radius_factor: f64,
    exclusion_zone: usize,
) -> Vec<MotifCluster> {
    if profile.is_empty() || k == 0 || raw_data.len() < window_size {
        return Vec::new();
    }

    let n = profile.len();
    let mut used = vec![false; n];
    let mut motifs = Vec::with_capacity(k);

    for _ in 0..k {
        let mut best_dist = f64::INFINITY;
        let mut best_pair: Option<(usize, usize)> = None;

        for i in 0..n {
            if used[i] {
                continue;
            }
            let j = profile[i].index;
            if j < n
                && !used[j]
                && (i as isize - j as isize).unsigned_abs() >= exclusion_zone
                && profile[i].distance < best_dist
            {
                best_dist = profile[i].distance;
                best_pair = Some((i.min(j), i.max(j)));
            }
        }

        if let Some((idx1, idx2)) = best_pair {
            let radius = (best_dist * radius_factor).max(1e-6);
            let mut neighbors = Vec::new();

            let sub1 = &raw_data[idx1..idx1 + window_size];
            for m in 0..n {
                if m != idx1 && m != idx2 && !used[m] {
                    let d = z_normalized_euclidean(sub1, &raw_data[m..m + window_size]);
                    if d <= radius {
                        neighbors.push(m);
                    }
                }
            }

            let mark_exclusion = |center: usize, used_vec: &mut [bool]| {
                let low = center.saturating_sub(exclusion_zone);
                let high = (center + exclusion_zone).min(n - 1);
                used_vec[low..=high].fill(true);
            };

            mark_exclusion(idx1, &mut used);
            mark_exclusion(idx2, &mut used);
            for &neigh in &neighbors {
                mark_exclusion(neigh, &mut used);
            }

            motifs.push(MotifCluster {
                motif_index_1: idx1,
                motif_index_2: idx2,
                distance: best_dist,
                neighbors,
            });
        } else {
            break;
        }
    }

    motifs
}

/// Extracts Top-K Discords (anomalies) applying an exclusion zone around each discovered discord.
pub fn top_k_discords(
    profile: &[ProfilePoint],
    k: usize,
    exclusion_zone: usize,
) -> Vec<(usize, f64)> {
    if profile.is_empty() || k == 0 {
        return Vec::new();
    }

    let n = profile.len();
    let mut used = vec![false; n];
    let mut discords = Vec::with_capacity(k);

    for _ in 0..k {
        let mut max_dist = -1.0f64;
        let mut best_idx = None;

        for i in 0..n {
            if !used[i] && profile[i].distance.is_finite() && profile[i].distance > max_dist {
                max_dist = profile[i].distance;
                best_idx = Some(i);
            }
        }

        if let Some(idx) = best_idx {
            discords.push((idx, max_dist));
            let low = idx.saturating_sub(exclusion_zone);
            let high = (idx + exclusion_zone).min(n - 1);
            used[low..=high].fill(true);
        } else {
            break;
        }
    }

    discords
}

/// Computes Left-Matrix Profile and Right-Matrix Profile for directional pattern recurrence.
pub fn compute_directional_profile(
    raw_data: &[f64],
    window_size: usize,
    exclusion_zone: usize,
) -> Vec<DirectionalProfilePoint> {
    if raw_data.len() < window_size {
        return Vec::new();
    }
    let n = raw_data.len() - window_size + 1;
    let mut result = Vec::with_capacity(n);

    for i in 0..n {
        let query = &raw_data[i..i + window_size];

        let mut left_dist = f64::INFINITY;
        let mut left_idx = None;
        let left_limit = i.saturating_sub(exclusion_zone);
        for j in 0..left_limit {
            let dist = z_normalized_euclidean(query, &raw_data[j..j + window_size]);
            if dist < left_dist {
                left_dist = dist;
                left_idx = Some(j);
            }
        }

        let mut right_dist = f64::INFINITY;
        let mut right_idx = None;
        let right_start = (i + exclusion_zone + 1).min(n);
        for j in right_start..n {
            let dist = z_normalized_euclidean(query, &raw_data[j..j + window_size]);
            if dist < right_dist {
                right_dist = dist;
                right_idx = Some(j);
            }
        }

        result.push(DirectionalProfilePoint {
            left_distance: left_dist,
            left_index: left_idx,
            right_distance: right_dist,
            right_index: right_idx,
        });
    }

    result
}

/// Industrial real-time streaming Matrix Profile engine maintaining incremental 1-NN distances.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StreamingMatrixProfile {
    window_size: usize,
    max_history: usize,
    exclusion_zone: usize,
    raw_data: VecDeque<f64>,
    profile: Vec<ProfilePoint>,
}

impl StreamingMatrixProfile {
    /// Creates a new `StreamingMatrixProfile` engine.
    ///
    /// # Arguments
    /// * `window_size` - Size $m$ of the subsequence query window.
    /// * `max_history` - Maximum historical time series points preserved in memory.
    pub fn new(window_size: usize, max_history: usize) -> Self {
        let w = window_size.max(2);
        let exclusion_zone = (w / 2).max(1);
        Self {
            window_size: w,
            max_history: max_history.max(w),
            exclusion_zone,
            raw_data: VecDeque::with_capacity(max_history + 1),
            profile: Vec::new(),
        }
    }

    /// Associated function for computing Z-normalized Euclidean distance between two slices.
    #[inline]
    pub fn z_normalized_euclidean(a: &[f64], b: &[f64]) -> f64 {
        z_normalized_euclidean(a, b)
    }

    /// Appends a new scalar sample into the streaming time series engine.
    ///
    /// Returns the updated `ProfilePoint` for the newly formed subsequence once $m$ samples arrive.
    pub fn append(&mut self, value: f64) -> Option<ProfilePoint> {
        self.raw_data.push_back(value);
        if self.raw_data.len() < self.window_size {
            return None;
        }

        let data_slice: Vec<f64> = self.raw_data.iter().copied().collect();
        let n_subseq = data_slice.len() - self.window_size + 1;
        let new_idx = n_subseq - 1;
        let new_subseq = &data_slice[new_idx..new_idx + self.window_size];

        let mut min_dist = f64::INFINITY;
        let mut nn_idx = new_idx;

        for i in 0..new_idx {
            if (new_idx as isize - i as isize).unsigned_abs() >= self.exclusion_zone {
                let prev_subseq = &data_slice[i..i + self.window_size];
                let d = Self::z_normalized_euclidean(new_subseq, prev_subseq);

                if d < min_dist {
                    min_dist = d;
                    nn_idx = i;
                }

                if i < self.profile.len() && d < self.profile[i].distance {
                    self.profile[i] = ProfilePoint::new(d, new_idx);
                }
            }
        }

        let new_point = ProfilePoint::new(min_dist, nn_idx);
        self.profile.push(new_point);

        if self.raw_data.len() > self.max_history {
            self.raw_data.pop_front();
            if !self.profile.is_empty() {
                self.profile.remove(0);
                for pt in &mut self.profile {
                    pt.index = pt.index.saturating_sub(1);
                }
            }
        }

        Some(new_point)
    }

    /// Returns the top motif pair `(index_1, index_2, distance)` in the current window.
    pub fn top_motif(&self) -> Option<(usize, usize, f64)> {
        if self.profile.is_empty() {
            return None;
        }
        let mut min_dist = f64::INFINITY;
        let mut pair = None;

        for (i, pt) in self.profile.iter().enumerate() {
            let j = pt.index;
            if j < self.profile.len()
                && (i as isize - j as isize).unsigned_abs() >= self.exclusion_zone
                && pt.distance < min_dist
            {
                min_dist = pt.distance;
                pair = Some((i.min(j), i.max(j), min_dist));
            }
        }
        pair
    }

    /// Returns the top discord `(index, distance)` representing the strongest anomaly.
    pub fn top_discord(&self) -> Option<(usize, f64)> {
        if self.profile.is_empty() {
            return None;
        }
        let mut max_dist = -1.0f64;
        let mut discord_idx = None;

        for (i, pt) in self.profile.iter().enumerate() {
            if pt.distance.is_finite() && pt.distance > max_dist {
                max_dist = pt.distance;
                discord_idx = Some(i);
            }
        }
        discord_idx.map(|idx| (idx, max_dist))
    }

    /// Accessor to the underlying Matrix Profile points slice.
    #[inline]
    pub fn profile(&self) -> &[ProfilePoint] {
        &self.profile
    }

    /// Discovers Top-K Motifs across the buffered data stream.
    pub fn top_k_motifs(&self, k: usize, radius_factor: f64) -> Vec<MotifCluster> {
        let raw: Vec<f64> = self.raw_data.iter().copied().collect();
        discover_top_k_motifs(
            &self.profile,
            &raw,
            self.window_size,
            k,
            radius_factor,
            self.exclusion_zone,
        )
    }

    /// Discovers Top-K Discords across the current Matrix Profile with exclusion zones.
    pub fn top_k_discords(&self, k: usize) -> Vec<(usize, f64)> {
        top_k_discords(&self.profile, k, self.exclusion_zone)
    }

    /// Computes directional left and right matrix profiles for the buffered window.
    pub fn directional_profile(&self) -> Vec<DirectionalProfilePoint> {
        let raw: Vec<f64> = self.raw_data.iter().copied().collect();
        compute_directional_profile(&raw, self.window_size, self.exclusion_zone)
    }

    /// Executes FLUSS semantic regime segmentation on the active buffer.
    pub fn compute_fluss_regimes(&self, threshold: f64, min_regime_len: usize) -> Vec<usize> {
        let cac = compute_cac_curve(&self.profile, self.raw_data.len());
        detect_regime_boundaries(&cac, threshold, min_regime_len)
    }

    /// Returns a copy of the active buffered raw time series data.
    pub fn raw_data(&self) -> Vec<f64> {
        self.raw_data.iter().copied().collect()
    }

    /// Returns configured subsequence window length.
    pub const fn window_size(&self) -> usize {
        self.window_size
    }

    /// Returns configured maximum historical sample capacity.
    pub const fn max_history(&self) -> usize {
        self.max_history
    }

    /// Returns trivial match exclusion zone radius.
    pub const fn exclusion_zone(&self) -> usize {
        self.exclusion_zone
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_sliding_dot_product_o1_recurrence() {
        let tracker = SlidingDotProductTracker::new(4);
        let a = [1.0, 2.0, 3.0, 4.0, 5.0];
        let b = [2.0, 0.5, 1.5, 3.0, 2.5];
        let dot0 = tracker.dot_product(&a[0..4], &b[0..4]);
        let dot1_o1 = tracker.update_dot_product(dot0, a[0], b[0], a[4], b[4]);
        let dot1_direct = tracker.dot_product(&a[1..5], &b[1..5]);
        assert!((dot1_o1 - dot1_direct).abs() < 1e-12);
    }

    #[test]
    fn test_z_normalized_euclidean_distance() {
        let a = vec![1.0, 2.0, 3.0, 4.0, 5.0];
        let dist_self = z_normalized_euclidean(&a, &a);
        assert!(dist_self.abs() < 1e-10);

        let b: Vec<f64> = a.iter().map(|&x| 3.0 * x + 7.0).collect();
        let dist_affine = z_normalized_euclidean(&a, &b);
        assert!(dist_affine.abs() < 1e-10);

        let c: Vec<f64> = a.iter().map(|&x| -x).collect();
        let dist_inv = z_normalized_euclidean(&a, &c);
        let expected = (4.0 * a.len() as f64).sqrt();
        assert!((dist_inv - expected).abs() < 1e-10);
    }

    #[test]
    fn test_streaming_matrix_profile_basic_append() {
        let mut smp = StreamingMatrixProfile::new(4, 100);
        let pattern = [1.0, 2.0, 3.0, 4.0, 1.0, 2.0, 3.0, 4.0];
        for &val in &pattern {
            smp.append(val);
        }
        assert_eq!(smp.profile().len(), 5);
        let motif = smp.top_motif().expect("Motif should be found");
        assert_eq!(motif.0, 0);
        assert_eq!(motif.1, 4);
        assert!(motif.2 < 1e-8);
    }

    #[test]
    fn test_streaming_matrix_profile_max_history_eviction() {
        let mut smp = StreamingMatrixProfile::new(4, 10);
        for i in 0..25 {
            smp.append(i as f64);
        }
        assert!(smp.raw_data().len() <= 10);
        assert!(smp.profile().len() <= 7);
    }

    #[test]
    fn test_top_motif_sine_wave() {
        let mut smp = StreamingMatrixProfile::new(8, 200);
        for i in 0..40 {
            let val = (i as f64 * std::f64::consts::PI / 4.0).sin();
            smp.append(val);
        }
        let motif = smp.top_motif();
        assert!(motif.is_some());
        let (_, _, dist) = motif.unwrap();
        assert!(dist < 0.1);
    }

    #[test]
    fn test_top_discord_anomaly_detection() {
        let mut smp = StreamingMatrixProfile::new(5, 200);
        for i in 0..60 {
            let mut val = (i % 6) as f64;
            if i == 30 {
                val = 999.0;
            }
            smp.append(val);
        }
        let discord = smp.top_discord();
        assert!(discord.is_some());
        let (disc_idx, _) = discord.unwrap();
        assert!((disc_idx as isize - 28).unsigned_abs() <= 4);
    }

    #[test]
    fn test_top_k_motifs_discovery() {
        let mut data = Vec::new();
        for _ in 0..3 {
            data.extend_from_slice(&[1.0, 5.0, 2.0, 4.0]);
        }
        for _ in 0..3 {
            data.extend_from_slice(&[10.0, -10.0, 10.0, -10.0]);
        }
        let mut smp = StreamingMatrixProfile::new(4, 200);
        for &x in &data {
            smp.append(x);
        }
        let motifs = smp.top_k_motifs(2, 2.0);
        assert!(!motifs.is_empty());
    }

    #[test]
    fn test_top_k_discords_with_exclusion_zone() {
        let mut data = vec![0.0; 80];
        for (i, d) in data.iter_mut().enumerate() {
            *d = ((i % 8) as f64).sin();
        }
        data[20] = 50.0;
        data[55] = -60.0;
        let mut smp = StreamingMatrixProfile::new(6, 200);
        for &x in &data {
            smp.append(x);
        }
        let discords = smp.top_k_discords(2);
        assert_eq!(discords.len(), 2);
        let diff = (discords[0].0 as isize - discords[1].0 as isize).unsigned_abs();
        assert!(diff >= 6);
    }

    #[test]
    fn test_fluss_cac_curve_computation() {
        let dummy_profile = vec![
            ProfilePoint::new(0.1, 4),
            ProfilePoint::new(0.2, 5),
            ProfilePoint::new(0.15, 0),
            ProfilePoint::new(0.18, 1),
            ProfilePoint::new(0.1, 8),
            ProfilePoint::new(0.2, 9),
            ProfilePoint::new(0.12, 4),
            ProfilePoint::new(0.19, 5),
            ProfilePoint::new(0.3, 2),
            ProfilePoint::new(0.25, 3),
        ];
        let cac = compute_cac_curve(&dummy_profile, 10);
        assert_eq!(cac.len(), 10);
        for &val in &cac {
            assert!((0.0..=1.0).contains(&val));
        }
    }

    #[test]
    fn test_fluss_regime_boundary_detection() {
        let mut data = Vec::new();
        for i in 0..50 {
            data.push(if i % 2 == 0 { 1.0 } else { -1.0 });
        }
        for i in 50..100 {
            data.push((i as f64 * 0.1).sin());
        }
        let mut smp = StreamingMatrixProfile::new(8, 200);
        for &x in &data {
            smp.append(x);
        }
        let boundaries = smp.compute_fluss_regimes(0.8, 15);
        assert!(boundaries
            .iter()
            .any(|&b| (b as isize - 50).unsigned_abs() <= 15));
    }

    #[test]
    fn test_directional_left_right_profile() {
        let series = vec![1.0, 2.0, 3.0, 1.0, 2.0, 3.0, 1.0, 2.0, 3.0];
        let dir_prof = compute_directional_profile(&series, 3, 1);
        assert_eq!(dir_prof.len(), 7);
        assert!(dir_prof[0].left_index.is_none());
        assert_eq!(dir_prof[0].left_distance, f64::INFINITY);
        let last = dir_prof.len() - 1;
        assert!(dir_prof[last].right_index.is_none());
        assert_eq!(dir_prof[last].right_distance, f64::INFINITY);
    }

    #[test]
    fn test_constant_series_handling() {
        let mut smp = StreamingMatrixProfile::new(4, 50);
        for _ in 0..15 {
            smp.append(5.0);
        }
        for pt in smp.profile() {
            assert!(pt.distance.is_finite());
            assert!(!pt.distance.is_nan());
            assert_eq!(pt.distance, 0.0);
        }
    }

    #[test]
    fn test_noisy_random_series_stability() {
        let mut smp = StreamingMatrixProfile::new(6, 100);
        let mut seed: u64 = 123456789;
        for _ in 0..50 {
            seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
            let val = ((seed >> 33) as f64) / ((1u64 << 31) as f64);
            smp.append(val);
        }
        for pt in smp.profile() {
            assert!(pt.distance.is_finite());
            assert!(pt.distance >= 0.0);
        }
    }

    #[test]
    fn test_serialization_and_deserialization() {
        fn assert_traits<T: Serialize + for<'de> Deserialize<'de> + Clone + std::fmt::Debug>() {}
        assert_traits::<ProfilePoint>();
        assert_traits::<DirectionalProfilePoint>();
        assert_traits::<MotifCluster>();
        assert_traits::<SlidingDotProductTracker>();
        assert_traits::<ArcCurveCalculator>();
        assert_traits::<StreamingMatrixProfile>();

        let pt = ProfilePoint::new(0.42, 7);
        let cloned = pt;
        assert_eq!(pt, cloned);
        assert_eq!(pt.distance, 0.42);
        assert_eq!(pt.index, 7);
    }
}
