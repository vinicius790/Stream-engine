//! High-Performance Streaming K-Means and CluStream Micro-Clustering Engine.
//!
//! This module provides an industrial-grade implementation of online streaming clustering
//! combining classical MacQueen Streaming K-Means with CluStream/DenStream micro-cluster
//! feature vectors (Cluster Features: $N, \vec{LS}, \vec{SS}, LST, SST$).
//!
//! # Mathematical Foundations
//!
//! 1. **CluStream Temporal Feature Vector ($CF$)**:
//!    - $N$: Effective weighted point count $\sum_{i=1}^N w_i$.
//!    - $\vec{LS}$: Linear sum vector $\sum_{i=1}^N w_i \vec{x}_i \in \mathbb{R}^D$.
//!    - $\vec{SS}$: Sum of squares vector $\sum_{i=1}^N w_i (\vec{x}_i \odot \vec{x}_i) \in \mathbb{R}^D$.
//!    - $LST$: Linear sum of arrival timestamps $\sum_{i=1}^N w_i t_i$.
//!    - $SST$: Sum of squared arrival timestamps $\sum_{i=1}^N w_i t_i^2$.
//!
//! 2. **Analytical Statistics**:
//!    - Exact centroid: $\vec{c} = \frac{\vec{LS}}{N}$
//!    - Coordinate-wise variance: $\sigma_d^2 = \max\left(0, \frac{SS_d}{N} - \left(\frac{LS_d}{N}\right)^2\right)$
//!    - Cluster radius: $R = \sqrt{\sum_{d=1}^D \sigma_d^2}$
//!
//! 3. **Exact CF Additivity**:
//!    $CF_1 + CF_2 = (N_1 + N_2, \vec{LS}_1 + \vec{LS}_2, \vec{SS}_1 + \vec{SS}_2, LST_1 + LST_2, SST_1 + SST_2)$
//!
//! 4. **Deterministic K-Means++ Initialization**:
//!    Initial seeds are selected proportionally to $D(\vec{x})^2 = \min_{\vec{c} \in C} \|\vec{x} - \vec{c}\|_2^2$.
//!
//! 5. **Quality Evaluation Metrics**:
//!    - Exact Silhouette Coefficient: $s(i) = \frac{b(i) - a(i)}{\max(a(i), b(i))}$
//!    - Davies-Bouldin Index: $DB = \frac{1}{k} \sum_{i=1}^k \max_{j \neq i} \frac{S_i + S_j}{M_{ij}}$

use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::ops::{Add, AddAssign};

/// Euclidean distance squared between two slices.
#[inline]
pub fn euclidean_distance_sq(a: &[f64], b: &[f64]) -> f64 {
    a.iter()
        .zip(b.iter())
        .map(|(&x, &y)| {
            let diff = x - y;
            diff * diff
        })
        .sum()
}

/// Euclidean distance between two slices.
#[inline]
pub fn euclidean_distance(a: &[f64], b: &[f64]) -> f64 {
    euclidean_distance_sq(a, b).sqrt()
}

/// Lightweight deterministic pseudo-random generator (Xorshift64Star)
/// used for reproducible K-Means++ centroid initialization without external crates.
#[derive(Debug, Clone)]
pub struct SimpleRng {
    state: u64,
}

impl SimpleRng {
    /// Creates a new generator instance from a 64-bit seed.
    pub fn new(seed: u64) -> Self {
        Self {
            state: if seed == 0 { 0x853c49e6748fea9b } else { seed },
        }
    }

    /// Generates next 64-bit pseudo-random unsigned integer.
    pub fn next_u64(&mut self) -> u64 {
        let mut x = self.state;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.state = x;
        x.wrapping_mul(0x2545f4914f6cdd1d)
    }

    /// Generates next pseudo-random floating point in `[0.0, 1.0)`.
    pub fn next_f64(&mut self) -> f64 {
        (self.next_u64() >> 11) as f64 / (1u64 << 53) as f64
    }
}

/// Cluster Feature Vector maintaining 0th, 1st, and 2nd temporal and spatial moments.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct CluStreamFeatureVector {
    /// Cluster identifier.
    pub id: usize,
    /// Effective point count (or sum of weights under exponential decay).
    pub n: f64,
    /// Linear sum vector: $\sum w_i \vec{x}_i$.
    pub ls: Vec<f64>,
    /// Squared sum vector: $\sum w_i \vec{x}_i^2$.
    pub ss: Vec<f64>,
    /// Linear sum of timestamps: $\sum w_i t_i$.
    pub lst: f64,
    /// Squared sum of timestamps: $\sum w_i t_i^2$.
    pub sst: f64,
    /// Latest arrival timestamp observed by this micro-cluster.
    pub last_timestamp: f64,
}

impl CluStreamFeatureVector {
    /// Constructs an empty micro-cluster feature vector with specified dimensionality.
    pub fn new(id: usize, dim: usize) -> Self {
        Self {
            id,
            n: 0.0,
            ls: vec![0.0; dim],
            ss: vec![0.0; dim],
            lst: 0.0,
            sst: 0.0,
            last_timestamp: 0.0,
        }
    }

    /// Constructs a single-point micro-cluster feature vector.
    pub fn from_point(id: usize, point: &[f64], timestamp: f64) -> Self {
        let mut cf = Self::new(id, point.len());
        cf.insert(point, timestamp);
        cf
    }

    /// Inserts a new data point with unit weight at timestamp $t$.
    pub fn insert(&mut self, point: &[f64], timestamp: f64) {
        self.insert_weighted(point, timestamp, 1.0);
    }

    /// Inserts a new data point with custom weight $w$ at timestamp $t$.
    pub fn insert_weighted(&mut self, point: &[f64], timestamp: f64, weight: f64) {
        if weight <= 0.0 {
            return;
        }
        if self.ls.len() < point.len() {
            self.ls.resize(point.len(), 0.0);
            self.ss.resize(point.len(), 0.0);
        }
        self.n += weight;
        for (i, &v) in point.iter().enumerate() {
            self.ls[i] += v * weight;
            self.ss[i] += v * v * weight;
        }
        self.lst += timestamp * weight;
        self.sst += timestamp * timestamp * weight;
        if timestamp > self.last_timestamp {
            self.last_timestamp = timestamp;
        }
    }

    /// Computes the exact analytical centroid: $\vec{c} = \vec{LS} / N$.
    pub fn centroid(&self) -> Vec<f64> {
        if self.n <= 1e-12 {
            return vec![0.0; self.ls.len()];
        }
        self.ls.iter().map(|&val| val / self.n).collect()
    }

    /// Computes coordinate-wise variance vector: $\sigma_d^2 = \max(0, SS_d / N - (LS_d / N)^2)$.
    pub fn variance(&self) -> Vec<f64> {
        if self.n <= 1e-12 {
            return vec![0.0; self.ls.len()];
        }
        self.ls
            .iter()
            .zip(self.ss.iter())
            .map(|(&l, &s)| {
                let mean = l / self.n;
                let var = (s / self.n) - (mean * mean);
                if var < 0.0 {
                    0.0
                } else {
                    var
                }
            })
            .collect()
    }

    /// Computes the multidimensional Euclidean radius: $R = \sqrt{\sum \sigma_d^2}$.
    pub fn radius(&self) -> f64 {
        let sum_var: f64 = self.variance().iter().sum();
        sum_var.sqrt()
    }

    /// Computes root mean square (RMS) radius: $R_{rms} = \sqrt{\frac{1}{D} \sum \sigma_d^2}$.
    pub fn rms_radius(&self) -> f64 {
        let vars = self.variance();
        if vars.is_empty() {
            return 0.0;
        }
        let mean_var: f64 = vars.iter().sum::<f64>() / vars.len() as f64;
        mean_var.sqrt()
    }

    /// Mean arrival timestamp.
    pub fn timestamp_mean(&self) -> f64 {
        if self.n <= 1e-12 {
            0.0
        } else {
            self.lst / self.n
        }
    }

    /// Standard deviation of arrival timestamps.
    pub fn timestamp_std(&self) -> f64 {
        if self.n <= 1e-12 {
            return 0.0;
        }
        let mean = self.timestamp_mean();
        let var = (self.sst / self.n) - (mean * mean);
        if var < 0.0 {
            0.0
        } else {
            var.sqrt()
        }
    }

    /// Applies exponential fading factor $\lambda$: multiplies all moments by `factor`.
    pub fn apply_decay(&mut self, factor: f64) {
        let f = factor.max(0.0);
        self.n *= f;
        for val in &mut self.ls {
            *val *= f;
        }
        for val in &mut self.ss {
            *val *= f;
        }
        self.lst *= f;
        self.sst *= f;
    }

    /// Analytically merges two micro-clusters based on linear and quadratic moment additivity.
    pub fn merge(&self, other: &Self) -> Self {
        let dim = self.ls.len().max(other.ls.len());
        let mut ls = vec![0.0; dim];
        let mut ss = vec![0.0; dim];

        for i in 0..dim {
            let l1 = self.ls.get(i).copied().unwrap_or(0.0);
            let l2 = other.ls.get(i).copied().unwrap_or(0.0);
            ls[i] = l1 + l2;

            let s1 = self.ss.get(i).copied().unwrap_or(0.0);
            let s2 = other.ss.get(i).copied().unwrap_or(0.0);
            ss[i] = s1 + s2;
        }

        Self {
            id: self.id.min(other.id),
            n: self.n + other.n,
            ls,
            ss,
            lst: self.lst + other.lst,
            sst: self.sst + other.sst,
            last_timestamp: self.last_timestamp.max(other.last_timestamp),
        }
    }
}

impl Add for CluStreamFeatureVector {
    type Output = Self;

    #[inline]
    fn add(self, rhs: Self) -> Self::Output {
        self.merge(&rhs)
    }
}

impl AddAssign for CluStreamFeatureVector {
    #[inline]
    fn add_assign(&mut self, rhs: Self) {
        *self = self.merge(&rhs);
    }
}

/// Represents an active cluster centroid with its spatial coordinates and weights.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct Centroid {
    /// Unique cluster ID.
    pub id: usize,
    /// Center coordinates in $\mathbb{R}^D$.
    pub center: Vec<f64>,
    /// Total samples assigned to this centroid.
    pub count: usize,
    /// Weighted sample mass under decay.
    pub weight: f64,
}

impl Centroid {
    /// Creates a new centroid with zero sample count and mass.
    pub fn new(id: usize, center: Vec<f64>) -> Self {
        Self {
            id,
            center,
            count: 0,
            weight: 0.0,
        }
    }

    /// Creates a centroid initialized with custom sample count and weight mass.
    pub fn with_weight(id: usize, center: Vec<f64>, count: usize, weight: f64) -> Self {
        Self {
            id,
            center,
            count,
            weight,
        }
    }

    /// Squared Euclidean distance to a candidate point.
    pub fn distance_squared(&self, point: &[f64]) -> f64 {
        euclidean_distance_sq(&self.center, point)
    }

    /// Euclidean distance to a candidate point.
    pub fn distance(&self, point: &[f64]) -> f64 {
        euclidean_distance(&self.center, point)
    }

    /// Alias for cluster ID.
    #[inline]
    pub fn id(&self) -> usize {
        self.id
    }
}

/// Result of assigning a streaming point to a cluster.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ClusterAssignment {
    /// Best-matching cluster ID.
    pub cluster_id: usize,
    /// Euclidean distance between point and centroid.
    pub distance: f64,
    /// Point coordinates.
    pub point: Vec<f64>,
}

impl ClusterAssignment {
    /// Creates a new cluster assignment.
    pub fn new(cluster_id: usize, distance: f64, point: Vec<f64>) -> Self {
        Self {
            cluster_id,
            distance,
            point,
        }
    }

    /// Returns the matched centroid ID.
    #[inline]
    pub fn centroid_id(&self) -> usize {
        self.cluster_id
    }
}

/// Industrial Streaming K-Means algorithm with adaptive CluStream micro-clustering.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StreamingKMeans {
    k: usize,
    dim: usize,
    decay_rate: f64,
    centroids: Vec<Centroid>,
    micro_clusters: Vec<CluStreamFeatureVector>,
    total_samples: usize,
    current_timestamp: f64,
    inertia: f64,
}

impl StreamingKMeans {
    /// Initializes a new Streaming K-Means model.
    ///
    /// # Arguments
    /// * `k` - Number of target clusters.
    /// * `dim` - Dimensionality of incoming feature vectors.
    /// * `decay_rate` - Exponential decay factor $\lambda \in [0.0, 1.0]$.
    pub fn new(k: usize, dim: usize, decay_rate: f64) -> Self {
        let clamped_decay = if decay_rate.is_nan() || decay_rate < 0.0 {
            0.0
        } else if decay_rate > 1.0 {
            1.0
        } else {
            decay_rate
        };

        Self {
            k,
            dim,
            decay_rate: clamped_decay,
            centroids: Vec::with_capacity(k),
            micro_clusters: Vec::with_capacity(k),
            total_samples: 0,
            current_timestamp: 0.0,
            inertia: 0.0,
        }
    }

    /// Seeds centroids from an initial batch of points.
    pub fn seed_centroids(&mut self, initial_points: &[Vec<f64>]) {
        self.centroids.clear();
        self.micro_clusters.clear();

        let limit = initial_points.len().min(self.k);
        for (i, p) in initial_points.iter().take(limit).enumerate() {
            let mut center = p.clone();
            center.resize(self.dim, 0.0);
            self.centroids.push(Centroid::new(i, center.clone()));
            self.micro_clusters.push(CluStreamFeatureVector::from_point(
                i,
                &center,
                self.current_timestamp,
            ));
        }
    }

    /// Seeds centroids deterministically using the K-Means++ probabilistic spread algorithm.
    pub fn seed_centroids_kmeans_plus_plus(&mut self, points: &[Vec<f64>], seed: u64) {
        let chosen = init_kmeans_plus_plus(points, self.k, seed);
        self.seed_centroids(&chosen);
    }

    /// Updates the model with a single streaming observation $\vec{x}$.
    #[allow(clippy::needless_range_loop)] // centroid and point are indexed in lockstep by dimension
    pub fn update(&mut self, point: &[f64]) -> ClusterAssignment {
        self.total_samples += 1;
        self.current_timestamp += 1.0;

        let mut pt = point.to_vec();
        pt.resize(self.dim, 0.0);

        // If target number of clusters is not yet reached, spawn new cluster
        if self.centroids.len() < self.k {
            let id = self.centroids.len();
            let mut c = Centroid::with_weight(id, pt.clone(), 1, 1.0);
            let mut cf = CluStreamFeatureVector::from_point(id, &pt, self.current_timestamp);
            cf.insert(&pt, self.current_timestamp);
            c.center = cf.centroid();
            self.centroids.push(c);
            self.micro_clusters.push(cf);
            return ClusterAssignment::new(id, 0.0, pt);
        }

        // Apply decay to historical moments if decay_rate > 0.0
        let decay_factor = (1.0 - self.decay_rate).max(0.0);
        if self.decay_rate > 0.0 {
            for c in &mut self.centroids {
                c.weight *= decay_factor;
            }
            for mc in &mut self.micro_clusters {
                mc.apply_decay(decay_factor);
            }
            self.inertia *= decay_factor;
        }

        // Find closest centroid
        let mut best_idx = 0;
        let mut min_dist_sq = f64::INFINITY;
        for (i, c) in self.centroids.iter().enumerate() {
            let d_sq = c.distance_squared(&pt);
            if d_sq < min_dist_sq {
                min_dist_sq = d_sq;
                best_idx = i;
            }
        }
        let distance = min_dist_sq.sqrt();

        // Update CluStream Micro-Cluster feature vector
        let mc = &mut self.micro_clusters[best_idx];
        mc.insert(&pt, self.current_timestamp);

        // Update Centroid position with stochastic gradient step
        let c = &mut self.centroids[best_idx];
        c.count += 1;
        c.weight += 1.0;

        let learning_rate = (1.0 / c.weight).max(0.001);
        for d in 0..self.dim {
            c.center[d] += learning_rate * (pt[d] - c.center[d]);
        }

        self.inertia += min_dist_sq;

        ClusterAssignment::new(c.id, distance, pt)
    }

    /// Updates the model with a mini-batch of observations.
    pub fn update_mini_batch(&mut self, batch: &[Vec<f64>]) -> Vec<ClusterAssignment> {
        let mut assignments = Vec::with_capacity(batch.len());
        for p in batch {
            assignments.push(self.update(p));
        }
        assignments
    }

    /// Predicts nearest cluster assignment for a candidate point without updating state.
    pub fn predict(&self, point: &[f64]) -> Option<ClusterAssignment> {
        if self.centroids.is_empty() {
            return None;
        }
        let mut best_id = 0;
        let mut min_dist_sq = f64::INFINITY;
        for (i, c) in self.centroids.iter().enumerate() {
            let d_sq = c.distance_squared(point);
            if d_sq < min_dist_sq {
                min_dist_sq = d_sq;
                best_id = i;
            }
        }
        Some(ClusterAssignment::new(
            self.centroids[best_id].id,
            min_dist_sq.sqrt(),
            point.to_vec(),
        ))
    }

    /// Predicts cluster ID for a point.
    pub fn predict_cluster_id(&self, point: &[f64]) -> Option<usize> {
        self.predict(point).map(|a| a.cluster_id)
    }

    /// Returns a slice of current centroids.
    pub fn centroids(&self) -> &[Centroid] {
        &self.centroids
    }

    /// Returns a slice of active CluStream micro-clusters.
    pub fn micro_clusters(&self) -> &[CluStreamFeatureVector] {
        &self.micro_clusters
    }

    /// Returns accumulated clustering inertia (within-cluster sum of squares).
    pub fn inertia(&self) -> f64 {
        self.inertia
    }

    /// Returns target number of clusters $k$.
    pub fn k(&self) -> usize {
        self.k
    }

    /// Returns dimensionality of feature vectors.
    pub fn dim(&self) -> usize {
        self.dim
    }

    /// Total streaming points observed.
    pub fn total_samples(&self) -> usize {
        self.total_samples
    }

    /// Splits a micro-cluster whose spatial radius exceeds `variance_threshold`
    /// along its highest-variance coordinate axis.
    pub fn split_high_variance_cluster(&mut self, variance_threshold: f64) -> bool {
        if self.centroids.is_empty() || self.micro_clusters.is_empty() {
            return false;
        }

        let mut target_idx = None;
        let mut max_radius = 0.0;

        for (i, mc) in self.micro_clusters.iter().enumerate() {
            let rad = mc.radius();
            if rad > variance_threshold && rad > max_radius {
                max_radius = rad;
                target_idx = Some(i);
            }
        }

        let idx = match target_idx {
            Some(i) => i,
            None => return false,
        };

        let orig_c = &self.centroids[idx];
        let orig_mc = &self.micro_clusters[idx];
        let vars = orig_mc.variance();

        // Identify dimension of maximum dispersion
        let mut max_dim = 0;
        let mut max_var = 0.0;
        for (d, &v) in vars.iter().enumerate() {
            if v > max_var {
                max_var = v;
                max_dim = d;
            }
        }
        let std_dev = max_var.sqrt().max(1e-4);

        let mut center_a = orig_c.center.clone();
        let mut center_b = orig_c.center.clone();
        center_a[max_dim] -= 0.5 * std_dev;
        center_b[max_dim] += 0.5 * std_dev;

        let half_weight = (orig_c.weight * 0.5).max(1.0);
        let half_count = (orig_c.count / 2).max(1);

        let id_a = orig_c.id;
        let id_b = self.centroids.len();

        let c_a = Centroid::with_weight(id_a, center_a.clone(), half_count, half_weight);
        let c_b = Centroid::with_weight(id_b, center_b.clone(), half_count, half_weight);

        let mut mc_a = CluStreamFeatureVector::from_point(id_a, &center_a, self.current_timestamp);
        mc_a.n = half_weight;
        let mut mc_b = CluStreamFeatureVector::from_point(id_b, &center_b, self.current_timestamp);
        mc_b.n = half_weight;

        self.centroids[idx] = c_a;
        self.micro_clusters[idx] = mc_a;

        self.centroids.push(c_b);
        self.micro_clusters.push(mc_b);

        self.k = self.centroids.len();
        true
    }

    /// Merges two closest clusters if distance between their centroids is below `distance_threshold`.
    pub fn merge_close_clusters(&mut self, distance_threshold: f64) -> bool {
        if self.centroids.len() <= 1 {
            return false;
        }

        let mut best_pair = None;
        let mut min_dist = f64::INFINITY;

        for i in 0..self.centroids.len() {
            for j in (i + 1)..self.centroids.len() {
                let d = self.centroids[i].distance(&self.centroids[j].center);
                if d < distance_threshold && d < min_dist {
                    min_dist = d;
                    best_pair = Some((i, j));
                }
            }
        }

        let (i, j) = match best_pair {
            Some(pair) => pair,
            None => return false,
        };

        // Combine micro-clusters additively
        let merged_mc = self.micro_clusters[i].merge(&self.micro_clusters[j]);
        let merged_center = merged_mc.centroid();
        let merged_count = self.centroids[i].count + self.centroids[j].count;
        let merged_weight = self.centroids[i].weight + self.centroids[j].weight;

        self.centroids[i] = Centroid::with_weight(
            self.centroids[i].id,
            merged_center,
            merged_count,
            merged_weight,
        );
        self.micro_clusters[i] = merged_mc;

        self.centroids.remove(j);
        self.micro_clusters.remove(j);

        // Re-index remaining clusters
        for (new_idx, c) in self.centroids.iter_mut().enumerate() {
            c.id = new_idx;
        }
        for (new_idx, mc) in self.micro_clusters.iter_mut().enumerate() {
            mc.id = new_idx;
        }

        self.k = self.centroids.len();
        true
    }

    /// Prunes stale or underweight micro-clusters to adapt to concept drift.
    pub fn prune_stale_clusters(&mut self, min_weight: f64, max_idle_samples: usize) -> usize {
        if self.centroids.len() <= 1 {
            return 0;
        }

        let mut keep = Vec::new();
        let idle_limit = max_idle_samples as f64;

        for (i, c) in self.centroids.iter().enumerate() {
            let mc = &self.micro_clusters[i];
            let idle = self.current_timestamp - mc.last_timestamp;
            let is_stale = idle > idle_limit && self.total_samples > max_idle_samples;
            let is_underweight = c.weight < min_weight;

            if !is_stale && !is_underweight {
                keep.push(i);
            }
        }

        // Always keep at least 1 cluster (the one with greatest weight)
        if keep.is_empty() {
            let mut best_idx = 0;
            let mut max_w = -1.0;
            for (i, c) in self.centroids.iter().enumerate() {
                if c.weight > max_w {
                    max_w = c.weight;
                    best_idx = i;
                }
            }
            keep.push(best_idx);
        }

        let removed = self.centroids.len() - keep.len();
        if removed == 0 {
            return 0;
        }

        let mut new_centroids = Vec::with_capacity(keep.len());
        let mut new_mcs = Vec::with_capacity(keep.len());

        for (new_id, &old_idx) in keep.iter().enumerate() {
            let mut c = self.centroids[old_idx].clone();
            let mut mc = self.micro_clusters[old_idx].clone();
            c.id = new_id;
            mc.id = new_id;
            new_centroids.push(c);
            new_mcs.push(mc);
        }

        self.centroids = new_centroids;
        self.micro_clusters = new_mcs;
        self.k = self.centroids.len();

        removed
    }

    /// Computes the exact Silhouette Coefficient for a sample validation dataset.
    pub fn evaluate_silhouette(&self, points: &[Vec<f64>]) -> f64 {
        if points.is_empty() || self.centroids.is_empty() {
            return 0.0;
        }
        let assignments: Vec<usize> = points
            .iter()
            .map(|p| self.predict_cluster_id(p).unwrap_or(0))
            .collect();
        silhouette_score(points, &assignments)
    }

    /// Computes Davies-Bouldin Index for a sample validation dataset.
    pub fn evaluate_davies_bouldin(&self, points: &[Vec<f64>]) -> f64 {
        if points.is_empty() || self.centroids.len() <= 1 {
            return 0.0;
        }
        let assignments: Vec<usize> = points
            .iter()
            .map(|p| self.predict_cluster_id(p).unwrap_or(0))
            .collect();
        let centers: Vec<Vec<f64>> = self.centroids.iter().map(|c| c.center.clone()).collect();
        davies_bouldin_index(points, &assignments, &centers)
    }
}

/// Deterministic K-Means++ centroid initialization algorithm.
///
/// Selects $k$ initial centers from candidate `points` where the probability of choosing
/// point $\vec{x}$ is proportional to $D(\vec{x})^2$.
pub fn init_kmeans_plus_plus(points: &[Vec<f64>], k: usize, seed: u64) -> Vec<Vec<f64>> {
    if points.is_empty() || k == 0 {
        return Vec::new();
    }
    if points.len() <= k {
        return points.to_vec();
    }

    let mut rng = SimpleRng::new(seed);
    let mut chosen_indices: Vec<usize> = Vec::with_capacity(k);

    // Pick first center deterministically
    let first_idx = (rng.next_u64() as usize) % points.len();
    chosen_indices.push(first_idx);

    let mut min_dist_sq: Vec<f64> = vec![f64::INFINITY; points.len()];

    while chosen_indices.len() < k {
        let last_idx = *chosen_indices.last().unwrap();
        let last_center = &points[last_idx];

        let mut sum_dist_sq = 0.0;
        for (i, p) in points.iter().enumerate() {
            let d_sq = euclidean_distance_sq(p, last_center);
            if d_sq < min_dist_sq[i] {
                min_dist_sq[i] = d_sq;
            }
            sum_dist_sq += min_dist_sq[i];
        }

        if sum_dist_sq < 1e-12 {
            for i in 0..points.len() {
                if !chosen_indices.contains(&i) {
                    chosen_indices.push(i);
                    break;
                }
            }
            if chosen_indices.len() == k {
                break;
            }
            continue;
        }

        let threshold = rng.next_f64() * sum_dist_sq;
        let mut cumulative = 0.0;
        let mut selected = points.len() - 1;

        for (i, &d_sq) in min_dist_sq.iter().enumerate() {
            cumulative += d_sq;
            if cumulative >= threshold {
                selected = i;
                break;
            }
        }

        if !chosen_indices.contains(&selected) {
            chosen_indices.push(selected);
        } else {
            for i in 0..points.len() {
                if !chosen_indices.contains(&i) {
                    chosen_indices.push(i);
                    break;
                }
            }
        }
    }

    chosen_indices.iter().map(|&i| points[i].clone()).collect()
}

/// Calculates the exact Silhouette Coefficient for a partitioned dataset.
pub fn silhouette_score(points: &[Vec<f64>], assignments: &[usize]) -> f64 {
    let n = points.len();
    if n <= 1 || assignments.len() != n {
        return 0.0;
    }

    let mut cluster_map: HashMap<usize, Vec<usize>> = HashMap::new();
    for (idx, &c_id) in assignments.iter().enumerate() {
        cluster_map.entry(c_id).or_default().push(idx);
    }

    if cluster_map.len() <= 1 {
        return 0.0;
    }

    let mut total_silhouette = 0.0;

    for i in 0..n {
        let my_c_id = assignments[i];
        let my_cluster = &cluster_map[&my_c_id];

        // Intra-cluster mean distance a(i)
        let a_i = if my_cluster.len() <= 1 {
            0.0
        } else {
            let mut sum_dist = 0.0;
            for &j in my_cluster {
                if i != j {
                    sum_dist += euclidean_distance(&points[i], &points[j]);
                }
            }
            sum_dist / (my_cluster.len() - 1) as f64
        };

        // Nearest-cluster mean distance b(i)
        let mut min_other_dist = f64::INFINITY;
        for (&other_c_id, other_indices) in &cluster_map {
            if other_c_id == my_c_id || other_indices.is_empty() {
                continue;
            }
            let mut sum_dist = 0.0;
            for &j in other_indices {
                sum_dist += euclidean_distance(&points[i], &points[j]);
            }
            let mean_dist = sum_dist / other_indices.len() as f64;
            if mean_dist < min_other_dist {
                min_other_dist = mean_dist;
            }
        }

        let b_i = min_other_dist;

        let s_i = if my_cluster.len() <= 1 {
            0.0
        } else {
            let max_ab = a_i.max(b_i);
            if max_ab < 1e-12 {
                0.0
            } else {
                (b_i - a_i) / max_ab
            }
        };

        total_silhouette += s_i;
    }

    total_silhouette / n as f64
}

/// Computes the Davies-Bouldin Index for a clustering result.
pub fn davies_bouldin_index(
    points: &[Vec<f64>],
    assignments: &[usize],
    centroids: &[Vec<f64>],
) -> f64 {
    let k = centroids.len();
    if k <= 1 || points.is_empty() || assignments.len() != points.len() {
        return 0.0;
    }

    let mut cluster_members: Vec<Vec<usize>> = vec![Vec::new(); k];
    for (pt_idx, &c_id) in assignments.iter().enumerate() {
        if c_id < k {
            cluster_members[c_id].push(pt_idx);
        }
    }

    // Within-cluster scatter S_i
    let mut scatters = vec![0.0; k];
    for i in 0..k {
        let indices = &cluster_members[i];
        if indices.is_empty() {
            scatters[i] = 0.0;
        } else {
            let sum_dist: f64 = indices
                .iter()
                .map(|&idx| euclidean_distance(&points[idx], &centroids[i]))
                .sum();
            scatters[i] = sum_dist / indices.len() as f64;
        }
    }

    let mut total_r = 0.0;
    let mut active_clusters = 0;

    for i in 0..k {
        if cluster_members[i].is_empty() {
            continue;
        }
        let mut max_r_ij = 0.0;
        for j in 0..k {
            if i == j || cluster_members[j].is_empty() {
                continue;
            }
            let dist_centers = euclidean_distance(&centroids[i], &centroids[j]);
            if dist_centers > 1e-12 {
                let r_ij = (scatters[i] + scatters[j]) / dist_centers;
                if r_ij > max_r_ij {
                    max_r_ij = r_ij;
                }
            }
        }
        total_r += max_r_ij;
        active_clusters += 1;
    }

    if active_clusters == 0 {
        0.0
    } else {
        total_r / active_clusters as f64
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_clustream_cf_creation_and_stats() {
        let mut cf = CluStreamFeatureVector::new(1, 2);
        cf.insert(&[2.0, 4.0], 10.0);
        cf.insert(&[4.0, 8.0], 20.0);

        assert_eq!(cf.n, 2.0);
        assert_eq!(cf.centroid(), vec![3.0, 6.0]);

        // Variance: E[X^2] - (E[X])^2
        // Dim 0: (4 + 16)/2 - 9 = 10 - 9 = 1.0
        // Dim 1: (16 + 64)/2 - 36 = 40 - 36 = 4.0
        let vars = cf.variance();
        assert!((vars[0] - 1.0).abs() < 1e-9);
        assert!((vars[1] - 4.0).abs() < 1e-9);

        // Radius: sqrt(1.0 + 4.0) = sqrt(5.0)
        assert!((cf.radius() - 5.0_f64.sqrt()).abs() < 1e-9);
        assert_eq!(cf.timestamp_mean(), 15.0);
    }

    #[test]
    fn test_clustream_cf_additivity() {
        let mut cf1 = CluStreamFeatureVector::new(1, 2);
        cf1.insert(&[1.0, 2.0], 5.0);
        cf1.insert(&[3.0, 4.0], 10.0);

        let mut cf2 = CluStreamFeatureVector::new(2, 2);
        cf2.insert(&[5.0, 6.0], 15.0);
        cf2.insert(&[7.0, 8.0], 20.0);

        let cf_merged = cf1.clone() + cf2.clone();

        let mut cf_direct = CluStreamFeatureVector::new(1, 2);
        cf_direct.insert(&[1.0, 2.0], 5.0);
        cf_direct.insert(&[3.0, 4.0], 10.0);
        cf_direct.insert(&[5.0, 6.0], 15.0);
        cf_direct.insert(&[7.0, 8.0], 20.0);

        assert_eq!(cf_merged.n, cf_direct.n);
        assert_eq!(cf_merged.ls, cf_direct.ls);
        assert_eq!(cf_merged.ss, cf_direct.ss);
        assert_eq!(cf_merged.lst, cf_direct.lst);
        assert_eq!(cf_merged.sst, cf_direct.sst);
        assert_eq!(cf_merged.centroid(), cf_direct.centroid());
        assert!((cf_merged.radius() - cf_direct.radius()).abs() < 1e-9);
    }

    #[test]
    fn test_clustream_cf_decay() {
        let mut cf = CluStreamFeatureVector::new(1, 2);
        cf.insert(&[10.0, 20.0], 100.0);
        cf.insert(&[20.0, 40.0], 200.0);

        let initial_centroid = cf.centroid();
        cf.apply_decay(0.5);

        assert_eq!(cf.n, 1.0);
        assert_eq!(cf.ls, vec![15.0, 30.0]);
        // Centroid is invariant under uniform decay
        assert_eq!(cf.centroid(), initial_centroid);
    }

    #[test]
    fn test_kmeans_plus_plus_determinism_and_spread() {
        let points = vec![
            vec![0.0, 0.0],
            vec![0.1, 0.1],
            vec![0.0, 0.2],
            vec![10.0, 10.0],
            vec![10.1, 9.9],
            vec![10.2, 10.1],
        ];

        let centers1 = init_kmeans_plus_plus(&points, 2, 42);
        let centers2 = init_kmeans_plus_plus(&points, 2, 42);

        assert_eq!(centers1, centers2);
        assert_eq!(centers1.len(), 2);

        // One center near origin, one near (10, 10)
        let dist = euclidean_distance(&centers1[0], &centers1[1]);
        assert!(dist > 10.0);
    }

    #[test]
    fn test_streaming_kmeans_new_and_defaults() {
        let skm = StreamingKMeans::new(3, 4, 0.05);
        assert_eq!(skm.k(), 3);
        assert_eq!(skm.dim(), 4);
        assert_eq!(skm.total_samples(), 0);
        assert_eq!(skm.inertia(), 0.0);
        assert!(skm.centroids().is_empty());
        assert!(skm.micro_clusters().is_empty());
    }

    #[test]
    fn test_streaming_kmeans_seed_centroids() {
        let mut skm = StreamingKMeans::new(2, 2, 0.0);
        let seeds = vec![vec![1.0, 1.0], vec![5.0, 5.0]];
        skm.seed_centroids(&seeds);

        assert_eq!(skm.centroids().len(), 2);
        assert_eq!(skm.micro_clusters().len(), 2);
        assert_eq!(skm.centroids()[0].center, vec![1.0, 1.0]);
        assert_eq!(skm.centroids()[1].center, vec![5.0, 5.0]);
    }

    #[test]
    fn test_streaming_kmeans_single_update() {
        let mut skm = StreamingKMeans::new(2, 2, 0.0);
        let assign1 = skm.update(&[0.0, 0.0]);
        assert_eq!(assign1.cluster_id, 0);

        let assign2 = skm.update(&[10.0, 10.0]);
        assert_eq!(assign2.cluster_id, 1);

        let assign3 = skm.update(&[0.1, 0.1]);
        assert_eq!(assign3.cluster_id, 0);
        assert!(assign3.distance < 0.2);
        assert!(skm.inertia() > 0.0);
    }

    #[test]
    fn test_streaming_kmeans_mini_batch_update() {
        let mut skm = StreamingKMeans::new(2, 2, 0.01);
        let batch = vec![
            vec![1.0, 1.0],
            vec![2.0, 2.0],
            vec![10.0, 10.0],
            vec![11.0, 11.0],
        ];

        let assignments = skm.update_mini_batch(&batch);
        assert_eq!(assignments.len(), 4);
        assert_eq!(skm.total_samples(), 4);
        assert_eq!(skm.centroids().len(), 2);
    }

    #[test]
    fn test_predict_closest_assignment() {
        let mut skm = StreamingKMeans::new(2, 2, 0.0);
        skm.seed_centroids(&[vec![0.0, 0.0], vec![100.0, 100.0]]);

        let pred_a = skm.predict(&[1.0, 1.0]).unwrap();
        assert_eq!(pred_a.cluster_id, 0);

        let pred_b = skm.predict(&[98.0, 99.0]).unwrap();
        assert_eq!(pred_b.cluster_id, 1);
    }

    #[test]
    fn test_split_high_variance_cluster() {
        let mut skm = StreamingKMeans::new(1, 2, 0.0);
        skm.update(&[0.0, 0.0]);
        skm.update(&[100.0, 0.0]);

        assert_eq!(skm.centroids().len(), 1);
        let did_split = skm.split_high_variance_cluster(10.0);

        assert!(did_split);
        assert_eq!(skm.centroids().len(), 2);
        assert_eq!(skm.micro_clusters().len(), 2);
        assert!(skm.centroids()[0].center[0] != skm.centroids()[1].center[0]);
    }

    #[test]
    fn test_merge_close_clusters() {
        let mut skm = StreamingKMeans::new(2, 2, 0.0);
        skm.seed_centroids(&[vec![0.0, 0.0], vec![0.05, 0.05]]);

        assert_eq!(skm.centroids().len(), 2);
        let did_merge = skm.merge_close_clusters(0.2);

        assert!(did_merge);
        assert_eq!(skm.centroids().len(), 1);
        assert_eq!(skm.micro_clusters().len(), 1);
        assert_eq!(skm.k(), 1);
    }

    #[test]
    fn test_prune_stale_clusters() {
        let mut skm = StreamingKMeans::new(2, 2, 0.0);
        skm.seed_centroids(&[vec![0.0, 0.0], vec![10.0, 10.0]]);

        // Feed multiple samples to cluster 0 only
        for _ in 0..20 {
            skm.update(&[0.1, 0.1]);
        }

        // Cluster 1 has received 0 updates and remains stale
        let pruned = skm.prune_stale_clusters(1.0, 5);
        assert_eq!(pruned, 1);
        assert_eq!(skm.centroids().len(), 1);
        assert_eq!(skm.centroids()[0].id, 0);
    }

    #[test]
    fn test_silhouette_score_well_separated() {
        let mut points = Vec::new();
        let mut assignments = Vec::new();

        // Cluster 0: points near (0, 0)
        for i in 0..10 {
            let offset = i as f64 * 0.05;
            points.push(vec![offset, offset]);
            assignments.push(0);
        }

        // Cluster 1: points near (100, 100)
        for i in 0..10 {
            let offset = i as f64 * 0.05;
            points.push(vec![100.0 + offset, 100.0 + offset]);
            assignments.push(1);
        }

        let score = silhouette_score(&points, &assignments);
        // Well-separated clusters should yield silhouette score > 0.8
        assert!(score > 0.8, "Silhouette score was {}", score);
    }

    #[test]
    fn test_davies_bouldin_index() {
        let points = vec![
            vec![0.0, 0.0],
            vec![0.1, 0.1],
            vec![0.2, 0.0],
            vec![10.0, 10.0],
            vec![10.1, 10.1],
            vec![10.2, 10.0],
        ];
        let assignments = vec![0, 0, 0, 1, 1, 1];
        let centroids = vec![vec![0.1, 0.0333], vec![10.1, 10.0333]];

        let db = davies_bouldin_index(&points, &assignments, &centroids);
        // Well-separated clusters should yield low Davies-Bouldin index (< 0.2)
        assert!(db < 0.2, "Davies-Bouldin index was {}", db);
    }
}
