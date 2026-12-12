//! Industrial Stream Anomaly Detection Engine
//!
//! High-throughput, low-latency, streaming anomaly detection algorithms designed
//! for mission-critical real-time metrics, telemetry, and event stream analytics.
//!
//! Features:
//! - **WelfordTracker**: Numerically stable, one-pass online mean and sample variance computation.
//! - **EwmaDetector**: Exponentially Weighted Moving Average tracker for non-stationary stream drifts.
//! - **HalfSpaceTreeEnsemble**: Streaming random half-space trees for non-parametric outlier scoring.
//! - **CusumChangePointDetector**: Two-sided cumulative sum for detecting subtle, persistent mean shifts.
//! - **MedianAbsoluteDeviationDetector**: Moving-window median and MAD tracker, resilient to extreme outlier contamination.
//! - **SeasonalResidualDetector**: Online seasonal periodic decomposition for repeating pattern metrics.
//! - **MultivariateAnomalyScorer**: Diagonal Mahalanobis distance with fine-grained per-dimension attribution.
//! - **EnsembleAnomalyDetector**: Multi-algorithm consensus engine combining statistical, robust, and tree-based detectors.

use serde::{Deserialize, Serialize};
use std::collections::VecDeque;

/// Evaluation outcome from an anomaly detection observation.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AnomalyResult {
    /// Indicates whether the observed sample breached the detection boundary.
    pub is_anomaly: bool,
    /// Computed anomaly score (typically normalized or scale-standardized).
    pub score: f64,
    /// Decision threshold against which `score` was evaluated.
    pub threshold: f64,
    /// Projected baseline or expected value predicted by the detector.
    pub expected_value: Option<f64>,
    /// Model confidence in range [0.0, 1.0] based on sample warmup maturity.
    pub confidence: f64,
    /// Diagnostic description or algorithmic rationale.
    pub details: Option<String>,
}

impl AnomalyResult {
    /// Constructs a basic anomaly outcome.
    pub fn new(is_anomaly: bool, score: f64, threshold: f64) -> Self {
        Self {
            is_anomaly,
            score,
            threshold,
            expected_value: None,
            confidence: 1.0,
            details: None,
        }
    }

    /// Sets the expected baseline value.
    pub fn with_expected(mut self, expected: f64) -> Self {
        self.expected_value = Some(expected);
        self
    }

    /// Attaches confidence in [0.0, 1.0].
    pub fn with_confidence(mut self, confidence: f64) -> Self {
        self.confidence = confidence.clamp(0.0, 1.0);
        self
    }

    /// Appends descriptive context or diagnostic notes.
    pub fn with_details(mut self, details: impl Into<String>) -> Self {
        self.details = Some(details.into());
        self
    }
}

/// Numerically stable online mean and sample variance accumulator using Welford's algorithm.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct WelfordTracker {
    /// Total count of ingested observations.
    pub count: u64,
    /// Current running mean.
    pub mean: f64,
    /// Sum of squared differences from the mean (M2).
    pub m2: f64,
}

impl Default for WelfordTracker {
    fn default() -> Self {
        Self::new()
    }
}

impl WelfordTracker {
    /// Creates an empty Welford accumulator.
    pub fn new() -> Self {
        Self {
            count: 0,
            mean: 0.0,
            m2: 0.0,
        }
    }

    /// Updates the running statistics with a new scalar observation.
    pub fn update(&mut self, x: f64) {
        self.count += 1;
        let delta = x - self.mean;
        self.mean += delta / self.count as f64;
        let delta2 = x - self.mean;
        self.m2 += delta * delta2;
    }

    /// Number of observations processed so far.
    pub fn count(&self) -> u64 {
        self.count
    }

    /// Running arithmetic mean.
    pub fn mean(&self) -> f64 {
        self.mean
    }

    /// Sample variance (unbiased with Bessel's correction $N - 1$).
    pub fn variance(&self) -> f64 {
        if self.count < 2 {
            0.0
        } else {
            self.m2 / (self.count - 1) as f64
        }
    }

    /// Sample standard deviation.
    pub fn std_dev(&self) -> f64 {
        self.variance().sqrt()
    }

    /// Computes the Z-Score of an observation relative to historical parameters.
    pub fn z_score(&self, x: f64) -> f64 {
        let sd = self.std_dev();
        if sd < 1e-9 {
            0.0
        } else {
            (x - self.mean) / sd
        }
    }

    /// Resets all accumulated statistics to zero.
    pub fn reset(&mut self) {
        self.count = 0;
        self.mean = 0.0;
        self.m2 = 0.0;
    }
}

/// Exponentially Weighted Moving Average (EWMA) detector for tracking non-stationary streams.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct EwmaDetector {
    /// Exponential smoothing decay factor $\alpha \in (0, 1]$.
    pub alpha: f64,
    /// Anomaly standard deviation multiplier boundary.
    pub threshold_sigma: f64,
    /// Current smoothed expected mean.
    pub mean: Option<f64>,
    /// Smoothed variance estimate.
    pub variance: f64,
    /// Minimum samples required before flagging anomalies.
    pub min_samples: usize,
    /// Total ingested samples count.
    pub count: usize,
}

impl EwmaDetector {
    /// Constructs a new EWMA anomaly detector.
    pub fn new(alpha: f64, threshold_sigma: f64) -> Self {
        Self {
            alpha: alpha.clamp(0.0001, 1.0),
            threshold_sigma: threshold_sigma.max(0.1),
            mean: None,
            variance: 0.0,
            min_samples: 10,
            count: 0,
        }
    }

    /// Configures the minimum initialization samples before evaluating alerts.
    pub fn with_min_samples(mut self, min_samples: usize) -> Self {
        self.min_samples = min_samples;
        self
    }

    /// Returns the current smoothed mean.
    pub fn mean(&self) -> Option<f64> {
        self.mean
    }

    /// Returns the current smoothed standard deviation.
    pub fn std_dev(&self) -> f64 {
        self.variance.sqrt()
    }

    /// Observes a new scalar sample and computes anomaly deviation.
    pub fn observe(&mut self, value: f64) -> AnomalyResult {
        self.count += 1;
        match self.mean {
            None => {
                self.mean = Some(value);
                self.variance = 1e-6;
                AnomalyResult::new(false, 0.0, self.threshold_sigma)
                    .with_expected(value)
                    .with_confidence(0.1)
            }
            Some(prev_mean) => {
                let diff = value - prev_mean;
                let current_std = self.std_dev().max(1e-6);
                let z_score = diff.abs() / current_std;

                // Update smoothed statistics
                let new_mean = (1.0 - self.alpha) * prev_mean + self.alpha * value;
                let new_variance = (1.0 - self.alpha) * self.variance + self.alpha * (diff * diff);

                self.mean = Some(new_mean);
                self.variance = new_variance;

                let is_anomaly = self.count >= self.min_samples && z_score > self.threshold_sigma;
                let confidence = (self.count as f64 / (self.min_samples as f64 * 2.0)).min(1.0);

                AnomalyResult::new(is_anomaly, z_score, self.threshold_sigma)
                    .with_expected(prev_mean)
                    .with_confidence(confidence)
            }
        }
    }
}

/// Internal pseudo-random number generator for deterministic tree ensemble partitioning.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct SplitPrng {
    state: u64,
}

impl SplitPrng {
    fn new(seed: u64) -> Self {
        Self { state: seed.max(1) }
    }

    fn next_u64(&mut self) -> u64 {
        self.state = self
            .state
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        self.state
    }

    fn next_f64(&mut self) -> f64 {
        (self.next_u64() >> 11) as f64 / ((1u64 << 53) as f64)
    }
}

/// Node within a streaming random Half-Space Tree.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct HstNode {
    pub split_point: f64,
    pub depth: usize,
    pub mass_reference: f64,
    pub mass_latest: f64,
    pub left_child: Option<usize>,
    pub right_child: Option<usize>,
}

/// Single Half-Space Tree for non-parametric density scoring.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct HalfSpaceTree {
    nodes: Vec<HstNode>,
    pub max_depth: usize,
    root: usize,
}

impl HalfSpaceTree {
    fn build(max_depth: usize, min_val: f64, max_val: f64, prng: &mut SplitPrng) -> Self {
        let mut nodes = Vec::new();
        let root = Self::build_recursive(&mut nodes, 0, max_depth, min_val, max_val, prng);
        Self {
            nodes,
            max_depth,
            root,
        }
    }

    fn build_recursive(
        nodes: &mut Vec<HstNode>,
        depth: usize,
        max_depth: usize,
        min_val: f64,
        max_val: f64,
        prng: &mut SplitPrng,
    ) -> usize {
        let node_idx = nodes.len();
        let split_point = min_val + prng.next_f64() * (max_val - min_val);

        nodes.push(HstNode {
            split_point,
            depth,
            mass_reference: 0.0,
            mass_latest: 0.0,
            left_child: None,
            right_child: None,
        });

        if depth < max_depth {
            let left =
                Self::build_recursive(nodes, depth + 1, max_depth, min_val, split_point, prng);
            let right =
                Self::build_recursive(nodes, depth + 1, max_depth, split_point, max_val, prng);
            nodes[node_idx].left_child = Some(left);
            nodes[node_idx].right_child = Some(right);
        }

        node_idx
    }

    fn score_and_update(&mut self, value: f64) -> f64 {
        let mut curr = self.root;
        let mut score = 0.0;

        while curr < self.nodes.len() {
            let node = &mut self.nodes[curr];
            node.mass_latest += 1.0;
            score += node.mass_reference * (1u64 << node.depth) as f64;

            if node.left_child.is_none() && node.right_child.is_none() {
                break;
            }

            if value <= node.split_point {
                if let Some(left) = node.left_child {
                    curr = left;
                } else {
                    break;
                }
            } else if let Some(right) = node.right_child {
                curr = right;
            } else {
                break;
            }
        }
        score
    }

    fn transfer_mass(&mut self) {
        for node in &mut self.nodes {
            node.mass_reference = node.mass_latest;
            node.mass_latest = 0.0;
        }
    }
}

/// Ensemble of streaming Half-Space Trees for streaming non-parametric outlier detection.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct HalfSpaceTreeEnsemble {
    trees: Vec<HalfSpaceTree>,
    pub window_size: usize,
    pub sample_count: usize,
    pub threshold: f64,
    pub min_val: f64,
    pub max_val: f64,
    max_theoretical_score: f64,
}

impl HalfSpaceTreeEnsemble {
    /// Creates a new HalfSpaceTree ensemble.
    pub fn new(
        num_trees: usize,
        max_depth: usize,
        window_size: usize,
        min_val: f64,
        max_val: f64,
    ) -> Self {
        let num_trees = num_trees.clamp(1, 128);
        let max_depth = max_depth.clamp(2, 14);
        let mut prng = SplitPrng::new(0x2718_2818_3141_5926);
        let mut trees = Vec::with_capacity(num_trees);

        for _ in 0..num_trees {
            trees.push(HalfSpaceTree::build(max_depth, min_val, max_val, &mut prng));
        }

        let max_theoretical_score =
            (window_size as f64) * ((1u64 << (max_depth + 1)) as f64) * (num_trees as f64);

        Self {
            trees,
            window_size: window_size.max(10),
            sample_count: 0,
            threshold: 0.65,
            min_val,
            max_val,
            max_theoretical_score,
        }
    }

    /// Sets custom anomaly score threshold in [0.0, 1.0].
    pub fn with_threshold(mut self, threshold: f64) -> Self {
        self.threshold = threshold.clamp(0.0, 1.0);
        self
    }

    /// Observes a scalar point and returns anomaly evaluation.
    #[allow(clippy::manual_is_multiple_of)] // is_multiple_of needs Rust > 1.85 (MSRV)
    pub fn observe(&mut self, value: f64) -> AnomalyResult {
        let clamped = value.clamp(self.min_val, self.max_val);
        self.sample_count += 1;

        let mut total_score = 0.0;
        for tree in &mut self.trees {
            total_score += tree.score_and_update(clamped);
        }

        if self.sample_count % self.window_size == 0 {
            for tree in &mut self.trees {
                tree.transfer_mass();
            }
        }

        let normalized_density = if self.max_theoretical_score > 0.0 {
            (total_score / self.max_theoretical_score).clamp(0.0, 1.0)
        } else {
            0.5
        };

        // The reference mass profile is only transferred once the first window completes (after the
        // `window_size`-th sample was scored), so scores up to and including that sample compare
        // against an empty profile and carry no information: report them as neutral (0.0).
        let reference_ready = self.sample_count > self.window_size;
        let anomaly_score = if reference_ready {
            (1.0 - normalized_density).clamp(0.0, 1.0)
        } else {
            0.0
        };
        let is_anomaly = reference_ready && anomaly_score >= self.threshold;
        let confidence = (self.sample_count as f64 / self.window_size as f64).min(1.0);

        AnomalyResult::new(is_anomaly, anomaly_score, self.threshold).with_confidence(confidence)
    }
}

/// Two-sided Cumulative Sum (CUSUM) detector for subtle, persistent regime shifts.
///
/// Detects persistent baseline changes that isolated Z-Score checks miss.
/// Tracks $S_t^+ = \max(0, S_{t-1}^+ + (x_t - \mu) - k)$ and
/// $S_t^- = \max(0, S_{t-1}^- - (x_t - \mu) - k)$.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CusumChangePointDetector {
    /// Baseline target mean.
    pub target_mean: f64,
    /// Baseline target standard deviation.
    pub target_std: f64,
    /// Slack allowance parameter $k$ (drift margin).
    pub slack_k: f64,
    /// Decision threshold $h$ for triggering change-point alarm.
    pub threshold_h: f64,
    /// Accumulated positive cumulative sum $S_t^+$.
    pub pos_sum: f64,
    /// Accumulated negative cumulative sum $S_t^-$.
    pub neg_sum: f64,
    /// Whether detector is in adaptive warmup mode.
    pub adaptive: bool,
    /// Internal statistical tracker for adaptive calibration.
    pub tracker: WelfordTracker,
    /// Number of observations required to calibrate adaptive baseline.
    pub warmup_samples: usize,
    /// Automatically reset cumulative sums upon triggering an alarm.
    pub auto_reset: bool,
}

impl CusumChangePointDetector {
    /// Constructs a static-target CUSUM detector with explicit parameters.
    pub fn new(target_mean: f64, target_std: f64, slack_k: f64, threshold_h: f64) -> Self {
        Self {
            target_mean,
            target_std: target_std.max(1e-6),
            slack_k: slack_k.max(0.0),
            threshold_h: threshold_h.max(0.01),
            pos_sum: 0.0,
            neg_sum: 0.0,
            adaptive: false,
            tracker: WelfordTracker::new(),
            warmup_samples: 30,
            auto_reset: true,
        }
    }

    /// Constructs an adaptive CUSUM detector that learns mean and variance during warmup.
    pub fn adaptive(
        warmup_samples: usize,
        slack_sigma_ratio: f64,
        threshold_sigma_ratio: f64,
    ) -> Self {
        let slack = slack_sigma_ratio.max(0.1);
        let threshold = threshold_sigma_ratio.max(1.0);
        Self {
            target_mean: 0.0,
            target_std: 1.0,
            slack_k: slack,
            threshold_h: threshold,
            pos_sum: 0.0,
            neg_sum: 0.0,
            adaptive: true,
            tracker: WelfordTracker::new(),
            warmup_samples: warmup_samples.max(10),
            auto_reset: true,
        }
    }

    /// Controls automatic accumulator reset when an alarm triggers.
    pub fn with_auto_reset(mut self, auto_reset: bool) -> Self {
        self.auto_reset = auto_reset;
        self
    }

    /// Observes a new value and computes CUSUM change-point score.
    pub fn observe(&mut self, value: f64) -> AnomalyResult {
        if self.adaptive {
            self.tracker.update(value);
            if self.tracker.count() < self.warmup_samples as u64 {
                return AnomalyResult::new(false, 0.0, self.threshold_h)
                    .with_expected(self.tracker.mean())
                    .with_confidence(self.tracker.count() as f64 / self.warmup_samples as f64);
            }

            self.target_mean = self.tracker.mean();
            self.target_std = self.tracker.std_dev().max(1e-6);
        }

        let standardized = (value - self.target_mean) / self.target_std;
        let k = self.slack_k;

        self.pos_sum = (self.pos_sum + standardized - k).max(0.0);
        self.neg_sum = (self.neg_sum - standardized - k).max(0.0);

        let max_sum = self.pos_sum.max(self.neg_sum);
        let is_anomaly = max_sum >= self.threshold_h;

        let details = if is_anomaly {
            if self.pos_sum >= self.threshold_h {
                Some(format!(
                    "CUSUM upward mean shift: S+={:.3} >= h={:.3}",
                    self.pos_sum, self.threshold_h
                ))
            } else {
                Some(format!(
                    "CUSUM downward mean shift: S-={:.3} >= h={:.3}",
                    self.neg_sum, self.threshold_h
                ))
            }
        } else {
            None
        };

        let result = AnomalyResult::new(is_anomaly, max_sum, self.threshold_h)
            .with_expected(self.target_mean)
            .with_confidence(1.0);

        let result = match details {
            Some(msg) => result.with_details(msg),
            None => result,
        };

        if is_anomaly && self.auto_reset {
            self.reset();
        }

        result
    }

    /// Resets positive and negative cumulative sums to 0.0.
    pub fn reset(&mut self) {
        self.pos_sum = 0.0;
        self.neg_sum = 0.0;
    }

    /// Returns the current positive cumulative sum $S_t^+$.
    pub fn pos_sum(&self) -> f64 {
        self.pos_sum
    }

    /// Returns the current negative cumulative sum $S_t^-$.
    pub fn neg_sum(&self) -> f64 {
        self.neg_sum
    }
}

/// Helper function to calculate the median of a slice of floats.
fn calculate_median(values: &[f64]) -> f64 {
    if values.is_empty() {
        return 0.0;
    }
    let mut sorted = values.to_vec();
    sorted.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
    let len = sorted.len();
    if len % 2 == 1 {
        sorted[len / 2]
    } else {
        (sorted[len / 2 - 1] + sorted[len / 2]) * 0.5
    }
}

/// Robust Outlier Detector based on Moving Median and Median Absolute Deviation (MAD).
///
/// Implements the Boris Iglewicz & David Hoaglin modified Z-Score:
/// $\text{Score} = \frac{0.6745 \cdot |x - \tilde{x}|}{\text{MAD}}$
///
/// Completely immune to mean and variance corruption caused by massive isolated spikes.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct MedianAbsoluteDeviationDetector {
    /// Size of the moving window.
    pub window_size: usize,
    /// Threshold for the modified Z-score (typically 3.0 to 3.5).
    pub threshold_modified_z: f64,
    /// Ring buffer storing historical values.
    window: VecDeque<f64>,
}

impl MedianAbsoluteDeviationDetector {
    /// Creates a new MAD detector with a sliding window.
    pub fn new(window_size: usize, threshold_modified_z: f64) -> Self {
        Self {
            window_size: window_size.max(5),
            threshold_modified_z: threshold_modified_z.max(0.5),
            window: VecDeque::with_capacity(window_size.max(5)),
        }
    }

    /// Current number of values in the moving window.
    pub fn window_len(&self) -> usize {
        self.window.len()
    }

    /// Computes the median of the current window.
    pub fn current_median(&self) -> Option<f64> {
        if self.window.is_empty() {
            None
        } else {
            let slice: Vec<f64> = self.window.iter().copied().collect();
            Some(calculate_median(&slice))
        }
    }

    /// Computes the Median Absolute Deviation (MAD) of the current window.
    pub fn current_mad(&self) -> Option<f64> {
        if self.window.is_empty() {
            return None;
        }
        let slice: Vec<f64> = self.window.iter().copied().collect();
        let median = calculate_median(&slice);
        let deviations: Vec<f64> = slice.iter().map(|&x| (x - median).abs()).collect();
        Some(calculate_median(&deviations))
    }

    /// Observes a new value, updates the sliding window, and scores the observation.
    pub fn observe(&mut self, value: f64) -> AnomalyResult {
        let is_warming_up = self.window.len() < (self.window_size / 2).max(3);

        let (score, median_val, is_anomaly) = if is_warming_up {
            (0.0, value, false)
        } else {
            let slice: Vec<f64> = self.window.iter().copied().collect();
            let median = calculate_median(&slice);
            let deviations: Vec<f64> = slice.iter().map(|&x| (x - median).abs()).collect();
            let mad = calculate_median(&deviations);

            let score = if mad > 1e-9 {
                0.6745 * (value - median).abs() / mad
            } else {
                let diff = (value - median).abs();
                if diff < 1e-9 {
                    0.0
                } else {
                    let mean_dev = deviations.iter().sum::<f64>() / deviations.len() as f64;
                    if mean_dev > 1e-9 {
                        0.6745 * diff / mean_dev
                    } else {
                        999.0
                    }
                }
            };

            let is_anomaly = score > self.threshold_modified_z;
            (score, median, is_anomaly)
        };

        // Update the sliding window
        self.window.push_back(value);
        if self.window.len() > self.window_size {
            self.window.pop_front();
        }

        let confidence = (self.window.len() as f64 / self.window_size as f64).min(1.0);

        AnomalyResult::new(is_anomaly, score, self.threshold_modified_z)
            .with_expected(median_val)
            .with_confidence(confidence)
    }

    /// Clears all historical window observations.
    pub fn reset(&mut self) {
        self.window.clear();
    }
}

/// Seasonal Decomposition and Residual Anomaly Detector for periodic time series.
///
/// Removes the recurring periodic baseline $S_{t \pmod P}$ before evaluating residuals,
/// enabling accurate outlier detection on signals with daily, weekly, or cyclical patterns.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SeasonalResidualDetector {
    /// Number of discrete time steps in a full period cycle.
    pub period: usize,
    /// Dynamic baseline profile per phase bucket $p \in [0, P)$.
    pub seasonal_profile: Vec<f64>,
    /// Sample counts per phase bucket.
    pub bucket_counts: Vec<u64>,
    /// Adaptation rate $\alpha$ for updating the seasonal profile.
    pub alpha: f64,
    /// Variance and mean tracker for residual errors.
    pub residual_tracker: WelfordTracker,
    /// Anomaly threshold on residual Z-Score.
    pub threshold: f64,
    /// Current sequence counter.
    pub current_step: usize,
    /// Most recent residual value.
    pub last_residual: Option<f64>,
}

impl SeasonalResidualDetector {
    /// Creates a new seasonal residual detector for a given cycle period.
    pub fn new(period: usize, threshold: f64) -> Self {
        let period = period.max(2);
        Self {
            period,
            seasonal_profile: vec![0.0; period],
            bucket_counts: vec![0; period],
            alpha: 0.15,
            residual_tracker: WelfordTracker::new(),
            threshold: threshold.max(0.5),
            current_step: 0,
            last_residual: None,
        }
    }

    /// Sets the adaptation smoothing rate for the seasonal baseline.
    pub fn with_learning_rate(mut self, alpha: f64) -> Self {
        self.alpha = alpha.clamp(0.001, 1.0);
        self
    }

    /// Inspects the learned seasonal profile vector.
    pub fn seasonal_profile(&self) -> &[f64] {
        &self.seasonal_profile
    }

    /// Returns the last computed residual.
    pub fn last_residual(&self) -> Option<f64> {
        self.last_residual
    }

    /// Cycle length period.
    pub fn period(&self) -> usize {
        self.period
    }

    /// Ingests a new periodic value and scores the residual.
    pub fn observe(&mut self, value: f64) -> AnomalyResult {
        let bucket = self.current_step % self.period;
        let count = self.bucket_counts[bucket];
        let expected = self.seasonal_profile[bucket];

        let residual = value - expected;
        self.last_residual = Some(residual);

        // Update baseline profile: running mean during first cycle, then smoothed exponential
        if count == 0 {
            self.seasonal_profile[bucket] = value;
        } else {
            self.seasonal_profile[bucket] = (1.0 - self.alpha) * expected + self.alpha * value;
        }
        self.bucket_counts[bucket] += 1;
        self.current_step += 1;

        // Warmup: wait for at least 2 full cycles before triggering anomalies
        let warmup_needed = self.period * 2;
        if self.current_step < warmup_needed {
            self.residual_tracker.update(residual);
            let confidence = self.current_step as f64 / warmup_needed as f64;
            return AnomalyResult::new(false, 0.0, self.threshold)
                .with_expected(expected)
                .with_confidence(confidence);
        }

        let z_score = self.residual_tracker.z_score(residual).abs();
        self.residual_tracker.update(residual);

        let is_anomaly = z_score > self.threshold;

        AnomalyResult::new(is_anomaly, z_score, self.threshold)
            .with_expected(expected)
            .with_confidence(1.0)
            .with_details(format!(
                "Residual: {:.3}, Z-score: {:.3}",
                residual, z_score
            ))
    }
}

/// Evaluation result for multi-dimensional anomaly detection with dimensional attribution.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct MultivariateAnomalyResult {
    /// True if composite anomaly score exceeds the threshold.
    pub is_anomaly: bool,
    /// Root-mean-square normalized Mahalanobis distance.
    pub composite_score: f64,
    /// Anomaly decision boundary.
    pub threshold: f64,
    /// Normalized contribution percentage per dimension (sums to 1.0).
    pub dimension_contributions: Vec<f64>,
    /// Index of the primary dimension driving the anomaly.
    pub top_contributor: usize,
    /// Individual standard Z-Scores per dimension.
    pub dimension_z_scores: Vec<f64>,
}

/// Multivariate streaming anomaly detector with diagonal Mahalanobis distance and root-cause attribution.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct MultivariateAnomalyScorer {
    /// Number of dimensions in the stream vector.
    pub dimension: usize,
    /// Independent statistical tracker per dimension.
    pub trackers: Vec<WelfordTracker>,
    /// Composite distance threshold.
    pub threshold: f64,
    /// Minimum samples required for convergence.
    pub min_samples: usize,
    /// Total ingested vector samples.
    pub sample_count: usize,
}

impl MultivariateAnomalyScorer {
    /// Creates a new multivariate anomaly detector for points of length `dimension`.
    pub fn new(dimension: usize, threshold: f64) -> Self {
        let dimension = dimension.max(1);
        let mut trackers = Vec::with_capacity(dimension);
        for _ in 0..dimension {
            trackers.push(WelfordTracker::new());
        }

        Self {
            dimension,
            trackers,
            threshold: threshold.max(0.5),
            min_samples: 15,
            sample_count: 0,
        }
    }

    /// Dimensionality of the monitored vector stream.
    pub fn dimension(&self) -> usize {
        self.dimension
    }

    /// Ingests a multi-dimensional point and computes distance and dimension attribution.
    pub fn observe(&mut self, point: &[f64]) -> MultivariateAnomalyResult {
        assert_eq!(
            point.len(),
            self.dimension,
            "Input point dimension mismatch: expected {}, got {}",
            self.dimension,
            point.len()
        );

        self.sample_count += 1;

        let mut z_scores = Vec::with_capacity(self.dimension);
        let mut squared_deviations = Vec::with_capacity(self.dimension);
        let mut total_sq_dist = 0.0;

        for (i, &val) in point.iter().enumerate() {
            let z = self.trackers[i].z_score(val);
            let sq = z * z;
            z_scores.push(z);
            squared_deviations.push(sq);
            total_sq_dist += sq;
            self.trackers[i].update(val);
        }

        let composite_score = (total_sq_dist / self.dimension as f64).sqrt();

        let mut contributions = Vec::with_capacity(self.dimension);
        let mut top_contributor = 0;
        let mut max_sq = -1.0;

        for (i, &sq) in squared_deviations.iter().enumerate() {
            let c = if total_sq_dist > 1e-9 {
                sq / total_sq_dist
            } else {
                1.0 / self.dimension as f64
            };
            contributions.push(c);

            if sq > max_sq {
                max_sq = sq;
                top_contributor = i;
            }
        }

        let is_anomaly = self.sample_count >= self.min_samples && composite_score > self.threshold;

        MultivariateAnomalyResult {
            is_anomaly,
            composite_score,
            threshold: self.threshold,
            dimension_contributions: contributions,
            top_contributor,
            dimension_z_scores: z_scores,
        }
    }

    /// Returns the current running mean vector across all dimensions.
    pub fn means(&self) -> Vec<f64> {
        self.trackers.iter().map(|t| t.mean()).collect()
    }

    /// Returns the current running standard deviation vector across all dimensions.
    pub fn std_devs(&self) -> Vec<f64> {
        self.trackers.iter().map(|t| t.std_dev()).collect()
    }
}

/// Ensemble Anomaly Detector combining parametric, robust, change-point, and non-parametric algorithms.
///
/// Leverages consensus voting across five specialized detectors:
/// 1. Welford online Z-Score (standard Gaussian)
/// 2. EWMA moving drift tracker (trend/volatility shifts)
/// 3. Half-Space Tree ensemble (non-parametric isolation)
/// 4. CUSUM two-sided change point detector (cumulative persistent shifts)
/// 5. Median Absolute Deviation detector (outlier-immune robust stats)
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct EnsembleAnomalyDetector {
    /// Parametric Gaussian tracker.
    pub welford: WelfordTracker,
    /// Dynamic non-stationary baseline tracker.
    pub ewma: EwmaDetector,
    /// Random Half-Space Tree density ensemble.
    pub hst: HalfSpaceTreeEnsemble,
    /// Change-point regime detector.
    pub cusum: CusumChangePointDetector,
    /// Robust moving median and MAD detector.
    pub mad: MedianAbsoluteDeviationDetector,
    /// Z-score threshold for Welford evaluation.
    pub welford_threshold: f64,
    /// Minimum votes required to declare an ensemble anomaly.
    pub voting_threshold: usize,
    /// Total samples observed.
    pub sample_count: usize,
}

impl EnsembleAnomalyDetector {
    /// Constructs a multi-algorithm ensemble detector.
    pub fn new(
        welford_threshold: f64,
        ewma_alpha: f64,
        ewma_threshold: f64,
        voting_threshold: usize,
    ) -> Self {
        Self {
            welford: WelfordTracker::new(),
            ewma: EwmaDetector::new(ewma_alpha, ewma_threshold),
            hst: HalfSpaceTreeEnsemble::new(10, 6, 40, -1000.0, 1000.0),
            cusum: CusumChangePointDetector::adaptive(25, 0.5, 4.0),
            mad: MedianAbsoluteDeviationDetector::new(25, 3.5),
            welford_threshold: welford_threshold.max(1.0),
            voting_threshold: voting_threshold.clamp(1, 5),
            sample_count: 0,
        }
    }

    /// Evaluates all constituent detectors and aggregates consensus votes.
    pub fn observe(&mut self, value: f64) -> AnomalyResult {
        self.sample_count += 1;

        // 1. Welford Z-Score
        let welford_z = self.welford.z_score(value).abs();
        let welford_vote = self.welford.count() >= 15 && welford_z > self.welford_threshold;
        self.welford.update(value);

        // 2. EWMA
        let ewma_res = self.ewma.observe(value);
        let ewma_vote = ewma_res.is_anomaly;

        // 3. Half-Space Tree Ensemble
        let hst_res = self.hst.observe(value);
        let hst_vote = hst_res.is_anomaly;

        // 4. CUSUM Change Point
        let cusum_res = self.cusum.observe(value);
        let cusum_vote = cusum_res.is_anomaly;

        // 5. MAD Robust Outlier
        let mad_res = self.mad.observe(value);
        let mad_vote = mad_res.is_anomaly;

        let votes = welford_vote as usize
            + ewma_vote as usize
            + hst_vote as usize
            + cusum_vote as usize
            + mad_vote as usize;

        let is_anomaly = votes >= self.voting_threshold;

        let composite_score = (welford_z / self.welford_threshold
            + ewma_res.score / ewma_res.threshold
            + hst_res.score / hst_res.threshold
            + cusum_res.score / cusum_res.threshold
            + mad_res.score / mad_res.threshold)
            / 5.0;

        let details = format!(
            "Votes: {}/5 [Welford: {}, EWMA: {}, HST: {}, CUSUM: {}, MAD: {}]",
            votes, welford_vote, ewma_vote, hst_vote, cusum_vote, mad_vote
        );

        AnomalyResult::new(is_anomaly, composite_score, 1.0)
            .with_expected(self.welford.mean())
            .with_confidence((self.sample_count as f64 / 30.0).min(1.0))
            .with_details(details)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_welford_tracker_basic_stats() {
        let mut tracker = WelfordTracker::new();
        for &x in &[1.0, 2.0, 3.0, 4.0, 5.0] {
            tracker.update(x);
        }

        assert_eq!(tracker.count(), 5);
        assert!((tracker.mean() - 3.0).abs() < 1e-6);
        assert!((tracker.variance() - 2.5).abs() < 1e-6);
        assert!((tracker.std_dev() - 2.5_f64.sqrt()).abs() < 1e-6);
    }

    #[test]
    fn test_welford_tracker_z_score() {
        let mut tracker = WelfordTracker::new();
        for &x in &[10.0, 10.0, 10.0, 10.0, 10.0, 10.0] {
            tracker.update(x);
        }
        assert_eq!(tracker.z_score(10.0), 0.0);

        tracker.update(12.0);
        tracker.update(8.0);
        let z_extreme = tracker.z_score(100.0);
        assert!(z_extreme > 5.0);
    }

    #[test]
    fn test_ewma_detector_nominal_stream() {
        let mut ewma = EwmaDetector::new(0.2, 3.0).with_min_samples(10);
        for _ in 0..20 {
            let res = ewma.observe(50.0);
            assert!(!res.is_anomaly);
        }
        assert!((ewma.mean().unwrap() - 50.0).abs() < 1e-4);
    }

    #[test]
    fn test_ewma_detector_spike_detection() {
        let mut ewma = EwmaDetector::new(0.1, 3.0).with_min_samples(10);
        for _ in 0..20 {
            ewma.observe(100.0);
        }

        // Add slight variance
        ewma.observe(101.0);
        ewma.observe(99.0);
        ewma.observe(100.5);

        let spike_res = ewma.observe(300.0);
        assert!(spike_res.is_anomaly);
        assert!(spike_res.score > 3.0);
    }

    #[test]
    fn test_half_space_tree_ensemble_initialization_and_anomaly() {
        let mut ensemble = HalfSpaceTreeEnsemble::new(12, 6, 30, 0.0, 100.0).with_threshold(0.60);

        for _ in 0..60 {
            ensemble.observe(50.0);
        }

        let res = ensemble.observe(99.0);
        assert!(res.score >= 0.0 && res.score <= 1.0);
    }

    #[test]
    fn test_half_space_tree_ensemble_normal_mass() {
        let mut ensemble = HalfSpaceTreeEnsemble::new(8, 5, 20, -50.0, 50.0);
        for _ in 0..40 {
            let res = ensemble.observe(0.0);
            if ensemble.sample_count >= 20 {
                assert!(res.score < 0.85);
            }
        }
    }

    #[test]
    fn test_cusum_detector_upward_shift() {
        let mut cusum = CusumChangePointDetector::new(100.0, 2.0, 0.5, 4.0);

        for _ in 0..10 {
            let res = cusum.observe(100.0);
            assert!(!res.is_anomaly);
        }

        let mut triggered = false;
        for _ in 0..15 {
            let res = cusum.observe(108.0);
            if res.is_anomaly {
                triggered = true;
                break;
            }
        }
        assert!(
            triggered,
            "CUSUM should trigger on sustained upward mean shift"
        );
    }

    #[test]
    fn test_cusum_detector_downward_shift() {
        let mut cusum = CusumChangePointDetector::new(50.0, 2.0, 0.5, 4.0);

        for _ in 0..10 {
            cusum.observe(50.0);
        }

        let mut triggered = false;
        for _ in 0..15 {
            let res = cusum.observe(42.0);
            if res.is_anomaly {
                triggered = true;
                break;
            }
        }
        assert!(
            triggered,
            "CUSUM should trigger on sustained downward mean shift"
        );
    }

    #[test]
    fn test_cusum_detector_noise_tolerance() {
        let mut cusum = CusumChangePointDetector::new(0.0, 1.0, 0.8, 5.0);
        let alternating = [0.1, -0.1, 0.2, -0.2, 0.05, -0.05];

        for _ in 0..50 {
            for &val in &alternating {
                let res = cusum.observe(val);
                assert!(!res.is_anomaly);
            }
        }
    }

    #[test]
    fn test_mad_detector_resilient_to_extreme_outliers() {
        let mut mad = MedianAbsoluteDeviationDetector::new(20, 3.5);

        for _ in 0..15 {
            mad.observe(10.0);
            mad.observe(10.1);
            mad.observe(9.9);
        }

        assert!((mad.current_median().unwrap() - 10.0).abs() < 0.2);

        let outlier_res = mad.observe(1000.0);
        assert!(outlier_res.is_anomaly);
        assert!(outlier_res.score > 10.0);

        // Immediate next nominal point must NOT be flagged as anomaly
        let nominal_res = mad.observe(10.05);
        assert!(!nominal_res.is_anomaly);
    }

    #[test]
    fn test_mad_detector_window_eviction() {
        let mut mad = MedianAbsoluteDeviationDetector::new(10, 3.0);
        for i in 0..30 {
            mad.observe(i as f64);
        }
        assert_eq!(mad.window_len(), 10);
    }

    #[test]
    fn test_seasonal_residual_detector_periodic_pattern() {
        let period = 4;
        let mut detector = SeasonalResidualDetector::new(period, 3.0);
        let pattern = [10.0, 50.0, 100.0, 20.0];

        // Train 4 full cycles
        for _ in 0..4 {
            for &val in &pattern {
                detector.observe(val);
            }
        }

        // Nominal next cycle
        for &val in &pattern {
            let res = detector.observe(val);
            assert!(!res.is_anomaly);
        }

        // Anomaly: value of 500.0 at phase 0 where ~10.0 is expected
        let anomaly_res = detector.observe(500.0);
        assert!(anomaly_res.is_anomaly);
        assert!(anomaly_res.score > 3.0);
    }

    #[test]
    fn test_multivariate_anomaly_scorer_attribution() {
        let mut scorer = MultivariateAnomalyScorer::new(3, 3.0);

        for _ in 0..30 {
            scorer.observe(&[10.0, 20.0, 30.0]);
            scorer.observe(&[10.5, 19.5, 30.2]);
            scorer.observe(&[9.5, 20.5, 29.8]);
        }

        // Introduce spike exclusively on dimension index 1
        let anomaly_res = scorer.observe(&[10.0, 180.0, 30.0]);
        assert!(anomaly_res.is_anomaly);
        assert_eq!(anomaly_res.top_contributor, 1);
        assert!(anomaly_res.dimension_contributions[1] > 0.85);
    }

    #[test]
    fn test_ensemble_anomaly_detector_voting() {
        let mut ensemble = EnsembleAnomalyDetector::new(3.0, 0.2, 3.0, 2);

        for _ in 0..35 {
            ensemble.observe(25.0);
            ensemble.observe(25.5);
            ensemble.observe(24.5);
        }

        let normal_res = ensemble.observe(25.1);
        assert!(!normal_res.is_anomaly);

        let spike_res = ensemble.observe(500.0);
        assert!(spike_res.is_anomaly);
        assert!(spike_res.details.is_some());
    }
}
