//! Industrial-grade Resource Autoscaler for Distributed Stream Processing Topologies.
//!
//! Provides topological target rate propagation through stream DAGs, Key-Group parallelism
//! alignment, seasonal/trend traffic spike prediction via linear regression, anti-flapping
//! oscillation detection, and rebalance state-migration cost vs. latency benefit estimation.

use serde::{Deserialize, Serialize};
use std::collections::{HashMap, VecDeque};

/// Configuration parameters governing autoscaling decisions and thresholds.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AutoscalerConfig {
    /// Target CPU / subtask utilization fraction (e.g., 0.70 for 70%).
    pub target_utilization: f64,
    /// Upper utilization threshold that triggers scaling up (e.g., 0.85).
    pub scale_up_threshold: f64,
    /// Lower utilization threshold that triggers scaling down (e.g., 0.35).
    pub scale_down_threshold: f64,
    /// Absolute minimum parallelism allowed for any vertex.
    pub min_parallelism: u32,
    /// Absolute maximum parallelism allowed (also used for Key-Group partitioning).
    pub max_parallelism: u32,
    /// Mandatory stabilization cooldown between consecutive scale actions (seconds).
    pub cooldown_secs: u64,
    /// Time window over which accumulated upstream backlog should be drained (seconds).
    pub backlog_drain_time_secs: f64,
    /// Fixed downtime overhead required to pause, snapshot, and reschedule a task (seconds).
    pub rebalance_overhead_secs: f64,
    /// State transfer network bandwidth allocated per node (bytes per second).
    pub network_bandwidth_bytes_per_sec: f64,
    /// Time window for tracking scale flips to detect flapping (seconds).
    pub flapping_window_secs: u64,
    /// Number of alternating scale direction flips within the window considered flapping.
    pub flapping_threshold_flips: usize,
    /// Whether parallelism decisions must align to exact divisors of max_parallelism.
    pub key_group_alignment_enabled: bool,
    /// Lookahead horizon for linear regression traffic spike prediction (seconds).
    pub prediction_horizon_secs: f64,
    /// Minimum benefit-to-cost ratio required to execute a stateful rebalance.
    pub cost_benefit_ratio_threshold: f64,
    /// Ring buffer sample capacity for tracking metric history per vertex.
    pub history_sample_capacity: usize,
}

impl Default for AutoscalerConfig {
    fn default() -> Self {
        Self {
            target_utilization: 0.70,
            scale_up_threshold: 0.85,
            scale_down_threshold: 0.35,
            min_parallelism: 1,
            max_parallelism: 128,
            cooldown_secs: 60,
            backlog_drain_time_secs: 30.0,
            rebalance_overhead_secs: 5.0,
            network_bandwidth_bytes_per_sec: 125_000_000.0, // 1 Gbps (125 MB/s)
            flapping_window_secs: 300,
            flapping_threshold_flips: 3,
            key_group_alignment_enabled: true,
            prediction_horizon_secs: 60.0,
            cost_benefit_ratio_threshold: 1.0,
            history_sample_capacity: 60,
        }
    }
}

/// Instantaneous operational metrics collected from a stream processing vertex.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VertexMetricsSample {
    /// Unique identifier of the vertex / operator within the job topology.
    pub vertex_id: String,
    /// Current number of active parallel subtasks.
    pub current_parallelism: u32,
    /// Total incoming record rate across all subtasks (records/second).
    pub input_rate: f64,
    /// Total outgoing record rate emitted to downstream channels (records/second).
    pub output_rate: f64,
    /// Current maximum observed processing capacity (records/second).
    pub processing_rate: f64,
    /// Ratio of active compute time spent processing records (0.0 to 1.0).
    pub busy_time_ratio: f64,
    /// Unprocessed records waiting in upstream operator or network buffers.
    pub backlog_size: u64,
    /// Epoch timestamp of this sample collection (seconds).
    pub timestamp_secs: u64,
    /// Total managed operator state size held in checkpoints (bytes).
    pub state_size_bytes: u64,
}

impl VertexMetricsSample {
    /// Creates a new metrics sample for a stream operator vertex.
    #[allow(clippy::too_many_arguments)] // flat constructor mirroring the sample's fields
    pub fn new(
        vertex_id: impl Into<String>,
        current_parallelism: u32,
        input_rate: f64,
        output_rate: f64,
        processing_rate: f64,
        busy_time_ratio: f64,
        backlog_size: u64,
        timestamp_secs: u64,
        state_size_bytes: u64,
    ) -> Self {
        Self {
            vertex_id: vertex_id.into(),
            current_parallelism,
            input_rate,
            output_rate,
            processing_rate,
            busy_time_ratio,
            backlog_size,
            timestamp_secs,
            state_size_bytes,
        }
    }

    /// Computes the empirical selectivity factor of this operator (output_rate / input_rate).
    pub fn selectivity(&self) -> f64 {
        if self.input_rate > 1e-6 {
            (self.output_rate / self.input_rate).max(0.0)
        } else {
            1.0
        }
    }
}

/// Action to be taken on an operator's execution parallelism.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ScalingAction {
    /// Maintain current execution resources.
    NoOp,
    /// Increase execution parallelism from `from` to `to`.
    ScaleUp { from: u32, to: u32 },
    /// Decrease execution parallelism from `from` to `to`.
    ScaleDown { from: u32, to: u32 },
}

impl ScalingAction {
    /// Checks whether this action changes parallelism.
    pub fn is_noop(&self) -> bool {
        matches!(self, ScalingAction::NoOp)
    }

    /// Returns the target parallelism implied by the action, falling back to current.
    pub fn target_parallelism(&self, current: u32) -> u32 {
        match *self {
            ScalingAction::NoOp => current,
            ScalingAction::ScaleUp { to, .. } => to,
            ScalingAction::ScaleDown { to, .. } => to,
        }
    }
}

/// Detailed recommendation and rationale produced by the autoscaler.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ScalingDecision {
    /// Vertex identifier for which this decision applies.
    pub vertex_id: String,
    /// Concrete scaling action to be performed.
    pub action: ScalingAction,
    /// Resulting recommended parallelism.
    pub target_parallelism: u32,
    /// Evaluated processing demand rate including upstream backlog catch-up (records/sec).
    pub estimated_target_rate: f64,
    /// Descriptive operational justification for this decision.
    pub reason: String,
    /// Confidence metric of the recommendation (0.0 to 1.0).
    pub confidence_score: f64,
}

/// Directed edge representing dataflow between vertices in a streaming job DAG.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct DagTopologyEdge {
    /// Upstream source vertex identifier.
    pub source: String,
    /// Downstream target vertex identifier.
    pub target: String,
}

impl DagTopologyEdge {
    /// Constructs a directed topological dependency edge.
    pub fn new(source: impl Into<String>, target: impl Into<String>) -> Self {
        Self {
            source: source.into(),
            target: target.into(),
        }
    }
}

/// Aligns a desired parallelism to an exact integer divisor of `max_parallelism`.
///
/// In distributed stateful streaming (e.g. Apache Flink Key-Group model), key space is partitioned
/// into a fixed number of Key-Groups (`max_parallelism`). To guarantee completely uniform
/// assignment of key-groups to parallel subtasks without severe hash skew, the execution
/// parallelism must divide `max_parallelism` evenly.
#[allow(clippy::manual_is_multiple_of)] // MSRV 1.85: `is_multiple_of` is unavailable
pub fn align_to_key_group_divisor(desired: u32, max_parallelism: u32, min_parallelism: u32) -> u32 {
    let clamped_min = min_parallelism.max(1);
    let clamped_max = max_parallelism.max(clamped_min);

    // Compute all valid integer divisors of max_parallelism within [clamped_min, clamped_max]
    let mut valid_divisors: Vec<u32> = (1..=clamped_max)
        .filter(|&d| clamped_max % d == 0 && d >= clamped_min && d <= clamped_max)
        .collect();

    if valid_divisors.is_empty() {
        return desired.clamp(clamped_min, clamped_max);
    }

    valid_divisors.sort_unstable();

    // Select the divisor closest to the desired parallelism.
    // If equidistant, prefer the higher divisor to provide capacity headroom under load.
    let mut best_divisor = valid_divisors[0];
    let mut min_diff = (best_divisor as i64 - desired as i64).abs();

    for &divisor in &valid_divisors {
        let diff = (divisor as i64 - desired as i64).abs();
        if diff < min_diff || (diff == min_diff && divisor >= desired) {
            min_diff = diff;
            best_divisor = divisor;
        }
    }

    best_divisor
}

/// Propagates target data rates across a streaming DAG using topological order.
///
/// Computes operator selectivity ($\text{output\_rate} / \text{input\_rate}$) and determines
/// processing demand from sources to sinks. When upstream operators suffer backlog, catch-up
/// processing requirements are calculated and amplified/dampened by selectivity downstream.
pub fn propagate_target_rates(
    samples: &HashMap<String, VertexMetricsSample>,
    edges: &[DagTopologyEdge],
    backlog_drain_time_secs: f64,
) -> HashMap<String, f64> {
    let mut in_degrees: HashMap<String, usize> = HashMap::new();
    let mut adj_list: HashMap<String, Vec<String>> = HashMap::new();

    for vertex_id in samples.keys() {
        in_degrees.insert(vertex_id.clone(), 0);
        adj_list.insert(vertex_id.clone(), Vec::new());
    }

    for edge in edges {
        if samples.contains_key(&edge.source) && samples.contains_key(&edge.target) {
            adj_list
                .entry(edge.source.clone())
                .or_default()
                .push(edge.target.clone());
            *in_degrees.entry(edge.target.clone()).or_insert(0) += 1;
        }
    }

    // Initialize BFS / Kahn queue with root source vertices (in-degree == 0)
    let mut queue: VecDeque<String> = VecDeque::new();
    for (vertex_id, &degree) in &in_degrees {
        if degree == 0 {
            queue.push_back(vertex_id.clone());
        }
    }

    let mut target_input_rates: HashMap<String, f64> = HashMap::new();
    let mut accumulated_inbound_rates: HashMap<String, f64> = HashMap::new();

    let drain_secs = backlog_drain_time_secs.max(1.0);

    while let Some(current_id) = queue.pop_front() {
        let sample = match samples.get(&current_id) {
            Some(s) => s,
            None => continue,
        };

        // Determine effective input rate arriving at this operator
        let effective_input_rate =
            if let Some(&inbound_rate) = accumulated_inbound_rates.get(&current_id) {
                inbound_rate.max(sample.input_rate)
            } else {
                sample.input_rate
            };

        // Catch-up demand: rate needed to clear local backlog within drain window
        let backlog_drain_rate = sample.backlog_size as f64 / drain_secs;
        let target_processing_rate = effective_input_rate + backlog_drain_rate;
        target_input_rates.insert(current_id.clone(), target_processing_rate);

        // Calculate downstream emission based on selectivity
        let selectivity = sample.selectivity();
        let target_output_rate = target_processing_rate * selectivity;

        if let Some(downstream_vertices) = adj_list.get(&current_id) {
            for next_id in downstream_vertices {
                *accumulated_inbound_rates
                    .entry(next_id.clone())
                    .or_insert(0.0) += target_output_rate;

                if let Some(deg) = in_degrees.get_mut(next_id) {
                    *deg = deg.saturating_sub(1);
                    if *deg == 0 {
                        queue.push_back(next_id.clone());
                    }
                }
            }
        }
    }

    // Fallback: populate any disconnected vertices or components not reached via topological roots
    for (vertex_id, sample) in samples {
        target_input_rates
            .entry(vertex_id.clone())
            .or_insert_with(|| {
                let backlog_drain_rate = sample.backlog_size as f64 / drain_secs;
                sample.input_rate + backlog_drain_rate
            });
    }

    target_input_rates
}

/// Recorded historical scaling action for oscillation and flapping detection.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ScalingRecord {
    /// Epoch timestamp when the action was executed.
    pub timestamp_secs: u64,
    /// Action that was performed.
    pub action: ScalingAction,
}

/// Individual time-series metric point for linear regression trend analysis.
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub struct MetricPoint {
    /// Epoch timestamp of sample.
    pub timestamp_secs: u64,
    /// Observed input rate.
    pub input_rate: f64,
    /// Observed busy time ratio.
    pub busy_time_ratio: f64,
}

/// Circular history window per vertex tracking past metrics and scaling decisions.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ScalingHistoryWindow {
    /// Capacity-bounded ring buffer of metric samples.
    pub metric_points: VecDeque<MetricPoint>,
    /// Capacity-bounded ring buffer of executed scaling decisions.
    pub action_history: VecDeque<ScalingRecord>,
    /// Timestamp of the last non-noop scale action.
    pub last_scale_timestamp_secs: u64,
}

impl ScalingHistoryWindow {
    /// Creates a new historical tracking window.
    pub fn new(capacity: usize) -> Self {
        Self {
            metric_points: VecDeque::with_capacity(capacity.max(10)),
            action_history: VecDeque::with_capacity(capacity.max(10)),
            last_scale_timestamp_secs: 0,
        }
    }

    /// Records a new metric observation.
    pub fn record_metric(&mut self, timestamp_secs: u64, input_rate: f64, busy_time_ratio: f64) {
        if self.metric_points.len() >= self.metric_points.capacity() {
            self.metric_points.pop_front();
        }
        self.metric_points.push_back(MetricPoint {
            timestamp_secs,
            input_rate,
            busy_time_ratio,
        });
    }

    /// Records an executed scaling action.
    pub fn record_action(&mut self, timestamp_secs: u64, action: ScalingAction) {
        if !action.is_noop() {
            self.last_scale_timestamp_secs = timestamp_secs;
        }
        if self.action_history.len() >= self.action_history.capacity() {
            self.action_history.pop_front();
        }
        self.action_history.push_back(ScalingRecord {
            timestamp_secs,
            action,
        });
    }

    /// Detects high-frequency oscillation (flapping) between ScaleUp and ScaleDown.
    pub fn detect_flapping(
        &self,
        current_time_secs: u64,
        window_secs: u64,
        threshold_flips: usize,
    ) -> bool {
        let cutoff = current_time_secs.saturating_sub(window_secs);
        let relevant_actions: Vec<&ScalingAction> = self
            .action_history
            .iter()
            .filter(|record| record.timestamp_secs >= cutoff && !record.action.is_noop())
            .map(|record| &record.action)
            .collect();

        if relevant_actions.len() < 2 {
            return false;
        }

        let mut flips = 0usize;
        for i in 1..relevant_actions.len() {
            let prev_is_up = matches!(relevant_actions[i - 1], ScalingAction::ScaleUp { .. });
            let curr_is_up = matches!(relevant_actions[i], ScalingAction::ScaleUp { .. });
            if prev_is_up != curr_is_up {
                flips += 1;
            }
        }

        flips >= threshold_flips
    }

    /// Performs ordinary least squares linear regression to predict metrics ahead of time.
    ///
    /// Returns `Some((predicted_input_rate, predicted_busy_ratio))` at `horizon_secs` in the future.
    pub fn predict_traffic_spike(
        &self,
        current_time_secs: u64,
        horizon_secs: f64,
    ) -> Option<(f64, f64)> {
        let n = self.metric_points.len();
        if n < 3 {
            return None;
        }

        let t0 = self.metric_points.front().unwrap().timestamp_secs as f64;
        let mut sum_x = 0.0;
        let mut sum_y_rate = 0.0;
        let mut sum_y_busy = 0.0;

        for point in &self.metric_points {
            let x = point.timestamp_secs as f64 - t0;
            sum_x += x;
            sum_y_rate += point.input_rate;
            sum_y_busy += point.busy_time_ratio;
        }

        let n_f64 = n as f64;
        let mean_x = sum_x / n_f64;
        let mean_y_rate = sum_y_rate / n_f64;
        let mean_y_busy = sum_y_busy / n_f64;

        let mut var_x = 0.0;
        let mut cov_rate = 0.0;
        let mut cov_busy = 0.0;

        for point in &self.metric_points {
            let x = point.timestamp_secs as f64 - t0;
            let diff_x = x - mean_x;
            var_x += diff_x * diff_x;
            cov_rate += diff_x * (point.input_rate - mean_y_rate);
            cov_busy += diff_x * (point.busy_time_ratio - mean_y_busy);
        }

        if var_x.abs() < 1e-9 {
            let last = self.metric_points.back().unwrap();
            return Some((last.input_rate, last.busy_time_ratio));
        }

        let slope_rate = cov_rate / var_x;
        let intercept_rate = mean_y_rate - slope_rate * mean_x;

        let slope_busy = cov_busy / var_x;
        let intercept_busy = mean_y_busy - slope_busy * mean_x;

        let target_x = (current_time_secs as f64 + horizon_secs) - t0;
        let predicted_rate = (intercept_rate + slope_rate * target_x).max(0.0);
        let predicted_busy = (intercept_busy + slope_busy * target_x).clamp(0.0, 1.0);

        Some((predicted_rate, predicted_busy))
    }
}

/// Evaluates state snapshot and transfer costs against projected processing latency benefits.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RebalanceCostModel {
    /// Fixed reschedule overhead (seconds).
    pub rebalance_overhead_secs: f64,
    /// Available network throughput for state migration (bytes/second).
    pub network_bandwidth_bytes_per_sec: f64,
    /// Threshold ratio required to authorize rebalance.
    pub cost_benefit_threshold: f64,
}

impl RebalanceCostModel {
    /// Constructs a rebalance cost evaluator.
    pub fn new(
        rebalance_overhead_secs: f64,
        network_bandwidth_bytes_per_sec: f64,
        cost_benefit_threshold: f64,
    ) -> Self {
        Self {
            rebalance_overhead_secs: rebalance_overhead_secs.max(0.5),
            network_bandwidth_bytes_per_sec: network_bandwidth_bytes_per_sec.max(1024.0),
            cost_benefit_threshold: cost_benefit_threshold.max(0.1),
        }
    }

    /// Estimates total stop-the-world downtime duration in seconds during checkpoint restoration.
    pub fn estimate_downtime_secs(&self, state_size_bytes: u64) -> f64 {
        self.rebalance_overhead_secs
            + (state_size_bytes as f64 / self.network_bandwidth_bytes_per_sec)
    }

    /// Estimates downtime cost in terms of accumulated pending records during rebalance.
    pub fn estimate_downtime_cost(
        &self,
        state_size_bytes: u64,
        input_rate: f64,
        current_parallelism: u32,
        target_parallelism: u32,
    ) -> f64 {
        let downtime_secs = self.estimate_downtime_secs(state_size_bytes);
        let accumulated_backlog = downtime_secs * input_rate;

        // Disruption penalty scales slightly with the magnitude of parallelism transition
        let parallelism_delta_factor = (target_parallelism as f64 - current_parallelism as f64)
            .abs()
            / current_parallelism.max(1) as f64;
        accumulated_backlog * (1.0 + 0.1 * parallelism_delta_factor)
    }

    /// Evaluates whether the throughput gain from scaling justifies the one-time downtime cost.
    ///
    /// Evaluates over an observation horizon (e.g., 300 seconds).
    #[allow(clippy::too_many_arguments)] // public API; each argument is a distinct metric
    pub fn is_rebalance_cost_beneficial(
        &self,
        state_size_bytes: u64,
        input_rate: f64,
        current_processing_rate: f64,
        target_processing_rate: f64,
        current_parallelism: u32,
        target_parallelism: u32,
        current_backlog: u64,
    ) -> (bool, f64, String) {
        if target_parallelism == current_parallelism {
            return (true, 1.0, "Parallelism unchanged; no rebalance cost".into());
        }

        let cost = self.estimate_downtime_cost(
            state_size_bytes,
            input_rate,
            current_parallelism,
            target_parallelism,
        );

        let horizon_secs = 300.0;
        let downtime_secs = self.estimate_downtime_secs(state_size_bytes);
        let active_horizon_secs = (horizon_secs - downtime_secs).max(1.0);

        // Projected records processed without scaling vs with scaling
        let baseline_processed = current_processing_rate * horizon_secs;
        let target_processed = target_processing_rate * active_horizon_secs;
        let net_gain_records = (target_processed - baseline_processed).max(0.0);

        // Additional credit if current backlog is dangerously high
        let backlog_relief_credit = if current_processing_rate < input_rate {
            current_backlog as f64 * 1.5
        } else {
            0.0
        };

        let benefit = net_gain_records + backlog_relief_credit;
        let ratio = if cost > 1.0 { benefit / cost } else { 10.0 };

        if ratio >= self.cost_benefit_threshold {
            (
                true,
                ratio,
                format!(
                    "Benefit/cost ratio {:.2} exceeds threshold {:.2} (downtime: {:.1}s)",
                    ratio, self.cost_benefit_threshold, downtime_secs
                ),
            )
        } else {
            (
                false,
                ratio,
                format!(
                    "Downtime cost {:.0} records exceeds benefit {:.0} (ratio: {:.2} < {:.2})",
                    cost, benefit, ratio, self.cost_benefit_threshold
                ),
            )
        }
    }
}

/// Stateful resource autoscaler orchestrating elastic resizing for streaming pipelines.
pub struct ResourceAutoscaler {
    config: AutoscalerConfig,
    history: HashMap<String, ScalingHistoryWindow>,
    cost_model: RebalanceCostModel,
}

impl ResourceAutoscaler {
    /// Creates a new ResourceAutoscaler with the specified configuration.
    pub fn new(config: AutoscalerConfig) -> Self {
        let cost_model = RebalanceCostModel::new(
            config.rebalance_overhead_secs,
            config.network_bandwidth_bytes_per_sec,
            config.cost_benefit_ratio_threshold,
        );
        Self {
            config,
            history: HashMap::new(),
            cost_model,
        }
    }

    /// Returns a reference to the active configuration.
    pub fn config(&self) -> &AutoscalerConfig {
        &self.config
    }

    /// Evaluates an individual vertex sample and produces a scaling recommendation.
    pub fn evaluate(&mut self, sample: &VertexMetricsSample) -> ScalingDecision {
        let window_cap = self.config.history_sample_capacity;
        let history = self
            .history
            .entry(sample.vertex_id.clone())
            .or_insert_with(|| ScalingHistoryWindow::new(window_cap));

        history.record_metric(
            sample.timestamp_secs,
            sample.input_rate,
            sample.busy_time_ratio,
        );

        let current_p = sample.current_parallelism.max(1);

        // 1. Stabilization Cooldown Enforcement
        if history.last_scale_timestamp_secs > 0 {
            let elapsed = sample
                .timestamp_secs
                .saturating_sub(history.last_scale_timestamp_secs);
            if elapsed < self.config.cooldown_secs {
                return ScalingDecision {
                    vertex_id: sample.vertex_id.clone(),
                    action: ScalingAction::NoOp,
                    target_parallelism: current_p,
                    estimated_target_rate: sample.input_rate,
                    reason: format!(
                        "Stabilization cooldown active ({}s remaining of {}s)",
                        self.config.cooldown_secs - elapsed,
                        self.config.cooldown_secs
                    ),
                    confidence_score: 0.95,
                };
            }
        }

        // 2. Anti-Flapping Oscillation Detection
        if history.detect_flapping(
            sample.timestamp_secs,
            self.config.flapping_window_secs,
            self.config.flapping_threshold_flips,
        ) {
            return ScalingDecision {
                vertex_id: sample.vertex_id.clone(),
                action: ScalingAction::NoOp,
                target_parallelism: current_p,
                estimated_target_rate: sample.input_rate,
                reason: format!(
                    "Scaling suppressed due to flapping detection (>= {} flips in {}s)",
                    self.config.flapping_threshold_flips, self.config.flapping_window_secs
                ),
                confidence_score: 0.90,
            };
        }

        // 3. Demand Estimation with Backlog Drain Catch-Up and Spike Prediction
        let backlog_drain_rate =
            sample.backlog_size as f64 / self.config.backlog_drain_time_secs.max(1.0);
        let mut target_data_rate = sample.input_rate + backlog_drain_rate;
        let mut predicted_spike = false;

        if let Some((predicted_rate, predicted_busy)) = history
            .predict_traffic_spike(sample.timestamp_secs, self.config.prediction_horizon_secs)
        {
            if predicted_busy > self.config.scale_up_threshold || predicted_rate > target_data_rate
            {
                target_data_rate = target_data_rate.max(predicted_rate);
                predicted_spike = true;
            }
        }

        // Single subtask capacity under target utilization
        let observed_capacity = sample.processing_rate.max(sample.input_rate);
        let single_subtask_capacity = if sample.busy_time_ratio > 0.05 {
            (observed_capacity / current_p as f64) / sample.busy_time_ratio
        } else {
            (observed_capacity / current_p as f64).max(100.0)
        };

        let target_subtask_load = single_subtask_capacity * self.config.target_utilization;
        let mut raw_desired_parallelism = if target_subtask_load > 1e-6 {
            (target_data_rate / target_subtask_load).ceil() as u32
        } else {
            current_p
        };

        raw_desired_parallelism =
            raw_desired_parallelism.clamp(self.config.min_parallelism, self.config.max_parallelism);

        // 4. Key-Group Divisor Alignment
        let aligned_parallelism = if self.config.key_group_alignment_enabled {
            align_to_key_group_divisor(
                raw_desired_parallelism,
                self.config.max_parallelism,
                self.config.min_parallelism,
            )
        } else {
            raw_desired_parallelism
        };

        // 5. Evaluate Scale Direction & Hysteresis
        let action = if aligned_parallelism > current_p
            && (sample.busy_time_ratio > self.config.scale_up_threshold
                || sample.backlog_size > 0
                || predicted_spike)
        {
            // Verify Rebalance Cost vs Latency Benefit
            let current_proc_cap = single_subtask_capacity * current_p as f64;
            let target_proc_cap = single_subtask_capacity * aligned_parallelism as f64;
            let (beneficial, _ratio, rationale) = self.cost_model.is_rebalance_cost_beneficial(
                sample.state_size_bytes,
                sample.input_rate,
                current_proc_cap,
                target_proc_cap,
                current_p,
                aligned_parallelism,
                sample.backlog_size,
            );

            if beneficial {
                ScalingAction::ScaleUp {
                    from: current_p,
                    to: aligned_parallelism,
                }
            } else {
                return ScalingDecision {
                    vertex_id: sample.vertex_id.clone(),
                    action: ScalingAction::NoOp,
                    target_parallelism: current_p,
                    estimated_target_rate: target_data_rate,
                    reason: format!("Scale-up deferred: {}", rationale),
                    confidence_score: 0.85,
                };
            }
        } else if aligned_parallelism < current_p
            && sample.busy_time_ratio < self.config.scale_down_threshold
            && sample.backlog_size == 0
            && !predicted_spike
        {
            ScalingAction::ScaleDown {
                from: current_p,
                to: aligned_parallelism,
            }
        } else {
            ScalingAction::NoOp
        };

        let decision = match action {
            ScalingAction::ScaleUp { from, to } => ScalingDecision {
                vertex_id: sample.vertex_id.clone(),
                action,
                target_parallelism: to,
                estimated_target_rate: target_data_rate,
                reason: format!(
                    "Scale-up ({} -> {}): utilization {:.1}% (threshold {:.1}%) / target rate {:.1} rec/s{}",
                    from,
                    to,
                    sample.busy_time_ratio * 100.0,
                    self.config.scale_up_threshold * 100.0,
                    target_data_rate,
                    if predicted_spike { " [proactive spike prediction]" } else { "" }
                ),
                confidence_score: if predicted_spike { 0.88 } else { 0.94 },
            },
            ScalingAction::ScaleDown { from, to } => ScalingDecision {
                vertex_id: sample.vertex_id.clone(),
                action,
                target_parallelism: to,
                estimated_target_rate: target_data_rate,
                reason: format!(
                    "Scale-down ({} -> {}): low utilization {:.1}% (threshold {:.1}%), zero backlog",
                    from,
                    to,
                    sample.busy_time_ratio * 100.0,
                    self.config.scale_down_threshold * 100.0
                ),
                confidence_score: 0.91,
            },
            ScalingAction::NoOp => ScalingDecision {
                vertex_id: sample.vertex_id.clone(),
                action: ScalingAction::NoOp,
                target_parallelism: current_p,
                estimated_target_rate: target_data_rate,
                reason: format!(
                    "Parallelism {} optimal: busy_ratio {:.1}%, backlog {}",
                    current_p,
                    sample.busy_time_ratio * 100.0,
                    sample.backlog_size
                ),
                confidence_score: 0.96,
            },
        };

        if !decision.action.is_noop() {
            if let Some(hist) = self.history.get_mut(&sample.vertex_id) {
                hist.record_action(sample.timestamp_secs, decision.action);
            }
        }

        decision
    }

    /// Evaluates all vertices across a job topology with end-to-end rate propagation.
    pub fn evaluate_topology(
        &mut self,
        samples: &HashMap<String, VertexMetricsSample>,
        edges: &[DagTopologyEdge],
    ) -> HashMap<String, ScalingDecision> {
        let target_rates =
            propagate_target_rates(samples, edges, self.config.backlog_drain_time_secs);

        let mut decisions = HashMap::new();

        for (vertex_id, sample) in samples {
            let mut adjusted_sample = sample.clone();
            if let Some(&propagated_rate) = target_rates.get(vertex_id) {
                adjusted_sample.input_rate = adjusted_sample.input_rate.max(propagated_rate);
            }

            let decision = self.evaluate(&adjusted_sample);
            decisions.insert(vertex_id.clone(), decision);
        }

        decisions
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_align_to_key_group_divisor_exact() {
        // max_parallelism = 128 (divisors: 1, 2, 4, 8, 16, 32, 64, 128)
        assert_eq!(align_to_key_group_divisor(16, 128, 1), 16);
        assert_eq!(align_to_key_group_divisor(32, 128, 1), 32);
        assert_eq!(align_to_key_group_divisor(64, 128, 1), 64);
        assert_eq!(align_to_key_group_divisor(128, 128, 1), 128);
    }

    #[test]
    fn test_align_to_key_group_divisor_nearest_rounding() {
        // 10 is between 8 and 16; distance to 8 is 2, to 16 is 6 -> chooses 8
        assert_eq!(align_to_key_group_divisor(10, 128, 1), 8);
        // 14 is between 8 and 16; distance to 8 is 6, to 16 is 2 -> chooses 16
        assert_eq!(align_to_key_group_divisor(14, 128, 1), 16);
        // 12 is equidistant between 8 and 16; prefer larger for capacity headroom -> chooses 16
        assert_eq!(align_to_key_group_divisor(12, 128, 1), 16);
    }

    #[test]
    fn test_align_to_key_group_divisor_bounds_clamping() {
        // desired below min_parallelism
        assert_eq!(align_to_key_group_divisor(2, 128, 8), 8);
        // desired above max_parallelism
        assert_eq!(align_to_key_group_divisor(200, 128, 1), 128);
    }

    #[test]
    fn test_dag_propagation_selectivity() {
        let mut samples = HashMap::new();
        // Filter operator: input 1000 rec/s, outputs 200 rec/s (selectivity = 0.2)
        samples.insert(
            "filter".into(),
            VertexMetricsSample::new("filter", 2, 1000.0, 200.0, 1000.0, 0.5, 0, 100, 1000),
        );
        // Sink operator: currently receiving 200 rec/s
        samples.insert(
            "sink".into(),
            VertexMetricsSample::new("sink", 1, 200.0, 0.0, 300.0, 0.6, 0, 100, 1000),
        );

        let edges = vec![DagTopologyEdge::new("filter", "sink")];
        let rates = propagate_target_rates(&samples, &edges, 30.0);

        assert_eq!(*rates.get("filter").unwrap(), 1000.0);
        // Sink receives filter's target rate * selectivity = 1000 * 0.2 = 200.0
        assert_eq!(*rates.get("sink").unwrap(), 200.0);
    }

    #[test]
    fn test_dag_propagation_multi_hop_chain() {
        let mut samples = HashMap::new();
        // Source: 1000 rec/s -> Map (selectivity 1.0) -> FlatMap (selectivity 3.0) -> Sink
        samples.insert(
            "source".into(),
            VertexMetricsSample::new("source", 2, 1000.0, 1000.0, 1000.0, 0.5, 0, 100, 0),
        );
        samples.insert(
            "map".into(),
            VertexMetricsSample::new("map", 2, 1000.0, 1000.0, 1000.0, 0.5, 0, 100, 0),
        );
        samples.insert(
            "flatmap".into(),
            VertexMetricsSample::new("flatmap", 4, 1000.0, 3000.0, 3000.0, 0.6, 0, 100, 0),
        );
        samples.insert(
            "sink".into(),
            VertexMetricsSample::new("sink", 4, 3000.0, 0.0, 3500.0, 0.7, 0, 100, 0),
        );

        let edges = vec![
            DagTopologyEdge::new("source", "map"),
            DagTopologyEdge::new("map", "flatmap"),
            DagTopologyEdge::new("flatmap", "sink"),
        ];

        let rates = propagate_target_rates(&samples, &edges, 30.0);
        assert_eq!(*rates.get("source").unwrap(), 1000.0);
        assert_eq!(*rates.get("map").unwrap(), 1000.0);
        assert_eq!(*rates.get("flatmap").unwrap(), 1000.0);
        assert_eq!(*rates.get("sink").unwrap(), 3000.0);
    }

    #[test]
    fn test_dag_propagation_with_backlog_drain() {
        let mut samples = HashMap::new();
        // Upstream operator has 3000 backlog records. Drain window is 30s -> extra 100 rec/s catch-up demand
        samples.insert(
            "src".into(),
            VertexMetricsSample::new("src", 2, 500.0, 500.0, 500.0, 0.8, 3000, 100, 0),
        );
        samples.insert(
            "sink".into(),
            VertexMetricsSample::new("sink", 2, 500.0, 0.0, 600.0, 0.5, 0, 100, 0),
        );

        let edges = vec![DagTopologyEdge::new("src", "sink")];
        let rates = propagate_target_rates(&samples, &edges, 30.0);

        // Source target rate = 500 + 3000/30 = 600 rec/s
        assert_eq!(*rates.get("src").unwrap(), 600.0);
        // Sink target rate must absorb the 600 rec/s catch-up
        assert_eq!(*rates.get("sink").unwrap(), 600.0);
    }

    #[test]
    fn test_dag_propagation_diamond_join() {
        let mut samples = HashMap::new();
        samples.insert(
            "root".into(),
            VertexMetricsSample::new("root", 2, 100.0, 100.0, 100.0, 0.5, 0, 100, 0),
        );
        samples.insert(
            "branch_a".into(),
            VertexMetricsSample::new("branch_a", 1, 100.0, 100.0, 100.0, 0.5, 0, 100, 0),
        );
        samples.insert(
            "branch_b".into(),
            VertexMetricsSample::new("branch_b", 1, 100.0, 100.0, 100.0, 0.5, 0, 100, 0),
        );
        samples.insert(
            "join".into(),
            VertexMetricsSample::new("join", 2, 200.0, 200.0, 200.0, 0.5, 0, 100, 0),
        );

        let edges = vec![
            DagTopologyEdge::new("root", "branch_a"),
            DagTopologyEdge::new("root", "branch_b"),
            DagTopologyEdge::new("branch_a", "join"),
            DagTopologyEdge::new("branch_b", "join"),
        ];

        let rates = propagate_target_rates(&samples, &edges, 30.0);
        assert_eq!(*rates.get("join").unwrap(), 200.0);
    }

    #[test]
    fn test_traffic_spike_prediction_linear_slope() {
        let mut window = ScalingHistoryWindow::new(20);
        // Steadily increasing traffic: 100 rec/s every 10 seconds
        window.record_metric(100, 100.0, 0.50);
        window.record_metric(110, 200.0, 0.60);
        window.record_metric(120, 300.0, 0.70);
        window.record_metric(130, 400.0, 0.80);

        // Predict 30 seconds ahead (at t = 160)
        let prediction = window.predict_traffic_spike(130, 30.0);
        assert!(prediction.is_some());
        let (predicted_rate, predicted_busy) = prediction.unwrap();

        // Slope is 10 rec/s per second -> at t=160, expected rate is 700.0
        assert!((predicted_rate - 700.0).abs() < 1e-3);
        // Busy ratio increases by 0.01 per second -> at t=160, expected 1.0 (clamped)
        assert!((predicted_busy - 1.0).abs() < 1e-3);
    }

    #[test]
    fn test_flapping_detection_positive_flips() {
        let mut window = ScalingHistoryWindow::new(20);
        window.record_action(10, ScalingAction::ScaleUp { from: 2, to: 4 });
        window.record_action(20, ScalingAction::ScaleDown { from: 4, to: 2 });
        window.record_action(30, ScalingAction::ScaleUp { from: 2, to: 4 });
        window.record_action(40, ScalingAction::ScaleDown { from: 4, to: 2 });

        // 3 direction flips detected in last 50s; threshold is 3
        assert!(window.detect_flapping(50, 60, 3));
    }

    #[test]
    fn test_flapping_detection_negative_monotonic() {
        let mut window = ScalingHistoryWindow::new(20);
        window.record_action(10, ScalingAction::ScaleUp { from: 1, to: 2 });
        window.record_action(20, ScalingAction::ScaleUp { from: 2, to: 4 });
        window.record_action(30, ScalingAction::ScaleUp { from: 4, to: 8 });

        // Monotonic scaling has 0 flips
        assert!(!window.detect_flapping(50, 60, 2));
    }

    #[test]
    fn test_rebalance_cost_model_rejects_transient_overload() {
        // High state size (500 MB) with low bandwidth (10 MB/s) -> 50s downtime
        let model = RebalanceCostModel::new(5.0, 10_000_000.0, 2.0);
        let state_bytes = 500_000_000;
        let input_rate = 5000.0;
        let current_cap = 5000.0;
        let target_cap = 5200.0; // Marginal 200 rec/s gain

        let (beneficial, _, _) = model.is_rebalance_cost_beneficial(
            state_bytes,
            input_rate,
            current_cap,
            target_cap,
            4,
            8,
            0,
        );
        assert!(!beneficial);
    }

    #[test]
    fn test_rebalance_cost_model_accepts_heavy_backlog() {
        let model = RebalanceCostModel::new(2.0, 100_000_000.0, 1.0);
        let state_bytes = 50_000_000;
        let input_rate = 5000.0;
        let current_cap = 3000.0; // Severely undersized
        let target_cap = 10000.0; // Large expansion

        let (beneficial, _, _) = model.is_rebalance_cost_beneficial(
            state_bytes,
            input_rate,
            current_cap,
            target_cap,
            2,
            8,
            50000,
        );
        assert!(beneficial);
    }

    #[test]
    fn test_evaluate_single_vertex_scale_up_and_cooldown() {
        let config = AutoscalerConfig {
            cooldown_secs: 60,
            scale_up_threshold: 0.85,
            target_utilization: 0.70,
            max_parallelism: 128,
            min_parallelism: 1,
            key_group_alignment_enabled: true,
            ..Default::default()
        };
        let mut autoscaler = ResourceAutoscaler::new(config);

        // High utilization 0.95 on parallelism 2 -> triggers scale-up
        let sample1 =
            VertexMetricsSample::new("map", 2, 2000.0, 2000.0, 2000.0, 0.95, 0, 100, 1000);
        let decision1 = autoscaler.evaluate(&sample1);

        assert!(matches!(
            decision1.action,
            ScalingAction::ScaleUp { from: 2, .. }
        ));
        assert_eq!(decision1.target_parallelism, 4); // Aligned to divisor 4

        // Immediate subsequent evaluation at t=120 (within 60s cooldown) -> NoOp
        let sample2 =
            VertexMetricsSample::new("map", 4, 2000.0, 2000.0, 2000.0, 0.95, 100, 120, 1000);
        let decision2 = autoscaler.evaluate(&sample2);
        assert_eq!(decision2.action, ScalingAction::NoOp);
        assert!(decision2.reason.contains("Stabilization cooldown active"));
    }

    #[test]
    fn test_evaluate_scale_down_and_hysteresis() {
        let config = AutoscalerConfig {
            cooldown_secs: 30,
            scale_down_threshold: 0.35,
            target_utilization: 0.70,
            max_parallelism: 128,
            min_parallelism: 1,
            key_group_alignment_enabled: true,
            ..Default::default()
        };
        let mut autoscaler = ResourceAutoscaler::new(config);

        // Low utilization (0.15) on parallelism 8 with zero backlog -> scale-down
        let sample = VertexMetricsSample::new("sink", 8, 300.0, 300.0, 3000.0, 0.15, 0, 100, 1000);
        let decision = autoscaler.evaluate(&sample);

        assert!(matches!(
            decision.action,
            ScalingAction::ScaleDown { from: 8, .. }
        ));
        assert!(decision.target_parallelism < 8);
        assert_eq!(128 % decision.target_parallelism, 0);
    }

    #[test]
    fn test_evaluate_topology_end_to_end() {
        let config = AutoscalerConfig {
            cooldown_secs: 0,
            ..AutoscalerConfig::default()
        };
        let mut autoscaler = ResourceAutoscaler::new(config);

        let mut samples = HashMap::new();
        // Source heavily loaded with backlog
        samples.insert(
            "source".into(),
            VertexMetricsSample::new("source", 2, 2000.0, 2000.0, 2000.0, 0.95, 5000, 100, 1000),
        );
        // Downstream transform currently lightly utilized, but will receive upstream surge
        samples.insert(
            "process".into(),
            VertexMetricsSample::new("process", 2, 2000.0, 2000.0, 2500.0, 0.60, 0, 100, 1000),
        );

        let edges = vec![DagTopologyEdge::new("source", "process")];
        let decisions = autoscaler.evaluate_topology(&samples, &edges);

        assert_eq!(decisions.len(), 2);
        let source_decision = decisions.get("source").unwrap();
        assert!(matches!(
            source_decision.action,
            ScalingAction::ScaleUp { .. }
        ));

        let process_decision = decisions.get("process").unwrap();
        // Process vertex saw propagated target rate including source backlog drain
        assert!(process_decision.estimated_target_rate > 2000.0);
    }
}
