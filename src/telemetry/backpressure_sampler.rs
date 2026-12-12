//! Industrial Backpressure Sampler & Topology Bottleneck Diagnostic Engine.
//!
//! Provides deep telemetry for streaming execution graphs (DAGs), including:
//! - Subtask-level backpressure ratio sampling and classification.
//! - Parallel subtask data skew detection via Coefficient of Variation (CV) and Gini coefficient.
//! - Upstream backpressure wave propagation tree reconstruction across DAG edges.
//! - Little's Law ($L = \lambda W$) queue latency and buffer congestion estimation.
//! - Automated, domain-specific mitigation recommendations (scaling vs. pre-aggregation vs. batching).

use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet, VecDeque};

/// Discrete classification of operator backpressure severity.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum BackpressureLevel {
    /// Normal operation; buffer pressure is within healthy operational bounds.
    Ok,
    /// Emerging congestion; buffer occupancy warrants monitoring.
    Low,
    /// Severe bottleneck; operator or downstream consumers are blocking execution threads.
    High,
}

impl BackpressureLevel {
    /// Returns true if this level indicates any actionable backpressure.
    pub fn is_backpressured(&self) -> bool {
        matches!(self, Self::Low | Self::High)
    }

    /// Numeric weight representing severity for ranking and traversal heuristics.
    pub fn severity_score(&self) -> u32 {
        match self {
            Self::Ok => 0,
            Self::Low => 1,
            Self::High => 2,
        }
    }
}

impl std::fmt::Display for BackpressureLevel {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Ok => write!(f, "OK"),
            Self::Low => write!(f, "LOW"),
            Self::High => write!(f, "HIGH"),
        }
    }
}

/// Instantaneous or windowed backpressure sample for an individual subtask.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SubtaskSample {
    /// Unique identifier of the operator enclosing this subtask.
    pub operator_id: String,
    /// Parallel subtask index ($0 \le \text{subtask\_index} < \text{parallelism}$).
    pub subtask_index: usize,
    /// Normalized ratio of time blocked on output buffer saturation ($0.0 \le r \le 1.0$).
    pub backpressure_ratio: f64,
}

impl SubtaskSample {
    /// Constructs a new sample for a specific operator and parallel subtask.
    pub fn new(
        operator_id: impl Into<String>,
        subtask_index: usize,
        backpressure_ratio: f64,
    ) -> Self {
        Self {
            operator_id: operator_id.into(),
            subtask_index,
            backpressure_ratio: backpressure_ratio.clamp(0.0, 1.0),
        }
    }
}

/// Statistical profile of data skew and workload imbalance across parallel subtasks.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SubtaskSkewReport {
    /// Operator ID analyzed.
    pub operator_id: String,
    /// Total number of parallel subtasks sampled.
    pub subtask_count: usize,
    /// Arithmetic mean backpressure ratio.
    pub mean_ratio: f64,
    /// Standard deviation of backpressure ratios.
    pub std_dev: f64,
    /// Coefficient of Variation ($CV = \sigma / \mu$). Zero when mean is zero.
    pub coefficient_of_variation: f64,
    /// Gini coefficient ($0.0 \le G \le 1.0$) measuring statistical dispersion across subtasks.
    pub gini_coefficient: f64,
    /// Peak backpressure ratio observed across all subtasks.
    pub max_ratio: f64,
    /// Minimum backpressure ratio observed across all subtasks.
    pub min_ratio: f64,
    /// Median backpressure ratio across all subtasks.
    pub median_ratio: f64,
    /// Ratio of peak subtask backpressure to median subtask backpressure.
    pub max_to_median_ratio: f64,
    /// Index of the subtask experiencing the worst backpressure.
    pub max_subtask_index: usize,
    /// Index of the subtask experiencing the least backpressure.
    pub min_subtask_index: usize,
    /// Flag indicating whether imbalance points to a hot-key skew rather than global resource exhaustion.
    pub hot_key_detected: bool,
}

impl SubtaskSkewReport {
    /// Analyzes a set of subtask samples for an operator and calculates skew metrics.
    pub fn from_samples(operator_id: &str, samples: &[SubtaskSample]) -> Self {
        let count = samples.len();
        if count == 0 {
            return Self {
                operator_id: operator_id.to_string(),
                subtask_count: 0,
                mean_ratio: 0.0,
                std_dev: 0.0,
                coefficient_of_variation: 0.0,
                gini_coefficient: 0.0,
                max_ratio: 0.0,
                min_ratio: 0.0,
                median_ratio: 0.0,
                max_to_median_ratio: 1.0,
                max_subtask_index: 0,
                min_subtask_index: 0,
                hot_key_detected: false,
            };
        }

        let mut values: Vec<(usize, f64)> = samples
            .iter()
            .map(|s| (s.subtask_index, s.backpressure_ratio))
            .collect();

        values.sort_by(|a, b| a.1.partial_cmp(&b.1).unwrap_or(std::cmp::Ordering::Equal));

        let sum: f64 = values.iter().map(|(_, r)| *r).sum();
        let mean = sum / (count as f64);

        let variance = values
            .iter()
            .map(|(_, r)| {
                let diff = *r - mean;
                diff * diff
            })
            .sum::<f64>()
            / (count as f64);
        let std_dev = variance.sqrt();

        let cv = if mean > 1e-9 { std_dev / mean } else { 0.0 };

        // Gini coefficient calculation: G = (2 * sum_{i=1}^n i * x_i) / (n * sum) - (n + 1) / n
        let gini = if count <= 1 || sum <= 1e-9 {
            0.0
        } else {
            let mut weighted_sum = 0.0;
            for (idx, (_, val)) in values.iter().enumerate() {
                weighted_sum += ((idx + 1) as f64) * val;
            }
            let n = count as f64;
            let g = (2.0 * weighted_sum) / (n * sum) - (n + 1.0) / n;
            g.clamp(0.0, 1.0)
        };

        let min_entry = values.first().copied().unwrap_or((0, 0.0));
        let max_entry = values.last().copied().unwrap_or((0, 0.0));

        let median = if count % 2 == 1 {
            values[count / 2].1
        } else {
            (values[count / 2 - 1].1 + values[count / 2].1) / 2.0
        };

        let max_to_median = if median > 1e-4 {
            max_entry.1 / median
        } else if max_entry.1 > 1e-4 {
            10.0 // Highly elevated skew relative to near-zero median
        } else {
            1.0
        };

        // Heuristic: hot-key skew occurs when Gini > 0.35 OR CV > 0.50 OR max:median >= 2.5,
        // provided the max subtask has at least low backpressure (>= 0.10) and parallelism >= 2.
        let hot_key_detected = count >= 2
            && max_entry.1 >= 0.10
            && (gini >= 0.35 || cv >= 0.50 || max_to_median >= 2.5);

        Self {
            operator_id: operator_id.to_string(),
            subtask_count: count,
            mean_ratio: mean,
            std_dev,
            coefficient_of_variation: cv,
            gini_coefficient: gini,
            max_ratio: max_entry.1,
            min_ratio: min_entry.1,
            median_ratio: median,
            max_to_median_ratio: max_to_median,
            max_subtask_index: max_entry.0,
            min_subtask_index: min_entry.0,
            hot_key_detected,
        }
    }
}

/// Explicit directed dependency between an upstream operator and a downstream operator in a streaming DAG.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct DagEdge {
    /// Upstream producing operator.
    pub from: String,
    /// Downstream consuming operator.
    pub to: String,
}

impl DagEdge {
    /// Creates a directed edge representing data flow from `from` to `to`.
    pub fn new(from: impl Into<String>, to: impl Into<String>) -> Self {
        Self {
            from: from.into(),
            to: to.into(),
        }
    }

    /// Accessor for the upstream source operator.
    pub fn upstream(&self) -> &str {
        &self.from
    }

    /// Accessor for the downstream target operator.
    pub fn downstream(&self) -> &str {
        &self.to
    }

    /// Helper to convert a collection of edges into an adjacency list (upstream -> list of downstream).
    pub fn build_adjacency_map(edges: &[Self]) -> HashMap<String, Vec<String>> {
        let mut map: HashMap<String, Vec<String>> = HashMap::new();
        for edge in edges {
            map.entry(edge.from.clone())
                .or_default()
                .push(edge.to.clone());
            map.entry(edge.to.clone()).or_default();
        }
        map
    }
}

/// Tree tracing the propagation of backpressure waves upstream from a root bottleneck.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct BackpressurePropagationTree {
    /// Root operator causing the bottleneck.
    pub root_bottleneck: String,
    /// List of upstream operators impacted by the backpressure wave, ordered by causal sequence.
    pub impacted_operators: Vec<String>,
    /// Maximum topological hop distance traversed upstream from root.
    pub max_propagation_depth: usize,
    /// Direct causal edges (downstream_blocker, upstream_blocked).
    pub causal_links: Vec<(String, String)>,
    /// Map of operator ID to hop distance from the root bottleneck.
    pub depth_map: HashMap<String, usize>,
}

/// Diagnostic report generated via Little's Law ($L = \lambda W$).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct LittlesLawReport {
    /// Operator ID analyzed.
    pub operator_id: String,
    /// Mean buffer queue occupancy in number of records ($L$).
    pub avg_buffer_occupancy: f64,
    /// Effective throughput in records per second ($\lambda$).
    pub effective_throughput_rps: f64,
    /// Estimated queue residence latency in milliseconds ($W = L / \lambda$).
    pub estimated_latency_ms: f64,
    /// Whether the estimated queue residence latency exceeds acceptable streaming SLA (default: 500ms).
    pub latency_sla_violated: bool,
}

/// Estimator engine for queue residence latency derived from Little's Law ($L = \lambda W$).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct LittlesLawEstimator {
    /// Minimum throughput threshold below which latency calculation is flagged as stalled.
    pub min_throughput_threshold: f64,
    /// Millisecond latency SLA threshold for congestion alerting.
    pub latency_sla_ms: f64,
}

impl Default for LittlesLawEstimator {
    fn default() -> Self {
        Self {
            min_throughput_threshold: 0.1,
            latency_sla_ms: 500.0,
        }
    }
}

impl LittlesLawEstimator {
    /// Creates a new estimator with custom throughput and SLA limits.
    pub fn new(min_throughput_threshold: f64, latency_sla_ms: f64) -> Self {
        Self {
            min_throughput_threshold: min_throughput_threshold.max(1e-6),
            latency_sla_ms: latency_sla_ms.max(1.0),
        }
    }

    /// Computes residence latency: $W = L / \lambda$. Returns latency in milliseconds or an error if throughput is non-positive.
    pub fn estimate_latency_ms(
        &self,
        avg_buffer_occupancy: f64,
        effective_throughput_rps: f64,
    ) -> Result<f64, String> {
        if effective_throughput_rps < self.min_throughput_threshold {
            return Err(format!(
                "Throughput {:.3} rps is below minimal threshold {:.3} rps (pipeline stalled or zero consumption)",
                effective_throughput_rps, self.min_throughput_threshold
            ));
        }
        if avg_buffer_occupancy < 0.0 {
            return Err(format!(
                "Average buffer occupancy cannot be negative: {:.3}",
                avg_buffer_occupancy
            ));
        }
        let latency_seconds = avg_buffer_occupancy / effective_throughput_rps;
        Ok(latency_seconds * 1000.0)
    }

    /// Evaluates an operator against Little's Law and returns a detailed report.
    pub fn analyze_operator(
        &self,
        operator_id: &str,
        avg_buffer_occupancy: f64,
        effective_throughput_rps: f64,
    ) -> LittlesLawReport {
        let latency = self
            .estimate_latency_ms(avg_buffer_occupancy, effective_throughput_rps)
            .unwrap_or(f64::INFINITY);

        let violated = latency > self.latency_sla_ms;

        LittlesLawReport {
            operator_id: operator_id.to_string(),
            avg_buffer_occupancy,
            effective_throughput_rps,
            estimated_latency_ms: latency,
            latency_sla_violated: violated,
        }
    }
}

/// Actionable remediation strategies automatically recommended for diagnosed bottlenecks.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum BottleneckRemediation {
    /// Scale horizontal execution slots when load is uniformly distributed across subtasks.
    IncreaseParallelism {
        current_parallelism: usize,
        suggested_parallelism: usize,
        reason: String,
    },
    /// Apply key salting or local pre-aggregation when data skew concentrates traffic on specific subtasks.
    EnableLocalPreAggregation {
        hot_subtask_index: usize,
        gini_coefficient: f64,
        reason: String,
    },
    /// Enlarge in-flight network buffer pool when upstream is starved of channel credits.
    IncreaseNetworkBuffers {
        recommended_buffer_increase_pct: u32,
        reason: String,
    },
    /// Transition synchronous I/O or downstream sink writes into non-blocking batched flushes.
    EnableAsyncIoBatching {
        suggested_batch_size: usize,
        reason: String,
    },
    /// Healthy pipeline; no remedial interventions required.
    NoneRequired,
}

/// Consolidated health diagnosis for an operator within the stream execution topology.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct OperatorDiagnosis {
    /// Operator ID.
    pub operator_id: String,
    /// High-level backpressure level.
    pub level: BackpressureLevel,
    /// Arithmetic mean backpressure ratio across subtasks.
    pub avg_ratio: f64,
    /// Maximum backpressure ratio across subtasks.
    pub max_ratio: f64,
    /// True if this operator is identified as the ultimate source of downstream/upstream stalls.
    pub is_root_cause: bool,
    /// Data skew statistical profile if multiple subtasks exist.
    pub skew_report: Option<SubtaskSkewReport>,
    /// Estimated queue latency in milliseconds derived from Little's Law.
    pub estimated_queue_latency_ms: Option<f64>,
    /// Recommended corrective action.
    pub recommended_remediation: Option<BottleneckRemediation>,
}

impl OperatorDiagnosis {
    /// Creates a base diagnosis record.
    pub fn new(
        operator_id: impl Into<String>,
        level: BackpressureLevel,
        avg_ratio: f64,
        max_ratio: f64,
        is_root_cause: bool,
    ) -> Self {
        Self {
            operator_id: operator_id.into(),
            level,
            avg_ratio,
            max_ratio,
            is_root_cause,
            skew_report: None,
            estimated_queue_latency_ms: None,
            recommended_remediation: None,
        }
    }
}

/// Industrial Backpressure Sampler and Topology Bottleneck Engine.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BackpressureSampler {
    /// Threshold ratio for classifying as Low backpressure.
    pub low_threshold: f64,
    /// Threshold ratio for classifying as High backpressure.
    pub high_threshold: f64,
    /// In-memory store of recent subtask samples: operator_id -> (subtask_index -> SubtaskSample).
    samples: HashMap<String, HashMap<usize, SubtaskSample>>,
    /// Average buffer occupancies for operators: operator_id -> records in queue ($L$).
    buffer_occupancies: HashMap<String, f64>,
    /// Effective throughputs for operators: operator_id -> records/sec ($\lambda$).
    throughputs: HashMap<String, f64>,
    /// Estimator for Little's Law queue latency.
    littles_law_estimator: LittlesLawEstimator,
}

impl Default for BackpressureSampler {
    fn default() -> Self {
        Self::new(0.10, 0.50)
    }
}

impl BackpressureSampler {
    /// Initializes a new sampler with configurable classification thresholds.
    pub fn new(low_threshold: f64, high_threshold: f64) -> Self {
        Self {
            low_threshold: low_threshold.clamp(0.0, 1.0),
            high_threshold: high_threshold.clamp(0.0, 1.0),
            samples: HashMap::new(),
            buffer_occupancies: HashMap::new(),
            throughputs: HashMap::new(),
            littles_law_estimator: LittlesLawEstimator::default(),
        }
    }

    /// Records or updates an individual subtask's backpressure sample.
    pub fn record_sample(&mut self, sample: SubtaskSample) {
        self.samples
            .entry(sample.operator_id.clone())
            .or_default()
            .insert(sample.subtask_index, sample);
    }

    /// Records queue occupancy and throughput metrics used for Little's Law latency evaluation.
    pub fn record_buffer_metrics(
        &mut self,
        operator_id: impl Into<String>,
        avg_buffer_occupancy: f64,
        effective_throughput_rps: f64,
    ) {
        let op = operator_id.into();
        self.buffer_occupancies
            .insert(op.clone(), avg_buffer_occupancy);
        self.throughputs.insert(op, effective_throughput_rps);
    }

    /// Classifies a numeric backpressure ratio into a discrete `BackpressureLevel`.
    pub fn classify_ratio(&self, ratio: f64) -> BackpressureLevel {
        if ratio >= self.high_threshold {
            BackpressureLevel::High
        } else if ratio >= self.low_threshold {
            BackpressureLevel::Low
        } else {
            BackpressureLevel::Ok
        }
    }

    /// Computes data skew statistics across parallel subtasks for a single operator.
    pub fn analyze_subtask_skew(&self, operator_id: &str) -> Option<SubtaskSkewReport> {
        let subtask_map = self.samples.get(operator_id)?;
        let sample_vec: Vec<SubtaskSample> = subtask_map.values().cloned().collect();
        Some(SubtaskSkewReport::from_samples(operator_id, &sample_vec))
    }

    /// Reconstructs the upstream backpressure wave propagation tree starting from an identified root bottleneck.
    pub fn trace_backpressure_propagation_tree(
        &self,
        dag: &HashMap<String, Vec<String>>,
        root_bottleneck: &str,
    ) -> BackpressurePropagationTree {
        // Construct reversed DAG: downstream -> list of upstream operators
        let mut reverse_dag: HashMap<String, Vec<String>> = HashMap::new();
        for (upstream, downstreams) in dag {
            for downstream in downstreams {
                reverse_dag
                    .entry(downstream.clone())
                    .or_default()
                    .push(upstream.clone());
            }
        }

        let mut queue: VecDeque<(String, usize)> = VecDeque::new();
        let mut visited: HashSet<String> = HashSet::new();
        let mut causal_links: Vec<(String, String)> = Vec::new();
        let mut depth_map: HashMap<String, usize> = HashMap::new();
        let mut impacted_operators: Vec<String> = Vec::new();
        let mut max_depth = 0;

        queue.push_back((root_bottleneck.to_string(), 0));
        visited.insert(root_bottleneck.to_string());
        depth_map.insert(root_bottleneck.to_string(), 0);

        while let Some((current_op, current_depth)) = queue.pop_front() {
            if let Some(upstreams) = reverse_dag.get(&current_op) {
                for upstream in upstreams {
                    // Upstream is impacted if its backpressure level is elevated (Low or High)
                    let is_impacted = self
                        .samples
                        .get(upstream)
                        .map(|m| {
                            let max_ratio =
                                m.values().map(|s| s.backpressure_ratio).fold(0.0, f64::max);
                            self.classify_ratio(max_ratio).is_backpressured()
                        })
                        .unwrap_or(false);

                    if is_impacted && !visited.contains(upstream) {
                        visited.insert(upstream.clone());
                        let next_depth = current_depth + 1;
                        max_depth = max_depth.max(next_depth);

                        depth_map.insert(upstream.clone(), next_depth);
                        causal_links.push((current_op.clone(), upstream.clone()));
                        impacted_operators.push(upstream.clone());
                        queue.push_back((upstream.clone(), next_depth));
                    }
                }
            }
        }

        BackpressurePropagationTree {
            root_bottleneck: root_bottleneck.to_string(),
            impacted_operators,
            max_propagation_depth: max_depth,
            causal_links,
            depth_map,
        }
    }

    /// Identifies the true root-cause bottleneck within the DAG topology.
    ///
    /// In a streaming pipeline, upstream operators block when their downstream consumers are slow.
    /// Therefore, a backpressured upstream operator points to its downstream consumer as the culprit.
    /// The root-cause bottleneck is either:
    /// 1. A terminal sink that is overloaded (or blocking on storage I/O).
    /// 2. An operator that has low backpressure output buffers, but whose immediate upstream consumers are severely backpressured.
    /// 3. An operator with extreme hot-key skew starving its downstream while blocking its upstream.
    pub fn find_root_cause_bottleneck(&self, dag: &HashMap<String, Vec<String>>) -> Option<String> {
        let mut max_ratios: HashMap<String, f64> = HashMap::new();
        for (op, subtasks) in &self.samples {
            let max_r = subtasks
                .values()
                .map(|s| s.backpressure_ratio)
                .fold(0.0, f64::max);
            max_ratios.insert(op.clone(), max_r);
        }

        // Find candidate operators whose upstream is backpressured but they themselves are not backpressured
        let mut candidates: Vec<(String, f64)> = Vec::new();

        for (upstream, downstreams) in dag {
            let upstream_ratio = max_ratios.get(upstream).copied().unwrap_or(0.0);
            let upstream_level = self.classify_ratio(upstream_ratio);

            if upstream_level.is_backpressured() {
                for downstream in downstreams {
                    let downstream_ratio = max_ratios.get(downstream).copied().unwrap_or(0.0);
                    let downstream_level = self.classify_ratio(downstream_ratio);

                    // If downstream is not high backpressure, it is consuming too slowly and causing upstream to block
                    if downstream_level != BackpressureLevel::High {
                        let score = upstream_ratio - downstream_ratio;
                        candidates.push((downstream.clone(), score));
                    }
                }
            }
        }

        if let Some((best_downstream, _)) = candidates
            .into_iter()
            .max_by(|a, b| a.1.partial_cmp(&b.1).unwrap_or(std::cmp::Ordering::Equal))
        {
            return Some(best_downstream);
        }

        // Fallback: If all downstream nodes also report High or no downstream exists (e.g. Sink is high),
        // pick the deepest terminal node in the DAG that exhibits elevated backpressure.
        let mut deepest_candidate: Option<String> = None;
        let mut highest_ratio = self.low_threshold;

        for (op, ratio) in &max_ratios {
            let downstreams = dag.get(op);
            let is_terminal = downstreams.map(|d| d.is_empty()).unwrap_or(true);
            if is_terminal && *ratio >= highest_ratio {
                highest_ratio = *ratio;
                deepest_candidate = Some(op.clone());
            }
        }

        deepest_candidate.or_else(|| {
            // Absolute fallback: operator with highest overall ratio
            max_ratios
                .into_iter()
                .filter(|(_, r)| *r >= self.low_threshold)
                .max_by(|a, b| a.1.partial_cmp(&b.1).unwrap_or(std::cmp::Ordering::Equal))
                .map(|(op, _)| op)
        })
    }

    /// Evaluates the complete DAG, generating a comprehensive diagnosis, skew profile,
    /// Little's Law queue latency estimate, and remediation recommendation for every operator.
    pub fn diagnose_dag(
        &self,
        dag: &HashMap<String, Vec<String>>,
    ) -> HashMap<String, OperatorDiagnosis> {
        let root_cause = self.find_root_cause_bottleneck(dag);
        let mut diagnoses: HashMap<String, OperatorDiagnosis> = HashMap::new();

        // Collect all unique operator IDs across samples and DAG adjacency
        let mut all_operators: HashSet<String> = self.samples.keys().cloned().collect();
        for (u, downs) in dag {
            all_operators.insert(u.clone());
            for d in downs {
                all_operators.insert(d.clone());
            }
        }

        for op_id in all_operators {
            let skew = self.analyze_subtask_skew(&op_id);

            let (avg_ratio, max_ratio) = if let Some(ref s) = skew {
                (s.mean_ratio, s.max_ratio)
            } else {
                (0.0, 0.0)
            };

            let level = self.classify_ratio(max_ratio);
            let is_root = root_cause.as_deref() == Some(&op_id);

            // Compute Little's Law latency if metrics are registered
            let queue_latency_ms = match (
                self.buffer_occupancies.get(&op_id),
                self.throughputs.get(&op_id),
            ) {
                (Some(&occ), Some(&thr)) => self
                    .littles_law_estimator
                    .estimate_latency_ms(occ, thr)
                    .ok(),
                _ => None,
            };

            // Synthesize automatic remediation
            let remediation =
                self.synthesize_remediation(&op_id, is_root, &skew, queue_latency_ms, dag);

            let mut diagnosis =
                OperatorDiagnosis::new(&op_id, level, avg_ratio, max_ratio, is_root);
            diagnosis.skew_report = skew;
            diagnosis.estimated_queue_latency_ms = queue_latency_ms;
            diagnosis.recommended_remediation = Some(remediation);

            diagnoses.insert(op_id, diagnosis);
        }

        diagnoses
    }

    /// Convenience wrapper for DAG diagnosis using an edge slice.
    pub fn diagnose_dag_edges(&self, edges: &[DagEdge]) -> HashMap<String, OperatorDiagnosis> {
        let adj = DagEdge::build_adjacency_map(edges);
        self.diagnose_dag(&adj)
    }

    /// Synthesizes an automated remediation strategy based on skew, root-cause state, and latency metrics.
    fn synthesize_remediation(
        &self,
        op_id: &str,
        is_root: bool,
        skew_opt: &Option<SubtaskSkewReport>,
        latency_ms_opt: Option<f64>,
        dag: &HashMap<String, Vec<String>>,
    ) -> BottleneckRemediation {
        if !is_root {
            return BottleneckRemediation::NoneRequired;
        }

        let is_sink = dag.get(op_id).map(|d| d.is_empty()).unwrap_or(true);

        if let Some(skew) = skew_opt {
            if skew.hot_key_detected {
                return BottleneckRemediation::EnableLocalPreAggregation {
                    hot_subtask_index: skew.max_subtask_index,
                    gini_coefficient: skew.gini_coefficient,
                    reason: format!(
                        "Severe data skew (Gini={:.3}, max/median={:.2}) concentrated on subtask {}. Key salting or local pre-aggregation required.",
                        skew.gini_coefficient, skew.max_to_median_ratio, skew.max_subtask_index
                    ),
                };
            }

            if is_sink {
                return BottleneckRemediation::EnableAsyncIoBatching {
                    suggested_batch_size: 128,
                    reason: format!(
                        "Sink operator '{}' is the bottleneck; asynchronous write flushing recommended.",
                        op_id
                    ),
                };
            }

            if skew.subtask_count > 0 {
                let current_p = skew.subtask_count;
                let target_p = (current_p * 2).max(2);
                return BottleneckRemediation::IncreaseParallelism {
                    current_parallelism: current_p,
                    suggested_parallelism: target_p,
                    reason: format!(
                        "Operator '{}' is uniformly saturated across all {} subtasks without skew; scale parallelism.",
                        op_id, current_p
                    ),
                };
            }
        }

        if let Some(latency) = latency_ms_opt {
            if latency > 1000.0 {
                return BottleneckRemediation::IncreaseNetworkBuffers {
                    recommended_buffer_increase_pct: 50,
                    reason: format!(
                        "Queuing latency is critically elevated ({:.1} ms); expand in-flight buffer capacity.",
                        latency
                    ),
                };
            }
        }

        BottleneckRemediation::NoneRequired
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_classify_backpressure_level_thresholds() {
        let sampler = BackpressureSampler::new(0.10, 0.50);

        assert_eq!(sampler.classify_ratio(0.00), BackpressureLevel::Ok);
        assert_eq!(sampler.classify_ratio(0.09), BackpressureLevel::Ok);
        assert_eq!(sampler.classify_ratio(0.10), BackpressureLevel::Low);
        assert_eq!(sampler.classify_ratio(0.35), BackpressureLevel::Low);
        assert_eq!(sampler.classify_ratio(0.499), BackpressureLevel::Low);
        assert_eq!(sampler.classify_ratio(0.50), BackpressureLevel::High);
        assert_eq!(sampler.classify_ratio(1.00), BackpressureLevel::High);
    }

    #[test]
    fn test_record_sample_and_operator_aggregation() {
        let mut sampler = BackpressureSampler::new(0.15, 0.60);

        sampler.record_sample(SubtaskSample::new("filter", 0, 0.10));
        sampler.record_sample(SubtaskSample::new("filter", 1, 0.80));
        sampler.record_sample(SubtaskSample::new("filter", 2, 0.30));

        let skew = sampler
            .analyze_subtask_skew("filter")
            .expect("Report should exist");
        assert_eq!(skew.subtask_count, 3);
        assert_eq!(skew.max_subtask_index, 1);
        assert_eq!(skew.min_subtask_index, 0);
        assert!((skew.mean_ratio - 0.40).abs() < 1e-6);
        assert!((skew.max_ratio - 0.80).abs() < 1e-6);
        assert!((skew.min_ratio - 0.10).abs() < 1e-6);
    }

    #[test]
    fn test_root_cause_detection_linear_pipeline() {
        // Linear pipeline: Source -> Transform -> Sink
        // Sink is slow, so Transform and Source block trying to emit to it.
        let mut sampler = BackpressureSampler::new(0.10, 0.50);

        sampler.record_sample(SubtaskSample::new("source", 0, 0.95));
        sampler.record_sample(SubtaskSample::new("transform", 0, 0.90));
        sampler.record_sample(SubtaskSample::new("sink", 0, 0.05)); // Not backpressured because it has no downstream

        let mut dag = HashMap::new();
        dag.insert("source".to_string(), vec!["transform".to_string()]);
        dag.insert("transform".to_string(), vec!["sink".to_string()]);
        dag.insert("sink".to_string(), vec![]);

        let root_cause = sampler.find_root_cause_bottleneck(&dag);
        assert_eq!(root_cause.as_deref(), Some("sink"));
    }

    #[test]
    fn test_root_cause_detection_branching_dag() {
        // Source splits into FastBranch and SlowBranch, merging at Join.
        let mut sampler = BackpressureSampler::new(0.10, 0.50);

        sampler.record_sample(SubtaskSample::new("source", 0, 0.85));
        sampler.record_sample(SubtaskSample::new("fast_branch", 0, 0.05));
        sampler.record_sample(SubtaskSample::new("slow_branch", 0, 0.92));
        sampler.record_sample(SubtaskSample::new("join", 0, 0.02));

        let mut dag = HashMap::new();
        dag.insert(
            "source".to_string(),
            vec!["fast_branch".to_string(), "slow_branch".to_string()],
        );
        dag.insert("fast_branch".to_string(), vec!["join".to_string()]);
        dag.insert("slow_branch".to_string(), vec!["join".to_string()]);
        dag.insert("join".to_string(), vec![]);

        let root_cause = sampler.find_root_cause_bottleneck(&dag);
        assert_eq!(root_cause.as_deref(), Some("join"));
    }

    #[test]
    fn test_data_skew_uniform_distribution() {
        let mut sampler = BackpressureSampler::new(0.10, 0.50);

        // 4 subtasks with identical load
        for idx in 0..4 {
            sampler.record_sample(SubtaskSample::new("map", idx, 0.40));
        }

        let skew = sampler.analyze_subtask_skew("map").unwrap();
        assert_eq!(skew.subtask_count, 4);
        assert!((skew.gini_coefficient - 0.0).abs() < 1e-6);
        assert!((skew.coefficient_of_variation - 0.0).abs() < 1e-6);
        assert!((skew.max_to_median_ratio - 1.0).abs() < 1e-6);
        assert!(!skew.hot_key_detected);
    }

    #[test]
    fn test_data_skew_hot_key_detection() {
        let mut sampler = BackpressureSampler::new(0.10, 0.50);

        // 3 subtasks idle, 1 hot subtask holding a skewed partition
        sampler.record_sample(SubtaskSample::new("aggregate", 0, 0.01));
        sampler.record_sample(SubtaskSample::new("aggregate", 1, 0.02));
        sampler.record_sample(SubtaskSample::new("aggregate", 2, 0.01));
        sampler.record_sample(SubtaskSample::new("aggregate", 3, 0.95));

        let skew = sampler.analyze_subtask_skew("aggregate").unwrap();
        assert_eq!(skew.subtask_count, 4);
        assert_eq!(skew.max_subtask_index, 3);
        assert!(skew.gini_coefficient > 0.60);
        assert!(skew.coefficient_of_variation > 1.0);
        assert!(skew.hot_key_detected);
    }

    #[test]
    fn test_subtask_skew_single_subtask() {
        let mut sampler = BackpressureSampler::new(0.10, 0.50);
        sampler.record_sample(SubtaskSample::new("single", 0, 0.75));

        let skew = sampler.analyze_subtask_skew("single").unwrap();
        assert_eq!(skew.subtask_count, 1);
        assert_eq!(skew.gini_coefficient, 0.0);
        assert_eq!(skew.coefficient_of_variation, 0.0);
        assert!(!skew.hot_key_detected);
    }

    #[test]
    fn test_propagation_tree_linear() {
        // Source -> Map -> Sink
        let mut sampler = BackpressureSampler::new(0.10, 0.50);

        sampler.record_sample(SubtaskSample::new("source", 0, 0.90));
        sampler.record_sample(SubtaskSample::new("map", 0, 0.85));
        sampler.record_sample(SubtaskSample::new("sink", 0, 0.02));

        let edges = vec![DagEdge::new("source", "map"), DagEdge::new("map", "sink")];
        let dag = DagEdge::build_adjacency_map(&edges);

        let tree = sampler.trace_backpressure_propagation_tree(&dag, "sink");
        assert_eq!(tree.root_bottleneck, "sink");
        assert_eq!(tree.max_propagation_depth, 2);
        assert!(tree.impacted_operators.contains(&"map".to_string()));
        assert!(tree.impacted_operators.contains(&"source".to_string()));
        assert_eq!(tree.depth_map.get("map"), Some(&1));
        assert_eq!(tree.depth_map.get("source"), Some(&2));
    }

    #[test]
    fn test_propagation_tree_diamond_dag() {
        // Source -> (BranchA, BranchB) -> Sink
        let mut sampler = BackpressureSampler::new(0.10, 0.50);

        sampler.record_sample(SubtaskSample::new("source", 0, 0.95));
        sampler.record_sample(SubtaskSample::new("branch_a", 0, 0.88));
        sampler.record_sample(SubtaskSample::new("branch_b", 0, 0.91));
        sampler.record_sample(SubtaskSample::new("sink", 0, 0.04));

        let edges = vec![
            DagEdge::new("source", "branch_a"),
            DagEdge::new("source", "branch_b"),
            DagEdge::new("branch_a", "sink"),
            DagEdge::new("branch_b", "sink"),
        ];
        let dag = DagEdge::build_adjacency_map(&edges);

        let tree = sampler.trace_backpressure_propagation_tree(&dag, "sink");
        assert_eq!(tree.root_bottleneck, "sink");
        assert_eq!(tree.max_propagation_depth, 2);
        assert_eq!(tree.impacted_operators.len(), 3);
        assert_eq!(tree.depth_map.get("branch_a"), Some(&1));
        assert_eq!(tree.depth_map.get("branch_b"), Some(&1));
        assert_eq!(tree.depth_map.get("source"), Some(&2));
    }

    #[test]
    fn test_littles_law_latency_estimation() {
        let estimator = LittlesLawEstimator::new(1.0, 500.0);

        // L = 500 items in queue, lambda = 1000 items/sec => W = 0.5s = 500ms
        let latency = estimator.estimate_latency_ms(500.0, 1000.0).unwrap();
        assert!((latency - 500.0).abs() < 1e-4);

        let report = estimator.analyze_operator("kafka_sink", 2000.0, 500.0);
        // W = 2000 / 500 = 4s = 4000ms > 500ms SLA
        assert!((report.estimated_latency_ms - 4000.0).abs() < 1e-4);
        assert!(report.latency_sla_violated);
    }

    #[test]
    fn test_littles_law_zero_throughput_handling() {
        let estimator = LittlesLawEstimator::new(1.0, 500.0);
        let result = estimator.estimate_latency_ms(100.0, 0.0);
        assert!(result.is_err());
    }

    #[test]
    fn test_remediation_hot_key_recommends_pre_aggregation() {
        let mut sampler = BackpressureSampler::new(0.10, 0.50);

        sampler.record_sample(SubtaskSample::new("key_by_op", 0, 0.02));
        sampler.record_sample(SubtaskSample::new("key_by_op", 1, 0.94));

        let mut dag = HashMap::new();
        dag.insert("key_by_op".to_string(), vec![]);

        let diagnoses = sampler.diagnose_dag(&dag);
        let diag = diagnoses.get("key_by_op").expect("Diagnosis present");

        match &diag.recommended_remediation {
            Some(BottleneckRemediation::EnableLocalPreAggregation {
                hot_subtask_index, ..
            }) => {
                assert_eq!(*hot_subtask_index, 1);
            }
            other => panic!("Expected EnableLocalPreAggregation, got {:?}", other),
        }
    }

    #[test]
    fn test_remediation_uniform_overload_recommends_parallelism() {
        let mut sampler = BackpressureSampler::new(0.10, 0.50);

        // Uniform heavy load on non-sink operator. A root-cause bottleneck is CPU-bound, so its own
        // output buffers are NOT backpressured (ratio < low threshold); if it were backpressured
        // (>= high), the algorithm would correctly blame its downstream consumer instead.
        sampler.record_sample(SubtaskSample::new("heavy_calc", 0, 0.07));
        sampler.record_sample(SubtaskSample::new("heavy_calc", 1, 0.08));

        let mut dag = HashMap::new();
        dag.insert("heavy_calc".to_string(), vec!["sink".to_string()]);
        dag.insert("sink".to_string(), vec![]);

        // Make heavy_calc the root bottleneck by leaving sink non-backpressured and having upstream block on heavy_calc
        sampler.record_sample(SubtaskSample::new("upstream_feeder", 0, 0.95));
        dag.insert(
            "upstream_feeder".to_string(),
            vec!["heavy_calc".to_string()],
        );

        let diagnoses = sampler.diagnose_dag(&dag);
        let diag = diagnoses.get("heavy_calc").expect("Diagnosis present");

        match &diag.recommended_remediation {
            Some(BottleneckRemediation::IncreaseParallelism {
                current_parallelism,
                suggested_parallelism,
                ..
            }) => {
                assert_eq!(*current_parallelism, 2);
                assert_eq!(*suggested_parallelism, 4);
            }
            other => panic!("Expected IncreaseParallelism, got {:?}", other),
        }
    }

    #[test]
    fn test_full_diagnose_dag_end_to_end() {
        let mut sampler = BackpressureSampler::new(0.10, 0.50);

        sampler.record_sample(SubtaskSample::new("src", 0, 0.92));
        sampler.record_sample(SubtaskSample::new("proc", 0, 0.88));
        sampler.record_sample(SubtaskSample::new("proc", 1, 0.85));
        sampler.record_sample(SubtaskSample::new("db_sink", 0, 0.05));

        sampler.record_buffer_metrics("db_sink", 5000.0, 200.0);

        let edges = vec![DagEdge::new("src", "proc"), DagEdge::new("proc", "db_sink")];

        let diagnoses = sampler.diagnose_dag_edges(&edges);
        assert_eq!(diagnoses.len(), 3);

        let sink_diag = diagnoses.get("db_sink").unwrap();
        assert!(sink_diag.is_root_cause);
        assert_eq!(sink_diag.level, BackpressureLevel::Ok);
        assert!(sink_diag.estimated_queue_latency_ms.is_some());
        assert!((sink_diag.estimated_queue_latency_ms.unwrap() - 25000.0).abs() < 1e-4);

        let proc_diag = diagnoses.get("proc").unwrap();
        assert_eq!(proc_diag.level, BackpressureLevel::High);
        assert!(!proc_diag.is_root_cause);
    }
}
