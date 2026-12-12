//! # Session Funnel Analytics and Multi-Touch Attribution Engine
//!
//! High-throughput industrial session funnel analyzer featuring:
//! - Strict sequential funnel stage tracking and progression metrics
//! - Multi-touch attribution modeling (First Touch, Last Touch, Linear, Time Decay, U-Shape, Absorbing Markov Chains)
//! - Inter-step latency statistics (Mean, Median, $p_{90}$, $p_{99}$)
//! - Path dropoff detection, loop tracking, and conversion velocity
//! - Segmented funnel tracking and two-proportion Z-test statistical significance for A/B testing
//! - Cohort-based multi-step retention matrices

#![allow(dead_code)]

use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};

/// Single interaction or milestone event recorded in a user session.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct FunnelEvent {
    /// Unique identifier for the session.
    pub session_id: String,
    /// Optional persistent user identifier across multiple sessions.
    pub user_id: Option<String>,
    /// Name of the funnel milestone or action step.
    pub step: String,
    /// Timestamp of the event in milliseconds since UNIX epoch.
    pub timestamp_ms: u64,
    /// Acquisition channel associated with this event (e.g., "organic", "google_cpc", "email").
    pub channel: Option<String>,
    /// Custom key-value properties for segmentation, device categorization, and A/B test variants.
    pub properties: HashMap<String, String>,
}

impl FunnelEvent {
    /// Constructs a basic funnel event.
    pub fn new(session_id: impl Into<String>, step: impl Into<String>, timestamp_ms: u64) -> Self {
        Self {
            session_id: session_id.into(),
            user_id: None,
            step: step.into(),
            timestamp_ms,
            channel: None,
            properties: HashMap::new(),
        }
    }

    /// Attaches a persistent user identifier to the event.
    pub fn with_user(mut self, user_id: impl Into<String>) -> Self {
        self.user_id = Some(user_id.into());
        self
    }

    /// Attaches an acquisition channel to the event.
    pub fn with_channel(mut self, channel: impl Into<String>) -> Self {
        self.channel = Some(channel.into());
        self
    }

    /// Attaches a custom key-value property.
    pub fn with_property(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.properties.insert(key.into(), value.into());
        self
    }

    /// Accessor for step name to ensure compatibility across naming conventions.
    pub fn step_name(&self) -> &str {
        &self.step
    }
}

/// Latency statistics between step $i$ and step $i+1$.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct StepLatencyStats {
    pub from_step: String,
    pub to_step: String,
    pub count: usize,
    pub mean_ms: f64,
    pub median_ms: f64,
    pub p90_ms: f64,
    pub p99_ms: f64,
    pub min_ms: u64,
    pub max_ms: u64,
}

/// Helper function to calculate linear interpolated percentiles on sorted values.
fn calculate_percentile(sorted: &[u64], percentile: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    if sorted.len() == 1 {
        return sorted[0] as f64;
    }
    let p = percentile.clamp(0.0, 100.0);
    let rank = (sorted.len() - 1) as f64 * (p / 100.0);
    let low = rank.floor() as usize;
    let high = rank.ceil() as usize;
    let weight = rank - low as f64;
    sorted[low] as f64 + (sorted[high] as f64 - sorted[low] as f64) * weight
}

/// Multi-touch marketing attribution models for allocating conversion credits.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum AttributionModel {
    /// 100% credit allocated to the initial touchpoint.
    FirstTouch,
    /// 100% credit allocated to the final touchpoint prior to conversion.
    LastTouch,
    /// Uniform distribution of credit across all touchpoints.
    Linear,
    /// Exponential decay giving higher weight to touchpoints closer to conversion.
    TimeDecay { half_life_ms: f64 },
    /// Position-based: 40% first, 40% last, 20% distributed uniformly among intermediate touches.
    UShapePositionBased,
    /// Graph-theoretic removal effect based on absorbing Markov chain state transitions.
    MarkovChainTransition,
}

/// A touchpoint recorded in an acquisition path.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Touchpoint {
    pub channel: String,
    pub timestamp_ms: u64,
}

/// Comprehensive outcome of an A/B test comparison across segments.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ABTestResult {
    pub segment_a: String,
    pub segment_b: String,
    pub conversions_a: usize,
    pub total_a: usize,
    pub rate_a: f64,
    pub conversions_b: usize,
    pub total_b: usize,
    pub rate_b: f64,
    pub z_score: f64,
    pub p_value: f64,
    pub is_significant_95: bool,
    pub is_significant_99: bool,
}

/// Abramowitz and Stegun numerical approximation of the error function erf(x).
fn approx_erf(x: f64) -> f64 {
    let sign = if x < 0.0 { -1.0 } else { 1.0 };
    let abs_x = x.abs();
    let p = 0.3275911;
    let t = 1.0 / (1.0 + p * abs_x);
    let a1 = 0.254829592;
    let a2 = -0.284496736;
    let a3 = 1.421413741;
    let a4 = -1.453152027;
    let a5 = 1.061405429;
    let poly = t * (a1 + t * (a2 + t * (a3 + t * (a4 + t * a5))));
    let exp_term = (-abs_x * abs_x).exp();
    sign * (1.0 - poly * exp_term)
}

/// Cumulative distribution function (CDF) for standard normal distribution $\mathcal{N}(0, 1)$.
fn standard_normal_cdf(z: f64) -> f64 {
    0.5 * (1.0 + approx_erf(z / std::f64::consts::SQRT_2))
}

/// Computes two-proportion pooled Z-test and two-tailed p-value.
pub fn two_proportion_z_test(x1: usize, n1: usize, x2: usize, n2: usize) -> (f64, f64) {
    if n1 == 0 || n2 == 0 {
        return (0.0, 1.0);
    }
    let p1 = x1 as f64 / n1 as f64;
    let p2 = x2 as f64 / n2 as f64;
    let pooled = (x1 + x2) as f64 / (n1 + n2) as f64;

    if pooled <= 0.0 || pooled >= 1.0 {
        return (0.0, 1.0);
    }

    let standard_error = (pooled * (1.0 - pooled) * (1.0 / n1 as f64 + 1.0 / n2 as f64)).sqrt();
    if standard_error <= 1e-12 {
        return (0.0, 1.0);
    }

    let z = (p1 - p2) / standard_error;
    let p_value = (2.0 * (1.0 - standard_normal_cdf(z.abs()))).clamp(0.0, 1.0);
    (z, p_value)
}

/// Description of an observed dropoff transition.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DropoffTransition {
    pub from_step: String,
    pub to_step: String,
    pub dropoff_count: usize,
    pub dropoff_rate: f64,
}

/// Velocity and duration metrics for sessions achieving complete conversion.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ConversionVelocity {
    pub total_conversions: usize,
    pub avg_time_to_convert_ms: f64,
    pub median_time_to_convert_ms: f64,
    pub fastest_conversion_ms: u64,
    pub slowest_conversion_ms: u64,
}

/// Traversal analyzer for discovering path loops and top dropoff transitions.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PathExplorer {
    step_transitions: HashMap<(String, String), usize>,
    dropoffs: HashMap<String, usize>,
    step_counts: HashMap<String, usize>,
    loop_counts: HashMap<String, usize>,
}

impl Default for PathExplorer {
    fn default() -> Self {
        Self::new()
    }
}

impl PathExplorer {
    pub fn new() -> Self {
        Self {
            step_transitions: HashMap::new(),
            dropoffs: HashMap::new(),
            step_counts: HashMap::new(),
            loop_counts: HashMap::new(),
        }
    }

    pub fn record_transition(&mut self, from: &str, to: &str) {
        *self
            .step_transitions
            .entry((from.to_string(), to.to_string()))
            .or_insert(0) += 1;
        *self.step_counts.entry(from.to_string()).or_insert(0) += 1;
    }

    pub fn record_dropoff(&mut self, at_step: &str) {
        *self.dropoffs.entry(at_step.to_string()).or_insert(0) += 1;
    }

    pub fn record_loop(&mut self, step: &str) {
        *self.loop_counts.entry(step.to_string()).or_insert(0) += 1;
    }

    pub fn top_dropoff_transitions(&self, limit: usize) -> Vec<DropoffTransition> {
        let mut list: Vec<DropoffTransition> = self
            .dropoffs
            .iter()
            .map(|(step, &count)| {
                let total = *self.step_counts.get(step).unwrap_or(&count);
                let dropoff_rate = if total > 0 {
                    count as f64 / total as f64
                } else {
                    1.0
                };
                DropoffTransition {
                    from_step: step.clone(),
                    to_step: "<DROPOFF>".to_string(),
                    dropoff_count: count,
                    dropoff_rate,
                }
            })
            .collect();

        list.sort_by_key(|a| std::cmp::Reverse(a.dropoff_count));
        if limit > 0 && list.len() > limit {
            list.truncate(limit);
        }
        list
    }

    pub fn detect_loops(&self, session_steps: &[String]) -> Vec<(String, usize)> {
        let mut seen = HashSet::new();
        let mut loop_steps = HashMap::new();
        for step in session_steps {
            if seen.contains(step) {
                *loop_steps.entry(step.clone()).or_insert(0) += 1;
            } else {
                seen.insert(step.clone());
            }
        }
        let mut res: Vec<(String, usize)> = loop_steps.into_iter().collect();
        res.sort_by_key(|a| std::cmp::Reverse(a.1));
        res
    }

    pub fn loop_frequency(&self) -> HashMap<String, usize> {
        self.loop_counts.clone()
    }

    pub fn conversion_velocity(&self, conversion_durations: &[u64]) -> ConversionVelocity {
        if conversion_durations.is_empty() {
            return ConversionVelocity {
                total_conversions: 0,
                avg_time_to_convert_ms: 0.0,
                median_time_to_convert_ms: 0.0,
                fastest_conversion_ms: 0,
                slowest_conversion_ms: 0,
            };
        }
        let mut sorted = conversion_durations.to_vec();
        sorted.sort_unstable();
        let total = sorted.len();
        let sum: u64 = sorted.iter().sum();
        let mean = sum as f64 / total as f64;
        let median = calculate_percentile(&sorted, 50.0);
        ConversionVelocity {
            total_conversions: total,
            avg_time_to_convert_ms: mean,
            median_time_to_convert_ms: median,
            fastest_conversion_ms: sorted[0],
            slowest_conversion_ms: sorted[total - 1],
        }
    }
}

/// Comprehensive report emitted by the session funnel analyzer.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct FunnelReport {
    /// Target funnel milestone steps in sequential order.
    pub steps: Vec<String>,
    /// Unique session counts reaching each milestone.
    pub step_counts: Vec<usize>,
    /// Conversion rate from step 0 to step $i$ (overall conversion rate at step $i$).
    pub conversion_rates: Vec<f64>,
    /// Marginal conversion rate from step $i-1$ to step $i$.
    pub step_conversion_rates: Vec<f64>,
    /// Marginal dropoff rate from step $i-1$ to step $i$.
    pub dropoff_rates: Vec<f64>,
    /// Total unique sessions recorded.
    pub total_sessions: usize,
    /// Sessions successfully reaching the final milestone step.
    pub completed_sessions: usize,
    /// Overall conversion percentage (completed / total).
    pub overall_conversion_rate: f64,
    /// Inter-step latency distribution statistics.
    pub step_latencies: Vec<StepLatencyStats>,
    /// Top detected dropoff transitions.
    pub top_dropoffs: Vec<DropoffTransition>,
    /// Velocity and time-to-conversion metrics.
    pub conversion_velocity: Option<ConversionVelocity>,
    /// Multi-touch attribution credits by channel.
    pub channel_attribution: HashMap<String, f64>,
}

/// High-throughput session funnel analyzer.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SessionFunnelAnalyzer {
    steps: Vec<String>,
    events_by_session: HashMap<String, Vec<FunnelEvent>>,
    attribution_model: AttributionModel,
}

impl SessionFunnelAnalyzer {
    /// Creates a new funnel analyzer with defined sequential milestone steps.
    pub fn new(steps: Vec<String>) -> Self {
        Self {
            steps,
            events_by_session: HashMap::new(),
            attribution_model: AttributionModel::Linear,
        }
    }

    /// Configures the active attribution model for channel evaluation.
    pub fn set_attribution_model(&mut self, model: AttributionModel) {
        self.attribution_model = model;
    }

    /// Records an event into the analyzer.
    pub fn process_event(&mut self, event: FunnelEvent) {
        self.events_by_session
            .entry(event.session_id.clone())
            .or_default()
            .push(event);
    }

    /// Calculates multi-touch attribution credits for converted sessions under the specified model.
    pub fn calculate_attribution(&self, model: &AttributionModel) -> HashMap<String, f64> {
        let mut attribution = HashMap::new();
        let mut converted_paths: Vec<(Vec<Touchpoint>, u64)> = Vec::new();
        let mut all_paths: Vec<(Vec<Touchpoint>, bool)> = Vec::new();

        for events in self.events_by_session.values() {
            let mut sorted = events.clone();
            sorted.sort_by_key(|e| e.timestamp_ms);

            let mut touchpoints = Vec::new();
            for ev in &sorted {
                if let Some(ch) = &ev.channel {
                    touchpoints.push(Touchpoint {
                        channel: ch.clone(),
                        timestamp_ms: ev.timestamp_ms,
                    });
                }
            }

            let reached_final = self.session_reaches_step(&sorted, self.steps.len() - 1);
            if reached_final {
                let conv_time = sorted.last().map(|e| e.timestamp_ms).unwrap_or(0);
                converted_paths.push((touchpoints.clone(), conv_time));
                all_paths.push((touchpoints, true));
            } else {
                all_paths.push((touchpoints, false));
            }
        }

        match model {
            AttributionModel::FirstTouch => {
                for (touches, _) in &converted_paths {
                    if let Some(first) = touches.first() {
                        *attribution.entry(first.channel.clone()).or_insert(0.0) += 1.0;
                    }
                }
            }
            AttributionModel::LastTouch => {
                for (touches, _) in &converted_paths {
                    if let Some(last) = touches.last() {
                        *attribution.entry(last.channel.clone()).or_insert(0.0) += 1.0;
                    }
                }
            }
            AttributionModel::Linear => {
                for (touches, _) in &converted_paths {
                    if !touches.is_empty() {
                        let credit = 1.0 / touches.len() as f64;
                        for t in touches {
                            *attribution.entry(t.channel.clone()).or_insert(0.0) += credit;
                        }
                    }
                }
            }
            AttributionModel::TimeDecay { half_life_ms } => {
                let half_life = if *half_life_ms <= 0.0 {
                    86_400_000.0
                } else {
                    *half_life_ms
                };
                for (touches, conv_time) in &converted_paths {
                    if touches.is_empty() {
                        continue;
                    }
                    let mut weights = Vec::new();
                    let mut total_weight = 0.0;
                    for t in touches {
                        let delta = (*conv_time as f64 - t.timestamp_ms as f64).max(0.0);
                        let w = 2.0_f64.powf(-delta / half_life);
                        weights.push(w);
                        total_weight += w;
                    }

                    if total_weight > 0.0 {
                        for (i, t) in touches.iter().enumerate() {
                            let credit = weights[i] / total_weight;
                            *attribution.entry(t.channel.clone()).or_insert(0.0) += credit;
                        }
                    }
                }
            }
            AttributionModel::UShapePositionBased => {
                for (touches, _) in &converted_paths {
                    let n = touches.len();
                    if n == 0 {
                        continue;
                    } else if n == 1 {
                        *attribution.entry(touches[0].channel.clone()).or_insert(0.0) += 1.0;
                    } else if n == 2 {
                        *attribution.entry(touches[0].channel.clone()).or_insert(0.0) += 0.5;
                        *attribution.entry(touches[1].channel.clone()).or_insert(0.0) += 0.5;
                    } else {
                        *attribution.entry(touches[0].channel.clone()).or_insert(0.0) += 0.4;
                        *attribution
                            .entry(touches[n - 1].channel.clone())
                            .or_insert(0.0) += 0.4;
                        let middle_share = 0.2 / (n - 2) as f64;
                        for t in &touches[1..n - 1] {
                            *attribution.entry(t.channel.clone()).or_insert(0.0) += middle_share;
                        }
                    }
                }
            }
            AttributionModel::MarkovChainTransition => {
                let markov_attr = Self::compute_markov_attribution(&all_paths);
                let total_conv = converted_paths.len() as f64;
                for (channel, weight) in markov_attr {
                    attribution.insert(channel, weight * total_conv);
                }
            }
        }

        attribution
    }

    /// Evaluates absorbing Markov chain removal effect attribution.
    fn compute_markov_attribution(paths: &[(Vec<Touchpoint>, bool)]) -> HashMap<String, f64> {
        let mut transitions: HashMap<(String, String), usize> = HashMap::new();
        let mut unique_channels = HashSet::new();

        let start_node = "__START__";
        let conv_node = "__CONV__";
        let null_node = "__NULL__";

        for (touches, converted) in paths {
            if touches.is_empty() {
                continue;
            }
            let first = &touches[0].channel;
            unique_channels.insert(first.clone());
            *transitions
                .entry((start_node.to_string(), first.clone()))
                .or_insert(0) += 1;

            for i in 0..touches.len().saturating_sub(1) {
                let from = &touches[i].channel;
                let to = &touches[i + 1].channel;
                unique_channels.insert(from.clone());
                unique_channels.insert(to.clone());
                *transitions.entry((from.clone(), to.clone())).or_insert(0) += 1;
            }

            let last = &touches[touches.len() - 1].channel;
            unique_channels.insert(last.clone());
            let target = if *converted { conv_node } else { null_node };
            *transitions
                .entry((last.clone(), target.to_string()))
                .or_insert(0) += 1;
        }

        if unique_channels.is_empty() {
            return HashMap::new();
        }

        let base_conversion_rate =
            Self::simulate_markov_conversion(&transitions, None, start_node, conv_node, null_node);

        let mut removal_effects = HashMap::new();
        let mut total_effect = 0.0;

        for ch in &unique_channels {
            let removed_rate = Self::simulate_markov_conversion(
                &transitions,
                Some(ch),
                start_node,
                conv_node,
                null_node,
            );
            let effect = (base_conversion_rate - removed_rate).max(0.0);
            removal_effects.insert(ch.clone(), effect);
            total_effect += effect;
        }

        let mut final_credits = HashMap::new();
        if total_effect > 1e-12 {
            for (ch, eff) in removal_effects {
                final_credits.insert(ch, eff / total_effect);
            }
        } else {
            let uniform = 1.0 / unique_channels.len() as f64;
            for ch in unique_channels {
                final_credits.insert(ch, uniform);
            }
        }

        final_credits
    }

    /// Simulates path traversal on the transition graph to calculate absorption conversion probability.
    fn simulate_markov_conversion(
        transitions: &HashMap<(String, String), usize>,
        removed_channel: Option<&str>,
        start_node: &str,
        conv_node: &str,
        null_node: &str,
    ) -> f64 {
        let mut out_totals: HashMap<String, usize> = HashMap::new();
        for ((from, _), &count) in transitions {
            *out_totals.entry(from.clone()).or_insert(0) += count;
        }

        let mut current_state: HashMap<String, f64> = HashMap::new();
        current_state.insert(start_node.to_string(), 1.0);

        let mut absorbed_conv = 0.0;

        for _ in 0..64 {
            let mut next_state: HashMap<String, f64> = HashMap::new();

            for (node, prob) in &current_state {
                if *prob <= 1e-12 {
                    continue;
                }
                if node == conv_node {
                    absorbed_conv += *prob;
                    continue;
                }
                if node == null_node {
                    continue;
                }

                let total_out = *out_totals.get(node).unwrap_or(&0);
                if total_out == 0 {
                    continue;
                }

                for ((from, to), &count) in transitions {
                    if from == node {
                        let step_prob = *prob * (count as f64 / total_out as f64);
                        let actual_dest = match removed_channel {
                            Some(rem) if to == rem => null_node,
                            _ => to.as_str(),
                        };
                        *next_state.entry(actual_dest.to_string()).or_insert(0.0) += step_prob;
                    }
                }
            }

            if next_state.is_empty() {
                break;
            }
            current_state = next_state;
        }

        if let Some(&p) = current_state.get(conv_node) {
            absorbed_conv += p;
        }

        absorbed_conv
    }

    /// Determines if a session satisfied sequential milestone progression up to target_step_idx.
    fn session_reaches_step(&self, sorted_events: &[FunnelEvent], target_step_idx: usize) -> bool {
        if self.steps.is_empty() || target_step_idx >= self.steps.len() {
            return false;
        }

        let mut current_step = 0;
        let mut last_timestamp = 0;

        for ev in sorted_events {
            if ev.step == self.steps[current_step] && ev.timestamp_ms >= last_timestamp {
                last_timestamp = ev.timestamp_ms;
                if current_step == target_step_idx {
                    return true;
                }
                current_step += 1;
            }
        }

        false
    }

    /// Evaluates step-by-step latency statistics between adjacent funnel milestones.
    pub fn step_latencies(&self) -> Vec<StepLatencyStats> {
        let mut result = Vec::new();
        if self.steps.len() < 2 {
            return result;
        }

        for i in 0..self.steps.len() - 1 {
            let from_step = &self.steps[i];
            let to_step = &self.steps[i + 1];
            let mut latencies: Vec<u64> = Vec::new();

            for events in self.events_by_session.values() {
                let mut sorted = events.clone();
                sorted.sort_by_key(|e| e.timestamp_ms);

                let mut from_time = None;
                for ev in &sorted {
                    if ev.step == *from_step && from_time.is_none() {
                        from_time = Some(ev.timestamp_ms);
                    } else if ev.step == *to_step && from_time.is_some() {
                        let t_from = from_time.unwrap();
                        if ev.timestamp_ms >= t_from {
                            latencies.push(ev.timestamp_ms - t_from);
                            break;
                        }
                    }
                }
            }

            if latencies.is_empty() {
                result.push(StepLatencyStats {
                    from_step: from_step.clone(),
                    to_step: to_step.clone(),
                    count: 0,
                    mean_ms: 0.0,
                    median_ms: 0.0,
                    p90_ms: 0.0,
                    p99_ms: 0.0,
                    min_ms: 0,
                    max_ms: 0,
                });
            } else {
                latencies.sort_unstable();
                let count = latencies.len();
                let sum: u64 = latencies.iter().sum();
                let mean = sum as f64 / count as f64;
                let median = calculate_percentile(&latencies, 50.0);
                let p90 = calculate_percentile(&latencies, 90.0);
                let p99 = calculate_percentile(&latencies, 99.0);
                let min = latencies[0];
                let max = latencies[count - 1];

                result.push(StepLatencyStats {
                    from_step: from_step.clone(),
                    to_step: to_step.clone(),
                    count,
                    mean_ms: mean,
                    median_ms: median,
                    p90_ms: p90,
                    p99_ms: p99,
                    min_ms: min,
                    max_ms: max,
                });
            }
        }

        result
    }

    /// Evaluates conversion velocity across all converted sessions.
    pub fn conversion_velocity(&self) -> ConversionVelocity {
        let mut conversion_durations = Vec::new();
        if self.steps.is_empty() {
            return PathExplorer::new().conversion_velocity(&[]);
        }

        let first_step = &self.steps[0];
        let last_step = &self.steps[self.steps.len() - 1];

        for events in self.events_by_session.values() {
            let mut sorted = events.clone();
            sorted.sort_by_key(|e| e.timestamp_ms);

            if self.session_reaches_step(&sorted, self.steps.len() - 1) {
                let first_ts = sorted
                    .iter()
                    .find(|e| e.step == *first_step)
                    .map(|e| e.timestamp_ms);
                let last_ts = sorted
                    .iter()
                    .rfind(|e| e.step == *last_step)
                    .map(|e| e.timestamp_ms);
                if let (Some(t0), Some(t1)) = (first_step_ts(first_ts), last_ts) {
                    if t1 >= t0 {
                        conversion_durations.push(t1 - t0);
                    }
                }
            }
        }

        PathExplorer::new().conversion_velocity(&conversion_durations)
    }

    /// Detects top dropoff transitions.
    pub fn top_dropoff_transitions(&self, limit: usize) -> Vec<DropoffTransition> {
        let mut explorer = PathExplorer::new();

        for events in self.events_by_session.values() {
            let mut sorted = events.clone();
            sorted.sort_by_key(|e| e.timestamp_ms);

            let mut highest_reached = None;
            for (idx, step) in self.steps.iter().enumerate() {
                if self.session_reaches_step(&sorted, idx) {
                    highest_reached = Some((idx, step.clone()));
                } else {
                    break;
                }
            }

            if let Some((idx, step)) = highest_reached {
                if idx + 1 < self.steps.len() {
                    explorer.record_dropoff(&step);
                }
            }
        }

        explorer.top_dropoff_transitions(limit)
    }

    /// Identifies step loops where sessions re-visited earlier stages.
    pub fn detect_session_loops(&self) -> HashMap<String, usize> {
        let mut loop_counts = HashMap::new();
        for events in self.events_by_session.values() {
            let mut sorted = events.clone();
            sorted.sort_by_key(|e| e.timestamp_ms);
            let steps: Vec<String> = sorted.into_iter().map(|e| e.step).collect();
            let loops = PathExplorer::new().detect_loops(&steps);
            for (step, count) in loops {
                *loop_counts.entry(step).or_insert(0) += count;
            }
        }
        loop_counts
    }

    /// Builds a comprehensive funnel report.
    pub fn build_report(&self) -> FunnelReport {
        let total_sessions = self.events_by_session.len();
        let mut step_counts = vec![0; self.steps.len()];

        for events in self.events_by_session.values() {
            let mut sorted = events.clone();
            sorted.sort_by_key(|e| e.timestamp_ms);

            for (idx, _) in self.steps.iter().enumerate() {
                if self.session_reaches_step(&sorted, idx) {
                    step_counts[idx] += 1;
                } else {
                    break;
                }
            }
        }

        let completed_sessions = step_counts.last().copied().unwrap_or(0);
        let overall_conversion_rate = if total_sessions > 0 {
            completed_sessions as f64 / total_sessions as f64
        } else {
            0.0
        };

        let mut conversion_rates = Vec::new();
        let mut step_conversion_rates = Vec::new();
        let mut dropoff_rates = Vec::new();

        let base_count = step_counts.first().copied().unwrap_or(0);

        for (i, &count) in step_counts.iter().enumerate() {
            let conv = if base_count > 0 {
                count as f64 / base_count as f64
            } else {
                0.0
            };
            conversion_rates.push(conv);

            if i == 0 {
                step_conversion_rates.push(1.0);
                dropoff_rates.push(0.0);
            } else {
                let prev_count = step_counts[i - 1];
                let step_conv = if prev_count > 0 {
                    count as f64 / prev_count as f64
                } else {
                    0.0
                };
                step_conversion_rates.push(step_conv);
                dropoff_rates.push(1.0 - step_conv);
            }
        }

        let step_latencies = self.step_latencies();
        let top_dropoffs = self.top_dropoff_transitions(5);
        let conversion_velocity = Some(self.conversion_velocity());
        let channel_attribution = self.calculate_attribution(&self.attribution_model);

        FunnelReport {
            steps: self.steps.clone(),
            step_counts,
            conversion_rates,
            step_conversion_rates,
            dropoff_rates,
            total_sessions,
            completed_sessions,
            overall_conversion_rate,
            step_latencies,
            top_dropoffs,
            conversion_velocity,
            channel_attribution,
        }
    }

    /// Evaluates cohort progression retention matrices based on session start timestamp windows.
    pub fn cohort_retention(&self, cohort_window_ms: u64) -> HashMap<u64, Vec<f64>> {
        let mut cohorts: HashMap<u64, Vec<Vec<FunnelEvent>>> = HashMap::new();
        let window = if cohort_window_ms == 0 {
            86_400_000
        } else {
            cohort_window_ms
        };

        for events in self.events_by_session.values() {
            if let Some(min_ts) = events.iter().map(|e| e.timestamp_ms).min() {
                let cohort_key = (min_ts / window) * window;
                cohorts.entry(cohort_key).or_default().push(events.clone());
            }
        }

        let mut matrix = HashMap::new();

        for (cohort_key, session_list) in cohorts {
            let total_cohort = session_list.len();
            let mut step_hits = vec![0; self.steps.len()];

            for events in &session_list {
                let mut sorted = events.clone();
                sorted.sort_by_key(|e| e.timestamp_ms);

                for (idx, _) in self.steps.iter().enumerate() {
                    if self.session_reaches_step(&sorted, idx) {
                        step_hits[idx] += 1;
                    } else {
                        break;
                    }
                }
            }

            let retention_rates = step_hits
                .into_iter()
                .map(|hit| {
                    if total_cohort > 0 {
                        hit as f64 / total_cohort as f64
                    } else {
                        0.0
                    }
                })
                .collect();

            matrix.insert(cohort_key, retention_rates);
        }

        matrix
    }
}

fn first_step_ts(opt: Option<u64>) -> Option<u64> {
    opt
}

/// Tracks and partitions funnels along a specific property dimension for A/B testing and comparative analysis.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SegmentedFunnelTracker {
    dimension_key: String,
    funnel_steps: Vec<String>,
    analyzers: HashMap<String, SessionFunnelAnalyzer>,
}

impl SegmentedFunnelTracker {
    /// Creates a segmented tracker on a designated event property key (e.g., "ab_variant", "device").
    pub fn new(dimension_key: impl Into<String>, funnel_steps: Vec<String>) -> Self {
        Self {
            dimension_key: dimension_key.into(),
            funnel_steps,
            analyzers: HashMap::new(),
        }
    }

    /// Ingests an event and routes it to the analyzer corresponding to its dimension value.
    pub fn process_event(&mut self, event: &FunnelEvent) {
        let segment = event
            .properties
            .get(&self.dimension_key)
            .cloned()
            .unwrap_or_else(|| "unassigned".to_string());

        self.analyzers
            .entry(segment)
            .or_insert_with(|| SessionFunnelAnalyzer::new(self.funnel_steps.clone()))
            .process_event(event.clone());
    }

    /// Accessor for an individual segment's analyzer.
    pub fn get_segment_analyzer(&self, segment: &str) -> Option<&SessionFunnelAnalyzer> {
        self.analyzers.get(segment)
    }

    /// Generates funnel reports for all tracked segments.
    pub fn segment_reports(&self) -> HashMap<String, FunnelReport> {
        self.analyzers
            .iter()
            .map(|(seg, analyzer)| (seg.clone(), analyzer.build_report()))
            .collect()
    }

    /// Performs a two-proportion Z-test comparing the conversion rates between two segments.
    pub fn compare_segments(&self, segment_a: &str, segment_b: &str) -> Option<ABTestResult> {
        let analyzer_a = self.analyzers.get(segment_a)?;
        let analyzer_b = self.analyzers.get(segment_b)?;

        let report_a = analyzer_a.build_report();
        let report_b = analyzer_b.build_report();

        let conv_a = report_a.completed_sessions;
        let tot_a = report_a.total_sessions;
        let conv_b = report_b.completed_sessions;
        let tot_b = report_b.total_sessions;

        let rate_a = if tot_a > 0 {
            conv_a as f64 / tot_a as f64
        } else {
            0.0
        };
        let rate_b = if tot_b > 0 {
            conv_b as f64 / tot_b as f64
        } else {
            0.0
        };

        let (z_score, p_value) = two_proportion_z_test(conv_a, tot_a, conv_b, tot_b);

        Some(ABTestResult {
            segment_a: segment_a.to_string(),
            segment_b: segment_b.to_string(),
            conversions_a: conv_a,
            total_a: tot_a,
            rate_a,
            conversions_b: conv_b,
            total_b: tot_b,
            rate_b,
            z_score,
            p_value,
            is_significant_95: p_value < 0.05,
            is_significant_99: p_value < 0.01,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_steps() -> Vec<String> {
        vec![
            "landing".to_string(),
            "product_view".to_string(),
            "add_to_cart".to_string(),
            "checkout".to_string(),
        ]
    }

    #[test]
    fn test_1_funnel_basic_conversion_and_report() {
        let mut analyzer = SessionFunnelAnalyzer::new(sample_steps());

        // Session 1: completes all steps
        analyzer.process_event(FunnelEvent::new("s1", "landing", 100));
        analyzer.process_event(FunnelEvent::new("s1", "product_view", 200));
        analyzer.process_event(FunnelEvent::new("s1", "add_to_cart", 300));
        analyzer.process_event(FunnelEvent::new("s1", "checkout", 400));

        // Session 2: drops off after product_view
        analyzer.process_event(FunnelEvent::new("s2", "landing", 150));
        analyzer.process_event(FunnelEvent::new("s2", "product_view", 250));

        // Session 3: completes all steps
        analyzer.process_event(FunnelEvent::new("s3", "landing", 120));
        analyzer.process_event(FunnelEvent::new("s3", "product_view", 220));
        analyzer.process_event(FunnelEvent::new("s3", "add_to_cart", 320));
        analyzer.process_event(FunnelEvent::new("s3", "checkout", 420));

        // Session 4: drops off after landing
        analyzer.process_event(FunnelEvent::new("s4", "landing", 110));

        let report = analyzer.build_report();
        assert_eq!(report.total_sessions, 4);
        assert_eq!(report.step_counts, vec![4, 3, 2, 2]);
        assert_eq!(report.completed_sessions, 2);
        assert!((report.overall_conversion_rate - 0.5).abs() < 1e-6);
        assert!((report.conversion_rates[1] - 0.75).abs() < 1e-6);
        assert!((report.step_conversion_rates[2] - (2.0 / 3.0)).abs() < 1e-6);
        assert!((report.dropoff_rates[1] - 0.25).abs() < 1e-6);
    }

    #[test]
    fn test_2_step_latency_statistics_percentiles() {
        let mut analyzer =
            SessionFunnelAnalyzer::new(vec!["step_a".to_string(), "step_b".to_string()]);

        let latencies = vec![100, 200, 300, 400, 500, 600, 700, 800, 900, 1000];
        for (i, lat) in latencies.into_iter().enumerate() {
            let sid = format!("sess_{}", i);
            analyzer.process_event(FunnelEvent::new(&sid, "step_a", 1000));
            analyzer.process_event(FunnelEvent::new(&sid, "step_b", 1000 + lat));
        }

        let stats = analyzer.step_latencies();
        assert_eq!(stats.len(), 1);
        let s = &stats[0];
        assert_eq!(s.count, 10);
        assert!((s.mean_ms - 550.0).abs() < 1e-6);
        assert!((s.median_ms - 550.0).abs() < 1e-6);
        assert!(s.p90_ms >= 900.0);
        assert_eq!(s.min_ms, 100);
        assert_eq!(s.max_ms, 1000);
    }

    #[test]
    fn test_3_attribution_first_touch() {
        let mut analyzer = SessionFunnelAnalyzer::new(vec!["view".to_string(), "buy".to_string()]);
        analyzer.set_attribution_model(AttributionModel::FirstTouch);

        analyzer.process_event(FunnelEvent::new("s1", "view", 100).with_channel("seo"));
        analyzer.process_event(FunnelEvent::new("s1", "view", 200).with_channel("social"));
        analyzer.process_event(FunnelEvent::new("s1", "buy", 300).with_channel("email"));

        let attr = analyzer.calculate_attribution(&AttributionModel::FirstTouch);
        assert_eq!(attr.get("seo").copied().unwrap_or(0.0), 1.0);
        assert_eq!(attr.get("social").copied().unwrap_or(0.0), 0.0);
        assert_eq!(attr.get("email").copied().unwrap_or(0.0), 0.0);
    }

    #[test]
    fn test_4_attribution_last_touch() {
        let mut analyzer = SessionFunnelAnalyzer::new(vec!["view".to_string(), "buy".to_string()]);
        analyzer.set_attribution_model(AttributionModel::LastTouch);

        analyzer.process_event(FunnelEvent::new("s1", "view", 100).with_channel("seo"));
        analyzer.process_event(FunnelEvent::new("s1", "view", 200).with_channel("social"));
        analyzer.process_event(FunnelEvent::new("s1", "buy", 300).with_channel("email"));

        let attr = analyzer.calculate_attribution(&AttributionModel::LastTouch);
        assert_eq!(attr.get("email").copied().unwrap_or(0.0), 1.0);
        assert_eq!(attr.get("seo").copied().unwrap_or(0.0), 0.0);
    }

    #[test]
    fn test_5_attribution_linear() {
        let mut analyzer = SessionFunnelAnalyzer::new(vec!["view".to_string(), "buy".to_string()]);

        analyzer.process_event(FunnelEvent::new("s1", "view", 100).with_channel("c1"));
        analyzer.process_event(FunnelEvent::new("s1", "view", 200).with_channel("c2"));
        analyzer.process_event(FunnelEvent::new("s1", "view", 300).with_channel("c3"));
        analyzer.process_event(FunnelEvent::new("s1", "buy", 400).with_channel("c4"));

        let attr = analyzer.calculate_attribution(&AttributionModel::Linear);
        assert!((attr.get("c1").unwrap() - 0.25).abs() < 1e-6);
        assert!((attr.get("c2").unwrap() - 0.25).abs() < 1e-6);
        assert!((attr.get("c3").unwrap() - 0.25).abs() < 1e-6);
        assert!((attr.get("c4").unwrap() - 0.25).abs() < 1e-6);
    }

    #[test]
    fn test_6_attribution_time_decay() {
        let mut analyzer = SessionFunnelAnalyzer::new(vec!["view".to_string(), "buy".to_string()]);

        // Half-life is 1000ms. Touch 1 at t=0 (delta 2000 => weight 0.25). Touch 2 at t=1000 (delta 1000 => weight 0.50). Touch 3 at t=2000 (delta 0 => weight 1.0)
        analyzer.process_event(FunnelEvent::new("s1", "view", 0).with_channel("early"));
        analyzer.process_event(FunnelEvent::new("s1", "view", 1000).with_channel("mid"));
        analyzer.process_event(FunnelEvent::new("s1", "buy", 2000).with_channel("late"));

        let attr = analyzer.calculate_attribution(&AttributionModel::TimeDecay {
            half_life_ms: 1000.0,
        });
        let early = attr.get("early").unwrap();
        let mid = attr.get("mid").unwrap();
        let late = attr.get("late").unwrap();

        assert!(late > mid);
        assert!(mid > early);
        let sum = early + mid + late;
        assert!((sum - 1.0).abs() < 1e-6);
    }

    #[test]
    fn test_7_attribution_u_shaped_position_based() {
        let mut analyzer = SessionFunnelAnalyzer::new(vec!["view".to_string(), "buy".to_string()]);

        analyzer.process_event(FunnelEvent::new("s1", "view", 100).with_channel("first"));
        analyzer.process_event(FunnelEvent::new("s1", "view", 200).with_channel("mid1"));
        analyzer.process_event(FunnelEvent::new("s1", "view", 300).with_channel("mid2"));
        analyzer.process_event(FunnelEvent::new("s1", "buy", 400).with_channel("last"));

        let attr = analyzer.calculate_attribution(&AttributionModel::UShapePositionBased);
        assert!((attr.get("first").unwrap() - 0.40).abs() < 1e-6);
        assert!((attr.get("last").unwrap() - 0.40).abs() < 1e-6);
        assert!((attr.get("mid1").unwrap() - 0.10).abs() < 1e-6);
        assert!((attr.get("mid2").unwrap() - 0.10).abs() < 1e-6);
    }

    #[test]
    fn test_8_attribution_markov_chain_transition() {
        let mut analyzer = SessionFunnelAnalyzer::new(vec!["view".to_string(), "buy".to_string()]);

        // Path 1: c1 -> c2 -> conversion
        analyzer.process_event(FunnelEvent::new("s1", "view", 100).with_channel("c1"));
        analyzer.process_event(FunnelEvent::new("s1", "view", 200).with_channel("c2"));
        analyzer.process_event(FunnelEvent::new("s1", "buy", 300).with_channel("c2"));

        // Path 2: c1 -> dropoff
        analyzer.process_event(FunnelEvent::new("s2", "view", 100).with_channel("c1"));

        let attr = analyzer.calculate_attribution(&AttributionModel::MarkovChainTransition);
        assert!(attr.contains_key("c1"));
        assert!(attr.contains_key("c2"));
        // Since c2 is strictly required for the conversion, its removal effect must be high
        assert!(attr.get("c2").unwrap() > &0.0);
    }

    #[test]
    fn test_9_path_explorer_dropoff_detection() {
        let mut analyzer = SessionFunnelAnalyzer::new(sample_steps());

        // 3 dropoffs after product_view
        for i in 0..3 {
            let sid = format!("drop_pv_{}", i);
            analyzer.process_event(FunnelEvent::new(&sid, "landing", 100));
            analyzer.process_event(FunnelEvent::new(&sid, "product_view", 200));
        }

        // 1 dropoff after add_to_cart
        analyzer.process_event(FunnelEvent::new("drop_cart", "landing", 100));
        analyzer.process_event(FunnelEvent::new("drop_cart", "product_view", 200));
        analyzer.process_event(FunnelEvent::new("drop_cart", "add_to_cart", 300));

        let dropoffs = analyzer.top_dropoff_transitions(5);
        assert!(!dropoffs.is_empty());
        assert_eq!(dropoffs[0].from_step, "product_view");
        assert_eq!(dropoffs[0].dropoff_count, 3);
    }

    #[test]
    fn test_10_path_explorer_loop_detection() {
        let mut analyzer = SessionFunnelAnalyzer::new(sample_steps());

        analyzer.process_event(FunnelEvent::new("loop_sess", "landing", 100));
        analyzer.process_event(FunnelEvent::new("loop_sess", "product_view", 200));
        analyzer.process_event(FunnelEvent::new("loop_sess", "landing", 300)); // loop on landing
        analyzer.process_event(FunnelEvent::new("loop_sess", "product_view", 400)); // loop on product_view

        let loops = analyzer.detect_session_loops();
        assert_eq!(loops.get("landing").copied().unwrap_or(0), 1);
        assert_eq!(loops.get("product_view").copied().unwrap_or(0), 1);
    }

    #[test]
    fn test_11_conversion_velocity_metrics() {
        let mut analyzer = SessionFunnelAnalyzer::new(vec!["start".to_string(), "end".to_string()]);

        let durations = vec![1000, 2000, 3000, 4000, 5000];
        for (i, dur) in durations.into_iter().enumerate() {
            let sid = format!("vel_{}", i);
            analyzer.process_event(FunnelEvent::new(&sid, "start", 1000));
            analyzer.process_event(FunnelEvent::new(&sid, "end", 1000 + dur));
        }

        let vel = analyzer.conversion_velocity();
        assert_eq!(vel.total_conversions, 5);
        assert!((vel.avg_time_to_convert_ms - 3000.0).abs() < 1e-6);
        assert!((vel.median_time_to_convert_ms - 3000.0).abs() < 1e-6);
        assert_eq!(vel.fastest_conversion_ms, 1000);
        assert_eq!(vel.slowest_conversion_ms, 5000);
    }

    #[test]
    fn test_12_segmented_funnel_tracker_and_ab_test_significant() {
        let mut tracker = SegmentedFunnelTracker::new(
            "variant",
            vec!["visit".to_string(), "convert".to_string()],
        );

        // Variant A: 100 visits, 10 converts (10%)
        for i in 0..100 {
            let sid = format!("a_{}", i);
            let ev1 = FunnelEvent::new(&sid, "visit", 100).with_property("variant", "A");
            tracker.process_event(&ev1);
            if i < 10 {
                let ev2 = FunnelEvent::new(&sid, "convert", 200).with_property("variant", "A");
                tracker.process_event(&ev2);
            }
        }

        // Variant B: 100 visits, 35 converts (35%)
        for i in 0..100 {
            let sid = format!("b_{}", i);
            let ev1 = FunnelEvent::new(&sid, "visit", 100).with_property("variant", "B");
            tracker.process_event(&ev1);
            if i < 35 {
                let ev2 = FunnelEvent::new(&sid, "convert", 200).with_property("variant", "B");
                tracker.process_event(&ev2);
            }
        }

        let result = tracker.compare_segments("A", "B").unwrap();
        assert_eq!(result.total_a, 100);
        assert_eq!(result.conversions_a, 10);
        assert_eq!(result.total_b, 100);
        assert_eq!(result.conversions_b, 35);
        assert!(result.z_score.abs() > 3.0);
        assert!(result.p_value < 0.001);
        assert!(result.is_significant_95);
        assert!(result.is_significant_99);
    }

    #[test]
    fn test_13_segmented_funnel_tracker_ab_test_not_significant() {
        let mut tracker = SegmentedFunnelTracker::new(
            "variant",
            vec!["visit".to_string(), "convert".to_string()],
        );

        // Variant A: 100 visits, 20 converts (20%)
        for i in 0..100 {
            let sid = format!("a_{}", i);
            tracker
                .process_event(&FunnelEvent::new(&sid, "visit", 100).with_property("variant", "A"));
            if i < 20 {
                tracker.process_event(
                    &FunnelEvent::new(&sid, "convert", 200).with_property("variant", "A"),
                );
            }
        }

        // Variant B: 100 visits, 22 converts (22%)
        for i in 0..100 {
            let sid = format!("b_{}", i);
            tracker
                .process_event(&FunnelEvent::new(&sid, "visit", 100).with_property("variant", "B"));
            if i < 22 {
                tracker.process_event(
                    &FunnelEvent::new(&sid, "convert", 200).with_property("variant", "B"),
                );
            }
        }

        let result = tracker.compare_segments("A", "B").unwrap();
        assert!(result.p_value > 0.05);
        assert!(!result.is_significant_95);
        assert!(!result.is_significant_99);
    }

    #[test]
    fn test_14_cohort_retention_matrix() {
        let mut analyzer =
            SessionFunnelAnalyzer::new(vec!["view".to_string(), "checkout".to_string()]);

        // Cohort 1: starting at t = 500 (within window 0..1000)
        // 2 sessions, both view, 1 checkout
        analyzer.process_event(FunnelEvent::new("c1_s1", "view", 500));
        analyzer.process_event(FunnelEvent::new("c1_s1", "checkout", 600));
        analyzer.process_event(FunnelEvent::new("c1_s2", "view", 550));

        // Cohort 2: starting at t = 1500 (within window 1000..2000)
        // 1 session, views and checkouts
        analyzer.process_event(FunnelEvent::new("c2_s1", "view", 1500));
        analyzer.process_event(FunnelEvent::new("c2_s1", "checkout", 1600));

        let matrix = analyzer.cohort_retention(1000);
        assert_eq!(matrix.len(), 2);

        let cohort_0 = matrix.get(&0).unwrap();
        assert_eq!(cohort_0.len(), 2);
        assert!((cohort_0[0] - 1.0).abs() < 1e-6);
        assert!((cohort_0[1] - 0.5).abs() < 1e-6);

        let cohort_1000 = matrix.get(&1000).unwrap();
        assert_eq!(cohort_1000.len(), 2);
        assert!((cohort_1000[0] - 1.0).abs() < 1e-6);
        assert!((cohort_1000[1] - 1.0).abs() < 1e-6);
    }
}
