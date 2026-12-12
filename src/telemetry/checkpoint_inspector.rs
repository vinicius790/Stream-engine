//! Checkpoint Inspector, Alignment Skew Analyzer, and Unaligned Advisor
//!
//! Provides enterprise-grade checkpoint telemetry, diagnostic inspection, and recovery planning
//! for streaming engines based on Chandy-Lamport distributed snapshots.
//!
//! Key capabilities:
//! - **Checkpoint Anomaly Detection**: identifies excessive alignment skews, slow asynchronous
//!   uploads, and sudden state size growth spikes.
//! - **Unaligned Checkpoints Advisor (FLIP-76)**: evaluates whether transitioning from aligned
//!   to unaligned snapshots decreases snapshot duration given in-flight buffer sizes and storage bandwidth.
//! - **Subtask Barrier Tracker**: records multi-channel barrier arrivals, measuring inter-channel skew
//!   and buffered records per input channel.
//! - **Recovery Time Objective (RTO) Estimator**: models cold-start state download and WAL replay
//!   duration to predict failure recovery bounds and disk capacity exhaustion.
//! - **Interval Duty-Cycle Optimizer**: suggests optimal checkpoint intervals ensuring checkpoint
//!   overhead stays strictly below a target duty-cycle ratio.

use serde::{Deserialize, Serialize};
use std::collections::{HashMap, VecDeque};

/// Per-operator checkpoint duration and state metrics.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OperatorCheckpointStats {
    pub operator_id: String,
    pub subtask_index: usize,
    pub alignment_duration_ms: u64,
    pub sync_duration_ms: u64,
    pub async_duration_ms: u64,
    pub state_size_bytes: u64,
    pub in_flight_bytes: u64,
}

impl OperatorCheckpointStats {
    pub fn new(
        operator_id: impl Into<String>,
        subtask_index: usize,
        alignment_duration_ms: u64,
        sync_duration_ms: u64,
        async_duration_ms: u64,
        state_size_bytes: u64,
        in_flight_bytes: u64,
    ) -> Self {
        Self {
            operator_id: operator_id.into(),
            subtask_index,
            alignment_duration_ms,
            sync_duration_ms,
            async_duration_ms,
            state_size_bytes,
            in_flight_bytes,
        }
    }

    pub fn total_duration_ms(&self) -> u64 {
        self.alignment_duration_ms + self.sync_duration_ms + self.async_duration_ms
    }
}

/// Comprehensive telemetry record for an individual checkpoint execution.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CheckpointTrace {
    pub checkpoint_id: u64,
    pub trigger_timestamp_ms: u64,
    pub end_to_end_duration_ms: u64,
    pub alignment_duration_ms: u64,
    pub sync_duration_ms: u64,
    pub async_duration_ms: u64,
    pub total_state_bytes: u64,
    pub in_flight_channel_bytes: u64,
    pub succeeded: bool,
    pub operator_stats: Vec<OperatorCheckpointStats>,
}

impl CheckpointTrace {
    #[allow(clippy::too_many_arguments)] // flat constructor mirrors the public trace fields
    pub fn new(
        checkpoint_id: u64,
        trigger_timestamp_ms: u64,
        end_to_end_duration_ms: u64,
        alignment_duration_ms: u64,
        sync_duration_ms: u64,
        async_duration_ms: u64,
        total_state_bytes: u64,
        in_flight_channel_bytes: u64,
        succeeded: bool,
        operator_stats: Vec<OperatorCheckpointStats>,
    ) -> Self {
        Self {
            checkpoint_id,
            trigger_timestamp_ms,
            end_to_end_duration_ms,
            alignment_duration_ms,
            sync_duration_ms,
            async_duration_ms,
            total_state_bytes,
            in_flight_channel_bytes,
            succeeded,
            operator_stats,
        }
    }

    pub fn slowest_operator(&self) -> Option<&OperatorCheckpointStats> {
        self.operator_stats
            .iter()
            .max_by_key(|op| op.async_duration_ms)
    }

    pub fn total_in_flight_bytes(&self) -> u64 {
        if self.in_flight_channel_bytes > 0 {
            self.in_flight_channel_bytes
        } else {
            self.operator_stats
                .iter()
                .map(|op| op.in_flight_bytes)
                .sum()
        }
    }
}

/// Detected anomalies during checkpoint execution.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum CheckpointAnomaly {
    ExcessiveAlignmentSkew {
        alignment_ms: u64,
        buffered_bytes: u64,
    },
    SlowAsyncUpload {
        async_ms: u64,
        slowest_operator: String,
    },
    RapidStateGrowth {
        prev_bytes: u64,
        curr_bytes: u64,
    },
    CheckpointFailed,
}

/// Recommendation on whether to execute aligned, unaligned, or timeout-fallback checkpoints.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum CheckpointModeRecommendation {
    StayAligned {
        reason: String,
        alignment_overhead_ms: u64,
    },
    SwitchToUnaligned {
        reason: String,
        estimated_alignment_savings_ms: u64,
        estimated_extra_upload_ms: u64,
        net_time_savings_ms: u64,
    },
    EnableAlignedWithTimeout {
        recommended_timeout_ms: u64,
        reason: String,
    },
}

/// Industrial advisor analyzing the trade-off between alignment delay and in-flight state persistence (FLIP-76).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UnalignedCheckpointsAdvisor {
    pub storage_write_throughput_bytes_per_ms: f64,
    pub min_alignment_skew_ms: u64,
    pub alignment_ratio_threshold: f64,
    pub timeout_candidate_ms: u64,
}

impl Default for UnalignedCheckpointsAdvisor {
    fn default() -> Self {
        Self::new(150.0)
    }
}

impl UnalignedCheckpointsAdvisor {
    pub fn new(storage_write_throughput_mb_ps: f64) -> Self {
        let bytes_per_ms = (storage_write_throughput_mb_ps * 1024.0 * 1024.0) / 1000.0;
        Self {
            storage_write_throughput_bytes_per_ms: bytes_per_ms.max(1.0),
            min_alignment_skew_ms: 1_000,
            alignment_ratio_threshold: 0.35,
            timeout_candidate_ms: 2_000,
        }
    }

    pub fn with_thresholds(
        mut self,
        min_alignment_skew_ms: u64,
        alignment_ratio_threshold: f64,
        timeout_candidate_ms: u64,
    ) -> Self {
        self.min_alignment_skew_ms = min_alignment_skew_ms;
        self.alignment_ratio_threshold = alignment_ratio_threshold;
        self.timeout_candidate_ms = timeout_candidate_ms;
        self
    }

    pub fn recommend_mode(&self, trace: &CheckpointTrace) -> CheckpointModeRecommendation {
        if !trace.succeeded {
            return CheckpointModeRecommendation::StayAligned {
                reason: "Checkpoint failed; maintain current mode until stability is restored"
                    .to_string(),
                alignment_overhead_ms: trace.alignment_duration_ms,
            };
        }

        let in_flight = trace.total_in_flight_bytes();
        let estimated_extra_upload_ms =
            (in_flight as f64 / self.storage_write_throughput_bytes_per_ms).ceil() as u64;
        let alignment_ms = trace.alignment_duration_ms;

        let total_duration = trace.end_to_end_duration_ms.max(1);
        let alignment_ratio = alignment_ms as f64 / total_duration as f64;

        if alignment_ms < self.min_alignment_skew_ms
            && alignment_ratio < self.alignment_ratio_threshold
        {
            return CheckpointModeRecommendation::StayAligned {
                reason: "Alignment latency is minimal; unaligned snapshots would add unnecessary I/O overhead".to_string(),
                alignment_overhead_ms: alignment_ms,
            };
        }

        if alignment_ms > estimated_extra_upload_ms {
            let net_savings = alignment_ms - estimated_extra_upload_ms;
            // Unaligned snapshots also grow checkpoint size and recovery replay, so the net gain must be
            // material in absolute (>= 200ms) and relative terms (>= half of the alignment wait).
            if net_savings >= 200 && net_savings >= alignment_ms / 2 {
                return CheckpointModeRecommendation::SwitchToUnaligned {
                    reason: format!(
                        "Alignment skew ({}ms) significantly exceeds extra in-flight upload time ({}ms). Net time savings: {}ms",
                        alignment_ms, estimated_extra_upload_ms, net_savings
                    ),
                    estimated_alignment_savings_ms: alignment_ms,
                    estimated_extra_upload_ms,
                    net_time_savings_ms: net_savings,
                };
            }
        }

        if alignment_ms >= self.min_alignment_skew_ms {
            let timeout = (alignment_ms / 2).max(500).min(self.timeout_candidate_ms);
            CheckpointModeRecommendation::EnableAlignedWithTimeout {
                recommended_timeout_ms: timeout,
                reason: format!(
                    "Alignment skew is noticeable ({}ms) but extra in-flight upload ({}ms) degrades net savings. Use aligned-with-timeout fallback",
                    alignment_ms, estimated_extra_upload_ms
                ),
            }
        } else {
            CheckpointModeRecommendation::StayAligned {
                reason: "In-flight channel persistence cost exceeds alignment wait benefit"
                    .to_string(),
                alignment_overhead_ms: alignment_ms,
            }
        }
    }
}

/// Telemetry detailing multi-channel barrier alignment progress and skew.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChannelAlignmentMetrics {
    pub checkpoint_id: u64,
    pub subtask_id: String,
    pub total_channels: usize,
    pub received_barriers: usize,
    pub first_barrier_ts: u64,
    pub latest_barrier_ts: u64,
    pub alignment_skew_ms: u64,
    pub total_buffered_bytes: u64,
    pub channel_latencies: HashMap<usize, u64>,
}

impl ChannelAlignmentMetrics {
    pub fn is_fully_aligned(&self) -> bool {
        self.received_barriers >= self.total_channels
    }
}

#[derive(Debug, Clone)]
struct InProgressAlignment {
    checkpoint_id: u64,
    subtask_id: String,
    total_channels: usize,
    first_barrier_ts: u64,
    latest_barrier_ts: u64,
    total_buffered_bytes: u64,
    channel_arrivals: HashMap<usize, u64>,
}

/// Tracks barrier arrivals across input channels for operator subtasks.
#[derive(Debug, Clone)]
pub struct SubtaskBarrierTracker {
    active_alignments: HashMap<(u64, String), InProgressAlignment>,
    completed_history: VecDeque<ChannelAlignmentMetrics>,
    max_history: usize,
}

impl SubtaskBarrierTracker {
    pub fn new(max_history: usize) -> Self {
        Self {
            active_alignments: HashMap::new(),
            completed_history: VecDeque::new(),
            max_history: max_history.max(10),
        }
    }

    pub fn record_barrier_arrival(
        &mut self,
        checkpoint_id: u64,
        subtask_id: &str,
        channel_index: usize,
        total_channels: usize,
        arrival_ts: u64,
        buffered_bytes: u64,
    ) -> Option<ChannelAlignmentMetrics> {
        let key = (checkpoint_id, subtask_id.to_string());
        let entry = self
            .active_alignments
            .entry(key.clone())
            .or_insert_with(|| InProgressAlignment {
                checkpoint_id,
                subtask_id: subtask_id.to_string(),
                total_channels,
                first_barrier_ts: arrival_ts,
                latest_barrier_ts: arrival_ts,
                total_buffered_bytes: 0,
                channel_arrivals: HashMap::new(),
            });

        if let std::collections::hash_map::Entry::Vacant(slot) =
            entry.channel_arrivals.entry(channel_index)
        {
            slot.insert(arrival_ts);
            entry.total_buffered_bytes += buffered_bytes;
            if arrival_ts > entry.latest_barrier_ts {
                entry.latest_barrier_ts = arrival_ts;
            }
            if arrival_ts < entry.first_barrier_ts {
                entry.first_barrier_ts = arrival_ts;
            }
        }

        if entry.channel_arrivals.len() >= entry.total_channels {
            let in_progress = self.active_alignments.remove(&key)?;
            let first = in_progress.first_barrier_ts;
            let mut channel_latencies = HashMap::new();
            for (ch, ts) in &in_progress.channel_arrivals {
                channel_latencies.insert(*ch, ts.saturating_sub(first));
            }
            let metrics = ChannelAlignmentMetrics {
                checkpoint_id: in_progress.checkpoint_id,
                subtask_id: in_progress.subtask_id,
                total_channels: in_progress.total_channels,
                received_barriers: in_progress.channel_arrivals.len(),
                first_barrier_ts: in_progress.first_barrier_ts,
                latest_barrier_ts: in_progress.latest_barrier_ts,
                alignment_skew_ms: in_progress
                    .latest_barrier_ts
                    .saturating_sub(in_progress.first_barrier_ts),
                total_buffered_bytes: in_progress.total_buffered_bytes,
                channel_latencies,
            };

            self.completed_history.push_back(metrics.clone());
            if self.completed_history.len() > self.max_history {
                self.completed_history.pop_front();
            }
            Some(metrics)
        } else {
            None
        }
    }

    pub fn completed_history(&self) -> &VecDeque<ChannelAlignmentMetrics> {
        &self.completed_history
    }

    pub fn active_alignments_count(&self) -> usize {
        self.active_alignments.len()
    }

    pub fn prune_older_than(&mut self, min_checkpoint_id: u64) {
        self.active_alignments
            .retain(|(chk_id, _), _| *chk_id >= min_checkpoint_id);
    }
}

/// Breakdown of the recovery duration across storage download, WAL replay, and container startup.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RtoBreakdown {
    pub state_download_ms: u64,
    pub wal_replay_ms: u64,
    pub base_init_overhead_ms: u64,
    pub total_estimated_rto_ms: u64,
    pub meets_sla: bool,
}

/// Recovery Time Objective (RTO) estimator and disk saturation modeler.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RecoveryTimeObjectiveEstimator {
    pub storage_read_bandwidth_bytes_per_sec: f64,
    pub wal_replay_rate_bytes_per_sec: f64,
    pub task_initialization_overhead_ms: u64,
    pub target_sla_ms: u64,
}

impl Default for RecoveryTimeObjectiveEstimator {
    fn default() -> Self {
        Self::new(250.0, 100.0, 5_000, 30_000)
    }
}

impl RecoveryTimeObjectiveEstimator {
    pub fn new(
        storage_read_mb_ps: f64,
        wal_replay_mb_ps: f64,
        task_initialization_overhead_ms: u64,
        target_sla_ms: u64,
    ) -> Self {
        Self {
            storage_read_bandwidth_bytes_per_sec: (storage_read_mb_ps * 1024.0 * 1024.0)
                .max(1024.0),
            wal_replay_rate_bytes_per_sec: (wal_replay_mb_ps * 1024.0 * 1024.0).max(1024.0),
            task_initialization_overhead_ms,
            target_sla_ms,
        }
    }

    pub fn estimate_rto_ms(&self, state_size_bytes: u64, wal_bytes: u64) -> u64 {
        let download_sec = state_size_bytes as f64 / self.storage_read_bandwidth_bytes_per_sec;
        let replay_sec = wal_bytes as f64 / self.wal_replay_rate_bytes_per_sec;
        let download_ms = (download_sec * 1000.0).ceil() as u64;
        let replay_ms = (replay_sec * 1000.0).ceil() as u64;
        self.task_initialization_overhead_ms + download_ms + replay_ms
    }

    pub fn detailed_rto_breakdown(&self, state_size_bytes: u64, wal_bytes: u64) -> RtoBreakdown {
        let download_sec = state_size_bytes as f64 / self.storage_read_bandwidth_bytes_per_sec;
        let replay_sec = wal_bytes as f64 / self.wal_replay_rate_bytes_per_sec;
        let download_ms = (download_sec * 1000.0).ceil() as u64;
        let replay_ms = (replay_sec * 1000.0).ceil() as u64;
        let total = self.task_initialization_overhead_ms + download_ms + replay_ms;
        RtoBreakdown {
            state_download_ms: download_ms,
            wal_replay_ms: replay_ms,
            base_init_overhead_ms: self.task_initialization_overhead_ms,
            total_estimated_rto_ms: total,
            meets_sla: total <= self.target_sla_ms,
        }
    }

    pub fn estimate_disk_exhaustion_seconds(
        &self,
        current_bytes: u64,
        growth_rate_bytes_per_sec: f64,
        capacity_bytes: u64,
    ) -> Option<u64> {
        if growth_rate_bytes_per_sec <= 0.0 || current_bytes >= capacity_bytes {
            return if current_bytes >= capacity_bytes {
                Some(0)
            } else {
                None
            };
        }
        let remaining_bytes = capacity_bytes - current_bytes;
        let seconds = (remaining_bytes as f64 / growth_rate_bytes_per_sec).floor() as u64;
        Some(seconds)
    }
}

/// Enterprise checkpoint inspector diagnosing execution traces, anomalies, and interval optimizations.
pub struct CheckpointInspector {
    traces: Vec<CheckpointTrace>,
    max_history: usize,
    alignment_skew_threshold_ms: u64,
    buffered_bytes_skew_threshold: u64,
    slow_async_threshold_ms: u64,
    state_growth_ratio_threshold: f64,
    recent_growth_samples: VecDeque<u64>,
    advisor: UnalignedCheckpointsAdvisor,
    barrier_tracker: SubtaskBarrierTracker,
    rto_estimator: RecoveryTimeObjectiveEstimator,
}

impl CheckpointInspector {
    pub fn new(max_history: usize) -> Self {
        Self {
            traces: Vec::new(),
            max_history: max_history.max(10),
            alignment_skew_threshold_ms: 2_000,
            buffered_bytes_skew_threshold: 10 * 1024 * 1024,
            slow_async_threshold_ms: 5_000,
            state_growth_ratio_threshold: 0.50,
            recent_growth_samples: VecDeque::new(),
            advisor: UnalignedCheckpointsAdvisor::default(),
            barrier_tracker: SubtaskBarrierTracker::new(max_history),
            rto_estimator: RecoveryTimeObjectiveEstimator::default(),
        }
    }

    pub fn with_thresholds(
        mut self,
        alignment_skew_threshold_ms: u64,
        buffered_bytes_skew_threshold: u64,
        slow_async_threshold_ms: u64,
        state_growth_ratio_threshold: f64,
    ) -> Self {
        self.alignment_skew_threshold_ms = alignment_skew_threshold_ms;
        self.buffered_bytes_skew_threshold = buffered_bytes_skew_threshold;
        self.slow_async_threshold_ms = slow_async_threshold_ms;
        self.state_growth_ratio_threshold = state_growth_ratio_threshold;
        self
    }

    pub fn record_trace(&mut self, trace: CheckpointTrace) -> Vec<CheckpointAnomaly> {
        let mut anomalies = Vec::new();

        if !trace.succeeded {
            anomalies.push(CheckpointAnomaly::CheckpointFailed);
        }

        if trace.alignment_duration_ms > self.alignment_skew_threshold_ms {
            anomalies.push(CheckpointAnomaly::ExcessiveAlignmentSkew {
                alignment_ms: trace.alignment_duration_ms,
                buffered_bytes: trace.in_flight_channel_bytes,
            });
        }

        if trace.async_duration_ms > self.slow_async_threshold_ms {
            let slowest_op = trace
                .slowest_operator()
                .map(|op| op.operator_id.clone())
                .unwrap_or_else(|| "unknown_operator".to_string());
            anomalies.push(CheckpointAnomaly::SlowAsyncUpload {
                async_ms: trace.async_duration_ms,
                slowest_operator: slowest_op,
            });
        }

        if let Some(prev) = self.traces.last() {
            if prev.total_state_bytes > 0 && trace.total_state_bytes > prev.total_state_bytes {
                let delta = trace.total_state_bytes - prev.total_state_bytes;
                let ratio = delta as f64 / prev.total_state_bytes as f64;
                if ratio > self.state_growth_ratio_threshold {
                    anomalies.push(CheckpointAnomaly::RapidStateGrowth {
                        prev_bytes: prev.total_state_bytes,
                        curr_bytes: trace.total_state_bytes,
                    });
                }
            }
        }

        self.recent_growth_samples
            .push_back(trace.total_state_bytes);
        if self.recent_growth_samples.len() > self.max_history {
            self.recent_growth_samples.pop_front();
        }

        self.traces.push(trace);
        if self.traces.len() > self.max_history {
            self.traces.remove(0);
        }

        anomalies
    }

    pub fn success_rate(&self) -> f64 {
        if self.traces.is_empty() {
            return 1.0;
        }
        let successful = self.traces.iter().filter(|t| t.succeeded).count();
        successful as f64 / self.traces.len() as f64
    }

    pub fn avg_end_to_end_ms(&self) -> f64 {
        if self.traces.is_empty() {
            return 0.0;
        }
        let total: u64 = self.traces.iter().map(|t| t.end_to_end_duration_ms).sum();
        total as f64 / self.traces.len() as f64
    }

    pub fn state_growth_rate(&self) -> f64 {
        if self.traces.len() < 2 {
            return 0.0;
        }
        let first = self
            .traces
            .first()
            .map(|t| t.total_state_bytes)
            .unwrap_or(0);
        let last = self.traces.last().map(|t| t.total_state_bytes).unwrap_or(0);
        if last >= first {
            (last - first) as f64 / (self.traces.len() - 1) as f64
        } else {
            0.0
        }
    }

    pub fn history(&self) -> &[CheckpointTrace] {
        &self.traces
    }

    pub fn recommend_checkpoint_interval_ms(
        &self,
        max_duty_cycle_ratio: f64,
        min_pause_ms: u64,
    ) -> u64 {
        if self.traces.is_empty() {
            return 30_000;
        }
        let avg_duration = self.avg_end_to_end_ms();
        let safe_duty_cycle = max_duty_cycle_ratio.clamp(0.01, 0.90);
        let duty_interval = (avg_duration / safe_duty_cycle).ceil() as u64;
        let min_pause_interval = (avg_duration.ceil() as u64) + min_pause_ms;
        duty_interval.max(min_pause_interval)
    }

    pub fn advisor(&self) -> &UnalignedCheckpointsAdvisor {
        &self.advisor
    }

    pub fn advisor_mut(&mut self) -> &mut UnalignedCheckpointsAdvisor {
        &mut self.advisor
    }

    pub fn barrier_tracker(&self) -> &SubtaskBarrierTracker {
        &self.barrier_tracker
    }

    pub fn barrier_tracker_mut(&mut self) -> &mut SubtaskBarrierTracker {
        &mut self.barrier_tracker
    }

    pub fn rto_estimator(&self) -> &RecoveryTimeObjectiveEstimator {
        &self.rto_estimator
    }

    pub fn rto_estimator_mut(&mut self) -> &mut RecoveryTimeObjectiveEstimator {
        &mut self.rto_estimator
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_checkpoint_inspector_basic_metrics() {
        let mut inspector = CheckpointInspector::new(10);
        assert_eq!(inspector.success_rate(), 1.0);
        assert_eq!(inspector.avg_end_to_end_ms(), 0.0);
        assert_eq!(inspector.state_growth_rate(), 0.0);

        let trace1 = CheckpointTrace::new(1, 1000, 500, 50, 10, 440, 1_000_000, 0, true, vec![]);
        let trace2 = CheckpointTrace::new(2, 2000, 700, 60, 15, 625, 1_500_000, 0, true, vec![]);

        let a1 = inspector.record_trace(trace1);
        let a2 = inspector.record_trace(trace2);

        assert!(a1.is_empty());
        assert!(a2.is_empty());
        assert_eq!(inspector.history().len(), 2);
        assert_eq!(inspector.success_rate(), 1.0);
        assert_eq!(inspector.avg_end_to_end_ms(), 600.0);
        assert_eq!(inspector.state_growth_rate(), 500_000.0);
    }

    #[test]
    fn test_anomaly_excessive_alignment_skew() {
        let mut inspector =
            CheckpointInspector::new(10).with_thresholds(1_500, 5_000_000, 5_000, 0.5);
        let trace = CheckpointTrace::new(
            1,
            1000,
            3_000,
            2_200,
            100,
            700,
            10_000_000,
            8_000_000,
            true,
            vec![],
        );
        let anomalies = inspector.record_trace(trace);

        assert_eq!(anomalies.len(), 1);
        match &anomalies[0] {
            CheckpointAnomaly::ExcessiveAlignmentSkew {
                alignment_ms,
                buffered_bytes,
            } => {
                assert_eq!(*alignment_ms, 2_200);
                assert_eq!(*buffered_bytes, 8_000_000);
            }
            _ => panic!("Expected ExcessiveAlignmentSkew anomaly"),
        }
    }

    #[test]
    fn test_anomaly_slow_async_upload() {
        let mut inspector =
            CheckpointInspector::new(10).with_thresholds(2_000, 10_000_000, 3_000, 0.5);
        let ops = vec![
            OperatorCheckpointStats::new("source_kafka", 0, 10, 5, 200, 1_000, 0),
            OperatorCheckpointStats::new("stateful_join", 0, 20, 10, 4_500, 50_000_000, 0),
        ];
        let trace = CheckpointTrace::new(1, 1000, 5_000, 50, 20, 4_930, 50_000_000, 0, true, ops);
        let anomalies = inspector.record_trace(trace);

        assert_eq!(anomalies.len(), 1);
        match &anomalies[0] {
            CheckpointAnomaly::SlowAsyncUpload {
                async_ms,
                slowest_operator,
            } => {
                assert_eq!(*async_ms, 4_930);
                assert_eq!(slowest_operator, "stateful_join");
            }
            _ => panic!("Expected SlowAsyncUpload anomaly"),
        }
    }

    #[test]
    fn test_anomaly_rapid_state_growth() {
        let mut inspector =
            CheckpointInspector::new(10).with_thresholds(2_000, 10_000_000, 5_000, 0.40);
        let trace1 = CheckpointTrace::new(1, 1000, 500, 10, 10, 480, 100_000_000, 0, true, vec![]);
        let trace2 = CheckpointTrace::new(2, 2000, 800, 10, 10, 780, 160_000_000, 0, true, vec![]);

        inspector.record_trace(trace1);
        let anomalies = inspector.record_trace(trace2);

        assert_eq!(anomalies.len(), 1);
        match &anomalies[0] {
            CheckpointAnomaly::RapidStateGrowth {
                prev_bytes,
                curr_bytes,
            } => {
                assert_eq!(*prev_bytes, 100_000_000);
                assert_eq!(*curr_bytes, 160_000_000);
            }
            _ => panic!("Expected RapidStateGrowth anomaly"),
        }
    }

    #[test]
    fn test_anomaly_checkpoint_failed() {
        let mut inspector = CheckpointInspector::new(10);
        let trace = CheckpointTrace::new(1, 1000, 10_000, 0, 0, 0, 0, 0, false, vec![]);
        let anomalies = inspector.record_trace(trace);

        assert_eq!(anomalies.len(), 1);
        assert_eq!(anomalies[0], CheckpointAnomaly::CheckpointFailed);
        assert_eq!(inspector.success_rate(), 0.0);
    }

    #[test]
    fn test_advisor_stay_aligned_when_alignment_is_fast() {
        let advisor = UnalignedCheckpointsAdvisor::new(100.0);
        let trace = CheckpointTrace::new(
            1,
            1000,
            2_000,
            150,
            50,
            1_800,
            50_000_000,
            500_000,
            true,
            vec![],
        );
        let rec = advisor.recommend_mode(&trace);

        match rec {
            CheckpointModeRecommendation::StayAligned {
                alignment_overhead_ms,
                ..
            } => {
                assert_eq!(alignment_overhead_ms, 150);
            }
            _ => panic!("Expected StayAligned recommendation"),
        }
    }

    #[test]
    fn test_advisor_switch_to_unaligned_when_skew_severe_and_bandwidth_high() {
        let advisor = UnalignedCheckpointsAdvisor::new(200.0);
        let trace = CheckpointTrace::new(
            1,
            1000,
            6_000,
            4_500,
            100,
            1_400,
            200_000_000,
            2_000_000,
            true,
            vec![],
        );
        let rec = advisor.recommend_mode(&trace);

        match rec {
            CheckpointModeRecommendation::SwitchToUnaligned {
                estimated_alignment_savings_ms,
                net_time_savings_ms,
                ..
            } => {
                assert_eq!(estimated_alignment_savings_ms, 4_500);
                assert!(net_time_savings_ms > 4_000);
            }
            _ => panic!("Expected SwitchToUnaligned recommendation"),
        }
    }

    #[test]
    fn test_advisor_stay_aligned_when_inflight_data_too_large() {
        let advisor = UnalignedCheckpointsAdvisor::new(50.0);
        let trace = CheckpointTrace::new(
            1,
            1000,
            3_000,
            1_100,
            50,
            1_850,
            100_000_000,
            150_000_000,
            true,
            vec![],
        );
        let rec = advisor.recommend_mode(&trace);

        match rec {
            CheckpointModeRecommendation::StayAligned { .. } => {}
            CheckpointModeRecommendation::EnableAlignedWithTimeout { .. } => {}
            _ => panic!(
                "Expected StayAligned or AlignedWithTimeout when in-flight data is excessive"
            ),
        }
    }

    #[test]
    fn test_advisor_aligned_with_timeout() {
        let advisor = UnalignedCheckpointsAdvisor::new(50.0).with_thresholds(1_000, 0.20, 2_500);
        let trace = CheckpointTrace::new(
            1,
            1000,
            5_000,
            1_800,
            50,
            3_150,
            100_000_000,
            80_000_000,
            true,
            vec![],
        );
        let rec = advisor.recommend_mode(&trace);

        match rec {
            CheckpointModeRecommendation::EnableAlignedWithTimeout {
                recommended_timeout_ms,
                ..
            } => {
                assert!(recommended_timeout_ms >= 500);
                assert!(recommended_timeout_ms <= 2_500);
            }
            _ => panic!("Expected EnableAlignedWithTimeout"),
        }
    }

    #[test]
    fn test_subtask_barrier_tracker_single_channel() {
        let mut tracker = SubtaskBarrierTracker::new(10);
        let res = tracker.record_barrier_arrival(100, "filter_op", 0, 1, 10_000, 500);

        assert!(res.is_some());
        let metrics = res.unwrap();
        assert_eq!(metrics.alignment_skew_ms, 0);
        assert_eq!(metrics.total_buffered_bytes, 500);
        assert!(metrics.is_fully_aligned());
    }

    #[test]
    fn test_subtask_barrier_tracker_multi_channel_skew() {
        let mut tracker = SubtaskBarrierTracker::new(10);
        let op = "hash_join";

        let r1 = tracker.record_barrier_arrival(101, op, 0, 3, 5_000, 1_000);
        assert!(r1.is_none());
        assert_eq!(tracker.active_alignments_count(), 1);

        let r2 = tracker.record_barrier_arrival(101, op, 1, 3, 5_600, 2_000);
        assert!(r2.is_none());

        let r3 = tracker.record_barrier_arrival(101, op, 2, 3, 6_800, 4_000);
        assert!(r3.is_some());

        let metrics = r3.unwrap();
        assert_eq!(metrics.alignment_skew_ms, 1_800);
        assert_eq!(metrics.total_buffered_bytes, 7_000);
        assert_eq!(metrics.channel_latencies.get(&0), Some(&0));
        assert_eq!(metrics.channel_latencies.get(&1), Some(&600));
        assert_eq!(metrics.channel_latencies.get(&2), Some(&1_800));
        assert_eq!(tracker.active_alignments_count(), 0);
        assert_eq!(tracker.completed_history().len(), 1);
    }

    #[test]
    fn test_rto_estimator_breakdown_and_sla() {
        let rto = RecoveryTimeObjectiveEstimator::new(200.0, 100.0, 4_000, 15_000);

        let state_bytes = 400 * 1024 * 1024; // 400MB
        let wal_bytes = 100 * 1024 * 1024; // 100MB

        let est_ms = rto.estimate_rto_ms(state_bytes, wal_bytes);
        assert_eq!(est_ms, 4_000 + 2_000 + 1_000);

        let breakdown = rto.detailed_rto_breakdown(state_bytes, wal_bytes);
        assert_eq!(breakdown.state_download_ms, 2_000);
        assert_eq!(breakdown.wal_replay_ms, 1_000);
        assert_eq!(breakdown.base_init_overhead_ms, 4_000);
        assert_eq!(breakdown.total_estimated_rto_ms, 7_000);
        assert!(breakdown.meets_sla);
    }

    #[test]
    fn test_rto_disk_exhaustion_forecast() {
        let rto = RecoveryTimeObjectiveEstimator::default();
        let capacity = 1_000_000_000;
        let current = 400_000_000;
        let growth_rate = 100_000_000.0;

        let seconds = rto.estimate_disk_exhaustion_seconds(current, growth_rate, capacity);
        assert_eq!(seconds, Some(6));

        let full_seconds =
            rto.estimate_disk_exhaustion_seconds(capacity + 1, growth_rate, capacity);
        assert_eq!(full_seconds, Some(0));

        let zero_growth = rto.estimate_disk_exhaustion_seconds(current, 0.0, capacity);
        assert_eq!(zero_growth, None);
    }

    #[test]
    fn test_recommend_checkpoint_interval_duty_cycle() {
        let mut inspector = CheckpointInspector::new(10);
        let trace1 =
            CheckpointTrace::new(1, 1000, 2_000, 200, 100, 1_700, 10_000_000, 0, true, vec![]);
        let trace2 =
            CheckpointTrace::new(2, 5000, 2_000, 200, 100, 1_700, 10_000_000, 0, true, vec![]);
        inspector.record_trace(trace1);
        inspector.record_trace(trace2);

        let rec_interval = inspector.recommend_checkpoint_interval_ms(0.10, 5_000);
        assert_eq!(rec_interval, 20_000);

        let rec_interval_tight = inspector.recommend_checkpoint_interval_ms(0.50, 10_000);
        assert_eq!(rec_interval_tight, 12_000);
    }
}
