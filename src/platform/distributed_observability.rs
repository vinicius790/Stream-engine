use std::collections::HashMap;
use crate::error::Result;
use crate::runtime::credit_flow::{CreditChannel, NetworkBufferPool};
use crate::runtime::savepoint_migrator::{OperatorMigrationPolicy, OperatorUid, SavepointMigrator, SchemaMigrationGraph, TopologyEvolutionReport};
use crate::runtime::watermark_aligner::{MultiChannelWatermarkAligner, WatermarkAlignReport};
use crate::telemetry::backpressure_sampler::{BackpressureLevel, BackpressureSampler, DagEdge, LittlesLawEstimator, LittlesLawReport, OperatorDiagnosis, SubtaskSample};
use crate::telemetry::checkpoint_inspector::{CheckpointAnomaly, CheckpointInspector, CheckpointTrace, RecoveryTimeObjectiveEstimator, RtoBreakdown, SubtaskBarrierTracker};
use crate::telemetry::lineage_profiler::{FlamegraphProfiler, LineageEdge, LineageTracker};
use crate::telemetry::slo_monitor::{HdrLatencyHistogram, HdrPercentiles, MultiWindowBurnAlert, ReleaseGatePolicy, ReleaseGateVerdict, SloBurnRateMonitor, SloRegistry};

pub struct DistributedTelemetryMesh {
    pub buffer_pool: NetworkBufferPool, pub watermark_aligner: MultiChannelWatermarkAligner,
    pub backpressure: BackpressureSampler, pub littles_law: LittlesLawEstimator,
    pub checkpoint_inspector: CheckpointInspector, pub barrier_tracker: SubtaskBarrierTracker, pub rto_estimator: RecoveryTimeObjectiveEstimator,
    pub lineage: LineageTracker, pub profiler: FlamegraphProfiler,
    pub slo_registry: SloRegistry, pub latency_hdr: HdrLatencyHistogram, pub release_policy: ReleaseGatePolicy,
    pub schema_graph: SchemaMigrationGraph,
}
impl DistributedTelemetryMesh {
    pub fn new(num_channels: usize, total_buffers: usize, max_drift_ms: i64) -> Self {
        let mut slo_registry = SloRegistry::new();
        slo_registry.register_monitor(SloBurnRateMonitor::new("stream_availability", 0.999, 3_600_000));
        slo_registry.register_multi_window(MultiWindowBurnAlert::default_google_sre("stream_availability", 0.999));
        Self { buffer_pool: NetworkBufferPool::new(total_buffers.max(8), 2), watermark_aligner: MultiChannelWatermarkAligner::new(num_channels.max(1), 10_000, max_drift_ms.max(100)), backpressure: BackpressureSampler::new(0.4, 0.8), littles_law: LittlesLawEstimator::new(100.0, 50.0), checkpoint_inspector: CheckpointInspector::new(128), barrier_tracker: SubtaskBarrierTracker::new(128), rto_estimator: RecoveryTimeObjectiveEstimator::new(50 * 1024 * 1024, 20 * 1024 * 1024, 250), lineage: LineageTracker::new(), profiler: FlamegraphProfiler::new(), slo_registry, latency_hdr: HdrLatencyHistogram::new(), release_policy: ReleaseGatePolicy::default_strict(), schema_graph: SchemaMigrationGraph::new() }
    }
    pub fn allocate_credit_channel<T>(&mut self) -> Result<(usize, CreditChannel<T>)> {
        let ch_id = self.buffer_pool.register_channel()?; let floating = self.buffer_pool.request_floating(ch_id, 4);
        Ok((ch_id, CreditChannel::new(self.buffer_pool.exclusive_per_channel(), floating)))
    }
    pub fn observe_channel_watermark(&mut self, channel: usize, watermark_ms: i64, processing_ms: i64) -> WatermarkAlignReport { self.watermark_aligner.update_watermark(channel, watermark_ms, processing_ms) }
    #[allow(clippy::too_many_arguments)]
    pub fn record_operator_telemetry(&mut self, operator_id: &str, subtask: u32, pool_usage_ratio: f64, throughput_eps: f64, latency_ms: u64, ts_ms: u64, success: bool) -> BackpressureLevel {
        self.backpressure.record_sample(SubtaskSample { operator_id: operator_id.to_string(), subtask_index: subtask, buffer_pool_usage: pool_usage_ratio, in_flight_buffers: (pool_usage_ratio * 32.0) as usize, capacity_buffers: 32, records_per_sec: throughput_eps, timestamp_ms: ts_ms });
        self.latency_hdr.record(latency_ms);
        self.profiler.record_sample(&["stream_platform", operator_id, "process"], latency_ms * 1000);
        self.slo_registry.record_event("stream_availability", ts_ms, success);
        self.backpressure.classify_ratio(pool_usage_ratio)
    }
    pub fn diagnose_dag(&self, edges: &[DagEdge]) -> HashMap<String, OperatorDiagnosis> { self.backpressure.diagnose_dag_edges(edges) }
    pub fn estimate_littles_law(&self, operator_id: &str, queue_depth: f64, throughput_eps: f64) -> LittlesLawReport { self.littles_law.analyze_operator(operator_id, queue_depth, throughput_eps) }
    pub fn record_checkpoint_trace(&mut self, trace: CheckpointTrace) -> Vec<CheckpointAnomaly> { self.checkpoint_inspector.record_trace(trace) }
    pub fn estimate_rto(&self, state_bytes: u64, wal_bytes: u64) -> RtoBreakdown { self.rto_estimator.detailed_rto_breakdown(state_bytes, wal_bytes) }
    pub fn record_lineage(&mut self, source_partition: u32, source_offset: u64, operator_id: &str, window_start: i64, window_end: i64, sink_txn_id: u64) { self.lineage.record_edge(LineageEdge::new(source_partition, source_offset, operator_id, window_start, window_end, sink_txn_id)); }
    pub fn validate_savepoint_migration(&self, saved_uids: &[&str], target_uids: &[&str], strict: bool) -> TopologyEvolutionReport {
        let saved: Vec<OperatorUid> = saved_uids.iter().map(|s| OperatorUid((*s).into())).collect();
        let target: Vec<OperatorUid> = target_uids.iter().map(|s| OperatorUid((*s).into())).collect();
        let policy = if strict { OperatorMigrationPolicy::strict() } else { OperatorMigrationPolicy::lenient() };
        SavepointMigrator::new().validate_topology_upgrade(&saved, &target, &policy)
    }
    pub fn evaluate_release_gate(&mut self, now_ms: u64) -> ReleaseGateVerdict {
        let evals = self.slo_registry.evaluate_all_monitors(now_ms);
        let slo_eval = evals.get("stream_availability").cloned().unwrap_or_else(|| SloBurnRateMonitor::new("stream_availability", 0.999, 3_600_000).evaluate(now_ms));
        self.release_policy.evaluate(&slo_eval, self.latency_hdr.percentiles().p99, 0)
    }
    pub fn hdr_percentiles(&self) -> HdrPercentiles { self.latency_hdr.percentiles() }
    pub fn export_flamegraph(&self) -> String { self.profiler.export_folded() }
}
