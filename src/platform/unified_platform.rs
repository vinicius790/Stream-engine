use std::collections::HashMap;
use std::path::Path;
use crate::connector::cdc_debezium::CdcEnvelope;
use crate::error::Result;
use crate::operator::changelog::ChangelogRecord;
use crate::platform::distributed_observability::DistributedTelemetryMesh;
use crate::platform::ingestion_lakehouse::HybridLakehousePipeline;
use crate::platform::realtime_intelligence::{MlInferenceReport, RealtimeIntelligenceHub};
use crate::platform::security_governance::{GovernedRecordOutcome, ZeroTrustGovernancePlane};
use crate::security::quota_governor::TenantPriorityClass;
use crate::sql::expr::Row;
use crate::sql::streaming_engine::{ContinuousSqlEngine, ExplainAnalyzeReport};
use crate::state::{open_disk_lsm_state_backend, DiskLsmStateBackend, IncrementalCheckpointStore, SavepointV2};
use crate::telemetry::slo_monitor::ReleaseGateVerdict;
use crate::types::Record;

#[derive(Debug, Clone)]
pub struct PlatformHealthReport {
    pub accepted_records: u64, pub denied_records: u64, pub throttled_records: u64, pub quarantined_records: u64,
    pub audit_chain_valid: bool, pub audit_merkle_root: String, pub iceberg_snapshots: u64,
    pub ml_observations: u64, pub ml_drift_events: u64, pub lsm_live_keys: usize, pub savepoints_stored: usize,
    pub latency_p50_ms: u64, pub latency_p99_ms: u64, pub release_gate: ReleaseGateVerdict,
}
pub struct StreamPlatform {
    pub governance: ZeroTrustGovernancePlane, pub lakehouse: HybridLakehousePipeline,
    pub intelligence: RealtimeIntelligenceHub, pub observability: DistributedTelemetryMesh,
    pub state_store: DiskLsmStateBackend<String, i64>, pub checkpoint_store: IncrementalCheckpointStore, next_savepoint_id: u64,
}
impl StreamPlatform {
    pub fn open(state_dir: impl AsRef<Path>, checkpoint_dir: impl AsRef<Path>, iceberg_location: impl Into<String>, master_kek: [u8; 32]) -> Result<Self> {
        Ok(Self { governance: ZeroTrustGovernancePlane::new(master_kek), lakehouse: HybridLakehousePipeline::new(4, iceberg_location, Vec::new()), intelligence: RealtimeIntelligenceHub::new(4, 4, 3)?, observability: DistributedTelemetryMesh::new(4, 64, 5_000), state_store: open_disk_lsm_state_backend(state_dir)?, checkpoint_store: IncrementalCheckpointStore::open_local(checkpoint_dir, 512, 8)?, next_savepoint_id: 1 })
    }
    pub fn onboard_tenant(&mut self, tenant_id: &str, admin_user: &str, max_eps: u64, priority: TenantPriorityClass) { self.governance.provision_tenant(tenant_id, admin_user, max_eps, 64 * 1024 * 1024, priority); }
    #[allow(clippy::too_many_arguments)]
    pub fn process_governed_event(&mut self, tenant_id: &str, user: &str, nonce: u64, record: Record<String, String>, numeric_value: i64, ml_features: &[f64], embedding: &[f32]) -> Result<(GovernedRecordOutcome, MlInferenceReport, i64)> {
        let (ts_ms, part, off) = (record.event_time.max(0) as u64, record.offset.partition, record.offset.offset);
        let cols = vec!["key".into(), "value".into(), "tenant_id".into()];
        let gov = self.governance.authorize_and_ingest(tenant_id, user, nonce, &cols, record)?;
        let state_key = format!("{tenant_id}:{}", gov.record.key);
        let prev = self.state_store.get_owned(&state_key)?.unwrap_or(0);
        let updated = prev.saturating_add(numeric_value);
        self.state_store.put(state_key.clone(), updated)?;
        let ml = self.intelligence.observe_telemetry_point(&state_key, gov.record.event_time, ml_features, numeric_value as f64, embedding, 3)?;
        let _ = self.observability.record_operator_telemetry("unified_ingest_op", part, 0.25, 1200.0, 2, ts_ms, true);
        self.observability.record_lineage(part, off, "unified_ingest_op", 0, 1000, nonce);
        Ok((gov, ml, updated))
    }
    pub fn ingest_cdc_and_commit_iceberg(&mut self, event: CdcEnvelope, parquet_path: &str, region: &str) -> Result<Vec<ChangelogRecord<String, HashMap<String, String>>>> {
        let ts = event.ts_ms as i64; let key = event.key.clone().unwrap_or_else(|| "cdc-key".into());
        let changes = self.lakehouse.apply_cdc_event(event)?;
        let _ = self.lakehouse.commit_iceberg_batch(parquet_path, region, changes.len().max(1) as u64, 4096, &key, &key, ts)?;
        Ok(changes)
    }
    pub fn execute_streaming_sql(&self, sql: &str, rows: &[Row]) -> Result<ExplainAnalyzeReport> { ContinuousSqlEngine::compile(sql)?.explain_analyze(rows) }
    pub fn create_incremental_savepoint(&mut self, watermark_ms: i64) -> Result<SavepointV2> {
        self.state_store.flush()?; let live_entries = self.state_store.range_scan_raw(&[], &[])?;
        let sp_id = self.next_savepoint_id; self.next_savepoint_id += 1;
        let mut sp = SavepointV2::new(sp_id, watermark_ms, 128, 4, Some(watermark_ms), HashMap::from([(0, self.governance.accepted_records)]));
        sp.insert_operator_entries("unified_state_op", live_entries)?;
        let _ = self.checkpoint_store.save(&sp)?; Ok(sp)
    }
    pub fn health_report(&mut self, now_ms: u64) -> Result<PlatformHealthReport> {
        let pct = self.observability.hdr_percentiles();
        Ok(PlatformHealthReport { accepted_records: self.governance.accepted_records, denied_records: self.governance.denied_records, throttled_records: self.governance.throttled_records, quarantined_records: self.governance.quarantined_records, audit_chain_valid: self.governance.verify_audit_chain(), audit_merkle_root: self.governance.merkle_root_hex(), iceberg_snapshots: self.lakehouse.committed_snapshots, ml_observations: self.intelligence.observations, ml_drift_events: self.intelligence.drift_events, lsm_live_keys: self.state_store.count_live_keys()?, savepoints_stored: self.checkpoint_store.list_ids()?.len(), latency_p50_ms: pct.p50, latency_p99_ms: pct.p99, release_gate: self.observability.evaluate_release_gate(now_ms) })
    }
}
