use std::collections::HashMap;
use std::time::Duration;
use crate::connector::backfill_hybrid::{HybridRecord, MultiPartitionHybridCoordinator};
use crate::connector::cdc_debezium::{CdcEnvelope, ChangelogRecord as CdcChangelog, DdlEvent, DebeziumCdcProcessor};
use crate::connector::dlq_router::{DlqEnvelope, ErrorCategory, MultiTierDlqRouter};
use crate::connector::http_webhook::{AimdConcurrencyLimiter, DecorrelatedJitterBackoff, MultiEndpointWebhookRouter};
use crate::connector::iceberg_sink::{ColumnStats, DataFileSpec, IcebergTableSink, PartitionField, PartitionTransform, TableSnapshot};
use crate::connector::lookup_cache::WTinyLfuCache;
use crate::error::{Result, StreamError};
use crate::operator::dynamic_filter::{CanaryRolloutSpec, DynamicFilterOperator, DynamicRule, FilterVerdict};
use crate::types::{Offset, Record};

pub struct HybridLakehousePipeline {
    pub hybrid_source: MultiPartitionHybridCoordinator, pub cdc: DebeziumCdcProcessor, pub dim_cache: WTinyLfuCache<String>,
    pub dynamic_filter: DynamicFilterOperator, pub iceberg: IcebergTableSink,
    pub webhook_router: MultiEndpointWebhookRouter, pub webhook_aimd: AimdConcurrencyLimiter, pub webhook_backoff: DecorrelatedJitterBackoff,
    pub dlq: MultiTierDlqRouter, pub enriched_records: u64, pub filtered_records: u64, pub committed_snapshots: u64,
}
impl HybridLakehousePipeline {
    pub fn new(num_partitions: u32, iceberg_location: impl Into<String>, webhook_urls: Vec<String>) -> Self {
        let mut iceberg = IcebergTableSink::new(iceberg_location);
        iceberg.partition_spec_mut().add_field(PartitionField::new("region", PartitionTransform::Identity));
        let endpoints = if webhook_urls.is_empty() { vec!["https://webhook-primary.local/events".into(), "https://webhook-secondary.local/events".into()] } else { webhook_urls };
        Self { hybrid_source: MultiPartitionHybridCoordinator::new(num_partitions.max(1), 5_000), cdc: DebeziumCdcProcessor::new(), dim_cache: WTinyLfuCache::new(4096, Duration::from_secs(300), Duration::from_secs(30)), dynamic_filter: DynamicFilterOperator::new(), iceberg, webhook_router: MultiEndpointWebhookRouter::new(endpoints, 3, 15_000), webhook_aimd: AimdConcurrencyLimiter::new(1, 32, 4), webhook_backoff: DecorrelatedJitterBackoff::new(50, 5_000), dlq: MultiTierDlqRouter::new(), enriched_records: 0, filtered_records: 0, committed_snapshots: 0 }
    }
    pub fn upsert_dimension(&mut self, key: impl Into<String>, tier: impl Into<String>) { self.dim_cache.put(key.into(), tier.into()); }
    pub fn lookup_dimension(&mut self, key: &str) -> Option<String> { self.dim_cache.get(key) }
    pub fn install_filter_rules(&mut self, version: u64, rules: Vec<DynamicRule>) { self.dynamic_filter.apply_broadcast_rules(version, rules); }
    pub fn start_canary_filter(&mut self, spec: CanaryRolloutSpec) { self.dynamic_filter.start_canary(spec); }
    pub fn push_backfill_and_live(&mut self, partition: u32, historical: Vec<HybridRecord>, live: Vec<HybridRecord>) {
        for rec in historical { self.hybrid_source.push_historical(partition, rec); }
        self.hybrid_source.mark_partition_eof(partition);
        for rec in live { self.hybrid_source.push_live(partition, rec); }
    }
    pub fn drain_hybrid_records(&mut self) -> Vec<Record<String, String>> {
        let mut out = Vec::new();
        while let Some(hr) = self.hybrid_source.poll_next_round_robin() {
            let dim = self.dim_cache.get(&hr.key).unwrap_or_else(|| "standard".into());
            let fields = HashMap::from([("key".into(), hr.key.clone()), ("tier".into(), dim.clone()), ("payload".into(), hr.payload.clone())]);
            let verdict = if self.dynamic_filter.canary_spec().is_some() { self.dynamic_filter.evaluate_with_canary(&hr.key, &fields) } else { self.dynamic_filter.evaluate(&fields) };
            if verdict == FilterVerdict::Drop { self.filtered_records += 1; continue; }
            self.enriched_records += 1;
            out.push(Record::new(hr.key, format!("{}|tier={dim}", hr.payload), hr.event_time_ms, Offset::new(hr.partition, hr.offset)));
        }
        out
    }
    pub fn apply_cdc_ddl(&mut self, ddl: DdlEvent) -> Result<()> { self.cdc.apply_ddl_event(ddl).map_err(StreamError::Schema) }
    pub fn apply_cdc_event(&mut self, event: CdcEnvelope) -> Result<Vec<CdcChangelog>> {
        let (ts, id) = (event.ts_ms, format!("{}:{}", event.table, event.lsn));
        match self.cdc.apply_and_emit_changelog(event) {
            Ok(changes) => Ok(changes),
            Err(err) => { let _ = self.dlq.route_failure(DlqEnvelope::new(id, err.as_bytes().to_vec(), ErrorCategory::SchemaMismatch, "cdc", ts), ts); Err(StreamError::Execution(err)) }
        }
    }
    #[allow(clippy::too_many_arguments)]
    pub fn commit_iceberg_batch(&mut self, file_path: impl Into<String>, region: &str, record_count: u64, size_bytes: u64, min_key: &str, max_key: &str, timestamp_ms: i64) -> Result<TableSnapshot> {
        let partition_path = self.iceberg.partition_spec().compute_partition_path(&HashMap::from([("region".into(), region.into())]));
        let spec = DataFileSpec::new(file_path, partition_path, record_count, size_bytes).with_column_stats("key", ColumnStats::new(min_key, max_key, 0));
        self.iceberg.stage_data_file(spec);
        let expected_seq = Some(self.iceberg.current_sequence_number());
        let snap = self.iceberg.commit_snapshot_at(expected_seq, timestamp_ms).map_err(|e| StreamError::Execution(e.to_string()))?;
        self.committed_snapshots += 1; Ok(snap)
    }
    pub fn record_webhook_delivery(&mut self, success: bool, now_ms: u64) -> (String, u64) {
        let ep = self.webhook_router.active_endpoint(now_ms).to_string();
        if success { self.webhook_aimd.on_success(); self.webhook_router.record_success(&ep); (ep, 0) }
        else { self.webhook_aimd.on_congestion(); self.webhook_router.record_failure(&ep, now_ms); (ep, self.webhook_backoff.calculate_backoff(1, 50)) }
    }
}
