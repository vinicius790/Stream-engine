//! Helpers prontos e Orquestradores Integrados Enterprise V4.0 (`word-count`, `lakehouse`, `sql`, `cluster`).

use crate::analytics::anomaly_detector::EnsembleAnomalyDetector;
use crate::cluster::job_manager::{ExecutionVertex, JobDescriptor, JobManager};
use crate::cluster::membership::SwimMembership;
use crate::cluster::raft_log::{AppendEntriesResp, RaftNode, RaftRole, RequestVoteResp};
use crate::cluster::resource_autoscaler::{
    AutoscalerConfig, ResourceAutoscaler, VertexMetricsSample,
};
use crate::cluster::split_enumerator::{SourceSplit, SplitEnumerator};
use crate::cluster::task_manager::{SubtaskExecutionContext, TaskManager, TaskResourceProfile};
use crate::columnar::arrow_batch::{ColumnArray, ColumnType, FieldSpec, RecordBatch};
use crate::columnar::hash_aggregation::{GroupKey, VectorizedHashAggregator};
use crate::columnar::simd_kernels::filter_gt_i64;
use crate::connector::cdc_debezium::{CdcEnvelope, CdcOp, DebeziumCdcProcessor};
use crate::connector::dlq_router::{DlqEnvelope, ErrorCategory, MultiTierDlqRouter};
use crate::connector::iceberg_sink::{ColumnStats, DataFileSpec, IcebergTableSink};
use crate::connector::lookup_cache::DimensionLookupCache;
use crate::error::Result;
use crate::offset::OffsetStore;
use crate::operator::AggregateFn;
use crate::pipeline::builder::{Pipeline, PipelineConfig, RunStats};
use crate::security::audit_ledger::AuditLedger;
use crate::security::data_quality::{DataQualityFirewall, QualityRule};
use crate::security::pii_masker::{MaskingStrategy, PiiMasker};
use crate::sink::MemorySink;
use crate::source::{InMemoryTopic, MemorySource, TopicMessage};
use crate::sql::expr::Row;
use crate::sql::lexer_parser::{compile_to_logical_plan, parse_streaming_sql};
use crate::sql::physical_planner::PhysicalPlanner;
use crate::types::WindowResult;
use std::collections::HashMap;
use std::time::Duration;

#[derive(Debug, Clone)]
pub struct PipelineStats {
    pub run: RunStats,
    pub results: Vec<WindowResult<String, i64>>,
    pub committed: HashMap<u32, u64>,
    pub metrics: crate::metrics::MetricsSnapshot,
}

pub fn run_word_count_pipeline(
    messages: Vec<TopicMessage>,
    window_ms: i64,
    offsets: OffsetStore,
) -> Result<PipelineStats> {
    let topic = InMemoryTopic::new("words", 2);
    topic.publish_batch(messages)?;
    let mut source = MemorySource::new(topic, &offsets).with_watermarks(2, 0);

    let config = PipelineConfig {
        window_ms,
        agg: AggregateFn::Count,
        auto_watermark: false,
        checkpoint_every: Some(10),
        ..Default::default()
    };
    let mut pipeline = Pipeline::new(config, offsets);
    let mut sink = MemorySink::new();

    let results = pipeline.execute(&mut source, |v| v, |_| true, |_k, v| v.clone(), &mut sink)?;

    let metrics = crate::metrics::Metrics::new();
    metrics.absorb_run(&pipeline.stats, results.len() as u64);
    Ok(PipelineStats {
        run: pipeline.stats.clone(),
        results,
        committed: pipeline.offsets.snapshot(),
        metrics: metrics.snapshot(),
    })
}

/// Grava um checkpoint completo (offsets + keyed window state) em `dir`,
/// medindo a duração em `metrics.checkpoint_ms`.
pub fn checkpoint_window<K>(
    coord: &mut crate::checkpoint::CheckpointCoordinator,
    offsets: &OffsetStore,
    window: &crate::operator::TumblingWindow<K>,
    timestamp_ms: i64,
    dir: &std::path::Path,
    metrics: &crate::metrics::Metrics,
) -> Result<std::path::PathBuf>
where
    K: Eq + std::hash::Hash + Clone + serde::Serialize,
{
    metrics.time_checkpoint(|| {
        let b = coord.trigger(timestamp_ms);
        let snap = coord.complete_with_state(b, offsets, window)?;
        crate::checkpoint::write_snapshot(dir, &snap)
    })
}

/// Restaura o checkpoint mais recente de `dir` (se houver) em `window` + `offsets`.
/// Retorna o id restaurado.
pub fn restore_latest<K>(
    dir: &std::path::Path,
    window: &mut crate::operator::TumblingWindow<K>,
    offsets: &mut OffsetStore,
) -> Result<Option<u64>>
where
    K: Eq + std::hash::Hash + Clone + serde::de::DeserializeOwned,
{
    let Some(path) = crate::checkpoint::latest_snapshot(dir)? else {
        return Ok(None);
    };
    let snap = crate::checkpoint::read_snapshot(&path)?;
    if let Some(ws) = &snap.window_state {
        crate::checkpoint::restore_window_state(window, ws)?;
    }
    crate::checkpoint::restore_offsets(offsets, &snap)?;
    Ok(Some(snap.barrier.checkpoint_id))
}

// =============================================================================
// ORQUESTRADORES INTEGRADOS V4.0 (ENTERPRISE LAKEHOUSE, SQL E CLUSTER)
// =============================================================================

/// Relatório consolidado da execução de um pipeline Enterprise Lakehouse V4.0.
#[derive(Debug, Clone)]
pub struct EnterprisePipelineReport {
    pub records_ingested: usize,
    pub records_passed_dq: usize,
    pub records_quarantined: usize,
    pub anomalies_detected: usize,
    pub vectorized_batch_rows: usize,
    pub vectorized_filtered_rows: usize,
    pub iceberg_snapshot_id: u64,
    pub lookup_cache_hit_ratio: f64,
    pub audit_chain_valid: bool,
    pub audit_entries: usize,
    pub window_results: Vec<WindowResult<String, i64>>,
}

/// Executa o pipeline Enterprise Lakehouse fim-a-fim integrando:
/// 1. Ingestão transacional Debezium CDC (`DebeziumCdcProcessor`)
/// 2. Mascaramento de dados sensíveis (`PiiMasker`)
/// 3. Firewall de Qualidade de Dados (`DataQualityFirewall`) + Roteamento DLQ (`MultiTierDlqRouter`)
/// 4. Enriquecimento via Cache Dimensional (`DimensionLookupCache`)
/// 5. Detecção de Anomalias por Ensemble (`EnsembleAnomalyDetector`)
/// 6. Processamento Colunar Vetorizado (`RecordBatch`, `filter_gt_i64`, `VectorizedHashAggregator`)
/// 7. Execução do motor `Pipeline` com janelas temporais e watermarks
/// 8. Commit atômico de Snapshot Apache Iceberg (`IcebergTableSink`) e trilha `AuditLedger`.
pub fn run_enterprise_lakehouse_pipeline(
    messages: Vec<TopicMessage>,
    window_ms: i64,
) -> Result<EnterprisePipelineReport> {
    let records_ingested = messages.len();
    let mut cdc = DebeziumCdcProcessor::new();
    let mut masker = PiiMasker::new(0x2026_5A17_CAFE_BABE);
    masker.set_field_policy("key", MaskingStrategy::DeterministicToken);

    let mut firewall = DataQualityFirewall::new();
    firewall.add_rule(QualityRule::NotEmpty {
        field: "value".into(),
    });
    firewall.add_rule(QualityRule::IntRange {
        field: "amount".into(),
        min: 0,
        max: 10_000_000,
    });

    let mut dlq = MultiTierDlqRouter::new();
    let mut lookup: DimensionLookupCache<String> =
        DimensionLookupCache::new(128, Duration::from_secs(60));
    let mut anomaly_detector = EnsembleAnomalyDetector::new(2.5, 0.3, 3.0, 32);
    let mut iceberg = IcebergTableSink::new("lakehouse.streaming_events");
    let mut ledger = AuditLedger::new();

    for (idx, msg) in messages.iter().enumerate() {
        let parsed_amount = msg.value.trim().parse::<i64>().unwrap_or(1);
        let mut after = HashMap::new();
        after.insert("id".into(), format!("pk_{idx}"));
        after.insert("key".into(), msg.key.clone());
        after.insert("value".into(), msg.value.clone());
        after.insert("amount".into(), parsed_amount.to_string());

        let _ = cdc.stage_in_transaction(CdcEnvelope {
            table: "events".into(),
            lsn: (idx as u64) + 1,
            tx_id: Some("100".into()),
            op: CdcOp::Create,
            before: None,
            after: Some(after),
            timestamp_ms: msg.event_time.max(0) as u64,
            key: Some(format!("pk_{idx}")),
        });
    }

    let committed_tx = cdc
        .commit_transaction("100", (records_ingested as u64) + 1)
        .unwrap_or_else(|_| crate::connector::cdc_debezium::CommittedTransaction {
            tx_id: "100".into(),
            committed_at_lsn: 1,
            total_events: 0,
            events: Vec::new(),
        });
    ledger.append(
        "cdc-coordinator",
        "COMMIT_CDC_TX",
        "events",
        format!("count={}", committed_tx.events.len()),
        1_000,
    );

    let mut records_passed_dq = 0usize;
    let mut records_quarantined = 0usize;
    let mut anomalies_detected = 0usize;
    let mut col_keys = Vec::new();
    let mut col_amounts = Vec::new();
    let mut min_amt = i64::MAX;
    let mut max_amt = i64::MIN;

    for ev in &committed_tx.events {
        if let Some(fields) = &ev.after {
            let mut masked = fields.clone();
            let raw_key = fields.get("key").cloned().unwrap_or_default();
            masker.mask_record_fields(&mut masked);
            let pk = ev.key.clone().unwrap_or_else(|| "pk".into());
            if firewall.evaluate(&pk, &masked, ev.timestamp_ms) {
                records_passed_dq += 1;
                let _enriched = lookup.get_or_fetch(&raw_key, |k| Some(format!("dim:{k}")));
                let amt = masked
                    .get("amount")
                    .and_then(|s| s.parse::<i64>().ok())
                    .unwrap_or(1);
                if anomaly_detector.observe(amt as f64).is_anomaly {
                    anomalies_detected += 1;
                }
                min_amt = min_amt.min(amt);
                max_amt = max_amt.max(amt);
                col_keys.push(raw_key);
                col_amounts.push(amt);
            } else {
                records_quarantined += 1;
                dlq.route_failure(
                    DlqEnvelope::new(
                        pk.clone(),
                        pk.into_bytes(),
                        ErrorCategory::PoisonPill,
                        "quality_violation",
                        ev.timestamp_ms,
                    ),
                    ev.timestamp_ms,
                );
            }
        }
    }

    let key_refs: Vec<&str> = col_keys.iter().map(String::as_str).collect();
    let schema = vec![
        FieldSpec::new("key", ColumnType::Utf8, false),
        FieldSpec::new("amount", ColumnType::Int64, false),
    ];
    let batch = RecordBatch::try_new(
        schema,
        vec![
            ColumnArray::from_utf8(&key_refs),
            ColumnArray::from_i64(&col_amounts),
        ],
    )
    .expect("valid columnar batch");
    let sel = filter_gt_i64(&col_amounts, 0);
    let mut vec_agg = VectorizedHashAggregator::with_capacity(64);
    let group_keys: Vec<GroupKey> = col_keys.iter().cloned().map(GroupKey::Utf8).collect();
    let amounts_f64: Vec<f64> = col_amounts.iter().map(|&v| v as f64).collect();
    vec_agg.ingest_batch(&group_keys, &col_amounts, &amounts_f64);

    if min_amt == i64::MAX {
        min_amt = 0;
        max_amt = 0;
    }
    let mut stats_map = HashMap::new();
    stats_map.insert(
        "amount".into(),
        ColumnStats::new(
            Some(min_amt.to_string()),
            Some(max_amt.to_string()),
            0,
            records_passed_dq as u64,
        ),
    );
    iceberg.stage_data_file(DataFileSpec {
        file_path: "s3://lakehouse/events/part-0000.parquet".into(),
        partition_path: "pt=default".into(),
        record_count: records_passed_dq as u64,
        file_size_in_bytes: (records_passed_dq as u64) * 128,
        column_stats: stats_map,
    });
    let snap = iceberg
        .commit_snapshot(None)
        .expect("iceberg snapshot commit");
    ledger.append(
        "iceberg-sink",
        "COMMIT_SNAPSHOT",
        "lakehouse.streaming_events",
        format!("snap={}", snap.snapshot_id),
        2_000,
    );

    let offsets = OffsetStore::in_memory();
    let wc_stats = run_word_count_pipeline(messages, window_ms, offsets)?;

    Ok(EnterprisePipelineReport {
        records_ingested,
        records_passed_dq,
        records_quarantined,
        anomalies_detected,
        vectorized_batch_rows: batch.num_rows(),
        vectorized_filtered_rows: sel.len(),
        iceberg_snapshot_id: snap.snapshot_id as u64,
        lookup_cache_hit_ratio: lookup.hit_ratio(),
        audit_chain_valid: ledger.verify_chain(),
        audit_entries: ledger.len(),
        window_results: wc_stats.results,
    })
}

/// Relatório de execução de uma consulta Streaming SQL V4.0.
#[derive(Debug, Clone)]
pub struct SqlStreamingReport {
    pub rows_scanned: usize,
    pub rows_emitted: usize,
    pub estimated_cpu_cost: f64,
    pub output_rows: Vec<Row>,
}

/// Executa uma consulta SQL contínua sobre um lote de `Row`s usando o parser,
/// compilador lógico e planejador físico V4.0.
pub fn execute_streaming_sql_query(
    sql: &str,
    _schema: Vec<String>,
    input_rows: &[Row],
) -> std::result::Result<SqlStreamingReport, String> {
    let parsed = parse_streaming_sql(sql)?;
    let logical = compile_to_logical_plan(&parsed)?;
    let planner = PhysicalPlanner::new();
    let physical = planner.create_physical_plan(&logical);
    let cost = planner.estimate_cost(&physical);
    let output_rows = planner.execute_batch(&physical, input_rows)?;
    Ok(SqlStreamingReport {
        rows_scanned: input_rows.len(),
        rows_emitted: output_rows.len(),
        estimated_cpu_cost: cost.cpu_cost,
        output_rows,
    })
}

/// Relatório de simulação do Plano de Controle Distribuído V4.0.
#[derive(Debug, Clone)]
pub struct ClusterSimulationReport {
    pub raft_leader_id: u64,
    pub raft_term: u64,
    pub raft_committed_entries: u64,
    pub active_workers: usize,
    pub scheduled_subtasks: usize,
    pub assigned_splits: usize,
    pub recommended_parallelism: usize,
}

/// Executa uma simulação determinística do Plano de Controle Distribuído V4.0:
/// Eleição Raft -> Replicação de Metadados -> SWIM Membership -> JobManager ->
/// TaskManager -> SplitEnumerator FLIP-27 -> ResourceAutoscaler.
pub fn run_distributed_cluster_simulation(
    num_workers: usize,
    operator_parallelism: usize,
    num_splits: usize,
) -> std::result::Result<ClusterSimulationReport, String> {
    let workers = num_workers.max(1);
    let parallelism = operator_parallelism.max(1);
    let splits_count = num_splits.max(1);

    let mut raft = RaftNode::new(1, vec![2, 3]);
    let _vote_reqs = raft.start_election();
    let term = raft.current_term;
    raft.handle_vote_response(
        2,
        &RequestVoteResp {
            term,
            vote_granted: true,
        },
    );
    if raft.role != RaftRole::Leader {
        return Err("Falha ao eleger líder Raft".into());
    }
    let idx = raft
        .propose(b"REGISTER_JOB:cluster-sim-job:v1".to_vec())
        .ok_or_else(|| "Falha ao propor comando Raft".to_string())?;
    raft.handle_append_response(
        2,
        &AppendEntriesResp {
            term,
            success: true,
            match_index: idx,
        },
    );

    let mut swim = SwimMembership::new(1, "127.0.0.1:7001".into());
    let mut jm = JobManager::new();
    for w in 0..workers {
        let node_id = (w as u32) + 1;
        if node_id > 1 {
            swim.join(node_id, format!("127.0.0.1:{}", 7000 + node_id));
        }
        swim.heartbeat(node_id, 1_000);
        jm.register_worker(node_id);
    }
    let job_desc = JobDescriptor::new(
        "cluster-sim-job",
        "Cluster Simulation V4",
        vec![ExecutionVertex::new("source", parallelism as u32)],
    );
    jm.submit_job(job_desc)?;
    jm.schedule_job("cluster-sim-job")?;

    let mut tm = TaskManager::new("worker-0", parallelism, 64 * 1024 * 1024);
    for slot_idx in 0..parallelism {
        tm.allocate_slot(slot_idx, "cluster-sim-job")?;
        let ctx = SubtaskExecutionContext::new(
            format!("source#{slot_idx}"),
            "cluster-sim-job",
            slot_idx,
            TaskResourceProfile::standard(),
        );
        tm.deploy_subtask(ctx)?;
    }

    let mut split_enum = SplitEnumerator::new();
    for r in 0..parallelism {
        split_enum.register_reader(&format!("reader-{r}"));
    }
    let splits: Vec<SourceSplit> = (0..splits_count)
        .map(|s| SourceSplit::new(format!("split-{s}"), s as u32, 0, 10_000, 65_536))
        .collect();
    split_enum.add_splits(splits);
    for r in 0..parallelism {
        let _ = split_enum.request_split(&format!("reader-{r}"));
    }

    let mut autoscaler = ResourceAutoscaler::new(AutoscalerConfig::default());
    let sample = VertexMetricsSample::new(
        "source",
        parallelism as u32,
        (parallelism as f64) * 1_500.0,
        (parallelism as f64) * 1_200.0,
        (parallelism as f64) * 1_200.0,
        0.92,
        2_400,
        120,
        1_048_576,
    );
    let decision = autoscaler.evaluate(&sample);

    Ok(ClusterSimulationReport {
        raft_leader_id: raft.node_id as u64,
        raft_term: raft.current_term,
        raft_committed_entries: raft.commit_index,
        active_workers: swim.alive_members().len(),
        scheduled_subtasks: parallelism,
        assigned_splits: splits_count - split_enum.pending_count(),
        recommended_parallelism: (decision.target_parallelism as usize).max(parallelism),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sql::expr::Datum;

    #[test]
    fn test_word_count_pipeline_helper() {
        let offsets = OffsetStore::in_memory();
        let msgs = vec![
            TopicMessage::new("a", "rust", 100),
            TopicMessage::new("b", "rust", 200),
            TopicMessage::new("c", "stream", 1200),
        ];
        let stats = run_word_count_pipeline(msgs, 1000, offsets).unwrap();
        assert_eq!(stats.run.records_in, 3);
        assert!(!stats.results.is_empty());
    }

    #[test]
    fn test_enterprise_lakehouse_pipeline_orchestrator() {
        let msgs = vec![
            TopicMessage::new("u1", "120", 100),
            TopicMessage::new("u2", "150", 200),
            TopicMessage::new("u1", "180", 1200),
            TopicMessage::new("u3", "210", 1300),
        ];
        let report = run_enterprise_lakehouse_pipeline(msgs, 1000).unwrap();
        assert_eq!(report.records_ingested, 4);
        assert_eq!(report.records_passed_dq, 4);
        assert_eq!(report.records_quarantined, 0);
        assert_eq!(report.vectorized_batch_rows, 4);
        assert!(report.iceberg_snapshot_id >= 1);
        assert!(report.audit_chain_valid);
        assert_eq!(report.audit_entries, 2);
        assert!(!report.window_results.is_empty());
    }

    #[test]
    fn test_execute_streaming_sql_query_orchestrator() {
        let mut r1 = Row::new();
        r1.insert("region".into(), Datum::Utf8("BR".into()));
        r1.insert("amount".into(), Datum::Int64(250));
        let mut r2 = Row::new();
        r2.insert("region".into(), Datum::Utf8("US".into()));
        r2.insert("amount".into(), Datum::Int64(40));

        let rep = execute_streaming_sql_query(
            "SELECT region, amount FROM orders WHERE amount > 100 LIMIT 5",
            vec!["region".into(), "amount".into()],
            &[r1, r2],
        )
        .unwrap();
        assert_eq!(rep.rows_scanned, 2);
        assert_eq!(rep.rows_emitted, 1);
        assert!(rep.estimated_cpu_cost > 0.0);
    }

    #[test]
    fn test_distributed_cluster_simulation_orchestrator() {
        let sim = run_distributed_cluster_simulation(3, 4, 8).unwrap();
        assert_eq!(sim.raft_leader_id, 1);
        assert_eq!(sim.active_workers, 3);
        assert_eq!(sim.scheduled_subtasks, 4);
        assert_eq!(sim.assigned_splits, 4);
        assert!(sim.recommended_parallelism >= 4);
    }
}
