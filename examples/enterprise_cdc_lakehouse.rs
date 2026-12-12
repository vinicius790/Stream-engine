//! Showcase Enterprise V4.0 Completo:
//! Demonstra a integração real e fim-a-fim dos 8 domínios da plataforma Stream-Engine V4.0:
//! 1. Coordenação Distribuída (`cluster`: Raft, SWIM Membership, JobManager, TaskManager, SplitEnumerator, Autoscaler, SavepointCatalog)
//! 2. Governança Zero-Trust & Compliance (`security`: RBAC/ABAC, Mascaramento PII, Envelope Crypto, Data Quality Firewall, Quota Governor, Audit Ledger)
//! 3. Conectores CDC Transacionais & Backfill Híbrido (`connector`: Debezium CDC, Kafka Transacional EOS, Dimension Lookup Cache, DLQ Router, Webhook, Iceberg)
//! 4. Execução Vetorizada & Colunar (`columnar`: RecordBatch, SIMD Kernels, Hash Aggregation, Vectorized Join, External Sort, Dictionary/RLE, Memory Arena)
//! 5. Streaming SQL & CEP (`sql` & `operator`: Parser SQL, Window TVF, OVER Window, Physical Planner, MATCH_RECOGNIZE, Dynamic Filter)
//! 6. Inteligência Analítica Online (`analytics`: Ensemble Anomaly Detector, Online Regression, Streaming K-Means, Graph Stream, Session Funnel, Holt-Winters, Matrix Profile, Bloom Join)
//! 7. Telemetria SRE & Governança Operacional (`telemetry` & `runtime`: Backpressure Sampler, Checkpoint Inspector, SLO Monitor, Savepoint Migrator)
//! 8. Orquestradores Integrados (`pipeline::runner`)

use std::collections::HashMap;
use std::time::Duration;

use stream_engine::analytics::anomaly_detector::EnsembleAnomalyDetector;
use stream_engine::analytics::bloom_join::{BloomFilteredJoin, CountingBloomFilter};
use stream_engine::analytics::forecasting::HoltWintersForecaster;
use stream_engine::analytics::graph_stream::{StreamEdge, StreamingGraphEngine};
use stream_engine::analytics::matrix_profile::StreamingMatrixProfile;
use stream_engine::analytics::online_regression::OnlineSgdModel;
use stream_engine::analytics::session_funnel::{FunnelEvent, SessionFunnelAnalyzer};
use stream_engine::analytics::streaming_kmeans::StreamingKMeans;
use stream_engine::cluster::job_manager::{ExecutionVertex, JobDescriptor, JobManager};
use stream_engine::cluster::membership::SwimMembership;
use stream_engine::cluster::raft_log::{AppendEntriesResp, RaftNode, RaftRole, RequestVoteResp};
use stream_engine::cluster::resource_autoscaler::{
    AutoscalerConfig, ResourceAutoscaler, VertexMetricsSample,
};
use stream_engine::cluster::savepoint_catalog::{
    RetentionPolicy, SavepointCatalog, SavepointEntry, SavepointKind,
};
use stream_engine::cluster::split_enumerator::{SourceSplit, SplitEnumerator};
use stream_engine::cluster::task_manager::{
    SubtaskExecutionContext, TaskManager, TaskResourceProfile,
};
use stream_engine::columnar::arrow_batch::{ColumnArray, ColumnType, FieldSpec, RecordBatch};
use stream_engine::columnar::dictionary_encoding::{DictionaryColumn, RleColumn};
use stream_engine::columnar::external_sort::{BoundedTopKSorter, SortRow};
use stream_engine::columnar::hash_aggregation::{GroupKey, VectorizedHashAggregator};
use stream_engine::columnar::memory_arena::{BumpByteArena, MemoryArena};
use stream_engine::columnar::simd_kernels::{
    filter_gt_i64, filter_range_i64, hash_i64_batch, sum_i64_selected,
};
use stream_engine::columnar::vectorized_join::{
    BatchRow, JoinType, VectorizedGraceHashJoin, VectorizedSortMergeJoin,
};
use stream_engine::connector::backfill_hybrid::{HybridBackfillSource, HybridPhase, HybridRecord};
use stream_engine::connector::cdc_debezium::{CdcEnvelope, CdcOp, DebeziumCdcProcessor};
use stream_engine::connector::dlq_router::{DlqEnvelope, ErrorCategory, MultiTierDlqRouter};
use stream_engine::connector::http_webhook::{HttpOutcome, HttpWebhookSink};
use stream_engine::connector::iceberg_sink::{ColumnStats, DataFileSpec, IcebergTableSink};
use stream_engine::connector::kafka_protocol::{
    AssignmentStrategy, KafkaGroupCoordinator, TransactionMarker,
};
use stream_engine::connector::lookup_cache::DimensionLookupCache;
use stream_engine::operator::dynamic_filter::{
    DynamicFilterOperator, DynamicRule, FilterVerdict, RuleAction, RuleCondition,
};
use stream_engine::operator::match_recognize::{
    AfterMatchSkip, MatchRecognizeOperator, MatchRow, PatternQuantifier, PatternStep,
};
use stream_engine::pipeline::{
    execute_streaming_sql_query, run_distributed_cluster_simulation,
    run_enterprise_lakehouse_pipeline,
};
use stream_engine::runtime::savepoint_migrator::{
    compute_key_group_range, KeyGroupStateBlob, SavepointMigrator, SubtaskSavepointSlice,
};
use stream_engine::security::audit_ledger::AuditLedger;
use stream_engine::security::data_quality::{DataQualityFirewall, QualityRule};
use stream_engine::security::envelope_crypto::EnvelopeKeyManager;
use stream_engine::security::pii_masker::{MaskingStrategy, PiiMasker};
use stream_engine::security::quota_governor::{
    BurstPolicy, QuotaDecision, TenantQuota, TenantQuotaGovernor,
};
use stream_engine::security::rbac_acl::{AclRule, Action, Effect, RbacAclEngine, Role};
use stream_engine::source::TopicMessage;
use stream_engine::sql::expr::{Datum, Row};
use stream_engine::sql::lexer_parser::{compile_to_logical_plan, parse_streaming_sql};
use stream_engine::sql::over_window::OverWindowEvaluator;
use stream_engine::sql::physical_planner::PhysicalPlanner;
use stream_engine::sql::window_tvf::{assign_tvf_windows, TvfWindowAggregator, WindowTvfSpec};
use stream_engine::telemetry::backpressure_sampler::{
    BackpressureLevel, BackpressureSampler, DagEdge, SubtaskSample,
};
use stream_engine::telemetry::checkpoint_inspector::{CheckpointInspector, CheckpointTrace};
use stream_engine::telemetry::slo_monitor::{AlertSeverity, SloBurnRateMonitor};

fn main() {
    println!("==================================================================");
    println!("  STREAM-ENGINE V4.0 — ENTERPRISE CDC LAKEHOUSE & SQL SHOWCASE");
    println!("==================================================================");

    // =========================================================================
    // 1. Coordenação Distribuída (Raft + SWIM + JobManager + TaskManager + SplitEnumerator)
    // =========================================================================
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
    assert_eq!(raft.role, RaftRole::Leader);
    let idx = raft
        .propose(b"REGISTER_JOB:job-fin-lakehouse-v4:v1".to_vec())
        .expect("propose Raft metadata command");
    raft.handle_append_response(
        2,
        &AppendEntriesResp {
            term,
            success: true,
            match_index: idx,
        },
    );
    assert_eq!(raft.commit_index, idx);

    let mut swim = SwimMembership::new(1, "127.0.0.1:7001".into());
    swim.join(2, "127.0.0.1:7002".into());
    swim.heartbeat(1, 1_000);
    swim.heartbeat(2, 1_000);
    assert_eq!(swim.alive_members().len(), 2);

    let mut jm = JobManager::new();
    jm.register_worker(1);
    jm.register_worker(2);
    let job_desc = JobDescriptor::new(
        "job-fin-lakehouse-v4",
        "Financial Lakehouse Streaming Pipeline V4",
        vec![
            ExecutionVertex::new("cdc-source", 2),
            ExecutionVertex::new("columnar-agg-sink", 2),
        ],
    );
    jm.submit_job(job_desc).expect("submit job to JobManager");
    jm.schedule_job("job-fin-lakehouse-v4")
        .expect("schedule job across workers");

    let mut tm = TaskManager::new("tm-br-1", 4, 64 * 1024 * 1024);
    tm.allocate_slot(0, "job-fin-lakehouse-v4")
        .expect("allocate slot 0");
    let subtask_ctx = SubtaskExecutionContext::new(
        "cdc-source#0",
        "job-fin-lakehouse-v4",
        0,
        TaskResourceProfile::standard(),
    );
    tm.deploy_subtask(subtask_ctx)
        .expect("deploy subtask on TaskManager");

    let mut split_enum = SplitEnumerator::new();
    split_enum.register_reader("reader-0");
    split_enum.add_splits(vec![SourceSplit::new("s-0", 0, 0, 1_000, 65_536)]);
    assert!(split_enum.request_split("reader-0").is_some());

    // =========================================================================
    // 2. Segurança Zero-Trust, Governança Multi-Tenant & Auditoria
    // =========================================================================
    let mut rbac = RbacAclEngine::new();
    rbac.assign_role("svc-cdc-ingestor", Role::Operator);
    let acl_rule = AclRule::new(
        "allow-cdc-payments",
        "topics/payments",
        Action::Write,
        Effect::Allow,
    )
    .with_user("svc-cdc-ingestor");
    rbac.add_acl_rule(acl_rule);
    assert!(
        rbac.authorize("svc-cdc-ingestor", "topics/payments", Action::Write)
            .allowed
    );

    let mut quota = TenantQuotaGovernor::new();
    let fin_quota =
        TenantQuota::new(1_000, 64 * 1024, 4, 500).with_burst_policy(BurstPolicy::Strict);
    quota.set_tenant_quota("tenant-fin", fin_quota);
    assert_eq!(
        quota.check_and_consume_at("tenant-fin", 5, 1_000),
        QuotaDecision::Allowed
    );

    let vault = EnvelopeKeyManager::new([0x42u8; 32]);
    let env_ct = vault
        .encrypt(b"secret-cdc-token")
        .expect("envelope encrypt");
    assert_eq!(
        vault.decrypt(&env_ct).expect("envelope decrypt"),
        b"secret-cdc-token"
    );

    let mut masker = PiiMasker::new(0x2026_5A17_CAFE_BABE);
    masker.set_field_policy("email", MaskingStrategy::EmailDomainKeep);
    masker.set_field_policy("cpf", MaskingStrategy::DeterministicToken);

    let mut firewall = DataQualityFirewall::new();
    firewall.add_rule(QualityRule::IntRange {
        field: "amount".into(),
        min: 1,
        max: 1_000_000,
    });
    firewall.add_rule(QualityRule::NotEmpty {
        field: "email".into(),
    });

    let mut ledger = AuditLedger::new();
    let mut dlq = MultiTierDlqRouter::new();

    // =========================================================================
    // 3. Ingestão CDC Debezium, Kafka EOS, Hybrid Backfill & Lookup Cache
    // =========================================================================
    let mut hybrid = HybridBackfillSource::new(200);
    hybrid.push_historical(HybridRecord::new("h1", 900, b"hist".to_vec()));
    let _ = hybrid.poll_next();
    hybrid.mark_backfill_eof();
    let _ = hybrid.poll_next();
    assert_eq!(hybrid.phase(), HybridPhase::LiveStreaming);

    let mut kafka = KafkaGroupCoordinator::new("payments", 2, AssignmentStrategy::RoundRobin);
    let epoch = kafka.bump_producer_epoch(10);
    kafka.update_high_watermark(0, 50);
    kafka
        .begin_kafka_tx("tx-payments-500", 10, epoch, &[(0, 40)])
        .expect("begin kafka tx");
    kafka
        .end_kafka_tx("tx-payments-500", TransactionMarker::Commit)
        .expect("commit kafka tx");
    kafka.commit_offset(0, 45);
    assert_eq!(kafka.last_stable_offset(0), 50);

    let mut cdc = DebeziumCdcProcessor::new();
    let raw_events = vec![
        (
            "tx_1",
            "111.222.333-44",
            "alice@corp.com",
            "BR",
            120i64,
            1_000u64,
        ),
        (
            "tx_2",
            "555.666.777-88",
            "bob@corp.com",
            "US",
            135i64,
            1_010u64,
        ),
        (
            "tx_3",
            "999.888.777-66",
            "carol@corp.com",
            "BR",
            128i64,
            1_020u64,
        ),
        (
            "tx_4",
            "111.222.333-44",
            "alice@corp.com",
            "BR",
            142i64,
            1_030u64,
        ),
        (
            "tx_5",
            "444.333.222-11",
            "dave@corp.com",
            "EU",
            95_000i64,
            1_040u64,
        ),
    ];

    for (idx, (pk, cpf, email, region_code, amount, ts_ms)) in raw_events.into_iter().enumerate() {
        let mut after = HashMap::new();
        after.insert("cpf".into(), cpf.into());
        after.insert("email".into(), email.into());
        after.insert("region".into(), region_code.into());
        after.insert("amount".into(), amount.to_string());

        cdc.stage_in_transaction(CdcEnvelope {
            table: "payments".into(),
            op: CdcOp::Create,
            tx_id: Some("500".into()),
            lsn: (idx as u64) + 1,
            timestamp_ms: ts_ms,
            key: Some(pk.into()),
            before: None,
            after: Some(after),
        })
        .expect("stage CDC event");
    }

    let committed = cdc.commit_transaction("500", 100).expect("commit CDC");
    ledger.append(
        "cdc-ingestor",
        "COMMIT_TX",
        "payments",
        format!("events={}", committed.events.len()),
        1_050,
    );

    let mut lookup: DimensionLookupCache<String> =
        DimensionLookupCache::new(128, Duration::from_secs(60));
    let mut cbf = CountingBloomFilter::new(128, 0.01);
    let mut bloom_joiner = BloomFilteredJoin::<String>::new(128, 0.01);
    for (id, r) in [(1u64, "BR"), (2u64, "US"), (3u64, "EU")] {
        cbf.insert(id);
        bloom_joiner.load_dimension(id, format!("Region-{r}"));
    }
    assert!(cbf.might_contain(1));
    assert!(bloom_joiner.probe_fact(1).is_some());

    // =========================================================================
    // 4. Analytics Online, CEP (`MATCH_RECOGNIZE`) & Regras Dinâmicas
    // =========================================================================
    let mut anomaly_detector = EnsembleAnomalyDetector::new(2.5, 0.3, 3.0, 32);
    let mut sgd = OnlineSgdModel::new_linear(1, 0.01, 0.001).with_drift_detector(0.02);
    let mut kmeans = StreamingKMeans::new(2, 1, 0.01);
    kmeans.seed_centroids(&[vec![100.0], vec![50_000.0]]);
    let mut graph = StreamingGraphEngine::new();
    let mut funnel = SessionFunnelAnalyzer::new(vec!["CREATE".into(), "COMMIT".into()]);
    let mut hw = HoltWintersForecaster::new(2, 0.4, 0.2, 0.2);
    let mut mp = StreamingMatrixProfile::new(2, 16);

    let mut cep = MatchRecognizeOperator::new(
        vec![
            PatternStep::new("NORMAL", PatternQuantifier::ExactOne, |r| {
                r.price >= 100.0 && r.price <= 200.0
            }),
            PatternStep::new("SPIKE", PatternQuantifier::ExactOne, |r| {
                r.price >= 10_000.0
            }),
        ],
        AfterMatchSkip::PastLastRow,
    );

    let mut dyn_filter = DynamicFilterOperator::new();
    dyn_filter.apply_broadcast_rules(
        1,
        vec![DynamicRule::new(
            "vip",
            RuleCondition::ValueGreaterThan(10_000),
            RuleAction::RouteToSideOutput("vip".into()),
            10,
        )],
    );

    let mut min_amount = i64::MAX;
    let mut max_amount = i64::MIN;
    let mut accepted_rows = 0u64;
    let mut anomalies_flagged = 0u64;
    let mut col_regions = Vec::new();
    let mut col_amounts = Vec::new();

    for (seq_idx, ev) in committed.events.iter().enumerate() {
        if let Some(fields) = &ev.after {
            let mut masked = fields.clone();
            let raw_region = fields
                .get("region")
                .cloned()
                .unwrap_or_else(|| "UNK".into());
            masker.mask_record_fields(&mut masked);
            let pk = ev.key.clone().unwrap_or_else(|| format!("pk_{seq_idx}"));

            if firewall.evaluate(&pk, &masked, ev.timestamp_ms) {
                let _region_name = lookup.get_or_fetch(&raw_region, |k| match k {
                    "BR" => Some("Brazil-SouthAmerica".into()),
                    "US" => Some("UnitedStates-NorthAmerica".into()),
                    "EU" => Some("EuropeanUnion".into()),
                    _ => None,
                });

                let amt: i64 = masked
                    .get("amount")
                    .and_then(|s| s.parse().ok())
                    .unwrap_or(0);
                if anomaly_detector.observe(amt as f64).is_anomaly {
                    anomalies_flagged += 1;
                }
                let _ = sgd.partial_fit(&[1.0], amt as f64);
                let _ = kmeans.update(&[amt as f64]);
                graph.ingest_edge(StreamEdge::unweighted(&pk, &raw_region, ev.timestamp_ms));
                funnel.process_event(FunnelEvent::new(&pk, "CREATE", ev.timestamp_ms));
                funnel.process_event(FunnelEvent::new(&pk, "COMMIT", ev.timestamp_ms + 5));
                let _ = hw.observe(amt as f64);
                mp.append(amt as f64);
                let _ = cep.ingest(MatchRow::new(
                    (seq_idx as u64) + 1,
                    ev.timestamp_ms,
                    "GLOBAL",
                    amt as f64,
                ));
                let _ = dyn_filter.evaluate(&pk, amt, &masked);

                min_amount = min_amount.min(amt);
                max_amount = max_amount.max(amt);
                accepted_rows += 1;
                col_regions.push(raw_region);
                col_amounts.push(amt);
            } else {
                dlq.route_failure(
                    DlqEnvelope::new(
                        pk.clone(),
                        pk.into_bytes(),
                        ErrorCategory::PoisonPill,
                        "dq",
                        ev.timestamp_ms,
                    ),
                    ev.timestamp_ms,
                );
            }
        }
    }
    assert_eq!(funnel.build_report().completed_sessions, 5);
    assert_eq!(cep.total_matches(), 1);

    // =========================================================================
    // 5. Motor Colunar Vetorizado & Streaming SQL
    // =========================================================================
    let mut arena = MemoryArena::new(32 * 1024, 4096);
    let alloc_handle = arena.allocate(1, 4096).expect("arena allocate");
    arena.free(&alloc_handle);
    assert!(arena.audit_unfreed_handles().is_clean());

    let mut bump = BumpByteArena::new(1024);
    let str_off = bump.alloc_str("stream-engine-v4").expect("bump alloc");
    assert_eq!(bump.read_str(str_off, 16), Some("stream-engine-v4"));

    let region_refs: Vec<&str> = col_regions.iter().map(String::as_str).collect();
    let schema = vec![
        FieldSpec::new("region", ColumnType::Utf8, false),
        FieldSpec::new("amount", ColumnType::Int64, false),
    ];
    let batch = RecordBatch::try_new(
        schema,
        vec![
            ColumnArray::from_utf8(&region_refs),
            ColumnArray::from_i64(&col_amounts),
        ],
    )
    .expect("create RecordBatch");
    assert_eq!(batch.num_rows(), 5);

    let sel = filter_gt_i64(&col_amounts, 100);
    let _ = filter_range_i64(&col_amounts, 100, 200);
    let vec_sum = sum_i64_selected(&col_amounts, &sel);
    let mut hashes = vec![0u64; col_amounts.len()];
    hash_i64_batch(&col_amounts, &mut hashes);

    let mut hash_agg = VectorizedHashAggregator::with_capacity(16);
    let group_keys: Vec<GroupKey> = col_regions.iter().cloned().map(GroupKey::Utf8).collect();
    let amounts_f64: Vec<f64> = col_amounts.iter().map(|&v| v as f64).collect();
    hash_agg.ingest_batch(&group_keys, &col_amounts, &amounts_f64);

    let dict = DictionaryColumn::encode(&region_refs);
    assert_eq!(dict.decode().len(), col_regions.len());
    let rle = RleColumn::encode(&col_amounts);
    assert_eq!(rle.decode().len(), col_amounts.len());

    let mut grace_join = VectorizedGraceHashJoin::new(JoinType::Inner, 4);
    grace_join.build(vec![
        BatchRow::new(1, vec![10.0]),
        BatchRow::new(2, vec![20.0]),
        BatchRow::new(3, vec![30.0]),
    ]);
    let joined = grace_join.probe(vec![
        BatchRow::new(1, vec![120.0]),
        BatchRow::new(2, vec![135.0]),
        BatchRow::new(1, vec![128.0]),
        BatchRow::new(1, vec![142.0]),
        BatchRow::new(3, vec![95_000.0]),
    ]);
    assert_eq!(joined.len(), 5);

    let mut smj = VectorizedSortMergeJoin::new(JoinType::Inner);
    let smj_res = smj.join(
        &[BatchRow::new(10, vec![1.0]), BatchRow::new(20, vec![2.0])],
        &[
            BatchRow::new(10, vec![100.0]),
            BatchRow::new(20, vec![200.0]),
        ],
    );
    assert_eq!(smj_res.len(), 2);

    let mut top_k = BoundedTopKSorter::new(3);
    for (idx, &a) in col_amounts.iter().enumerate() {
        top_k.push(SortRow::new(a, format!("r-{idx}"), vec![]));
    }
    assert_eq!(top_k.finish().len(), 3);

    let parsed =
        parse_streaming_sql("SELECT region, amount FROM payments WHERE amount > 100").unwrap();
    let logical = compile_to_logical_plan(&parsed).unwrap();
    let planner = PhysicalPlanner::new();
    let _physical = planner.create_physical_plan(&logical);

    let tvf_spec = WindowTvfSpec::Tumble { size_ms: 1_000 };
    let _ = assign_tvf_windows(1_000, &tvf_spec);
    let mut tvf_agg = TvfWindowAggregator::new(tvf_spec);
    tvf_agg.ingest("BR", 500, 120.0);
    let emitted_windows = tvf_agg.advance_watermark(1_000);
    assert_eq!(emitted_windows.len(), 1);

    let mut over = OverWindowEvaluator::new(2);
    let over_out = over.process_row("BR", 1_000.0, 120.0);
    assert_eq!(over_out.row_number, 1);

    // =========================================================================
    // 6. Apache Iceberg v2 Sink, Webhook, Telemetria SRE & Orquestradores
    // =========================================================================
    let mut iceberg = IcebergTableSink::new("lakehouse.fin_transactions");
    let mut col_stats = HashMap::new();
    col_stats.insert(
        "amount".into(),
        ColumnStats::new(
            Some(min_amount.to_string()),
            Some(max_amount.to_string()),
            0,
            accepted_rows,
        ),
    );
    iceberg.stage_data_file(DataFileSpec {
        file_path: "s3://lakehouse/fin_transactions/part-0001.parquet".into(),
        partition_path: "date=2026-11-08".into(),
        record_count: accepted_rows,
        file_size_in_bytes: accepted_rows * 256,
        column_stats: col_stats,
    });
    let snap = iceberg
        .commit_snapshot(None)
        .expect("commit iceberg snapshot");
    ledger.append(
        "iceberg-committer",
        "COMMIT_SNAPSHOT",
        "lakehouse.fin_transactions",
        format!("snapshot_id={}", snap.snapshot_id),
        2_000,
    );

    let mut wh = HttpWebhookSink::new("https://hooks.internal/v4", "sec", 3);
    wh.enqueue("snap-committed");
    if let Some(wb) = wh.flush(2_000) {
        assert!(wh.handle_response(wb.batch_id, HttpOutcome::Delivered2xx, 2_010));
    }

    let mut bp = BackpressureSampler::new(0.10, 0.50);
    bp.record_sample(SubtaskSample::new("cdc-source", 0, 0.04));
    bp.record_sample(SubtaskSample::new("columnar-agg-sink", 0, 0.03));
    let diag = bp.diagnose_dag_edges(&[DagEdge::new("cdc-source", "columnar-agg-sink")]);
    assert_eq!(diag.get("cdc-source").unwrap().level, BackpressureLevel::Ok);

    let mut insp = CheckpointInspector::new(8);
    let anomalies = insp.record_trace(CheckpointTrace::new(
        1,
        2_000,
        25,
        5,
        4,
        16,
        4096,
        512,
        true,
        vec![],
    ));
    assert!(anomalies.is_empty());

    let mut autoscaler = ResourceAutoscaler::new(AutoscalerConfig::default());
    let _ = autoscaler.evaluate(&VertexMetricsSample::new(
        "cdc-source",
        2,
        1_000.0,
        1_200.0,
        1_200.0,
        0.5,
        0,
        20,
        65_536,
    ));

    let mut slo = SloBurnRateMonitor::new("fin-lakehouse-slo", 0.999, 60_000);
    slo.record_event(1_000, true);
    assert_eq!(slo.evaluate(2_000).severity, AlertSeverity::Healthy);

    let mut sp_cat = SavepointCatalog::new(RetentionPolicy::default());
    sp_cat
        .register(SavepointEntry {
            savepoint_id: 1,
            job_id: "job-fin-lakehouse-v4".into(),
            kind: SavepointKind::ManualSavepoint,
            timestamp_ms: 2_000,
            parent_savepoint_id: None,
            state_checksum: 0,
            storage_location: "/var/data/checkpoints".into(),
            operator_state_sizes: HashMap::new(),
            operator_key_counts: HashMap::new(),
            shared_block_ids: Vec::new(),
            is_pinned: false,
        })
        .expect("register savepoint in catalog");
    sp_cat.pin(1).expect("pin savepoint 1");

    let mut old_slices = Vec::new();
    for p in 0..2 {
        let (start, end) = compute_key_group_range(p, 2, 8);
        let assigned: Vec<usize> = (start..end).collect();
        let blobs = assigned
            .iter()
            .map(|&kg| KeyGroupStateBlob::with_count(kg, 1, vec![1, 2, 3], 4))
            .collect();
        old_slices.push(SubtaskSavepointSlice::new(p, assigned, blobs));
    }
    let redistributed = SavepointMigrator::redistribute_parallelism(&old_slices, 4, 8)
        .expect("redistribute savepoint slices");
    assert_eq!(redistributed.len(), 4);

    // =========================================================================
    // 7. Orquestradores V4.0 (`pipeline::runner`)
    // =========================================================================
    let orch_rep = run_enterprise_lakehouse_pipeline(
        vec![
            TopicMessage::new("BR", "120", 100),
            TopicMessage::new("US", "200", 1_200),
        ],
        1_000,
    )
    .expect("run enterprise lakehouse orchestrator");

    let mut sql_row = Row::new();
    sql_row.insert("region".into(), Datum::Utf8("BR".into()));
    sql_row.insert("amount".into(), Datum::Int64(120));
    let sql_rep = execute_streaming_sql_query(
        "SELECT region, amount FROM payments WHERE amount > 50",
        vec!["region".into(), "amount".into()],
        &[sql_row],
    )
    .expect("execute streaming SQL orchestrator");

    let sim_rep =
        run_distributed_cluster_simulation(2, 2, 4).expect("run distributed cluster simulation");

    assert!(ledger.verify_chain());
    assert!(matches!(
        dyn_filter.evaluate("tx_5", 95_000, &HashMap::new()),
        FilterVerdict::Routed { .. }
    ));

    println!(
        "Enterprise Lakehouse V4 Showcase OK: rows={}, vec_sum={}, anomalies={}, snapshot_id={}, cache_hit_ratio={:.2}, audit_entries={}, orch_rows={}, sql_emitted={}, cluster_leader={}",
        accepted_rows,
        vec_sum,
        anomalies_flagged,
        snap.snapshot_id,
        lookup.hit_ratio(),
        ledger.len(),
        orch_rep.records_passed_dq,
        sql_rep.rows_emitted,
        sim_rep.raft_leader_id
    );
}
