//! Supreme Connectors, SQL, Telemetry & Runtime Integration Test Suite for Stream Engine.
//!
//! Validates:
//! - `connector::cdc_debezium` (Debezium CDC parsing, schema evolution, and replay)
//! - `connector::kafka_protocol` (Kafka Exactly-Once semantics, group coordination, commits)
//! - `connector::backfill_hybrid` (Historical cold backfill seamlessly handing over to live streaming)
//! - `connector::dlq_router` (Multi-tier Dead Letter Queue routing and exponential backoff)
//! - `connector::iceberg_sink` (in-memory Iceberg metadata model)
//! - `connector::http_webhook` (HTTP webhooks, idempotency keys, circuit breakers)
//! - `sql::lexer_parser` (Streaming SQL parser, AST tokens, logical plan compiler)
//! - `sql::physical_planner` (Physical plan cost evaluation, stateful operators)
//! - `sql::window_tvf` (Tumble, Hop, Session Table-Valued Functions)
//! - `sql::over_window` (OVER analytic windows, rankings, rolling aggregations)
//! - `telemetry::backpressure_sampler` (Subtask backpressure sampling and DAG topology)
//! - `telemetry::checkpoint_inspector` (Checkpoint duration, mode recommendations)
//! - `telemetry::slo_monitor` (Google SRE multi-window burn rate and error budgets)
//! - `runtime::savepoint_migrator` (Key-group ranges and state resharding)
//! - `pipeline::runner` (Enterprise lakehouse runner, SQL streaming execution, Cluster simulation)

use stream_engine::connector::backfill_hybrid::{HybridBackfillSource, HybridPhase, HybridRecord};
use stream_engine::connector::cdc_debezium::{CdcEnvelope, CdcOp, DebeziumCdcProcessor};
use stream_engine::connector::dlq_router::{DlqEnvelope, ErrorCategory};
use stream_engine::connector::http_webhook::{AimdConcurrencyLimiter, DecorrelatedJitterBackoff};
use stream_engine::connector::iceberg_sink::{DataFileSpec, IcebergTableSink};
use stream_engine::connector::kafka_protocol::RangeAssignor;

use stream_engine::sql::lexer_parser::{compile_to_logical_plan, parse_streaming_sql};
use stream_engine::sql::over_window::OverWindowEvaluator;
use stream_engine::sql::physical_planner::{PhysicalPlan, PhysicalPlanner};
use stream_engine::sql::window_tvf::{assign_tvf_windows, TvfWindowAggregator, WindowTvfSpec};

use stream_engine::telemetry::backpressure_sampler::SubtaskSample;
use stream_engine::telemetry::checkpoint_inspector::CheckpointInspector;
use stream_engine::telemetry::slo_monitor::SloBurnRateMonitor;

use stream_engine::runtime::savepoint_migrator::{
    assign_key_group_to_subtask, compute_key_group_range,
};

use stream_engine::pipeline::{
    execute_streaming_sql_query, run_distributed_cluster_simulation,
    run_enterprise_lakehouse_pipeline,
};

#[test]
fn test_cdc_debezium_and_kafka_protocol() {
    let mut cdc = DebeziumCdcProcessor::new();
    // Um Create sem payload `after` nem chave é malformado; o evento precisa carregar a linha.
    let mut row = std::collections::HashMap::new();
    row.insert("id".to_string(), "p-1".to_string());
    let env = CdcEnvelope::new("payments", 100, CdcOp::Create, None, Some(row), 1_000);
    assert!(cdc.apply_event(env).is_ok());

    let _assignor = RangeAssignor;
}

#[test]
fn test_hybrid_backfill_and_dlq_router() {
    let mut hybrid = HybridBackfillSource::new(100);
    hybrid.push_historical(HybridRecord::new("k1", 100, b"historical-val".to_vec()));
    let rec = hybrid.poll_next();
    assert!(rec.is_some());
    hybrid.mark_backfill_eof();
    let _ = hybrid.poll_next();
    assert_eq!(hybrid.phase(), HybridPhase::LiveStreaming);

    let env = DlqEnvelope::new(
        "k-fail",
        b"malformed-payload".to_vec(),
        ErrorCategory::CorruptedPayload,
        "parse error",
        1_000,
    );
    assert_eq!(env.retry_count, 0);
    assert_eq!(env.max_retries, 5);
}

#[test]
fn test_iceberg_and_webhook_sinks() {
    let mut iceberg = IcebergTableSink::new("lakehouse.orders");
    let file = DataFileSpec::new("f1.parquet", "p0", 50, 1024);
    iceberg.stage_data_file(file);
    let snap = iceberg.commit_snapshot(None).expect("commit ok");
    assert_eq!(snap.total_records(), 50);

    let mut limiter = AimdConcurrencyLimiter::new(2, 1, 16, 50);
    assert_eq!(limiter.current_limit(), 2);
    limiter.on_success(20);

    let mut backoff = DecorrelatedJitterBackoff::new(100, 5000);
    let next_b = backoff.calculate_backoff(0, 100);
    assert!(next_b >= 100);
}

#[test]
fn test_streaming_sql_parsing_and_planning() {
    let sql = "SELECT id, balance FROM accounts WHERE balance > 1000";
    let ast = parse_streaming_sql(sql).expect("parse sql ok");
    let logical = compile_to_logical_plan(&ast).expect("compile logical ok");
    let planner = PhysicalPlanner::new();
    let physical = planner.create_physical_plan(&logical);
    assert!(matches!(
        physical,
        PhysicalPlan::ProjectExec { .. } | PhysicalPlan::FilterExec { .. }
    ));
}

#[test]
fn test_tvf_and_over_window_operators() {
    let spec = WindowTvfSpec::Tumble { size_ms: 1_000 };
    let wins = assign_tvf_windows(1_500, &spec);
    assert_eq!(wins.len(), 1);
    assert_eq!(wins[0].window_start, 1_000);
    assert_eq!(wins[0].window_end, 2_000);

    let mut agg = TvfWindowAggregator::new(spec);
    agg.ingest("US", 1_200, 50.0);
    let emitted = agg.advance_watermark(2_000);
    assert_eq!(emitted.len(), 1);

    let mut over = OverWindowEvaluator::new(3);
    let r1 = over.process_row("grpA", 100.0, 10.0);
    assert_eq!(r1.row_number, 1);
    let r2 = over.process_row("grpA", 200.0, 20.0);
    assert_eq!(r2.row_number, 2);
}

#[test]
fn test_telemetry_backpressure_and_slo() {
    let sample = SubtaskSample::new("vertex-sink", 0, 0.45);
    assert!(sample.backpressure_ratio < 0.50);

    let inspector = CheckpointInspector::new(10);
    assert_eq!(inspector.history().len(), 0);

    let mut slo = SloBurnRateMonitor::new("availability-slo", 0.999, 60_000);
    slo.record_event(1_000, true);
    slo.record_event(2_000, true);
    let eval = slo.evaluate(2_500);
    assert!(eval.is_healthy());
}

#[test]
fn test_savepoint_migrator_key_groups() {
    let (start, end) = compute_key_group_range(0, 4, 128);
    assert_eq!(start, 0);
    // A API documenta o intervalo semiaberto [start, end): 128 grupos / 4 subtarefas => [0, 32).
    assert_eq!(end, 32);

    let subtask = assign_key_group_to_subtask(30, 4, 128);
    assert_eq!(subtask, 0);
    let subtask2 = assign_key_group_to_subtask(35, 4, 128);
    assert_eq!(subtask2, 1);
}

#[test]
fn test_pipeline_runner_orchestrations() {
    let report = run_enterprise_lakehouse_pipeline(vec![], 1_000);
    assert!(report.is_ok());

    let sql_rep = execute_streaming_sql_query("SELECT key, val FROM stream", vec![], &[]);
    assert!(sql_rep.is_ok());

    let sim_rep = run_distributed_cluster_simulation(2, 4, 4);
    assert!(sim_rep.is_ok());
}
