//! Suíte de integração consolidada cobrindo as Ondas 1–5 da evolução arquitetural:
//! - Onda 1: FileSink append/rotação, StreamingUnionSource O(K), checkpoints para SABA/Join/CoGroup/AsyncIo
//! - Onda 2: DiskLsmStateBackend real (.sst + manifest.json + WAL + LRU) e BackedTumblingWindow
//! - Onda 3: Pontes unificadas (PII/DQ/Audit/UDF, JobSpec, SQL sobre NDJSON, Control Plane autenticado, LocalExecutor paralelo)
//! - Onda 5: Verificação formal integrada (`verify::Checker`) e simulação determinística (`sim::Simulation`)

use std::sync::Arc;
use stream_engine::checkpoint::{read_snapshot, write_snapshot, CheckpointCoordinator, StateBundle};
use stream_engine::operator::{
    ready_after, AggregateFn, AsyncIo, BackedTumblingWindow, IntervalJoin, OutputMode,
    SabaSlidingWindow, WindowedCoGroup,
};
use stream_engine::pipeline::{
    build_authenticated_control_router, execute_parallel_tumbling, execute_sql_over_ndjson,
    run_jobspec_toml, AuditLedgerInterceptor, DataQualityInterceptor, InterceptedSource,
    PiiMaskingInterceptor, UdfFilterInterceptor, UnionMode, VecElementSource,
};
use stream_engine::queryable::MemoryView;
use stream_engine::rest::http::{Limits as HttpLimits, RequestParser};
use stream_engine::rest::router::RouteMatch;
use stream_engine::security::data_quality::{DataQualityFirewall, QualityRule};
use stream_engine::state::{open_disk_lsm_state_backend, OwnedStateBackend};
use stream_engine::types::{Offset, Record, StreamElement};
use stream_engine::udf::Limits as UdfLimits;
use stream_engine::verify::{
    BarrierModel, BarrierVariant, Checker, TpcVariant, TwoPhaseModel, WatermarkModel, WmVariant,
};
use stream_engine::{FileSink, MemorySink, OffsetStore, Pipeline, PipelineConfig, Sink};

#[test]
fn wave1_operator_checkpoints_roundtrip_inside_snapshot_file() {
    let dir = tempfile::tempdir().unwrap();

    // 1. SABA snapshot
    let mut saba = SabaSlidingWindow::new(3, 1, |a: &i64, b: &i64| (*a).min(*b)).unwrap();
    let _ = saba.on_record(&Record::new("k".to_string(), 10, 100, Offset::new(0, 0)));
    let _ = saba.on_record(&Record::new("k".to_string(), 4, 200, Offset::new(0, 1)));
    let saba_snap = saba.capture_snapshot();

    // 2. IntervalJoin snapshot
    let mut join: IntervalJoin<String, i64, i64> = IntervalJoin::new(-100, 100);
    let _ = join.on_left(&Record::new("k".to_string(), 1, 500, Offset::new(0, 0)));
    let join_snap = join.capture_snapshot();

    // 3. WindowedCoGroup snapshot
    let mut cg: WindowedCoGroup<String, i64, i64> = WindowedCoGroup::new(1000);
    let _ = cg.on_left(&Record::new("k".to_string(), 7, 250, Offset::new(0, 0)));
    let cg_snap = cg.capture_snapshot();

    // 4. AsyncIo snapshot
    let mut aio = AsyncIo::new(
        (|_x: &u64| ready_after(5), |x: &u64| x * 2),
        OutputMode::Ordered,
        4,
        10,
    );
    aio.submit(21).unwrap();
    let aio_snap = aio.capture_snapshot();

    // Persist all four operator states into a single atomic chk-0.json
    let mut coord = CheckpointCoordinator::new();
    let barrier = coord.trigger(1000);
    let bundle = StateBundle::new()
        .with_operator_state("saba", &saba_snap)
        .unwrap()
        .with_operator_state("interval_join", &join_snap)
        .unwrap()
        .with_operator_state("cogroup", &cg_snap)
        .unwrap()
        .with_operator_state("async_io", &aio_snap)
        .unwrap();
    let snap = coord.complete_with_bundle(barrier, &OffsetStore::in_memory(), bundle);
    let path = write_snapshot(dir.path(), &snap).unwrap();

    // Reopen and restore all four operators
    let loaded = read_snapshot(&path).unwrap();

    let mut saba2 = SabaSlidingWindow::new(3, 1, |a: &i64, b: &i64| (*a).min(*b)).unwrap();
    saba2
        .restore_snapshot(&loaded.operator_state("saba").unwrap().unwrap())
        .unwrap();
    let emitted = saba2.on_record(&Record::new("k".to_string(), 8, 300, Offset::new(0, 2)));
    assert_eq!(emitted.len(), 1);
    assert_eq!(emitted[0].aggregate, 4);

    let mut join2: IntervalJoin<String, i64, i64> = IntervalJoin::new(-100, 100);
    join2
        .restore_snapshot(&loaded.operator_state("interval_join").unwrap().unwrap())
        .unwrap();
    let pairs = join2.on_right(&Record::new("k".to_string(), 2, 550, Offset::new(0, 1)));
    assert_eq!(pairs.len(), 1);
    assert_eq!(pairs[0].left, 1);

    let mut cg2: WindowedCoGroup<String, i64, i64> = WindowedCoGroup::new(1000);
    cg2.restore_snapshot(&loaded.operator_state("cogroup").unwrap().unwrap())
        .unwrap();
    let _ = cg2.on_right(&Record::new("k".to_string(), 9, 300, Offset::new(0, 1)));
    let cg_out = cg2.on_watermark(1000);
    assert_eq!(cg_out.len(), 1);
    assert_eq!(cg_out[0].left, vec![7]);
    assert_eq!(cg_out[0].right, vec![9]);

    let mut aio2 = AsyncIo::new(
        (|_x: &u64| ready_after(5), |x: &u64| x * 2),
        OutputMode::Ordered,
        4,
        10,
    );
    aio2.restore_snapshot(&loaded.operator_state("async_io").unwrap().unwrap())
        .unwrap();
    let res = aio2.advance(5);
    assert_eq!(res.len(), 1);
    assert_eq!(res[0].1.completed(), Some(&42));
}

#[test]
fn wave1_file_sink_append_and_streaming_union() {
    let dir = tempfile::tempdir().unwrap();
    let out_path = dir.path().join("union.jsonl");

    let mut s1 = VecElementSource::new(
        "s1",
        vec![
            StreamElement::Record(Record::new("a".to_string(), 10i64, 100, Offset::new(0, 0))),
            StreamElement::Watermark(2000),
        ],
    );
    let mut s2 = VecElementSource::new(
        "s2",
        vec![
            StreamElement::Record(Record::new("a".to_string(), 5i64, 300, Offset::new(1, 0))),
            StreamElement::Watermark(2000),
        ],
    );
    let mut p = Pipeline::new(
        PipelineConfig {
            window_ms: 1000,
            agg: AggregateFn::Sum,
            ..Default::default()
        },
        OffsetStore::in_memory(),
    );
    let mut sink = FileSink::append(&out_path).unwrap();
    let outcome = p
        .execute_union_to_sink(
            &mut [&mut s1, &mut s2],
            UnionMode::ByEventTime,
            |v| v,
            |_| true,
            |k, _| k.clone(),
            &mut sink,
        )
        .unwrap();
    sink.flush().unwrap();
    assert!(outcome.results.is_empty());
    assert_eq!(sink.count(), 1);
    let text = std::fs::read_to_string(&out_path).unwrap();
    assert!(text.contains("\"aggregate\":15"));
}

#[test]
fn wave2_disk_lsm_and_backed_tumbling_window_recover_after_reopen() {
    let dir = tempfile::tempdir().unwrap();
    {
        let backend = open_disk_lsm_state_backend::<(String, i64), _>(dir.path()).unwrap();
        let mut bw = BackedTumblingWindow::new(1000, AggregateFn::Sum, backend);
        let _ = bw
            .on_record(&Record::new("sku:A".to_string(), 10i64, 100, Offset::new(0, 0)))
            .unwrap();
        let _ = bw
            .on_record(&Record::new("sku:A".to_string(), 25i64, 400, Offset::new(0, 1)))
            .unwrap();
        bw.backend_mut().flush_owned().unwrap();
    }

    // Reabre o DiskLsmStateBackend e rehidrata a janela a partir das SSTables em disco.
    let backend2 = open_disk_lsm_state_backend::<(String, i64), _>(dir.path()).unwrap();
    let mut bw2 = BackedTumblingWindow::new(1000, AggregateFn::Sum, backend2);
    let restored = bw2.restore_keys([("sku:A".to_string(), 0i64)]).unwrap();
    assert_eq!(restored, 1);
    let emitted = bw2.on_watermark(1000).unwrap();
    assert_eq!(emitted.len(), 1);
    assert_eq!(emitted[0].aggregate, 35);
    assert_eq!(
        bw2.backend_mut()
            .get_owned(&("sku:A".to_string(), 0i64))
            .unwrap(),
        None
    );
}

#[test]
fn wave3_unified_bridges_work_end_to_end() {
    // 1. Security + UDF interceptors inside Pipeline
    let mut src = VecElementSource::new(
        "s",
        vec![
            StreamElement::Record(Record::new("a".to_string(), 5i64, 100, Offset::new(0, 0))),
            StreamElement::Record(Record::new("a".to_string(), 50i64, 200, Offset::new(0, 1))),
            StreamElement::Watermark(2000),
        ],
    );
    let udf = UdfFilterInterceptor::compile("value >= 20", UdfLimits::default()).unwrap();
    let mut s_udf = InterceptedSource::new(&mut src, udf);
    let mut s_audit =
        InterceptedSource::new(&mut s_udf, AuditLedgerInterceptor::new("engine", "stream"));
    let mut p = Pipeline::new(
        PipelineConfig {
            window_ms: 1000,
            agg: AggregateFn::Sum,
            ..Default::default()
        },
        OffsetStore::in_memory(),
    );
    let mut sink = MemorySink::new();
    let res = p
        .execute(&mut s_audit, |v| v, |_| true, |k, _| k.clone(), &mut sink)
        .unwrap();
    assert_eq!(res.len(), 1);
    assert_eq!(res[0].aggregate, 50);
    assert!(s_audit.interceptor().ledger.verify_chain());
    assert_eq!(s_audit.interceptor().ledger.len(), 1);

    // 2. PII + DQ interceptors
    let mut raw = VecElementSource::new(
        "raw",
        vec![
            StreamElement::Record(Record::new(
                "alice@example.com".to_string(),
                "".to_string(),
                100,
                Offset::new(0, 0),
            )),
            StreamElement::Record(Record::new(
                "bob@example.com".to_string(),
                "12".to_string(),
                200,
                Offset::new(0, 1),
            )),
            StreamElement::Watermark(2000),
        ],
    );
    let mut fw = DataQualityFirewall::new();
    fw.add_rule(QualityRule::NotEmpty {
        field: "value".into(),
    });
    let mut s_pii = InterceptedSource::new(&mut raw, PiiMaskingInterceptor::new());
    let mut s_dq = InterceptedSource::new(&mut s_pii, DataQualityInterceptor::new(fw));
    let mut p2 = Pipeline::new(PipelineConfig::default(), OffsetStore::in_memory());
    let mut sink2 = MemorySink::new();
    let res2 = p2
        .execute(&mut s_dq, |v| v, |_| true, |k, _| k.clone(), &mut sink2)
        .unwrap();
    assert_eq!(res2.len(), 1);
    assert_ne!(res2[0].key, "bob@example.com");

    // 3. Streaming SQL over NDJSON
    let ndjson = br#"{"region":"BR","amount":200}
{"region":"US","amount":10}
"#;
    let mut out_buf = Vec::new();
    let sql_rep = execute_sql_over_ndjson(
        "SELECT region, amount FROM orders WHERE amount > 100 LIMIT 5",
        &ndjson[..],
        Some(&mut out_buf),
    )
    .unwrap();
    assert_eq!(sql_rep.rows_emitted, 1);

    // 4. JobSpec TOML execution
    let job_toml = r#"
name = "smoke-dag"

[[nodes]]
id = "src"
kind = "source"
source = "memory"
time_field = "ts"
records = [
  { key = "a", value = 10, ts = 100 },
  { key = "a", value = 20, ts = 200 },
]

[[nodes]]
id = "out"
kind = "sink"
inputs = ["src"]
sink = "memory"
"#;
    let (job_out, mermaid) = run_jobspec_toml(job_toml).unwrap();
    assert_eq!(job_out.stats.records_in, 2);
    assert!(mermaid.contains("flowchart"));

    // 5. Authenticated Control Plane router
    let metrics = Arc::new(stream_engine::Metrics::new());
    metrics.inc_records_in(42);
    let view = Arc::new(
        MemoryView::from_snapshot(1, vec![("k1".to_string(), "v1".to_string())]).unwrap(),
    );
    let router = build_authenticated_control_router("tok-xyz", metrics, view).unwrap();
    let mut parser = RequestParser::new(HttpLimits::default());
    let req = parser
        .feed(b"GET /metrics HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer tok-xyz\r\n\r\n")
        .unwrap()
        .unwrap();
    let RouteMatch::Found(h, params) = router.route(req.method, &req.path) else {
        panic!("rota /metrics não encontrada");
    };
    let resp = h(&req, &params);
    assert_eq!(resp.status, 200);
    assert!(String::from_utf8_lossy(&resp.body).contains("stream_engine_records_in_total 42"));

    // 6. Opt-in Parallel Tumbling Execution
    let parallel_res = execute_parallel_tumbling(
        vec![
            Record::new("x".to_string(), 3, 100, Offset::new(0, 0)),
            Record::new("x".to_string(), 4, 200, Offset::new(0, 1)),
            Record::new("y".to_string(), 9, 1200, Offset::new(0, 2)),
        ],
        1000,
        AggregateFn::Sum,
        2,
    )
    .unwrap();
    assert_eq!(parallel_res.len(), 2);
    assert_eq!(parallel_res[0].aggregate, 7);
    assert_eq!(parallel_res[1].aggregate, 9);
}

#[test]
fn wave5_formal_model_checker_verifies_engine_protocols() {
    let checker = Checker::default();

    let barrier = BarrierModel::new([1, 1], [1, 1], BarrierVariant::Aligned).unwrap();
    assert!(checker.check(&barrier).unwrap().is_verified());

    let two_phase = TwoPhaseModel::new(2, 1, TpcVariant::Correct).unwrap();
    assert!(checker.check(&two_phase).unwrap().is_verified());

    let watermark = WatermarkModel::new(2, 2, WmVariant::MinOverAll).unwrap();
    assert!(checker.check(&watermark).unwrap().is_verified());
}
