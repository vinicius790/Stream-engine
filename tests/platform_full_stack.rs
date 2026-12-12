use std::collections::{BTreeMap, HashMap};
use std::ffi::{CStr, CString};
use stream_engine::connector::cdc_debezium::{CdcEnvelope, CdcOp};
use stream_engine::ffi::{se_engine_advance_watermark, se_engine_drain_json, se_engine_free, se_engine_ingest, se_engine_new, se_string_free};
use stream_engine::security::quota_governor::TenantPriorityClass;
use stream_engine::sql::expr::{Datum, Row};
use stream_engine::{ChangelogStateBackend, ColumnarStreamEngine, ContinuousSqlEngine, LiveCluster, MemorySink, Offset, OwnedStateBackend, ParserFuzzSuite, Record, SefCatalogStatsBridge, StreamPlatform, UnalignedCheckpointCoordinator, VectorizedDataStreamExecutor};

#[test]
fn full_platform_and_horizon_integration() {
    let p_dir = tempfile::tempdir().unwrap();
    let mut plat = StreamPlatform::open(p_dir.path().join("lsm"), p_dir.path().join("ckpt"), "s3://lakehouse/orders", [11u8; 32]).unwrap();
    plat.onboard_tenant("tenant-alpha", "alice", 10_000, TenantPriorityClass::MissionCritical);
    plat.intelligence.index_embedding(1, &[0.8, 0.2, 0.4, 0.6]).unwrap();
    let rec = Record::new("sku-1".into(), "user@corp.com".into(), 100, Offset::new(0, 0));
    let (gov, _, _) = plat.process_governed_event("tenant-alpha", "alice", 1, rec, 20, &[1.0, 1.0, 0.3, 1.5], &[0.8, 0.2, 0.4, 0.6]).unwrap();
    assert!(gov.pii_redacted);
    let cdc = CdcEnvelope::new(1, "orders", CdcOp::Create, 900).with_key("ord-1").with_after(HashMap::from([("id".into(), "ord-1".into()), ("region".into(), "BR".into())]));
    assert_eq!(plat.ingest_cdc_and_commit_iceberg(cdc, "s3://lakehouse/orders/f1.parquet", "BR").unwrap().len(), 1);
    let _ = plat.create_incremental_savepoint(1000).unwrap();
    assert!(plat.health_report(1000).unwrap().audit_chain_valid);

    let cl_dir = tempfile::tempdir().unwrap();
    let mut cb: ChangelogStateBackend<String, i64> = ChangelogStateBackend::open(cl_dir.path(), 4).unwrap();
    cb.put_owned("k".into(), 10).unwrap();
    assert_eq!(cb.materialize_to_lsm().unwrap(), 1);
    assert_eq!(cb.get_owned(&"k".to_string()).unwrap(), Some(10));

    let mut uc = UnalignedCheckpointCoordinator::<String>::new(2).unwrap();
    uc.enqueue_input(0, 1, "m".into()).unwrap();
    assert_eq!(uc.on_first_barrier_unaligned(1, 0, 100, BTreeMap::new()).unwrap().checkpoint_id, 1);

    let ve = VectorizedDataStreamExecutor::new(1000, 2).unwrap();
    let (vr, _, _) = ve.execute_filtered_tumbling_sum(&[("a".into(), 50, 100)], 10, 100).unwrap();
    assert_eq!(vr.simd_selected_sum, 50);

    let fr = ParserFuzzSuite::run_campaign(42, 20);
    assert_eq!(fr.sql_parsed_ok + fr.sql_rejected_cleanly, 20);

    let mut sql = ContinuousSqlEngine::compile("SELECT region, SUM(amount) AS total FROM orders GROUP BY region, TUMBLE(ts, 1000)").unwrap();
    let mut r = Row::new(); r.insert("region".into(), Datum::Utf8("BR".into())); r.insert("amount".into(), Datum::Int64(100)); r.insert("ts".into(), Datum::Int64(100));
    assert_eq!(sql.explain_analyze(&[r]).unwrap().changelog_emitted, 1);

    let mut col = ColumnarStreamEngine::new(4, 1000).unwrap();
    col.push(Record::new("k".into(), 5, 100, Offset::new(0, 0))).unwrap();
    assert_eq!(col.finish_to_sink(&mut MemorySink::new()).unwrap().len(), 1);

    let cl = LiveCluster::start(2).unwrap();
    let cr = cl.execute_job(vec![Record::new("k".into(), 5, 100, Offset::new(0, 0))], 1000, 2000, 2).unwrap();
    assert_eq!(cr.results[0].aggregate, 5);
    cl.shutdown();

    let h = se_engine_new(1000, 1); let kc = CString::new("ffi:k").unwrap();
    unsafe {
        assert_eq!(se_engine_ingest(h, kc.as_ptr(), 42, 100), 0);
        assert_eq!(se_engine_advance_watermark(h, 1000), 1);
        let p = se_engine_drain_json(h); let txt = CStr::from_ptr(p).to_str().unwrap().to_string();
        se_string_free(p); se_engine_free(h); assert!(txt.contains("\"aggregate\":42"));
    }
    let _ = SefCatalogStatsBridge;
}
