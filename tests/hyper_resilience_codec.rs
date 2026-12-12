//! Suíte de integração exaustiva V3.0: Resiliência (Agentes 19–21), Wire Codec/Schema/Outbox (Agentes 22–24) & Telemetria (Agentes 25–26).

use stream_engine::codec::{
    decode_varint, encode_varint, rle_compress, rle_decompress, zigzag_decode, zigzag_encode,
    CompatibilityMode, FieldSpec, FieldType, SchemaRegistry, WireFrame,
};
use stream_engine::resilience::{
    compute_decorrelated_jitter_backoff_ms, compute_exponential_backoff_ms, BreakerState,
    CircuitBreaker, DeadLetterQueue, DeadLetterRecord, DeterministicFaultInjector,
    KeyedFairRateLimiter, TokenBucketLimiter,
};
use stream_engine::sink::TransactionalOutboxSink;
use stream_engine::telemetry::{
    FlamegraphProfiler, LatencyHistogram, LineageEdge, LineageTracker, PrometheusRegistry,
};

#[test]
fn circuit_breaker_dlq_and_backoff_e2e() {
    let mut cb = CircuitBreaker::new(2, 1000, 1);
    assert_eq!(cb.state(), BreakerState::Closed);
    assert!(cb.allow_request(100));
    cb.record_failure(100);
    cb.record_failure(110);
    assert_eq!(cb.state(), BreakerState::Open);
    assert!(!cb.allow_request(500));
    assert!(cb.remaining_cooldown_ms(500) > 0);
    assert!(cb.allow_request(1200));
    assert_eq!(cb.state(), BreakerState::HalfOpen);
    cb.record_success();
    assert_eq!(cb.state(), BreakerState::Closed);

    let mut dlq = DeadLetterQueue::new(4);
    dlq.push(DeadLetterRecord {
        payload: "bad-json",
        reason: "syntax".into(),
        timestamp_ms: 100,
        attempts: 3,
    });
    assert_eq!(dlq.len(), 1);
    assert_eq!(dlq.drain_by_reason("syntax").len(), 1);
    // Fórmula documentada: base * 2^(attempt - 1) => 100 * 2^2 = 400 para attempt = 3.
    assert_eq!(compute_exponential_backoff_ms(3, 100, 5000), 400);
    let jitter = compute_decorrelated_jitter_backoff_ms(2, 100, 200, 5000, 42);
    assert!((100..=5000).contains(&jitter));
}

#[test]
fn rate_limiter_and_deterministic_fault_injector_e2e() {
    let mut limiter = TokenBucketLimiter::new(100.0, 50.0, 0);
    assert!(limiter.try_acquire(30.0, 0));
    assert!(!limiter.try_acquire(30.0, 0));
    assert!(limiter.time_until_available_ms(30.0, 0) > 0);
    assert!(limiter.try_acquire(30.0, 500));

    let mut fair = KeyedFairRateLimiter::new(100.0, 20.0, 16);
    assert!(fair.try_acquire(&"tenant-a", 15.0, 0));
    assert!(fair.try_acquire(&"tenant-b", 15.0, 0));

    let mut inj1 = DeterministicFaultInjector::new(0xCAFEBABE, 250_000);
    let mut inj2 = DeterministicFaultInjector::new(0xCAFEBABE, 250_000);
    for _ in 0..32 {
        assert_eq!(inj1.poll_fault(64), inj2.poll_fault(64));
    }
    inj1.schedule_network_partition(32, 40);
    let _ = inj1.poll_fault(64);
    assert!(inj1.is_partitioned());
}

#[test]
fn wire_frame_and_schema_registry_e2e() {
    let mut buf = Vec::new();
    encode_varint(300, &mut buf);
    let (decoded_v, used) = decode_varint(&buf).unwrap();
    assert_eq!(decoded_v, 300);
    assert_eq!(used, buf.len());
    assert_eq!(zigzag_decode(zigzag_encode(-123456)), -123456);

    let rle = rle_compress(b"aaaaabbbbcc");
    assert_eq!(rle_decompress(&rle).unwrap(), b"aaaaabbbbcc");

    let frame = WireFrame {
        flags: 1,
        sequence: 42,
        timestamp_ms: 987654321,
        payload: b"hello-sewf".to_vec(),
    };
    let bytes = frame.encode();
    let roundtrip = WireFrame::decode(&bytes).unwrap();
    assert_eq!(roundtrip, frame);

    let batch_bytes = WireFrame::encode_batch(&[frame.clone(), frame.clone()]);
    let batch_decoded = WireFrame::decode_batch(&batch_bytes).unwrap();
    assert_eq!(batch_decoded.len(), 2);

    let mut reg = SchemaRegistry::new(CompatibilityMode::FullTransitive);
    let v1 = reg
        .register(
            "orders",
            vec![FieldSpec {
                name: "id".into(),
                field_type: FieldType::Int64,
                nullable: false,
                has_default: false,
            }],
        )
        .unwrap();
    assert_eq!(v1, 1);
    let v2 = reg
        .register(
            "orders",
            vec![
                FieldSpec {
                    name: "id".into(),
                    field_type: FieldType::Int64,
                    nullable: false,
                    has_default: false,
                },
                FieldSpec {
                    name: "note".into(),
                    field_type: FieldType::Utf8,
                    nullable: true,
                    has_default: true,
                },
            ],
        )
        .unwrap();
    assert_eq!(v2, 2);
    assert!(reg.get_version("orders", 1).is_some());
}

#[test]
fn transactional_outbox_and_telemetry_e2e() {
    let mut outbox = TransactionalOutboxSink::new();
    assert!(outbox.stage(1, "k1", Some(100), 1000));
    assert!(!outbox.stage(1, "k1", Some(999), 1000));
    assert!(outbox.stage(2, "k1", Some(200), 1500));
    assert!(outbox.stage(3, "k2", Some(50), 1200));
    assert!(outbox.stage(4, "k2", None, 1600));
    outbox.commit_up_to(2000);
    let compacted = outbox.compact_committed();
    assert_eq!(compacted.get(&"k1"), Some(&200));
    assert_eq!(compacted.get(&"k2"), None);
    assert!(outbox.prune_idempotency_ledger_before(1500) >= 1);

    let mut hist = LatencyHistogram::new();
    hist.record_us(120);
    hist.record_us(480);
    assert_eq!(hist.count(), 2);
    assert!(hist
        .to_prometheus("op_latency_us")
        .contains("op_latency_us_count 2"));

    let mut prom = PrometheusRegistry::new();
    prom.inc_counter("records_total", 10);
    prom.inc_labeled_counter("http_requests", "status", "200", 5);
    prom.set_gauge("inflight_alignment", 2.0);
    assert!(prom.render_text().contains("records_total"));
    assert!(prom.render_json().contains("records_total"));

    let mut lineage = LineageTracker::new();
    lineage.record_edge(LineageEdge {
        source_partition: 0,
        source_offset: 7,
        operator_id: "tumbling_win".into(),
        window_end: 5000,
        sink_txn_id: 99,
    });
    assert_eq!(lineage.trace_sink_txn(99).len(), 1);
    assert_eq!(lineage.trace_source_offset(0, 7).len(), 1);

    let mut prof = FlamegraphProfiler::new();
    prof.record_sample(&["pipeline", "window", "aggregate"], 450);
    assert_eq!(prof.hotspots(1).len(), 1);
    assert!(prof
        .export_folded()
        .contains("pipeline;window;aggregate 450"));
}
