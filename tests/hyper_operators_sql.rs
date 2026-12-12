//! Suíte de integração exaustiva V3.0: Operadores Avançados (Agentes 09–16) & Motor Streaming SQL (Agentes 17–18).

use stream_engine::operator::{
    AfterMatchSkipStrategy, CepOperator, CepPattern, ChangelogMaterializer, ChangelogRecord,
    CountMinSketch, DedupOutcome, DedupRetentionPolicy, DeduplicationOperator, EvictorSpec,
    HierarchicalTimerWheel, HyperLogLog, RetractSumAggregator, RowKind, StreamingQuantiles,
    StreamingTopN, TemporalTableJoin, TriggerAction, TriggerSpec, TriggeredWindowPane,
};
use stream_engine::sql::{
    estimate_plan_cost, explain_plan, fold_constants, optimize_plan, Datum, Expr, LogicalPlan,
    SqlRow,
};

#[test]
fn timer_wheel_and_trigger_evictor_e2e() {
    let mut wheel = HierarchicalTimerWheel::new(0, 10, 64);
    wheel.schedule(25, "user-b");
    wheel.schedule(15, "user-a");
    wheel.schedule(15, "user-a");
    wheel.schedule(40, "user-c");
    assert_eq!(wheel.peek_next_expiration(), Some(15));
    assert!(wheel.cancel(40, &"user-c"));

    let fired = wheel.advance_to(20);
    assert_eq!(fired.len(), 1);
    assert_eq!(fired[0].key, "user-a");
    assert_eq!(wheel.metrics().fired_total, 1);

    assert_eq!(
        TriggerSpec::Count(3).evaluate(3, 0, 100, 1000),
        TriggerAction::Fire
    );
    let composite = TriggerSpec::Any(vec![TriggerSpec::Count(2), TriggerSpec::EventTime]);
    assert_eq!(composite.evaluate(2, 0, 100, 1000), TriggerAction::Fire);

    let mut elems = vec![(100, "a"), (200, "b"), (300, "c")];
    let evicted = EvictorSpec::KeepLastCount(2).evict(&mut elems, 300);
    assert_eq!(evicted, 1);
    assert_eq!(elems.len(), 2);

    let mut pane = TriggeredWindowPane::new(0, 1000, TriggerSpec::Count(2))
        .with_pre_evictor(EvictorSpec::KeepLastCount(2));
    assert!(pane.on_element(100, 0, "x", 50).is_none());
    let fired_pane = pane.on_element(200, 10, "y", 150).unwrap();
    assert_eq!(fired_pane.len(), 2);
}

#[test]
fn cep_pattern_matching_and_timeout_e2e() {
    let pattern = CepPattern::begin("login", |e: &&str| *e == "login")
        .next("transfer", |e: &&str| *e == "transfer")
        .within(500)
        .after_match_skip(AfterMatchSkipStrategy::SkipPastLastEvent);
    let mut cep = CepOperator::new(pattern);
    let (m1, t1) = cep.process("acct-1", "login", 100);
    assert!(m1.is_empty() && t1.is_empty());
    let (m2, _t2) = cep.process("acct-1", "transfer", 350);
    assert_eq!(m2.len(), 1);
    assert_eq!(m2[0].start_ts, 100);
    assert_eq!(m2[0].end_ts, 350);

    // Timeout via watermark advancement
    cep.process("acct-2", "login", 1000);
    let timed_out = cep.advance_watermark(2000);
    assert_eq!(timed_out.len(), 1);
    assert_eq!(cep.metrics().matches_emitted, 1);
}

#[test]
fn changelog_retract_and_sketches_e2e() {
    let mut agg = RetractSumAggregator::new();
    let out1 = agg.apply(ChangelogRecord {
        kind: RowKind::Insert,
        key: "k1",
        value: 10,
        timestamp: 100,
    });
    assert_eq!(out1.len(), 1);
    assert_eq!(agg.current_sum(&"k1"), Some(10));

    let out2 = agg.apply(ChangelogRecord {
        kind: RowKind::Insert,
        key: "k1",
        value: 20,
        timestamp: 200,
    });
    assert_eq!(out2.len(), 2);
    assert_eq!(agg.current_sum(&"k1"), Some(30));
    assert_eq!(agg.current_min(&"k1"), Some(10));
    assert_eq!(agg.current_max(&"k1"), Some(20));

    let mut mat = ChangelogMaterializer::new();
    let chg = mat.upsert("u1", "gold", 100);
    assert_eq!(chg.len(), 1);
    let chg2 = mat.upsert("u1", "platinum", 200);
    assert_eq!(chg2.len(), 2);

    let mut hll = HyperLogLog::new(10);
    for i in 0..200u32 {
        hll.add_bytes(&i.to_le_bytes());
    }
    assert!(hll.estimate() > 150.0);
    assert!(hll.relative_error() > 0.0);

    let mut cms = CountMinSketch::new(4, 128);
    cms.add_conservative(b"hot-key", 42);
    assert!(cms.estimate(b"hot-key") >= 42);
    assert_eq!(cms.total_count(), 42);

    let mut q = StreamingQuantiles::new();
    for v in [10.0, 20.0, 30.0, 40.0, 50.0] {
        q.insert(v);
    }
    assert_eq!(q.quantile(0.5), Some(30.0));
    assert!(q.iqr().unwrap() >= 15.0);
}

#[test]
fn temporal_join_top_n_and_dedup_e2e() {
    let mut tjoin = TemporalTableJoin::new();
    tjoin.upsert_version("USD", 100, 500);
    tjoin.upsert_version("USD", 300, 520);
    let joined = tjoin.join_probe("USD", 10, 250).unwrap();
    assert_eq!(joined.build_version, 500);
    assert_eq!(joined.version_ts, 100);
    tjoin.delete_version("USD", 400);
    assert!(tjoin.lookup_as_of(&"USD", 450).is_none());

    let mut topn = StreamingTopN::new(2);
    topn.update("global", "item-a", 10);
    topn.update("global", "item-b", 30);
    let diffs = topn.update_with_retract_diffs("global", "item-c", 20);
    assert!(!diffs.is_empty());
    let rank = topn.top_n(&"global");
    assert_eq!(rank.len(), 2);
    assert_eq!(rank[0].item_key, "item-b");
    assert_eq!(rank[1].item_key, "item-c");

    let mut dedup = DeduplicationOperator::with_policy(1000, DedupRetentionPolicy::KeepFirst, 1024);
    assert_eq!(dedup.check_and_record("msg-1", 100), DedupOutcome::Unique);
    assert_eq!(
        dedup.check_and_record("msg-1", 500),
        DedupOutcome::Duplicate
    );
    assert_eq!(dedup.check_and_record("msg-1", 1200), DedupOutcome::Unique);
    assert!(dedup.duplicate_ratio() > 0.0);
}

#[test]
fn streaming_sql_expr_and_optimizer_e2e() {
    let mut row = SqlRow::new();
    row.insert("amount".into(), Datum::Int64(150));
    let pred = Expr::Gt(
        Box::new(Expr::Column("amount".into())),
        Box::new(Expr::Add(
            Box::new(Expr::Literal(Datum::Int64(50))),
            Box::new(Expr::Literal(Datum::Int64(50))),
        )),
    );
    assert!(pred.eval_predicate(&row));
    assert_eq!(
        fold_constants(&pred),
        Expr::Gt(
            Box::new(Expr::Column("amount".into())),
            Box::new(Expr::Literal(Datum::Int64(100)))
        )
    );

    let plan = LogicalPlan::Filter {
        predicate: pred,
        input: Box::new(LogicalPlan::Scan {
            source: "orders".into(),
            columns: vec!["amount".into()],
        }),
    };
    let opt = optimize_plan(plan.clone());
    assert!(explain_plan(&opt).contains("Scan: source=orders"));
    assert!(estimate_plan_cost(&opt) > 0.0);
}
