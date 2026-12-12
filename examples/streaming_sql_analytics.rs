//! Showcase V3.0: Streaming SQL Otimizado + Sketches Probabilísticos (HLL, Top-N) + Exportador Prometheus.

use stream_engine::operator::{HyperLogLog, StreamingTopN};
use stream_engine::sql::{optimize_plan, Datum, Expr, LogicalPlan, SqlRow};
use stream_engine::telemetry::{LatencyHistogram, PrometheusRegistry};

fn main() {
    let raw_plan = LogicalPlan::Filter {
        predicate: Expr::Gt(
            Box::new(Expr::Column("latency_ms".into())),
            Box::new(Expr::Add(
                Box::new(Expr::Literal(Datum::Int64(20))),
                Box::new(Expr::Literal(Datum::Int64(30))),
            )),
        ),
        input: Box::new(LogicalPlan::Scan {
            source: "edge_telemetry".into(),
            columns: vec!["region".into(), "user_id".into(), "latency_ms".into()],
        }),
    };

    let optimized = optimize_plan(raw_plan);
    println!("Plano lógico otimizado: {:?}", optimized);

    let predicate = match &optimized {
        LogicalPlan::Filter { predicate, .. } => predicate.clone(),
        _ => unreachable!(),
    };

    let mut hll = HyperLogLog::new(10);
    let mut topn = StreamingTopN::new(3);
    let mut hist = LatencyHistogram::new();
    let mut prom = PrometheusRegistry::new();

    let events = vec![
        ("us-east", "u-101", 85i64),
        ("eu-west", "u-202", 140i64),
        ("sa-east", "u-303", 40i64),
        ("ap-south", "u-404", 210i64),
    ];

    for (region, user, lat_ms) in events {
        let mut row = SqlRow::new();
        row.insert("region".into(), Datum::Utf8(region.into()));
        row.insert("user_id".into(), Datum::Utf8(user.into()));
        row.insert("latency_ms".into(), Datum::Int64(lat_ms));

        hll.add_bytes(user.as_bytes());
        hist.record_us((lat_ms as u64) * 1000);

        if predicate.eval_predicate(&row) {
            prom.inc_counter("high_latency_events_total", 1);
            topn.update("global", region, lat_ms);
        }
    }

    println!("Cardinalidade estimada (HLL): {:.1}", hll.estimate());
    println!(
        "Top-3 regiões por pico de latência: {:?}",
        topn.top_n(&"global")
    );
    println!("{}", hist.to_prometheus("edge_latency_us"));
    println!("{}", prom.render_text());
}
