//! Demonstração do feature store: ingestão fora de ordem, as-of, agregação e treino.

use stream_engine::feature_store::{
    build_training_set, AggConfig, AggKind, FeatureDef, FeatureStore, LabelEvent, StreamAggregator,
    TrainingSpec, Value, ValueType,
};

fn main() {
    if let Err(e) = run() {
        eprintln!("erro: {e}");
    }
}

fn run() -> stream_engine::feature_store::Result<()> {
    let mut store = FeatureStore::default();
    store.register(FeatureDef::new("saldo", "user", ValueType::Float).with_ttl_ms(1_000))?;
    store.ingest("saldo", "ana", 500, Value::Float(50.0))?;
    store.ingest("saldo", "ana", 100, Value::Float(10.0))?; // fora de ordem
    store.ingest("saldo", "ana", 900, Value::Float(90.0))?;

    println!("as_of(ana, 450)  = {:?}", store.as_of("saldo", "ana", 450)?);
    println!("as_of(ana, 50)   = {:?}", store.as_of("saldo", "ana", 50)?);
    println!(
        "online(ana, 950) = {:?}",
        store.online("saldo", "ana", 950)?
    );
    println!(
        "online(ana,2500) = {:?}",
        store.online("saldo", "ana", 2_500)?
    );

    let cfg = AggConfig::new("cliques", "user", AggKind::Count, 300).with_lateness_ms(1_000);
    let mut agg = StreamAggregator::new(cfg)?;
    for t in [120, 380, 410, 700, 880] {
        agg.push("ana", t, 1.0)?;
    }
    println!("cliques(ana, 450) = {:?}", agg.query("ana", 450));

    let labels = [
        LabelEvent::new("user", "ana", 450, 0.0),
        LabelEvent::new("user", "ana", 950, 1.0),
    ];
    let spec = TrainingSpec {
        features: vec!["saldo".into()],
        aggregates: vec!["cliques".into()],
        embargo_ms: 10,
        ..TrainingSpec::default()
    };
    let set = build_training_set(&store, &[agg], &labels, &spec)?;
    set.verify_no_leakage()?;
    for row in &set.rows {
        let vals: Vec<_> = row
            .cells
            .iter()
            .map(|c| c.as_ref().map(|c| &c.value))
            .collect();
        println!("rótulo t={} y={} -> {:?}", row.label_time, row.label, vals);
    }
    println!("sem vazamento: ok ({} linhas)", set.rows.len());
    Ok(())
}
