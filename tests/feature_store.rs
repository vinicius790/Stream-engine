//! Testes de propriedade (sequências aleatórias determinísticas): sem vazamento de futuro.

use std::collections::BTreeMap;
use stream_engine::feature_store::{
    build_training_set, AggConfig, AggKind, FeatureDef, FeatureStore, LabelEvent, StreamAggregator,
    TrainingSpec, Value, ValueType,
};

struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        self.0 >> 33
    }
    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
    fn between(&mut self, lo: i64, hi: i64) -> i64 {
        lo + self.below((hi - lo) as u64) as i64
    }
}

const ENTITIES: [&str; 3] = ["e0", "e1", "e2"];

#[test]
fn as_of_matches_oracle_and_never_leaks() {
    for seed in 0..25u64 {
        for ttl in [None, Some(40u64)] {
            let mut rng = Rng(seed + 1);
            let mut def = FeatureDef::new("f", "user", ValueType::Int);
            def.ttl_ms = ttl;
            let mut store = FeatureStore::default();
            store.register(def).unwrap();
            let mut oracle: BTreeMap<&str, BTreeMap<i64, i64>> = BTreeMap::new();
            for i in 0..300i64 {
                let e = ENTITIES[rng.below(3) as usize];
                let ts = rng.between(0, 500);
                store.ingest("f", e, ts, Value::Int(i)).unwrap();
                oracle.entry(e).or_default().insert(ts, i);
            }
            for _ in 0..300 {
                let e = ENTITIES[rng.below(3) as usize];
                let t = rng.between(-10, 520);
                let got = store.as_of("f", e, t).unwrap();
                if let Some((ts, _)) = got {
                    assert!(ts <= t, "vazamento: {ts} > {t}");
                    if let Some(ttl) = ttl {
                        assert!(t - ts <= ttl as i64);
                    }
                }
                let want = oracle
                    .get(e)
                    .and_then(|m| m.range(..=t).next_back())
                    .filter(|(ts, _)| ttl.is_none_or(|l| t - **ts <= l as i64));
                match (got, want) {
                    (None, None) => {}
                    (Some((ts, v)), Some((wts, wv))) => {
                        assert_eq!(ts, *wts);
                        assert_eq!(v, &Value::Int(*wv));
                    }
                    other => panic!("divergência: {other:?}"),
                }
            }
        }
    }
}

#[test]
fn online_is_latest_event_time() {
    let mut rng = Rng(99);
    let mut store = FeatureStore::default();
    store
        .register(FeatureDef::new("f", "user", ValueType::Int))
        .unwrap();
    let mut oracle: BTreeMap<&str, BTreeMap<i64, i64>> = BTreeMap::new();
    for i in 0..400i64 {
        let e = ENTITIES[rng.below(3) as usize];
        let ts = rng.between(0, 1000);
        store.ingest("f", e, ts, Value::Int(i)).unwrap();
        oracle.entry(e).or_default().insert(ts, i);
    }
    for e in ENTITIES {
        let (wts, wv) = oracle[e].iter().next_back().unwrap();
        let (ts, v) = store.online("f", e, 2000).unwrap().unwrap();
        assert_eq!((ts, v), (*wts, &Value::Int(*wv)));
        let hist = store.history("f", e, i64::MIN, i64::MAX).unwrap();
        assert_eq!(hist.len(), oracle[e].len());
        assert!(hist.windows(2).all(|w| w[0].0 < w[1].0));
    }
}

#[test]
fn windows_match_bruteforce_and_exclude_future() {
    for seed in 0..20u64 {
        let mut rng = Rng(seed + 7);
        let mk = |k| {
            StreamAggregator::new(
                AggConfig::new("a", "user", k, 30)
                    .with_lateness_ms(100_000)
                    .with_caps(10_000, 100),
            )
            .unwrap()
        };
        let mut aggs = [mk(AggKind::Count), mk(AggKind::Sum), mk(AggKind::Avg)];
        let mut events: BTreeMap<&str, Vec<(i64, f64)>> = BTreeMap::new();
        for _ in 0..300 {
            let e = ENTITIES[rng.below(3) as usize];
            let ts = rng.between(0, 400);
            let x = rng.below(100) as f64;
            for a in aggs.iter_mut() {
                assert!(a.push(e, ts, x).unwrap());
            }
            events.entry(e).or_default().push((ts, x));
        }
        for _ in 0..300 {
            let e = ENTITIES[rng.below(3) as usize];
            let t = rng.between(-5, 430);
            let Some(all) = events.get(e) else {
                continue;
            };
            let inw: Vec<f64> = all
                .iter()
                .filter(|(ts, _)| *ts <= t && t - *ts < 30)
                .map(|(_, x)| *x)
                .collect();
            let sum: f64 = inw.iter().sum();
            assert_eq!(aggs[0].query(e, t), Some(Value::Int(inw.len() as i64)));
            assert_eq!(aggs[1].query(e, t), Some(Value::Float(sum)));
            let avg = if inw.is_empty() {
                None
            } else {
                Some(Value::Float(sum / inw.len() as f64))
            };
            assert_eq!(aggs[2].query(e, t), avg);
        }
    }
}

fn feed(rng: &mut Rng, lo: i64, hi: i64, store: &mut FeatureStore, agg: &mut StreamAggregator) {
    for i in 0..200i64 {
        let e = ENTITIES[rng.below(3) as usize];
        let ts = rng.between(lo, hi);
        store
            .ingest("score", e, ts, Value::Float(i as f64))
            .unwrap();
        agg.push(e, ts, 1.0).unwrap();
    }
}

#[test]
fn training_set_is_immune_to_future_events() {
    for seed in 0..20u64 {
        let mut rng = Rng(seed + 1000);
        let mut store = FeatureStore::default();
        store
            .register(FeatureDef::new("score", "user", ValueType::Float).with_ttl_ms(80))
            .unwrap();
        let cfg = AggConfig::new("n", "user", AggKind::Count, 50).with_lateness_ms(100_000);
        let mut agg = StreamAggregator::new(cfg).unwrap();
        feed(&mut rng, 0, 500, &mut store, &mut agg);
        let labels: Vec<LabelEvent> = (0..100)
            .map(|i| {
                let e = ENTITIES[rng.below(3) as usize];
                LabelEvent::new("user", e, rng.between(0, 500), i as f64)
            })
            .collect();
        let spec = TrainingSpec {
            features: vec!["score".into()],
            aggregates: vec!["n".into()],
            embargo_ms: rng.below(10),
            ..TrainingSpec::default()
        };
        let before =
            build_training_set(&store, std::slice::from_ref(&agg), &labels, &spec).unwrap();
        before.verify_no_leakage().unwrap();
        for row in &before.rows {
            let q = row.label_time - spec.embargo_ms as i64;
            if let Some(c) = &row.cells[0] {
                let ts = c.event_time.unwrap();
                assert!(ts <= q);
                assert!(q - ts <= 80);
            }
        }
        // Eventos estritamente futuros a todos os rótulos não podem alterar nada.
        feed(&mut rng, 501, 1000, &mut store, &mut agg);
        let after = build_training_set(&store, std::slice::from_ref(&agg), &labels, &spec).unwrap();
        assert_eq!(before, after);
    }
}

#[test]
fn training_matches_manual_oracle() {
    let mut store = FeatureStore::default();
    store
        .register(FeatureDef::new("score", "user", ValueType::Float))
        .unwrap();
    store.ingest("score", "e0", 20, Value::Float(2.0)).unwrap();
    store.ingest("score", "e0", 5, Value::Float(1.0)).unwrap();
    store.ingest("score", "e0", 30, Value::Float(3.0)).unwrap();
    let labels = [
        LabelEvent::new("user", "e0", 4, 0.0),
        LabelEvent::new("user", "e0", 20, 0.0),
        LabelEvent::new("user", "e0", 29, 0.0),
    ];
    let spec = TrainingSpec {
        features: vec!["score".into()],
        ..TrainingSpec::default()
    };
    let ts = build_training_set(&store, &[], &labels, &spec).unwrap();
    let got: Vec<Option<f64>> = ts
        .rows
        .iter()
        .map(|r| r.cells[0].as_ref().and_then(|c| c.value.as_f64()))
        .collect();
    assert_eq!(got, vec![None, Some(2.0), Some(2.0)]);
}
