//! Testes de integração: resultado incremental == recomputação completa,
//! sobre sequências determinísticas de lotes de inserções e remoções.

use stream_engine::incremental::{
    aggregate, join, Aggregate, Differentiator, GroupAggregate, IncrementalDistinct,
    IncrementalError, IncrementalJoin, Integrator, MaterializedView, ZSet,
};

/// Gerador congruencial linear determinístico.
struct Lcg(u64);

impl Lcg {
    fn next(&mut self) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        self.0 >> 33
    }
}

/// Gera um lote de inserções/remoções válido (o modelo nunca fica negativo)
/// e atualiza `model` (a coleção completa) em paralelo.
fn gen_batch<T: Ord + Clone>(
    rng: &mut Lcg,
    model: &mut ZSet<T>,
    domain: &dyn Fn(u64) -> T,
) -> ZSet<T> {
    let mut delta = ZSet::new();
    let n = 1 + rng.next() % 5;
    for _ in 0..n {
        let item = domain(rng.next());
        let delete = model.weight(&item) > 0 && rng.next() & 1 == 0;
        let w = if delete { -1 } else { 1 };
        delta.insert(item.clone(), w).unwrap();
        model.insert(item, w).unwrap();
    }
    delta
}

#[test]
fn linear_pipeline_matches_recomputation() {
    let mut rng = Lcg(1);
    let mut model = ZSet::<i64>::new();
    let mut view = MaterializedView::<i64>::default();
    let dom = |r: u64| (r % 12) as i64;
    for _ in 0..200 {
        let delta = gen_batch(&mut rng, &mut model, &dom);
        let out = delta
            .filter(|k| k % 3 != 0)
            .flat_map(|&k| vec![k, k + 100])
            .unwrap()
            .map(|k| k % 7)
            .unwrap();
        view.apply(&out).unwrap();
        let full = model
            .filter(|k| k % 3 != 0)
            .flat_map(|&k| vec![k, k + 100])
            .unwrap()
            .map(|k| k % 7)
            .unwrap();
        assert!(view.matches(&full));
    }
    assert_eq!(view.version(), 200);
}

#[test]
fn integrate_and_differentiate_are_inverse() {
    let mut rng = Lcg(2);
    let mut model = ZSet::<i64>::new();
    let mut integ = Integrator::<i64>::default();
    let mut diff = Differentiator::<i64>::new();
    let dom = |r: u64| (r % 9) as i64;
    for _ in 0..100 {
        let delta = gen_batch(&mut rng, &mut model, &dom);
        let total = integ.step(&delta).unwrap().clone();
        assert_eq!(total, model);
        assert_eq!(diff.step(&total).unwrap(), delta);
    }
}

#[test]
fn bilinear_join_matches_recomputation() {
    for seed in 0..5u64 {
        let mut rng = Lcg(100 + seed);
        let (mut ma, mut mb) = (ZSet::<(u8, i64)>::new(), ZSet::<(u8, i64)>::new());
        let mut j = IncrementalJoin::<u8, i64, i64>::default();
        let mut view = MaterializedView::<(u8, i64, i64)>::default();
        let da_dom = |r: u64| ((r % 4) as u8, ((r / 4) % 5) as i64);
        let db_dom = |r: u64| ((r % 4) as u8, ((r / 4) % 3) as i64);
        for step in 0..150 {
            // Alterna lados vazios para exercitar cada termo bilinear.
            let da = if step % 4 == 1 {
                ZSet::new()
            } else {
                gen_batch(&mut rng, &mut ma, &da_dom)
            };
            let db = if step % 4 == 2 {
                ZSet::new()
            } else {
                gen_batch(&mut rng, &mut mb, &db_dom)
            };
            let out = j.step(&da, &db).unwrap();
            view.apply(&out).unwrap();
            assert!(
                view.matches(&join(&ma, &mb).unwrap()),
                "seed {seed} passo {step}"
            );
        }
    }
}

#[test]
fn distinct_matches_recomputation() {
    let mut rng = Lcg(7);
    let mut model = ZSet::<i64>::new();
    let mut d = IncrementalDistinct::<i64>::default();
    let mut view = MaterializedView::<i64>::default();
    let dom = |r: u64| (r % 6) as i64;
    for _ in 0..300 {
        let delta = gen_batch(&mut rng, &mut model, &dom);
        view.apply(&d.step(&delta).unwrap()).unwrap();
        assert!(view.matches(&model.distinct()));
    }
}

#[test]
fn group_aggregates_match_recomputation_with_retractions() {
    for (i, agg) in [
        Aggregate::Count,
        Aggregate::Sum,
        Aggregate::Min,
        Aggregate::Max,
    ]
    .into_iter()
    .enumerate()
    {
        let mut rng = Lcg(50 + i as u64);
        let mut model = ZSet::<(u8, i64)>::new();
        let mut op = GroupAggregate::<u8>::with_default_limit(agg);
        let mut view = MaterializedView::<(u8, i64)>::default();
        let dom = |r: u64| ((r % 3) as u8, ((r / 3) % 8) as i64 - 3);
        for step in 0..300 {
            let delta = gen_batch(&mut rng, &mut model, &dom);
            view.apply(&op.step(&delta).unwrap()).unwrap();
            let full = aggregate(&model, agg).unwrap();
            assert!(view.matches(&full), "{agg:?} passo {step}");
        }
        assert_eq!(op.state_len(), model.len());
    }
}

#[test]
fn composed_pipeline_join_map_distinct_matches() {
    let mut rng = Lcg(999);
    let (mut ma, mut mb) = (ZSet::<(u8, i64)>::new(), ZSet::<(u8, i64)>::new());
    let mut j = IncrementalJoin::<u8, i64, i64>::default();
    let mut dist = IncrementalDistinct::<(u8, i64)>::default();
    let mut agg = GroupAggregate::<u8>::with_default_limit(Aggregate::Max);
    let mut v_dist = MaterializedView::<(u8, i64)>::default();
    let mut v_agg = MaterializedView::<(u8, i64)>::default();
    let da_dom = |r: u64| ((r % 3) as u8, ((r / 3) % 6) as i64);
    let db_dom = |r: u64| ((r % 3) as u8, ((r / 3) % 4) as i64);
    let project = |t: &(u8, i64, i64)| (t.0, t.1 + t.2);
    for step in 0..200 {
        let da = gen_batch(&mut rng, &mut ma, &da_dom);
        let db = gen_batch(&mut rng, &mut mb, &db_dom);
        let joined = j.step(&da, &db).unwrap().map(project).unwrap();
        let d = dist.step(&joined).unwrap();
        v_dist.apply(&d).unwrap();
        v_agg.apply(&agg.step(&d).unwrap()).unwrap();

        let full_j = join(&ma, &mb).unwrap().map(project).unwrap();
        let full_d = full_j.distinct();
        assert!(v_dist.matches(&full_d), "distinct passo {step}");
        assert!(
            v_agg.matches(&aggregate(&full_d, Aggregate::Max).unwrap()),
            "max passo {step}"
        );
    }
}

#[test]
fn errors_are_reported_not_panics() {
    let mut view = MaterializedView::<i64>::new(2);
    let big = ZSet::from_pairs([(1, 1), (2, 1), (3, 1)]).unwrap();
    assert!(matches!(
        view.apply(&big),
        Err(IncrementalError::CapacityExceeded {
            limit: 2,
            requested: 3
        })
    ));
    assert_eq!(view.version(), 0);
    let mut s = ZSet::singleton(1i64, i64::MAX);
    assert_eq!(
        s.insert(1, 1).unwrap_err(),
        IncrementalError::WeightOverflow
    );
    let mut c = GroupAggregate::<u8>::with_default_limit(Aggregate::Count);
    assert!(c.step(&ZSet::singleton((1u8, 5i64), -1)).is_err());
}
