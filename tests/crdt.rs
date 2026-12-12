//! Testes de integração do módulo `crdt`: leis do semirreticulado e
//! convergência sob entrega arbitrária, com sequências determinísticas.

use std::fmt::Debug;
use stream_engine::crdt::{
    from_bytes, to_bytes, Crdt, CrdtError, DeltaBuffer, GCounter, LWWRegister, MVRegister, ORMap,
    ORSet, PNCounter, VersionVector,
};

const IDS: [&str; 3] = ["a", "b", "c"];

struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        self.0.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }
    fn below(&mut self, n: usize) -> usize {
        (self.next() % n as u64) as usize
    }
}

/// Simula 3 réplicas com operações locais e entregas parciais aleatórias.
fn scenario<C, F>(seed: u64, steps: usize, op: &F) -> (Vec<C>, Vec<C>)
where
    C: Crdt + Default,
    F: Fn(&mut C, &str, &mut Rng) -> Option<C>,
{
    let mut rng = Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
    let mut reps: Vec<C> = vec![C::default(), C::default(), C::default()];
    let mut log: Vec<C> = Vec::new();
    for _ in 0..steps {
        let r = rng.below(3);
        if rng.below(4) == 0 && !log.is_empty() {
            let k = rng.below(log.len());
            let d = log[k].clone();
            reps[r].merge(&d);
        } else if let Some(d) = op(&mut reps[r], IDS[r], &mut rng) {
            log.push(d);
        }
    }
    (reps, log)
}

fn laws<C: Crdt + PartialEq + Debug>(a: &C, b: &C, c: &C) {
    assert_eq!(a.merged(b), b.merged(a), "comutatividade");
    assert_eq!(
        a.merged(b).merged(c),
        a.merged(&b.merged(c)),
        "associatividade"
    );
    assert_eq!(a.merged(a), *a, "idempotência");
    let ab = a.merged(b);
    assert_eq!(ab.merged(a), ab, "absorção");
}

fn suite<C, F>(op: F)
where
    C: Crdt + Default + PartialEq + Debug,
    F: Fn(&mut C, &str, &mut Rng) -> Option<C>,
{
    for seed in 1..=25u64 {
        let (reps, log) = scenario::<C, F>(seed, 60, &op);
        laws(&reps[0], &reps[1], &reps[2]);
        laws(&reps[2], &reps[0], &reps[1]);
        if log.len() >= 3 {
            laws(&log[0], &log[log.len() / 2], &log[log.len() - 1]);
        }

        // Estado completo: junção em qualquer ordem dá o mesmo resultado.
        let full_abc = reps[0].merged(&reps[1]).merged(&reps[2]);
        let full_cba = reps[2].merged(&reps[1]).merged(&reps[0]);
        assert_eq!(full_abc, full_cba);

        // Deltas: ordem arbitrária com duplicatas converge para o mesmo estado.
        let mut canonical = C::default();
        for d in &log {
            canonical.merge(d);
        }
        assert_eq!(canonical, full_abc, "deltas == junção de estados");
        let mut rng = Rng(seed ^ 0xDEAD_BEEF_1234_5678 | 1);
        for _ in 0..6 {
            let mut order: Vec<usize> = (0..log.len()).collect();
            for i in (1..order.len()).rev() {
                let j = rng.below(i + 1);
                order.swap(i, j);
            }
            for _ in 0..log.len() / 2 {
                order.push(rng.below(log.len()));
            }
            let mut r = C::default();
            for &i in &order {
                r.merge(&log[i]);
            }
            // Duplicatas extras podem repetir índices, mas todos aparecem.
            assert_eq!(r, canonical);
        }
    }
}

#[test]
fn gcounter_laws_and_convergence() {
    suite::<GCounter, _>(|c, r, rng| c.inc(r, rng.below(5) as u64 + 1).ok());
}

#[test]
fn pncounter_laws_and_convergence() {
    suite::<PNCounter, _>(|c, r, rng| {
        let n = rng.below(5) as u64 + 1;
        if rng.below(2) == 0 {
            c.inc(r, n).ok()
        } else {
            c.dec(r, n).ok()
        }
    });
}

#[test]
fn lww_laws_and_convergence() {
    suite::<LWWRegister<u8>, _>(|c, r, rng| {
        let ts = rng.below(8) as u64;
        let v = rng.below(10) as u8;
        Some(c.set(v, ts, r))
    });
}

#[test]
fn mv_laws_and_convergence() {
    suite::<MVRegister<u8>, _>(|c, r, rng| {
        if rng.below(6) == 0 {
            Some(c.clear())
        } else {
            c.set(r, rng.below(10) as u8).ok()
        }
    });
}

#[test]
fn orset_laws_and_convergence() {
    suite::<ORSet<u8>, _>(|c, r, rng| {
        let e = rng.below(6) as u8;
        match rng.below(7) {
            0 | 1 => Some(c.remove(&e)),
            2 => Some(c.clear()),
            _ => c.add(r, e).ok(),
        }
    });
}

#[test]
fn ormap_laws_and_convergence() {
    suite::<ORMap<u8, GCounter>, _>(|c, r, rng| {
        let k = rng.below(4) as u8;
        if rng.below(4) == 0 {
            Some(c.remove(&k))
        } else {
            let by = rng.below(3) as u64 + 1;
            c.apply(r, k, |cur| {
                let mut g = cur.cloned().unwrap_or_default();
                g.inc(r, by)
            })
            .ok()
        }
    });
}

#[test]
fn ormap_nested_orset_converges() {
    suite::<ORMap<u8, ORSet<u8>>, _>(|c, r, rng| {
        let k = rng.below(3) as u8;
        let e = rng.below(4) as u8;
        if rng.below(5) == 0 {
            Some(c.remove(&k))
        } else {
            c.apply(r, k, |cur| {
                let mut s = cur.cloned().unwrap_or_default();
                s.add(r, e)
            })
            .ok()
        }
    });
}

#[test]
fn full_state_gossip_in_random_order_converges() {
    for seed in 1..=10u64 {
        let op = |c: &mut ORSet<u8>, r: &str, rng: &mut Rng| {
            let e = rng.below(5) as u8;
            if rng.below(3) == 0 {
                Some(c.remove(&e))
            } else {
                c.add(r, e).ok()
            }
        };
        let (mut reps, _) = scenario::<ORSet<u8>, _>(seed, 80, &op);
        let mut rng = Rng(seed | 1);
        for _ in 0..30 {
            let (i, j) = (rng.below(3), rng.below(3));
            let snapshot = reps[j].clone();
            reps[i].merge(&snapshot);
        }
        for i in 0..3 {
            for j in 0..3 {
                let s = reps[j].clone();
                reps[i].merge(&s);
            }
        }
        for i in 0..3 {
            for j in 0..3 {
                let s = reps[j].clone();
                reps[i].merge(&s);
            }
        }
        assert_eq!(reps[0], reps[1]);
        assert_eq!(reps[1], reps[2]);
    }
}

#[test]
fn delta_buffer_batches_equal_individual_delivery() {
    let mut src: ORSet<u8> = ORSet::new();
    let mut buf = DeltaBuffer::new();
    let mut each: ORSet<u8> = ORSet::new();
    for i in 0..20u8 {
        let d = if i % 4 == 3 {
            src.remove(&(i - 1))
        } else {
            src.add("a", i).unwrap()
        };
        each.merge(&d);
        buf.push(&d);
    }
    let mut batched = ORSet::new();
    batched.merge(&buf.take().unwrap());
    assert_eq!(batched, each);
    assert_eq!(batched, src);
}

#[test]
fn version_vector_partial_order() {
    let mut a = VersionVector::new();
    let mut b = VersionVector::new();
    a.increment("x").unwrap();
    b.increment("y").unwrap();
    assert!(a.is_concurrent(&b));
    assert_eq!(a.partial_cmp(&b), None);
    let mut m = a.clone();
    m.merge(&b);
    assert!(m > a && m > b);
    assert!(m.dominates(&a));
}

#[test]
fn serde_roundtrip_preserves_state() {
    let (reps, _) = scenario::<ORMap<u8, GCounter>, _>(7, 60, &|c, r, rng| {
        let k = rng.below(4) as u8;
        c.apply(r, k, |cur| {
            let mut g = cur.cloned().unwrap_or_default();
            g.inc(r, 1)
        })
        .ok()
    });
    for rep in &reps {
        let bytes = to_bytes(rep).unwrap();
        let back: ORMap<u8, GCounter> = from_bytes(&bytes).unwrap();
        assert_eq!(&back, rep);
    }
}

#[test]
fn overflow_and_capacity_errors() {
    let mut c = GCounter::new();
    c.inc("a", u64::MAX).unwrap();
    assert!(matches!(c.inc("a", 1), Err(CrdtError::Overflow { .. })));
    let mut s: ORSet<u8> = ORSet::with_limit(1);
    s.add("a", 1).unwrap();
    assert!(matches!(
        s.add("a", 2),
        Err(CrdtError::CapacityExceeded { limit: 1 })
    ));
}
