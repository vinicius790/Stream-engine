//! Testes de integração do módulo `testkit`.

use std::collections::BTreeMap;

use stream_engine::testkit::{
    check, check_result, int_range, string_from, Collector, Config, Gen, GoldenMode, GoldenOutcome,
    GoldenStore, HarnessOperator, OperatorHarness, TestkitError,
};

fn cfg() -> Config {
    Config {
        cases: 200,
        seed: 2024,
        max_shrink_steps: 10_000,
    }
}

#[test]
fn shrinks_integer_threshold() {
    let r = check(&cfg(), &int_range(0, 10_000), |x| *x < 777).unwrap();
    assert_eq!(r.failure.unwrap().minimal, 777);
}

#[test]
fn shrinks_vec_and_string() {
    let g = int_range(0, 100).vec(0, 25);
    let r = check(&cfg(), &g, |v| v.len() < 4).unwrap();
    assert_eq!(r.failure.unwrap().minimal, vec![0, 0, 0, 0]);
    let g = string_from("abz", 0, 12);
    let r = check(&cfg(), &g, |s| !s.contains('z')).unwrap();
    assert_eq!(r.failure.unwrap().minimal, "z");
}

#[test]
fn replay_from_case_seed() {
    let g = int_range(0, 1000).vec(0, 10);
    let prop = |v: &Vec<i64>| v.iter().sum::<i64>() < 500;
    let first = check(&cfg(), &g, prop).unwrap();
    let f = first.failure.unwrap();
    let again = check(&Config::replay(f.case_seed), &g, prop).unwrap();
    assert_eq!(again.failure.unwrap().original, f.original);
}

#[test]
fn generator_errors_are_reported() {
    let g = Gen::constant(1i64).filter(2, |x| *x > 5);
    assert!(matches!(
        check(&cfg(), &g, |_| true),
        Err(TestkitError::FilterExhausted { .. })
    ));
    let bad = Config { cases: 0, ..cfg() };
    assert!(check(&bad, &int_range(0, 1), |_| true).is_err());
}

/// Janela tumbling: soma por janela; atrasados vão para "late".
struct Window {
    size: i64,
    sums: BTreeMap<i64, i64>,
}

impl HarnessOperator for Window {
    type In = i64;
    type Out = i64;
    type Side = i64;

    fn process_element(
        &mut self,
        v: i64,
        ts: i64,
        out: &mut Collector<i64, i64>,
    ) -> Result<(), String> {
        let start = ts.div_euclid(self.size) * self.size;
        if start + self.size <= out.watermark() {
            out.collect_side("late", v, ts);
        } else {
            *self.sums.entry(start).or_insert(0) += v;
        }
        Ok(())
    }

    fn on_watermark(&mut self, wm: i64, out: &mut Collector<i64, i64>) -> Result<(), String> {
        let ready: Vec<i64> = self
            .sums
            .keys()
            .copied()
            .filter(|s| s + self.size <= wm)
            .collect();
        for s in ready {
            if let Some(sum) = self.sums.remove(&s) {
                out.collect(sum, s + self.size - 1);
            }
        }
        Ok(())
    }
}

#[test]
fn operator_conserves_sum_for_any_input() {
    let events = int_range(0, 50).zip(int_range(0, 100)).vec(0, 30);
    let r = check_result(&cfg(), &events, |evs| {
        let mut h = OperatorHarness::new(Window {
            size: 10,
            sums: BTreeMap::new(),
        });
        let mut total = 0;
        let mut wm = 0;
        for (i, (v, ts)) in evs.iter().enumerate() {
            h.push(*v, *ts).map_err(|e| e.to_string())?;
            total += v;
            if i % 5 == 4 {
                // O watermark nunca regride (o harness rejeita regressão), mesmo com timestamps fora de ordem.
                wm = wm.max(*ts);
                h.push_watermark(wm).map_err(|e| e.to_string())?;
            }
        }
        h.push_watermark(1_000).map_err(|e| e.to_string())?;
        let emitted: i64 = h.output_values().iter().sum();
        let late: i64 = h.side_values("late").iter().sum();
        if emitted + late == total {
            Ok(())
        } else {
            Err(format!("emitido {emitted} + atrasado {late} != {total}"))
        }
    })
    .unwrap();
    assert!(r.is_ok(), "{}", r.describe());
}

#[test]
fn harness_catches_a_buggy_operator_and_shrinks() {
    // Propriedade falsa de propósito: "nenhum elemento é atrasado".
    let events = int_range(0, 50).vec(0, 20);
    let r = check(&cfg(), &events, |vals| {
        let mut h = OperatorHarness::new(Window {
            size: 10,
            sums: BTreeMap::new(),
        });
        let _ = h.push_watermark(20);
        for v in vals {
            let _ = h.push(*v, 3);
        }
        h.side_values("late").is_empty()
    })
    .unwrap();
    // Mínimo: um único elemento.
    assert_eq!(r.failure.unwrap().minimal, vec![0]);
}

#[test]
fn golden_roundtrip() {
    let s = GoldenStore::in_temp(&format!("integration_{}", std::process::id())).unwrap();
    assert!(matches!(
        s.check("rep", "a", GoldenMode::Compare),
        Err(TestkitError::GoldenMissing(_))
    ));
    assert_eq!(
        s.check("rep", "a", GoldenMode::Update).unwrap(),
        GoldenOutcome::Created
    );
    assert_eq!(
        s.check("rep", "a", GoldenMode::Compare).unwrap(),
        GoldenOutcome::Matched
    );
    assert!(s.check("rep", "b", GoldenMode::Compare).is_err());
    s.cleanup().unwrap();
}
