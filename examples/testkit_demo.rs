//! Demonstração do `testkit`: shrinking, harness de operador e golden files.

use stream_engine::testkit::{
    check, int_range, string_from, Collector, Config, GoldenMode, GoldenStore, HarnessOperator,
    OperatorHarness,
};

/// Operador que dobra valores e desvia negativos para a saída lateral "neg".
struct Doubler;

impl HarnessOperator for Doubler {
    type In = i64;
    type Out = i64;
    type Side = i64;

    fn process_element(
        &mut self,
        v: i64,
        ts: i64,
        out: &mut Collector<i64, i64>,
    ) -> Result<(), String> {
        if v < 0 {
            out.collect_side("neg", v, ts);
        } else {
            out.collect(v.saturating_mul(2), ts);
        }
        Ok(())
    }
}

fn main() {
    let config = Config::default();

    let report = check(&config, &int_range(0, 1000), |x| *x < 100).expect("config válida");
    println!("{}", report.describe());

    let report =
        check(&config, &int_range(0, 9).vec(0, 20), |v| v.len() <= 5).expect("config válida");
    println!("{}", report.describe());

    let report =
        check(&config, &string_from("abz", 0, 10), |s| !s.contains('z')).expect("config válida");
    println!("{}", report.describe());

    let mut h = OperatorHarness::new(Doubler);
    let run = h
        .push_all([(3, 1), (-2, 2), (5, 3)])
        .and_then(|_| h.push_watermark(10));
    println!("harness ok: {}", run.is_ok());
    println!("saídas: {:?}", h.output_values());
    println!("negativos: {:?}", h.side_values("neg"));

    match GoldenStore::in_temp("testkit_demo") {
        Ok(store) => {
            let text = format!("{:?}\n", h.output_values());
            let created = store.check("saidas", &text, GoldenMode::Update);
            let matched = store.check("saidas", &text, GoldenMode::Compare);
            println!("golden: {created:?} depois {matched:?}");
            let _ = store.cleanup();
        }
        Err(e) => println!("golden indisponível: {e}"),
    }
}
