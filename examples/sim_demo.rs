//! Demonstração do módulo `sim`: contador replicado sob falhas, com replay por semente.

use stream_engine::sim::{run_counter_scenario, CounterScenario};

fn main() {
    let sc = CounterScenario::default();
    println!("== Simulação determinística: contador replicado ==");
    for seed in 0..5u64 {
        match run_counter_scenario(seed, &sc) {
            Ok(r) => println!(
                "seed={seed} hash={:016x} t={} acked={} log_lider={} crashes={} violações={}",
                r.trace_hash,
                r.final_time,
                r.acked,
                r.leader_len,
                r.crashes,
                r.violations.len()
            ),
            Err(e) => println!("seed={seed} erro: {e}"),
        }
    }
    let a = run_counter_scenario(42, &sc);
    let b = run_counter_scenario(42, &sc);
    match (a, b) {
        (Ok(x), Ok(y)) => println!(
            "replay seed=42: {:016x} == {:016x} -> {}",
            x.trace_hash,
            y.trace_hash,
            x.trace_hash == y.trace_hash
        ),
        _ => println!("replay falhou"),
    }
}
