//! Demonstração do módulo `adaptive`: PID, heavy hitters, salgamento e rebalanceamento.

use stream_engine::adaptive::{
    direct_aggregate, simulate, two_phase_aggregate, BatchSizeTuner, HotKeySplitter, KeyGroupLoad,
    RebalanceAdvisor, SimulatedPlant, SkewMetrics, SpaceSaving, TunerConfig,
};

fn main() {
    if let Err(e) = run() {
        eprintln!("erro: {e}");
    }
}

fn run() -> stream_engine::adaptive::Result<()> {
    let mut tuner = BatchSizeTuner::new(TunerConfig {
        target_latency_ms: 55.0,
        max_batch: 2000,
        ..Default::default()
    })?;
    let mut planta = SimulatedPlant::new(5.0, 0.1, 0.5)?;
    let s = simulate(&mut tuner, &mut planta, 400, 1.0)?;
    if let Some(l) = s.last() {
        println!(
            "tuner: lote={} latencia={:.2}ms (alvo 55)",
            l.batch, l.latency_ms
        );
    }

    let mut seed = 99u64;
    let mut registros = Vec::new();
    let mut ss: SpaceSaving<String> = SpaceSaving::new(16)?;
    for _ in 0..2000 {
        seed = seed
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        let r = seed >> 33;
        let k = if r & 1 == 0 {
            "quente".to_string()
        } else {
            format!("k{}", r % 30)
        };
        ss.insert(&k, 1)?;
        registros.push((k, (r % 50) as i64));
    }
    let hh = ss.heavy_hitters(0.2)?;
    for h in &hh {
        println!("heavy hitter {} count={} erro<={}", h.key, h.count, h.error);
    }
    let mut sp = HotKeySplitter::new(4, 8)?;
    sp.refresh(&hh, true);
    let partes: Vec<_> = registros.chunks(250).map(|c| c.to_vec()).collect();
    let igual = direct_aggregate(&registros)? == two_phase_aggregate(&partes, 6, Some(&sp))?;
    println!("duas fases == direta: {igual}");

    let grupos: Vec<KeyGroupLoad> = (0..24)
        .map(|i| KeyGroupLoad {
            group: i,
            worker: 0,
            load: 10 + u64::from(i % 4),
        })
        .collect();
    let plano = RebalanceAdvisor::default().advise(&grupos, 4)?;
    println!(
        "rebalanceamento: {} movimentos, max/media {:.2} -> {:.2}, gini {:.3} -> {:.3}",
        plano.moves.len(),
        plano.before.max_over_mean,
        plano.after.max_over_mean,
        plano.before.gini,
        plano.after.gini
    );
    let m = SkewMetrics::compute(&[10, 10, 10, 70])?;
    println!("cv exemplo: {:.3}", m.cv);
    Ok(())
}
