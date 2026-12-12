//! Testes de integração do módulo `adaptive`.

use stream_engine::adaptive::{
    direct_aggregate, simulate, two_phase_aggregate, BatchSizeTuner, HotKeySplitter, KeyGroupLoad,
    RebalanceAdvisor, SimulatedPlant, SkewMetrics, SpaceSaving, TunerConfig,
};

fn lcg(s: &mut u64) -> u64 {
    *s = s
        .wrapping_mul(6364136223846793005)
        .wrapping_add(1442695040888963407);
    *s >> 33
}

#[test]
fn tuner_converge_para_latencia_alvo() {
    let mut t = BatchSizeTuner::new(TunerConfig {
        target_latency_ms: 55.0,
        max_batch: 2000,
        ..Default::default()
    })
    .unwrap();
    let mut p = SimulatedPlant::new(5.0, 0.1, 0.5).unwrap();
    let s = simulate(&mut t, &mut p, 400, 1.0).unwrap();
    assert!((s.last().unwrap().latency_ms - 55.0).abs() < 0.5);
}

#[test]
fn pipeline_de_skew_ponta_a_ponta() {
    // 1) Detecta a chave quente.
    let mut seed = 7u64;
    let mut registros: Vec<(String, i64)> = Vec::new();
    let mut ss: SpaceSaving<String> = SpaceSaving::new(16).unwrap();
    for _ in 0..3000 {
        let r = lcg(&mut seed);
        let k = if matches!(r % 3, 1 | 2) {
            "quente".to_string()
        } else {
            format!("k{}", r % 40)
        };
        ss.insert(&k, 1).unwrap();
        registros.push((k, (r % 100) as i64));
    }
    let hh = ss.heavy_hitters(0.2).unwrap();
    assert_eq!(hh[0].key, "quente");
    // 2) Salga e agrega em duas fases: igual à agregação direta.
    let mut sp = HotKeySplitter::new(4, 4).unwrap();
    sp.refresh(&hh, true);
    assert!(sp.is_hot("quente"));
    let partes: Vec<Vec<(String, i64)>> = registros.chunks(500).map(|c| c.to_vec()).collect();
    let direto = direct_aggregate(&registros).unwrap();
    let duas = two_phase_aggregate(&partes, 5, Some(&sp)).unwrap();
    assert_eq!(direto, duas);
}

#[test]
fn rebalanceamento_reduz_skew() {
    let grupos: Vec<KeyGroupLoad> = (0..32)
        .map(|i| KeyGroupLoad {
            group: i,
            worker: 0,
            load: 10 + u64::from(i % 3),
        })
        .collect();
    let plano = RebalanceAdvisor::new(0.05, 100)
        .unwrap()
        .advise(&grupos, 4)
        .unwrap();
    assert!(plano.after.gini < plano.before.gini);
    assert!(plano.after.max_over_mean < plano.before.max_over_mean);
    let m = SkewMetrics::compute(&[5, 5, 5, 5]).unwrap();
    assert!(m.gini.abs() < 1e-12);
}
