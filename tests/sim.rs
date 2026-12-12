//! Testes de integração do módulo `sim`.

use stream_engine::sim::{
    parse_log, run_counter_scenario, Actor, ChaosConfig, CounterScenario, Ctx, DiskConfig,
    NetConfig, NodeId, SimConfig, Simulation,
};

/// Ator que grava registros em disco e dorme; usado para testar semântica pós-crash.
struct Writer;

impl Actor for Writer {
    fn on_start(&mut self, ctx: &mut Ctx<'_>, recovered: bool) {
        if !recovered {
            let _ = ctx.disk_append("f", b"AAAA");
            ctx.disk_sync("f");
            let _ = ctx.disk_append("f", b"BBBBBBBB");
        }
    }
    fn on_message(&mut self, _ctx: &mut Ctx<'_>, _from: NodeId, _payload: &[u8]) {}
    fn on_timer(&mut self, _ctx: &mut Ctx<'_>, _timer: u64) {}
}

#[test]
fn crash_preserva_sincronizado_e_pode_rasgar_o_resto() {
    for seed in 0..20 {
        let mut cfg = SimConfig::with_seed(seed);
        cfg.disk = DiskConfig {
            crash_keep_ppm: 0,
            crash_torn_ppm: 1_000_000,
            ..DiskConfig::default()
        };
        let mut sim = Simulation::new(cfg).unwrap();
        sim.add_node(0, true, Box::new(|_| Box::new(Writer)))
            .unwrap();
        sim.run_until(1).unwrap();
        assert_eq!(sim.disk(0).unwrap().read("f").len(), 12);
        sim.crash_node(0).unwrap();
        let after = sim.disk(0).unwrap().read("f");
        assert!(after.len() >= 5 && after.len() < 12, "len {}", after.len());
        assert_eq!(&after[..4], b"AAAA");
        assert!(after[4..].iter().all(|&b| b == b'B'));
        sim.restart_node(0).unwrap();
        sim.run_until(2).unwrap();
        assert!(sim.is_alive(0));
    }
}

#[test]
fn replay_por_semente_gera_o_mesmo_hash() {
    let sc = CounterScenario::default();
    let a = run_counter_scenario(77, &sc).unwrap();
    let b = run_counter_scenario(77, &sc).unwrap();
    assert_eq!(a.trace_hash, b.trace_hash);
    assert_eq!(a, b);
    let c = run_counter_scenario(78, &sc).unwrap();
    assert_ne!(a.trace_hash, c.trace_hash);
}

#[test]
fn contador_replicado_sob_falhas_em_varias_sementes() {
    let sc = CounterScenario {
        chaos: Some(ChaosConfig {
            crash_ppm: 200_000,
            ..ChaosConfig::default()
        }),
        ..CounterScenario::default()
    };
    let mut crashes = 0;
    for seed in 0..25 {
        let r = run_counter_scenario(seed, &sc).unwrap();
        assert!(r.violations.is_empty(), "seed {seed}: {:?}", r.violations);
        assert_eq!(r.leader_len, 30);
        crashes += r.crashes;
    }
    assert!(crashes > 0, "o caos deveria ter derrubado algum nó");
}

#[test]
fn rede_ruim_e_cinco_replicas() {
    let sc = CounterScenario {
        replicas: 5,
        net: NetConfig {
            drop_ppm: 150_000,
            dup_ppm: 100_000,
            reorder_ppm: 300_000,
            ..NetConfig::default()
        },
        ..CounterScenario::default()
    };
    for seed in 100..110 {
        let r = run_counter_scenario(seed, &sc).unwrap();
        assert!(r.violations.is_empty(), "seed {seed}: {:?}", r.violations);
    }
}

#[test]
fn fsync_mentiroso_continua_deterministico() {
    let sc = CounterScenario {
        fsync_lie_ppm: 300_000,
        chaos: Some(ChaosConfig {
            crash_ppm: 300_000,
            ..ChaosConfig::default()
        }),
        ..CounterScenario::default()
    };
    // Aqui a durabilidade pode ser violada; o que se exige é reprodutibilidade.
    for seed in 0..5 {
        assert_eq!(
            run_counter_scenario(seed, &sc).unwrap(),
            run_counter_scenario(seed, &sc).unwrap()
        );
    }
}

#[test]
fn parse_log_ignora_lixo() {
    assert!(parse_log(&[1, 2, 3]).is_empty());
    assert!(parse_log(&[0u8; 24]).is_empty());
}
