//! Demonstração do motor de alertas com tempo simulado.

use stream_engine::alerting::{
    AlertEngine, Condition, EngineConfig, MatchOp, Matcher, MetricEvent, Notification, Rule,
};

fn show(tag: &str, notes: &[Notification]) {
    for n in notes {
        println!(
            "[t={:>5}] {tag}: {:?} regra={} chave={} nível={}",
            n.at, n.kind, n.rule, n.key, n.level
        );
    }
}

fn main() {
    let mut eng = match AlertEngine::new(EngineConfig::default()) {
        Ok(e) => e,
        Err(e) => {
            eprintln!("erro: {e}");
            return;
        }
    };
    let rules = [
        Rule::new(
            "cpu_alta",
            Condition::Threshold {
                metric: "cpu".into(),
                fire_above: 80.0,
                resolve_below: 60.0,
            },
        )
        .with_for(1_000)
        .with_dedup(5_000)
        .with_escalation(3_000, 1)
        .with_escalation(6_000, 2),
        Rule::new(
            "sem_heartbeat",
            Condition::Absence {
                metric: "hb".into(),
                max_silence_ms: 2_000,
            },
        ),
    ];
    for r in rules {
        if let Err(e) = eng.add_rule(r) {
            eprintln!("regra inválida: {e}");
            return;
        }
    }
    let _ = eng.add_silence(
        vec![Matcher::new("key", MatchOp::Eq, "manutencao")],
        0,
        60_000,
        "janela de manutenção",
    );

    let mut events = vec![MetricEvent::new("web-1", "hb", 1.0, 0)];
    for (i, v) in [50.0, 85.0, 90.0, 92.0, 95.0, 96.0, 97.0, 40.0]
        .iter()
        .enumerate()
    {
        events.push(MetricEvent::new("web-1", "cpu", *v, 1_000 * (i as u64 + 1)));
    }
    events.push(MetricEvent::new("manutencao", "cpu", 99.0, 2_000));
    events.sort_by_key(|e| e.ts);
    for ev in &events {
        match eng.observe(ev) {
            Ok(n) => show("evento", &n),
            Err(e) => eprintln!("evento rejeitado: {e}"),
        }
    }
    show("watermark", &eng.advance(20_000));
    println!("estatísticas: {:?}", eng.stats());
    println!("chaves rastreadas: {}", eng.tracked_keys());
}
