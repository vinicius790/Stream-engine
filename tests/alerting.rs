//! Testes de integração determinísticos do motor de alertas.

use stream_engine::alerting::{
    AlertEngine, AlertError, BoolOp, Condition, EngineConfig, EvictionPolicy, MatchOp, Matcher,
    MetricEvent, NotificationKind, Phase, RateDirection, Rule,
};

fn thr(metric: &str, hi: f64, lo: f64) -> Condition {
    Condition::Threshold {
        metric: metric.into(),
        fire_above: hi,
        resolve_below: lo,
    }
}

fn cpu(key: &str, v: f64, ts: u64) -> MetricEvent {
    MetricEvent::new(key, "cpu", v, ts)
}

fn engine(rule: Rule) -> AlertEngine {
    let mut e = AlertEngine::new(EngineConfig::default()).expect("config");
    e.add_rule(rule).expect("rule");
    e
}

fn kinds(v: &[stream_engine::alerting::Notification]) -> Vec<NotificationKind> {
    v.iter().map(|n| n.kind).collect()
}

#[test]
fn threshold_with_hysteresis() {
    let mut e = engine(Rule::new("hot", thr("cpu", 80.0, 60.0)));
    assert!(e.observe(&cpu("a", 70.0, 1)).unwrap().is_empty());
    let n = e.observe(&cpu("a", 85.0, 2)).unwrap();
    assert_eq!(kinds(&n), vec![NotificationKind::Firing]);
    // zona de histerese: continua disparado, sem novas notificações
    assert!(e.observe(&cpu("a", 70.0, 3)).unwrap().is_empty());
    assert!(e.observe(&cpu("a", 65.0, 4)).unwrap().is_empty());
    assert_eq!(e.phase_of("hot", "a"), Some(Phase::Firing { since: 2 }));
    let n = e.observe(&cpu("a", 59.0, 5)).unwrap();
    assert_eq!(kinds(&n), vec![NotificationKind::Resolved]);
    // reentrada na zona morta não dispara
    assert!(e.observe(&cpu("a", 75.0, 6)).unwrap().is_empty());
}

#[test]
fn keys_are_independent() {
    let mut e = engine(Rule::new("hot", thr("cpu", 80.0, 60.0)));
    assert_eq!(e.observe(&cpu("a", 90.0, 1)).unwrap().len(), 1);
    assert_eq!(e.observe(&cpu("b", 90.0, 2)).unwrap().len(), 1);
    assert_eq!(e.observe(&cpu("b", 10.0, 3)).unwrap().len(), 1);
    assert_eq!(e.phase_of("hot", "a"), Some(Phase::Firing { since: 1 }));
    assert_eq!(e.phase_of("hot", "b"), Some(Phase::Inactive));
}

#[test]
fn pending_for_duration_and_cancel() {
    let mut e = engine(Rule::new("hot", thr("cpu", 80.0, 60.0)).with_for(100));
    assert!(e.observe(&cpu("a", 90.0, 0)).unwrap().is_empty());
    assert_eq!(e.phase_of("hot", "a"), Some(Phase::Pending { since: 0 }));
    assert!(e.observe(&cpu("a", 90.0, 50)).unwrap().is_empty());
    assert!(e.advance(99).is_empty());
    let n = e.advance(100);
    assert_eq!(kinds(&n), vec![NotificationKind::Firing]);
    assert_eq!(n[0].at, 100);

    // cancelamento durante o pending: nenhuma notificação
    assert!(e.observe(&cpu("b", 90.0, 200)).unwrap().is_empty());
    assert!(e.observe(&cpu("b", 10.0, 250)).unwrap().is_empty());
    assert_eq!(e.phase_of("hot", "b"), Some(Phase::Inactive));
    assert!(e.advance(10_000).iter().all(|n| n.key != "b"));
}

#[test]
fn rate_of_change_increase_and_decrease() {
    let up = Condition::Rate {
        metric: "bytes".into(),
        window_ms: 1000,
        threshold_per_sec: 10.0,
        direction: RateDirection::Increase,
    };
    let mut e = engine(Rule::new("surge", up));
    let m = |v, ts| MetricEvent::new("a", "bytes", v, ts);
    assert!(e.observe(&m(0.0, 0)).unwrap().is_empty());
    let n = e.observe(&m(5.0, 500)).unwrap(); // 10/s
    assert_eq!(kinds(&n), vec![NotificationKind::Firing]);
    let n = e.observe(&m(5.0, 1000)).unwrap(); // 5/s
    assert_eq!(kinds(&n), vec![NotificationKind::Resolved]);

    let down = Condition::Rate {
        metric: "bytes".into(),
        window_ms: 1000,
        threshold_per_sec: 10.0,
        direction: RateDirection::Decrease,
    };
    let mut e = engine(Rule::new("drop", down));
    e.observe(&m(100.0, 0)).unwrap();
    let n = e.observe(&m(80.0, 1000)).unwrap(); // -20/s
    assert_eq!(kinds(&n), vec![NotificationKind::Firing]);
}

#[test]
fn absence_dead_man_driven_by_time() {
    let abs = Condition::Absence {
        metric: "hb".into(),
        max_silence_ms: 1000,
    };
    let mut e = engine(Rule::new("dead", abs));
    assert!(e.advance(5000).is_empty()); // nunca visto: nada a vigiar
    let hb = |ts| MetricEvent::new("svc", "hb", 1.0, ts);
    assert!(e.observe(&hb(5000)).unwrap().is_empty());
    assert!(e.advance(5999).is_empty());
    let n = e.advance(6000);
    assert_eq!(kinds(&n), vec![NotificationKind::Firing]);
    assert!(e.advance(9000).is_empty()); // sem repetição
    let n = e.observe(&hb(9500)).unwrap();
    assert_eq!(kinds(&n), vec![NotificationKind::Resolved]);
    assert_eq!(e.phase_of("dead", "svc"), Some(Phase::Inactive));
}

#[test]
fn composite_and_or() {
    let and = Condition::Composite {
        op: BoolOp::And,
        children: vec![thr("cpu", 80.0, 60.0), thr("mem", 90.0, 70.0)],
    };
    let mut e = engine(Rule::new("both", and));
    assert!(e.observe(&cpu("a", 85.0, 1)).unwrap().is_empty());
    let n = e.observe(&MetricEvent::new("a", "mem", 95.0, 2)).unwrap();
    assert_eq!(kinds(&n), vec![NotificationKind::Firing]);
    let n = e.observe(&cpu("a", 10.0, 3)).unwrap();
    assert_eq!(kinds(&n), vec![NotificationKind::Resolved]);

    let or = Condition::Composite {
        op: BoolOp::Or,
        children: vec![thr("cpu", 80.0, 60.0), thr("mem", 90.0, 70.0)],
    };
    let mut e = engine(Rule::new("either", or));
    let n = e.observe(&cpu("a", 85.0, 1)).unwrap();
    assert_eq!(kinds(&n), vec![NotificationKind::Firing]);
    assert!(e
        .observe(&MetricEvent::new("a", "mem", 95.0, 2))
        .unwrap()
        .is_empty());
    assert!(e.observe(&cpu("a", 10.0, 3)).unwrap().is_empty()); // mem ainda ativa
    let n = e.observe(&MetricEvent::new("a", "mem", 10.0, 4)).unwrap();
    assert_eq!(kinds(&n), vec![NotificationKind::Resolved]);
}

#[test]
fn composite_with_absence_and_threshold() {
    let c = Condition::Composite {
        op: BoolOp::And,
        children: vec![
            thr("cpu", 80.0, 60.0),
            Condition::Absence {
                metric: "hb".into(),
                max_silence_ms: 100,
            },
        ],
    };
    let mut e = engine(Rule::new("combo", c));
    e.observe(&MetricEvent::new("a", "hb", 1.0, 0)).unwrap();
    assert!(e.observe(&cpu("a", 90.0, 10)).unwrap().is_empty());
    let n = e.advance(100);
    assert_eq!(kinds(&n), vec![NotificationKind::Firing]);
}

#[test]
fn deduplication_window() {
    let mut e = engine(Rule::new("hot", thr("cpu", 80.0, 60.0)).with_dedup(1000));
    assert_eq!(e.observe(&cpu("a", 90.0, 0)).unwrap().len(), 1);
    assert_eq!(e.observe(&cpu("a", 10.0, 10)).unwrap().len(), 1);
    // reflap dentro da janela: sem notificação (nem de disparo nem de resolução)
    assert!(e.observe(&cpu("a", 90.0, 500)).unwrap().is_empty());
    assert!(e.observe(&cpu("a", 10.0, 600)).unwrap().is_empty());
    assert_eq!(e.stats().deduplicated, 1);
    // fora da janela volta a notificar
    let n = e.observe(&cpu("a", 90.0, 1000)).unwrap();
    assert_eq!(kinds(&n), vec![NotificationKind::Firing]);
}

#[test]
fn suppression_window_across_keys() {
    let mut e = engine(Rule::new("hot", thr("cpu", 80.0, 60.0)).with_suppress(1000));
    assert_eq!(e.observe(&cpu("a", 90.0, 0)).unwrap().len(), 1);
    assert!(e.observe(&cpu("b", 90.0, 500)).unwrap().is_empty());
    assert_eq!(e.phase_of("hot", "b"), Some(Phase::Firing { since: 500 }));
    assert_eq!(e.observe(&cpu("c", 90.0, 1000)).unwrap().len(), 1);
    assert_eq!(e.stats().suppressed, 1);
    // resolver o suprimido não gera notificação
    assert!(e.observe(&cpu("b", 10.0, 1100)).unwrap().is_empty());
}

#[test]
fn maintenance_silence_by_labels() {
    let mut e = engine(Rule::new("hot", thr("cpu", 80.0, 60.0)).with_label("team", "sre"));
    e.add_silence(
        vec![Matcher::new("env", MatchOp::Eq, "prod")],
        0,
        100,
        "janela",
    )
    .unwrap();
    let prod = |k, v, ts| cpu(k, v, ts).with_label("env", "prod");
    let dev = |k, v, ts| cpu(k, v, ts).with_label("env", "dev");
    assert!(e.observe(&prod("a", 90.0, 10)).unwrap().is_empty());
    assert_eq!(e.observe(&dev("b", 90.0, 20)).unwrap().len(), 1);
    // o silenciado não notifica a resolução
    assert!(e.observe(&prod("a", 10.0, 30)).unwrap().is_empty());
    assert_eq!(e.stats().silenced, 1);
    // casa também por rótulos da regra e por alertname
    e.add_silence(
        vec![Matcher::new("alertname", MatchOp::Prefix, "ho")],
        0,
        1000,
        "",
    )
    .unwrap();
    assert!(e.observe(&dev("c", 90.0, 40)).unwrap().is_empty());
    // após expirar, notifica de novo
    e.advance(1000);
    assert!(e.silences().is_empty());
    assert_eq!(e.observe(&dev("d", 90.0, 1001)).unwrap().len(), 1);
}

#[test]
fn silence_removal_and_validation() {
    let mut e = engine(Rule::new("hot", thr("cpu", 80.0, 60.0)));
    let id = e
        .add_silence(vec![Matcher::new("key", MatchOp::Eq, "a")], 0, 1000, "")
        .unwrap();
    assert!(e.observe(&cpu("a", 90.0, 1)).unwrap().is_empty());
    assert!(e.remove_silence(id));
    assert_eq!(e.observe(&cpu("b", 90.0, 2)).unwrap().len(), 1);
    assert!(matches!(
        e.add_silence(vec![], 0, 10, ""),
        Err(AlertError::InvalidSilence(_))
    ));
}

#[test]
fn escalation_by_firing_time() {
    let rule = Rule::new("hot", thr("cpu", 80.0, 60.0))
        .with_escalation(100, 1)
        .with_escalation(300, 2);
    let mut e = engine(rule);
    assert_eq!(e.observe(&cpu("a", 90.0, 0)).unwrap().len(), 1);
    assert!(e.observe(&cpu("a", 90.0, 99)).unwrap().is_empty());
    let n = e.observe(&cpu("a", 90.0, 100)).unwrap();
    assert_eq!(kinds(&n), vec![NotificationKind::Escalated]);
    assert_eq!(n[0].level, 1);
    assert!(e.advance(250).is_empty());
    let n = e.advance(400);
    assert_eq!((n[0].kind, n[0].level), (NotificationKind::Escalated, 2));
    assert_eq!(e.level_of("hot", "a"), Some(2));
    assert!(e.advance(10_000).is_empty()); // sem nível acima
    let n = e.observe(&cpu("a", 10.0, 10_001)).unwrap();
    assert_eq!((n[0].kind, n[0].level), (NotificationKind::Resolved, 2));
    assert_eq!(e.level_of("hot", "a"), Some(0));
}

#[test]
fn escalation_jumps_to_highest_step() {
    let rule = Rule::new("hot", thr("cpu", 80.0, 60.0))
        .with_escalation(100, 1)
        .with_escalation(200, 2);
    let mut e = engine(rule);
    e.observe(&cpu("a", 90.0, 0)).unwrap();
    let n = e.advance(500);
    assert_eq!(n.len(), 1);
    assert_eq!(n[0].level, 2);
}

#[test]
fn bounded_state_lru_prefers_idle() {
    let cfg = EngineConfig {
        max_keys: 2,
        eviction: EvictionPolicy::IdleFirst,
        ..EngineConfig::default()
    };
    let mut e = AlertEngine::new(cfg).unwrap();
    e.add_rule(Rule::new("hot", thr("cpu", 80.0, 60.0)))
        .unwrap();
    e.observe(&cpu("firing", 90.0, 1)).unwrap();
    e.observe(&cpu("idle", 10.0, 2)).unwrap();
    e.observe(&cpu("new", 10.0, 3)).unwrap();
    assert_eq!(e.tracked_keys(), 2);
    assert_eq!(e.phase_of("hot", "idle"), None);
    assert!(e.phase_of("hot", "firing").is_some());
    assert_eq!(e.stats().evicted, 1);
    assert_eq!(e.stats().evicted_firing, 0);
}

#[test]
fn bounded_state_never_exceeds_cap() {
    let cfg = EngineConfig {
        max_keys: 8,
        eviction: EvictionPolicy::Lru,
        ..EngineConfig::default()
    };
    let mut e = AlertEngine::new(cfg).unwrap();
    e.add_rule(Rule::new("hot", thr("cpu", 80.0, 60.0)))
        .unwrap();
    for i in 0..100u64 {
        e.observe(&cpu(&format!("k{i}"), 50.0, i)).unwrap();
        assert!(e.tracked_keys() <= 8);
    }
    assert_eq!(e.stats().evicted, 92);
}

#[test]
fn reject_policy_drops_new_keys() {
    let cfg = EngineConfig {
        max_keys: 1,
        eviction: EvictionPolicy::Reject,
        ..EngineConfig::default()
    };
    let mut e = AlertEngine::new(cfg).unwrap();
    e.add_rule(Rule::new("hot", thr("cpu", 80.0, 60.0)))
        .unwrap();
    e.observe(&cpu("a", 50.0, 1)).unwrap();
    assert!(e.observe(&cpu("b", 99.0, 2)).unwrap().is_empty());
    assert_eq!(e.stats().rejected, 1);
    assert_eq!(e.phase_of("hot", "b"), None);
}

#[test]
fn invalid_inputs_are_errors() {
    let mut e = engine(Rule::new("hot", thr("cpu", 80.0, 60.0)));
    assert!(matches!(
        e.observe(&cpu("a", f64::NAN, 1)),
        Err(AlertError::InvalidEvent(_))
    ));
    assert!(matches!(
        e.add_rule(Rule::new("hot", thr("cpu", 1.0, 0.0))),
        Err(AlertError::DuplicateRule(_))
    ));
    assert!(matches!(
        e.add_rule(Rule::new("bad", thr("cpu", 1.0, 2.0))),
        Err(AlertError::InvalidRule(_))
    ));
}

#[test]
fn replay_is_deterministic() {
    let run = || {
        let mut e = engine(
            Rule::new("hot", thr("cpu", 80.0, 60.0))
                .with_for(20)
                .with_escalation(50, 1),
        );
        let mut all = Vec::new();
        for (i, v) in [90.0, 91.0, 92.0, 40.0, 95.0, 96.0, 97.0, 98.0]
            .iter()
            .enumerate()
        {
            all.extend(e.observe(&cpu("a", *v, i as u64 * 25)).unwrap());
        }
        all.extend(e.advance(1000));
        all
    };
    assert_eq!(run(), run());
    assert!(!run().is_empty());
}
