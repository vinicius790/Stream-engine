//! Testes de integração do model checker e dos modelos de protocolo.

use stream_engine::verify::{
    validate_trace, BarrierModel, BarrierVariant, Checker, CheckerConfig, TpcVariant,
    TwoPhaseModel, Verdict, ViolationKind, WatermarkModel, WmVariant,
};

#[test]
fn modelos_corretos_sao_verificados() {
    let c = Checker::default();
    let b = BarrierModel::new([2, 1], [1, 2], BarrierVariant::Aligned).unwrap();
    assert!(c.check(&b).unwrap().is_verified());
    let t = TwoPhaseModel::new(2, 2, TpcVariant::Correct).unwrap();
    assert!(c.check(&t).unwrap().is_verified());
    let w = WatermarkModel::new(3, 2, WmVariant::MinOverAll).unwrap();
    assert!(c.check(&w).unwrap().is_verified());
}

#[test]
fn variantes_defeituosas_sao_refutadas_com_traco_valido() {
    let c = Checker::default();

    let b = BarrierModel::new([1, 1], [1, 1], BarrierVariant::NoBlocking).unwrap();
    let r = c.check(&b).unwrap();
    let v = r.violation().expect("barreira sem bloqueio deve falhar");
    assert!(matches!(v.kind, ViolationKind::Invariant(_)));
    assert!(validate_trace(&b, &v.trace));

    let t = TwoPhaseModel::new(2, 1, TpcVariant::RecoveryAbortsPrepared).unwrap();
    let r = c.check(&t).unwrap();
    let v = r.violation().expect("recuperação defeituosa deve falhar");
    assert!(validate_trace(&t, &v.trace));

    let w = WatermarkModel::new(3, 2, WmVariant::MinOverReported).unwrap();
    let r = c.check(&w).unwrap();
    let v = r.violation().expect("fusão defeituosa deve falhar");
    assert!(validate_trace(&w, &v.trace));
}

#[test]
fn limite_de_estados_e_respeitado() {
    let cfg = CheckerConfig {
        max_states: 5,
        ..CheckerConfig::default()
    };
    let t = TwoPhaseModel::new(3, 2, TpcVariant::Correct).unwrap();
    let r = Checker::new(cfg).unwrap().check(&t).unwrap();
    assert_eq!(r.verdict, Verdict::BoundReached);
    assert!(r.stats.states <= 5);
}

#[test]
fn liveness_de_dois_fases_e_do_alinhamento_valem() {
    let c = Checker::default();
    let t = TwoPhaseModel::new(2, 2, TpcVariant::Correct).unwrap();
    assert_eq!(t.liveness_bound(), 22);
    assert!(c.check(&t).unwrap().is_verified());
}
