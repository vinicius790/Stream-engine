//! Demonstração do model checker: verifica modelos corretos e refuta os defeituosos.

use stream_engine::verify::{
    BarrierModel, BarrierVariant, Checker, Model, TpcVariant, TwoPhaseModel, Verdict,
    WatermarkModel, WmVariant,
};

fn relatar<M: Model>(nome: &str, modelo: &M) {
    match Checker::default().check(modelo) {
        Ok(r) => {
            println!(
                "{nome}: estados={} transições={}",
                r.stats.states, r.stats.transitions
            );
            match &r.verdict {
                Verdict::Verified => println!("  => verificado"),
                Verdict::BoundReached => println!("  => limite atingido"),
                Verdict::Violated(v) => {
                    println!("  => REFUTADO: {:?}", v.kind);
                    print!("{}", v.trace.render());
                }
            }
        }
        Err(e) => println!("{nome}: erro {e}"),
    }
}

fn main() {
    if let Ok(m) = BarrierModel::new([1, 1], [1, 1], BarrierVariant::Aligned) {
        relatar("barreira/alinhada", &m);
    }
    if let Ok(m) = BarrierModel::new([1, 1], [1, 1], BarrierVariant::NoBlocking) {
        relatar("barreira/sem-bloqueio", &m);
    }
    if let Ok(m) = TwoPhaseModel::new(2, 1, TpcVariant::Correct) {
        relatar("2pc/correto", &m);
    }
    if let Ok(m) = TwoPhaseModel::new(2, 1, TpcVariant::RecoveryAbortsPrepared) {
        relatar("2pc/recuperacao-aborta", &m);
    }
    if let Ok(m) = WatermarkModel::new(3, 2, WmVariant::MinOverAll) {
        relatar("watermark/min-todos", &m);
    }
    if let Ok(m) = WatermarkModel::new(3, 2, WmVariant::MinOverReported) {
        relatar("watermark/min-reportados", &m);
    }
}
