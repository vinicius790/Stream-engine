//! Modelo de sink com commit em duas fases, com crash e recuperação.
//!
//! Cada época é um lote de dados escrito em uma transação: pré-commit no
//! barreira, conclusão durável do checkpoint pelo coordenador e commit externo
//! ao ser notificado. Na recuperação, transações pré-commitadas cujo
//! checkpoint foi concluído devem ser confirmadas; as demais são abortadas
//! (os dados serão reprocessados). A variante
//! [`TpcVariant::RecoveryAbortsPrepared`] aborta tudo e perde dados.

use super::model::{Eventually, Model, Property};
use super::{Result, VerifyError};

const MAX_EPOCHS: usize = 4;

/// Variante do protocolo.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub enum TpcVariant {
    /// Correta: a recuperação confirma transações de checkpoints concluídos.
    #[default]
    Correct,
    /// Defeituosa: a recuperação aborta toda transação pré-commitada.
    RecoveryAbortsPrepared,
}

/// Situação externa da transação de uma época.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub enum Txn {
    /// Aberta (dados ainda não preparados).
    #[default]
    Open,
    /// Pré-commitada (preparada e persistida).
    PreCommitted,
    /// Confirmada e visível externamente.
    Committed,
}

/// Estado global do protocolo.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct TpcState {
    /// Transação de cada época.
    pub txn: [Txn; MAX_EPOCHS],
    /// Checkpoint concluído (decisão durável do coordenador) por época.
    pub ckpt: [bool; MAX_EPOCHS],
    /// Época corrente do sink (volátil).
    pub cur: u8,
    /// Sink fora do ar.
    pub crashed: bool,
    /// Crashes já ocorridos.
    pub crashes: u8,
}

/// Ação do protocolo.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum TpcAction {
    /// Pré-commit da época.
    PreCommit(u8),
    /// O coordenador conclui o checkpoint da época.
    CompleteCheckpoint(u8),
    /// Commit externo da época.
    Commit(u8),
    /// Crash do sink.
    Crash,
    /// Recuperação do sink.
    Recover,
}

/// Modelo do sink transacional.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TwoPhaseModel {
    epochs: u8,
    max_crashes: u8,
    variant: TpcVariant,
}

impl TwoPhaseModel {
    /// Cria o modelo: `epochs` em 1..=4 e `max_crashes` em 0..=4.
    pub fn new(epochs: u8, max_crashes: u8, variant: TpcVariant) -> Result<Self> {
        if epochs == 0 || usize::from(epochs) > MAX_EPOCHS || max_crashes > 4 {
            return Err(VerifyError::InvalidModel(
                "epochs deve estar em 1..=4 e max_crashes em 0..=4".into(),
            ));
        }
        Ok(Self {
            epochs,
            max_crashes,
            variant,
        })
    }

    /// Limite superior de passos até tudo estar confirmado.
    pub fn liveness_bound(&self) -> usize {
        let e = usize::from(self.epochs);
        let c = usize::from(self.max_crashes);
        3 * e + c * (2 + 3 * e)
    }

    fn eps(&self) -> usize {
        usize::from(self.epochs)
    }
}

impl Model for TwoPhaseModel {
    type State = TpcState;
    type Action = TpcAction;

    fn init_states(&self) -> Vec<TpcState> {
        vec![TpcState {
            txn: [Txn::Open; MAX_EPOCHS],
            ckpt: [false; MAX_EPOCHS],
            cur: 0,
            crashed: false,
            crashes: 0,
        }]
    }

    fn actions(&self, s: &TpcState) -> Vec<TpcAction> {
        let mut out = Vec::new();
        let cur = usize::from(s.cur);
        if !s.crashed {
            if cur < self.eps() && s.txn[cur] == Txn::Open {
                out.push(TpcAction::PreCommit(s.cur));
            }
            for e in 0..self.eps() {
                if s.txn[e] == Txn::PreCommitted && s.ckpt[e] {
                    out.push(TpcAction::Commit(e as u8));
                }
            }
            if s.crashes < self.max_crashes {
                out.push(TpcAction::Crash);
            }
        } else {
            out.push(TpcAction::Recover);
        }
        for e in 0..self.eps() {
            if s.txn[e] == Txn::PreCommitted && !s.ckpt[e] && (e == 0 || s.ckpt[e - 1]) {
                out.push(TpcAction::CompleteCheckpoint(e as u8));
            }
        }
        out
    }

    fn next(&self, s: &TpcState, a: &TpcAction) -> Option<TpcState> {
        let mut n = s.clone();
        match *a {
            TpcAction::PreCommit(e) => {
                let i = usize::from(e);
                if s.crashed || i >= self.eps() || s.cur != e || s.txn[i] != Txn::Open {
                    return None;
                }
                n.txn[i] = Txn::PreCommitted;
                n.cur = e.checked_add(1)?;
            }
            TpcAction::CompleteCheckpoint(e) => {
                let i = usize::from(e);
                if i >= self.eps()
                    || s.txn[i] != Txn::PreCommitted
                    || s.ckpt[i]
                    || (i > 0 && !s.ckpt[i - 1])
                {
                    return None;
                }
                n.ckpt[i] = true;
            }
            TpcAction::Commit(e) => {
                let i = usize::from(e);
                if s.crashed || i >= self.eps() || s.txn[i] != Txn::PreCommitted || !s.ckpt[i] {
                    return None;
                }
                n.txn[i] = Txn::Committed;
            }
            TpcAction::Crash => {
                if s.crashed || s.crashes >= self.max_crashes {
                    return None;
                }
                n.crashed = true;
                n.crashes = s.crashes.checked_add(1)?;
            }
            TpcAction::Recover => {
                if !s.crashed {
                    return None;
                }
                for i in 0..self.eps() {
                    if s.txn[i] == Txn::PreCommitted {
                        let commit = s.ckpt[i] && self.variant == TpcVariant::Correct;
                        n.txn[i] = if commit { Txn::Committed } else { Txn::Open };
                    }
                }
                n.crashed = false;
                n.cur = (0..self.eps())
                    .find(|&i| n.txn[i] == Txn::Open)
                    .unwrap_or(self.eps()) as u8;
            }
        }
        Some(n)
    }

    fn invariants(&self) -> Vec<Property<TpcState>> {
        let n = self.eps();
        vec![
            Property::new("commit_exige_checkpoint", move |s: &TpcState| {
                (0..n).all(|e| s.txn[e] != Txn::Committed || s.ckpt[e])
            }),
            Property::new(
                "checkpoint_concluido_nao_perde_dados",
                move |s: &TpcState| (0..n).all(|e| !s.ckpt[e] || s.txn[e] != Txn::Open),
            ),
        ]
    }

    fn liveness(&self) -> Vec<Eventually<TpcState>> {
        let n = self.eps();
        vec![Eventually::new(
            "tudo_confirmado",
            self.liveness_bound(),
            move |s: &TpcState| (0..n).all(|e| s.txn[e] == Txn::Committed),
        )]
    }

    fn is_terminal(&self, s: &TpcState) -> bool {
        (0..self.eps()).all(|e| s.txn[e] == Txn::Committed)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::verify::checker::{validate_trace, Checker, ViolationKind};

    #[test]
    fn correto_e_verificado_para_varias_configuracoes() {
        for (e, c) in [(1, 0), (1, 2), (2, 1), (2, 2), (3, 1)] {
            let m = TwoPhaseModel::new(e, c, TpcVariant::Correct).unwrap();
            let r = Checker::default().check(&m).unwrap();
            assert!(r.is_verified(), "e={e} c={c}: {:?}", r.verdict);
        }
    }

    #[test]
    fn recuperacao_que_aborta_tudo_e_refutada() {
        let m = TwoPhaseModel::new(2, 1, TpcVariant::RecoveryAbortsPrepared).unwrap();
        let r = Checker::default().check(&m).unwrap();
        let v = r.violation().unwrap();
        assert_eq!(
            v.kind,
            ViolationKind::Invariant("checkpoint_concluido_nao_perde_dados".into())
        );
        assert_eq!(v.trace.len(), 4);
        assert!(validate_trace(&m, &v.trace));
        // O checkpoint é decisão do coordenador e pode concluir com o sink fora do ar:
        // `Crash` e `CompleteCheckpoint(0)` podem aparecer em qualquer ordem (BFS escolhe
        // uma das duas traças mínimas de mesmo tamanho).
        assert_eq!(v.trace.steps[0].0, TpcAction::PreCommit(0));
        let mut mid = [v.trace.steps[1].0, v.trace.steps[2].0];
        mid.sort_by_key(|a| matches!(a, TpcAction::Crash));
        assert_eq!(mid, [TpcAction::CompleteCheckpoint(0), TpcAction::Crash]);
        assert_eq!(v.trace.steps[3].0, TpcAction::Recover);
    }

    #[test]
    fn variante_defeituosa_sem_crash_nao_e_refutada() {
        let m = TwoPhaseModel::new(2, 0, TpcVariant::RecoveryAbortsPrepared).unwrap();
        assert!(Checker::default().check(&m).unwrap().is_verified());
    }

    #[test]
    fn limite_de_liveness_e_formula() {
        let m = TwoPhaseModel::new(2, 2, TpcVariant::Correct).unwrap();
        assert_eq!(m.liveness_bound(), 6 + 2 * 8);
        let m = TwoPhaseModel::new(1, 0, TpcVariant::Correct).unwrap();
        assert_eq!(m.liveness_bound(), 3);
    }

    #[test]
    fn parametros_invalidos() {
        assert!(TwoPhaseModel::new(0, 0, TpcVariant::Correct).is_err());
        assert!(TwoPhaseModel::new(5, 0, TpcVariant::Correct).is_err());
        assert!(TwoPhaseModel::new(1, 5, TpcVariant::Correct).is_err());
    }

    #[test]
    fn recuperacao_confirma_checkpoint_concluido() {
        let m = TwoPhaseModel::new(1, 1, TpcVariant::Correct).unwrap();
        let mut s = m.init_states()[0].clone();
        for a in [
            TpcAction::PreCommit(0),
            TpcAction::CompleteCheckpoint(0),
            TpcAction::Crash,
            TpcAction::Recover,
        ] {
            s = m.next(&s, &a).unwrap();
        }
        assert_eq!(s.txn[0], Txn::Committed);
        assert!(m.is_terminal(&s));
    }

    #[test]
    fn recuperacao_aborta_checkpoint_incompleto() {
        let m = TwoPhaseModel::new(1, 1, TpcVariant::Correct).unwrap();
        let mut s = m.init_states()[0].clone();
        for a in [
            TpcAction::PreCommit(0),
            TpcAction::Crash,
            TpcAction::Recover,
        ] {
            s = m.next(&s, &a).unwrap();
        }
        assert_eq!(s.txn[0], Txn::Open);
        assert_eq!(s.cur, 0);
    }

    #[test]
    fn acoes_ilegais_sao_rejeitadas() {
        let m = TwoPhaseModel::new(2, 1, TpcVariant::Correct).unwrap();
        let s0 = m.init_states()[0].clone();
        assert!(m.next(&s0, &TpcAction::Commit(0)).is_none());
        assert!(m.next(&s0, &TpcAction::Recover).is_none());
        assert!(m.next(&s0, &TpcAction::PreCommit(1)).is_none());
        assert!(m.next(&s0, &TpcAction::CompleteCheckpoint(0)).is_none());
        assert!(m.next(&s0, &TpcAction::PreCommit(9)).is_none());
        let s1 = m.next(&s0, &TpcAction::PreCommit(0)).unwrap();
        let s2 = m.next(&s1, &TpcAction::PreCommit(1)).unwrap();
        assert!(m.next(&s2, &TpcAction::CompleteCheckpoint(1)).is_none());
        let c = m.next(&s2, &TpcAction::Crash).unwrap();
        assert!(m.next(&c, &TpcAction::Crash).is_none());
        assert!(m.next(&c, &TpcAction::PreCommit(0)).is_none());
    }

    #[test]
    fn checkpoint_conclui_com_sink_fora_do_ar() {
        let m = TwoPhaseModel::new(1, 1, TpcVariant::Correct).unwrap();
        let s = m
            .next(&m.init_states()[0], &TpcAction::PreCommit(0))
            .unwrap();
        let c = m.next(&s, &TpcAction::Crash).unwrap();
        assert!(m.actions(&c).contains(&TpcAction::CompleteCheckpoint(0)));
        assert!(m.actions(&c).contains(&TpcAction::Recover));
    }
}
