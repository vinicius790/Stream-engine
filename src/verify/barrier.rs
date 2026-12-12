//! Modelo de alinhamento de barreiras (Chandy-Lamport) com 2 entradas e 1 operador.
//!
//! Cada canal entrega `pre` registros, uma barreira e `post` registros. O
//! operador só pode tirar o snapshot quando recebeu a barreira dos dois
//! canais; para que o snapshot seja consistente, o canal que já entregou a
//! barreira precisa ser bloqueado até o alinhamento. A variante
//! [`BarrierVariant::NoBlocking`] omite o bloqueio e deve ser refutada.

use super::model::{Eventually, Model, Property};
use super::{Result, VerifyError};

/// Variante do protocolo de alinhamento.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub enum BarrierVariant {
    /// Correta: bloqueia o canal após a barreira até alinhar.
    #[default]
    Aligned,
    /// Defeituosa: continua consumindo o canal após a barreira.
    NoBlocking,
}

/// Estado do operador.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct BarrierState {
    /// Posição consumida em cada canal (registros pré, barreira, registros pós).
    pub pos: [u8; 2],
    /// Snapshot: registros aplicados por canal no instante do alinhamento.
    pub snapshot: Option<[u8; 2]>,
}

/// Ação do modelo.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum BarrierAction {
    /// Consome o próximo item do canal indicado.
    Consume(u8),
}

/// Modelo de alinhamento de barreiras.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BarrierModel {
    pre: [u8; 2],
    post: [u8; 2],
    variant: BarrierVariant,
}

impl BarrierModel {
    /// Cria o modelo; cada canal tem no máximo 250 itens.
    pub fn new(pre: [u8; 2], post: [u8; 2], variant: BarrierVariant) -> Result<Self> {
        for i in 0..2 {
            if u16::from(pre[i]) + u16::from(post[i]) + 1 > 250 {
                return Err(VerifyError::InvalidModel(
                    "canal com itens demais (máx. 250)".into(),
                ));
            }
        }
        Ok(Self { pre, post, variant })
    }

    /// Variante em uso.
    pub fn variant(&self) -> BarrierVariant {
        self.variant
    }

    fn total(&self, i: usize) -> u8 {
        self.pre[i].saturating_add(self.post[i]).saturating_add(1)
    }

    fn barrier_seen(pre: u8, pos: u8) -> bool {
        pos > pre
    }

    fn applied(pre: u8, pos: u8) -> u8 {
        if pos > pre {
            pos - 1
        } else {
            pos
        }
    }

    fn blocked(&self, s: &BarrierState, i: usize) -> bool {
        self.variant == BarrierVariant::Aligned
            && s.snapshot.is_none()
            && Self::barrier_seen(self.pre[i], s.pos[i])
    }
}

impl Model for BarrierModel {
    type State = BarrierState;
    type Action = BarrierAction;

    fn init_states(&self) -> Vec<BarrierState> {
        vec![BarrierState {
            pos: [0, 0],
            snapshot: None,
        }]
    }

    fn actions(&self, s: &BarrierState) -> Vec<BarrierAction> {
        (0..2usize)
            .filter(|&i| s.pos[i] < self.total(i) && !self.blocked(s, i))
            .map(|i| BarrierAction::Consume(i as u8))
            .collect()
    }

    fn next(&self, s: &BarrierState, a: &BarrierAction) -> Option<BarrierState> {
        let BarrierAction::Consume(c) = *a;
        let i = usize::from(c);
        if i >= 2 || s.pos[i] >= self.total(i) || self.blocked(s, i) {
            return None;
        }
        let mut n = s.clone();
        n.pos[i] = n.pos[i].checked_add(1)?;
        if n.snapshot.is_none()
            && Self::barrier_seen(self.pre[0], n.pos[0])
            && Self::barrier_seen(self.pre[1], n.pos[1])
        {
            n.snapshot = Some([
                Self::applied(self.pre[0], n.pos[0]),
                Self::applied(self.pre[1], n.pos[1]),
            ]);
        }
        Some(n)
    }

    fn invariants(&self) -> Vec<Property<BarrierState>> {
        let pre = self.pre;
        let pre2 = self.pre;
        vec![
            Property::new("snapshot_consistente", move |s: &BarrierState| {
                s.snapshot.is_none_or(|snap| snap == pre)
            }),
            Property::new("snapshot_exige_ambas_barreiras", move |s: &BarrierState| {
                s.snapshot.is_none() || (s.pos[0] > pre2[0] && s.pos[1] > pre2[1])
            }),
        ]
    }

    fn liveness(&self) -> Vec<Eventually<BarrierState>> {
        let k = usize::from(self.pre[0]) + usize::from(self.pre[1]) + 2;
        vec![Eventually::new(
            "snapshot_eventual",
            k,
            |s: &BarrierState| s.snapshot.is_some(),
        )]
    }

    fn is_terminal(&self, s: &BarrierState) -> bool {
        s.pos[0] == self.total(0) && s.pos[1] == self.total(1)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::verify::checker::{validate_trace, Checker, ViolationKind};

    fn modelo(v: BarrierVariant) -> BarrierModel {
        BarrierModel::new([1, 1], [1, 1], v).unwrap()
    }

    #[test]
    fn alinhado_e_verificado() {
        let m = modelo(BarrierVariant::Aligned);
        let r = Checker::default().check(&m).unwrap();
        assert!(r.is_verified(), "{:?}", r.verdict);
    }

    #[test]
    fn varios_tamanhos_alinhados() {
        for (pre, post) in [([0, 0], [0, 0]), ([2, 0], [1, 3]), ([0, 3], [2, 2])] {
            let m = BarrierModel::new(pre, post, BarrierVariant::Aligned).unwrap();
            assert!(Checker::default().check(&m).unwrap().is_verified());
        }
    }

    #[test]
    fn sem_bloqueio_e_refutado_com_traco_minimo() {
        let m = modelo(BarrierVariant::NoBlocking);
        let r = Checker::default().check(&m).unwrap();
        let v = r.violation().unwrap();
        assert_eq!(
            v.kind,
            ViolationKind::Invariant("snapshot_consistente".into())
        );
        assert_eq!(v.trace.len(), 5);
        assert!(validate_trace(&m, &v.trace));
    }

    #[test]
    fn sem_post_a_variante_defeituosa_nao_e_refutada() {
        let m = BarrierModel::new([1, 1], [0, 0], BarrierVariant::NoBlocking).unwrap();
        assert!(Checker::default().check(&m).unwrap().is_verified());
    }

    #[test]
    fn liveness_com_limite_justo_e_apertado() {
        let m = modelo(BarrierVariant::Aligned);
        let ev = m.liveness();
        assert_eq!(ev[0].within(), 4);
    }

    #[test]
    fn canal_bloqueado_apos_barreira() {
        let m = modelo(BarrierVariant::Aligned);
        let s = m
            .next(
                &m.next(&m.init_states()[0], &BarrierAction::Consume(0))
                    .unwrap(),
                &BarrierAction::Consume(0),
            )
            .unwrap();
        assert_eq!(s.pos, [2, 0]);
        assert_eq!(m.actions(&s), vec![BarrierAction::Consume(1)]);
        assert!(m.next(&s, &BarrierAction::Consume(0)).is_none());
        let nb = modelo(BarrierVariant::NoBlocking);
        assert_eq!(nb.actions(&s).len(), 2);
    }

    #[test]
    fn parametros_invalidos_e_acao_invalida() {
        assert!(BarrierModel::new([200, 0], [60, 0], BarrierVariant::Aligned).is_err());
        let m = modelo(BarrierVariant::Aligned);
        assert!(m
            .next(&m.init_states()[0], &BarrierAction::Consume(5))
            .is_none());
        assert_eq!(m.variant(), BarrierVariant::Aligned);
        assert_eq!(BarrierVariant::default(), BarrierVariant::Aligned);
    }

    #[test]
    fn snapshot_registra_aplicados() {
        let m = modelo(BarrierVariant::Aligned);
        let mut s = m.init_states()[0].clone();
        for c in [0u8, 0, 1, 1] {
            s = m.next(&s, &BarrierAction::Consume(c)).unwrap();
        }
        assert_eq!(s.snapshot, Some([1, 1]));
        assert!(!m.is_terminal(&s));
    }
}
