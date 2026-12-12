//! Modelo de monotonicidade do watermark ao fundir dois canais.
//!
//! O watermark de saída é o mínimo dos watermarks de todos os canais e só
//! avança. A variante [`WmVariant::MinOverReported`] considera apenas os
//! canais que já reportaram, emitindo um watermark adiantado que depois
//! regride; o verificador deve refutá-la.

use super::model::{Eventually, Model, Property};
use super::{Result, VerifyError};

/// Variante da fusão.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub enum WmVariant {
    /// Correta: mínimo sobre todos os canais; emite só ao avançar.
    #[default]
    MinOverAll,
    /// Defeituosa: mínimo apenas sobre os canais que já reportaram.
    MinOverReported,
}

/// Estado do operador de fusão.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct WmState {
    /// Último watermark recebido em cada canal.
    pub chan: [Option<u8>; 2],
    /// Mensagens já entregues por canal.
    pub sent: [u8; 2],
    /// Último watermark emitido.
    pub out: Option<u8>,
    /// Verdadeiro se alguma emissão regrediu.
    pub regressed: bool,
}

/// Ação: entrega de um watermark em um canal.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum WmAction {
    /// Canal `channel` entrega o watermark `wm`.
    Deliver {
        /// Canal (0 ou 1).
        channel: u8,
        /// Valor do watermark.
        wm: u8,
    },
}

/// Modelo de fusão de watermarks.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WatermarkModel {
    max_wm: u8,
    max_msgs: u8,
    variant: WmVariant,
}

impl WatermarkModel {
    /// Cria o modelo: `max_wm` em 0..=250 e `max_msgs` em 1..=4.
    pub fn new(max_wm: u8, max_msgs: u8, variant: WmVariant) -> Result<Self> {
        if max_wm > 250 || max_msgs == 0 || max_msgs > 4 {
            return Err(VerifyError::InvalidModel(
                "max_wm deve ser <= 250 e max_msgs em 1..=4".into(),
            ));
        }
        Ok(Self {
            max_wm,
            max_msgs,
            variant,
        })
    }
}

impl Model for WatermarkModel {
    type State = WmState;
    type Action = WmAction;

    fn init_states(&self) -> Vec<WmState> {
        vec![WmState {
            chan: [None, None],
            sent: [0, 0],
            out: None,
            regressed: false,
        }]
    }

    fn actions(&self, s: &WmState) -> Vec<WmAction> {
        let mut out = Vec::new();
        for c in 0..2usize {
            if s.sent[c] >= self.max_msgs {
                continue;
            }
            for wm in s.chan[c].unwrap_or(0)..=self.max_wm {
                out.push(WmAction::Deliver {
                    channel: c as u8,
                    wm,
                });
            }
        }
        out
    }

    fn next(&self, s: &WmState, a: &WmAction) -> Option<WmState> {
        let WmAction::Deliver { channel, wm } = *a;
        let c = usize::from(channel);
        if c >= 2 || s.sent[c] >= self.max_msgs || wm > self.max_wm {
            return None;
        }
        if s.chan[c].is_some_and(|last| wm < last) {
            return None;
        }
        let mut n = s.clone();
        n.chan[c] = Some(wm);
        n.sent[c] = s.sent[c].checked_add(1)?;
        let cand = match self.variant {
            WmVariant::MinOverAll => match (n.chan[0], n.chan[1]) {
                (Some(x), Some(y)) => Some(x.min(y)),
                _ => None,
            },
            WmVariant::MinOverReported => n.chan.iter().flatten().copied().min(),
        };
        if let Some(v) = cand {
            let emit = match self.variant {
                WmVariant::MinOverAll => s.out.is_none_or(|p| v > p),
                WmVariant::MinOverReported => true,
            };
            if emit {
                if s.out.is_some_and(|p| v < p) {
                    n.regressed = true;
                }
                n.out = Some(v);
            }
        }
        Some(n)
    }

    fn invariants(&self) -> Vec<Property<WmState>> {
        vec![
            Property::new("watermark_monotono", |s: &WmState| !s.regressed),
            Property::new("saida_limitada_pelo_minimo", |s: &WmState| {
                s.out.is_none_or(|o| match (s.chan[0], s.chan[1]) {
                    (Some(x), Some(y)) => o <= x.min(y),
                    _ => false,
                })
            }),
        ]
    }

    fn liveness(&self) -> Vec<Eventually<WmState>> {
        vec![Eventually::new(
            "saida_eventual",
            2 * usize::from(self.max_msgs),
            |s: &WmState| s.out.is_some(),
        )]
    }

    fn is_terminal(&self, s: &WmState) -> bool {
        s.sent[0] >= self.max_msgs && s.sent[1] >= self.max_msgs
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::verify::checker::{validate_trace, Checker, ViolationKind};

    #[test]
    fn correto_e_verificado() {
        for (w, m) in [(0, 1), (3, 2), (2, 3)] {
            let model = WatermarkModel::new(w, m, WmVariant::MinOverAll).unwrap();
            let r = Checker::default().check(&model).unwrap();
            assert!(r.is_verified(), "{:?}", r.verdict);
        }
    }

    #[test]
    fn min_sobre_reportados_e_refutado() {
        let m = WatermarkModel::new(3, 2, WmVariant::MinOverReported).unwrap();
        let r = Checker::default().check(&m).unwrap();
        let v = r.violation().unwrap();
        assert_eq!(
            v.kind,
            ViolationKind::Invariant("saida_limitada_pelo_minimo".into())
        );
        assert_eq!(v.trace.len(), 1);
        assert!(validate_trace(&m, &v.trace));
    }

    #[test]
    fn regressao_marca_flag() {
        let m = WatermarkModel::new(5, 2, WmVariant::MinOverReported).unwrap();
        let s0 = m.init_states()[0].clone();
        let s1 = m
            .next(&s0, &WmAction::Deliver { channel: 0, wm: 5 })
            .unwrap();
        assert_eq!(s1.out, Some(5));
        let s2 = m
            .next(&s1, &WmAction::Deliver { channel: 1, wm: 2 })
            .unwrap();
        assert!(s2.regressed);
        assert_eq!(s2.out, Some(2));
    }

    #[test]
    fn correto_nao_emite_ate_todos_reportarem_e_nunca_regride() {
        let m = WatermarkModel::new(5, 2, WmVariant::MinOverAll).unwrap();
        let s0 = m.init_states()[0].clone();
        let s1 = m
            .next(&s0, &WmAction::Deliver { channel: 0, wm: 5 })
            .unwrap();
        assert_eq!(s1.out, None);
        let s2 = m
            .next(&s1, &WmAction::Deliver { channel: 1, wm: 2 })
            .unwrap();
        assert_eq!(s2.out, Some(2));
        let s3 = m
            .next(&s2, &WmAction::Deliver { channel: 1, wm: 2 })
            .unwrap();
        assert_eq!(s3.out, Some(2));
        assert!(!s3.regressed);
    }

    #[test]
    fn entregas_invalidas_sao_rejeitadas() {
        let m = WatermarkModel::new(5, 1, WmVariant::MinOverAll).unwrap();
        let s0 = m.init_states()[0].clone();
        assert!(m
            .next(&s0, &WmAction::Deliver { channel: 2, wm: 0 })
            .is_none());
        assert!(m
            .next(&s0, &WmAction::Deliver { channel: 0, wm: 9 })
            .is_none());
        let s1 = m
            .next(&s0, &WmAction::Deliver { channel: 0, wm: 3 })
            .unwrap();
        assert!(m
            .next(&s1, &WmAction::Deliver { channel: 0, wm: 3 })
            .is_none());
        assert!(!m.is_terminal(&s1));
        let s2 = m
            .next(&s1, &WmAction::Deliver { channel: 1, wm: 0 })
            .unwrap();
        assert!(m.is_terminal(&s2));
        assert!(m.actions(&s2).is_empty());
    }

    #[test]
    fn watermark_do_canal_nao_regride() {
        let m = WatermarkModel::new(5, 2, WmVariant::MinOverAll).unwrap();
        let s0 = m.init_states()[0].clone();
        let s1 = m
            .next(&s0, &WmAction::Deliver { channel: 0, wm: 4 })
            .unwrap();
        assert!(m
            .next(&s1, &WmAction::Deliver { channel: 0, wm: 3 })
            .is_none());
        assert!(m
            .actions(&s1)
            .iter()
            .all(|a| *a != WmAction::Deliver { channel: 0, wm: 3 }));
    }

    #[test]
    fn parametros_invalidos() {
        assert!(WatermarkModel::new(251, 1, WmVariant::MinOverAll).is_err());
        assert!(WatermarkModel::new(1, 0, WmVariant::MinOverAll).is_err());
        assert!(WatermarkModel::new(1, 5, WmVariant::MinOverAll).is_err());
        assert_eq!(WmVariant::default(), WmVariant::MinOverAll);
    }
}
