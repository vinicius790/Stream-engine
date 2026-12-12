//! Regras de alerta: condições (limiar, taxa, ausência, composição) e seu estado.

use std::collections::VecDeque;

use super::error::{AlertError, Result};
use super::Labels;

/// Profundidade máxima de aninhamento de condições compostas.
pub const MAX_DEPTH: usize = 8;

/// Operador booleano de uma condição composta.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BoolOp {
    /// Todas as condições filhas devem estar ativas.
    And,
    /// Ao menos uma condição filha deve estar ativa.
    Or,
}

/// Direção da variação monitorada por uma regra de taxa.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RateDirection {
    /// Ativa quando a taxa por segundo é maior ou igual ao limiar.
    Increase,
    /// Ativa quando a taxa por segundo é menor ou igual a `-limiar`.
    Decrease,
}

/// Condição de uma regra.
#[derive(Debug, Clone, PartialEq)]
pub enum Condition {
    /// Limiar com histerese: ativa com valor `> fire_above`, desativa com
    /// valor `< resolve_below`; entre os dois, mantém o estado anterior.
    Threshold {
        /// Métrica observada.
        metric: String,
        /// Limite superior que ativa a condição.
        fire_above: f64,
        /// Limite inferior que desativa a condição (`<= fire_above`).
        resolve_below: f64,
    },
    /// Taxa de variação (unidades por segundo) entre a primeira e a última
    /// amostra dentro da janela.
    Rate {
        /// Métrica observada.
        metric: String,
        /// Largura da janela em ms (> 0).
        window_ms: u64,
        /// Módulo do limiar de taxa por segundo (> 0).
        threshold_per_sec: f64,
        /// Direção da variação.
        direction: RateDirection,
    },
    /// Ausência (dead-man): nenhum evento da métrica por `max_silence_ms`.
    /// Só passa a valer depois do primeiro evento da chave.
    Absence {
        /// Métrica esperada.
        metric: String,
        /// Silêncio máximo tolerado em ms (> 0).
        max_silence_ms: u64,
    },
    /// Composição booleana de condições.
    Composite {
        /// Operador.
        op: BoolOp,
        /// Condições filhas (não vazio).
        children: Vec<Condition>,
    },
}

impl Condition {
    /// Valida a condição, retornando erro descritivo se malformada.
    pub fn validate(&self) -> Result<()> {
        self.validate_depth(0)
    }

    fn validate_depth(&self, depth: usize) -> Result<()> {
        let bad = |m: &str| Err(AlertError::InvalidRule(m.to_string()));
        match self {
            Condition::Threshold {
                metric,
                fire_above,
                resolve_below,
            } => {
                if metric.is_empty() {
                    return bad("métrica vazia");
                }
                if !fire_above.is_finite() || !resolve_below.is_finite() {
                    return bad("limiares devem ser finitos");
                }
                if resolve_below > fire_above {
                    return bad("resolve_below deve ser <= fire_above");
                }
                Ok(())
            }
            Condition::Rate {
                metric,
                window_ms,
                threshold_per_sec,
                ..
            } => {
                if metric.is_empty() {
                    return bad("métrica vazia");
                }
                if *window_ms == 0 {
                    return bad("janela deve ser > 0");
                }
                if !threshold_per_sec.is_finite() || *threshold_per_sec <= 0.0 {
                    return bad("limiar de taxa deve ser finito e > 0");
                }
                Ok(())
            }
            Condition::Absence {
                metric,
                max_silence_ms,
            } => {
                if metric.is_empty() {
                    return bad("métrica vazia");
                }
                if *max_silence_ms == 0 {
                    return bad("silêncio máximo deve ser > 0");
                }
                Ok(())
            }
            Condition::Composite { children, .. } => {
                if children.is_empty() {
                    return bad("composição sem filhos");
                }
                if depth >= MAX_DEPTH {
                    return bad("composição profunda demais");
                }
                children
                    .iter()
                    .try_for_each(|c| c.validate_depth(depth + 1))
            }
        }
    }

    /// Indica se alguma folha da condição consome a métrica dada.
    pub fn uses_metric(&self, name: &str) -> bool {
        match self {
            Condition::Threshold { metric, .. }
            | Condition::Rate { metric, .. }
            | Condition::Absence { metric, .. } => metric == name,
            Condition::Composite { children, .. } => children.iter().any(|c| c.uses_metric(name)),
        }
    }
}

/// Degrau de escalonamento: após `after_ms` em `Firing`, sobe ao nível `level`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct EscalationStep {
    /// Tempo em `Firing` (ms) para atingir o degrau.
    pub after_ms: u64,
    /// Nível de escalonamento (>= 1).
    pub level: u8,
}

/// Regra de alerta completa.
#[derive(Debug, Clone, PartialEq)]
pub struct Rule {
    /// Nome único da regra.
    pub name: String,
    /// Condição avaliada por chave.
    pub condition: Condition,
    /// Duração mínima (ms) com a condição ativa antes de disparar (`for`).
    pub for_ms: u64,
    /// Janela de deduplicação (ms) entre disparos notificados do mesmo alerta.
    pub dedup_window_ms: u64,
    /// Janela de supressão (ms) entre disparos notificados de qualquer chave
    /// desta regra.
    pub suppress_ms: u64,
    /// Degraus de escalonamento, em ordem estritamente crescente.
    pub escalation: Vec<EscalationStep>,
    /// Rótulos estáticos anexados às notificações.
    pub labels: Labels,
}

impl Rule {
    /// Cria uma regra com `for`, deduplicação, supressão e escalonamento desligados.
    pub fn new(name: &str, condition: Condition) -> Self {
        Self {
            name: name.to_string(),
            condition,
            for_ms: 0,
            dedup_window_ms: 0,
            suppress_ms: 0,
            escalation: Vec::new(),
            labels: Labels::new(),
        }
    }

    /// Define a duração `for` (estilo builder).
    pub fn with_for(mut self, ms: u64) -> Self {
        self.for_ms = ms;
        self
    }

    /// Define a janela de deduplicação (estilo builder).
    pub fn with_dedup(mut self, ms: u64) -> Self {
        self.dedup_window_ms = ms;
        self
    }

    /// Define a janela de supressão (estilo builder).
    pub fn with_suppress(mut self, ms: u64) -> Self {
        self.suppress_ms = ms;
        self
    }

    /// Adiciona um degrau de escalonamento (estilo builder).
    pub fn with_escalation(mut self, after_ms: u64, level: u8) -> Self {
        self.escalation.push(EscalationStep { after_ms, level });
        self
    }

    /// Adiciona um rótulo estático (estilo builder).
    pub fn with_label(mut self, name: &str, value: &str) -> Self {
        self.labels.insert(name.to_string(), value.to_string());
        self
    }

    /// Valida nome, condição e escalonamento.
    pub fn validate(&self) -> Result<()> {
        if self.name.is_empty() {
            return Err(AlertError::InvalidRule("nome vazio".into()));
        }
        self.condition.validate()?;
        let mut prev: Option<EscalationStep> = None;
        for s in &self.escalation {
            if s.level == 0 {
                return Err(AlertError::InvalidRule(
                    "nível de escalonamento é >= 1".into(),
                ));
            }
            if let Some(p) = prev {
                if s.after_ms <= p.after_ms || s.level <= p.level {
                    return Err(AlertError::InvalidRule(
                        "escalonamento deve ser estritamente crescente".into(),
                    ));
                }
            }
            prev = Some(*s);
        }
        Ok(())
    }
}

/// Estado mutável por (regra, chave), espelhando a estrutura da condição.
#[derive(Debug, Clone, PartialEq)]
pub(super) enum CondState {
    Threshold {
        latched: bool,
    },
    Rate {
        samples: VecDeque<(u64, f64)>,
        active: bool,
    },
    Absence {
        last_seen: Option<u64>,
    },
    Composite(Vec<CondState>),
}

impl CondState {
    /// Cria o estado inicial para uma condição.
    pub(super) fn new(c: &Condition) -> Self {
        match c {
            Condition::Threshold { .. } => CondState::Threshold { latched: false },
            Condition::Rate { .. } => CondState::Rate {
                samples: VecDeque::new(),
                active: false,
            },
            Condition::Absence { .. } => CondState::Absence { last_seen: None },
            Condition::Composite { children, .. } => {
                CondState::Composite(children.iter().map(CondState::new).collect())
            }
        }
    }

    /// Incorpora uma amostra; folhas de outras métricas a ignoram.
    pub(super) fn observe(
        &mut self,
        c: &Condition,
        metric: &str,
        value: f64,
        ts: u64,
        max_samples: usize,
    ) {
        match (self, c) {
            (
                CondState::Threshold { latched },
                Condition::Threshold {
                    metric: m,
                    fire_above,
                    resolve_below,
                },
            ) if m == metric => {
                if value > *fire_above {
                    *latched = true;
                } else if value < *resolve_below {
                    *latched = false;
                }
            }
            (
                CondState::Rate { samples, active },
                Condition::Rate {
                    metric: m,
                    window_ms,
                    threshold_per_sec,
                    direction,
                },
            ) if m == metric => {
                if samples.back().is_some_and(|&(t, _)| ts < t) {
                    return; // amostra fora de ordem: ignorada
                }
                samples.push_back((ts, value));
                while samples
                    .front()
                    .is_some_and(|&(t, _)| ts.saturating_sub(t) > *window_ms)
                {
                    samples.pop_front();
                }
                while samples.len() > max_samples {
                    samples.pop_front();
                }
                *active = match (samples.front(), samples.back()) {
                    (Some(&(t0, v0)), Some(&(t1, v1))) if t1 > t0 => {
                        let rate = (v1 - v0) * 1000.0 / (t1 - t0) as f64;
                        match direction {
                            RateDirection::Increase => rate >= *threshold_per_sec,
                            RateDirection::Decrease => rate <= -*threshold_per_sec,
                        }
                    }
                    _ => false,
                };
            }
            (CondState::Absence { last_seen }, Condition::Absence { metric: m, .. })
                if m == metric =>
            {
                *last_seen = Some(last_seen.map_or(ts, |l| l.max(ts)));
            }
            (CondState::Composite(states), Condition::Composite { children, .. }) => {
                for (s, ch) in states.iter_mut().zip(children) {
                    s.observe(ch, metric, value, ts, max_samples);
                }
            }
            _ => {}
        }
    }

    /// Indica se a condição está ativa no instante `now`.
    pub(super) fn is_active(&self, c: &Condition, now: u64) -> bool {
        match (self, c) {
            (CondState::Threshold { latched }, Condition::Threshold { .. }) => *latched,
            (CondState::Rate { active, .. }, Condition::Rate { .. }) => *active,
            (CondState::Absence { last_seen }, Condition::Absence { max_silence_ms, .. }) => {
                last_seen.is_some_and(|l| now.saturating_sub(l) >= *max_silence_ms)
            }
            (CondState::Composite(states), Condition::Composite { op, children }) => {
                let mut it = states
                    .iter()
                    .zip(children)
                    .map(|(s, ch)| s.is_active(ch, now));
                match op {
                    BoolOp::And => it.all(|b| b),
                    BoolOp::Or => it.any(|b| b),
                }
            }
            _ => false,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn thr(m: &str, hi: f64, lo: f64) -> Condition {
        Condition::Threshold {
            metric: m.into(),
            fire_above: hi,
            resolve_below: lo,
        }
    }

    #[test]
    fn threshold_hysteresis_latches() {
        let c = thr("m", 80.0, 60.0);
        let mut s = CondState::new(&c);
        s.observe(&c, "m", 80.0, 1, 8);
        assert!(!s.is_active(&c, 1)); // estritamente maior
        s.observe(&c, "m", 81.0, 2, 8);
        assert!(s.is_active(&c, 2));
        s.observe(&c, "m", 70.0, 3, 8);
        assert!(s.is_active(&c, 3)); // zona morta
        s.observe(&c, "m", 60.0, 4, 8);
        assert!(s.is_active(&c, 4)); // estritamente menor
        s.observe(&c, "m", 59.9, 5, 8);
        assert!(!s.is_active(&c, 5));
        s.observe(&c, "other", 99.0, 6, 8);
        assert!(!s.is_active(&c, 6));
    }

    #[test]
    fn rate_increase_and_decrease() {
        let up = Condition::Rate {
            metric: "m".into(),
            window_ms: 1000,
            threshold_per_sec: 10.0,
            direction: RateDirection::Increase,
        };
        let mut s = CondState::new(&up);
        s.observe(&up, "m", 0.0, 0, 8);
        assert!(!s.is_active(&up, 0)); // uma amostra só
        s.observe(&up, "m", 5.0, 500, 8);
        assert!(s.is_active(&up, 500)); // 10/s
        s.observe(&up, "m", 1.0, 400, 8); // fora de ordem: ignorada
        assert!(s.is_active(&up, 500));
        s.observe(&up, "m", 5.0, 2000, 8); // janela desloca: resta 1 amostra
        assert!(!s.is_active(&up, 2000));

        let down = Condition::Rate {
            metric: "m".into(),
            window_ms: 1000,
            threshold_per_sec: 10.0,
            direction: RateDirection::Decrease,
        };
        let mut d = CondState::new(&down);
        d.observe(&down, "m", 100.0, 0, 8);
        d.observe(&down, "m", 80.0, 1000, 8);
        assert!(d.is_active(&down, 1000)); // -20/s
    }

    #[test]
    fn rate_respects_sample_cap() {
        let c = Condition::Rate {
            metric: "m".into(),
            window_ms: 1_000_000,
            threshold_per_sec: 1.0,
            direction: RateDirection::Increase,
        };
        let mut s = CondState::new(&c);
        for i in 0..100u64 {
            s.observe(&c, "m", i as f64, i * 1000, 4);
        }
        match &s {
            CondState::Rate { samples, .. } => assert_eq!(samples.len(), 4),
            _ => unreachable!("estado de taxa esperado"),
        }
    }

    #[test]
    fn absence_needs_first_event() {
        let c = Condition::Absence {
            metric: "hb".into(),
            max_silence_ms: 100,
        };
        let mut s = CondState::new(&c);
        assert!(!s.is_active(&c, 10_000));
        s.observe(&c, "hb", 1.0, 50, 8);
        assert!(!s.is_active(&c, 149));
        assert!(s.is_active(&c, 150));
        s.observe(&c, "hb", 1.0, 40, 8); // atrasado: não regride last_seen
        assert!(s.is_active(&c, 150));
    }

    #[test]
    fn composite_and_or_nested() {
        let and = Condition::Composite {
            op: BoolOp::And,
            children: vec![thr("a", 10.0, 5.0), thr("b", 10.0, 5.0)],
        };
        let mut s = CondState::new(&and);
        s.observe(&and, "a", 20.0, 1, 8);
        assert!(!s.is_active(&and, 1));
        s.observe(&and, "b", 20.0, 2, 8);
        assert!(s.is_active(&and, 2));

        let or = Condition::Composite {
            op: BoolOp::Or,
            children: vec![thr("a", 10.0, 5.0), and.clone()],
        };
        let mut o = CondState::new(&or);
        o.observe(&or, "b", 20.0, 1, 8);
        assert!(!o.is_active(&or, 1));
        o.observe(&or, "a", 20.0, 2, 8);
        assert!(o.is_active(&or, 2));
        assert!(or.uses_metric("b") && !or.uses_metric("zzz"));
    }

    #[test]
    fn validation_errors() {
        assert!(thr("m", 1.0, 2.0).validate().is_err());
        assert!(thr("", 2.0, 1.0).validate().is_err());
        assert!(thr("m", f64::NAN, 1.0).validate().is_err());
        assert!(thr("m", 2.0, 2.0).validate().is_ok());
        let rate = |w, t| Condition::Rate {
            metric: "m".into(),
            window_ms: w,
            threshold_per_sec: t,
            direction: RateDirection::Increase,
        };
        assert!(rate(0, 1.0).validate().is_err());
        assert!(rate(1, 0.0).validate().is_err());
        assert!(rate(1, 1.0).validate().is_ok());
        let abs = Condition::Absence {
            metric: "m".into(),
            max_silence_ms: 0,
        };
        assert!(abs.validate().is_err());
        let empty = Condition::Composite {
            op: BoolOp::Or,
            children: vec![],
        };
        assert!(empty.validate().is_err());
        let mut deep = thr("m", 2.0, 1.0);
        for _ in 0..=MAX_DEPTH {
            deep = Condition::Composite {
                op: BoolOp::And,
                children: vec![deep],
            };
        }
        assert!(deep.validate().is_err());
    }

    #[test]
    fn rule_validation_and_builders() {
        let r = Rule::new("r", thr("m", 2.0, 1.0))
            .with_for(5)
            .with_dedup(6)
            .with_suppress(7)
            .with_label("team", "sre")
            .with_escalation(10, 1)
            .with_escalation(20, 2);
        assert!(r.validate().is_ok());
        assert_eq!((r.for_ms, r.dedup_window_ms, r.suppress_ms), (5, 6, 7));
        assert!(Rule::new("", thr("m", 2.0, 1.0)).validate().is_err());
        let zero = Rule::new("r", thr("m", 2.0, 1.0)).with_escalation(1, 0);
        assert!(zero.validate().is_err());
        let flat = Rule::new("r", thr("m", 2.0, 1.0))
            .with_escalation(10, 1)
            .with_escalation(10, 2);
        assert!(flat.validate().is_err());
        let lvl = Rule::new("r", thr("m", 2.0, 1.0))
            .with_escalation(10, 2)
            .with_escalation(20, 2);
        assert!(lvl.validate().is_err());
    }
}
