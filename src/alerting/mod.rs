//! Motor de regras de alerta em streaming sobre eventos de métricas com chave.
//!
//! O tempo é sempre injetado (milissegundos em `u64`): o motor nunca lê o
//! relógio do sistema. Eventos avançam o tempo lógico implicitamente e
//! [`AlertEngine::advance`] o avança de forma explícita (watermark), o que
//! permite detectar ausência de eventos (dead-man) e cumprir durações `for`.
//!
//! Recursos:
//! - regras de limiar com histerese, taxa de variação em janela, ausência e
//!   composição `AND`/`OR`;
//! - ciclo de vida `Inactive -> Pending -> Firing -> resolvido`;
//! - deduplicação (por alerta) e supressão (por regra) de notificações;
//! - silêncios de manutenção por casadores de rótulos;
//! - escalonamento por tempo em `Firing`;
//! - estado limitado com política de despejo configurável.
//!
//! ```text
//! let mut eng = AlertEngine::new(EngineConfig::default())?;
//! eng.add_rule(Rule::new("cpu", Condition::Threshold {
//!     metric: "cpu".into(), fire_above: 80.0, resolve_below: 60.0,
//! }))?;
//! let notas = eng.observe(&MetricEvent::new("host-1", "cpu", 91.0, 1_000))?;
//! ```

mod engine;
mod error;
mod rule;
mod silence;

use std::collections::BTreeMap;

pub use engine::{
    AlertEngine, EngineConfig, EngineStats, EvictionPolicy, Notification, NotificationKind, Phase,
};
pub use error::{AlertError, Result};
pub use rule::{BoolOp, Condition, EscalationStep, RateDirection, Rule};
pub use silence::{MatchOp, Matcher, Silence};

/// Conjunto ordenado de rótulos (nome -> valor).
pub type Labels = BTreeMap<String, String>;

/// Evento de métrica associado a uma chave (por exemplo, um host).
#[derive(Debug, Clone, PartialEq, Default)]
pub struct MetricEvent {
    /// Chave do evento (entidade monitorada).
    pub key: String,
    /// Nome da métrica.
    pub metric: String,
    /// Valor observado (deve ser finito).
    pub value: f64,
    /// Instante do evento em milissegundos.
    pub ts: u64,
    /// Rótulos do evento.
    pub labels: Labels,
}

impl MetricEvent {
    /// Cria um evento sem rótulos.
    pub fn new(key: &str, metric: &str, value: f64, ts: u64) -> Self {
        Self {
            key: key.to_string(),
            metric: metric.to_string(),
            value,
            ts,
            labels: Labels::new(),
        }
    }

    /// Adiciona um rótulo ao evento (estilo builder).
    pub fn with_label(mut self, name: &str, value: &str) -> Self {
        self.labels.insert(name.to_string(), value.to_string());
        self
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn event_builder_sets_fields() {
        let e = MetricEvent::new("k", "m", 1.5, 7).with_label("env", "prod");
        assert_eq!(e.key, "k");
        assert_eq!(e.metric, "m");
        assert_eq!(e.ts, 7);
        assert_eq!(e.labels.get("env").map(String::as_str), Some("prod"));
        assert_eq!(MetricEvent::default().ts, 0);
    }
}
