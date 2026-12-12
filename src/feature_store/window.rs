//! Agregações de streaming (count/sum/avg) em janelas deslizantes por entidade.
//!
//! A janela de uma consulta em `t` é o intervalo semiaberto `(t - window_ms, t]`:
//! eventos com `event_time > t` jamais entram, o que torna a consulta *point-in-time*.
//! Eventos fora de ordem são aceitos até `lateness_ms` além da janela.

use super::error::{FsError, Result};
use super::types::{age, check_name, Timestamp, Value};
use std::collections::BTreeMap;
use std::ops::Bound;

/// Tipo de agregação.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum AggKind {
    /// Quantidade de eventos (resultado `Value::Int`).
    #[default]
    Count,
    /// Soma dos valores (`Value::Float`).
    Sum,
    /// Média dos valores (`Value::Float`); `None` em janela vazia.
    Avg,
}

/// Configuração de um agregador.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct AggConfig {
    /// Nome da feature agregada.
    pub name: String,
    /// Tipo de entidade pelo qual se agrega.
    pub entity_key: String,
    /// Agregação.
    pub kind: AggKind,
    /// Largura da janela em ms (> 0).
    pub window_ms: u64,
    /// Tolerância extra a eventos atrasados, em ms.
    pub lateness_ms: u64,
    /// Máximo de eventos retidos por entidade (> 0).
    pub max_events_per_entity: usize,
    /// Máximo de entidades (> 0).
    pub max_entities: usize,
}

impl AggConfig {
    /// Cria uma configuração com limites padrão (4096 eventos, 100 000 entidades, sem lateness extra).
    pub fn new(name: &str, entity_key: &str, kind: AggKind, window_ms: u64) -> Self {
        Self {
            name: name.to_string(),
            entity_key: entity_key.to_string(),
            kind,
            window_ms,
            lateness_ms: 0,
            max_events_per_entity: 4096,
            max_entities: 100_000,
        }
    }

    /// Define a tolerância a atrasos.
    pub fn with_lateness_ms(mut self, lateness_ms: u64) -> Self {
        self.lateness_ms = lateness_ms;
        self
    }

    /// Define os limites de memória.
    pub fn with_caps(mut self, max_events_per_entity: usize, max_entities: usize) -> Self {
        self.max_events_per_entity = max_events_per_entity;
        self.max_entities = max_entities;
        self
    }

    /// Valida a configuração.
    pub fn validate(&self) -> Result<()> {
        check_name("nome", &self.name)?;
        check_name("entity_key", &self.entity_key)?;
        if self.window_ms == 0 || self.max_events_per_entity == 0 || self.max_entities == 0 {
            return Err(FsError::InvalidConfig(
                "window_ms e limites devem ser > 0".into(),
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Default, PartialEq)]
struct EntityWindow {
    events: BTreeMap<(Timestamp, u64), f64>,
    max_ts: Timestamp,
}

/// Agregador de janela deslizante com memória limitada.
#[derive(Debug, Clone, Default)]
pub struct StreamAggregator {
    cfg: AggConfig,
    entities: BTreeMap<String, EntityWindow>,
    seq: u64,
}

impl StreamAggregator {
    /// Cria um agregador validando a configuração.
    pub fn new(cfg: AggConfig) -> Result<Self> {
        cfg.validate()?;
        Ok(Self {
            cfg,
            entities: BTreeMap::new(),
            seq: 0,
        })
    }

    /// Configuração.
    pub fn config(&self) -> &AggConfig {
        &self.cfg
    }

    /// Número de entidades rastreadas.
    pub fn entity_count(&self) -> usize {
        self.entities.len()
    }

    /// Número de eventos retidos para a entidade.
    pub fn event_count(&self, entity: &str) -> usize {
        self.entities.get(entity).map_or(0, |e| e.events.len())
    }

    /// Adiciona um evento. Retorna `false` se for atrasado demais e foi descartado.
    pub fn push(&mut self, entity: &str, ts: Timestamp, x: f64) -> Result<bool> {
        if !x.is_finite() {
            return Err(FsError::NonFiniteValue(self.cfg.name.clone()));
        }
        if !self.entities.contains_key(entity) && self.entities.len() >= self.cfg.max_entities {
            return Err(FsError::CapacityExceeded("max_entities".into()));
        }
        let keep = i128::from(self.cfg.window_ms) + i128::from(self.cfg.lateness_ms);
        let max_events = self.cfg.max_events_per_entity;
        let first = !self.entities.contains_key(entity);
        let ew = self.entities.entry(entity.to_string()).or_default();
        let max_ts = if first { ts } else { ew.max_ts.max(ts) };
        if age(max_ts, ts) >= keep {
            return Ok(false);
        }
        self.seq = self.seq.saturating_add(1);
        ew.events.insert((ts, self.seq), x);
        ew.max_ts = max_ts;
        while let Some(k) = ew.events.keys().next().copied() {
            if age(max_ts, k.0) >= keep || ew.events.len() > max_events {
                ew.events.remove(&k);
            } else {
                break;
            }
        }
        Ok(true)
    }

    /// Valor da agregação em `t`, considerando só eventos em `(t - window_ms, t]`.
    ///
    /// Entidade desconhecida ou `Avg` de janela vazia (ou resultado não finito) → `None`.
    pub fn query(&self, entity: &str, t: Timestamp) -> Option<Value> {
        let ew = self.entities.get(entity)?;
        let window = i128::from(self.cfg.window_ms);
        let mut n: i64 = 0;
        let mut sum = 0.0_f64;
        for (&(ts, _), &x) in ew
            .events
            .range((Bound::Unbounded, Bound::Included((t, u64::MAX))))
            .rev()
        {
            if age(t, ts) >= window {
                break;
            }
            n = n.saturating_add(1);
            sum += x;
        }
        match self.cfg.kind {
            AggKind::Count => Some(Value::Int(n)),
            AggKind::Sum => sum.is_finite().then_some(Value::Float(sum)),
            AggKind::Avg => {
                if n == 0 {
                    return None;
                }
                let avg = sum / n as f64;
                avg.is_finite().then_some(Value::Float(avg))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn agg(kind: AggKind) -> StreamAggregator {
        StreamAggregator::new(AggConfig::new("a", "user", kind, 10).with_lateness_ms(5)).unwrap()
    }

    #[test]
    fn window_is_half_open() {
        let mut a = agg(AggKind::Count);
        a.push("u", 0, 1.0).unwrap();
        a.push("u", 5, 1.0).unwrap();
        a.push("u", 10, 1.0).unwrap();
        // (0, 10] -> 5 e 10
        assert_eq!(a.query("u", 10), Some(Value::Int(2)));
        // (-10, 0] -> só o 0
        assert_eq!(a.query("u", 0), Some(Value::Int(1)));
        assert_eq!(a.query("u", 9), Some(Value::Int(2)));
    }

    #[test]
    fn future_events_excluded() {
        let mut a = agg(AggKind::Sum);
        a.push("u", 100, 7.0).unwrap();
        a.push("u", 105, 3.0).unwrap();
        assert_eq!(a.query("u", 99), Some(Value::Float(0.0)));
        assert_eq!(a.query("u", 100), Some(Value::Float(7.0)));
        assert_eq!(a.query("u", 105), Some(Value::Float(10.0)));
    }

    #[test]
    fn out_of_order_matches_in_order() {
        let ev = [(3, 1.0), (1, 2.0), (2, 4.0), (6, 8.0), (4, 16.0)];
        let mut a = agg(AggKind::Sum);
        for (t, x) in ev {
            a.push("u", t, x).unwrap();
        }
        assert_eq!(a.query("u", 6), Some(Value::Float(31.0)));
        assert_eq!(a.query("u", 3), Some(Value::Float(7.0)));
    }

    #[test]
    fn avg_and_empty() {
        let mut a = agg(AggKind::Avg);
        assert_eq!(a.query("u", 0), None);
        a.push("u", 1, 2.0).unwrap();
        a.push("u", 2, 4.0).unwrap();
        assert_eq!(a.query("u", 2), Some(Value::Float(3.0)));
        assert_eq!(a.query("u", 50), None);
    }

    #[test]
    fn too_late_dropped_and_pruned() {
        let mut a = agg(AggKind::Count);
        a.push("u", 100, 1.0).unwrap();
        // keep = 15: age(100, 85) = 15 -> descartado
        assert!(!a.push("u", 85, 1.0).unwrap());
        assert!(a.push("u", 86, 1.0).unwrap());
        a.push("u", 200, 1.0).unwrap();
        assert_eq!(a.event_count("u"), 1);
    }

    #[test]
    fn caps_and_errors() {
        let mut a =
            StreamAggregator::new(AggConfig::new("a", "u", AggKind::Count, 1000).with_caps(2, 1))
                .unwrap();
        a.push("x", 1, 1.0).unwrap();
        a.push("x", 2, 1.0).unwrap();
        a.push("x", 3, 1.0).unwrap();
        assert_eq!(a.event_count("x"), 2);
        assert!(matches!(
            a.push("y", 1, 1.0),
            Err(FsError::CapacityExceeded(_))
        ));
        assert!(matches!(
            a.push("x", 1, f64::INFINITY),
            Err(FsError::NonFiniteValue(_))
        ));
        assert_eq!(a.entity_count(), 1);
        assert_eq!(a.query("zz", 1), None);
    }

    #[test]
    fn invalid_config() {
        assert!(StreamAggregator::new(AggConfig::new("a", "u", AggKind::Sum, 0)).is_err());
        assert!(
            StreamAggregator::new(AggConfig::new("a", "u", AggKind::Sum, 1).with_caps(0, 1))
                .is_err()
        );
        assert!(StreamAggregator::new(AggConfig::new("", "u", AggKind::Sum, 1)).is_err());
    }

    #[test]
    fn same_timestamp_events_both_counted() {
        let mut a = agg(AggKind::Count);
        a.push("u", 5, 1.0).unwrap();
        a.push("u", 5, 1.0).unwrap();
        assert_eq!(a.query("u", 5), Some(Value::Int(2)));
    }

    #[test]
    fn overflowing_sum_is_none() {
        let mut a = agg(AggKind::Sum);
        a.push("u", 1, f64::MAX).unwrap();
        a.push("u", 2, f64::MAX).unwrap();
        assert_eq!(a.query("u", 2), None);
    }
}
