//! Geração de conjuntos de treino juntando eventos de rótulo a features sem vazamento.
//!
//! Para cada rótulo em `label_time`, cada feature é buscada *as-of*
//! `label_time - embargo_ms`; assim nenhum valor posterior ao rótulo entra na linha.

use super::error::{FsError, Result};
use super::store::FeatureStore;
use super::types::{age, Timestamp, Value};
use super::window::StreamAggregator;
use std::collections::BTreeMap;

/// Evento de rótulo: o desfecho observado em `event_time` para um conjunto de entidades.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct LabelEvent {
    /// Identificadores por tipo de entidade (`entity_key` -> id).
    pub entities: BTreeMap<String, String>,
    /// Instante do rótulo.
    pub event_time: Timestamp,
    /// Valor do rótulo.
    pub label: f64,
}

impl LabelEvent {
    /// Cria um rótulo para uma entidade.
    pub fn new(entity_key: &str, id: &str, event_time: Timestamp, label: f64) -> Self {
        let mut entities = BTreeMap::new();
        entities.insert(entity_key.to_string(), id.to_string());
        Self {
            entities,
            event_time,
            label,
        }
    }

    /// Acrescenta outra chave de entidade.
    pub fn with_key(mut self, entity_key: &str, id: &str) -> Self {
        self.entities.insert(entity_key.to_string(), id.to_string());
        self
    }
}

/// Especificação do conjunto de treino.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TrainingSpec {
    /// Features do store (colunas, nesta ordem).
    pub features: Vec<String>,
    /// Nomes de agregadores (colunas após as features).
    pub aggregates: Vec<String>,
    /// Folga em ms: busca-se em `label_time - embargo_ms`.
    pub embargo_ms: u64,
    /// Máximo de linhas.
    pub max_rows: usize,
}

impl Default for TrainingSpec {
    fn default() -> Self {
        Self {
            features: Vec::new(),
            aggregates: Vec::new(),
            embargo_ms: 0,
            max_rows: 1_000_000,
        }
    }
}

/// Célula de feature em uma linha de treino.
#[derive(Debug, Clone, PartialEq)]
pub struct FeatureCell {
    /// `event_time` do valor usado (`None` para agregações).
    pub event_time: Option<Timestamp>,
    /// Valor.
    pub value: Value,
}

/// Linha do conjunto de treino.
#[derive(Debug, Clone, PartialEq)]
pub struct TrainingRow {
    /// Entidades do rótulo.
    pub entities: BTreeMap<String, String>,
    /// Instante do rótulo.
    pub label_time: Timestamp,
    /// Rótulo.
    pub label: f64,
    /// Uma célula por coluna (`None` = ausente/expirada).
    pub cells: Vec<Option<FeatureCell>>,
}

/// Conjunto de treino gerado.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct TrainingSet {
    /// Nomes das colunas (features e depois agregados).
    pub columns: Vec<String>,
    /// Embargo usado.
    pub embargo_ms: u64,
    /// Linhas, na ordem dos rótulos.
    pub rows: Vec<TrainingRow>,
}

impl TrainingSet {
    /// Confere que nenhuma célula usa `event_time > label_time - embargo_ms`.
    pub fn verify_no_leakage(&self) -> Result<()> {
        for (i, row) in self.rows.iter().enumerate() {
            let limit = age(row.label_time, 0) - i128::from(self.embargo_ms);
            for (c, cell) in row.cells.iter().enumerate() {
                if let Some(FeatureCell {
                    event_time: Some(ts),
                    ..
                }) = cell
                {
                    if i128::from(*ts) > limit {
                        return Err(FsError::LeakageDetected(format!(
                            "linha {i}, coluna {c}: event_time {ts} > {limit}"
                        )));
                    }
                }
            }
        }
        Ok(())
    }
}

/// Monta o conjunto de treino com junção *point-in-time*.
///
/// Agregadores são consultados em `label_time - embargo_ms`, com janela `(q - w, q]`.
pub fn build_training_set(
    store: &FeatureStore,
    aggs: &[StreamAggregator],
    labels: &[LabelEvent],
    spec: &TrainingSpec,
) -> Result<TrainingSet> {
    if labels.len() > spec.max_rows {
        return Err(FsError::CapacityExceeded("max_rows".into()));
    }
    let mut defs = Vec::with_capacity(spec.features.len());
    for name in &spec.features {
        let d = store
            .definition(name)
            .ok_or_else(|| FsError::UnknownFeature(name.clone()))?;
        defs.push(d);
    }
    let mut agg_refs = Vec::with_capacity(spec.aggregates.len());
    for name in &spec.aggregates {
        let a = aggs
            .iter()
            .find(|a| &a.config().name == name)
            .ok_or_else(|| FsError::UnknownFeature(name.clone()))?;
        agg_refs.push(a);
    }
    let embargo = i64::try_from(spec.embargo_ms).unwrap_or(i64::MAX);
    let mut rows = Vec::with_capacity(labels.len());
    for label in labels {
        let q = label.event_time.saturating_sub(embargo);
        let mut cells = Vec::with_capacity(defs.len() + agg_refs.len());
        for d in &defs {
            let id =
                label
                    .entities
                    .get(&d.entity_key)
                    .ok_or_else(|| FsError::MissingEntityKey {
                        feature: d.name.clone(),
                        key: d.entity_key.clone(),
                    })?;
            cells.push(store.as_of(&d.name, id, q)?.map(|(ts, v)| FeatureCell {
                event_time: Some(ts),
                value: v.clone(),
            }));
        }
        for a in &agg_refs {
            let cfg = a.config();
            let id =
                label
                    .entities
                    .get(&cfg.entity_key)
                    .ok_or_else(|| FsError::MissingEntityKey {
                        feature: cfg.name.clone(),
                        key: cfg.entity_key.clone(),
                    })?;
            cells.push(a.query(id, q).map(|value| FeatureCell {
                event_time: None,
                value,
            }));
        }
        rows.push(TrainingRow {
            entities: label.entities.clone(),
            label_time: label.event_time,
            label: label.label,
            cells,
        });
    }
    let columns = spec
        .features
        .iter()
        .chain(spec.aggregates.iter())
        .cloned()
        .collect();
    Ok(TrainingSet {
        columns,
        embargo_ms: spec.embargo_ms,
        rows,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::feature_store::types::{FeatureDef, ValueType};
    use crate::feature_store::window::{AggConfig, AggKind};

    fn setup() -> (FeatureStore, Vec<StreamAggregator>) {
        let mut s = FeatureStore::default();
        s.register(FeatureDef::new("age", "user", ValueType::Int))
            .unwrap();
        s.register(FeatureDef::new("price", "item", ValueType::Float).with_ttl_ms(50))
            .unwrap();
        s.ingest("age", "u1", 10, Value::Int(30)).unwrap();
        s.ingest("age", "u1", 100, Value::Int(31)).unwrap();
        s.ingest("price", "i1", 90, Value::Float(2.5)).unwrap();
        let mut a = StreamAggregator::new(
            AggConfig::new("clicks", "user", AggKind::Count, 50).with_lateness_ms(100),
        )
        .unwrap();
        for t in [60, 70, 80, 120] {
            a.push("u1", t, 1.0).unwrap();
        }
        (s, vec![a])
    }

    fn spec() -> TrainingSpec {
        TrainingSpec {
            features: vec!["age".into(), "price".into()],
            aggregates: vec!["clicks".into()],
            ..TrainingSpec::default()
        }
    }

    #[test]
    fn joins_as_of_label_time() {
        let (s, a) = setup();
        let l = LabelEvent::new("user", "u1", 95, 1.0).with_key("item", "i1");
        let ts = build_training_set(&s, &a, &[l], &spec()).unwrap();
        assert_eq!(ts.columns, vec!["age", "price", "clicks"]);
        let c = &ts.rows[0].cells;
        assert_eq!(c[0].as_ref().unwrap().value, Value::Int(30));
        assert_eq!(c[1].as_ref().unwrap().value, Value::Float(2.5));
        // janela (45, 95] -> 60, 70, 80
        assert_eq!(c[2].as_ref().unwrap().value, Value::Int(3));
        ts.verify_no_leakage().unwrap();
    }

    #[test]
    fn ttl_and_embargo() {
        let (s, a) = setup();
        let l = LabelEvent::new("user", "u1", 100, 0.0).with_key("item", "i1");
        let mut sp = spec();
        sp.embargo_ms = 10;
        let ts = build_training_set(&s, &a, &[l], &sp).unwrap();
        // q = 90: age=30 (valor de 100 é futuro), price de 90 ainda vale
        assert_eq!(ts.rows[0].cells[0].as_ref().unwrap().value, Value::Int(30));
        assert!(ts.rows[0].cells[1].is_some());
        let late = LabelEvent::new("user", "u1", 141, 0.0).with_key("item", "i1");
        let ts = build_training_set(&s, &a, &[late], &spec()).unwrap();
        assert!(ts.rows[0].cells[1].is_none());
        ts.verify_no_leakage().unwrap();
    }

    #[test]
    fn errors() {
        let (s, a) = setup();
        let only_user = LabelEvent::new("user", "u1", 95, 1.0);
        assert!(matches!(
            build_training_set(&s, &a, &[only_user], &spec()),
            Err(FsError::MissingEntityKey { .. })
        ));
        let mut sp = spec();
        sp.features.push("nope".into());
        assert!(build_training_set(&s, &a, &[], &sp).is_err());
        let mut sp = spec();
        sp.aggregates.push("nope".into());
        assert!(build_training_set(&s, &a, &[], &sp).is_err());
        let mut sp = spec();
        sp.max_rows = 0;
        let l = LabelEvent::new("user", "u1", 1, 0.0);
        assert!(matches!(
            build_training_set(&s, &a, &[l], &sp),
            Err(FsError::CapacityExceeded(_))
        ));
    }

    #[test]
    fn verify_detects_tampering() {
        let (s, a) = setup();
        let l = LabelEvent::new("user", "u1", 95, 1.0).with_key("item", "i1");
        let mut ts = build_training_set(&s, &a, &[l], &spec()).unwrap();
        ts.rows[0].cells[0].as_mut().unwrap().event_time = Some(96);
        assert!(matches!(
            ts.verify_no_leakage(),
            Err(FsError::LeakageDetected(_))
        ));
    }

    #[test]
    fn empty_labels_give_empty_set() {
        let (s, a) = setup();
        let ts = build_training_set(&s, &a, &[], &spec()).unwrap();
        assert!(ts.rows.is_empty());
        assert_eq!(ts.columns.len(), 3);
    }
}
