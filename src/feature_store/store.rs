//! Feature store: ingestão fora de ordem, consulta *as-of*, visão online e histórico offline.
//!
//! Garantia central: [`FeatureStore::as_of`] nunca devolve um valor com
//! `event_time` maior que o instante consultado e respeita o TTL.

use super::error::{FsError, Result};
use super::types::{age, FeatureDef, Timestamp, Value};
use std::collections::BTreeMap;

/// Limites de memória e retenção do store.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoreConfig {
    /// Máximo de features registradas.
    pub max_features: usize,
    /// Máximo de entidades por feature.
    pub max_entities_per_feature: usize,
    /// Máximo de pontos de histórico por (feature, entidade).
    pub max_history_per_entity: usize,
    /// Retenção do histórico em ms, relativa ao maior `event_time` da entidade.
    pub retention_ms: Option<u64>,
}

impl Default for StoreConfig {
    fn default() -> Self {
        Self {
            max_features: 1024,
            max_entities_per_feature: 100_000,
            max_history_per_entity: 1024,
            retention_ms: None,
        }
    }
}

/// Resultado de uma ingestão.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IngestOutcome {
    /// Valor guardado no histórico.
    Stored,
    /// Valor mais antigo que a retenção: descartado.
    DroppedByRetention,
    /// Valor guardado e logo removido por exceder o limite de histórico.
    EvictedByCap,
}

#[derive(Debug, Clone, Default, PartialEq)]
struct EntityData {
    history: BTreeMap<Timestamp, Value>,
    latest: Option<(Timestamp, Value)>,
}

/// Feature store em memória, determinístico e com memória limitada.
#[derive(Debug, Clone, Default)]
pub struct FeatureStore {
    config: StoreConfig,
    defs: BTreeMap<String, FeatureDef>,
    data: BTreeMap<String, BTreeMap<String, EntityData>>,
}

impl FeatureStore {
    /// Cria um store validando a configuração.
    pub fn new(config: StoreConfig) -> Result<Self> {
        if config.max_features == 0
            || config.max_entities_per_feature == 0
            || config.max_history_per_entity == 0
            || config.retention_ms == Some(0)
        {
            return Err(FsError::InvalidConfig("limites devem ser > 0".into()));
        }
        Ok(Self {
            config,
            ..Self::default()
        })
    }

    /// Configuração atual.
    pub fn config(&self) -> &StoreConfig {
        &self.config
    }

    /// Registra uma nova feature.
    pub fn register(&mut self, def: FeatureDef) -> Result<()> {
        def.validate()?;
        if self.defs.contains_key(&def.name) {
            return Err(FsError::DuplicateFeature(def.name));
        }
        if self.defs.len() >= self.config.max_features {
            return Err(FsError::CapacityExceeded("max_features".into()));
        }
        self.defs.insert(def.name.clone(), def);
        Ok(())
    }

    /// Atualiza uma definição para versão maior. Se o tipo mudar, os dados antigos são descartados.
    pub fn upgrade(&mut self, def: FeatureDef) -> Result<()> {
        def.validate()?;
        let cur = self
            .defs
            .get(&def.name)
            .ok_or_else(|| FsError::UnknownFeature(def.name.clone()))?;
        if def.version <= cur.version {
            return Err(FsError::StaleVersion {
                feature: def.name,
                current: cur.version,
                new: def.version,
            });
        }
        if def.entity_key != cur.entity_key {
            return Err(FsError::InvalidDefinition("entity_key imutável".into()));
        }
        if def.value_type != cur.value_type {
            self.data.remove(&def.name);
        }
        self.defs.insert(def.name.clone(), def);
        Ok(())
    }

    /// Definição de uma feature.
    pub fn definition(&self, name: &str) -> Option<&FeatureDef> {
        self.defs.get(name)
    }

    /// Nomes das features registradas, em ordem.
    pub fn feature_names(&self) -> Vec<String> {
        self.defs.keys().cloned().collect()
    }

    fn def_of(&self, name: &str) -> Result<&FeatureDef> {
        self.defs
            .get(name)
            .ok_or_else(|| FsError::UnknownFeature(name.to_string()))
    }

    /// Ingere um valor com `event_time` arbitrário (fora de ordem é permitido).
    ///
    /// Mesmo `event_time` na mesma entidade: a última escrita vence.
    pub fn ingest(
        &mut self,
        feature: &str,
        entity: &str,
        ts: Timestamp,
        value: Value,
    ) -> Result<IngestOutcome> {
        let def = self.def_of(feature)?;
        if value.value_type() != def.value_type {
            return Err(FsError::TypeMismatch {
                feature: feature.to_string(),
                expected: def.value_type,
                got: value.value_type(),
            });
        }
        if matches!(&value, Value::Float(f) if !f.is_finite()) {
            return Err(FsError::NonFiniteValue(feature.to_string()));
        }
        let cfg = &self.config;
        let fd = self.data.entry(feature.to_string()).or_default();
        if !fd.contains_key(entity) && fd.len() >= cfg.max_entities_per_feature {
            return Err(FsError::CapacityExceeded("max_entities_per_feature".into()));
        }
        let ed = fd.entry(entity.to_string()).or_default();
        let max_ts = ed.latest.as_ref().map_or(ts, |(l, _)| (*l).max(ts));
        let cutoff = cfg.retention_ms.map(|r| age(max_ts, 0) - i128::from(r));
        if matches!(cutoff, Some(c) if i128::from(ts) < c) {
            return Ok(IngestOutcome::DroppedByRetention);
        }
        ed.history.insert(ts, value.clone());
        if ed.latest.as_ref().is_none_or(|(l, _)| ts >= *l) {
            ed.latest = Some((ts, value));
        }
        if let Some(c) = cutoff {
            while let Some(k) = ed.history.keys().next().copied() {
                if i128::from(k) < c {
                    ed.history.remove(&k);
                } else {
                    break;
                }
            }
        }
        while ed.history.len() > cfg.max_history_per_entity {
            match ed.history.keys().next().copied() {
                Some(k) => ed.history.remove(&k),
                None => break,
            };
        }
        if ed.history.contains_key(&ts) {
            Ok(IngestOutcome::Stored)
        } else {
            Ok(IngestOutcome::EvictedByCap)
        }
    }

    /// Consulta *point-in-time*: último valor com `event_time <= t`, respeitando o TTL.
    ///
    /// Valores já removidos por retenção/limite não são recuperáveis.
    pub fn as_of(
        &self,
        feature: &str,
        entity: &str,
        t: Timestamp,
    ) -> Result<Option<(Timestamp, &Value)>> {
        let def = self.def_of(feature)?;
        let Some(ed) = self.data.get(feature).and_then(|f| f.get(entity)) else {
            return Ok(None);
        };
        let Some((ts, v)) = ed.history.range(..=t).next_back() else {
            return Ok(None);
        };
        if matches!(def.ttl_ms, Some(ttl) if age(t, *ts) > i128::from(ttl)) {
            return Ok(None);
        }
        Ok(Some((*ts, v)))
    }

    /// Visão online: último valor (maior `event_time`) da entidade.
    ///
    /// O TTL é avaliado contra `now`; valores datados após `now` (relógio adiantado)
    /// são devolvidos normalmente. Independe de despejos do histórico.
    pub fn online(
        &self,
        feature: &str,
        entity: &str,
        now: Timestamp,
    ) -> Result<Option<(Timestamp, &Value)>> {
        let def = self.def_of(feature)?;
        let Some((ts, v)) = self
            .data
            .get(feature)
            .and_then(|f| f.get(entity))
            .and_then(|e| e.latest.as_ref())
        else {
            return Ok(None);
        };
        if matches!(def.ttl_ms, Some(ttl) if age(now, *ts) > i128::from(ttl)) {
            return Ok(None);
        }
        Ok(Some((*ts, v)))
    }

    /// Histórico offline no intervalo fechado `[from, to]`, em ordem de tempo.
    pub fn history(
        &self,
        feature: &str,
        entity: &str,
        from: Timestamp,
        to: Timestamp,
    ) -> Result<Vec<(Timestamp, Value)>> {
        self.def_of(feature)?;
        if from > to {
            return Ok(Vec::new());
        }
        Ok(self
            .data
            .get(feature)
            .and_then(|f| f.get(entity))
            .map(|e| {
                e.history
                    .range(from..=to)
                    .map(|(k, v)| (*k, v.clone()))
                    .collect()
            })
            .unwrap_or_default())
    }

    /// Número de entidades com dados para a feature.
    pub fn entity_count(&self, feature: &str) -> usize {
        self.data.get(feature).map_or(0, BTreeMap::len)
    }

    /// Tamanho do histórico retido de uma entidade.
    pub fn history_len(&self, feature: &str, entity: &str) -> usize {
        self.data
            .get(feature)
            .and_then(|f| f.get(entity))
            .map_or(0, |e| e.history.len())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::feature_store::types::ValueType;

    fn store() -> FeatureStore {
        let mut s = FeatureStore::default();
        s.register(FeatureDef::new("score", "user", ValueType::Float).with_ttl_ms(100))
            .unwrap();
        s
    }

    #[test]
    fn as_of_never_returns_future() {
        let mut s = store();
        s.ingest("score", "u", 50, Value::Float(5.0)).unwrap();
        s.ingest("score", "u", 10, Value::Float(1.0)).unwrap();
        s.ingest("score", "u", 90, Value::Float(9.0)).unwrap();
        assert_eq!(s.as_of("score", "u", 9).unwrap(), None);
        assert_eq!(s.as_of("score", "u", 10).unwrap().unwrap().0, 10);
        assert_eq!(s.as_of("score", "u", 89).unwrap().unwrap().0, 50);
        assert_eq!(s.as_of("score", "u", 1000).unwrap(), None);
    }

    #[test]
    fn ttl_boundary_inclusive() {
        let mut s = store();
        s.ingest("score", "u", 0, Value::Float(1.0)).unwrap();
        assert!(s.as_of("score", "u", 100).unwrap().is_some());
        assert!(s.as_of("score", "u", 101).unwrap().is_none());
        assert!(s.online("score", "u", 100).unwrap().is_some());
        assert!(s.online("score", "u", 101).unwrap().is_none());
        assert!(s.online("score", "u", -5).unwrap().is_some());
    }

    #[test]
    fn same_timestamp_last_write_wins() {
        let mut s = store();
        s.ingest("score", "u", 5, Value::Float(1.0)).unwrap();
        s.ingest("score", "u", 5, Value::Float(2.0)).unwrap();
        assert_eq!(
            s.as_of("score", "u", 5).unwrap().unwrap().1,
            &Value::Float(2.0)
        );
        assert_eq!(
            s.online("score", "u", 5).unwrap().unwrap().1,
            &Value::Float(2.0)
        );
        assert_eq!(s.history_len("score", "u"), 1);
    }

    #[test]
    fn online_is_max_event_time() {
        let mut s = store();
        s.ingest("score", "u", 30, Value::Float(3.0)).unwrap();
        s.ingest("score", "u", 20, Value::Float(2.0)).unwrap();
        assert_eq!(s.online("score", "u", 40).unwrap().unwrap().0, 30);
        assert_eq!(s.online("score", "x", 40).unwrap(), None);
    }

    #[test]
    fn type_and_finite_errors() {
        let mut s = store();
        assert!(matches!(
            s.ingest("score", "u", 1, Value::Int(1)),
            Err(FsError::TypeMismatch { .. })
        ));
        assert!(matches!(
            s.ingest("score", "u", 1, Value::Float(f64::NAN)),
            Err(FsError::NonFiniteValue(_))
        ));
        assert!(matches!(
            s.ingest("nope", "u", 1, Value::Int(1)),
            Err(FsError::UnknownFeature(_))
        ));
        assert!(s.as_of("nope", "u", 1).is_err());
        assert!(s.history("nope", "u", 0, 1).is_err());
    }

    #[test]
    fn history_cap_evicts_oldest_keeps_online() {
        let mut s = FeatureStore::new(StoreConfig {
            max_history_per_entity: 3,
            ..StoreConfig::default()
        })
        .unwrap();
        s.register(FeatureDef::new("f", "u", ValueType::Int))
            .unwrap();
        for t in 1..=5 {
            assert_eq!(
                s.ingest("f", "e", t, Value::Int(t)).unwrap(),
                IngestOutcome::Stored
            );
        }
        assert_eq!(s.history_len("f", "e"), 3);
        assert_eq!(s.as_of("f", "e", 2).unwrap(), None);
        assert_eq!(
            s.ingest("f", "e", 0, Value::Int(0)).unwrap(),
            IngestOutcome::EvictedByCap
        );
        assert_eq!(s.online("f", "e", 10).unwrap().unwrap().0, 5);
        let h = s.history("f", "e", 0, 10).unwrap();
        assert_eq!(h.iter().map(|x| x.0).collect::<Vec<_>>(), vec![3, 4, 5]);
    }

    #[test]
    fn retention_drops_old() {
        let mut s = FeatureStore::new(StoreConfig {
            retention_ms: Some(10),
            ..StoreConfig::default()
        })
        .unwrap();
        s.register(FeatureDef::new("f", "u", ValueType::Int))
            .unwrap();
        s.ingest("f", "e", 100, Value::Int(1)).unwrap();
        s.ingest("f", "e", 95, Value::Int(2)).unwrap();
        assert_eq!(
            s.ingest("f", "e", 89, Value::Int(3)).unwrap(),
            IngestOutcome::DroppedByRetention
        );
        s.ingest("f", "e", 120, Value::Int(4)).unwrap();
        let h = s.history("f", "e", i64::MIN, i64::MAX).unwrap();
        assert_eq!(h.iter().map(|x| x.0).collect::<Vec<_>>(), vec![120]);
    }

    #[test]
    fn entity_and_feature_caps() {
        let mut s = FeatureStore::new(StoreConfig {
            max_features: 1,
            max_entities_per_feature: 2,
            ..StoreConfig::default()
        })
        .unwrap();
        s.register(FeatureDef::new("f", "u", ValueType::Bool))
            .unwrap();
        assert!(matches!(
            s.register(FeatureDef::new("g", "u", ValueType::Bool)),
            Err(FsError::CapacityExceeded(_))
        ));
        s.ingest("f", "a", 1, Value::Bool(true)).unwrap();
        s.ingest("f", "b", 1, Value::Bool(true)).unwrap();
        s.ingest("f", "a", 2, Value::Bool(false)).unwrap();
        assert!(s.ingest("f", "c", 1, Value::Bool(true)).is_err());
        assert_eq!(s.entity_count("f"), 2);
    }

    #[test]
    fn register_upgrade_rules() {
        let mut s = store();
        assert!(matches!(
            s.register(FeatureDef::new("score", "user", ValueType::Int)),
            Err(FsError::DuplicateFeature(_))
        ));
        s.ingest("score", "u", 1, Value::Float(1.0)).unwrap();
        let same = FeatureDef::new("score", "user", ValueType::Float).with_version(1);
        assert!(matches!(s.upgrade(same), Err(FsError::StaleVersion { .. })));
        let bad_key = FeatureDef::new("score", "item", ValueType::Float).with_version(2);
        assert!(s.upgrade(bad_key).is_err());
        let v2 = FeatureDef::new("score", "user", ValueType::Float).with_version(2);
        s.upgrade(v2).unwrap();
        assert_eq!(s.entity_count("score"), 1);
        let v3 = FeatureDef::new("score", "user", ValueType::Int).with_version(3);
        s.upgrade(v3).unwrap();
        assert_eq!(s.entity_count("score"), 0);
        assert_eq!(s.definition("score").unwrap().version, 3);
        let unknown = FeatureDef::new("zz", "u", ValueType::Int).with_version(2);
        assert!(s.upgrade(unknown).is_err());
        assert_eq!(s.feature_names(), vec!["score".to_string()]);
    }

    #[test]
    fn invalid_config_rejected() {
        let bad = StoreConfig {
            max_history_per_entity: 0,
            ..StoreConfig::default()
        };
        assert!(FeatureStore::new(bad).is_err());
        let bad = StoreConfig {
            retention_ms: Some(0),
            ..StoreConfig::default()
        };
        assert!(FeatureStore::new(bad).is_err());
    }

    #[test]
    fn extreme_timestamps_do_not_overflow() {
        let mut s = store();
        s.ingest("score", "u", i64::MIN, Value::Float(1.0)).unwrap();
        assert!(s.as_of("score", "u", i64::MAX).unwrap().is_none());
        s.ingest("score", "u", i64::MAX, Value::Float(2.0)).unwrap();
        assert!(s.as_of("score", "u", i64::MAX).unwrap().is_some());
        assert!(s.history("score", "u", 5, 1).unwrap().is_empty());
    }
}
