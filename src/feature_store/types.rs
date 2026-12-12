//! Tipos básicos: valores, tipos de valor e definições de features.

use super::error::{FsError, Result};

/// Instante em milissegundos (época arbitrária, injetada pelo chamador).
pub type Timestamp = i64;

/// Diferença `t - ts` sem risco de overflow.
pub(crate) fn age(t: Timestamp, ts: Timestamp) -> i128 {
    i128::from(t) - i128::from(ts)
}

/// Tipo de valor de uma feature.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ValueType {
    /// Inteiro de 64 bits.
    Int,
    /// Ponto flutuante finito.
    #[default]
    Float,
    /// Booleano.
    Bool,
    /// Texto.
    Text,
}

/// Valor de uma feature.
#[derive(Debug, Clone, PartialEq)]
pub enum Value {
    /// Inteiro.
    Int(i64),
    /// Ponto flutuante.
    Float(f64),
    /// Booleano.
    Bool(bool),
    /// Texto.
    Text(String),
}

impl Value {
    /// Tipo do valor.
    pub fn value_type(&self) -> ValueType {
        match self {
            Value::Int(_) => ValueType::Int,
            Value::Float(_) => ValueType::Float,
            Value::Bool(_) => ValueType::Bool,
            Value::Text(_) => ValueType::Text,
        }
    }

    /// Conversão numérica (`Bool` vira 0/1; `Text` não converte).
    pub fn as_f64(&self) -> Option<f64> {
        match self {
            Value::Int(i) => Some(*i as f64),
            Value::Float(f) => Some(*f),
            Value::Bool(b) => Some(if *b { 1.0 } else { 0.0 }),
            Value::Text(_) => None,
        }
    }
}

/// Definição de uma feature.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct FeatureDef {
    /// Nome único da feature.
    pub name: String,
    /// Tipo de entidade pelo qual a feature é indexada (ex.: `user`).
    pub entity_key: String,
    /// Tipo do valor.
    pub value_type: ValueType,
    /// Validade em ms a partir do `event_time`; `None` = não expira.
    pub ttl_ms: Option<u64>,
    /// Versão da definição (começa em 1).
    pub version: u32,
}

impl FeatureDef {
    /// Cria uma definição sem TTL e na versão 1.
    pub fn new(name: &str, entity_key: &str, value_type: ValueType) -> Self {
        Self {
            name: name.to_string(),
            entity_key: entity_key.to_string(),
            value_type,
            ttl_ms: None,
            version: 1,
        }
    }

    /// Define o TTL em milissegundos.
    pub fn with_ttl_ms(mut self, ttl_ms: u64) -> Self {
        self.ttl_ms = Some(ttl_ms);
        self
    }

    /// Define a versão.
    pub fn with_version(mut self, version: u32) -> Self {
        self.version = version;
        self
    }

    /// Valida nomes, TTL e versão.
    pub fn validate(&self) -> Result<()> {
        check_name("nome", &self.name)?;
        check_name("entity_key", &self.entity_key)?;
        if self.ttl_ms == Some(0) {
            return Err(FsError::InvalidDefinition("ttl_ms deve ser > 0".into()));
        }
        if self.version == 0 {
            return Err(FsError::InvalidDefinition("version deve ser >= 1".into()));
        }
        Ok(())
    }
}

/// Valida um identificador (não vazio, até 128 bytes, sem controle).
pub(crate) fn check_name(what: &str, s: &str) -> Result<()> {
    if s.is_empty() || s.len() > 128 || s.chars().any(char::is_control) {
        return Err(FsError::InvalidDefinition(format!("{what} inválido")));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn value_types_and_numeric() {
        assert_eq!(Value::Int(1).value_type(), ValueType::Int);
        assert_eq!(Value::Text("a".into()).as_f64(), None);
        assert_eq!(Value::Bool(true).as_f64(), Some(1.0));
        assert_eq!(Value::Int(3).as_f64(), Some(3.0));
    }

    #[test]
    fn def_validation() {
        let ok = FeatureDef::new("f", "user", ValueType::Int).with_ttl_ms(5);
        assert!(ok.validate().is_ok());
        assert!(FeatureDef::new("", "u", ValueType::Int).validate().is_err());
        assert!(FeatureDef::new("f", "", ValueType::Int).validate().is_err());
        assert!(FeatureDef::new("f\n", "u", ValueType::Int)
            .validate()
            .is_err());
        assert!(ok.clone().with_ttl_ms(0).validate().is_err());
        assert!(ok.with_version(0).validate().is_err());
        assert_eq!(FeatureDef::default().version, 0);
    }

    #[test]
    fn age_no_overflow() {
        assert_eq!(age(i64::MAX, i64::MIN), 2 * i128::from(i64::MAX) + 1);
    }
}
