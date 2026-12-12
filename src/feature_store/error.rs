//! Erros do módulo `feature_store`.

use super::types::ValueType;
use thiserror::Error;

/// Erro de todas as operações do feature store.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum FsError {
    /// Feature (ou agregador) não registrado.
    #[error("feature desconhecida: {0}")]
    UnknownFeature(String),
    /// Já existe feature com o mesmo nome.
    #[error("feature duplicada: {0}")]
    DuplicateFeature(String),
    /// Definição de feature inválida.
    #[error("definição inválida: {0}")]
    InvalidDefinition(String),
    /// Configuração inválida.
    #[error("configuração inválida: {0}")]
    InvalidConfig(String),
    /// Tipo do valor difere do tipo declarado.
    #[error("tipo incompatível em {feature}: esperado {expected:?}, recebido {got:?}")]
    TypeMismatch {
        /// Nome da feature.
        feature: String,
        /// Tipo declarado.
        expected: ValueType,
        /// Tipo recebido.
        got: ValueType,
    },
    /// Valor de ponto flutuante não finito (NaN ou infinito).
    #[error("valor não finito em {0}")]
    NonFiniteValue(String),
    /// Um limite de capacidade configurado foi excedido.
    #[error("capacidade excedida: {0}")]
    CapacityExceeded(String),
    /// O evento de rótulo não traz a chave de entidade exigida pela feature.
    #[error("chave de entidade ausente para {feature}: {key}")]
    MissingEntityKey {
        /// Nome da feature.
        feature: String,
        /// Tipo de entidade esperado.
        key: String,
    },
    /// A nova versão não é maior que a atual.
    #[error("versão obsoleta de {feature}: atual {current}, nova {new}")]
    StaleVersion {
        /// Nome da feature.
        feature: String,
        /// Versão registrada.
        current: u32,
        /// Versão proposta.
        new: u32,
    },
    /// Vazamento de futuro detectado em um conjunto de treino.
    #[error("vazamento detectado: {0}")]
    LeakageDetected(String),
}

/// Alias de resultado do módulo.
pub type Result<T> = std::result::Result<T, FsError>;
