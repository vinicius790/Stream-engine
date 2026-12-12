//! Erros do módulo de busca vetorial.

use thiserror::Error;

/// Erros possíveis nas operações de índice vetorial.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum VectorError {
    /// Dimensão do vetor diferente da dimensão do índice.
    #[error("dimensão incompatível: esperado {expected}, recebido {got}")]
    DimensionMismatch {
        /// Dimensão esperada.
        expected: usize,
        /// Dimensão recebida.
        got: usize,
    },
    /// O vetor contém `NaN` ou infinito na posição indicada.
    #[error("valor não finito (NaN/inf) na posição {0}")]
    NonFinite(usize),
    /// Capacidade máxima do índice atingida.
    #[error("capacidade máxima atingida: {0}")]
    CapacityExceeded(usize),
    /// Já existe um vetor com este id.
    #[error("id duplicado: {0}")]
    DuplicateId(u64),
    /// Id não encontrado no índice.
    #[error("id não encontrado: {0}")]
    NotFound(u64),
    /// Configuração inválida.
    #[error("configuração inválida: {0}")]
    InvalidConfig(String),
}

/// Alias de resultado do módulo.
pub type Result<T> = std::result::Result<T, VectorError>;
