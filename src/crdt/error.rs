//! Erros do módulo `crdt`.

use thiserror::Error;

/// Erros possíveis ao mutar, serializar ou decodificar CRDTs.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum CrdtError {
    /// Um contador (de réplica ou de dots) estouraria `u64`.
    #[error("estouro de contador na réplica `{replica}`")]
    Overflow {
        /// Réplica cujo contador estouraria.
        replica: String,
    },
    /// O limite configurado de entradas do contêiner foi atingido.
    #[error("limite de {limit} entradas excedido")]
    CapacityExceeded {
        /// Limite configurado.
        limit: usize,
    },
    /// Entrada codificada maior que o máximo aceito.
    #[error("entrada codificada de {len} bytes excede o máximo de {max}")]
    InputTooLarge {
        /// Tamanho recebido.
        len: usize,
        /// Máximo aceito.
        max: usize,
    },
    /// Falha de (de)serialização.
    #[error("falha de codec: {0}")]
    Codec(String),
}

/// Alias de resultado do módulo.
pub type Result<T> = std::result::Result<T, CrdtError>;
