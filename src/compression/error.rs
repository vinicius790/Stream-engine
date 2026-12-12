//! Erros tipados do módulo `compression`.

use thiserror::Error;

/// Erro de compressão/descompressão.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum CompressionError {
    /// A entrada terminou antes do esperado.
    #[error("entrada truncada")]
    Truncated,
    /// Varint malformado ou que excede 64 bits.
    #[error("varint inválido")]
    InvalidVarint,
    /// Magic do contêiner não confere.
    #[error("magic inválido")]
    BadMagic,
    /// Versão do contêiner não suportada.
    #[error("versão não suportada: {0}")]
    UnsupportedVersion(u8),
    /// Id de codec desconhecido.
    #[error("codec desconhecido: {0}")]
    UnknownCodec(u8),
    /// CRC32 do payload não confere.
    #[error("crc inválido: esperado {expected:#x}, obtido {actual:#x}")]
    ChecksumMismatch {
        /// CRC gravado no cabeçalho.
        expected: u32,
        /// CRC calculado sobre o payload.
        actual: u32,
    },
    /// Um teto configurado (tamanho descomprimido, itens) foi excedido.
    #[error("limite excedido: {requested} > {limit}")]
    LimitExceeded {
        /// Valor solicitado/declarado.
        requested: u64,
        /// Teto configurado.
        limit: u64,
    },
    /// Dados estruturalmente inválidos.
    #[error("dados corrompidos: {0}")]
    Corrupt(&'static str),
    /// Argumento ou configuração inválida.
    #[error("argumento inválido: {0}")]
    InvalidArgument(&'static str),
}

/// Alias de resultado do módulo.
pub type Result<T> = std::result::Result<T, CompressionError>;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn display_and_eq() {
        let e = CompressionError::LimitExceeded {
            requested: 5,
            limit: 3,
        };
        assert_eq!(e.clone(), e);
        assert!(!format!("{e}").is_empty());
        assert_ne!(CompressionError::Truncated, CompressionError::BadMagic);
    }

    #[test]
    fn is_std_error() {
        fn assert_err<E: std::error::Error + Send + Sync>() {}
        assert_err::<CompressionError>();
    }
}
