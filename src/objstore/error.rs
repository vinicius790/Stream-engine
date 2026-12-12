//! Erros do módulo `objstore`.

use thiserror::Error;

/// Erro de todas as operações de armazenamento de objetos.
#[derive(Debug, Error)]
pub enum ObjStoreError {
    /// A chave (ou prefixo) viola as regras de validação.
    #[error("chave inválida: {0}")]
    InvalidKey(String),
    /// O objeto não existe.
    #[error("objeto não encontrado: {0}")]
    NotFound(String),
    /// Uma pré-condição de escrita condicional falhou (etag diferente ou objeto já existente).
    #[error("pré-condição falhou para a chave: {0}")]
    PreconditionFailed(String),
    /// O tamanho excede o limite configurado.
    #[error("tamanho {size} excede o limite de {max} bytes")]
    TooLarge {
        /// Tamanho pedido.
        size: u64,
        /// Limite máximo.
        max: u64,
    },
    /// Intervalo de leitura inválido.
    #[error("intervalo inválido: {0}")]
    InvalidRange(String),
    /// O upload multiparte não existe (ou pertence a outra chave).
    #[error("upload multiparte inexistente: {0}")]
    NoSuchUpload(String),
    /// Parte de upload inválida (número, etag ou ordem).
    #[error("parte inválida: {0}")]
    InvalidPart(String),
    /// Um limite de recursos (uploads, bytes totais, varredura) foi excedido.
    #[error("limite excedido: {0}")]
    LimitExceeded(String),
    /// Os dados lidos não conferem com hash/CRC/tamanho esperados.
    #[error("dados corrompidos: {0}")]
    Corrupt(String),
    /// Manifesto malformado.
    #[error("manifesto inválido: {0}")]
    BadManifest(String),
    /// Configuração inválida.
    #[error("configuração inválida: {0}")]
    InvalidConfig(String),
    /// Falha injetada deliberadamente por `MemoryStore`.
    #[error("falha injetada: {0}")]
    Injected(String),
    /// Erro de E/S do sistema de arquivos.
    #[error("erro de E/S: {0}")]
    Io(#[from] std::io::Error),
}

impl ObjStoreError {
    /// Indica se o erro é `NotFound`.
    pub fn is_not_found(&self) -> bool {
        matches!(self, ObjStoreError::NotFound(_))
    }

    /// Indica se o erro é `PreconditionFailed`.
    pub fn is_precondition_failed(&self) -> bool {
        matches!(self, ObjStoreError::PreconditionFailed(_))
    }
}

/// Alias de resultado do módulo.
pub type Result<T> = std::result::Result<T, ObjStoreError>;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn predicates_and_display() {
        let e = ObjStoreError::NotFound("k".into());
        assert!(e.is_not_found() && !e.is_precondition_failed());
        assert!(e.to_string().contains('k'));
        let e = ObjStoreError::PreconditionFailed("k".into());
        assert!(e.is_precondition_failed());
        let e = ObjStoreError::TooLarge { size: 5, max: 3 };
        assert!(e.to_string().contains('5'));
    }

    #[test]
    fn io_conversion() {
        let e: ObjStoreError = std::io::Error::other("x").into();
        assert!(matches!(e, ObjStoreError::Io(_)));
    }
}
