//! Erros do formato colunar SEF.

use thiserror::Error;

/// Erro das operações de leitura e escrita do formato SEF.
#[derive(Debug, Error)]
pub enum FormatError {
    /// Falha de E/S do leitor ou escritor subjacente.
    #[error("erro de E/S: {0}")]
    Io(#[from] std::io::Error),
    /// O arquivo não começa com o magic `SEF1`.
    #[error("magic inválido: não é um arquivo SEF")]
    BadMagic,
    /// O arquivo (ou um trecho dele) terminou antes do esperado.
    #[error("arquivo truncado: {0}")]
    Truncated(String),
    /// O CRC32 calculado diverge do armazenado.
    #[error("checksum divergente em {0}")]
    Checksum(String),
    /// Conteúdo estruturalmente inválido.
    #[error("dados corrompidos: {0}")]
    Corrupt(String),
    /// Um limite configurado (tamanho, contagem) foi excedido.
    #[error("limite excedido: {0}")]
    LimitExceeded(String),
    /// Esquema inválido ou linha incompatível com o esquema.
    #[error("esquema inválido: {0}")]
    Schema(String),
    /// Tipo de valor incompatível com o tipo da coluna.
    #[error("tipo incompatível: {0}")]
    TypeMismatch(String),
    /// Argumento inválido (índice, coluna inexistente, configuração).
    #[error("argumento inválido: {0}")]
    InvalidArgument(String),
}

/// Alias de resultado do módulo `format`.
pub type Result<T> = std::result::Result<T, FormatError>;
