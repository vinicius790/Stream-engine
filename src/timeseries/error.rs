//! Erros do módulo `timeseries`.

use thiserror::Error;

/// Erros possíveis nos operadores de séries temporais.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum TsError {
    /// Configuração inválida (largura zero, janela vazia, alfa fora de faixa...).
    #[error("configuração inválida: {0}")]
    InvalidConfig(String),
    /// Valor `NaN` ou infinito recebido.
    #[error("valor não finito")]
    NonFinite,
    /// Estouro aritmético (timestamps ou somas).
    #[error("estouro aritmético")]
    Overflow,
    /// Timestamp anterior ao último aceito pelo operador.
    #[error("timestamp {ts} fora de ordem (último: {last})")]
    OutOfOrder {
        /// Timestamp recebido.
        ts: i64,
        /// Último timestamp (ou início de balde) já aceito.
        last: i64,
    },
    /// Evento atrasado: já coberto pela marca d'água.
    #[error("evento atrasado: ts {ts} <= watermark {watermark}")]
    Late {
        /// Timestamp do evento.
        ts: i64,
        /// Marca d'água vigente.
        watermark: i64,
    },
    /// Timestamp não alinhado ao passo da série.
    #[error("timestamp {ts} não alinhado ao passo {step}")]
    Misaligned {
        /// Timestamp recebido.
        ts: i64,
        /// Passo esperado.
        step: i64,
    },
}

/// Alias de resultado do módulo.
pub type Result<T> = std::result::Result<T, TsError>;
