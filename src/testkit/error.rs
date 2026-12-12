//! Erros do módulo `testkit`.

use thiserror::Error;

/// Erro unificado do `testkit`.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum TestkitError {
    /// Configuração inválida (por exemplo, zero casos).
    #[error("configuração inválida: {0}")]
    InvalidConfig(String),
    /// Intervalo com limite inferior maior que o superior.
    #[error("intervalo inválido: {lo}..={hi}")]
    InvalidRange {
        /// Limite inferior.
        lo: i128,
        /// Limite superior.
        hi: i128,
    },
    /// O filtro de um gerador esgotou o número máximo de tentativas.
    #[error("filtro esgotou {retries} tentativas")]
    FilterExhausted {
        /// Tentativas extras permitidas.
        retries: usize,
    },
    /// Escolha entre zero alternativas.
    #[error("escolha entre zero alternativas")]
    EmptyChoice,
    /// A propriedade foi falsificada (usado por `CheckReport::into_result`).
    #[error("propriedade falhou: {0}")]
    PropertyFailed(String),
    /// Erro devolvido pelo operador sob teste.
    #[error("erro do operador: {0}")]
    Operator(String),
    /// Tentativa de regredir o watermark.
    #[error("watermark regrediu de {current} para {got}")]
    WatermarkRegression {
        /// Watermark atual.
        current: i64,
        /// Watermark rejeitado.
        got: i64,
    },
    /// Limite de capacidade excedido.
    #[error("capacidade excedida (limite {limit})")]
    CapacityExceeded {
        /// Limite configurado.
        limit: usize,
    },
    /// Overflow aritmético no tempo.
    #[error("overflow no cálculo de tempo")]
    TimeOverflow,
    /// Duração negativa.
    #[error("duração negativa: {0}")]
    NegativeDuration(i64),
    /// Nome de arquivo golden inválido.
    #[error("nome inválido: {0}")]
    InvalidName(String),
    /// Arquivo golden inexistente em modo de comparação.
    #[error("golden ausente: {0}")]
    GoldenMissing(String),
    /// Conteúdo diferente do golden.
    #[error("golden '{name}' diverge na linha {line}: esperado {expected:?}, obtido {actual:?}")]
    GoldenMismatch {
        /// Nome do golden.
        name: String,
        /// Linha (base 1) da primeira diferença.
        line: usize,
        /// Linha esperada.
        expected: String,
        /// Linha obtida.
        actual: String,
    },
    /// Falha de E/S.
    #[error("erro de E/S: {0}")]
    Io(String),
}

/// Alias de resultado do `testkit`.
pub type Result<T> = std::result::Result<T, TestkitError>;
