//! Erros do módulo `stats`.

use thiserror::Error;

/// Erros possíveis nos estimadores estatísticos em streaming.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum StatsError {
    /// Configuração inválida (capacidade zero, ε fora de faixa, quantil fora de [0, 1]...).
    #[error("configuração inválida: {0}")]
    InvalidConfig(String),
    /// Valor `NaN` ou infinito recebido.
    #[error("valor não finito")]
    NonFinite,
    /// Peso ausente, não finito ou não positivo.
    #[error("peso inválido: deve ser finito e positivo")]
    InvalidWeight,
    /// Estouro aritmético (contador ou acumulador fora da faixa representável).
    #[error("estouro aritmético")]
    Overflow,
    /// Amostras insuficientes para a estatística pedida.
    #[error("amostras insuficientes: necessárias {needed}, disponíveis {have}")]
    InsufficientData {
        /// Quantidade mínima de amostras exigida.
        needed: u64,
        /// Quantidade de amostras já observadas.
        have: u64,
    },
    /// Estatística indefinida porque a variância é nula.
    #[error("estatística degenerada: {0}")]
    Degenerate(&'static str),
    /// Dimensão do vetor diferente da configurada no estimador.
    #[error("dimensão incompatível: esperado {expected}, recebido {got}")]
    DimensionMismatch {
        /// Dimensão do estimador.
        expected: usize,
        /// Dimensão recebida.
        got: usize,
    },
    /// Índice de variável fora da faixa do estimador.
    #[error("índice {index} fora da faixa (dimensão {len})")]
    OutOfRange {
        /// Índice pedido.
        index: usize,
        /// Dimensão do estimador.
        len: usize,
    },
    /// Estimadores com parâmetros diferentes não podem ser mesclados.
    #[error("estados incompatíveis para mesclagem")]
    IncompatibleMerge,
}

/// Alias de resultado do módulo.
pub type Result<T> = std::result::Result<T, StatsError>;

/// Rejeita `NaN` e infinitos; devolve o próprio valor quando finito.
pub(crate) fn ensure_finite(x: f64) -> Result<f64> {
    if x.is_finite() {
        Ok(x)
    } else {
        Err(StatsError::NonFinite)
    }
}

/// Converte um resultado não finito (estouro de `f64`) em [`StatsError::Overflow`].
pub(crate) fn finite_or_overflow(x: f64) -> Result<f64> {
    if x.is_finite() {
        Ok(x)
    } else {
        Err(StatsError::Overflow)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ensure_finite_rejeita_nan_e_infinitos() {
        assert_eq!(ensure_finite(1.5), Ok(1.5));
        assert_eq!(ensure_finite(f64::NAN), Err(StatsError::NonFinite));
        assert_eq!(ensure_finite(f64::INFINITY), Err(StatsError::NonFinite));
        assert_eq!(ensure_finite(f64::NEG_INFINITY), Err(StatsError::NonFinite));
    }

    #[test]
    fn finite_or_overflow_mapeia_para_overflow() {
        assert_eq!(finite_or_overflow(0.0), Ok(0.0));
        assert_eq!(finite_or_overflow(f64::INFINITY), Err(StatsError::Overflow));
        assert_eq!(finite_or_overflow(f64::NAN), Err(StatsError::Overflow));
    }

    #[test]
    fn mensagens_e_igualdade() {
        let e = StatsError::InsufficientData { needed: 2, have: 1 };
        assert_eq!(e.clone(), e);
        assert!(e.to_string().contains("insuficientes"));
        assert!(StatsError::NonFinite.to_string().contains("finito"));
        assert!(StatsError::InvalidConfig("x".into())
            .to_string()
            .contains('x'));
    }
}
