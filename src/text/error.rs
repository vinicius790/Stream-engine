//! Erros do módulo de análise de texto.

use thiserror::Error;

/// Erros possíveis nas operações de análise de texto.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum TextError {
    /// Configuração inválida (limites, meias-vidas, divisão de bandas...).
    #[error("configuração inválida: {0}")]
    InvalidConfig(String),
    /// Argumento inválido em uma chamada (peso não finito, `n = 0`...).
    #[error("argumento inválido: {0}")]
    InvalidArgument(String),
    /// Assinatura com número de permutações diferente do esperado.
    #[error("assinatura incompatível: esperado {expected} permutações, recebido {got}")]
    SignatureMismatch {
        /// Número de permutações esperado.
        expected: usize,
        /// Número de permutações recebido.
        got: usize,
    },
    /// Assinaturas geradas por famílias de hash com sementes diferentes.
    #[error("assinaturas de famílias de hash diferentes (sementes {left} e {right})")]
    SeedMismatch {
        /// Semente da assinatura à esquerda.
        left: u64,
        /// Semente da assinatura à direita.
        right: u64,
    },
    /// Capacidade máxima do índice atingida.
    #[error("capacidade máxima atingida: {0}")]
    CapacityExceeded(usize),
    /// Já existe um item com este id.
    #[error("id duplicado: {0}")]
    DuplicateId(u64),
}

/// Alias de resultado do módulo.
pub type Result<T> = std::result::Result<T, TextError>;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mensagens_em_portugues() {
        assert_eq!(
            TextError::InvalidConfig("x".into()).to_string(),
            "configuração inválida: x"
        );
        assert_eq!(
            TextError::SignatureMismatch {
                expected: 4,
                got: 2
            }
            .to_string(),
            "assinatura incompatível: esperado 4 permutações, recebido 2"
        );
        assert_eq!(
            TextError::SeedMismatch { left: 1, right: 2 }.to_string(),
            "assinaturas de famílias de hash diferentes (sementes 1 e 2)"
        );
        assert_eq!(
            TextError::CapacityExceeded(9).to_string(),
            "capacidade máxima atingida: 9"
        );
        assert_eq!(TextError::DuplicateId(7).to_string(), "id duplicado: 7");
    }

    #[test]
    fn erros_sao_comparaveis_e_clonaveis() {
        let e = TextError::InvalidArgument("n".into());
        assert_eq!(e.clone(), e);
        assert_ne!(e, TextError::DuplicateId(1));
    }

    #[test]
    fn alias_de_resultado() {
        let ok: Result<u8> = Ok(1);
        assert_eq!(ok, Ok(1));
    }
}
