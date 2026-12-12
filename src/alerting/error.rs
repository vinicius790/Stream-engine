//! Erros do módulo de alertas.

use thiserror::Error;

/// Erros possíveis ao configurar ou alimentar o motor de alertas.
#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum AlertError {
    /// Regra malformada.
    #[error("regra inválida: {0}")]
    InvalidRule(String),
    /// Já existe uma regra com o mesmo nome.
    #[error("regra duplicada: {0}")]
    DuplicateRule(String),
    /// Configuração inválida.
    #[error("configuração inválida: {0}")]
    InvalidConfig(String),
    /// Evento inválido (valor não finito, chave grande demais etc.).
    #[error("evento inválido: {0}")]
    InvalidEvent(String),
    /// Silêncio inválido ou limite de silêncios excedido.
    #[error("silêncio inválido: {0}")]
    InvalidSilence(String),
}

/// Resultado específico do módulo de alertas.
pub type Result<T> = std::result::Result<T, AlertError>;

#[cfg(test)]
#[allow(clippy::items_after_test_module)]
mod tests {
    use super::*;

    #[test]
    fn display_messages() {
        assert_eq!(
            AlertError::InvalidRule("x".into()).to_string(),
            "regra inválida: x"
        );
        assert!(AlertError::DuplicateRule("a".into())
            .to_string()
            .contains("duplicada"));
        let r: Result<()> = Err(AlertError::InvalidEvent("nan".into()));
        assert!(r.is_err());
    }
}
