//! Erros do módulo `adaptive`.

use thiserror::Error;

/// Erros possíveis nas operações de controle adaptativo, detecção de skew e agregação.
#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum AdaptiveError {
    /// Configuração rejeitada na construção (valores fora de faixa, não finitos etc.).
    #[error("configuração inválida: {0}")]
    InvalidConfig(String),
    /// Entrada rejeitada em tempo de execução (medição não finita, `dt` inválido, grupo duplicado...).
    #[error("entrada inválida: {0}")]
    InvalidInput(String),
    /// Estouro aritmético detectado; o estado não é alterado quando isto ocorre.
    #[error("estouro aritmético em {0}")]
    Overflow(&'static str),
    /// Um limite configurado de memória/capacidade foi excedido.
    #[error("capacidade excedida: {0}")]
    CapacityExceeded(String),
}

/// Alias de resultado do módulo.
pub type Result<T> = std::result::Result<T, AdaptiveError>;

#[cfg(test)]
#[allow(clippy::items_after_test_module)]
mod tests {
    use super::*;

    #[test]
    fn mensagens_em_portugues() {
        assert!(AdaptiveError::InvalidConfig("x".into())
            .to_string()
            .contains("configuração"));
        assert!(AdaptiveError::Overflow("soma").to_string().contains("soma"));
        assert!(AdaptiveError::InvalidInput("y".into())
            .to_string()
            .contains("entrada"));
        assert!(AdaptiveError::CapacityExceeded("z".into())
            .to_string()
            .contains("capacidade"));
    }

    #[test]
    fn clone_e_igualdade() {
        let e = AdaptiveError::Overflow("a");
        assert_eq!(e.clone(), e);
        let r: Result<u8> = Err(e);
        assert!(r.is_err());
    }
}
