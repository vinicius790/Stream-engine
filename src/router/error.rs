//! Erros do módulo de roteamento.

use thiserror::Error;

/// Erros possíveis ao validar, assinar, publicar ou consumir mensagens.
#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum RouterError {
    /// Nome de tópico malformado (vazio, com curingas, NUL, grande demais...).
    #[error("tópico inválido: {0}")]
    InvalidTopic(String),
    /// Filtro de assinatura malformado (curinga fora de lugar, grupo vazio...).
    #[error("filtro inválido: {0}")]
    InvalidFilter(String),
    /// Predicado de conteúdo malformado ou acima dos limites.
    #[error("predicado inválido: {0}")]
    InvalidPredicate(String),
    /// Configuração inválida.
    #[error("configuração inválida: {0}")]
    InvalidConfig(String),
    /// Nome de assinante inválido (vazio, grande demais ou com NUL).
    #[error("assinante inválido: {0}")]
    InvalidSubscriber(String),
    /// Assinante não registrado.
    #[error("assinante desconhecido: {0}")]
    UnknownSubscriber(String),
    /// Assinante já registrado.
    #[error("assinante já registrado: {0}")]
    SubscriberExists(String),
    /// Identificador de assinatura inexistente.
    #[error("assinatura desconhecida: {0}")]
    UnknownSubscription(u64),
    /// A fila do assinante está cheia e a política é rejeitar.
    #[error("fila cheia (capacidade {capacity})")]
    QueueFull {
        /// Capacidade configurada da fila.
        capacity: usize,
    },
    /// Um limite configurado foi excedido.
    #[error("limite excedido: {what} (máximo {max})")]
    LimitExceeded {
        /// Recurso limitado.
        what: &'static str,
        /// Valor máximo permitido.
        max: usize,
    },
    /// O payload estimado excede o limite configurado.
    #[error("payload grande demais: {size} > {max} bytes")]
    PayloadTooLarge {
        /// Tamanho estimado do payload.
        size: usize,
        /// Limite configurado.
        max: usize,
    },
    /// Os contadores de identificadores se esgotaram.
    #[error("identificadores esgotados")]
    IdsExhausted,
}

/// Resultado específico do módulo de roteamento.
pub type Result<T> = std::result::Result<T, RouterError>;

#[cfg(test)]
#[allow(clippy::items_after_test_module)]
mod tests {
    use super::*;

    #[test]
    fn display_messages() {
        assert_eq!(
            RouterError::InvalidTopic("x".into()).to_string(),
            "tópico inválido: x"
        );
        assert_eq!(
            RouterError::QueueFull { capacity: 3 }.to_string(),
            "fila cheia (capacidade 3)"
        );
        assert!(RouterError::LimitExceeded {
            what: "assinaturas",
            max: 7
        }
        .to_string()
        .contains("assinaturas"));
        assert!(RouterError::PayloadTooLarge { size: 9, max: 4 }
            .to_string()
            .contains("9 > 4"));
        let r: Result<()> = Err(RouterError::IdsExhausted);
        assert_eq!(r, Err(RouterError::IdsExhausted));
    }
}
