//! Erros do módulo de estado consultável.

use super::protocol::ErrorCode;
use std::fmt;

/// Erro das operações de estado consultável, protocolo, servidor e cliente.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum QueryError {
    /// Argumento ou configuração inválida.
    InvalidInput(String),
    /// Já existe uma visão com esse nome.
    Duplicate(String),
    /// Visão inexistente.
    UnknownView(String),
    /// Um limite de capacidade configurado foi excedido.
    Capacity(String),
    /// JSON malformado.
    Json(String),
    /// Violação do protocolo, com o código que seria enviado ao par.
    Protocol {
        /// Código de erro do protocolo.
        code: ErrorCode,
        /// Descrição legível.
        message: String,
    },
    /// Linha maior que o máximo permitido.
    LineTooLong {
        /// Máximo configurado, em bytes.
        max: usize,
    },
    /// A conexão terminou no meio de uma linha.
    Incomplete,
    /// Tempo esgotado em leitura ou escrita.
    Timeout,
    /// Falha de E/S.
    Io(String),
    /// Erro devolvido pelo servidor remoto.
    Remote {
        /// Código de erro enviado pelo servidor.
        code: ErrorCode,
        /// Mensagem enviada pelo servidor.
        message: String,
    },
}

impl fmt::Display for QueryError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            QueryError::InvalidInput(m) => write!(f, "entrada inválida: {m}"),
            QueryError::Duplicate(m) => write!(f, "visão já registrada: {m}"),
            QueryError::UnknownView(m) => write!(f, "visão desconhecida: {m}"),
            QueryError::Capacity(m) => write!(f, "capacidade excedida: {m}"),
            QueryError::Json(m) => write!(f, "JSON inválido: {m}"),
            QueryError::Protocol { code, message } => write!(f, "protocolo ({code:?}): {message}"),
            QueryError::LineTooLong { max } => write!(f, "linha excede o máximo de {max} bytes"),
            QueryError::Incomplete => write!(f, "linha incompleta (conexão encerrada)"),
            QueryError::Timeout => write!(f, "tempo esgotado"),
            QueryError::Io(m) => write!(f, "erro de E/S: {m}"),
            QueryError::Remote { code, message } => write!(f, "erro remoto ({code:?}): {message}"),
        }
    }
}

impl std::error::Error for QueryError {}

/// Resultado padrão do módulo.
pub type Result<T> = std::result::Result<T, QueryError>;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn erros_sao_comparaveis_e_clonaveis() {
        let a = QueryError::LineTooLong { max: 8 };
        assert_eq!(a.clone(), a);
        assert_ne!(a, QueryError::Timeout);
    }

    #[test]
    fn protocolo_carrega_codigo() {
        let e = QueryError::Protocol {
            code: ErrorCode::BadRequest,
            message: "x".into(),
        };
        assert!(matches!(
            e,
            QueryError::Protocol {
                code: ErrorCode::BadRequest,
                ..
            }
        ));
    }
}
