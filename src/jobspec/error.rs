//! Erros do módulo `jobspec`.

use thiserror::Error;

/// Erro de parsing, validação ou execução de um job declarativo.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum JobError {
    /// TOML malformado ou com campos desconhecidos.
    #[error("erro ao ler TOML: {0}")]
    Parse(String),
    /// Violação semântica; `path` aponta o campo exato (ex.: `nodes[2].inputs[0]`).
    #[error("{path}: {message}")]
    Invalid {
        /// Caminho do campo ofensor.
        path: String,
        /// Descrição do problema.
        message: String,
    },
    /// Um limite configurado foi excedido.
    #[error("limite excedido em {path}: {message}")]
    Limit {
        /// Caminho ou nó relacionado.
        path: String,
        /// Descrição do limite.
        message: String,
    },
    /// Falha durante a execução de um nó.
    #[error("erro de execução no nó '{node}': {message}")]
    Runtime {
        /// Id do nó.
        node: String,
        /// Descrição da falha.
        message: String,
    },
    /// Falha de E/S em arquivo de fonte ou sink.
    #[error("erro de E/S em '{path}': {message}")]
    Io {
        /// Caminho do arquivo.
        path: String,
        /// Mensagem do sistema.
        message: String,
    },
}

/// Alias de resultado do módulo.
pub type Result<T> = std::result::Result<T, JobError>;

impl JobError {
    /// Constrói um erro de validação.
    pub fn invalid(path: impl Into<String>, message: impl Into<String>) -> Self {
        JobError::Invalid {
            path: path.into(),
            message: message.into(),
        }
    }

    /// Constrói um erro de limite.
    pub fn limit(path: impl Into<String>, message: impl Into<String>) -> Self {
        JobError::Limit {
            path: path.into(),
            message: message.into(),
        }
    }

    /// Constrói um erro de execução.
    pub fn runtime(node: impl Into<String>, message: impl Into<String>) -> Self {
        JobError::Runtime {
            node: node.into(),
            message: message.into(),
        }
    }
}
