//! Erro unificado do módulo `rest`.

use super::http::ParseError;
use super::jobs::RegistryError;
use thiserror::Error;

/// Erro de alto nível do plano de controle HTTP.
#[derive(Debug, Error)]
pub enum RestError {
    /// Falha de E/S de rede.
    #[error("erro de E/S: {0}")]
    Io(#[from] std::io::Error),
    /// Requisição HTTP malformada ou fora dos limites.
    #[error("requisição inválida: {0}")]
    Parse(#[from] ParseError),
    /// Falha no registro de jobs.
    #[error("registro de jobs: {0}")]
    Registry(#[from] RegistryError),
    /// Padrão de rota inválido ou duplicado.
    #[error("rota inválida: {0}")]
    InvalidRoute(String),
    /// Cabeçalho HTTP inválido (nome ou valor).
    #[error("cabeçalho inválido: {0}")]
    InvalidHeader(String),
    /// Resposta HTTP recebida pelo cliente é inválida.
    #[error("resposta inválida: {0}")]
    InvalidResponse(String),
    /// Corpo JSON inválido.
    #[error("JSON inválido: {0}")]
    Json(String),
    /// Configuração inválida.
    #[error("configuração inválida: {0}")]
    Config(String),
}

/// Alias de resultado do módulo `rest`.
pub type Result<T> = std::result::Result<T, RestError>;
