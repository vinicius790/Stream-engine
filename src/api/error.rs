//! Erros do módulo `api`.

use thiserror::Error;

/// Erros de construção do grafo e de execução local.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum ApiError {
    /// O ambiente não contém nenhum operador.
    #[error("grafo lógico vazio")]
    EmptyGraph,
    /// Paralelismo zero em um nó.
    #[error("paralelismo inválido (0) no nó `{0}`")]
    InvalidParallelism(String),
    /// Estrutura de grafo inválida (fan-out, referência inexistente...).
    #[error("grafo inválido: {0}")]
    InvalidGraph(String),
    /// Nó sem consumidor que não é um sink.
    #[error("nó `{0}` sem consumidor (falta um sink)")]
    DanglingNode(String),
    /// Configuração de execução inválida.
    #[error("configuração inválida: {0}")]
    InvalidConfig(String),
    /// Tamanho de janela não positivo.
    #[error("tamanho de janela inválido: {0}")]
    InvalidWindow(i64),
    /// Valor com tipo inesperado em tempo de execução.
    #[error("tipo inesperado em tempo de execução: esperado `{0}`")]
    TypeMismatch(&'static str),
    /// Streams de ambientes diferentes foram combinados.
    #[error("streams de ambientes diferentes não podem ser combinados")]
    EnvironmentMismatch,
    /// Estado de operador acima do limite configurado.
    #[error("limite de estado excedido ({0} entradas)")]
    StateLimitExceeded(usize),
    /// Coletor acima do limite configurado.
    #[error("limite do coletor excedido ({0} elementos)")]
    CollectLimitExceeded(usize),
    /// Estouro aritmético.
    #[error("estouro aritmético")]
    Overflow,
    /// Canal fechado antes do fim do fluxo.
    #[error("canal fechado antes do fim do fluxo")]
    ChannelClosed,
    /// Barreiras de checkpoint de ids diferentes durante o alinhamento.
    #[error("barreira desalinhada: esperada {expected}, recebida {got}")]
    BarrierMismatch {
        /// Id da barreira em alinhamento.
        expected: u64,
        /// Id recebido.
        got: u64,
    },
    /// Uma thread de tarefa entrou em pânico.
    #[error("tarefa `{0}` entrou em pânico")]
    TaskPanicked(String),
    /// Falha ao criar thread.
    #[error("falha ao criar thread: {0}")]
    Spawn(String),
    /// Modo determinístico exige paralelismo 1.
    #[error("modo determinístico exige paralelismo 1 em todos os operadores")]
    DeterministicRequiresSerial,
}

/// Alias de resultado do módulo.
pub type Result<T> = std::result::Result<T, ApiError>;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mensagens_e_igualdade() {
        let e = ApiError::BarrierMismatch {
            expected: 1,
            got: 2,
        };
        assert!(e.to_string().contains("esperada 1"));
        assert_eq!(e.clone(), e);
        assert_ne!(ApiError::EmptyGraph, ApiError::Overflow);
        assert!(ApiError::InvalidWindow(0).to_string().contains('0'));
        assert!(ApiError::DanglingNode("map".into())
            .to_string()
            .contains("map"));
    }
}
