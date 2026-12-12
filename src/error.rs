//! Tipos de erro da engine.
//!
//! # Qual enum usar?
//!
//! A crate expõe **dois** enums de erro, em camadas:
//!
//! - [`StreamError`] — **erro público canônico** de toda a API (alias [`Result`]).
//!   Toda função pública da crate retorna `Result<T, StreamError>`. Use-o em
//!   código de aplicação, testes e exemplos. Ele cobre os casos comuns
//!   (I/O, pipeline, fonte, offset, JSON) e encapsula os erros detalhados da
//!   engine na variante [`StreamError::Engine`].
//! - [`StreamEngineError`] — **taxonomia detalhada** (Plano Mestre) para falhas
//!   com dados estruturados: corrupção do WAL (CRC, magic, opcode, LSN),
//!   regressão de watermark, topologia inválida etc. Use-o quando for preciso
//!   inspecionar *por que* algo falhou, casando
//!   `StreamError::Engine(StreamEngineError::...)`. O alias [`EngineResult`]
//!   existe para código interno que só produz esses erros.
//!
//! Conversões: `StreamEngineError → StreamError` via `From` (variante `Engine`,
//! permite usar `?`) e `StreamError → StreamEngineError` via `From` (mapeia as
//! variantes equivalentes), preservando a compatibilidade retroativa.
//!
//! Ambos são `#[non_exhaustive]`: crates externas devem incluir um braço `_`
//! ao casar variantes, o que permite adicionar novos casos sem quebra.

use std::io;
use std::path::PathBuf;
use thiserror::Error;

/// Resultado padrão da API pública (`Result<T, StreamError>`).
pub type Result<T> = std::result::Result<T, StreamError>;

/// Resultado para código interno que só produz [`StreamEngineError`].
pub type EngineResult<T> = std::result::Result<T, StreamEngineError>;

/// Taxonomia detalhada de erros da engine (Plano Mestre).
///
/// Normalmente chega ao usuário encapsulada em [`StreamError::Engine`].
#[non_exhaustive]
#[derive(Error, Debug)]
pub enum StreamEngineError {
    /// Falha de I/O, opcionalmente associada ao caminho envolvido.
    #[error("Erro de I/O no caminho {path:?}: {source}")]
    Io {
        path: Option<PathBuf>,
        #[source]
        source: io::Error,
    },

    /// Falha de (de)serialização binária (bincode) de chaves/valores do estado.
    #[error("Erro de serialização/desserialização bincode: {0}")]
    Serialization(#[from] bincode::Error),

    /// CRC-32 de um frame do WAL não confere: corrupção (nunca truncada em silêncio).
    #[error("Corrupção detectada no WAL na sequência {seq}: esperado CRC32 {expected:#010x}, obtido {actual:#010x}")]
    WalChecksumMismatch {
        seq: u64,
        expected: u32,
        actual: u32,
    },

    /// Os 4 primeiros bytes não são o magic `SEWL` (valor lido como `u32` little-endian).
    #[error("Magic bytes inválidos no cabeçalho do WAL: esperado \"SEWL\" (0x4c574553 LE), obtido {0:#010x}")]
    InvalidWalMagic(u32),

    /// Opcode desconhecido num frame do WAL com CRC válido.
    #[error("Operação inválida no registro do WAL na sequência {seq}: código {op_code}")]
    InvalidWalOpCode { seq: u64, op_code: u8 },

    /// Violação estrutural do WAL: versão/flags não suportados, cabeçalho
    /// truncado, LSN fora de sequência, comprimentos acima dos limites ou
    /// payload incoerente com o opcode.
    #[error("WAL corrompido no byte {offset}: {reason}")]
    WalCorrupted { offset: u64, reason: String },

    /// Watermark recebido é menor que o corrente.
    #[error("Regressão de Watermark detectada: atual {current_ms}ms, recebida {received_ms}ms")]
    WatermarkRegression { current_ms: i64, received_ms: i64 },

    /// Buffer de alinhamento de barreiras excedeu o limite configurado.
    #[error("Limite de buffer de alinhamento de barreira excedido no checkpoint {checkpoint_id} (máximo: {max_elements} elementos)")]
    BarrierAlignmentBufferOverflow {
        checkpoint_id: u64,
        max_elements: usize,
    },

    /// Canal entre operadores encerrado antes do fim do stream.
    #[error("Canal de comunicação encerrado prematuramente no operador '{operator}'")]
    ChannelClosed { operator: String },

    /// Grafo de operadores inválido.
    #[error("Topologia de pipeline inválida: {reason}")]
    InvalidTopology { reason: String },

    /// Falha durante a execução de um operador.
    #[error("Erro na execução do operador '{operator}': {details}")]
    OperatorExecution { operator: String, details: String },

    /// Erro de configuração ou pipeline.
    #[error("Erro de configuração ou pipeline: {0}")]
    Pipeline(String),

    /// Erro na fonte de dados.
    #[error("Erro na fonte de dados: {0}")]
    Source(String),

    /// Erro de commit ou rastreamento de offset.
    #[error("Erro de commit ou rastreamento de offset: {0}")]
    Offset(String),

    /// Erro genérico ou inesperado.
    #[error("Erro genérico ou inesperado: {0}")]
    Other(String),
}

impl From<io::Error> for StreamEngineError {
    fn from(source: io::Error) -> Self {
        StreamEngineError::Io { path: None, source }
    }
}

/// Erro público canônico da crate (ver a documentação do módulo).
#[non_exhaustive]
#[derive(Error, Debug)]
pub enum StreamError {
    /// Falha de I/O.
    #[error("Erro de I/O: {0}")]
    Io(#[from] io::Error),

    /// Erro de configuração/execução do pipeline.
    #[error("Erro de pipeline: {0}")]
    Pipeline(String),

    /// Erro na fonte de dados.
    #[error("Erro na fonte: {0}")]
    Source(String),

    /// Erro de commit de offset (ex.: regressão).
    #[error("Erro de offset: {0}")]
    Offset(String),

    /// Falha de (de)serialização JSON.
    #[error("Erro de serialização JSON: {0}")]
    Json(#[from] serde_json::Error),

    /// Erro de estado (LSM, SSTable, manifesto incremental, backend).
    #[error("Erro de estado: {0}")]
    State(String),

    /// Erro de coordenação ou alinhamento de checkpoint.
    #[error("Erro de checkpoint: {0}")]
    Checkpoint(String),

    /// Erro de controle de fluxo / backpressure / limite de buffer.
    #[error("Erro de backpressure: {0}")]
    Backpressure(String),

    /// Erro de codificação/decodificação binária (wire frame, RLE, VarInt, CRC).
    #[error("Erro de codec: {0}")]
    Codec(String),

    /// Erro de validação ou evolução de schema.
    #[error("Erro de schema: {0}")]
    Schema(String),

    /// Erro de execução de operador ou subtarefa.
    #[error("Erro de execução: {0}")]
    Execution(String),

    /// Erro de configuração ou parâmetros inválidos.
    #[error("Erro de configuração: {0}")]
    Config(String),

    /// Erro de serialização genérica.
    #[error("Erro de serialização: {0}")]
    Serialization(String),

    /// Erro de transição de estado inválida.
    #[error("Estado inválido: {0}")]
    InvalidState(String),

    /// Erro detalhado da engine (WAL, watermark, topologia...).
    #[error("Erro na engine: {0}")]
    Engine(#[from] StreamEngineError),
}

impl From<bincode::Error> for StreamError {
    fn from(err: bincode::Error) -> Self {
        StreamError::Engine(StreamEngineError::Serialization(err))
    }
}

impl From<StreamError> for StreamEngineError {
    fn from(err: StreamError) -> Self {
        match err {
            StreamError::Io(e) => StreamEngineError::Io {
                path: None,
                source: e,
            },
            StreamError::Pipeline(s)
            | StreamError::Config(s)
            | StreamError::Checkpoint(s)
            | StreamError::Backpressure(s) => StreamEngineError::Pipeline(s),
            StreamError::Source(s) => StreamEngineError::Source(s),
            StreamError::Offset(s) => StreamEngineError::Offset(s),
            StreamError::Json(e) => StreamEngineError::Other(e.to_string()),
            StreamError::State(s)
            | StreamError::Codec(s)
            | StreamError::Schema(s)
            | StreamError::Execution(s)
            | StreamError::Serialization(s)
            | StreamError::InvalidState(s) => StreamEngineError::Other(s),
            StreamError::Engine(e) => e,
        }
    }
}
