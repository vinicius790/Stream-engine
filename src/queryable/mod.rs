//! Estado consultável: visões somente-leitura nomeadas, expostas por um
//! protocolo JSON delimitado por linhas sobre TCP (`std::net`).
//!
//! Componentes:
//! - [`state`]: trait [`QueryableState`], [`MemoryView`] (construída a partir de
//!   snapshots) e [`StateRegistry`] (registro de visões nomeadas);
//! - [`json`]: codec JSON mínimo, com limite de profundidade;
//! - [`protocol`]: requisições `GET`/`SCAN`/`LIST`/`STATS`, respostas versionadas,
//!   códigos de erro e enquadramento de linhas com tamanho máximo;
//! - [`server`]: servidor TCP com limite de conexões, timeouts e uma thread por
//!   conexão;
//! - [`client`]: cliente bloqueante.
//!
//! ```text
//! -> {"v":1,"op":"GET","view":"contagens","key":"a"}
//! <- {"v":1,"ok":true,"type":"value","value":"3"}
//! ```
//!
//! O módulo é autocontido e não lê relógio nem aleatoriedade do SO.

pub mod client;
pub mod error;
pub mod json;
pub mod protocol;
pub mod server;
pub mod state;

pub use client::{ClientConfig, QueryClient, ScanResult};
pub use error::{QueryError, Result};
pub use json::Json;
pub use protocol::{read_line, write_line, ErrorCode, Request, Response, PROTOCOL_VERSION};
pub use server::{execute, QueryServer, ServerConfig, ServerHandle};
pub use state::{MemoryView, QueryableState, StateRegistry, StateStats};
