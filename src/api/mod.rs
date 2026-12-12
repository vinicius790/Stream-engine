//! API fluente tipada de streaming com executor local multithread.
//!
//! ```text
//! let env = Environment::new();
//! let out = env.from_vec_with_ts(eventos, |e| e.ts)
//!     .key_by(|e| e.chave)
//!     .window_tumbling(1_000)
//!     .count()
//!     .collect();
//! LocalExecutor::new(ExecConfig::default()).execute(&env)?;
//! ```
//!
//! Componentes:
//! - [`stream`]: `Environment`, `DataStream<T>` (map, filter, flat_map, key_by,
//!   union), `KeyedStream` (reduce, janelas tumbling count/sum).
//! - [`graph`]: grafo lógico e encadeamento de operadores (operator chaining).
//! - [`operators`]: operadores com estado (reduce, janelas de tempo de evento).
//! - [`executor`]: `LocalExecutor` com `std::thread` e `sync_channel` limitado
//!   (backpressure), partição por hash, watermark = mínimo entre entradas e
//!   barreiras de checkpoint alinhadas por operador.

pub mod error;
pub mod executor;
pub mod graph;
pub mod operators;
pub mod stream;

pub use error::{ApiError, Result};
pub use executor::{ExecConfig, ExecutionReport, LocalExecutor};
pub use graph::{LogicalGraph, NodeKind};
pub use operators::{Additive, Windowed};
pub use stream::{CollectHandle, DataStream, Environment, KeyedStream, WindowedStream};
