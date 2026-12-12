//! Feature store de streaming com correção *point-in-time*.
//!
//! Componentes:
//! - [`FeatureStore`]: definições (nome, chave de entidade, tipo, TTL, versão),
//!   ingestão fora de ordem, consulta `as_of`, visão online e histórico offline
//!   com limites de retenção;
//! - [`StreamAggregator`]: count/sum/avg em janelas deslizantes por entidade;
//! - [`build_training_set`]: junção de rótulos a features sem vazamento de futuro.
//!
//! ```text
//! let mut s = FeatureStore::default();
//! s.register(FeatureDef::new("idade", "user", ValueType::Int))?;
//! s.ingest("idade", "u1", 10, Value::Int(30))?;
//! assert!(s.as_of("idade", "u1", 9)?.is_none()); // nunca devolve o futuro
//! ```

mod error;
mod store;
mod training;
mod types;
mod window;

pub use error::{FsError, Result};
pub use store::{FeatureStore, IngestOutcome, StoreConfig};
pub use training::{
    build_training_set, FeatureCell, LabelEvent, TrainingRow, TrainingSet, TrainingSpec,
};
pub use types::{FeatureDef, Timestamp, Value, ValueType};
pub use window::{AggConfig, AggKind, StreamAggregator};
