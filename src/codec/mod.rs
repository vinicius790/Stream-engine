//! Protocolo binário de transporte (`SEWF`) e Schema Registry com validação de compatibilidade.

pub mod schema_registry;
pub mod wire_frame;

pub use schema_registry::*;
pub use wire_frame::*;
