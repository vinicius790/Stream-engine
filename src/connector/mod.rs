//! Conectores e modelos locais. `kafka_protocol` e `iceberg_sink` são
//! simulações; os adaptadores de broker/catalog real são opt-in via features.

pub mod backfill_hybrid;
pub mod cdc_debezium;
pub mod dlq_router;
pub mod http_webhook;
#[cfg(feature = "lakehouse")]
pub mod iceberg_rest;
pub mod iceberg_sink;
#[cfg(feature = "kafka")]
pub mod kafka;
pub mod kafka_protocol;
pub mod lookup_cache;
