//! Fontes: arquivo NDJSON, socket TCP e tópico in-memory Kafka-like.

mod file;
mod memory;
mod socket;

pub use file::FileSource;
pub use memory::{InMemoryTopic, MemorySource, TopicMessage};
pub use socket::{
    MalformedPolicy, SocketOptions, SocketSource, DEFAULT_MAX_LINE_BYTES, WATERMARK_MAX,
};

use crate::error::Result;
use crate::types::{Record, StreamElement};

/// Fonte de elementos (records, watermarks e barreiras) consumida pelo pipeline.
pub trait Source<K, V> {
    /// Próximo elemento; `Ok(None)` indica fim do stream.
    fn next_element(&mut self) -> Result<Option<StreamElement<K, V>>>;
    /// Nome legível da fonte (para logs).
    fn name(&self) -> &str;
}

/// Consome a fonte até o fim e devolve só os records (watermarks/barreiras são descartados).
pub fn drain_records<K, V, S: Source<K, V>>(source: &mut S) -> Result<Vec<Record<K, V>>> {
    let mut out = Vec::new();
    while let Some(el) = source.next_element()? {
        if let StreamElement::Record(r) = el {
            out.push(r);
        }
    }
    Ok(out)
}
