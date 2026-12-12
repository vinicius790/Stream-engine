//! Formato colunar SEF (Stream Engine Format), inspirado no Parquet.
//!
//! Layout do arquivo:
//!
//! ```text
//! MAGIC "SEF1"
//! row group 0: chunk(col 0) chunk(col 1) ...
//! row group 1: ...
//! footer (esquema + metadados dos row groups, com CRC32 por chunk)
//! footer_len u32 | footer_crc u32 | MAGIC "SEF1"
//! ```
//!
//! Cada coluna de um row group é gravada como um chunk com bitmap de nulos,
//! codificação `plain`, dicionário (escolhido por cardinalidade) ou RLE
//! (booleanos e índices do dicionário) e estatísticas min/max/nulos no footer.
//! O leitor faz projeção de colunas e poda row groups por estatísticas
//! (`=`, `<`, `>`, `between`), validando magic, truncamento, CRCs e limites.
//!
//! ```text
//! let mut w = SefWriter::new(Vec::new(), schema, WriterOptions::default())?;
//! w.write_row(&[Value::Int64(1)])?;
//! let (bytes, _meta) = w.finish()?;
//! let mut r = SefReader::open(std::io::Cursor::new(bytes))?;
//! let res = r.scan(&ScanOptions::default())?;
//! ```

mod codec;
mod error;
mod meta;
mod predicate;
mod reader;
mod schema;
mod writer;

pub use codec::{ColumnStats, Encoding};
pub use error::{FormatError, Result};
pub use meta::{ColumnChunkMeta, FileMeta, ReadLimits, RowGroupMeta, FORMAT_VERSION};
pub use predicate::{Op, Predicate};
pub use reader::{ScanOptions, ScanResult, ScanStats, SefReader};
pub use schema::{Batch, Column, DataType, Field, Schema, Value, MAX_COLUMNS, MAX_NAME_BYTES};
pub use writer::{SefWriter, WriterOptions};

/// Magic de 4 bytes no início e no fim do arquivo.
pub const MAGIC: &[u8; 4] = b"SEF1";
