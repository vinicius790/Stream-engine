//! Escritor SEF: acumula linhas em row groups e grava chunks e footer.

use super::codec::{encode_chunk, EncodeOpts};
use super::error::{FormatError, Result};
use super::meta::{encode_footer, ColumnChunkMeta, FileMeta, ReadLimits, RowGroupMeta};
use super::schema::{Schema, Value};
use super::MAGIC;
use std::io::Write;

/// Opções do escritor.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WriterOptions {
    /// Linhas por row group (limita a memória do buffer).
    pub row_group_size: usize,
    /// Permite codificação por dicionário.
    pub allow_dictionary: bool,
    /// Cardinalidade máxima do dicionário.
    pub max_dictionary: usize,
    /// Tamanho máximo de strings em min/max; acima disso as stats são omitidas.
    pub max_stat_bytes: usize,
    /// Limites que o arquivo gerado deve respeitar.
    pub limits: ReadLimits,
}

impl Default for WriterOptions {
    fn default() -> Self {
        Self {
            row_group_size: 65_536,
            allow_dictionary: true,
            max_dictionary: 4096,
            max_stat_bytes: 64,
            limits: ReadLimits::default(),
        }
    }
}

/// Escritor de arquivos SEF sobre qualquer `Write`.
#[derive(Debug)]
pub struct SefWriter<W: Write> {
    out: W,
    schema: Schema,
    opts: WriterOptions,
    pos: u64,
    columns: Vec<Vec<Value>>,
    buffered: usize,
    groups: Vec<RowGroupMeta>,
}

impl<W: Write> SefWriter<W> {
    /// Cria o escritor e grava o magic inicial.
    pub fn new(mut out: W, schema: Schema, opts: WriterOptions) -> Result<Self> {
        if opts.row_group_size == 0 || opts.row_group_size > opts.limits.max_rows_per_group {
            return Err(FormatError::InvalidArgument(
                "row_group_size fora de 1..=max_rows_per_group".into(),
            ));
        }
        if schema.len() > opts.limits.max_columns {
            return Err(FormatError::LimitExceeded("colunas demais".into()));
        }
        out.write_all(MAGIC)?;
        let columns = vec![Vec::new(); schema.len()];
        Ok(Self {
            out,
            schema,
            opts,
            pos: MAGIC.len() as u64,
            columns,
            buffered: 0,
            groups: Vec::new(),
        })
    }

    /// Adiciona uma linha, validando tipos, nulos e tamanho de strings.
    pub fn write_row(&mut self, row: &[Value]) -> Result<()> {
        if row.len() != self.schema.len() {
            return Err(FormatError::Schema(format!(
                "linha com {} valores, esquema tem {}",
                row.len(),
                self.schema.len()
            )));
        }
        for (f, v) in self.schema.fields().iter().zip(row) {
            match v.data_type() {
                None if !f.nullable => {
                    return Err(FormatError::Schema(format!(
                        "nulo em coluna não anulável {}",
                        f.name
                    )))
                }
                Some(t) if t != f.dtype => {
                    return Err(FormatError::TypeMismatch(format!(
                        "coluna {} é {:?}, valor é {v:?}",
                        f.name, f.dtype
                    )))
                }
                _ => {}
            }
            if matches!(v, Value::Utf8(s) if s.len() > self.opts.limits.max_string_bytes) {
                return Err(FormatError::LimitExceeded(format!(
                    "string longa demais na coluna {}",
                    f.name
                )));
            }
        }
        for (col, v) in self.columns.iter_mut().zip(row) {
            col.push(v.clone());
        }
        self.buffered += 1;
        if self.buffered >= self.opts.row_group_size {
            self.flush_group()?;
        }
        Ok(())
    }

    /// Linhas gravadas em row groups mais as ainda em buffer.
    pub fn rows_written(&self) -> u64 {
        let done: u64 = self.groups.iter().map(|g| g.num_rows as u64).sum();
        done.saturating_add(self.buffered as u64)
    }

    fn flush_group(&mut self) -> Result<()> {
        if self.buffered == 0 {
            return Ok(());
        }
        if self.groups.len() >= self.opts.limits.max_row_groups {
            return Err(FormatError::LimitExceeded("row groups demais".into()));
        }
        let eo = EncodeOpts {
            allow_dictionary: self.opts.allow_dictionary,
            max_dictionary: self.opts.max_dictionary,
            max_stat_bytes: self.opts.max_stat_bytes,
        };
        let mut metas = Vec::with_capacity(self.columns.len());
        for (f, col) in self.schema.fields().iter().zip(&self.columns) {
            let (bytes, encoding, stats) = encode_chunk(f.dtype, col, &eo)?;
            if bytes.len() > self.opts.limits.max_chunk_bytes {
                return Err(FormatError::LimitExceeded(format!(
                    "chunk da coluna {} excede max_chunk_bytes",
                    f.name
                )));
            }
            let length = bytes.len() as u64;
            self.out.write_all(&bytes)?;
            metas.push(ColumnChunkMeta {
                offset: self.pos,
                length,
                crc: crc32fast::hash(&bytes),
                encoding,
                stats,
            });
            self.pos = self
                .pos
                .checked_add(length)
                .ok_or_else(|| FormatError::LimitExceeded("arquivo grande demais".into()))?;
        }
        self.groups.push(RowGroupMeta {
            num_rows: self.buffered,
            columns: metas,
        });
        for c in &mut self.columns {
            *c = Vec::new();
        }
        self.buffered = 0;
        Ok(())
    }

    /// Descarrega o último row group, grava footer e trailer; devolve o
    /// escritor subjacente e os metadados.
    pub fn finish(mut self) -> Result<(W, FileMeta)> {
        self.flush_group()?;
        let meta = FileMeta {
            schema: self.schema,
            row_groups: self.groups,
        };
        let footer = encode_footer(&meta)?;
        if footer.len() > self.opts.limits.max_footer_bytes {
            return Err(FormatError::LimitExceeded("footer excede o limite".into()));
        }
        let len = u32::try_from(footer.len())
            .map_err(|_| FormatError::LimitExceeded("footer não cabe em u32".into()))?;
        self.out.write_all(&footer)?;
        self.out.write_all(&len.to_le_bytes())?;
        self.out
            .write_all(&crc32fast::hash(&footer).to_le_bytes())?;
        self.out.write_all(MAGIC)?;
        self.out.flush()?;
        Ok((self.out, meta))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::format::schema::{DataType, Field};

    fn schema() -> Schema {
        Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("s", DataType::Utf8, true),
        ])
        .unwrap()
    }

    fn row(i: i64) -> Vec<Value> {
        vec![Value::Int64(i), Value::Utf8(format!("v{}", i % 2))]
    }

    #[test]
    fn splits_row_groups_and_frames_file() {
        let o = WriterOptions {
            row_group_size: 4,
            ..WriterOptions::default()
        };
        let mut w = SefWriter::new(Vec::new(), schema(), o).unwrap();
        for i in 0..10 {
            w.write_row(&row(i)).unwrap();
        }
        assert_eq!(w.rows_written(), 10);
        let (bytes, meta) = w.finish().unwrap();
        assert_eq!(meta.row_groups.len(), 3);
        assert_eq!(meta.total_rows(), 10);
        assert_eq!(&bytes[..4], MAGIC);
        assert_eq!(&bytes[bytes.len() - 4..], MAGIC);
    }

    #[test]
    fn empty_file_is_valid_framing() {
        let w = SefWriter::new(Vec::new(), schema(), WriterOptions::default()).unwrap();
        let (bytes, meta) = w.finish().unwrap();
        assert!(meta.row_groups.is_empty());
        assert_eq!(&bytes[bytes.len() - 4..], MAGIC);
    }

    #[test]
    fn rejects_bad_rows() {
        let mut w = SefWriter::new(Vec::new(), schema(), WriterOptions::default()).unwrap();
        assert!(w.write_row(&[Value::Int64(1)]).is_err());
        assert!(w.write_row(&[Value::Null, Value::Null]).is_err());
        assert!(w.write_row(&[Value::Bool(true), Value::Null]).is_err());
        assert_eq!(w.rows_written(), 0);
        assert!(w.write_row(&[Value::Int64(1), Value::Null]).is_ok());
    }

    #[test]
    fn rejects_bad_options_and_long_strings() {
        let o = WriterOptions {
            row_group_size: 0,
            ..WriterOptions::default()
        };
        assert!(SefWriter::new(Vec::new(), schema(), o).is_err());
        let mut o = WriterOptions::default();
        o.limits.max_string_bytes = 3;
        let mut w = SefWriter::new(Vec::new(), schema(), o).unwrap();
        let r = w.write_row(&[Value::Int64(1), Value::Utf8("abcd".into())]);
        assert!(matches!(r, Err(FormatError::LimitExceeded(_))));
    }

    #[test]
    fn enforces_row_group_and_chunk_limits() {
        let mut o = WriterOptions {
            row_group_size: 1,
            ..WriterOptions::default()
        };
        o.limits.max_row_groups = 1;
        let mut w = SefWriter::new(Vec::new(), schema(), o).unwrap();
        w.write_row(&row(1)).unwrap();
        assert!(w.write_row(&row(2)).is_err());
        let mut o = WriterOptions::default();
        o.limits.max_chunk_bytes = 4;
        let mut w = SefWriter::new(Vec::new(), schema(), o).unwrap();
        w.write_row(&row(1)).unwrap();
        assert!(w.finish().is_err());
    }
}
