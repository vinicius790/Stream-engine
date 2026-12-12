//! Metadados do arquivo (footer) e limites de leitura.
//!
//! Layout do footer:
//!
//! ```text
//! [versão u16][n_colunas u32][campos: nome(u32+bytes) tipo u8 anulável u8]
//! [n_grupos u32][por grupo: linhas u32, por coluna:
//!    offset u64, tamanho u64, crc u32, encoding u8, nulos u32,
//!    flag_stats u8, (min, max em formato plain)]
//! ```

use super::codec::{put_plain, put_u32, read_plain, ColumnStats, Dec, Encoding};
use super::error::{FormatError, Result};
use super::schema::{DataType, Field, Schema, Value};

/// Versão do formato gravada no footer.
pub const FORMAT_VERSION: u16 = 1;

/// Limites de memória e tamanho aplicados na leitura (e respeitados na escrita).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReadLimits {
    /// Tamanho máximo do footer, em bytes.
    pub max_footer_bytes: usize,
    /// Tamanho máximo de um column chunk, em bytes.
    pub max_chunk_bytes: usize,
    /// Número máximo de colunas.
    pub max_columns: usize,
    /// Número máximo de row groups.
    pub max_row_groups: usize,
    /// Número máximo de linhas por row group.
    pub max_rows_per_group: usize,
    /// Tamanho máximo de uma string, em bytes.
    pub max_string_bytes: usize,
}

impl Default for ReadLimits {
    fn default() -> Self {
        Self {
            max_footer_bytes: 16 << 20,
            max_chunk_bytes: 64 << 20,
            max_columns: super::schema::MAX_COLUMNS,
            max_row_groups: 1 << 20,
            max_rows_per_group: 1 << 20,
            max_string_bytes: 1 << 20,
        }
    }
}

/// Metadados de um column chunk.
#[derive(Debug, Clone, PartialEq)]
pub struct ColumnChunkMeta {
    /// Posição do chunk no arquivo.
    pub offset: u64,
    /// Tamanho do chunk, em bytes.
    pub length: u64,
    /// CRC32 do conteúdo do chunk.
    pub crc: u32,
    /// Codificação usada.
    pub encoding: Encoding,
    /// Estatísticas do chunk.
    pub stats: ColumnStats,
}

/// Metadados de um row group.
#[derive(Debug, Clone, PartialEq)]
pub struct RowGroupMeta {
    /// Número de linhas.
    pub num_rows: usize,
    /// Um chunk por coluna, na ordem do esquema.
    pub columns: Vec<ColumnChunkMeta>,
}

/// Metadados completos do arquivo.
#[derive(Debug, Clone, PartialEq)]
pub struct FileMeta {
    /// Esquema do arquivo.
    pub schema: Schema,
    /// Row groups, em ordem de gravação.
    pub row_groups: Vec<RowGroupMeta>,
}

impl FileMeta {
    /// Total de linhas (saturado).
    pub fn total_rows(&self) -> u64 {
        self.row_groups
            .iter()
            .fold(0u64, |a, g| a.saturating_add(g.num_rows as u64))
    }
}

/// Serializa o footer.
pub(super) fn encode_footer(meta: &FileMeta) -> Result<Vec<u8>> {
    let mut o = Vec::new();
    o.extend_from_slice(&FORMAT_VERSION.to_le_bytes());
    put_u32(&mut o, meta.schema.len())?;
    for f in meta.schema.fields() {
        put_u32(&mut o, f.name.len())?;
        o.extend_from_slice(f.name.as_bytes());
        o.push(f.dtype.tag());
        o.push(u8::from(f.nullable));
    }
    put_u32(&mut o, meta.row_groups.len())?;
    for g in &meta.row_groups {
        put_u32(&mut o, g.num_rows)?;
        for c in &g.columns {
            o.extend_from_slice(&c.offset.to_le_bytes());
            o.extend_from_slice(&c.length.to_le_bytes());
            o.extend_from_slice(&c.crc.to_le_bytes());
            o.push(c.encoding.tag());
            o.extend_from_slice(&c.stats.null_count.to_le_bytes());
            match (&c.stats.min, &c.stats.max) {
                (Some(a), Some(b)) => {
                    o.push(1);
                    for v in [a, b] {
                        let t = v
                            .data_type()
                            .ok_or_else(|| FormatError::Corrupt("estatística nula".into()))?;
                        put_plain(t, v, &mut o)?;
                    }
                }
                _ => o.push(0),
            }
        }
    }
    Ok(o)
}

fn read_stat(dtype: DataType, d: &mut Dec<'_>, max_string: usize) -> Result<Value> {
    let v = read_plain(dtype, 1, d, max_string)?
        .into_iter()
        .next()
        .ok_or_else(|| FormatError::Corrupt("estatística ausente".into()))?;
    if matches!(v, Value::Float64(x) if x.is_nan()) {
        return Err(FormatError::Corrupt("estatística NaN".into()));
    }
    Ok(v)
}

/// Interpreta e valida o footer. `data_end` é o offset onde começa o footer.
pub(super) fn decode_footer(buf: &[u8], limits: &ReadLimits, data_end: u64) -> Result<FileMeta> {
    let mut d = Dec::new(buf);
    let ver = d.u16()?;
    if ver != FORMAT_VERSION {
        return Err(FormatError::Corrupt(format!("versão não suportada: {ver}")));
    }
    let ncols = d.u32()? as usize;
    if ncols > limits.max_columns {
        return Err(FormatError::LimitExceeded(format!(
            "{ncols} colunas excedem o limite {}",
            limits.max_columns
        )));
    }
    let mut fields = Vec::new();
    for _ in 0..ncols {
        let name = d.string(super::schema::MAX_NAME_BYTES)?;
        let dtype = DataType::from_tag(d.u8()?)?;
        let nullable = match d.u8()? {
            0 => false,
            1 => true,
            b => return Err(FormatError::Corrupt(format!("flag anulável inválida: {b}"))),
        };
        fields.push(Field::new(name, dtype, nullable));
    }
    let schema = Schema::new(fields).map_err(|e| FormatError::Corrupt(e.to_string()))?;
    let ngroups = d.u32()? as usize;
    if ngroups > limits.max_row_groups {
        return Err(FormatError::LimitExceeded(format!(
            "{ngroups} row groups excedem o limite {}",
            limits.max_row_groups
        )));
    }
    let mut row_groups = Vec::new();
    for g in 0..ngroups {
        let rows = d.u32()? as usize;
        if rows == 0 || rows > limits.max_rows_per_group {
            return Err(FormatError::Corrupt(format!(
                "row group {g} com {rows} linhas"
            )));
        }
        let mut columns = Vec::new();
        for f in schema.fields() {
            let offset = d.u64()?;
            let length = d.u64()?;
            let crc = d.u32()?;
            let encoding = Encoding::from_tag(d.u8()?)?;
            let null_count = d.u32()?;
            if null_count as usize > rows || (null_count > 0 && !f.nullable) {
                return Err(FormatError::Corrupt(format!(
                    "contagem de nulos inválida em {}",
                    f.name
                )));
            }
            let (min, max) = match d.u8()? {
                0 => (None, None),
                1 => (
                    Some(read_stat(f.dtype, &mut d, limits.max_string_bytes)?),
                    Some(read_stat(f.dtype, &mut d, limits.max_string_bytes)?),
                ),
                b => return Err(FormatError::Corrupt(format!("flag de stats inválida: {b}"))),
            };
            let end = offset
                .checked_add(length)
                .ok_or_else(|| FormatError::Corrupt("offset+tamanho estoura".into()))?;
            if offset < super::MAGIC.len() as u64 || end > data_end {
                return Err(FormatError::Corrupt(format!(
                    "chunk fora da região de dados (coluna {})",
                    f.name
                )));
            }
            if length > limits.max_chunk_bytes as u64 {
                return Err(FormatError::LimitExceeded(format!(
                    "chunk de {length} bytes excede {}",
                    limits.max_chunk_bytes
                )));
            }
            columns.push(ColumnChunkMeta {
                offset,
                length,
                crc,
                encoding,
                stats: ColumnStats {
                    null_count,
                    min,
                    max,
                },
            });
        }
        row_groups.push(RowGroupMeta {
            num_rows: rows,
            columns,
        });
    }
    if d.remaining() != 0 {
        return Err(FormatError::Corrupt("bytes sobrando no footer".into()));
    }
    Ok(FileMeta { schema, row_groups })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample() -> FileMeta {
        let schema = Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("nome", DataType::Utf8, true),
        ])
        .unwrap();
        let chunk = |off: u64, stats: ColumnStats| ColumnChunkMeta {
            offset: off,
            length: 10,
            crc: 77,
            encoding: Encoding::Plain,
            stats,
        };
        FileMeta {
            schema,
            row_groups: vec![RowGroupMeta {
                num_rows: 5,
                columns: vec![
                    chunk(
                        4,
                        ColumnStats {
                            null_count: 0,
                            min: Some(Value::Int64(1)),
                            max: Some(Value::Int64(9)),
                        },
                    ),
                    chunk(
                        14,
                        ColumnStats {
                            null_count: 2,
                            min: None,
                            max: None,
                        },
                    ),
                ],
            }],
        }
    }

    #[test]
    fn footer_roundtrip() {
        let m = sample();
        let b = encode_footer(&m).unwrap();
        let back = decode_footer(&b, &ReadLimits::default(), 100).unwrap();
        assert_eq!(back, m);
        assert_eq!(back.total_rows(), 5);
    }

    #[test]
    fn rejects_every_truncation() {
        let b = encode_footer(&sample()).unwrap();
        for n in 0..b.len() {
            assert!(decode_footer(&b[..n], &ReadLimits::default(), 100).is_err());
        }
    }

    #[test]
    fn rejects_chunk_out_of_bounds() {
        let b = encode_footer(&sample()).unwrap();
        // data_end pequeno demais: chunk 2 termina em 24.
        assert!(decode_footer(&b, &ReadLimits::default(), 20).is_err());
        let mut m = sample();
        m.row_groups[0].columns[0].offset = 1;
        let b = encode_footer(&m).unwrap();
        assert!(decode_footer(&b, &ReadLimits::default(), 100).is_err());
        let mut m = sample();
        m.row_groups[0].columns[0].offset = u64::MAX;
        let b = encode_footer(&m).unwrap();
        assert!(decode_footer(&b, &ReadLimits::default(), 100).is_err());
    }

    #[test]
    fn enforces_limits() {
        let b = encode_footer(&sample()).unwrap();
        let l = ReadLimits {
            max_columns: 1,
            ..ReadLimits::default()
        };
        assert!(matches!(
            decode_footer(&b, &l, 100),
            Err(FormatError::LimitExceeded(_))
        ));
        let l = ReadLimits {
            max_rows_per_group: 3,
            ..ReadLimits::default()
        };
        assert!(decode_footer(&b, &l, 100).is_err());
        let l = ReadLimits {
            max_chunk_bytes: 5,
            ..ReadLimits::default()
        };
        assert!(decode_footer(&b, &l, 100).is_err());
        let l = ReadLimits {
            max_row_groups: 0,
            ..ReadLimits::default()
        };
        assert!(decode_footer(&b, &l, 100).is_err());
    }

    #[test]
    fn rejects_bad_version_and_trailing() {
        let mut b = encode_footer(&sample()).unwrap();
        b[0] = 9;
        assert!(decode_footer(&b, &ReadLimits::default(), 100).is_err());
        let mut b = encode_footer(&sample()).unwrap();
        b.push(0);
        assert!(decode_footer(&b, &ReadLimits::default(), 100).is_err());
    }

    #[test]
    fn rejects_nulls_in_non_nullable() {
        let mut m = sample();
        m.row_groups[0].columns[0].stats.null_count = 1;
        let b = encode_footer(&m).unwrap();
        assert!(decode_footer(&b, &ReadLimits::default(), 100).is_err());
    }
}
