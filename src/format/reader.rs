//! Leitor SEF: validação completa, projeção e poda de row groups.

use super::codec::decode_chunk;
use super::error::{FormatError, Result};
use super::meta::{decode_footer, FileMeta, ReadLimits};
use super::predicate::Predicate;
use super::schema::{Batch, Column, Schema, Value};
use super::MAGIC;
use std::io::{Read, Seek, SeekFrom};

/// Tamanho do trailer: `footer_len u32 | footer_crc u32 | magic`.
const TRAILER: u64 = 12;

/// Opções de varredura.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct ScanOptions {
    /// Colunas a devolver (`None` = todas).
    pub projection: Option<Vec<String>>,
    /// Predicados combinados com AND.
    pub predicates: Vec<Predicate>,
}

impl ScanOptions {
    /// Define a projeção.
    pub fn project<S: AsRef<str>>(mut self, cols: &[S]) -> Self {
        self.projection = Some(cols.iter().map(|s| s.as_ref().to_string()).collect());
        self
    }

    /// Adiciona um predicado.
    pub fn filter(mut self, p: Predicate) -> Self {
        self.predicates.push(p);
        self
    }
}

/// Contadores de uma varredura.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct ScanStats {
    /// Row groups lidos.
    pub row_groups_read: usize,
    /// Row groups descartados pelas estatísticas.
    pub row_groups_skipped: usize,
    /// Linhas que satisfazem os predicados.
    pub rows_matched: u64,
}

/// Resultado de [`SefReader::scan`].
#[derive(Debug, Clone, PartialEq, Default)]
pub struct ScanResult {
    /// Um lote por row group com linhas casadas.
    pub batches: Vec<Batch>,
    /// Contadores.
    pub stats: ScanStats,
}

/// Leitor de arquivos SEF sobre qualquer `Read + Seek`.
#[derive(Debug)]
pub struct SefReader<R: Read + Seek> {
    inner: R,
    meta: FileMeta,
    limits: ReadLimits,
}

fn read_at<R: Read + Seek>(r: &mut R, off: u64, n: usize) -> Result<Vec<u8>> {
    r.seek(SeekFrom::Start(off))?;
    let mut buf = vec![0u8; n];
    r.read_exact(&mut buf).map_err(|e| {
        if e.kind() == std::io::ErrorKind::UnexpectedEof {
            FormatError::Truncated(format!("leitura de {n} bytes em {off}"))
        } else {
            FormatError::Io(e)
        }
    })?;
    Ok(buf)
}

fn resolve_cols<S: AsRef<str>>(schema: &Schema, names: &[S]) -> Result<Vec<usize>> {
    names
        .iter()
        .map(|n| {
            schema.index_of(n.as_ref()).ok_or_else(|| {
                FormatError::InvalidArgument(format!("coluna inexistente: {}", n.as_ref()))
            })
        })
        .collect()
}

impl<R: Read + Seek> SefReader<R> {
    /// Abre com os limites padrão.
    pub fn open(inner: R) -> Result<Self> {
        Self::open_with(inner, ReadLimits::default())
    }

    /// Abre validando magic, trailer, CRC e estrutura do footer.
    pub fn open_with(mut inner: R, limits: ReadLimits) -> Result<Self> {
        let len = inner.seek(SeekFrom::End(0))?;
        let min = MAGIC.len() as u64 + TRAILER;
        if len < MAGIC.len() as u64 {
            return Err(FormatError::Truncated("menor que o magic".into()));
        }
        if read_at(&mut inner, 0, MAGIC.len())? != MAGIC {
            return Err(FormatError::BadMagic);
        }
        if len < min {
            return Err(FormatError::Truncated("sem trailer".into()));
        }
        let t = read_at(&mut inner, len - TRAILER, TRAILER as usize)?;
        if &t[8..12] != MAGIC {
            return Err(FormatError::Truncated(
                "magic final ausente (arquivo truncado?)".into(),
            ));
        }
        let flen = u32::from_le_bytes([t[0], t[1], t[2], t[3]]) as usize;
        let fcrc = u32::from_le_bytes([t[4], t[5], t[6], t[7]]);
        if flen > limits.max_footer_bytes {
            return Err(FormatError::LimitExceeded(format!(
                "footer de {flen} bytes excede {}",
                limits.max_footer_bytes
            )));
        }
        let footer_start = (len - TRAILER)
            .checked_sub(flen as u64)
            .filter(|s| *s >= MAGIC.len() as u64)
            .ok_or_else(|| FormatError::Truncated("footer maior que o arquivo".into()))?;
        let fbuf = read_at(&mut inner, footer_start, flen)?;
        if crc32fast::hash(&fbuf) != fcrc {
            return Err(FormatError::Checksum("footer".into()));
        }
        let meta = decode_footer(&fbuf, &limits, footer_start)?;
        Ok(Self {
            inner,
            meta,
            limits,
        })
    }

    /// Metadados do arquivo.
    pub fn meta(&self) -> &FileMeta {
        &self.meta
    }

    /// Esquema do arquivo.
    pub fn schema(&self) -> &Schema {
        &self.meta.schema
    }

    /// Número de row groups.
    pub fn num_row_groups(&self) -> usize {
        self.meta.row_groups.len()
    }

    /// Devolve o leitor subjacente.
    pub fn into_inner(self) -> R {
        self.inner
    }

    fn read_chunk(&mut self, g: usize, c: usize) -> Result<Vec<Value>> {
        let rg =
            self.meta.row_groups.get(g).ok_or_else(|| {
                FormatError::InvalidArgument(format!("row group {g} inexistente"))
            })?;
        let cm = rg
            .columns
            .get(c)
            .ok_or_else(|| FormatError::InvalidArgument(format!("coluna {c} inexistente")))?
            .clone();
        let rows = rg.num_rows;
        let field = self
            .meta
            .schema
            .fields()
            .get(c)
            .ok_or_else(|| FormatError::InvalidArgument(format!("coluna {c} inexistente")))?
            .clone();
        let n = usize::try_from(cm.length)
            .map_err(|_| FormatError::LimitExceeded("chunk enorme".into()))?;
        let buf = read_at(&mut self.inner, cm.offset, n)?;
        if crc32fast::hash(&buf) != cm.crc {
            return Err(FormatError::Checksum(format!(
                "coluna {} do row group {g}",
                field.name
            )));
        }
        decode_chunk(
            &field,
            rows,
            cm.encoding,
            cm.stats.null_count,
            &buf,
            self.limits.max_string_bytes,
        )
    }

    /// Lê um row group inteiro, com projeção opcional por nomes.
    pub fn read_row_group(&mut self, g: usize, projection: Option<&[&str]>) -> Result<Batch> {
        let idx = match projection {
            Some(p) => resolve_cols(&self.meta.schema, p)?,
            None => (0..self.meta.schema.len()).collect(),
        };
        let rows = self
            .meta
            .row_groups
            .get(g)
            .ok_or_else(|| FormatError::InvalidArgument(format!("row group {g} inexistente")))?
            .num_rows;
        let mut columns = Vec::new();
        for c in idx {
            let values = self.read_chunk(g, c)?;
            let field = self.meta.schema.fields()[c].clone();
            columns.push(Column { field, values });
        }
        Ok(Batch {
            num_rows: rows,
            columns,
        })
    }

    /// Varre o arquivo entregando um lote por row group com linhas casadas.
    /// Row groups provadamente sem casamentos (estatísticas) não são lidos.
    pub fn scan_with<F>(&mut self, opts: &ScanOptions, mut sink: F) -> Result<ScanStats>
    where
        F: FnMut(Batch) -> Result<()>,
    {
        let schema = self.meta.schema.clone();
        let proj = match &opts.projection {
            Some(p) => resolve_cols(&schema, p)?,
            None => (0..schema.len()).collect(),
        };
        let mut preds: Vec<(usize, &Predicate)> = Vec::new();
        for p in &opts.predicates {
            let i = schema.index_of(&p.column).ok_or_else(|| {
                FormatError::InvalidArgument(format!("coluna inexistente: {}", p.column))
            })?;
            p.validate(schema.fields()[i].dtype)?;
            preds.push((i, p));
        }
        let mut needed = proj.clone();
        for (i, _) in &preds {
            if !needed.contains(i) {
                needed.push(*i);
            }
        }
        let mut stats = ScanStats::default();
        for g in 0..self.meta.row_groups.len() {
            let rows = self.meta.row_groups[g].num_rows;
            let skip = preds.iter().any(|(i, p)| {
                self.meta.row_groups[g]
                    .columns
                    .get(*i)
                    .is_some_and(|c| p.can_skip(&c.stats, rows))
            });
            if skip {
                stats.row_groups_skipped += 1;
                continue;
            }
            let mut cols: Vec<Option<Vec<Value>>> = vec![None; schema.len()];
            for &c in &needed {
                cols[c] = Some(self.read_chunk(g, c)?);
            }
            stats.row_groups_read += 1;
            let mask: Vec<bool> = (0..rows)
                .map(|r| {
                    preds.iter().all(|(i, p)| {
                        cols[*i]
                            .as_ref()
                            .and_then(|v| v.get(r))
                            .is_some_and(|x| p.matches(x))
                    })
                })
                .collect();
            let matched = mask.iter().filter(|m| **m).count();
            if matched == 0 {
                continue;
            }
            stats.rows_matched += matched as u64;
            let mut columns = Vec::with_capacity(proj.len());
            for &c in &proj {
                let src = cols[c]
                    .as_ref()
                    .ok_or_else(|| FormatError::Corrupt("coluna não decodificada".into()))?;
                let values = src
                    .iter()
                    .zip(&mask)
                    .filter(|(_, m)| **m)
                    .map(|(v, _)| v.clone())
                    .collect();
                columns.push(Column {
                    field: schema.fields()[c].clone(),
                    values,
                });
            }
            sink(Batch {
                num_rows: matched,
                columns,
            })?;
        }
        Ok(stats)
    }

    /// Como [`scan_with`](Self::scan_with), acumulando todos os lotes na memória.
    pub fn scan(&mut self, opts: &ScanOptions) -> Result<ScanResult> {
        let mut batches = Vec::new();
        let stats = self.scan_with(opts, |b| {
            batches.push(b);
            Ok(())
        })?;
        Ok(ScanResult { batches, stats })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::format::schema::{DataType, Field};
    use crate::format::writer::{SefWriter, WriterOptions};
    use std::io::Cursor;

    fn file(n: i64) -> Vec<u8> {
        let schema = Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("tag", DataType::Utf8, true),
        ])
        .unwrap();
        let o = WriterOptions {
            row_group_size: 10,
            ..WriterOptions::default()
        };
        let mut w = SefWriter::new(Vec::new(), schema, o).unwrap();
        for i in 0..n {
            let t = if i % 5 == 0 {
                Value::Null
            } else {
                Value::Utf8(format!("t{}", i % 3))
            };
            w.write_row(&[Value::Int64(i), t]).unwrap();
        }
        w.finish().unwrap().0
    }

    #[test]
    fn roundtrip_full_scan() {
        let mut r = SefReader::open(Cursor::new(file(25))).unwrap();
        assert_eq!(r.num_row_groups(), 3);
        let res = r.scan(&ScanOptions::default()).unwrap();
        assert_eq!(res.stats.rows_matched, 25);
        let ids: Vec<Value> = res
            .batches
            .iter()
            .flat_map(|b| b.column("id").unwrap().values.clone())
            .collect();
        assert_eq!(ids, (0..25).map(Value::Int64).collect::<Vec<_>>());
    }

    #[test]
    fn projection_and_pushdown() {
        let mut r = SefReader::open(Cursor::new(file(100))).unwrap();
        let o = ScanOptions::default()
            .project(&["tag"])
            .filter(Predicate::between("id", Value::Int64(32), Value::Int64(34)));
        let res = r.scan(&o).unwrap();
        assert_eq!(res.stats.row_groups_read, 1);
        assert_eq!(res.stats.row_groups_skipped, 9);
        assert_eq!(res.batches[0].columns.len(), 1);
        assert_eq!(res.batches[0].num_rows, 3);
    }

    #[test]
    fn unknown_column_and_type_errors() {
        let mut r = SefReader::open(Cursor::new(file(5))).unwrap();
        assert!(r.scan(&ScanOptions::default().project(&["zz"])).is_err());
        let p = Predicate::eq("id", Value::Utf8("x".into()));
        assert!(r.scan(&ScanOptions::default().filter(p)).is_err());
        assert!(r.read_row_group(9, None).is_err());
    }

    #[test]
    fn detects_bad_magic_and_truncation() {
        let b = file(30);
        let mut bad = b.clone();
        bad[0] = b'X';
        assert!(matches!(
            SefReader::open(Cursor::new(bad)),
            Err(FormatError::BadMagic)
        ));
        for n in 0..b.len() {
            assert!(SefReader::open(Cursor::new(b[..n].to_vec())).is_err());
        }
    }

    #[test]
    fn detects_crc_mismatch() {
        let mut b = file(30);
        b[10] ^= 0xff;
        let mut r = SefReader::open(Cursor::new(b.clone())).unwrap();
        assert!(matches!(
            r.scan(&ScanOptions::default()),
            Err(FormatError::Checksum(_))
        ));
        let mut b = file(30);
        let n = b.len();
        b[n - 13] ^= 0xff; // último byte do footer
        assert!(matches!(
            SefReader::open(Cursor::new(b)),
            Err(FormatError::Checksum(_))
        ));
    }

    #[test]
    fn enforces_footer_limit() {
        let l = ReadLimits {
            max_footer_bytes: 4,
            ..ReadLimits::default()
        };
        assert!(matches!(
            SefReader::open_with(Cursor::new(file(5)), l),
            Err(FormatError::LimitExceeded(_))
        ));
    }

    #[test]
    fn scan_with_streams_batches() {
        let mut r = SefReader::open(Cursor::new(file(30))).unwrap();
        let mut n = 0;
        let st = r
            .scan_with(&ScanOptions::default(), |b| {
                n += b.num_rows;
                Ok(())
            })
            .unwrap();
        assert_eq!((n, st.row_groups_read), (30, 3));
    }
}
