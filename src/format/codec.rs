//! Codificação e decodificação de column chunks (plain, dicionário e RLE).
//!
//! Layout de um chunk:
//!
//! ```text
//! [flag_nulos u8][bitmap ceil(linhas/8) se flag=1][encoding u8][corpo]
//! ```
//!
//! O bitmap marca com bit 1 as linhas válidas (não nulas); o corpo contém
//! apenas os valores não nulos.

use super::error::{FormatError, Result};
use super::schema::{DataType, Field, Value};
use std::collections::HashMap;

/// Codificação do corpo de um chunk.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Encoding {
    /// Valores sequenciais sem compressão.
    Plain,
    /// Dicionário de valores distintos + índices em RLE.
    Dictionary,
    /// Run-length encoding (booleanos).
    Rle,
}

impl Encoding {
    /// Tag de 1 byte.
    pub fn tag(self) -> u8 {
        match self {
            Encoding::Plain => 0,
            Encoding::Dictionary => 1,
            Encoding::Rle => 2,
        }
    }

    /// Converte uma tag na codificação correspondente.
    pub fn from_tag(tag: u8) -> Result<Self> {
        match tag {
            0 => Ok(Encoding::Plain),
            1 => Ok(Encoding::Dictionary),
            2 => Ok(Encoding::Rle),
            t => Err(FormatError::Corrupt(format!(
                "codificação desconhecida: {t}"
            ))),
        }
    }
}

/// Estatísticas de um column chunk.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct ColumnStats {
    /// Quantidade de nulos.
    pub null_count: u32,
    /// Menor valor não nulo (ignora NaN); `None` se indisponível.
    pub min: Option<Value>,
    /// Maior valor não nulo (ignora NaN); `None` se indisponível.
    pub max: Option<Value>,
}

/// Parâmetros de codificação.
#[derive(Debug, Clone, Copy)]
pub(super) struct EncodeOpts {
    pub allow_dictionary: bool,
    pub max_dictionary: usize,
    pub max_stat_bytes: usize,
}

/// Cursor com checagem de limites sobre um buffer.
pub(super) struct Dec<'a> {
    buf: &'a [u8],
    pos: usize,
}

impl<'a> Dec<'a> {
    pub(super) fn new(buf: &'a [u8]) -> Self {
        Self { buf, pos: 0 }
    }

    pub(super) fn remaining(&self) -> usize {
        self.buf.len().saturating_sub(self.pos)
    }

    pub(super) fn take(&mut self, n: usize) -> Result<&'a [u8]> {
        if n > self.remaining() {
            return Err(FormatError::Truncated(format!(
                "esperados {n} bytes, restam {}",
                self.remaining()
            )));
        }
        let s = &self.buf[self.pos..self.pos + n];
        self.pos += n;
        Ok(s)
    }

    pub(super) fn u8(&mut self) -> Result<u8> {
        Ok(self.take(1)?[0])
    }

    pub(super) fn u16(&mut self) -> Result<u16> {
        let b = self.take(2)?;
        Ok(u16::from_le_bytes([b[0], b[1]]))
    }

    pub(super) fn u32(&mut self) -> Result<u32> {
        let b = self.take(4)?;
        Ok(u32::from_le_bytes([b[0], b[1], b[2], b[3]]))
    }

    pub(super) fn u64(&mut self) -> Result<u64> {
        let b = self.take(8)?;
        Ok(u64::from_le_bytes([
            b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7],
        ]))
    }

    pub(super) fn varint(&mut self) -> Result<u64> {
        let mut v: u64 = 0;
        for i in 0..10u32 {
            let b = self.u8()?;
            let low = u64::from(b & 0x7f);
            if i == 9 && low > 1 {
                return Err(FormatError::Corrupt("varint excede 64 bits".into()));
            }
            v |= low << (7 * i);
            if b & 0x80 == 0 {
                return Ok(v);
            }
        }
        Err(FormatError::Corrupt("varint sem terminador".into()))
    }

    pub(super) fn string(&mut self, max: usize) -> Result<String> {
        let n = self.u32()? as usize;
        if n > max {
            return Err(FormatError::LimitExceeded(format!(
                "string de {n} bytes excede o limite de {max}"
            )));
        }
        let b = self.take(n)?;
        String::from_utf8(b.to_vec())
            .map_err(|_| FormatError::Corrupt("string UTF-8 inválida".into()))
    }
}

/// Escreve um `usize` como `u32` LE, falhando se não couber.
pub(super) fn put_u32(out: &mut Vec<u8>, n: usize) -> Result<()> {
    let v = u32::try_from(n)
        .map_err(|_| FormatError::LimitExceeded(format!("valor {n} não cabe em u32")))?;
    out.extend_from_slice(&v.to_le_bytes());
    Ok(())
}

fn put_varint(out: &mut Vec<u8>, mut v: u64) {
    loop {
        let b = (v & 0x7f) as u8;
        v >>= 7;
        if v == 0 {
            out.push(b);
            return;
        }
        out.push(b | 0x80);
    }
}

/// Escreve um valor em formato plain.
pub(super) fn put_plain(dtype: DataType, v: &Value, out: &mut Vec<u8>) -> Result<()> {
    match (dtype, v) {
        (DataType::Int64, Value::Int64(x)) => out.extend_from_slice(&x.to_le_bytes()),
        (DataType::Float64, Value::Float64(x)) => out.extend_from_slice(&x.to_bits().to_le_bytes()),
        (DataType::Bool, Value::Bool(b)) => out.push(u8::from(*b)),
        (DataType::Utf8, Value::Utf8(s)) => {
            put_u32(out, s.len())?;
            out.extend_from_slice(s.as_bytes());
        }
        _ => {
            return Err(FormatError::TypeMismatch(format!(
                "valor {v:?} incompatível com {dtype:?}"
            )))
        }
    }
    Ok(())
}

/// Lê `n` valores plain, validando o tamanho antes de alocar.
pub(super) fn read_plain(
    dtype: DataType,
    n: usize,
    d: &mut Dec<'_>,
    max_string: usize,
) -> Result<Vec<Value>> {
    let min_bytes = match dtype {
        DataType::Int64 | DataType::Float64 => 8,
        DataType::Bool => 1,
        DataType::Utf8 => 4,
    };
    if n.checked_mul(min_bytes).is_none_or(|t| t > d.remaining()) {
        return Err(FormatError::Truncated(format!(
            "{n} valores não cabem nos {} bytes restantes",
            d.remaining()
        )));
    }
    let mut out = Vec::with_capacity(n);
    for _ in 0..n {
        out.push(match dtype {
            DataType::Int64 => Value::Int64(d.u64()? as i64),
            DataType::Float64 => Value::Float64(f64::from_bits(d.u64()?)),
            DataType::Bool => match d.u8()? {
                0 => Value::Bool(false),
                1 => Value::Bool(true),
                b => return Err(FormatError::Corrupt(format!("booleano inválido: {b}"))),
            },
            DataType::Utf8 => Value::Utf8(d.string(max_string)?),
        });
    }
    Ok(out)
}

fn rle_encode(seq: &[u64]) -> Result<Vec<u8>> {
    let mut runs: Vec<(u64, u64)> = Vec::new();
    for &v in seq {
        match runs.last_mut() {
            Some((len, val)) if *val == v => *len += 1,
            _ => runs.push((1, v)),
        }
    }
    let mut out = Vec::new();
    put_u32(&mut out, runs.len())?;
    for (len, val) in runs {
        put_varint(&mut out, len);
        put_varint(&mut out, val);
    }
    Ok(out)
}

fn rle_decode(d: &mut Dec<'_>, n: usize) -> Result<Vec<u64>> {
    let runs = d.u32()? as usize;
    if runs > n {
        return Err(FormatError::Corrupt(format!(
            "{runs} runs para {n} valores"
        )));
    }
    let mut out = Vec::with_capacity(n);
    for _ in 0..runs {
        let len = d.varint()?;
        let val = d.varint()?;
        let len = usize::try_from(len).map_err(|_| FormatError::Corrupt("run enorme".into()))?;
        if len == 0 || len > n - out.len() {
            return Err(FormatError::Corrupt("tamanho de run inválido".into()));
        }
        out.resize(out.len() + len, val);
    }
    if out.len() != n {
        return Err(FormatError::Corrupt(format!(
            "RLE decodificou {} valores, esperados {n}",
            out.len()
        )));
    }
    Ok(out)
}

#[derive(Hash, PartialEq, Eq)]
enum DictKey<'a> {
    I(i64),
    S(&'a str),
}

type Dict<'a> = (Vec<&'a Value>, Vec<u64>);

fn build_dict<'a>(nn: &[&'a Value], max: usize) -> Result<Option<Dict<'a>>> {
    let mut map: HashMap<DictKey<'a>, u64> = HashMap::new();
    let mut dict: Vec<&'a Value> = Vec::new();
    let mut idx = Vec::with_capacity(nn.len());
    for &v in nn {
        let key = match v {
            Value::Int64(x) => DictKey::I(*x),
            Value::Float64(x) => DictKey::I(x.to_bits() as i64),
            Value::Utf8(s) => DictKey::S(s.as_str()),
            _ => return Err(FormatError::TypeMismatch(format!("sem dicionário: {v:?}"))),
        };
        let next = dict.len() as u64;
        let id = *map.entry(key).or_insert_with(|| {
            dict.push(v);
            next
        });
        if dict.len() > max {
            return Ok(None);
        }
        idx.push(id);
    }
    Ok(Some((dict, idx)))
}

fn encode_body(dtype: DataType, nn: &[&Value], opts: &EncodeOpts) -> Result<(Encoding, Vec<u8>)> {
    if dtype == DataType::Bool {
        let mut seq = Vec::with_capacity(nn.len());
        for v in nn {
            match v {
                Value::Bool(b) => seq.push(u64::from(*b)),
                other => {
                    return Err(FormatError::TypeMismatch(format!(
                        "esperado Bool, obtido {other:?}"
                    )))
                }
            }
        }
        let rle = rle_encode(&seq)?;
        if rle.len() < nn.len() {
            return Ok((Encoding::Rle, rle));
        }
    } else if opts.allow_dictionary && !nn.is_empty() {
        if let Some((dict, idx)) = build_dict(nn, opts.max_dictionary)? {
            if dict.len().saturating_mul(2) <= nn.len() {
                let mut body = Vec::new();
                put_u32(&mut body, dict.len())?;
                for v in &dict {
                    put_plain(dtype, v, &mut body)?;
                }
                body.extend_from_slice(&rle_encode(&idx)?);
                return Ok((Encoding::Dictionary, body));
            }
        }
    }
    let mut body = Vec::new();
    for v in nn {
        put_plain(dtype, v, &mut body)?;
    }
    Ok((Encoding::Plain, body))
}

fn compute_stats(nn: &[&Value], null_count: usize, opts: &EncodeOpts) -> Result<ColumnStats> {
    let null_count = u32::try_from(null_count)
        .map_err(|_| FormatError::LimitExceeded("nulos demais no chunk".into()))?;
    let mut min: Option<&Value> = None;
    let mut max: Option<&Value> = None;
    for &v in nn {
        if matches!(v, Value::Float64(x) if x.is_nan()) {
            continue;
        }
        if min.is_none_or(|m| v.compare(m) == Some(std::cmp::Ordering::Less)) {
            min = Some(v);
        }
        if max.is_none_or(|m| v.compare(m) == Some(std::cmp::Ordering::Greater)) {
            max = Some(v);
        }
    }
    let too_big = |v: &Value| matches!(v, Value::Utf8(s) if s.len() > opts.max_stat_bytes);
    match (min, max) {
        (Some(a), Some(b)) if !too_big(a) && !too_big(b) => Ok(ColumnStats {
            null_count,
            min: Some(a.clone()),
            max: Some(b.clone()),
        }),
        _ => Ok(ColumnStats {
            null_count,
            min: None,
            max: None,
        }),
    }
}

/// Codifica os valores de uma coluna em um chunk.
pub(super) fn encode_chunk(
    dtype: DataType,
    values: &[Value],
    opts: &EncodeOpts,
) -> Result<(Vec<u8>, Encoding, ColumnStats)> {
    let rows = values.len();
    let nn: Vec<&Value> = values.iter().filter(|v| !v.is_null()).collect();
    let null_count = rows - nn.len();
    let mut out = Vec::new();
    if null_count > 0 {
        out.push(1);
        let mut bm = vec![0u8; rows.div_ceil(8)];
        for (i, v) in values.iter().enumerate() {
            if !v.is_null() {
                bm[i / 8] |= 1 << (i % 8);
            }
        }
        out.extend_from_slice(&bm);
    } else {
        out.push(0);
    }
    let (enc, body) = encode_body(dtype, &nn, opts)?;
    out.push(enc.tag());
    out.extend_from_slice(&body);
    let stats = compute_stats(&nn, null_count, opts)?;
    Ok((out, enc, stats))
}

fn decode_body(
    dtype: DataType,
    enc: Encoding,
    n: usize,
    d: &mut Dec<'_>,
    max_string: usize,
) -> Result<Vec<Value>> {
    match enc {
        Encoding::Plain => read_plain(dtype, n, d, max_string),
        Encoding::Rle => {
            if dtype != DataType::Bool {
                return Err(FormatError::Corrupt("RLE só vale para Bool".into()));
            }
            rle_decode(d, n)?
                .into_iter()
                .map(|v| match v {
                    0 => Ok(Value::Bool(false)),
                    1 => Ok(Value::Bool(true)),
                    o => Err(FormatError::Corrupt(format!("booleano RLE inválido: {o}"))),
                })
                .collect()
        }
        Encoding::Dictionary => {
            if dtype == DataType::Bool {
                return Err(FormatError::Corrupt("dicionário em Bool".into()));
            }
            let dlen = d.u32()? as usize;
            if dlen > n {
                return Err(FormatError::Corrupt("dicionário maior que o chunk".into()));
            }
            let dict = read_plain(dtype, dlen, d, max_string)?;
            let idx = rle_decode(d, n)?;
            idx.into_iter()
                .map(|i| {
                    usize::try_from(i)
                        .ok()
                        .and_then(|i| dict.get(i))
                        .cloned()
                        .ok_or_else(|| FormatError::Corrupt("índice de dicionário inválido".into()))
                })
                .collect()
        }
    }
}

/// Decodifica um chunk em `rows` valores, validando-o contra os metadados.
pub(super) fn decode_chunk(
    field: &Field,
    rows: usize,
    expected_enc: Encoding,
    expected_nulls: u32,
    data: &[u8],
    max_string: usize,
) -> Result<Vec<Value>> {
    let mut d = Dec::new(data);
    let validity: Option<Vec<bool>> = match d.u8()? {
        0 => None,
        1 => {
            if !field.nullable {
                return Err(FormatError::Corrupt(format!(
                    "bitmap de nulos em coluna não anulável {}",
                    field.name
                )));
            }
            let bm = d.take(rows.div_ceil(8))?;
            let bits: Vec<bool> = (0..rows).map(|i| bm[i / 8] >> (i % 8) & 1 == 1).collect();
            if rows & 7 != 0 && bm.last().is_some_and(|b| b >> (rows % 8) != 0) {
                return Err(FormatError::Corrupt("padding do bitmap não-zero".into()));
            }
            Some(bits)
        }
        f => return Err(FormatError::Corrupt(format!("flag de nulos inválida: {f}"))),
    };
    let valid = validity
        .as_ref()
        .map_or(rows, |v| v.iter().filter(|b| **b).count());
    if rows - valid != expected_nulls as usize {
        return Err(FormatError::Corrupt(format!(
            "nulos divergem do footer na coluna {}",
            field.name
        )));
    }
    let enc = Encoding::from_tag(d.u8()?)?;
    if enc != expected_enc {
        return Err(FormatError::Corrupt(format!(
            "codificação do chunk diverge do footer na coluna {}",
            field.name
        )));
    }
    let vals = decode_body(field.dtype, enc, valid, &mut d, max_string)?;
    if d.remaining() != 0 {
        return Err(FormatError::Corrupt("bytes sobrando no chunk".into()));
    }
    let Some(bits) = validity else {
        return Ok(vals);
    };
    let mut it = vals.into_iter();
    Ok(bits
        .into_iter()
        .map(|ok| {
            if ok {
                it.next().unwrap_or(Value::Null)
            } else {
                Value::Null
            }
        })
        .collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    const OPTS: EncodeOpts = EncodeOpts {
        allow_dictionary: true,
        max_dictionary: 16,
        max_stat_bytes: 8,
    };

    fn rt(dtype: DataType, nullable: bool, vals: Vec<Value>) -> (Encoding, ColumnStats) {
        let (bytes, enc, st) = encode_chunk(dtype, &vals, &OPTS).unwrap();
        let f = Field::new("c", dtype, nullable);
        let back = decode_chunk(&f, vals.len(), enc, st.null_count, &bytes, 1024).unwrap();
        assert_eq!(back, vals);
        (enc, st)
    }

    #[test]
    fn varint_roundtrip() {
        for v in [0u64, 1, 127, 128, 300, u64::MAX] {
            let mut b = Vec::new();
            put_varint(&mut b, v);
            assert_eq!(Dec::new(&b).varint().unwrap(), v);
        }
        assert!(Dec::new(&[0x80; 11]).varint().is_err());
        let mut over = vec![0xff; 9];
        over.push(0x02);
        assert!(Dec::new(&over).varint().is_err());
    }

    #[test]
    fn plain_when_high_cardinality() {
        let v: Vec<Value> = (0..40).map(Value::Int64).collect();
        let (enc, st) = rt(DataType::Int64, false, v);
        assert_eq!(enc, Encoding::Plain);
        assert_eq!(st.min, Some(Value::Int64(0)));
        assert_eq!(st.max, Some(Value::Int64(39)));
    }

    #[test]
    fn dictionary_when_low_cardinality() {
        let v: Vec<Value> = (0..40)
            .map(|i| Value::Utf8(format!("k{}", i % 3)))
            .collect();
        let (enc, _) = rt(DataType::Utf8, false, v);
        assert_eq!(enc, Encoding::Dictionary);
        let f: Vec<Value> = (0..40).map(|i| Value::Float64((i % 2) as f64)).collect();
        assert_eq!(rt(DataType::Float64, false, f).0, Encoding::Dictionary);
    }

    #[test]
    fn dictionary_over_cap_falls_back() {
        let v: Vec<Value> = (0..200).map(|i| Value::Int64(i % 20)).collect();
        assert_eq!(rt(DataType::Int64, false, v).0, Encoding::Plain);
    }

    #[test]
    fn bool_rle_and_plain() {
        let mut v = vec![Value::Bool(true); 30];
        v.extend(vec![Value::Bool(false); 30]);
        assert_eq!(rt(DataType::Bool, false, v).0, Encoding::Rle);
        let alt: Vec<Value> = (0..20).map(|i| Value::Bool(i % 2 == 0)).collect();
        assert_eq!(rt(DataType::Bool, false, alt).0, Encoding::Plain);
    }

    #[test]
    fn nulls_and_stats() {
        let v = vec![
            Value::Null,
            Value::Int64(5),
            Value::Null,
            Value::Int64(-3),
            Value::Null,
            Value::Null,
            Value::Null,
            Value::Null,
            Value::Int64(9),
        ];
        let (_, st) = rt(DataType::Int64, true, v);
        assert_eq!(st.null_count, 6);
        assert_eq!(st.min, Some(Value::Int64(-3)));
        assert_eq!(st.max, Some(Value::Int64(9)));
        let (_, st) = rt(DataType::Utf8, true, vec![Value::Null; 3]);
        assert_eq!((st.null_count, st.min), (3, None));
    }

    #[test]
    fn float_nan_ignored_in_stats() {
        let v = vec![
            Value::Float64(f64::NAN),
            Value::Float64(2.0),
            Value::Float64(-1.0),
        ];
        let (bytes, enc, st) = encode_chunk(DataType::Float64, &v, &OPTS).unwrap();
        assert_eq!(st.min, Some(Value::Float64(-1.0)));
        assert_eq!(st.max, Some(Value::Float64(2.0)));
        let f = Field::new("c", DataType::Float64, false);
        let back = decode_chunk(&f, 3, enc, 0, &bytes, 64).unwrap();
        assert!(matches!(back[0], Value::Float64(x) if x.is_nan()));
    }

    #[test]
    fn long_string_stats_omitted() {
        let v = vec![Value::Utf8("x".repeat(100)), Value::Utf8("a".into())];
        let (_, _, st) = encode_chunk(DataType::Utf8, &v, &OPTS).unwrap();
        assert_eq!((st.min, st.max), (None, None));
    }

    #[test]
    fn type_mismatch_rejected() {
        let v = vec![Value::Bool(true)];
        assert!(encode_chunk(DataType::Int64, &v, &OPTS).is_err());
        assert!(encode_chunk(DataType::Bool, &[Value::Int64(1)], &OPTS).is_err());
    }

    #[test]
    fn corrupt_chunks_rejected() {
        let v: Vec<Value> = (0..40).map(|i| Value::Int64(i % 2)).collect();
        let (bytes, enc, _st) = encode_chunk(DataType::Int64, &v, &OPTS).unwrap();
        assert_eq!(enc, Encoding::Dictionary);
        let f = Field::new("c", DataType::Int64, false);
        let dec = |b: &[u8], e: Encoding, n: u32| decode_chunk(&f, 40, e, n, b, 64);
        assert!(dec(&bytes[..bytes.len() - 1], enc, 0).is_err());
        let mut extra = bytes.clone();
        extra.push(0);
        assert!(dec(&extra, enc, 0).is_err());
        assert!(dec(&bytes, Encoding::Plain, 0).is_err());
        assert!(dec(&bytes, enc, 1).is_err());
        let mut bad_flag = bytes.clone();
        bad_flag[0] = 7;
        assert!(dec(&bad_flag, enc, 0).is_err());
        let mut bm = bytes.clone();
        bm[0] = 1;
        assert!(dec(&bm, enc, 0).is_err());
        assert!(dec(&[], enc, 0).is_err());
    }

    #[test]
    fn bad_dictionary_index_and_rle_rejected() {
        // dict_len=1 [7], runs=1 (len 4, idx 5 -> fora do dicionário)
        let mut body = vec![0u8, 1];
        body.extend_from_slice(&1u32.to_le_bytes());
        body.extend_from_slice(&7i64.to_le_bytes());
        body.extend_from_slice(&1u32.to_le_bytes());
        body.extend_from_slice(&[4, 5]);
        let f = Field::new("c", DataType::Int64, false);
        assert!(decode_chunk(&f, 4, Encoding::Dictionary, 0, &body, 64).is_err());
        // run de tamanho zero
        let mut z = vec![0u8, 2];
        z.extend_from_slice(&1u32.to_le_bytes());
        z.extend_from_slice(&[0, 1]);
        let fb = Field::new("b", DataType::Bool, false);
        assert!(decode_chunk(&fb, 1, Encoding::Rle, 0, &z, 64).is_err());
        // RLE em Int64
        assert!(decode_chunk(&f, 1, Encoding::Rle, 0, &z, 64).is_err());
    }

    #[test]
    fn huge_counts_do_not_allocate() {
        let mut d = Dec::new(&[1, 2, 3]);
        assert!(read_plain(DataType::Int64, usize::MAX, &mut d, 10).is_err());
        let mut body = vec![0u8, 0];
        body.extend_from_slice(&u32::MAX.to_le_bytes());
        let f = Field::new("c", DataType::Utf8, false);
        assert!(decode_chunk(&f, 1, Encoding::Plain, 0, &body, 64).is_err());
    }
}
