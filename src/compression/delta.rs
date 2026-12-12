//! Codificação delta e delta-de-delta para séries de `i64` (tipicamente timestamps).
//!
//! Formato: `varint(contagem)` seguido de um varint zigzag por item. Toda a aritmética é
//! `wrapping`, portanto qualquer sequência de `i64` (inclusive `i64::MIN`/`i64::MAX`) faz
//! roundtrip exato.

use crate::compression::error::{CompressionError, Result};
use crate::compression::varint::{write_i64, write_u64, ByteReader};

/// Codifica `values` como deltas consecutivos (o primeiro é relativo a zero).
pub fn delta_encode(values: &[i64]) -> Vec<u8> {
    let mut out = Vec::with_capacity(values.len() + 4);
    write_u64(values.len() as u64, &mut out);
    let mut prev = 0i64;
    for &v in values {
        write_i64(v.wrapping_sub(prev), &mut out);
        prev = v;
    }
    out
}

/// Decodifica o resultado de [`delta_encode`], aceitando no máximo `max_items` itens.
pub fn delta_decode(buf: &[u8], max_items: usize) -> Result<Vec<i64>> {
    let mut r = ByteReader::new(buf);
    let count = r.read_count(max_items)?;
    // Cada item ocupa ao menos 1 byte: evita alocação guiada por contagem forjada.
    if count > r.remaining() {
        return Err(CompressionError::Truncated);
    }
    let mut out = Vec::with_capacity(count);
    let mut prev = 0i64;
    for _ in 0..count {
        prev = prev.wrapping_add(r.read_zigzag()?);
        out.push(prev);
    }
    if !r.is_empty() {
        return Err(CompressionError::Corrupt("bytes excedentes"));
    }
    Ok(out)
}

/// Codifica `values` com delta-de-delta: primeiro valor cru, depois o primeiro delta, depois
/// variações de delta (zero para séries regulares, ocupando 1 byte por item).
pub fn dod_encode(values: &[i64]) -> Vec<u8> {
    let mut out = Vec::with_capacity(values.len() + 4);
    write_u64(values.len() as u64, &mut out);
    let mut prev = 0i64;
    let mut prev_delta = 0i64;
    for (i, &v) in values.iter().enumerate() {
        if i == 0 {
            write_i64(v, &mut out);
        } else {
            let d = v.wrapping_sub(prev);
            write_i64(d.wrapping_sub(prev_delta), &mut out);
            prev_delta = d;
        }
        prev = v;
    }
    out
}

/// Decodifica o resultado de [`dod_encode`], aceitando no máximo `max_items` itens.
pub fn dod_decode(buf: &[u8], max_items: usize) -> Result<Vec<i64>> {
    let mut r = ByteReader::new(buf);
    let count = r.read_count(max_items)?;
    if count > r.remaining() {
        return Err(CompressionError::Truncated);
    }
    let mut out = Vec::with_capacity(count);
    let mut prev = 0i64;
    let mut prev_delta = 0i64;
    for i in 0..count {
        let x = r.read_zigzag()?;
        if i == 0 {
            prev = x;
        } else {
            prev_delta = prev_delta.wrapping_add(x);
            prev = prev.wrapping_add(prev_delta);
        }
        out.push(prev);
    }
    if !r.is_empty() {
        return Err(CompressionError::Corrupt("bytes excedentes"));
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn samples() -> Vec<Vec<i64>> {
        vec![
            vec![],
            vec![0],
            vec![-7],
            vec![i64::MIN],
            vec![i64::MAX],
            vec![i64::MIN, i64::MAX, i64::MIN, 0, i64::MAX, i64::MAX],
            vec![1_700_000_000_000, 1_700_000_001_000, 1_700_000_002_000],
            vec![5, 4, 3, 2, 1, 0, -1],
            (0..500).map(|i| 1_000 + i * 10 + (i % 3)).collect(),
        ]
    }

    #[test]
    fn delta_roundtrip() {
        for s in samples() {
            let e = delta_encode(&s);
            assert_eq!(delta_decode(&e, usize::MAX).unwrap(), s);
        }
    }

    #[test]
    fn dod_roundtrip() {
        for s in samples() {
            let e = dod_encode(&s);
            assert_eq!(dod_decode(&e, usize::MAX).unwrap(), s);
        }
    }

    #[test]
    fn regular_series_is_compact() {
        let s: Vec<i64> = (0..1000).map(|i| 1_700_000_000_000 + i * 1000).collect();
        let d = delta_encode(&s);
        let dd = dod_encode(&s);
        assert!(dd.len() < d.len());
        // 2 bytes de contagem + 7 do primeiro + 2 do primeiro delta + 1 por zero restante.
        assert!(dd.len() < 1100);
        assert!(d.len() < 2200);
    }

    #[test]
    fn empty_encoding_is_one_byte() {
        assert_eq!(delta_encode(&[]), vec![0]);
        assert_eq!(dod_encode(&[]), vec![0]);
    }

    #[test]
    fn decode_errors() {
        assert_eq!(delta_decode(&[], 10), Err(CompressionError::Truncated));
        assert_eq!(dod_decode(&[], 10), Err(CompressionError::Truncated));
        // contagem 3 mas só 1 byte de payload
        assert_eq!(delta_decode(&[3, 2], 10), Err(CompressionError::Truncated));
        // contagem 2 com varint truncado
        assert_eq!(
            delta_decode(&[2, 2, 0x80], 10),
            Err(CompressionError::Truncated)
        );
        // bytes excedentes
        assert!(matches!(
            delta_decode(&[1, 2, 9], 10),
            Err(CompressionError::Corrupt(_))
        ));
        assert!(matches!(
            dod_decode(&[1, 2, 9], 10),
            Err(CompressionError::Corrupt(_))
        ));
    }

    #[test]
    fn max_items_cap() {
        let e = delta_encode(&[1, 2, 3, 4]);
        assert!(matches!(
            delta_decode(&e, 3),
            Err(CompressionError::LimitExceeded { .. })
        ));
        assert_eq!(delta_decode(&e, 4).unwrap().len(), 4);
    }

    #[test]
    fn forged_huge_count_does_not_allocate() {
        let mut b = Vec::new();
        write_u64(u64::MAX, &mut b);
        assert!(delta_decode(&b, usize::MAX).is_err());
        b.clear();
        write_u64(1 << 40, &mut b);
        assert!(dod_decode(&b, usize::MAX).is_err());
    }

    #[test]
    fn truncated_prefixes_never_panic() {
        let s: Vec<i64> = vec![i64::MIN, 5, i64::MAX, 0, 77];
        let d = dod_encode(&s);
        for cut in 0..d.len() {
            assert!(dod_decode(&d[..cut], 100).is_err());
        }
        let e = delta_encode(&s);
        for cut in 0..e.len() {
            assert!(delta_decode(&e[..cut], 100).is_err());
        }
    }
}
