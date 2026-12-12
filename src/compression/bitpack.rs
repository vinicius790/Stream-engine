//! Bit-packing de inteiros pequenos: todos os valores usam a mesma largura mínima de bits.
//!
//! Formato: `varint(contagem)`, 1 byte com a largura (0..=64) e o fluxo de bits (MSB
//! primeiro) com `contagem * largura` bits, preenchido com zeros até o byte.

use crate::compression::bits::{BitReader, BitWriter};
use crate::compression::error::{CompressionError, Result};
use crate::compression::varint::{write_u64, ByteReader};

/// Menor largura de bits (0..=64) capaz de representar todos os `values`.
pub fn required_width(values: &[u64]) -> u8 {
    let or = values.iter().fold(0u64, |a, &v| a | v);
    (64 - or.leading_zeros()) as u8
}

/// Empacota `values` com a largura mínima.
pub fn pack(values: &[u64]) -> Vec<u8> {
    let width = required_width(values);
    let mut out = Vec::new();
    write_u64(values.len() as u64, &mut out);
    out.push(width);
    if width > 0 {
        let mut w = BitWriter::new();
        for &v in values {
            w.write_bits(v, width);
        }
        out.extend_from_slice(&w.finish());
    }
    out
}

/// Desempacota o resultado de [`pack`], aceitando no máximo `max_items` itens.
pub fn unpack(buf: &[u8], max_items: usize) -> Result<Vec<u64>> {
    let mut r = ByteReader::new(buf);
    let count = r.read_count(max_items)?;
    let width = r.read_u8()?;
    if width > 64 {
        return Err(CompressionError::Corrupt("largura de bit-packing inválida"));
    }
    let rest = r.rest();
    if width == 0 {
        if !rest.is_empty() {
            return Err(CompressionError::Corrupt("bytes excedentes"));
        }
        return Ok(vec![0; count]);
    }
    let total_bits =
        count
            .checked_mul(usize::from(width))
            .ok_or(CompressionError::LimitExceeded {
                requested: count as u64,
                limit: max_items as u64,
            })?;
    let need = total_bits.div_ceil(8);
    if rest.len() < need {
        return Err(CompressionError::Truncated);
    }
    if rest.len() > need {
        return Err(CompressionError::Corrupt("bytes excedentes"));
    }
    let mut br = BitReader::new(rest);
    let mut out = Vec::with_capacity(count);
    for _ in 0..count {
        out.push(br.read_bits(width)?);
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn widths() {
        assert_eq!(required_width(&[]), 0);
        assert_eq!(required_width(&[0, 0]), 0);
        assert_eq!(required_width(&[1]), 1);
        assert_eq!(required_width(&[7, 2]), 3);
        assert_eq!(required_width(&[8]), 4);
        assert_eq!(required_width(&[u64::MAX]), 64);
    }

    #[test]
    fn roundtrips() {
        let cases: Vec<Vec<u64>> = vec![
            vec![],
            vec![0],
            vec![0, 0, 0, 0],
            vec![5],
            vec![u64::MAX],
            vec![0, u64::MAX, 1],
            vec![1, 2, 3, 4, 5, 6, 7],
            (0..1000).map(|i| (i * 37 % 100) as u64).collect(),
        ];
        for c in cases {
            let e = pack(&c);
            assert_eq!(unpack(&e, usize::MAX).unwrap(), c);
        }
    }

    #[test]
    fn size_is_tight() {
        let v: Vec<u64> = (0..800).map(|i| (i % 8) as u64).collect();
        let e = pack(&v);
        // 2 bytes de contagem + 1 largura + 800*3/8 = 300 bytes.
        assert_eq!(e.len(), 2 + 1 + 300);
        let z = pack(&[0; 100]);
        assert_eq!(z, vec![100, 0]);
    }

    #[test]
    fn errors() {
        assert_eq!(unpack(&[], 10), Err(CompressionError::Truncated));
        assert_eq!(unpack(&[1], 10), Err(CompressionError::Truncated));
        assert!(matches!(
            unpack(&[1, 65, 0], 10),
            Err(CompressionError::Corrupt(_))
        ));
        // 3 itens de 4 bits => 2 bytes; fornece 1 e 3
        assert_eq!(unpack(&[3, 4, 0xAB], 10), Err(CompressionError::Truncated));
        assert!(matches!(
            unpack(&[3, 4, 0xAB, 0xC0, 0], 10),
            Err(CompressionError::Corrupt(_))
        ));
        assert_eq!(unpack(&[3, 4, 0xAB, 0xC0], 10).unwrap(), vec![10, 11, 12]);
        assert!(matches!(
            unpack(&[2, 0, 1], 10),
            Err(CompressionError::Corrupt(_))
        ));
        assert!(matches!(
            unpack(&[11, 1, 0xFF, 0xFF], 10),
            Err(CompressionError::LimitExceeded { .. })
        ));
    }

    #[test]
    fn forged_count_with_zero_width_is_capped() {
        let mut b = Vec::new();
        write_u64(1 << 40, &mut b);
        b.push(0);
        assert!(matches!(
            unpack(&b, 1000),
            Err(CompressionError::LimitExceeded { .. })
        ));
    }

    #[test]
    fn overflowing_bit_count() {
        let mut b = Vec::new();
        write_u64(u64::MAX / 2, &mut b);
        b.push(64);
        assert!(unpack(&b, usize::MAX).is_err());
    }

    #[test]
    fn truncated_prefixes_error() {
        let v: Vec<u64> = (0..30).map(|i| i * 3).collect();
        let e = pack(&v);
        for cut in 0..e.len() {
            assert!(unpack(&e[..cut], 100).is_err(), "cut={cut}");
        }
    }
}
