//! Compressão de `f64` por XOR no estilo Gorilla (Facebook, 2015).
//!
//! Formato: `varint(contagem)` e depois um fluxo de bits (MSB primeiro, padding com zeros):
//!
//! - primeiro valor: 64 bits crus;
//! - valor igual ao anterior (XOR zero): bit `0`;
//! - senão bit `1` e:
//!   - `0` + bits significativos, se cabem na janela (zeros à esquerda/direita) anterior;
//!   - `1` + 5 bits de zeros à esquerda (limitado a 31) + 6 bits de `comprimento - 1` + bits
//!     significativos, definindo uma nova janela.
//!
//! O roundtrip é exato em nível de bits (inclui `NaN` com payload, `-0.0` e infinitos).

use crate::compression::bits::{BitReader, BitWriter};
use crate::compression::error::{CompressionError, Result};
use crate::compression::varint::{write_u64, ByteReader};

/// Codifica uma série de `f64`.
pub fn encode_f64(values: &[f64]) -> Vec<u8> {
    let mut out = Vec::new();
    write_u64(values.len() as u64, &mut out);
    let mut w = BitWriter::new();
    let mut it = values.iter();
    if let Some(first) = it.next() {
        let mut prev = first.to_bits();
        w.write_bits(prev, 64);
        // Janela anterior: (zeros à esquerda, zeros à direita).
        let mut window: Option<(u8, u8)> = None;
        for v in it {
            let cur = v.to_bits();
            let x = cur ^ prev;
            prev = cur;
            if x == 0 {
                w.write_bit(false);
                continue;
            }
            w.write_bit(true);
            let lz = (x.leading_zeros() as u8).min(31);
            let tz = x.trailing_zeros() as u8;
            match window {
                Some((pl, pt)) if lz >= pl && tz >= pt => {
                    w.write_bit(false);
                    w.write_bits(x >> pt, 64 - pl - pt);
                }
                _ => {
                    let len = 64 - lz - tz;
                    w.write_bit(true);
                    w.write_bits(u64::from(lz), 5);
                    w.write_bits(u64::from(len - 1), 6);
                    w.write_bits(x >> tz, len);
                    window = Some((lz, tz));
                }
            }
        }
    }
    out.extend_from_slice(&w.finish());
    out
}

/// Decodifica o resultado de [`encode_f64`], aceitando no máximo `max_items` itens.
pub fn decode_f64(buf: &[u8], max_items: usize) -> Result<Vec<f64>> {
    let mut r = ByteReader::new(buf);
    let count = r.read_count(max_items)?;
    let rest = r.rest();
    if count == 0 {
        if !rest.is_empty() {
            return Err(CompressionError::Corrupt("bytes excedentes"));
        }
        return Ok(Vec::new());
    }
    // Cada item após o primeiro ocupa ao menos 1 bit: limita a alocação pela entrada real.
    let bits = rest.len().saturating_mul(8);
    if bits < 64 || count - 1 > bits - 64 {
        return Err(CompressionError::Truncated);
    }
    let mut br = BitReader::new(rest);
    let mut out = Vec::with_capacity(count);
    let mut prev = br.read_bits(64)?;
    out.push(f64::from_bits(prev));
    let mut window: Option<(u8, u8)> = None;
    for _ in 1..count {
        if br.read_bit()? {
            let x = if br.read_bit()? {
                let lz = br.read_bits(5)? as u8;
                let len = br.read_bits(6)? as u8 + 1;
                if u16::from(lz) + u16::from(len) > 64 {
                    return Err(CompressionError::Corrupt("janela gorilla inválida"));
                }
                let tz = 64 - lz - len;
                window = Some((lz, tz));
                br.read_bits(len)? << tz
            } else {
                let (pl, pt) = window.ok_or(CompressionError::Corrupt("janela gorilla ausente"))?;
                br.read_bits(64 - pl - pt)? << pt
            };
            prev ^= x;
        }
        out.push(f64::from_bits(prev));
    }
    if br.remaining_bits() >= 8 {
        return Err(CompressionError::Corrupt("bytes excedentes"));
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn bits_of(v: &[f64]) -> Vec<u64> {
        v.iter().map(|x| x.to_bits()).collect()
    }

    fn roundtrip(v: &[f64]) -> Vec<u8> {
        let e = encode_f64(v);
        let d = decode_f64(&e, usize::MAX).unwrap();
        assert_eq!(bits_of(&d), bits_of(v));
        e
    }

    #[test]
    fn empty_and_single() {
        assert_eq!(roundtrip(&[]), vec![0]);
        roundtrip(&[0.0]);
        roundtrip(&[-1.25]);
        roundtrip(&[f64::NAN]);
    }

    #[test]
    fn extremes() {
        let v = [
            f64::NAN,
            f64::INFINITY,
            f64::NEG_INFINITY,
            0.0,
            -0.0,
            f64::MIN,
            f64::MAX,
            f64::MIN_POSITIVE,
            f64::EPSILON,
            5e-324,
            f64::from_bits(0x7FF8_0000_0000_0001),
            f64::from_bits(0xFFF0_0000_0000_0001),
            1.0,
            1.0,
            -1.0,
        ];
        roundtrip(&v);
    }

    #[test]
    fn constant_series_is_tiny() {
        let v = vec![21.5f64; 1000];
        let e = roundtrip(&v);
        // 2 bytes de contagem + 8 do primeiro + 999 bits.
        assert!(e.len() <= 2 + 8 + 125);
    }

    #[test]
    fn slowly_varying_series_compresses() {
        let v: Vec<f64> = (0..2000).map(|i| 100.0 + f64::from(i % 16) * 0.5).collect();
        let e = roundtrip(&v);
        assert!(e.len() < v.len() * 8 / 3);
    }

    #[test]
    fn pseudo_random_roundtrip() {
        let mut s = 0x1234_5678_9abc_def0u64;
        let v: Vec<f64> = (0..3000)
            .map(|_| {
                s = s
                    .wrapping_mul(6364136223846793005)
                    .wrapping_add(1442695040888963407);
                f64::from_bits(s ^ (s >> 29))
            })
            .collect();
        roundtrip(&v);
    }

    #[test]
    fn window_reuse_and_reset() {
        // Alterna entre mudanças pequenas e grandes para exercitar as duas ramificações.
        let v = [
            1.0, 1.0000001, 1.0000002, 1e300, 1.0, -1e-300, 3.0, 3.5, 3.25,
        ];
        roundtrip(&v);
    }

    #[test]
    fn truncated_prefixes_error() {
        let v: Vec<f64> = (0..20).map(|i| f64::from(i) * 1.37).collect();
        let e = encode_f64(&v);
        for cut in 0..e.len() {
            assert!(decode_f64(&e[..cut], 100).is_err(), "cut={cut}");
        }
    }

    #[test]
    fn caps_and_forged_counts() {
        let e = encode_f64(&[1.0, 2.0, 3.0]);
        assert!(matches!(
            decode_f64(&e, 2),
            Err(CompressionError::LimitExceeded { .. })
        ));
        let mut b = Vec::new();
        write_u64(1 << 50, &mut b);
        b.extend_from_slice(&[0; 16]);
        assert!(decode_f64(&b, usize::MAX).is_err());
        assert!(decode_f64(&[], 10).is_err());
        assert!(matches!(
            decode_f64(&[0, 1], 10),
            Err(CompressionError::Corrupt(_))
        ));
    }

    #[test]
    fn malformed_windows() {
        let mut head = Vec::new();
        write_u64(2, &mut head);
        // reuso de janela sem janela anterior
        let mut w = BitWriter::new();
        w.write_bits(0, 64);
        w.write_bit(true);
        w.write_bit(false);
        let mut b = head.clone();
        b.extend(w.finish());
        assert!(matches!(
            decode_f64(&b, 10),
            Err(CompressionError::Corrupt(_))
        ));
        // lz + len > 64
        let mut w = BitWriter::new();
        w.write_bits(0, 64);
        w.write_bit(true);
        w.write_bit(true);
        w.write_bits(31, 5);
        w.write_bits(63, 6);
        let mut b = head;
        b.extend(w.finish());
        assert!(matches!(
            decode_f64(&b, 10),
            Err(CompressionError::Corrupt(_))
        ));
    }

    #[test]
    fn trailing_bytes_rejected() {
        let mut e = encode_f64(&[1.0, 1.0]);
        e.push(0);
        assert!(decode_f64(&e, 10).is_err());
    }
}
