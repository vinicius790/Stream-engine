//! Run-length encoding de bytes (estilo PackBits).
//!
//! Cada token começa por um byte de controle:
//!
//! - `0x00..=0x7F`: sequência literal de `controle + 1` bytes (1..=128) que seguem;
//! - `0x80..=0xFF`: repetição do próximo byte `(controle & 0x7F) + 3` vezes (3..=130).

use crate::compression::error::{CompressionError, Result};
use crate::compression::varint::ByteReader;

const MAX_LITERAL: usize = 128;
const MIN_RUN: usize = 3;
const MAX_RUN: usize = 130;

fn flush_literal(out: &mut Vec<u8>, lit: &[u8]) {
    for chunk in lit.chunks(MAX_LITERAL) {
        out.push((chunk.len() - 1) as u8);
        out.extend_from_slice(chunk);
    }
}

/// Comprime `data` com RLE.
pub fn encode(data: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(data.len() / 2 + 8);
    let n = data.len();
    let mut lit_start = 0usize;
    let mut i = 0usize;
    while i < n {
        let b = data[i];
        let mut run = 1usize;
        while i + run < n && run < MAX_RUN && data[i + run] == b {
            run += 1;
        }
        if run >= MIN_RUN {
            flush_literal(&mut out, &data[lit_start..i]);
            out.push(0x80 | (run - MIN_RUN) as u8);
            out.push(b);
            i += run;
            lit_start = i;
        } else {
            i += 1;
            if i - lit_start == MAX_LITERAL {
                flush_literal(&mut out, &data[lit_start..i]);
                lit_start = i;
            }
        }
    }
    flush_literal(&mut out, &data[lit_start..n]);
    out
}

/// Descomprime `buf`, produzindo no máximo `max_output` bytes.
///
/// Excedê-lo resulta em [`CompressionError::LimitExceeded`] sem alocar além do teto.
pub fn decode(buf: &[u8], max_output: usize) -> Result<Vec<u8>> {
    let mut r = ByteReader::new(buf);
    let mut out: Vec<u8> = Vec::with_capacity(max_output.min(1 << 16));
    while !r.is_empty() {
        let c = r.read_u8()?;
        let (len, is_run) = if c < 0x80 {
            (usize::from(c) + 1, false)
        } else {
            (usize::from(c & 0x7F) + MIN_RUN, true)
        };
        let new_len = out.len().saturating_add(len);
        if new_len > max_output {
            return Err(CompressionError::LimitExceeded {
                requested: new_len as u64,
                limit: max_output as u64,
            });
        }
        if is_run {
            let b = r.read_u8()?;
            out.resize(new_len, b);
        } else {
            out.extend_from_slice(r.read_bytes(len)?);
        }
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rt(data: &[u8]) -> Vec<u8> {
        let e = encode(data);
        assert_eq!(decode(&e, data.len()).unwrap(), data);
        e
    }

    #[test]
    fn empty_and_single() {
        assert!(rt(&[]).is_empty());
        assert_eq!(rt(&[9]), vec![0, 9]);
    }

    #[test]
    fn runs_and_literals() {
        assert_eq!(rt(&[7; 3]), vec![0x80, 7]);
        assert_eq!(rt(&[7; 130]), vec![0xFF, 7]);
        assert_eq!(rt(&[7; 131]), vec![0xFF, 7, 0, 7]);
        assert_eq!(rt(&[1, 1, 2, 2]), vec![3, 1, 1, 2, 2]);
        assert_eq!(rt(&[1, 2, 3, 3, 3, 3, 4]), vec![1, 1, 2, 0x81, 3, 0, 4]);
    }

    #[test]
    fn long_literals_are_chunked() {
        let data: Vec<u8> = (0..300u32).map(|i| (i % 251) as u8).collect();
        let e = rt(&data);
        assert_eq!(e.len(), 300 + 3);
        let alt: Vec<u8> = (0..1000).map(|i| (i % 2) as u8).collect();
        rt(&alt);
    }

    #[test]
    fn compresses_repetitive_data() {
        let mut data = vec![0u8; 5000];
        data.resize(10_000, 0xFF);
        let e = rt(&data);
        assert!(e.len() < 200);
    }

    #[test]
    fn all_byte_values_and_extremes() {
        let data: Vec<u8> = (0..=255u8).collect();
        rt(&data);
        rt(&[0, 0, 0, 255, 255, 255, 255, 0]);
    }

    #[test]
    fn output_cap_stops_expansion() {
        // 1 MiB de zeros viram ~16 KB; com teto de 1000 bytes deve falhar.
        let big = vec![0u8; 1 << 20];
        let e = encode(&big);
        assert!(matches!(
            decode(&e, 1000),
            Err(CompressionError::LimitExceeded { .. })
        ));
        assert_eq!(decode(&e, 1 << 20).unwrap().len(), 1 << 20);
    }

    #[test]
    fn truncated_and_malformed() {
        assert_eq!(decode(&[0x80], 100), Err(CompressionError::Truncated));
        assert_eq!(decode(&[5, 1, 2], 100), Err(CompressionError::Truncated));
        assert_eq!(decode(&[0], 100), Err(CompressionError::Truncated));
        let e = encode(&[1, 2, 3, 4, 4, 4, 4, 5]);
        for cut in 0..e.len() {
            // cortes que caem na fronteira de um token são válidos; os demais, erro
            let _ = decode(&e[..cut], 100);
        }
        assert_eq!(
            decode(&e[..e.len() - 1], 100),
            Err(CompressionError::Truncated)
        );
    }

    #[test]
    fn pseudo_random_roundtrip() {
        let mut s = 99u64;
        let data: Vec<u8> = (0..4000)
            .map(|_| {
                s = s.wrapping_mul(6364136223846793005).wrapping_add(1);
                ((s >> 33) % 4) as u8
            })
            .collect();
        rt(&data);
    }
}
