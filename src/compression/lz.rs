//! Compressor de blocos estilo LZ77 com cadeia de hash e janela limitada.
//!
//! Formato: sequência de tokens, cada um iniciado por um varint:
//!
//! - bit 0 = 0: literal; `token >> 1` é o comprimento (>= 1) e os bytes seguem;
//! - bit 0 = 1: cópia; `(token >> 1) + 4` é o comprimento e um varint de distância
//!   (>= 1, <= bytes já produzidos) segue. Cópias podem se sobrepor (distância < comprimento).
//!
//! A memória do compressor é limitada: tabela de hash fixa e anel de cadeia com o tamanho da
//! janela. O descompressor respeita um teto de saída explícito.

use crate::compression::error::{CompressionError, Result};
use crate::compression::varint::{write_u64, ByteReader};

const MIN_MATCH: usize = 4;
const HASH_BITS: u32 = 15;
const NONE: usize = usize::MAX;

/// Configuração do compressor LZ.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LzConfig {
    /// Log2 do tamanho da janela (8..=24); janela padrão de 32 KiB (15).
    pub window_bits: u8,
    /// Máximo de candidatos visitados na cadeia de hash por posição (>= 1).
    pub max_chain: usize,
    /// Comprimento máximo de uma cópia (>= 4).
    pub max_match: usize,
}

impl Default for LzConfig {
    fn default() -> Self {
        Self {
            window_bits: 15,
            max_chain: 32,
            max_match: 4096,
        }
    }
}

impl LzConfig {
    /// Valida a configuração.
    pub fn validate(&self) -> Result<()> {
        if !(8..=24).contains(&self.window_bits) {
            return Err(CompressionError::InvalidArgument(
                "window_bits fora de 8..=24",
            ));
        }
        if self.max_chain == 0 {
            return Err(CompressionError::InvalidArgument("max_chain deve ser >= 1"));
        }
        if self.max_match < MIN_MATCH {
            return Err(CompressionError::InvalidArgument("max_match deve ser >= 4"));
        }
        Ok(())
    }
}

fn hash(data: &[u8], pos: usize) -> Option<usize> {
    let s = data.get(pos..pos.checked_add(MIN_MATCH)?)?;
    let v = u32::from_le_bytes(s.try_into().ok()?);
    Some((v.wrapping_mul(2_654_435_761) >> (32 - HASH_BITS)) as usize)
}

struct Matcher {
    head: Vec<usize>,
    prev: Vec<usize>,
    mask: usize,
    wsize: usize,
    max_chain: usize,
    max_match: usize,
}

impl Matcher {
    fn insert(&mut self, data: &[u8], pos: usize) {
        if let Some(h) = hash(data, pos) {
            self.prev[pos & self.mask] = self.head[h];
            self.head[h] = pos;
        }
    }

    fn find(&self, data: &[u8], pos: usize) -> (usize, usize) {
        let Some(h) = hash(data, pos) else {
            return (0, 0);
        };
        let limit = self.max_match.min(data.len() - pos);
        let mut cand = self.head[h];
        let (mut best_len, mut best_off) = (0usize, 0usize);
        let mut steps = 0usize;
        while cand != NONE && steps < self.max_chain {
            let dist = pos.saturating_sub(cand);
            if dist == 0 || dist >= self.wsize {
                break;
            }
            let mut l = 0usize;
            while l < limit && data[cand + l] == data[pos + l] {
                l += 1;
            }
            if l > best_len {
                best_len = l;
                best_off = dist;
                if l == limit {
                    break;
                }
            }
            let next = self.prev[cand & self.mask];
            if next == NONE || next >= cand {
                break;
            }
            cand = next;
            steps += 1;
        }
        (best_len, best_off)
    }
}

fn flush_literals(out: &mut Vec<u8>, lit: &[u8]) {
    if !lit.is_empty() {
        write_u64((lit.len() as u64) << 1, out);
        out.extend_from_slice(lit);
    }
}

/// Comprime `data` em um bloco LZ.
pub fn compress(data: &[u8], cfg: &LzConfig) -> Result<Vec<u8>> {
    cfg.validate()?;
    let n = data.len();
    let wsize = 1usize << cfg.window_bits;
    let mut m = Matcher {
        head: vec![NONE; 1 << HASH_BITS],
        prev: vec![NONE; wsize],
        mask: wsize - 1,
        wsize,
        max_chain: cfg.max_chain,
        max_match: cfg.max_match,
    };
    let mut out = Vec::with_capacity(n / 2 + 16);
    let mut pos = 0usize;
    let mut lit_start = 0usize;
    while pos < n {
        let (len, off) = m.find(data, pos);
        if len >= MIN_MATCH {
            flush_literals(&mut out, &data[lit_start..pos]);
            write_u64((((len - MIN_MATCH) as u64) << 1) | 1, &mut out);
            write_u64(off as u64, &mut out);
            for p in pos..pos + len {
                m.insert(data, p);
            }
            pos += len;
            lit_start = pos;
        } else {
            m.insert(data, pos);
            pos += 1;
        }
    }
    flush_literals(&mut out, &data[lit_start..n]);
    Ok(out)
}

/// Descomprime um bloco LZ, produzindo no máximo `max_output` bytes.
pub fn decompress(buf: &[u8], max_output: usize) -> Result<Vec<u8>> {
    let mut r = ByteReader::new(buf);
    let mut out: Vec<u8> = Vec::with_capacity(max_output.min(1 << 16));
    while !r.is_empty() {
        let tok = r.read_varint()?;
        let is_match = tok & 1 == 1;
        let raw = tok >> 1;
        let len = if is_match {
            raw.checked_add(MIN_MATCH as u64)
        } else {
            Some(raw)
        };
        let len =
            len.and_then(|l| usize::try_from(l).ok())
                .ok_or(CompressionError::LimitExceeded {
                    requested: raw,
                    limit: max_output as u64,
                })?;
        let new_len = out.len().saturating_add(len);
        if new_len > max_output {
            return Err(CompressionError::LimitExceeded {
                requested: new_len as u64,
                limit: max_output as u64,
            });
        }
        if is_match {
            let off = r.read_varint()?;
            let off = usize::try_from(off)
                .ok()
                .filter(|o| (1..=out.len()).contains(o))
                .ok_or(CompressionError::Corrupt("distância LZ inválida"))?;
            let start = out.len() - off;
            for i in 0..len {
                let b = out[start + i];
                out.push(b);
            }
        } else {
            if len == 0 {
                return Err(CompressionError::Corrupt("literal vazio"));
            }
            out.extend_from_slice(r.read_bytes(len)?);
        }
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rt(data: &[u8]) -> Vec<u8> {
        let e = compress(data, &LzConfig::default()).unwrap();
        assert_eq!(decompress(&e, data.len()).unwrap(), data);
        e
    }

    #[test]
    fn empty_single_small() {
        assert!(rt(&[]).is_empty());
        rt(&[1]);
        rt(&[1, 2, 3]);
        rt(b"abcd");
    }

    #[test]
    fn repetitive_data_shrinks() {
        let data = b"abcabcabcabcabcabcabcabcabcabcabcabc".repeat(50);
        let e = rt(&data);
        assert!(e.len() < data.len() / 10);
        let zeros = vec![0u8; 100_000];
        assert!(rt(&zeros).len() < 100);
    }

    #[test]
    fn overlapping_copy() {
        let mut data = vec![b'x'];
        data.resize(501, b'y');
        rt(&data);
    }

    #[test]
    fn text_and_random() {
        let text = "o rato roeu a roupa do rei de roma. ".repeat(100);
        assert!(rt(text.as_bytes()).len() < text.len() / 4);
        let mut s = 7u64;
        let rnd: Vec<u8> = (0..5000)
            .map(|_| {
                s = s
                    .wrapping_mul(6364136223846793005)
                    .wrapping_add(1442695040888963407);
                (s >> 40) as u8
            })
            .collect();
        let e = rt(&rnd);
        assert!(e.len() < rnd.len() + rnd.len() / 10);
    }

    #[test]
    fn small_window_and_chain() {
        let cfg = LzConfig {
            window_bits: 8,
            max_chain: 1,
            max_match: 8,
        };
        let data: Vec<u8> = (0..4000u32).map(|i| ((i * i) % 13) as u8).collect();
        let e = compress(&data, &cfg).unwrap();
        assert_eq!(decompress(&e, data.len()).unwrap(), data);
    }

    #[test]
    fn invalid_config() {
        for cfg in [
            LzConfig {
                window_bits: 7,
                ..LzConfig::default()
            },
            LzConfig {
                window_bits: 25,
                ..LzConfig::default()
            },
            LzConfig {
                max_chain: 0,
                ..LzConfig::default()
            },
            LzConfig {
                max_match: 3,
                ..LzConfig::default()
            },
        ] {
            assert!(compress(b"abc", &cfg).is_err());
        }
    }

    #[test]
    fn bomb_is_capped() {
        // literal 'a' + cópia de comprimento 2^40 com distância 1
        let mut b = Vec::new();
        write_u64(1 << 1, &mut b);
        b.push(b'a');
        write_u64((((1u64 << 40) - 4) << 1) | 1, &mut b);
        write_u64(1, &mut b);
        assert!(matches!(
            decompress(&b, 1000),
            Err(CompressionError::LimitExceeded { .. })
        ));
        write_u64(u64::MAX, &mut b);
        assert!(decompress(&b, 1000).is_err());
    }

    #[test]
    fn malformed_streams() {
        // distância zero e distância além da saída
        assert!(matches!(
            decompress(&[1, 0], 100),
            Err(CompressionError::Corrupt(_))
        ));
        assert!(matches!(
            decompress(&[2, b'a', 1, 5], 100),
            Err(CompressionError::Corrupt(_))
        ));
        // literal vazio e literal truncado
        assert!(matches!(
            decompress(&[0], 100),
            Err(CompressionError::Corrupt(_))
        ));
        assert_eq!(decompress(&[6, 1], 100), Err(CompressionError::Truncated));
        assert_eq!(decompress(&[1], 100), Err(CompressionError::Truncated));
    }

    #[test]
    fn truncated_prefixes_never_panic() {
        let data = b"hello hello hello hello world world world".repeat(5);
        let e = compress(&data, &LzConfig::default()).unwrap();
        for cut in 0..e.len() {
            if let Ok(d) = decompress(&e[..cut], 10_000) {
                assert!(d.len() < data.len());
            }
        }
    }
}
