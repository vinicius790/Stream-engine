//! Contêiner enquadrado: magic, versão, id do codec, comprimentos e CRC32.
//!
//! Layout (little-endian, 26 bytes de cabeçalho):
//! `magic "SECP"(4) | versão(1) | codec(1) | raw_len u64(8) | payload_len u64(8) | crc32 u32(4)`
//! seguido do payload. O CRC cobre o payload e é verificado antes de qualquer descompressão.
//! `raw_len` é o tamanho descomprimido (para codecs tipados, `itens * 8`) e é validado contra
//! o teto `max_decompressed` antes de alocar (proteção contra zip-bomb).

use crate::compression::error::{CompressionError, Result};
use crate::compression::varint::ByteReader;
use crate::compression::{bitpack, delta, gorilla, lz, rle};

/// Magic do contêiner.
pub const MAGIC: [u8; 4] = *b"SECP";
/// Versão do formato.
pub const VERSION: u8 = 1;
/// Tamanho do cabeçalho em bytes.
pub const HEADER_LEN: usize = 26;
/// Teto padrão de tamanho descomprimido (64 MiB).
pub const DEFAULT_MAX_DECOMPRESSED: usize = 64 << 20;

/// Codec do payload.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Codec {
    /// Bytes sem compressão.
    Raw,
    /// RLE de bytes.
    Rle,
    /// LZ77 de bytes.
    Lz77,
    /// Delta de `i64`.
    DeltaI64,
    /// Delta-de-delta de `i64`.
    DeltaOfDeltaI64,
    /// XOR Gorilla de `f64`.
    GorillaF64,
    /// Bit-packing de `u64`.
    BitPackU64,
}

impl Codec {
    /// Id numérico gravado no cabeçalho.
    pub fn id(self) -> u8 {
        match self {
            Codec::Raw => 0,
            Codec::Rle => 1,
            Codec::Lz77 => 2,
            Codec::DeltaI64 => 3,
            Codec::DeltaOfDeltaI64 => 4,
            Codec::GorillaF64 => 5,
            Codec::BitPackU64 => 6,
        }
    }

    /// Converte um id em codec; falha com [`CompressionError::UnknownCodec`].
    pub fn from_id(id: u8) -> Result<Self> {
        Ok(match id {
            0 => Codec::Raw,
            1 => Codec::Rle,
            2 => Codec::Lz77,
            3 => Codec::DeltaI64,
            4 => Codec::DeltaOfDeltaI64,
            5 => Codec::GorillaF64,
            6 => Codec::BitPackU64,
            other => return Err(CompressionError::UnknownCodec(other)),
        })
    }
}

/// Metadados de um quadro já validado.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FrameInfo {
    /// Codec do payload.
    pub codec: Codec,
    /// Tamanho descomprimido declarado.
    pub raw_len: u64,
    /// Tamanho do payload.
    pub payload_len: u64,
    /// CRC32 do payload.
    pub crc: u32,
}

/// Monta um quadro a partir de um payload já codificado.
pub fn assemble(codec: Codec, raw_len: u64, payload: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(HEADER_LEN + payload.len());
    out.extend_from_slice(&MAGIC);
    out.push(VERSION);
    out.push(codec.id());
    out.extend_from_slice(&raw_len.to_le_bytes());
    out.extend_from_slice(&(payload.len() as u64).to_le_bytes());
    out.extend_from_slice(&crc32fast::hash(payload).to_le_bytes());
    out.extend_from_slice(payload);
    out
}

/// Valida cabeçalho, tetos e CRC; devolve metadados e o payload.
pub fn parse(frame: &[u8], max_decompressed: usize) -> Result<(FrameInfo, &[u8])> {
    let mut r = ByteReader::new(frame);
    if r.read_bytes(4)? != MAGIC {
        return Err(CompressionError::BadMagic);
    }
    let version = r.read_u8()?;
    if version != VERSION {
        return Err(CompressionError::UnsupportedVersion(version));
    }
    let codec = Codec::from_id(r.read_u8()?)?;
    let raw_len = r.read_u64_le()?;
    let payload_len = r.read_u64_le()?;
    let crc = r.read_u32_le()?;
    if raw_len > max_decompressed as u64 {
        return Err(CompressionError::LimitExceeded {
            requested: raw_len,
            limit: max_decompressed as u64,
        });
    }
    let payload = r.rest();
    match (payload.len() as u64).cmp(&payload_len) {
        std::cmp::Ordering::Less => return Err(CompressionError::Truncated),
        std::cmp::Ordering::Greater => {
            return Err(CompressionError::Corrupt("bytes excedentes após o payload"))
        }
        std::cmp::Ordering::Equal => {}
    }
    let actual = crc32fast::hash(payload);
    if actual != crc {
        return Err(CompressionError::ChecksumMismatch {
            expected: crc,
            actual,
        });
    }
    Ok((
        FrameInfo {
            codec,
            raw_len,
            payload_len,
            crc,
        },
        payload,
    ))
}

/// Comprime bytes com `codec` (`Raw`, `Rle` ou `Lz77`) e configuração LZ padrão.
pub fn compress(data: &[u8], codec: Codec) -> Result<Vec<u8>> {
    compress_with(data, codec, &lz::LzConfig::default())
}

/// Como [`compress`], com configuração LZ explícita.
pub fn compress_with(data: &[u8], codec: Codec, cfg: &lz::LzConfig) -> Result<Vec<u8>> {
    let payload = match codec {
        Codec::Raw => data.to_vec(),
        Codec::Rle => rle::encode(data),
        Codec::Lz77 => lz::compress(data, cfg)?,
        _ => {
            return Err(CompressionError::InvalidArgument(
                "codec tipado: use compress_i64/f64/u64",
            ))
        }
    };
    Ok(assemble(codec, data.len() as u64, &payload))
}

/// Descomprime um quadro de bytes (`Raw`, `Rle`, `Lz77`), limitado a `max_decompressed` bytes.
pub fn decompress(frame: &[u8], max_decompressed: usize) -> Result<Vec<u8>> {
    let (info, payload) = parse(frame, max_decompressed)?;
    // raw_len <= max_decompressed (usize), logo a conversão não perde informação.
    let raw =
        usize::try_from(info.raw_len).map_err(|_| CompressionError::Corrupt("raw_len inválido"))?;
    let out = match info.codec {
        Codec::Raw => payload.to_vec(),
        Codec::Rle => rle::decode(payload, raw)?,
        Codec::Lz77 => lz::decompress(payload, raw)?,
        _ => {
            return Err(CompressionError::InvalidArgument(
                "codec tipado: use decompress_i64/f64/u64",
            ))
        }
    };
    if out.len() != raw {
        return Err(CompressionError::Corrupt("tamanho descomprimido diverge"));
    }
    Ok(out)
}

fn typed_len(count: usize) -> u64 {
    (count as u64).saturating_mul(8)
}

fn check_typed(len: usize, info: &FrameInfo) -> Result<()> {
    if typed_len(len) != info.raw_len {
        return Err(CompressionError::Corrupt("tamanho descomprimido diverge"));
    }
    Ok(())
}

/// Comprime `i64` com `DeltaI64` ou `DeltaOfDeltaI64`.
pub fn compress_i64(values: &[i64], codec: Codec) -> Result<Vec<u8>> {
    let payload = match codec {
        Codec::DeltaI64 => delta::delta_encode(values),
        Codec::DeltaOfDeltaI64 => delta::dod_encode(values),
        _ => return Err(CompressionError::InvalidArgument("codec inválido para i64")),
    };
    Ok(assemble(codec, typed_len(values.len()), &payload))
}

/// Descomprime um quadro de `i64`; `max_decompressed` é em bytes (8 por item).
pub fn decompress_i64(frame: &[u8], max_decompressed: usize) -> Result<Vec<i64>> {
    let (info, payload) = parse(frame, max_decompressed)?;
    let max_items = max_decompressed / 8;
    let v = match info.codec {
        Codec::DeltaI64 => delta::delta_decode(payload, max_items)?,
        Codec::DeltaOfDeltaI64 => delta::dod_decode(payload, max_items)?,
        _ => return Err(CompressionError::InvalidArgument("codec inválido para i64")),
    };
    check_typed(v.len(), &info)?;
    Ok(v)
}

/// Comprime `f64` com `GorillaF64`.
pub fn compress_f64(values: &[f64]) -> Result<Vec<u8>> {
    let payload = gorilla::encode_f64(values);
    Ok(assemble(
        Codec::GorillaF64,
        typed_len(values.len()),
        &payload,
    ))
}

/// Descomprime um quadro de `f64`; `max_decompressed` é em bytes (8 por item).
pub fn decompress_f64(frame: &[u8], max_decompressed: usize) -> Result<Vec<f64>> {
    let (info, payload) = parse(frame, max_decompressed)?;
    if info.codec != Codec::GorillaF64 {
        return Err(CompressionError::InvalidArgument("codec inválido para f64"));
    }
    let v = gorilla::decode_f64(payload, max_decompressed / 8)?;
    check_typed(v.len(), &info)?;
    Ok(v)
}

/// Comprime `u64` com `BitPackU64`.
pub fn compress_u64(values: &[u64]) -> Result<Vec<u8>> {
    let payload = bitpack::pack(values);
    Ok(assemble(
        Codec::BitPackU64,
        typed_len(values.len()),
        &payload,
    ))
}

/// Descomprime um quadro de `u64`; `max_decompressed` é em bytes (8 por item).
pub fn decompress_u64(frame: &[u8], max_decompressed: usize) -> Result<Vec<u64>> {
    let (info, payload) = parse(frame, max_decompressed)?;
    if info.codec != Codec::BitPackU64 {
        return Err(CompressionError::InvalidArgument("codec inválido para u64"));
    }
    let v = bitpack::unpack(payload, max_decompressed / 8)?;
    check_typed(v.len(), &info)?;
    Ok(v)
}

#[cfg(test)]
mod tests {
    use super::*;

    const CODECS: [Codec; 3] = [Codec::Raw, Codec::Rle, Codec::Lz77];

    #[test]
    fn bytes_roundtrip_all_codecs() {
        let inputs: Vec<Vec<u8>> = vec![
            vec![],
            vec![42],
            vec![0; 10_000],
            b"abracadabra abracadabra abracadabra".to_vec(),
            (0..=255u8).collect(),
        ];
        for c in CODECS {
            for d in &inputs {
                let f = compress(d, c).unwrap();
                assert_eq!(decompress(&f, DEFAULT_MAX_DECOMPRESSED).unwrap(), *d);
                let (info, _) = parse(&f, DEFAULT_MAX_DECOMPRESSED).unwrap();
                assert_eq!(info.codec, c);
                assert_eq!(info.raw_len, d.len() as u64);
            }
        }
    }

    #[test]
    fn typed_roundtrips() {
        let ts = [i64::MIN, 0, i64::MAX, 5, 5];
        for c in [Codec::DeltaI64, Codec::DeltaOfDeltaI64] {
            let f = compress_i64(&ts, c).unwrap();
            assert_eq!(decompress_i64(&f, 1 << 20).unwrap(), ts);
            assert_eq!(
                decompress_i64(&compress_i64(&[], c).unwrap(), 0).unwrap(),
                Vec::<i64>::new()
            );
        }
        let fl = [f64::NAN, f64::INFINITY, -0.0, 1.5];
        let out = decompress_f64(&compress_f64(&fl).unwrap(), 1 << 20).unwrap();
        let a: Vec<u64> = fl.iter().map(|x| x.to_bits()).collect();
        let b: Vec<u64> = out.iter().map(|x| x.to_bits()).collect();
        assert_eq!(a, b);
        let us = [0u64, 7, u64::MAX];
        assert_eq!(
            decompress_u64(&compress_u64(&us).unwrap(), 1 << 20).unwrap(),
            us
        );
    }

    #[test]
    fn codec_ids() {
        for id in 0..=6u8 {
            assert_eq!(Codec::from_id(id).unwrap().id(), id);
        }
        assert_eq!(Codec::from_id(7), Err(CompressionError::UnknownCodec(7)));
    }

    #[test]
    fn wrong_codec_kind_is_rejected() {
        assert!(compress(b"x", Codec::GorillaF64).is_err());
        assert!(compress_i64(&[1], Codec::Raw).is_err());
        let f = compress_f64(&[1.0]).unwrap();
        assert!(decompress(&f, 100).is_err());
        assert!(decompress_i64(&f, 100).is_err());
        assert!(decompress_u64(&f, 100).is_err());
        let g = compress(b"x", Codec::Raw).unwrap();
        assert!(decompress_f64(&g, 100).is_err());
    }

    #[test]
    fn header_errors() {
        let f = compress(b"hello", Codec::Raw).unwrap();
        let mut bad = f.clone();
        bad[0] ^= 1;
        assert_eq!(decompress(&bad, 100), Err(CompressionError::BadMagic));
        let mut bad = f.clone();
        bad[4] = 9;
        assert_eq!(
            decompress(&bad, 100),
            Err(CompressionError::UnsupportedVersion(9))
        );
        let mut bad = f.clone();
        bad[5] = 200;
        assert_eq!(
            decompress(&bad, 100),
            Err(CompressionError::UnknownCodec(200))
        );
        let mut extra = f.clone();
        extra.push(0);
        assert!(matches!(
            decompress(&extra, 100),
            Err(CompressionError::Corrupt(_))
        ));
        assert_eq!(
            decompress(&f[..f.len() - 1], 100),
            Err(CompressionError::Truncated)
        );
    }

    #[test]
    fn every_truncation_errors() {
        for c in CODECS {
            let f = compress(&b"abcabcabcabc".repeat(20), c).unwrap();
            for cut in 0..f.len() {
                assert!(decompress(&f[..cut], 10_000).is_err(), "{c:?} cut={cut}");
            }
        }
    }

    #[test]
    fn payload_bitflips_are_detected() {
        let f = compress(&b"abcabcabcabc".repeat(20), Codec::Lz77).unwrap();
        for i in HEADER_LEN..f.len() {
            let mut bad = f.clone();
            bad[i] ^= 0x01;
            assert!(matches!(
                decompress(&bad, 10_000),
                Err(CompressionError::ChecksumMismatch { .. })
            ));
        }
    }

    #[test]
    fn header_bitflips_never_panic() {
        let f = compress(&b"abcabcabcabc".repeat(20), Codec::Rle).unwrap();
        for i in 0..HEADER_LEN {
            for bit in 0..8 {
                let mut bad = f.clone();
                bad[i] ^= 1 << bit;
                let _ = decompress(&bad, 10_000);
                let _ = decompress_i64(&bad, 10_000);
            }
        }
    }

    #[test]
    fn declared_size_cap() {
        let f = compress(&[0u8; 5000], Codec::Rle).unwrap();
        assert!(matches!(
            decompress(&f, 4999),
            Err(CompressionError::LimitExceeded { .. })
        ));
        assert_eq!(decompress(&f, 5000).unwrap().len(), 5000);
        // quadro forjado declarando 1 TB
        let forged = assemble(Codec::Lz77, 1 << 40, &[]);
        assert!(matches!(
            decompress(&forged, DEFAULT_MAX_DECOMPRESSED),
            Err(CompressionError::LimitExceeded { .. })
        ));
    }

    #[test]
    fn lying_raw_len_is_caught() {
        // payload RLE expande para 1000 bytes, mas o cabeçalho declara 10.
        let payload = rle::encode(&[0u8; 1000]);
        let f = assemble(Codec::Rle, 10, &payload);
        assert!(decompress(&f, 1 << 20).is_err());
        // declara mais do que produz
        let f = assemble(Codec::Rle, 2000, &payload);
        assert!(matches!(
            decompress(&f, 1 << 20),
            Err(CompressionError::Corrupt(_))
        ));
        let f = assemble(Codec::Raw, 3, b"ab");
        assert!(decompress(&f, 100).is_err());
    }

    #[test]
    fn typed_count_mismatch() {
        let payload = delta::delta_encode(&[1, 2, 3]);
        let f = assemble(Codec::DeltaI64, 8, &payload);
        assert!(decompress_i64(&f, 1 << 20).is_err());
    }
}
