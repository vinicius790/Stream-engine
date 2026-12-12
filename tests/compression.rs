//! Testes de integração do módulo `compression`.

use stream_engine::compression::bitpack;
use stream_engine::compression::delta::{delta_decode, delta_encode, dod_decode, dod_encode};
use stream_engine::compression::frame::{assemble, parse};
use stream_engine::compression::gorilla::{decode_f64, encode_f64};
use stream_engine::compression::varint::{read_i64, read_u64, write_i64, write_u64};
use stream_engine::compression::{
    compress, compress_f64, compress_i64, compress_u64, compress_with, decompress, decompress_f64,
    decompress_i64, decompress_u64, Codec, CompressionError, LzConfig, DEFAULT_MAX_DECOMPRESSED,
};

fn lcg(s: &mut u64) -> u64 {
    *s = s
        .wrapping_mul(6364136223846793005)
        .wrapping_add(1442695040888963407);
    *s ^ (*s >> 29)
}

fn bits(v: &[f64]) -> Vec<u64> {
    v.iter().map(|x| x.to_bits()).collect()
}

#[test]
fn varint_extremes() {
    for v in [0u64, 1, u64::MAX] {
        let mut b = Vec::new();
        write_u64(v, &mut b);
        assert_eq!(read_u64(&b).unwrap().0, v);
    }
    for v in [i64::MIN, i64::MAX, 0, -1] {
        let mut b = Vec::new();
        write_i64(v, &mut b);
        assert_eq!(read_i64(&b).unwrap().0, v);
    }
}

#[test]
fn timestamps_roundtrip() {
    let mut s = 1u64;
    let ts: Vec<i64> = (0..2000)
        .map(|i| 1_700_000_000_000 + i * 1000 + (lcg(&mut s) % 5) as i64)
        .collect();
    let extremes = vec![i64::MIN, i64::MAX, 0, i64::MIN, i64::MAX];
    for data in [vec![], vec![i64::MIN], vec![i64::MAX], ts, extremes] {
        assert_eq!(
            delta_decode(&delta_encode(&data), usize::MAX).unwrap(),
            data
        );
        assert_eq!(dod_decode(&dod_encode(&data), usize::MAX).unwrap(), data);
    }
}

#[test]
fn floats_roundtrip_with_specials() {
    let mut s = 5u64;
    let mut v: Vec<f64> = (0..1000).map(|i| 20.0 + f64::from(i % 10) * 0.1).collect();
    v.extend([
        f64::NAN,
        f64::INFINITY,
        f64::NEG_INFINITY,
        -0.0,
        f64::MAX,
        f64::MIN,
    ]);
    v.extend((0..500).map(|_| f64::from_bits(lcg(&mut s))));
    let d = decode_f64(&encode_f64(&v), usize::MAX).unwrap();
    assert_eq!(bits(&d), bits(&v));
    for data in [vec![], vec![f64::NAN]] {
        let d = decode_f64(&encode_f64(&data), 10).unwrap();
        assert_eq!(bits(&d), bits(&data));
    }
}

#[test]
fn bitpack_roundtrip() {
    for data in [vec![], vec![0u64; 10], vec![3, 1, 2], vec![u64::MAX, 0]] {
        assert_eq!(
            bitpack::unpack(&bitpack::pack(&data), usize::MAX).unwrap(),
            data
        );
    }
}

#[test]
fn byte_codecs_through_frame() {
    let mut s = 3u64;
    let random: Vec<u8> = (0..3000).map(|_| lcg(&mut s) as u8).collect();
    let text = b"stream engine compression ".repeat(200);
    for codec in [Codec::Raw, Codec::Rle, Codec::Lz77] {
        for data in [
            &b""[..],
            &b"z"[..],
            &random[..],
            &text[..],
            &[0u8; 4096][..],
        ] {
            let f = compress(data, codec).unwrap();
            assert_eq!(decompress(&f, DEFAULT_MAX_DECOMPRESSED).unwrap(), data);
        }
    }
    let f = compress(&text, Codec::Lz77).unwrap();
    assert!(f.len() < text.len() / 5);
    let cfg = LzConfig {
        window_bits: 10,
        max_chain: 4,
        max_match: 64,
    };
    let f = compress_with(&text, Codec::Lz77, &cfg).unwrap();
    assert_eq!(decompress(&f, 1 << 20).unwrap(), text);
}

#[test]
fn typed_frames() {
    let ts = [i64::MIN, i64::MAX, 7];
    for c in [Codec::DeltaI64, Codec::DeltaOfDeltaI64] {
        let f = compress_i64(&ts, c).unwrap();
        assert_eq!(decompress_i64(&f, 1 << 10).unwrap(), ts);
    }
    let fl = [f64::NAN, 1.0, f64::NEG_INFINITY];
    let d = decompress_f64(&compress_f64(&fl).unwrap(), 1 << 10).unwrap();
    assert_eq!(bits(&d), bits(&fl));
    let us = [1u64, 2, u64::MAX];
    assert_eq!(
        decompress_u64(&compress_u64(&us).unwrap(), 1 << 10).unwrap(),
        us
    );
}

#[test]
fn corruption_yields_errors_not_panics() {
    let data = b"abcabcabcabcabcabc-xyz".repeat(30);
    for codec in [Codec::Raw, Codec::Rle, Codec::Lz77] {
        let f = compress(&data, codec).unwrap();
        for cut in 0..f.len() {
            assert!(decompress(&f[..cut], 1 << 20).is_err());
        }
        for i in 0..f.len() {
            let mut bad = f.clone();
            bad[i] ^= 0x55;
            let r = decompress(&bad, 1 << 20);
            if i >= 26 {
                assert!(matches!(r, Err(CompressionError::ChecksumMismatch { .. })));
            }
        }
    }
}

#[test]
fn zip_bomb_protection() {
    // 4 MiB de zeros comprimem para poucos bytes; o teto de 1 KiB deve barrar.
    let big = vec![0u8; 4 << 20];
    for codec in [Codec::Rle, Codec::Lz77] {
        let f = compress(&big, codec).unwrap();
        assert!(f.len() < 100_000);
        assert!(matches!(
            decompress(&f, 1024),
            Err(CompressionError::LimitExceeded { .. })
        ));
    }
    let forged = assemble(Codec::Lz77, u64::MAX, &[]);
    assert!(matches!(
        decompress(&forged, DEFAULT_MAX_DECOMPRESSED),
        Err(CompressionError::LimitExceeded { .. })
    ));
    let (info, _) = parse(&compress(b"abc", Codec::Raw).unwrap(), 10).unwrap();
    assert_eq!(info.raw_len, 3);
}
