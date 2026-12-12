//! Demonstração do módulo `compression`: compressão de série temporal, floats e blocos de bytes.

use stream_engine::compression::{
    compress, compress_f64, compress_i64, decompress, decompress_f64, decompress_i64, Codec,
    CompressionError, DEFAULT_MAX_DECOMPRESSED,
};

fn main() {
    if let Err(e) = run() {
        eprintln!("erro: {e}");
    }
}

fn run() -> Result<(), CompressionError> {
    let ts: Vec<i64> = (0..10_000).map(|i| 1_700_000_000_000 + i * 1000).collect();
    let f = compress_i64(&ts, Codec::DeltaOfDeltaI64)?;
    assert_eq!(decompress_i64(&f, DEFAULT_MAX_DECOMPRESSED)?, ts);
    println!("timestamps: {} -> {} bytes", ts.len() * 8, f.len());

    let vals: Vec<f64> = (0..10_000)
        .map(|i| 20.0 + f64::from(i % 20) * 0.25)
        .collect();
    let f = compress_f64(&vals)?;
    assert_eq!(
        decompress_f64(&f, DEFAULT_MAX_DECOMPRESSED)?.len(),
        vals.len()
    );
    println!("floats: {} -> {} bytes", vals.len() * 8, f.len());

    let text = b"stream engine compression demo ".repeat(500);
    for codec in [Codec::Rle, Codec::Lz77] {
        let f = compress(&text, codec)?;
        assert_eq!(decompress(&f, DEFAULT_MAX_DECOMPRESSED)?, text);
        println!("{codec:?}: {} -> {} bytes", text.len(), f.len());
    }

    let path = std::env::temp_dir().join("compression_demo.secp");
    let frame = compress(&text, Codec::Lz77)?;
    if std::fs::write(&path, &frame).is_ok() {
        println!("quadro gravado em {}", path.display());
        let _ = std::fs::remove_file(&path);
    }
    match decompress(&frame, 100) {
        Err(e) => println!("teto de 100 bytes recusado: {e}"),
        Ok(_) => println!("inesperado: teto não aplicado"),
    }
    Ok(())
}
