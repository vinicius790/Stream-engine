//! Módulo `compression`: codecs de compressão sem perdas para séries temporais e blocos de bytes.
//!
//! Componentes (todos determinísticos, sem `unsafe` e com memória limitada por tetos explícitos):
//!
//! - [`varint`]: LEB128 + zigzag e um leitor de bytes com erros tipados;
//! - [`delta`]: codificação delta e delta-de-delta para timestamps (`i64`);
//! - [`gorilla`]: compressão XOR de `f64` no estilo Gorilla;
//! - [`bits`]: escritor/leitor de bits usado pelos codecs acima;
//! - [`rle`]: run-length encoding de bytes (estilo PackBits);
//! - [`bitpack`]: empacotamento de inteiros pequenos com largura mínima de bits;
//! - [`lz`]: compressor de blocos estilo LZ77 (cadeia de hash, janela limitada);
//! - [`frame`]: contêiner com magic, id do codec, comprimentos e CRC32, com teto de tamanho
//!   descomprimido (proteção contra zip-bomb).
//!
//! Entrada truncada ou corrompida resulta sempre em [`CompressionError`]; nenhum caminho
//! dirigido por entrada entra em pânico.
//!
//! ```text
//! use stream_engine::compression::{compress, decompress, Codec};
//!
//! let quadro = compress(b"aaaaaaaabbbbbbbb", Codec::Lz77)?;
//! let bytes = decompress(&quadro, 1 << 20)?;
//! assert_eq!(bytes, b"aaaaaaaabbbbbbbb");
//! ```

pub mod bitpack;
pub mod bits;
pub mod delta;
pub mod error;
pub mod frame;
pub mod gorilla;
pub mod lz;
pub mod rle;
pub mod varint;

pub use self::bits::{BitReader, BitWriter};
pub use self::error::{CompressionError, Result};
pub use self::frame::{
    compress, compress_f64, compress_i64, compress_u64, compress_with, decompress, decompress_f64,
    decompress_i64, decompress_u64, Codec, FrameInfo, DEFAULT_MAX_DECOMPRESSED,
};
pub use self::lz::LzConfig;
pub use self::varint::ByteReader;
