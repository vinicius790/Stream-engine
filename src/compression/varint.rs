//! LEB128 (varint) sem sinal, zigzag para inteiros com sinal e um leitor de bytes seguro.

use crate::compression::error::{CompressionError, Result};

/// Tamanho máximo, em bytes, de um varint de 64 bits.
pub const MAX_VARINT_LEN: usize = 10;

/// Mapeia `i64` para `u64` de modo que valores pequenos em módulo ficam pequenos.
pub fn zigzag_encode(v: i64) -> u64 {
    ((v << 1) ^ (v >> 63)) as u64
}

/// Inverso de [`zigzag_encode`].
pub fn zigzag_decode(v: u64) -> i64 {
    ((v >> 1) as i64) ^ -((v & 1) as i64)
}

/// Acrescenta `v` em LEB128 ao buffer.
pub fn write_u64(mut v: u64, out: &mut Vec<u8>) {
    while v >= 0x80 {
        out.push(((v & 0x7F) as u8) | 0x80);
        v >>= 7;
    }
    out.push(v as u8);
}

/// Acrescenta `v` em zigzag + LEB128 ao buffer.
pub fn write_i64(v: i64, out: &mut Vec<u8>) {
    write_u64(zigzag_encode(v), out);
}

/// Decodifica um varint no início de `buf`; devolve valor e bytes consumidos.
///
/// Falha com [`CompressionError::Truncated`] se faltarem bytes e com
/// [`CompressionError::InvalidVarint`] se o valor exceder 64 bits.
pub fn read_u64(buf: &[u8]) -> Result<(u64, usize)> {
    let mut result: u64 = 0;
    for i in 0..MAX_VARINT_LEN {
        let b = *buf.get(i).ok_or(CompressionError::Truncated)?;
        if i == MAX_VARINT_LEN - 1 && b > 1 {
            return Err(CompressionError::InvalidVarint);
        }
        result |= u64::from(b & 0x7F) << (7 * i);
        if b & 0x80 == 0 {
            return Ok((result, i + 1));
        }
    }
    Err(CompressionError::InvalidVarint)
}

/// Decodifica um varint com sinal (zigzag).
pub fn read_i64(buf: &[u8]) -> Result<(i64, usize)> {
    let (v, n) = read_u64(buf)?;
    Ok((zigzag_decode(v), n))
}

/// Leitor sequencial de bytes com verificação de limites.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ByteReader<'a> {
    buf: &'a [u8],
    pos: usize,
}

impl<'a> ByteReader<'a> {
    /// Cria um leitor no início de `buf`.
    pub fn new(buf: &'a [u8]) -> Self {
        Self { buf, pos: 0 }
    }

    /// Posição atual em bytes.
    pub fn position(&self) -> usize {
        self.pos
    }

    /// Bytes ainda não lidos.
    pub fn remaining(&self) -> usize {
        self.buf.len().saturating_sub(self.pos)
    }

    /// Indica se toda a entrada foi consumida.
    pub fn is_empty(&self) -> bool {
        self.remaining() == 0
    }

    /// Fatia dos bytes restantes, sem avançar.
    pub fn rest(&self) -> &'a [u8] {
        self.buf.get(self.pos..).unwrap_or(&[])
    }

    /// Lê um byte.
    pub fn read_u8(&mut self) -> Result<u8> {
        let b = *self.buf.get(self.pos).ok_or(CompressionError::Truncated)?;
        self.pos += 1;
        Ok(b)
    }

    /// Lê exatamente `n` bytes.
    pub fn read_bytes(&mut self, n: usize) -> Result<&'a [u8]> {
        let end = self.pos.checked_add(n).ok_or(CompressionError::Truncated)?;
        let s = self
            .buf
            .get(self.pos..end)
            .ok_or(CompressionError::Truncated)?;
        self.pos = end;
        Ok(s)
    }

    /// Lê um varint sem sinal.
    pub fn read_varint(&mut self) -> Result<u64> {
        let (v, n) = read_u64(self.rest())?;
        self.pos += n;
        Ok(v)
    }

    /// Lê um varint com sinal (zigzag).
    pub fn read_zigzag(&mut self) -> Result<i64> {
        Ok(zigzag_decode(self.read_varint()?))
    }

    /// Lê um `u32` little-endian.
    pub fn read_u32_le(&mut self) -> Result<u32> {
        let b: [u8; 4] = self
            .read_bytes(4)?
            .try_into()
            .map_err(|_| CompressionError::Truncated)?;
        Ok(u32::from_le_bytes(b))
    }

    /// Lê um `u64` little-endian.
    pub fn read_u64_le(&mut self) -> Result<u64> {
        let b: [u8; 8] = self
            .read_bytes(8)?
            .try_into()
            .map_err(|_| CompressionError::Truncated)?;
        Ok(u64::from_le_bytes(b))
    }

    /// Lê uma contagem de itens (varint) e a valida contra `max_items`.
    pub fn read_count(&mut self, max_items: usize) -> Result<usize> {
        let c = self.read_varint()?;
        match usize::try_from(c) {
            Ok(n) if n <= max_items => Ok(n),
            _ => Err(CompressionError::LimitExceeded {
                requested: c,
                limit: max_items as u64,
            }),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn varint_roundtrip_edges() {
        let vals = [
            0u64,
            1,
            127,
            128,
            300,
            16383,
            16384,
            u32::MAX as u64,
            u64::MAX - 1,
            u64::MAX,
        ];
        for v in vals {
            let mut b = Vec::new();
            write_u64(v, &mut b);
            assert!(b.len() <= MAX_VARINT_LEN);
            assert_eq!(read_u64(&b).unwrap(), (v, b.len()));
        }
    }

    #[test]
    fn varint_known_encoding() {
        let mut b = Vec::new();
        write_u64(300, &mut b);
        assert_eq!(b, vec![0xAC, 0x02]);
        b.clear();
        write_u64(u64::MAX, &mut b);
        assert_eq!(b.len(), 10);
    }

    #[test]
    fn zigzag_roundtrip_and_order() {
        for v in [0i64, -1, 1, -2, 2, i64::MIN, i64::MAX, i64::MIN + 1] {
            assert_eq!(zigzag_decode(zigzag_encode(v)), v);
            let mut b = Vec::new();
            write_i64(v, &mut b);
            assert_eq!(read_i64(&b).unwrap(), (v, b.len()));
        }
        assert_eq!(zigzag_encode(0), 0);
        assert_eq!(zigzag_encode(-1), 1);
        assert_eq!(zigzag_encode(1), 2);
        assert_eq!(zigzag_encode(i64::MIN), u64::MAX);
    }

    #[test]
    fn varint_errors() {
        assert_eq!(read_u64(&[]), Err(CompressionError::Truncated));
        assert_eq!(read_u64(&[0x80]), Err(CompressionError::Truncated));
        let overlong = [0xFFu8; 10];
        assert_eq!(read_u64(&overlong), Err(CompressionError::InvalidVarint));
        let mut too_big = vec![0xFFu8; 9];
        too_big.push(0x02);
        assert_eq!(read_u64(&too_big), Err(CompressionError::InvalidVarint));
        let eleven = [0x80u8; 11];
        assert_eq!(read_u64(&eleven), Err(CompressionError::InvalidVarint));
    }

    #[test]
    fn reader_basics() {
        let data = [7u8, 1, 2, 3, 4, 5, 6, 7, 8, 9, 0xAC, 0x02];
        let mut r = ByteReader::new(&data);
        assert_eq!(r.read_u8().unwrap(), 7);
        assert_eq!(r.read_u32_le().unwrap(), 0x0403_0201);
        assert_eq!(r.read_bytes(4).unwrap(), &[5, 6, 7, 8]);
        assert_eq!(r.position(), 9);
        assert_eq!(r.remaining(), 3);
        assert_eq!(r.read_u8().unwrap(), 9);
        assert_eq!(r.read_varint().unwrap(), 300);
        assert!(r.is_empty());
        assert_eq!(r.read_u8(), Err(CompressionError::Truncated));
        assert_eq!(r.rest(), &[] as &[u8]);
    }

    #[test]
    fn reader_bounds() {
        let mut r = ByteReader::new(&[1, 2, 3]);
        assert_eq!(r.read_bytes(usize::MAX), Err(CompressionError::Truncated));
        assert_eq!(r.read_bytes(4), Err(CompressionError::Truncated));
        assert_eq!(r.read_u64_le(), Err(CompressionError::Truncated));
        assert_eq!(r.position(), 0);
    }

    #[test]
    fn read_count_limits() {
        let mut b = Vec::new();
        write_u64(10, &mut b);
        assert_eq!(ByteReader::new(&b).read_count(10).unwrap(), 10);
        assert_eq!(
            ByteReader::new(&b).read_count(9),
            Err(CompressionError::LimitExceeded {
                requested: 10,
                limit: 9
            })
        );
        b.clear();
        write_u64(u64::MAX, &mut b);
        assert!(ByteReader::new(&b).read_count(usize::MAX - 1).is_err());
    }

    #[test]
    fn le_readers() {
        let mut r = ByteReader::new(&[1, 0, 0, 0, 2, 0, 0, 0, 0, 0, 0, 0]);
        assert_eq!(r.read_u32_le().unwrap(), 1);
        assert_eq!(r.read_u64_le().unwrap(), 2);
    }
}
