//! Escritor e leitor de bits (MSB primeiro) usados pelos codecs Gorilla e bit-packing.

use crate::compression::error::{CompressionError, Result};

/// Escritor de bits em um buffer de bytes; o último byte é preenchido com zeros.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct BitWriter {
    bytes: Vec<u8>,
    cur: u8,
    used: u8,
}

impl BitWriter {
    /// Cria um escritor vazio.
    pub fn new() -> Self {
        Self::default()
    }

    /// Escreve um único bit.
    pub fn write_bit(&mut self, bit: bool) {
        self.cur = (self.cur << 1) | u8::from(bit);
        self.used += 1;
        if self.used == 8 {
            self.bytes.push(self.cur);
            self.cur = 0;
            self.used = 0;
        }
    }

    /// Escreve os `n` bits menos significativos de `value` (MSB primeiro). `n` é limitado a 64.
    pub fn write_bits(&mut self, value: u64, n: u8) {
        let n = n.min(64);
        for i in (0..n).rev() {
            self.write_bit((value >> i) & 1 == 1);
        }
    }

    /// Número de bits escritos até agora.
    pub fn bit_len(&self) -> usize {
        self.bytes
            .len()
            .saturating_mul(8)
            .saturating_add(usize::from(self.used))
    }

    /// Finaliza (preenchendo com zeros) e devolve os bytes.
    pub fn finish(mut self) -> Vec<u8> {
        if self.used > 0 {
            self.bytes.push(self.cur << (8 - self.used));
        }
        self.bytes
    }
}

/// Leitor de bits sobre uma fatia de bytes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BitReader<'a> {
    buf: &'a [u8],
    pos: usize,
}

impl<'a> BitReader<'a> {
    /// Cria um leitor no início de `buf`.
    pub fn new(buf: &'a [u8]) -> Self {
        Self { buf, pos: 0 }
    }

    /// Bits ainda não lidos.
    pub fn remaining_bits(&self) -> usize {
        self.buf.len().saturating_mul(8).saturating_sub(self.pos)
    }

    /// Lê um bit; falha com [`CompressionError::Truncated`] no fim da entrada.
    pub fn read_bit(&mut self) -> Result<bool> {
        let byte = *self
            .buf
            .get(self.pos >> 3)
            .ok_or(CompressionError::Truncated)?;
        let bit = (byte >> (7 - (self.pos & 7))) & 1 == 1;
        self.pos += 1;
        Ok(bit)
    }

    /// Lê `n` bits (até 64) como inteiro, MSB primeiro.
    pub fn read_bits(&mut self, n: u8) -> Result<u64> {
        if n > 64 {
            return Err(CompressionError::InvalidArgument("mais de 64 bits"));
        }
        if usize::from(n) > self.remaining_bits() {
            return Err(CompressionError::Truncated);
        }
        let mut acc = 0u64;
        for _ in 0..n {
            acc = (acc << 1) | u64::from(self.read_bit()?);
        }
        Ok(acc)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn write_read_mixed() {
        let mut w = BitWriter::new();
        w.write_bit(true);
        w.write_bits(0b101, 3);
        w.write_bits(u64::MAX, 64);
        w.write_bits(0, 0);
        w.write_bits(5, 7);
        assert_eq!(w.bit_len(), 1 + 3 + 64 + 7);
        let b = w.finish();
        assert_eq!(b.len(), 10);
        let mut r = BitReader::new(&b);
        assert!(r.read_bit().unwrap());
        assert_eq!(r.read_bits(3).unwrap(), 0b101);
        assert_eq!(r.read_bits(64).unwrap(), u64::MAX);
        assert_eq!(r.read_bits(7).unwrap(), 5);
        assert_eq!(r.remaining_bits(), 5);
    }

    #[test]
    fn padding_is_zero_and_msb_first() {
        let mut w = BitWriter::new();
        w.write_bits(0b1, 1);
        assert_eq!(w.finish(), vec![0b1000_0000]);
        let mut w = BitWriter::new();
        w.write_bits(0xAB, 8);
        assert_eq!(w.finish(), vec![0xAB]);
        assert!(BitWriter::new().finish().is_empty());
    }

    #[test]
    fn truncation_errors() {
        let mut r = BitReader::new(&[0xFF]);
        assert_eq!(r.read_bits(9), Err(CompressionError::Truncated));
        assert_eq!(r.read_bits(8).unwrap(), 0xFF);
        assert_eq!(r.read_bit(), Err(CompressionError::Truncated));
        assert!(r.read_bits(65).is_err());
        assert_eq!(r.remaining_bits(), 0);
    }

    #[test]
    fn write_bits_masks_high_bits() {
        let mut w = BitWriter::new();
        w.write_bits(0xFF, 4);
        assert_eq!(w.finish(), vec![0xF0]);
    }
}
