//! Stream Engine Wire Frame (SEWF) codec.
//!
//! Provides a compact, framed binary protocol designed for streaming events and log records.
//! Supports variable-length integer encoding (LEB128), ZigZag encoding for signed timestamps,
//! optional Run-Length Encoding (RLE) payload compression, and CRC32 payload verification.

use crate::error::StreamError;

/// Protocol magic bytes identifying a Stream Engine Wire Frame ("SEWF").
pub const WIRE_MAGIC: [u8; 4] = *b"SEWF";

/// Protocol wire specification version.
pub const WIRE_VERSION: u8 = 1;

/// Flag indicating no special payload transformations.
pub const FLAG_NONE: u8 = 0x00;

/// Flag indicating that the payload is compressed using Run-Length Encoding (RLE).
pub const FLAG_COMPRESSED_RLE: u8 = 0x02;

/// Encodes an unsigned 64-bit integer into an LEB128 variable-length byte sequence.
///
/// Each byte holds 7 bits of data, with the most significant bit (0x80) set as a continuation
/// indicator for all bytes except the last.
pub fn encode_varint(mut val: u64, out: &mut Vec<u8>) {
    while val >= 0x80 {
        out.push(((val & 0x7F) as u8) | 0x80);
        val >>= 7;
    }
    out.push((val & 0x7F) as u8);
}

/// Decodes an LEB128 variable-length byte sequence into an unsigned 64-bit integer.
///
/// Returns a tuple containing the decoded `u64` value and the number of bytes consumed.
/// Returns a [`StreamError::Codec`] if the varint exceeds 64-bit representation or if
/// the input buffer terminates unexpectedly.
pub fn decode_varint(bytes: &[u8]) -> Result<(u64, usize), StreamError> {
    let mut result: u64 = 0;
    let mut shift: u32 = 0;
    let mut read_bytes: usize = 0;

    for &b in bytes {
        read_bytes += 1;
        if shift > 63 {
            return Err(StreamError::Codec(
                "Varint overflow: sequence exceeds 64-bit representation".to_string(),
            ));
        }

        let val = (b & 0x7F) as u64;
        if shift == 63 && val > 1 {
            return Err(StreamError::Codec(
                "Varint overflow: 64-bit value range exceeded".to_string(),
            ));
        }

        result |= val << shift;
        if (b & 0x80) == 0 {
            return Ok((result, read_bytes));
        }
        shift += 7;
    }

    Err(StreamError::Codec(
        "Unexpected EOF while decoding variable-length integer".to_string(),
    ))
}

/// Maps signed 64-bit integers onto unsigned 64-bit integers so that values with small absolute
/// magnitudes (both positive and negative) produce short varint representations.
#[inline]
pub fn zigzag_encode(val: i64) -> u64 {
    ((val as u64).wrapping_shl(1)) ^ ((val >> 63) as u64)
}

/// Inverts [`zigzag_encode`], mapping unsigned integers back into signed 64-bit integers.
#[inline]
pub fn zigzag_decode(val: u64) -> i64 {
    ((val >> 1) as i64) ^ (-((val & 1) as i64))
}

/// Compresses a byte slice using byte-level Run-Length Encoding (RLE).
///
/// Repeated consecutive bytes (up to 255 times) are emitted as `[count, byte]` pairs.
/// Empty inputs return an empty vector.
pub fn rle_compress(input: &[u8]) -> Vec<u8> {
    if input.is_empty() {
        return Vec::new();
    }

    let mut out = Vec::with_capacity(input.len());
    let mut i = 0;

    while i < input.len() {
        let byte = input[i];
        let mut count: usize = 1;

        while i + count < input.len() && input[i + count] == byte && count < 255 {
            count += 1;
        }

        out.push(count as u8);
        out.push(byte);
        i += count;
    }

    out
}

/// Decompresses a byte-level Run-Length Encoded (RLE) byte slice.
///
/// Expects pairs of `[count, byte]`. Returns [`StreamError::Codec`] if the length is odd
/// or if any run count is zero.
pub fn rle_decompress(input: &[u8]) -> Result<Vec<u8>, StreamError> {
    if input.is_empty() {
        return Ok(Vec::new());
    }

    if input.len() & 1 != 0 {
        return Err(StreamError::Codec(
            "RLE decompression failed: corrupt stream has an odd number of bytes".to_string(),
        ));
    }

    let mut out = Vec::with_capacity(input.len());
    let mut i = 0;

    while i < input.len() {
        let count = input[i];
        let byte = input[i + 1];

        if count == 0 {
            return Err(StreamError::Codec(
                "RLE decompression failed: run-length count of zero is invalid".to_string(),
            ));
        }

        out.resize(out.len() + count as usize, byte);
        i += 2;
    }

    Ok(out)
}

/// In-memory representation of a single wire frame.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WireFrame {
    /// Frame flags (e.g. [`FLAG_COMPRESSED_RLE`]).
    pub flags: u8,
    /// Monotonically increasing sequence number.
    pub sequence: u64,
    /// Timestamp in milliseconds since epoch (signed for delta support).
    pub timestamp_ms: i64,
    /// Application payload bytes (uncompressed in-memory).
    pub payload: Vec<u8>,
}

impl WireFrame {
    /// Creates a new `WireFrame` with default flags (`FLAG_NONE`).
    pub fn new(sequence: u64, timestamp_ms: i64, payload: Vec<u8>) -> Self {
        Self {
            flags: FLAG_NONE,
            sequence,
            timestamp_ms,
            payload,
        }
    }

    /// Creates a new `WireFrame` with explicit flags.
    pub fn with_flags(flags: u8, sequence: u64, timestamp_ms: i64, payload: Vec<u8>) -> Self {
        Self {
            flags,
            sequence,
            timestamp_ms,
            payload,
        }
    }

    /// Returns `true` if this frame has the RLE compression flag enabled.
    #[inline]
    pub fn is_rle_compressed(&self) -> bool {
        (self.flags & FLAG_COMPRESSED_RLE) != 0
    }

    /// Enables or disables RLE compression for this frame.
    pub fn set_rle_compressed(&mut self, enabled: bool) {
        if enabled {
            self.flags |= FLAG_COMPRESSED_RLE;
        } else {
            self.flags &= !FLAG_COMPRESSED_RLE;
        }
    }

    /// Encodes this frame into a binary buffer according to the SEWF format specification:
    ///
    /// - `[0..4]`: Magic bytes (`"SEWF"`)
    /// - `[4]`: Version (`1`)
    /// - `[5]`: Flags (`u8`)
    /// - `[..]`: Sequence (`varint u64`)
    /// - `[..]`: Timestamp (`zigzag varint i64`)
    /// - `[..]`: Wire payload length (`varint u64`)
    /// - `[..]`: Wire payload bytes (raw or RLE compressed)
    /// - `[..+4]`: CRC32 checksum of the wire payload (`4 bytes, little-endian`)
    pub fn encode(&self) -> Vec<u8> {
        let wire_payload = if self.is_rle_compressed() {
            rle_compress(&self.payload)
        } else {
            self.payload.clone()
        };

        let crc = crc32fast::hash(&wire_payload);

        let mut out = Vec::with_capacity(16 + wire_payload.len());
        out.extend_from_slice(&WIRE_MAGIC);
        out.push(WIRE_VERSION);
        out.push(self.flags);

        encode_varint(self.sequence, &mut out);
        encode_varint(zigzag_encode(self.timestamp_ms), &mut out);
        encode_varint(wire_payload.len() as u64, &mut out);

        out.extend_from_slice(&wire_payload);
        out.extend_from_slice(&crc.to_le_bytes());

        out
    }

    /// Decodes a single `WireFrame` from an entire byte slice.
    ///
    /// Ensures that all input bytes are consumed by the frame without trailing garbage.
    pub fn decode(bytes: &[u8]) -> Result<Self, StreamError> {
        let (frame, consumed) = Self::decode_single(bytes)?;
        if consumed != bytes.len() {
            return Err(StreamError::Codec(format!(
                "Trailing data in frame buffer: consumed {} of {} bytes",
                consumed,
                bytes.len()
            )));
        }
        Ok(frame)
    }

    /// Decodes a single frame from the beginning of `bytes`, returning the frame and
    /// the number of bytes consumed.
    pub fn decode_single(bytes: &[u8]) -> Result<(Self, usize), StreamError> {
        let min_header_len = 4 + 1 + 1; // Magic (4) + Version (1) + Flags (1)
        if bytes.len() < min_header_len {
            return Err(StreamError::Codec(
                "Incomplete frame: buffer smaller than minimum header length".to_string(),
            ));
        }

        if bytes[0..4] != WIRE_MAGIC {
            return Err(StreamError::Codec(format!(
                "Invalid wire magic: expected {:?}, got {:?}",
                WIRE_MAGIC,
                &bytes[0..4]
            )));
        }

        let version = bytes[4];
        if version != WIRE_VERSION {
            return Err(StreamError::Codec(format!(
                "Unsupported wire version: expected {}, got {}",
                WIRE_VERSION, version
            )));
        }

        let flags = bytes[5];
        let mut cursor = 6;

        let (sequence, seq_len) = decode_varint(&bytes[cursor..])?;
        cursor += seq_len;

        let (raw_ts, ts_len) = decode_varint(&bytes[cursor..])?;
        cursor += ts_len;
        let timestamp_ms = zigzag_decode(raw_ts);

        let (payload_len_u64, len_len) = decode_varint(&bytes[cursor..])?;
        cursor += len_len;

        let payload_len = usize::try_from(payload_len_u64).map_err(|_| {
            StreamError::Codec("Wire payload length exceeds pointer width".to_string())
        })?;

        if bytes.len() < cursor + payload_len + 4 {
            return Err(StreamError::Codec(format!(
                "Incomplete frame: expected {} bytes for payload and CRC, found {}",
                cursor + payload_len + 4,
                bytes.len()
            )));
        }

        let wire_payload = &bytes[cursor..cursor + payload_len];
        cursor += payload_len;

        let crc_bytes = [
            bytes[cursor],
            bytes[cursor + 1],
            bytes[cursor + 2],
            bytes[cursor + 3],
        ];
        cursor += 4;

        let expected_crc = u32::from_le_bytes(crc_bytes);
        let computed_crc = crc32fast::hash(wire_payload);

        if computed_crc != expected_crc {
            return Err(StreamError::Codec(format!(
                "CRC32 mismatch: expected 0x{:08X}, computed 0x{:08X}",
                expected_crc, computed_crc
            )));
        }

        let payload = if (flags & FLAG_COMPRESSED_RLE) != 0 {
            rle_decompress(wire_payload)?
        } else {
            wire_payload.to_vec()
        };

        Ok((
            WireFrame {
                flags,
                sequence,
                timestamp_ms,
                payload,
            },
            cursor,
        ))
    }

    /// Encodes a contiguous batch of `WireFrame` instances into a binary byte vector.
    pub fn encode_batch(frames: &[Self]) -> Vec<u8> {
        let mut out = Vec::new();
        for frame in frames {
            out.extend_from_slice(&frame.encode());
        }
        out
    }

    /// Decodes a contiguous sequence of frames from a binary byte buffer.
    pub fn decode_batch(mut bytes: &[u8]) -> Result<Vec<Self>, StreamError> {
        let mut frames = Vec::new();
        while !bytes.is_empty() {
            let (frame, consumed) = Self::decode_single(bytes)?;
            frames.push(frame);
            bytes = &bytes[consumed..];
        }
        Ok(frames)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_varint_roundtrip_basic() {
        let values = [0u64, 1, 63, 64, 127, 128, 255, 300, 16384, 1_000_000];
        for &val in &values {
            let mut buf = Vec::new();
            encode_varint(val, &mut buf);
            let (decoded, consumed) = decode_varint(&buf).expect("varint decode failed");
            assert_eq!(decoded, val);
            assert_eq!(consumed, buf.len());
        }
    }

    #[test]
    fn test_varint_boundaries_and_errors() {
        let max_val = u64::MAX;
        let mut buf = Vec::new();
        encode_varint(max_val, &mut buf);
        assert_eq!(buf.len(), 10);
        let (decoded, consumed) = decode_varint(&buf).expect("varint max failed");
        assert_eq!(decoded, max_val);
        assert_eq!(consumed, 10);

        // Incomplete varint (continuation bit set on EOF)
        assert!(decode_varint(&[0x80, 0x80]).is_err());
        assert!(decode_varint(&[]).is_err());

        // Overflow: 11 bytes all with continuation bits
        let overflow = vec![0xFF; 12];
        assert!(decode_varint(&overflow).is_err());
    }

    #[test]
    fn test_zigzag_roundtrip() {
        let cases = [
            0i64,
            -1,
            1,
            -2,
            2,
            -100,
            100,
            i32::MIN as i64,
            i32::MAX as i64,
            i64::MIN,
            i64::MAX,
        ];
        for &val in &cases {
            let encoded = zigzag_encode(val);
            let decoded = zigzag_decode(encoded);
            assert_eq!(decoded, val, "Zigzag failed for {}", val);
        }

        assert_eq!(zigzag_encode(0), 0);
        assert_eq!(zigzag_encode(-1), 1);
        assert_eq!(zigzag_encode(1), 2);
        assert_eq!(zigzag_encode(-2), 3);
    }

    #[test]
    fn test_rle_compression_roundtrip() {
        let empty: [u8; 0] = [];
        assert_eq!(rle_compress(&empty), Vec::<u8>::new());
        assert_eq!(rle_decompress(&[]).unwrap(), Vec::<u8>::new());

        let unrepeated = b"ABCDEFG";
        let comp = rle_compress(unrepeated);
        assert_eq!(rle_decompress(&comp).unwrap(), unrepeated);

        let repeated = vec![b'X'; 500];
        let comp_rep = rle_compress(&repeated);
        // 500 = 255 + 245 -> 4 bytes
        assert_eq!(comp_rep.len(), 4);
        assert_eq!(comp_rep[0], 255);
        assert_eq!(comp_rep[1], b'X');
        assert_eq!(comp_rep[2], 245);
        assert_eq!(comp_rep[3], b'X');
        assert_eq!(rle_decompress(&comp_rep).unwrap(), repeated);
    }

    #[test]
    fn test_rle_decompression_corrupt() {
        // Odd length stream
        assert!(rle_decompress(&[1, 65, 2]).is_err());

        // Run length of 0
        assert!(rle_decompress(&[0, 65]).is_err());
    }

    #[test]
    fn test_wire_frame_encode_decode_roundtrip() {
        let frame = WireFrame::new(1001, 1_700_000_123_456, b"Hello Stream Engine!".to_vec());
        let encoded = frame.encode();
        let decoded = WireFrame::decode(&encoded).expect("frame decoding failed");

        assert_eq!(frame, decoded);
        assert_eq!(decoded.sequence, 1001);
        assert_eq!(decoded.timestamp_ms, 1_700_000_123_456);
        assert_eq!(decoded.payload, b"Hello Stream Engine!");
        assert!(!decoded.is_rle_compressed());
    }

    #[test]
    fn test_wire_frame_rle_compressed_roundtrip() {
        let redundant_payload = vec![b'Z'; 1000];
        let mut frame = WireFrame::new(42, -500, redundant_payload.clone());
        frame.set_rle_compressed(true);

        let encoded = frame.encode();
        // Encoded wire frame must be far smaller than uncompressed payload
        assert!(encoded.len() < 100);

        let decoded = WireFrame::decode(&encoded).expect("compressed frame decode failed");
        assert_eq!(decoded.payload, redundant_payload);
        assert!(decoded.is_rle_compressed());
        assert_eq!(decoded.sequence, 42);
        assert_eq!(decoded.timestamp_ms, -500);
    }

    #[test]
    fn test_wire_frame_corrupt_magic_and_version() {
        let frame = WireFrame::new(1, 10, b"data".to_vec());
        let mut encoded = frame.encode();

        // Corrupt magic
        encoded[0] = b'X';
        assert!(WireFrame::decode(&encoded).is_err());

        // Restore magic, corrupt version
        encoded[0] = b'S';
        encoded[4] = 99;
        assert!(WireFrame::decode(&encoded).is_err());
    }

    #[test]
    fn test_wire_frame_crc_mismatch() {
        let frame = WireFrame::new(5, 50, b"sensitive data payload".to_vec());
        let mut encoded = frame.encode();

        // Corrupt payload byte
        let payload_pos = encoded.len() - 5;
        encoded[payload_pos] ^= 0xFF;

        let err = WireFrame::decode(&encoded).unwrap_err();
        match err {
            StreamError::Codec(msg) => assert!(msg.contains("CRC32 mismatch")),
            other => panic!("Expected Codec error with CRC32 mismatch, got {:?}", other),
        }
    }

    #[test]
    fn test_wire_frame_batch_roundtrip_and_empty() {
        let empty_batch: Vec<WireFrame> = Vec::new();
        let empty_bytes = WireFrame::encode_batch(&empty_batch);
        assert!(empty_bytes.is_empty());
        let decoded_empty = WireFrame::decode_batch(&empty_bytes).unwrap();
        assert!(decoded_empty.is_empty());

        let f1 = WireFrame::new(1, 100, b"event-1".to_vec());
        let mut f2 = WireFrame::new(2, 200, vec![b'A'; 200]);
        f2.set_rle_compressed(true);
        let f3 = WireFrame::new(3, 300, b"event-3".to_vec());

        let batch = vec![f1.clone(), f2.clone(), f3.clone()];
        let encoded_batch = WireFrame::encode_batch(&batch);
        let decoded_batch = WireFrame::decode_batch(&encoded_batch).expect("batch decode failed");

        assert_eq!(decoded_batch.len(), 3);
        assert_eq!(decoded_batch[0], f1);
        assert_eq!(decoded_batch[1], f2);
        assert_eq!(decoded_batch[2], f3);
    }

    #[test]
    fn test_wire_frame_trailing_data_detection() {
        let frame = WireFrame::new(1, 10, b"payload".to_vec());
        let mut encoded = frame.encode();
        encoded.push(0xFE); // Trailing garbage

        let err = WireFrame::decode(&encoded).unwrap_err();
        match err {
            StreamError::Codec(msg) => assert!(msg.contains("Trailing data")),
            other => panic!("Expected trailing data error, got {:?}", other),
        }
    }
}
