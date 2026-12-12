//! High-Performance Columnar Compression & Encoding Engine
//!
//! Provides enterprise-grade columnar encoding and compression codecs:
//! - **Dictionary Encoding (`DictionaryColumn`)**: High cardinality string compression with fast integer codes.
//! - **Run-Length Encoding (`RleColumn<T>`)**: Run-length compression for repeated contiguous values.
//! - **Bit-Packing (`BitPackedColumn`)**: Custom integer bit-width packing into 64-bit words.
//! - **Patched Frame-of-Reference (`PforDeltaColumn`)**: 90th percentile bit-width with patched outlier lists.
//! - **Gorilla Delta-of-Delta (`DeltaOfDeltaColumn`)**: Monotonic timestamp compression with variable-length bit headers.
//! - **Front-Coding Dictionary (`FrontCodedDictionary`)**: Prefix-sharing compression for ordered string indices.
//! - **Adaptive Compressor (`AdaptiveColumnCompressor`)**: Heuristic-based automatic codec selector.

use serde::{Deserialize, Serialize};
use std::collections::HashMap;

// ============================================================================
// Bit-Level Packing & Unpacking Primitives
// ============================================================================

/// Packs a slice of 64-bit unsigned integers into contiguous 64-bit words using `bit_width` bits per item.
pub fn pack_u64_slice(values: &[u64], bit_width: u8) -> Vec<u64> {
    if values.is_empty() || bit_width == 0 {
        return Vec::new();
    }
    let mut data = Vec::new();
    let mut current_word: u64 = 0;
    let mut bits_in_current: u8 = 0;
    let mask = if bit_width == 64 {
        u64::MAX
    } else {
        (1u64 << bit_width) - 1
    };

    for &val in values {
        let val_u64 = val & mask;
        if bits_in_current + bit_width <= 64 {
            current_word |= val_u64 << bits_in_current;
            bits_in_current += bit_width;
            if bits_in_current == 64 {
                data.push(current_word);
                current_word = 0;
                bits_in_current = 0;
            }
        } else {
            let space = 64 - bits_in_current;
            current_word |= (val_u64 & ((1u64 << space) - 1)) << bits_in_current;
            data.push(current_word);
            let rem = bit_width - space;
            current_word = val_u64 >> space;
            bits_in_current = rem;
        }
    }
    if bits_in_current > 0 {
        data.push(current_word);
    }
    data
}

/// Unpacks `count` items of `bit_width` bits from a slice of packed 64-bit words.
pub fn unpack_u64_slice(data: &[u64], bit_width: u8, count: usize) -> Vec<u64> {
    if count == 0 {
        return Vec::new();
    }
    if bit_width == 0 {
        return vec![0; count];
    }
    let mut decoded = Vec::with_capacity(count);
    let mut word_idx = 0;
    let mut bit_offset = 0;
    let mask = if bit_width == 64 {
        u64::MAX
    } else {
        (1u64 << bit_width) - 1
    };

    for _ in 0..count {
        if bit_offset + bit_width <= 64 {
            let val = (data[word_idx] >> bit_offset) & mask;
            decoded.push(val);
            bit_offset += bit_width;
            if bit_offset == 64 {
                bit_offset = 0;
                word_idx += 1;
            }
        } else {
            let space = 64 - bit_offset;
            let low = (data[word_idx] >> bit_offset) & ((1u64 << space) - 1);
            word_idx += 1;
            let rem = bit_width - space;
            let high = data[word_idx] & ((1u64 << rem) - 1);
            let val = low | (high << space);
            decoded.push(val);
            bit_offset = rem;
        }
    }
    decoded
}

// ============================================================================
// Dictionary Encoding
// ============================================================================

/// String column compressed via dictionary encoding.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct DictionaryColumn {
    pub dictionary: Vec<String>,
    pub indices: Vec<u32>,
}

impl DictionaryColumn {
    /// Encodes a slice of string references into dictionary representation.
    pub fn encode(values: &[&str]) -> Self {
        let mut dict_map: HashMap<&str, u32> = HashMap::new();
        let mut dictionary: Vec<String> = Vec::new();
        let mut indices: Vec<u32> = Vec::with_capacity(values.len());

        for &val in values {
            let code = match dict_map.get(val) {
                Some(&idx) => idx,
                None => {
                    let next_idx = dictionary.len() as u32;
                    dict_map.insert(val, next_idx);
                    dictionary.push(val.to_string());
                    next_idx
                }
            };
            indices.push(code);
        }

        Self {
            dictionary,
            indices,
        }
    }

    /// Reconstructs original string values from dictionary indices.
    pub fn decode(&self) -> Vec<String> {
        self.indices
            .iter()
            .map(|&idx| {
                self.dictionary
                    .get(idx as usize)
                    .cloned()
                    .unwrap_or_default()
            })
            .collect()
    }

    /// Resolves the integer code for a given term, if present in the dictionary.
    pub fn lookup_code(&self, val: &str) -> Option<u32> {
        self.dictionary
            .iter()
            .position(|term| term == val)
            .map(|pos| pos as u32)
    }

    /// Filters rows matching `val` directly on integer codes without decoding strings.
    pub fn filter_equals(&self, val: &str) -> Vec<usize> {
        match self.lookup_code(val) {
            Some(target_code) => self
                .indices
                .iter()
                .enumerate()
                .filter_map(|(idx, &code)| if code == target_code { Some(idx) } else { None })
                .collect(),
            None => Vec::new(),
        }
    }

    /// Calculates ratio of uncompressed raw string bytes to compressed dictionary bytes.
    pub fn compression_ratio(&self) -> f64 {
        if self.indices.is_empty() {
            return 1.0;
        }
        let uncompressed_bytes: usize = self
            .indices
            .iter()
            .map(|&idx| self.dictionary[idx as usize].len())
            .sum();
        let dict_bytes: usize = self.dictionary.iter().map(|s| s.len()).sum();
        let indices_bytes: usize = self.indices.len() * std::mem::size_of::<u32>();
        let compressed_bytes = dict_bytes + indices_bytes;

        if compressed_bytes == 0 {
            1.0
        } else {
            uncompressed_bytes as f64 / compressed_bytes as f64
        }
    }
}

// ============================================================================
// Run-Length Encoding (RLE)
// ============================================================================

/// Column compressed using Run-Length Encoding for contiguous identical values.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct RleColumn<T> {
    pub values: Vec<T>,
    pub run_lengths: Vec<u32>,
}

impl<T: Clone + PartialEq> RleColumn<T> {
    /// Compresses contiguous repeated values into (value, count) pairs.
    pub fn encode(values: &[T]) -> Self {
        if values.is_empty() {
            return Self {
                values: Vec::new(),
                run_lengths: Vec::new(),
            };
        }

        let mut out_values = Vec::new();
        let mut run_lengths = Vec::new();

        let mut current_val = values[0].clone();
        let mut current_run = 1u32;

        for item in &values[1..] {
            if *item == current_val {
                current_run += 1;
            } else {
                out_values.push(current_val);
                run_lengths.push(current_run);
                current_val = item.clone();
                current_run = 1;
            }
        }
        out_values.push(current_val);
        run_lengths.push(current_run);

        Self {
            values: out_values,
            run_lengths,
        }
    }

    /// Decompresses run-length encoded pairs back to full sequence.
    pub fn decode(&self) -> Vec<T> {
        let total_len: usize = self.run_lengths.iter().map(|&r| r as usize).sum();
        let mut result = Vec::with_capacity(total_len);
        for (val, &run) in self.values.iter().zip(self.run_lengths.iter()) {
            for _ in 0..run {
                result.push(val.clone());
            }
        }
        result
    }

    /// Number of distinct contiguous runs.
    pub fn run_count(&self) -> usize {
        self.values.len()
    }
}

// ============================================================================
// Bit-Packed Column
// ============================================================================

/// Column storing unsigned 32-bit integers bit-packed into 64-bit words.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct BitPackedColumn {
    pub data: Vec<u64>,
    pub bit_width: u8,
    pub count: usize,
}

impl BitPackedColumn {
    /// Packs `values` using specified bit width per element.
    pub fn encode(values: &[u32], bit_width: u8) -> Self {
        let values_u64: Vec<u64> = values.iter().map(|&v| v as u64).collect();
        let data = pack_u64_slice(&values_u64, bit_width);
        Self {
            data,
            bit_width,
            count: values.len(),
        }
    }

    /// Decodes bit-packed entries back to standard u32 vector.
    pub fn decode(&self) -> Vec<u32> {
        let unpacked = unpack_u64_slice(&self.data, self.bit_width, self.count);
        unpacked.into_iter().map(|v| v as u32).collect()
    }

    /// Compression ratio comparing 32-bit raw representation against packed storage.
    pub fn compression_ratio(&self) -> f64 {
        if self.count == 0 {
            return 1.0;
        }
        let uncompressed_bytes = self.count * std::mem::size_of::<u32>();
        let compressed_bytes = self.data.len() * std::mem::size_of::<u64>();
        if compressed_bytes == 0 {
            1.0
        } else {
            uncompressed_bytes as f64 / compressed_bytes as f64
        }
    }
}

// ============================================================================
// Patched Frame-of-Reference (PFOR-Delta)
// ============================================================================

/// Outlier patch entry for PFOR-Delta compression.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct PforException {
    pub index: u16,
    pub high_value: u64,
}

/// Block of numbers encoded with Frame-of-Reference and outlier patching.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct PforDeltaBlock {
    pub base_value: u64,
    pub bit_width: u8,
    pub packed_data: Vec<u64>,
    pub exceptions: Vec<PforException>,
    pub len: usize,
}

/// Column compressed using Patched Frame-of-Reference (PFOR-Delta).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct PforDeltaColumn {
    pub blocks: Vec<PforDeltaBlock>,
    pub block_size: usize,
    pub total_count: usize,
}

impl PforDeltaColumn {
    /// Compresses a slice of 64-bit integers with default block size 128.
    pub fn encode(values: &[u64]) -> Self {
        Self::encode_with_block_size(values, 128)
    }

    /// Compresses values using a custom block size.
    pub fn encode_with_block_size(values: &[u64], block_size: usize) -> Self {
        let mut blocks = Vec::new();
        let total_count = values.len();

        for chunk in values.chunks(block_size) {
            if chunk.is_empty() {
                continue;
            }
            let base_value = *chunk.iter().min().unwrap_or(&0);
            let residuals: Vec<u64> = chunk.iter().map(|&v| v - base_value).collect();

            // Determine bit width from 90th percentile to avoid outlier distortion
            let mut sorted_res = residuals.clone();
            sorted_res.sort_unstable();
            let p90_idx = (sorted_res.len() * 9) / 10;
            let p90_val = sorted_res[p90_idx];

            let bit_width = if p90_val == 0 {
                0u8
            } else {
                (64 - p90_val.leading_zeros()) as u8
            };

            let mut low_values = Vec::with_capacity(chunk.len());
            let mut exceptions = Vec::new();

            for (idx, &res) in residuals.iter().enumerate() {
                if bit_width >= 64 {
                    low_values.push(res);
                } else {
                    let high = res >> bit_width;
                    let low = res
                        & if bit_width == 0 {
                            0
                        } else {
                            (1u64 << bit_width) - 1
                        };
                    low_values.push(low);
                    if high > 0 {
                        exceptions.push(PforException {
                            index: idx as u16,
                            high_value: high,
                        });
                    }
                }
            }

            let packed_data = pack_u64_slice(&low_values, bit_width);
            blocks.push(PforDeltaBlock {
                base_value,
                bit_width,
                packed_data,
                exceptions,
                len: chunk.len(),
            });
        }

        Self {
            blocks,
            block_size,
            total_count,
        }
    }

    /// Decompresses all blocks into the original integer sequence.
    pub fn decode(&self) -> Vec<u64> {
        let mut result = Vec::with_capacity(self.total_count);
        for block in &self.blocks {
            let mut unpacked = unpack_u64_slice(&block.packed_data, block.bit_width, block.len);
            for exc in &block.exceptions {
                if (exc.index as usize) < unpacked.len() {
                    let shift = block.bit_width;
                    unpacked[exc.index as usize] |= exc.high_value << shift;
                }
            }
            for val in unpacked {
                result.push(block.base_value + val);
            }
        }
        result
    }

    /// Predicate pushdown: finds indices where `value > threshold` without decompressing unaffected items.
    pub fn filter_greater_than(&self, threshold: u64) -> Vec<usize> {
        let mut matching_indices = Vec::new();
        let mut global_offset = 0;

        for block in &self.blocks {
            if block.base_value > threshold {
                for i in 0..block.len {
                    matching_indices.push(global_offset + i);
                }
                global_offset += block.len;
                continue;
            }

            let max_regular_res = if block.bit_width >= 64 {
                u64::MAX
            } else if block.bit_width == 0 {
                0
            } else {
                (1u64 << block.bit_width) - 1
            };
            let max_regular = block.base_value.saturating_add(max_regular_res);

            if max_regular <= threshold {
                // Regular values cannot exceed threshold; only check outlier patches
                let low_vals = unpack_u64_slice(&block.packed_data, block.bit_width, block.len);
                for exc in &block.exceptions {
                    let idx = exc.index as usize;
                    if idx < low_vals.len() {
                        let full_val = block.base_value
                            + (low_vals[idx] | (exc.high_value << block.bit_width));
                        if full_val > threshold {
                            matching_indices.push(global_offset + idx);
                        }
                    }
                }
            } else {
                // Decompress and evaluate block
                let mut unpacked = unpack_u64_slice(&block.packed_data, block.bit_width, block.len);
                for exc in &block.exceptions {
                    if (exc.index as usize) < unpacked.len() {
                        unpacked[exc.index as usize] |= exc.high_value << block.bit_width;
                    }
                }
                for (i, val) in unpacked.into_iter().enumerate() {
                    if block.base_value + val > threshold {
                        matching_indices.push(global_offset + i);
                    }
                }
            }

            global_offset += block.len;
        }

        matching_indices.sort_unstable();
        matching_indices
    }

    /// Compression ratio relative to raw 64-bit storage.
    pub fn compression_ratio(&self) -> f64 {
        if self.total_count == 0 {
            return 1.0;
        }
        let uncompressed_bytes = self.total_count * std::mem::size_of::<u64>();
        let mut compressed_bytes = 0;
        for b in &self.blocks {
            compressed_bytes += std::mem::size_of::<u64>(); // base_value
            compressed_bytes += 1; // bit_width
            compressed_bytes += b.packed_data.len() * std::mem::size_of::<u64>();
            compressed_bytes += b.exceptions.len() * std::mem::size_of::<PforException>();
        }
        if compressed_bytes == 0 {
            1.0
        } else {
            uncompressed_bytes as f64 / compressed_bytes as f64
        }
    }
}

// ============================================================================
// Gorilla Delta-of-Delta Timestamp Encoding
// ============================================================================

/// Dynamic bit writer for variable-length Gorilla encoding.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct BitWriter {
    pub bytes: Vec<u8>,
    pub current_byte: u8,
    pub num_bits_in_current: u8,
    pub total_bits: usize,
}

impl BitWriter {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn write_bit(&mut self, bit: bool) {
        self.current_byte = (self.current_byte << 1) | (if bit { 1 } else { 0 });
        self.num_bits_in_current += 1;
        self.total_bits += 1;
        if self.num_bits_in_current == 8 {
            self.bytes.push(self.current_byte);
            self.current_byte = 0;
            self.num_bits_in_current = 0;
        }
    }

    pub fn write_bits(&mut self, value: u64, bit_count: u8) {
        for i in (0..bit_count).rev() {
            let bit = ((value >> i) & 1) != 0;
            self.write_bit(bit);
        }
    }

    pub fn flush(&mut self) {
        if self.num_bits_in_current > 0 {
            let shifted = self.current_byte << (8 - self.num_bits_in_current);
            self.bytes.push(shifted);
            self.current_byte = 0;
            self.num_bits_in_current = 0;
        }
    }
}

/// Bit reader for unpacking variable-length bitstreams.
pub struct BitReader<'a> {
    bytes: &'a [u8],
    total_bits: usize,
    bits_read: usize,
}

impl<'a> BitReader<'a> {
    pub fn new(bytes: &'a [u8], total_bits: usize) -> Self {
        Self {
            bytes,
            total_bits,
            bits_read: 0,
        }
    }

    pub fn read_bit(&mut self) -> Option<bool> {
        if self.bits_read >= self.total_bits {
            return None;
        }
        let byte_idx = self.bits_read / 8;
        let bit_in_byte = 7 - (self.bits_read % 8);
        let bit = (self.bytes[byte_idx] >> bit_in_byte) & 1;
        self.bits_read += 1;
        Some(bit != 0)
    }

    pub fn read_bits(&mut self, count: u8) -> Option<u64> {
        let mut result = 0u64;
        for _ in 0..count {
            let bit = self.read_bit()?;
            result = (result << 1) | (if bit { 1 } else { 0 });
        }
        Some(result)
    }
}

/// Gorilla-style Delta-of-Delta timestamp compression.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct DeltaOfDeltaColumn {
    pub first_timestamp: u64,
    pub first_delta: i64,
    pub bit_writer: BitWriter,
    pub count: usize,
}

impl DeltaOfDeltaColumn {
    /// Encodes a sequence of monotonic or near-monotonic timestamps.
    pub fn encode(timestamps: &[u64]) -> Self {
        if timestamps.is_empty() {
            return Self {
                first_timestamp: 0,
                first_delta: 0,
                bit_writer: BitWriter::new(),
                count: 0,
            };
        }
        if timestamps.len() == 1 {
            return Self {
                first_timestamp: timestamps[0],
                first_delta: 0,
                bit_writer: BitWriter::new(),
                count: 1,
            };
        }

        let first_timestamp = timestamps[0];
        let first_delta = (timestamps[1] as i64) - (timestamps[0] as i64);
        let mut prev_timestamp = timestamps[1];
        let mut prev_delta = first_delta;
        let mut writer = BitWriter::new();

        for &ts in &timestamps[2..] {
            let cur_delta = (ts as i64) - (prev_timestamp as i64);
            let dod = cur_delta - prev_delta;

            if dod == 0 {
                writer.write_bit(false);
            } else if (-63..=64).contains(&dod) {
                writer.write_bits(0b10, 2);
                writer.write_bits((dod + 63) as u64, 7);
            } else if (-255..=256).contains(&dod) {
                writer.write_bits(0b110, 3);
                writer.write_bits((dod + 255) as u64, 9);
            } else if (-2047..=2048).contains(&dod) {
                writer.write_bits(0b1110, 4);
                writer.write_bits((dod + 2047) as u64, 12);
            } else {
                writer.write_bits(0b1111, 4);
                writer.write_bits(dod as u64, 64);
            }

            prev_delta = cur_delta;
            prev_timestamp = ts;
        }
        writer.flush();

        Self {
            first_timestamp,
            first_delta,
            bit_writer: writer,
            count: timestamps.len(),
        }
    }

    /// Decompresses timestamps back to exact original values.
    pub fn decode(&self) -> Vec<u64> {
        if self.count == 0 {
            return Vec::new();
        }
        if self.count == 1 {
            return vec![self.first_timestamp];
        }

        let mut res = Vec::with_capacity(self.count);
        res.push(self.first_timestamp);
        let t1 = (self.first_timestamp as i64 + self.first_delta) as u64;
        res.push(t1);

        let mut prev_ts = t1;
        let mut prev_delta = self.first_delta;
        let mut reader = BitReader::new(&self.bit_writer.bytes, self.bit_writer.total_bits);

        for _ in 2..self.count {
            let bit0 = reader.read_bit().unwrap_or(false);
            let dod = if !bit0 {
                0i64
            } else {
                let bit1 = reader.read_bit().unwrap_or(false);
                if !bit1 {
                    let val = reader.read_bits(7).unwrap_or(0);
                    (val as i64) - 63
                } else {
                    let bit2 = reader.read_bit().unwrap_or(false);
                    if !bit2 {
                        let val = reader.read_bits(9).unwrap_or(0);
                        (val as i64) - 255
                    } else {
                        let bit3 = reader.read_bit().unwrap_or(false);
                        if !bit3 {
                            let val = reader.read_bits(12).unwrap_or(0);
                            (val as i64) - 2047
                        } else {
                            let val = reader.read_bits(64).unwrap_or(0);
                            val as i64
                        }
                    }
                }
            };

            let cur_delta = prev_delta + dod;
            let cur_ts = (prev_ts as i64 + cur_delta) as u64;
            res.push(cur_ts);
            prev_ts = cur_ts;
            prev_delta = cur_delta;
        }

        res
    }

    /// Filters rows falling within the closed range `[start, end]`.
    pub fn filter_range(&self, start: u64, end: u64) -> Vec<usize> {
        self.decode()
            .into_iter()
            .enumerate()
            .filter_map(|(idx, ts)| {
                if ts >= start && ts <= end {
                    Some(idx)
                } else {
                    None
                }
            })
            .collect()
    }

    /// Compression ratio comparing 64-bit timestamps against bitstream storage.
    pub fn compression_ratio(&self) -> f64 {
        if self.count == 0 {
            return 1.0;
        }
        let uncompressed = self.count * std::mem::size_of::<u64>();
        let compressed = (std::mem::size_of::<u64>() * 2) + self.bit_writer.bytes.len();
        if compressed == 0 {
            1.0
        } else {
            uncompressed as f64 / compressed as f64
        }
    }
}

// ============================================================================
// Front-Coding String Dictionary
// ============================================================================

/// Common prefix entry in a front-coded bucket.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct FrontCodedEntry {
    pub prefix_len: u16,
    pub suffix: String,
}

/// Bucket of front-coded terms sharing a base term.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct FrontCodedBucket {
    pub base: String,
    pub entries: Vec<FrontCodedEntry>,
}

/// Front-coded prefix-compressed dictionary for ordered terms.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct FrontCodedDictionary {
    pub buckets: Vec<FrontCodedBucket>,
    pub bucket_size: usize,
    pub count: usize,
}

fn common_prefix_utf8_len(a: &str, b: &str) -> usize {
    let mut len = 0;
    for (ca, cb) in a.chars().zip(b.chars()) {
        if ca == cb {
            len += ca.len_utf8();
        } else {
            break;
        }
    }
    len
}

impl FrontCodedDictionary {
    /// Encodes a pre-sorted slice of terms with prefix sharing.
    pub fn encode(sorted_terms: &[&str]) -> Self {
        Self::encode_with_bucket_size(sorted_terms, 8)
    }

    /// Encodes sorted terms with custom bucket size.
    pub fn encode_with_bucket_size(sorted_terms: &[&str], bucket_size: usize) -> Self {
        let mut buckets = Vec::new();
        let count = sorted_terms.len();

        for chunk in sorted_terms.chunks(bucket_size) {
            if chunk.is_empty() {
                continue;
            }
            let base = chunk[0].to_string();
            let mut entries = Vec::with_capacity(chunk.len() - 1);
            let mut prev_term = chunk[0];

            for &term in &chunk[1..] {
                let p_len = common_prefix_utf8_len(prev_term, term);
                entries.push(FrontCodedEntry {
                    prefix_len: p_len as u16,
                    suffix: term[p_len..].to_string(),
                });
                prev_term = term;
            }

            buckets.push(FrontCodedBucket { base, entries });
        }

        Self {
            buckets,
            bucket_size,
            count,
        }
    }

    /// Reconstructs all terms from front-coded buckets.
    pub fn decode(&self) -> Vec<String> {
        let mut result = Vec::with_capacity(self.count);

        for bucket in &self.buckets {
            result.push(bucket.base.clone());
            let mut current = bucket.base.clone();

            for entry in &bucket.entries {
                let p_len = entry.prefix_len as usize;
                let prefix = &current[..p_len];
                current = format!("{}{}", prefix, entry.suffix);
                result.push(current.clone());
            }
        }

        result
    }

    /// Binary search for a term directly in front-coded buckets.
    pub fn lookup(&self, term: &str) -> Option<usize> {
        if self.count == 0 || self.buckets.is_empty() {
            return None;
        }
        if term < self.buckets[0].base.as_str() {
            return None;
        }

        let mut low = 0;
        let mut high = self.buckets.len() - 1;
        let mut candidate_bucket = 0;

        while low <= high {
            let mid = (low + high) / 2;
            if self.buckets[mid].base.as_str() <= term {
                candidate_bucket = mid;
                low = mid + 1;
            } else {
                if mid == 0 {
                    break;
                }
                high = mid - 1;
            }
        }

        let bucket = &self.buckets[candidate_bucket];
        if bucket.base == term {
            return Some(candidate_bucket * self.bucket_size);
        }

        let mut current = bucket.base.clone();
        for (offset, entry) in bucket.entries.iter().enumerate() {
            let p_len = entry.prefix_len as usize;
            let prefix = &current[..p_len];
            current = format!("{}{}", prefix, entry.suffix);
            if current == term {
                return Some(candidate_bucket * self.bucket_size + 1 + offset);
            }
            if current.as_str() > term {
                return None;
            }
        }

        None
    }

    /// Compression ratio comparing raw term lengths with prefix-shared storage.
    pub fn compression_ratio(&self) -> f64 {
        if self.count == 0 {
            return 1.0;
        }
        let uncompressed: usize = self.decode().iter().map(|s| s.len()).sum();
        let mut compressed = 0;
        for b in &self.buckets {
            compressed += b.base.len();
            for e in &b.entries {
                compressed += std::mem::size_of::<u16>() + e.suffix.len();
            }
        }
        if compressed == 0 {
            1.0
        } else {
            uncompressed as f64 / compressed as f64
        }
    }
}

// ============================================================================
// Adaptive Column Compressor
// ============================================================================

/// Selected compression codec.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum CodecChoice {
    Dictionary,
    Rle,
    BitPacked,
    PforDelta,
    DeltaOfDelta,
    Raw,
}

/// Universal compressed column container.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub enum CompressedColumn {
    Dictionary(DictionaryColumn),
    RleString(RleColumn<String>),
    RleNumeric(RleColumn<u64>),
    BitPacked(BitPackedColumn),
    PforDelta(PforDeltaColumn),
    DeltaOfDelta(DeltaOfDeltaColumn),
    RawStrings(Vec<String>),
    RawNumerics(Vec<u64>),
}

/// Heuristic analyzer that dynamically selects the optimal compression codec.
pub struct AdaptiveColumnCompressor;

impl AdaptiveColumnCompressor {
    /// Chooses optimal string codec based on cardinality and run length.
    pub fn choose_string_codec(values: &[&str]) -> CodecChoice {
        if values.is_empty() {
            return CodecChoice::Raw;
        }

        let mut unique_map: HashMap<&str, ()> = HashMap::new();
        let mut runs = 1usize;
        for window in values.windows(2) {
            if window[0] != window[1] {
                runs += 1;
            }
        }
        for &v in values {
            unique_map.insert(v, ());
        }

        let run_ratio = runs as f64 / values.len() as f64;
        let unique_ratio = unique_map.len() as f64 / values.len() as f64;

        if run_ratio < 0.35 {
            CodecChoice::Rle
        } else if unique_ratio < 0.6 {
            CodecChoice::Dictionary
        } else {
            CodecChoice::Raw
        }
    }

    /// Compresses string slice using the automatically selected codec.
    pub fn compress_strings(values: &[&str]) -> CompressedColumn {
        match Self::choose_string_codec(values) {
            CodecChoice::Rle => {
                let strings: Vec<String> = values.iter().map(|s| s.to_string()).collect();
                CompressedColumn::RleString(RleColumn::encode(&strings))
            }
            CodecChoice::Dictionary => {
                CompressedColumn::Dictionary(DictionaryColumn::encode(values))
            }
            _ => CompressedColumn::RawStrings(values.iter().map(|s| s.to_string()).collect()),
        }
    }

    /// Chooses optimal numeric codec based on monotonicity, range, and outlier frequency.
    pub fn choose_numeric_codec(values: &[u64]) -> CodecChoice {
        if values.is_empty() {
            return CodecChoice::Raw;
        }
        if values.len() == 1 {
            return CodecChoice::BitPacked;
        }

        let is_monotonic = values.windows(2).all(|w| w[1] >= w[0]);
        if is_monotonic && values.len() >= 4 {
            let deltas: Vec<i64> = values.windows(2).map(|w| (w[1] - w[0]) as i64).collect();
            let dod_zeros = deltas.windows(2).filter(|w| w[1] == w[0]).count();
            if dod_zeros as f64 / deltas.len() as f64 >= 0.35 {
                return CodecChoice::DeltaOfDelta;
            }
        }

        let min_val = *values.iter().min().unwrap();
        let max_val = *values.iter().max().unwrap();
        let range = max_val - min_val;
        let full_bits = if range == 0 {
            0
        } else {
            64 - range.leading_zeros()
        };

        let mut residuals: Vec<u64> = values.iter().map(|&v| v - min_val).collect();
        residuals.sort_unstable();
        let p90_idx = (residuals.len() * 9) / 10;
        let p90_val = residuals[p90_idx];
        let p90_bits = if p90_val == 0 {
            0
        } else {
            64 - p90_val.leading_zeros()
        };

        if full_bits > p90_bits + 6 && p90_bits > 0 {
            CodecChoice::PforDelta
        } else if max_val <= u32::MAX as u64 && full_bits <= 16 {
            CodecChoice::BitPacked
        } else {
            CodecChoice::PforDelta
        }
    }

    /// Compresses 64-bit integer slice using the automatically selected codec.
    pub fn compress_numerics(values: &[u64]) -> CompressedColumn {
        match Self::choose_numeric_codec(values) {
            CodecChoice::DeltaOfDelta => {
                CompressedColumn::DeltaOfDelta(DeltaOfDeltaColumn::encode(values))
            }
            CodecChoice::BitPacked => {
                let u32_vals: Vec<u32> = values.iter().map(|&v| v as u32).collect();
                let max_val = *values.iter().max().unwrap_or(&0);
                let bit_width = if max_val == 0 {
                    0
                } else {
                    (64 - max_val.leading_zeros()) as u8
                };
                CompressedColumn::BitPacked(BitPackedColumn::encode(&u32_vals, bit_width))
            }
            CodecChoice::PforDelta => CompressedColumn::PforDelta(PforDeltaColumn::encode(values)),
            _ => CompressedColumn::RawNumerics(values.to_vec()),
        }
    }

    /// Dedicated compressor for timestamp streams using Gorilla Delta-of-Delta.
    pub fn compress_timestamps(timestamps: &[u64]) -> DeltaOfDeltaColumn {
        DeltaOfDeltaColumn::encode(timestamps)
    }
}

// ============================================================================
// Unit Tests (14 Comprehensive Test Suites)
// ============================================================================

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_dictionary_encode_decode() {
        let input = vec!["apple", "banana", "apple", "cherry", "banana", "apple"];
        let col = DictionaryColumn::encode(&input);
        assert_eq!(col.dictionary.len(), 3);
        assert_eq!(col.indices.len(), 6);
        assert_eq!(col.decode(), input);
    }

    #[test]
    fn test_dictionary_filter_and_lookup() {
        let input = vec!["GET", "POST", "GET", "DELETE", "GET", "PUT"];
        let col = DictionaryColumn::encode(&input);
        assert_eq!(col.lookup_code("GET"), Some(0));
        assert_eq!(col.lookup_code("PATCH"), None);
        let matches = col.filter_equals("GET");
        assert_eq!(matches, vec![0, 2, 4]);
    }

    #[test]
    fn test_dictionary_compression_ratio() {
        let input: Vec<&str> = (0..1000)
            .map(|i| {
                if i % 2 == 0 {
                    "status_ok_200"
                } else {
                    "status_err_500"
                }
            })
            .collect();
        let col = DictionaryColumn::encode(&input);
        assert!(col.compression_ratio() > 2.0);
    }

    #[test]
    fn test_rle_encode_decode_run_count() {
        let input = vec![1, 1, 1, 2, 2, 3, 3, 3, 3, 1, 1];
        let rle = RleColumn::encode(&input);
        assert_eq!(rle.run_count(), 4);
        assert_eq!(rle.decode(), input);
    }

    #[test]
    fn test_bit_packed_encode_decode() {
        let widths = [1, 3, 7, 11, 16, 24, 32];
        for &w in &widths {
            let max_val = if w == 32 { u32::MAX } else { (1u32 << w) - 1 };
            // Aritmética em u64: para w == 32, `max_val + 1` estourava u32 (bug do teste).
            let modulus = u64::from(max_val) + 1;
            let values: Vec<u32> = (0..100u64).map(|i| ((i * 37) % modulus) as u32).collect();
            let packed = BitPackedColumn::encode(&values, w);
            assert_eq!(packed.decode(), values);
        }
    }

    #[test]
    fn test_pfor_delta_no_outliers() {
        let input: Vec<u64> = (1000..1500).collect();
        let pfor = PforDeltaColumn::encode(&input);
        assert_eq!(pfor.decode(), input);
    }

    #[test]
    fn test_pfor_delta_with_extreme_outliers() {
        let mut input = vec![100u64; 128];
        input[10] = 50_000_000_000;
        input[50] = 80_000_000_000;
        let pfor = PforDeltaColumn::encode_with_block_size(&input, 128);
        assert_eq!(pfor.blocks[0].exceptions.len(), 2);
        assert_eq!(pfor.decode(), input);
    }

    #[test]
    fn test_pfor_delta_filter_greater_than() {
        let mut input = vec![50u64; 256];
        input[20] = 5_000;
        input[75] = 9_000;
        input[150] = 12_000;
        let pfor = PforDeltaColumn::encode_with_block_size(&input, 128);
        let matches = pfor.filter_greater_than(1_000);
        assert_eq!(matches, vec![20, 75, 150]);
    }

    #[test]
    fn test_gorilla_delta_of_delta_regular_interval() {
        let base_ts = 1_700_000_000_000u64;
        let timestamps: Vec<u64> = (0..1000).map(|i| base_ts + i * 1000).collect();
        let col = DeltaOfDeltaColumn::encode(&timestamps);
        assert_eq!(col.decode(), timestamps);
        assert!(col.compression_ratio() > 20.0);
    }

    #[test]
    fn test_gorilla_delta_of_delta_jitter() {
        let timestamps = vec![
            1000u64, 2000, 3050, 4010, 5020, 6000, 7500, 8500, 10000, 25000,
        ];
        let col = DeltaOfDeltaColumn::encode(&timestamps);
        assert_eq!(col.decode(), timestamps);
        let range_matches = col.filter_range(3000, 7000);
        assert_eq!(range_matches, vec![2, 3, 4, 5]);
    }

    #[test]
    fn test_front_coded_dictionary_roundtrip() {
        let terms = vec![
            "action", "active", "activity", "actor", "actress", "actual", "actually", "actuary",
        ];
        let fcd = FrontCodedDictionary::encode(&terms);
        assert_eq!(fcd.decode(), terms);
    }

    #[test]
    fn test_front_coded_dictionary_lookup() {
        let terms = vec![
            "database",
            "dataflow",
            "datagram",
            "dataset",
            "datasheet",
            "datatype",
        ];
        let fcd = FrontCodedDictionary::encode_with_bucket_size(&terms, 4);
        assert_eq!(fcd.lookup("dataflow"), Some(1));
        assert_eq!(fcd.lookup("datatype"), Some(5));
        assert_eq!(fcd.lookup("datamining"), None);
        assert_eq!(fcd.lookup("apple"), None);
    }

    #[test]
    fn test_adaptive_compressor_strings_rle_vs_dict() {
        let rle_input = vec!["US", "US", "US", "US", "UK", "UK", "UK", "FR", "FR", "FR"];
        assert_eq!(
            AdaptiveColumnCompressor::choose_string_codec(&rle_input),
            CodecChoice::Rle
        );

        let dict_input = vec!["US", "UK", "FR", "DE", "US", "UK", "FR", "DE", "US", "UK"];
        assert_eq!(
            AdaptiveColumnCompressor::choose_string_codec(&dict_input),
            CodecChoice::Dictionary
        );
    }

    #[test]
    fn test_adaptive_compressor_numeric_pfor_vs_gorilla() {
        let regular_ts: Vec<u64> = (0..500).map(|i| 1_000_000 + i * 100).collect();
        assert_eq!(
            AdaptiveColumnCompressor::choose_numeric_codec(&regular_ts),
            CodecChoice::DeltaOfDelta
        );

        let mut outlier_data = vec![50u64; 200];
        outlier_data[5] = 999_999_999;
        outlier_data[120] = 888_888_888;
        assert_eq!(
            AdaptiveColumnCompressor::choose_numeric_codec(&outlier_data),
            CodecChoice::PforDelta
        );
    }
}
