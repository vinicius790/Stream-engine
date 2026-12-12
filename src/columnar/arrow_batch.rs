//! Stream Engine's internal primitive columnar format and local binary codec.
//!
//! The historical codec in this module is not Apache Arrow IPC. Enable the
//! `arrow-columnar` feature and use `arrow_interop` for interoperable Arrow IPC
//! and Parquet conversion.

use serde::{Deserialize, Serialize};
use std::collections::HashSet;
use std::fmt;

/// Primitive column data types supported by the columnar engine.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum ColumnType {
    Int64,
    Float64,
    Bool,
    Utf8,
}

impl fmt::Display for ColumnType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Int64 => write!(f, "Int64"),
            Self::Float64 => write!(f, "Float64"),
            Self::Bool => write!(f, "Bool"),
            Self::Utf8 => write!(f, "Utf8"),
        }
    }
}

/// Specification of a single column field in a batch schema.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FieldSpec {
    pub name: String,
    pub data_type: ColumnType,
    pub nullable: bool,
}

impl FieldSpec {
    pub fn new(name: impl Into<String>, data_type: ColumnType, nullable: bool) -> Self {
        Self {
            name: name.into(),
            data_type,
            nullable,
        }
    }
}

/// Errors originating from columnar operations, Arrow interoperability, or internal encoding.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BatchError {
    SchemaMismatch(String),
    ColumnLengthMismatch {
        expected: usize,
        found: usize,
    },
    TypeMismatch {
        expected: ColumnType,
        found: ColumnType,
    },
    ColumnNotFound(String),
    IndexOutOfBounds {
        index: usize,
        len: usize,
    },
    SliceOutOfBounds {
        offset: usize,
        length: usize,
        total: usize,
    },
    IpcError(String),
    CorruptedData(String),
}

impl fmt::Display for BatchError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::SchemaMismatch(msg) => write!(f, "Schema mismatch: {}", msg),
            Self::ColumnLengthMismatch { expected, found } => {
                write!(
                    f,
                    "Column length mismatch: expected {}, found {}",
                    expected, found
                )
            }
            Self::TypeMismatch { expected, found } => {
                write!(
                    f,
                    "Column type mismatch: expected {}, found {}",
                    expected, found
                )
            }
            Self::ColumnNotFound(name) => write!(f, "Column not found: '{}'", name),
            Self::IndexOutOfBounds { index, len } => {
                write!(
                    f,
                    "Index out of bounds: index {} with length {}",
                    index, len
                )
            }
            Self::SliceOutOfBounds {
                offset,
                length,
                total,
            } => {
                write!(
                    f,
                    "Slice out of bounds: offset {} + len {} exceeds total {}",
                    offset, length, total
                )
            }
            Self::IpcError(msg) => write!(f, "IPC error: {}", msg),
            Self::CorruptedData(msg) => write!(f, "Corrupted data: {}", msg),
        }
    }
}

impl std::error::Error for BatchError {}

/// Arrow-compatible validity bitmap (1 bit per entry, LSB first).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ValidityBitmap {
    pub bits: Vec<u8>,
    pub len: usize,
}

impl ValidityBitmap {
    /// Creates a bitmap where all `len` entries are valid (bit set to 1).
    pub fn new_all_valid(len: usize) -> Self {
        let num_bytes = len.div_ceil(8);
        let mut bits = vec![0xFF; num_bytes];
        if num_bytes > 0 && (len & 7) != 0 {
            let remainder = len % 8;
            let mask = (1u8 << remainder) - 1;
            bits[num_bytes - 1] &= mask;
        }
        Self { bits, len }
    }

    /// Creates a bitmap where all `len` entries are null (bit set to 0).
    pub fn new_all_null(len: usize) -> Self {
        let num_bytes = len.div_ceil(8);
        Self {
            bits: vec![0x00; num_bytes],
            len,
        }
    }

    /// Sets or clears the validity bit for row `idx`.
    pub fn set(&mut self, idx: usize, valid: bool) {
        if idx >= self.len {
            return;
        }
        let byte_idx = idx / 8;
        let bit_idx = idx % 8;
        if valid {
            self.bits[byte_idx] |= 1 << bit_idx;
        } else {
            self.bits[byte_idx] &= !(1 << bit_idx);
        }
    }

    /// Dynamically grows the bitmap if necessary and sets row `idx`.
    pub fn grow_and_set(&mut self, idx: usize, valid: bool) {
        if idx >= self.len {
            self.len = idx + 1;
            let required_bytes = self.len.div_ceil(8);
            if self.bits.len() < required_bytes {
                self.bits.resize(required_bytes, 0);
            }
        }
        self.set(idx, valid);
    }

    /// Returns `true` if row `idx` is valid (non-null).
    pub fn is_valid(&self, idx: usize) -> bool {
        if idx >= self.len {
            return false;
        }
        let byte_idx = idx / 8;
        let bit_idx = idx % 8;
        (self.bits[byte_idx] & (1 << bit_idx)) != 0
    }

    /// Number of valid (non-null) entries.
    pub fn valid_count(&self) -> usize {
        let mut count = 0;
        for i in 0..self.len {
            if self.is_valid(i) {
                count += 1;
            }
        }
        count
    }

    /// Number of null entries.
    pub fn null_count(&self) -> usize {
        self.len - self.valid_count()
    }

    pub fn len(&self) -> usize {
        self.len
    }

    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// Slices the bitmap into a sub-region.
    pub fn slice(&self, offset: usize, length: usize) -> Result<Self, BatchError> {
        if offset + length > self.len {
            return Err(BatchError::SliceOutOfBounds {
                offset,
                length,
                total: self.len,
            });
        }
        let mut new_bitmap = Self::new_all_null(length);
        for i in 0..length {
            if self.is_valid(offset + i) {
                new_bitmap.set(i, true);
            }
        }
        Ok(new_bitmap)
    }

    /// Concatenates multiple validity bitmaps into a single continuous bitmap.
    pub fn concat(bitmaps: &[&ValidityBitmap]) -> Self {
        let total_len: usize = bitmaps.iter().map(|b| b.len).sum();
        let mut result = Self::new_all_null(total_len);
        let mut cur = 0;
        for b in bitmaps {
            for i in 0..b.len {
                if b.is_valid(i) {
                    result.set(cur + i, true);
                }
            }
            cur += b.len;
        }
        result
    }
}

/// Strongly-typed columnar scalar values for statistics and queries.
#[derive(Debug, Clone, PartialEq, PartialOrd, Serialize, Deserialize)]
pub enum ColumnScalar {
    Int64(i64),
    Float64(f64),
    Bool(bool),
    Utf8(String),
}

/// Vectorized statistics summary computed directly on a `ColumnArray`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ColumnStatistics {
    pub min: Option<ColumnScalar>,
    pub max: Option<ColumnScalar>,
    pub null_count: usize,
    pub distinct_estimate: usize,
    pub byte_size: usize,
}

/// Columnar array containing contiguous values and a null validity bitmap.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum ColumnArray {
    Int64 {
        values: Vec<i64>,
        validity: ValidityBitmap,
    },
    Float64 {
        values: Vec<f64>,
        validity: ValidityBitmap,
    },
    Bool {
        values: Vec<bool>,
        validity: ValidityBitmap,
    },
    Utf8 {
        offsets: Vec<u32>,
        data: Vec<u8>,
        validity: ValidityBitmap,
    },
}

impl ColumnArray {
    pub fn from_i64(values: &[i64]) -> Self {
        let validity = ValidityBitmap::new_all_valid(values.len());
        Self::Int64 {
            values: values.to_vec(),
            validity,
        }
    }

    pub fn from_opt_i64(values: &[Option<i64>]) -> Self {
        let mut raw_values = Vec::with_capacity(values.len());
        let mut validity = ValidityBitmap::new_all_null(values.len());
        for (i, opt) in values.iter().enumerate() {
            match opt {
                Some(v) => {
                    raw_values.push(*v);
                    validity.set(i, true);
                }
                None => {
                    raw_values.push(0);
                }
            }
        }
        Self::Int64 {
            values: raw_values,
            validity,
        }
    }

    pub fn from_f64(values: &[f64]) -> Self {
        let validity = ValidityBitmap::new_all_valid(values.len());
        Self::Float64 {
            values: values.to_vec(),
            validity,
        }
    }

    pub fn from_opt_f64(values: &[Option<f64>]) -> Self {
        let mut raw_values = Vec::with_capacity(values.len());
        let mut validity = ValidityBitmap::new_all_null(values.len());
        for (i, opt) in values.iter().enumerate() {
            match opt {
                Some(v) => {
                    raw_values.push(*v);
                    validity.set(i, true);
                }
                None => {
                    raw_values.push(0.0);
                }
            }
        }
        Self::Float64 {
            values: raw_values,
            validity,
        }
    }

    pub fn from_bool(values: &[bool]) -> Self {
        let validity = ValidityBitmap::new_all_valid(values.len());
        Self::Bool {
            values: values.to_vec(),
            validity,
        }
    }

    pub fn from_opt_bool(values: &[Option<bool>]) -> Self {
        let mut raw_values = Vec::with_capacity(values.len());
        let mut validity = ValidityBitmap::new_all_null(values.len());
        for (i, opt) in values.iter().enumerate() {
            match opt {
                Some(v) => {
                    raw_values.push(*v);
                    validity.set(i, true);
                }
                None => {
                    raw_values.push(false);
                }
            }
        }
        Self::Bool {
            values: raw_values,
            validity,
        }
    }

    pub fn from_utf8(values: &[&str]) -> Self {
        let mut offsets = Vec::with_capacity(values.len() + 1);
        let mut data = Vec::new();
        offsets.push(0);
        for s in values {
            data.extend_from_slice(s.as_bytes());
            offsets.push(data.len() as u32);
        }
        let validity = ValidityBitmap::new_all_valid(values.len());
        Self::Utf8 {
            offsets,
            data,
            validity,
        }
    }

    pub fn from_opt_utf8(values: &[Option<&str>]) -> Self {
        let mut offsets = Vec::with_capacity(values.len() + 1);
        let mut data = Vec::new();
        let mut validity = ValidityBitmap::new_all_null(values.len());
        offsets.push(0);
        for (i, opt) in values.iter().enumerate() {
            if let Some(s) = opt {
                data.extend_from_slice(s.as_bytes());
                validity.set(i, true);
            }
            offsets.push(data.len() as u32);
        }
        Self::Utf8 {
            offsets,
            data,
            validity,
        }
    }

    pub fn len(&self) -> usize {
        match self {
            Self::Int64 { values, .. } => values.len(),
            Self::Float64 { values, .. } => values.len(),
            Self::Bool { values, .. } => values.len(),
            Self::Utf8 { validity, .. } => validity.len(),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn null_count(&self) -> usize {
        self.validity().null_count()
    }

    pub fn validity(&self) -> &ValidityBitmap {
        match self {
            Self::Int64 { validity, .. } => validity,
            Self::Float64 { validity, .. } => validity,
            Self::Bool { validity, .. } => validity,
            Self::Utf8 { validity, .. } => validity,
        }
    }

    pub fn data_type(&self) -> ColumnType {
        match self {
            Self::Int64 { .. } => ColumnType::Int64,
            Self::Float64 { .. } => ColumnType::Float64,
            Self::Bool { .. } => ColumnType::Bool,
            Self::Utf8 { .. } => ColumnType::Utf8,
        }
    }

    pub fn get_value_display(&self, idx: usize) -> Option<String> {
        if idx >= self.len() || !self.validity().is_valid(idx) {
            return None;
        }
        match self {
            Self::Int64 { values, .. } => Some(values[idx].to_string()),
            Self::Float64 { values, .. } => Some(values[idx].to_string()),
            Self::Bool { values, .. } => Some(values[idx].to_string()),
            Self::Utf8 { offsets, data, .. } => {
                let start = offsets[idx] as usize;
                let end = offsets[idx + 1] as usize;
                std::str::from_utf8(&data[start..end])
                    .ok()
                    .map(|s| s.to_string())
            }
        }
    }

    pub fn slice(&self, offset: usize, length: usize) -> Result<Self, BatchError> {
        let total = self.len();
        if offset + length > total {
            return Err(BatchError::SliceOutOfBounds {
                offset,
                length,
                total,
            });
        }
        match self {
            Self::Int64 { values, validity } => {
                let new_vals = values[offset..offset + length].to_vec();
                let new_validity = validity.slice(offset, length)?;
                Ok(Self::Int64 {
                    values: new_vals,
                    validity: new_validity,
                })
            }
            Self::Float64 { values, validity } => {
                let new_vals = values[offset..offset + length].to_vec();
                let new_validity = validity.slice(offset, length)?;
                Ok(Self::Float64 {
                    values: new_vals,
                    validity: new_validity,
                })
            }
            Self::Bool { values, validity } => {
                let new_vals = values[offset..offset + length].to_vec();
                let new_validity = validity.slice(offset, length)?;
                Ok(Self::Bool {
                    values: new_vals,
                    validity: new_validity,
                })
            }
            Self::Utf8 {
                offsets,
                data,
                validity,
            } => {
                let start_byte = offsets[offset] as usize;
                let end_byte = offsets[offset + length] as usize;
                let new_data = data[start_byte..end_byte].to_vec();
                let mut new_offsets = Vec::with_capacity(length + 1);
                for i in offset..=offset + length {
                    new_offsets.push(offsets[i] - offsets[offset]);
                }
                let new_validity = validity.slice(offset, length)?;
                Ok(Self::Utf8 {
                    offsets: new_offsets,
                    data: new_data,
                    validity: new_validity,
                })
            }
        }
    }

    pub fn take_by_indices(&self, indices: &[usize]) -> Result<Self, BatchError> {
        let total = self.len();
        for &idx in indices {
            if idx >= total {
                return Err(BatchError::IndexOutOfBounds {
                    index: idx,
                    len: total,
                });
            }
        }
        match self {
            Self::Int64 { values, validity } => {
                let mut new_values = Vec::with_capacity(indices.len());
                let mut new_validity = ValidityBitmap::new_all_null(indices.len());
                for (out_idx, &idx) in indices.iter().enumerate() {
                    new_values.push(values[idx]);
                    if validity.is_valid(idx) {
                        new_validity.set(out_idx, true);
                    }
                }
                Ok(Self::Int64 {
                    values: new_values,
                    validity: new_validity,
                })
            }
            Self::Float64 { values, validity } => {
                let mut new_values = Vec::with_capacity(indices.len());
                let mut new_validity = ValidityBitmap::new_all_null(indices.len());
                for (out_idx, &idx) in indices.iter().enumerate() {
                    new_values.push(values[idx]);
                    if validity.is_valid(idx) {
                        new_validity.set(out_idx, true);
                    }
                }
                Ok(Self::Float64 {
                    values: new_values,
                    validity: new_validity,
                })
            }
            Self::Bool { values, validity } => {
                let mut new_values = Vec::with_capacity(indices.len());
                let mut new_validity = ValidityBitmap::new_all_null(indices.len());
                for (out_idx, &idx) in indices.iter().enumerate() {
                    new_values.push(values[idx]);
                    if validity.is_valid(idx) {
                        new_validity.set(out_idx, true);
                    }
                }
                Ok(Self::Bool {
                    values: new_values,
                    validity: new_validity,
                })
            }
            Self::Utf8 {
                offsets,
                data,
                validity,
            } => {
                let mut new_offsets = Vec::with_capacity(indices.len() + 1);
                let mut new_data = Vec::new();
                let mut new_validity = ValidityBitmap::new_all_null(indices.len());
                new_offsets.push(0);
                for (out_idx, &idx) in indices.iter().enumerate() {
                    let start = offsets[idx] as usize;
                    let end = offsets[idx + 1] as usize;
                    new_data.extend_from_slice(&data[start..end]);
                    new_offsets.push(new_data.len() as u32);
                    if validity.is_valid(idx) {
                        new_validity.set(out_idx, true);
                    }
                }
                Ok(Self::Utf8 {
                    offsets: new_offsets,
                    data: new_data,
                    validity: new_validity,
                })
            }
        }
    }

    pub fn filter_by_mask(&self, mask: &ValidityBitmap) -> Result<Self, BatchError> {
        if mask.len() != self.len() {
            return Err(BatchError::ColumnLengthMismatch {
                expected: self.len(),
                found: mask.len(),
            });
        }
        let mut indices = Vec::new();
        for i in 0..mask.len() {
            if mask.is_valid(i) {
                indices.push(i);
            }
        }
        self.take_by_indices(&indices)
    }

    pub fn concat(arrays: &[&ColumnArray]) -> Result<Self, BatchError> {
        if arrays.is_empty() {
            return Err(BatchError::IpcError(
                "Cannot concatenate zero arrays".to_string(),
            ));
        }
        let first_type = arrays[0].data_type();
        for arr in arrays.iter().skip(1) {
            if arr.data_type() != first_type {
                return Err(BatchError::TypeMismatch {
                    expected: first_type,
                    found: arr.data_type(),
                });
            }
        }
        let bitmaps: Vec<&ValidityBitmap> = arrays.iter().map(|a| a.validity()).collect();
        let merged_validity = ValidityBitmap::concat(&bitmaps);

        match arrays[0] {
            Self::Int64 { .. } => {
                let total_len: usize = arrays.iter().map(|a| a.len()).sum();
                let mut values = Vec::with_capacity(total_len);
                for arr in arrays {
                    if let Self::Int64 { values: v, .. } = arr {
                        values.extend_from_slice(v);
                    }
                }
                Ok(Self::Int64 {
                    values,
                    validity: merged_validity,
                })
            }
            Self::Float64 { .. } => {
                let total_len: usize = arrays.iter().map(|a| a.len()).sum();
                let mut values = Vec::with_capacity(total_len);
                for arr in arrays {
                    if let Self::Float64 { values: v, .. } = arr {
                        values.extend_from_slice(v);
                    }
                }
                Ok(Self::Float64 {
                    values,
                    validity: merged_validity,
                })
            }
            Self::Bool { .. } => {
                let total_len: usize = arrays.iter().map(|a| a.len()).sum();
                let mut values = Vec::with_capacity(total_len);
                for arr in arrays {
                    if let Self::Bool { values: v, .. } = arr {
                        values.extend_from_slice(v);
                    }
                }
                Ok(Self::Bool {
                    values,
                    validity: merged_validity,
                })
            }
            Self::Utf8 { .. } => {
                let total_items: usize = arrays.iter().map(|a| a.len()).sum();
                let mut new_offsets = Vec::with_capacity(total_items + 1);
                let mut new_data = Vec::new();
                new_offsets.push(0);
                for arr in arrays {
                    if let Self::Utf8 { offsets, data, .. } = arr {
                        for i in 0..arr.len() {
                            let s = offsets[i] as usize;
                            let e = offsets[i + 1] as usize;
                            new_data.extend_from_slice(&data[s..e]);
                            new_offsets.push(new_data.len() as u32);
                        }
                    }
                }
                Ok(Self::Utf8 {
                    offsets: new_offsets,
                    data: new_data,
                    validity: merged_validity,
                })
            }
        }
    }

    pub fn compute_statistics(&self) -> ColumnStatistics {
        let null_cnt = self.null_count();
        match self {
            Self::Int64 { values, validity } => {
                let mut min_val: Option<i64> = None;
                let mut max_val: Option<i64> = None;
                let mut distinct_set = HashSet::new();
                for (i, &v) in values.iter().enumerate() {
                    if validity.is_valid(i) {
                        distinct_set.insert(v);
                        min_val = Some(match min_val {
                            Some(cur) => cur.min(v),
                            None => v,
                        });
                        max_val = Some(match max_val {
                            Some(cur) => cur.max(v),
                            None => v,
                        });
                    }
                }
                let byte_sz = values.len() * std::mem::size_of::<i64>() + validity.bits.len();
                ColumnStatistics {
                    min: min_val.map(ColumnScalar::Int64),
                    max: max_val.map(ColumnScalar::Int64),
                    null_count: null_cnt,
                    distinct_estimate: distinct_set.len(),
                    byte_size: byte_sz,
                }
            }
            Self::Float64 { values, validity } => {
                let mut min_val: Option<f64> = None;
                let mut max_val: Option<f64> = None;
                let mut distinct_bits = HashSet::new();
                for (i, &v) in values.iter().enumerate() {
                    if validity.is_valid(i) {
                        distinct_bits.insert(v.to_bits());
                        min_val = Some(match min_val {
                            Some(cur) => {
                                if v < cur {
                                    v
                                } else {
                                    cur
                                }
                            }
                            None => v,
                        });
                        max_val = Some(match max_val {
                            Some(cur) => {
                                if v > cur {
                                    v
                                } else {
                                    cur
                                }
                            }
                            None => v,
                        });
                    }
                }
                let byte_sz = values.len() * std::mem::size_of::<f64>() + validity.bits.len();
                ColumnStatistics {
                    min: min_val.map(ColumnScalar::Float64),
                    max: max_val.map(ColumnScalar::Float64),
                    null_count: null_cnt,
                    distinct_estimate: distinct_bits.len(),
                    byte_size: byte_sz,
                }
            }
            Self::Bool { values, validity } => {
                let mut min_val: Option<bool> = None;
                let mut max_val: Option<bool> = None;
                let mut distinct_set = HashSet::new();
                for (i, &v) in values.iter().enumerate() {
                    if validity.is_valid(i) {
                        distinct_set.insert(v);
                        min_val = Some(match min_val {
                            Some(cur) => cur && v,
                            None => v,
                        });
                        max_val = Some(match max_val {
                            Some(cur) => cur || v,
                            None => v,
                        });
                    }
                }
                let byte_sz = values.len() + validity.bits.len();
                ColumnStatistics {
                    min: min_val.map(ColumnScalar::Bool),
                    max: max_val.map(ColumnScalar::Bool),
                    null_count: null_cnt,
                    distinct_estimate: distinct_set.len(),
                    byte_size: byte_sz,
                }
            }
            Self::Utf8 {
                offsets,
                data,
                validity,
            } => {
                let mut min_val: Option<String> = None;
                let mut max_val: Option<String> = None;
                let mut distinct_set = HashSet::new();
                let len = validity.len();
                for i in 0..len {
                    if validity.is_valid(i) {
                        let s = offsets[i] as usize;
                        let e = offsets[i + 1] as usize;
                        if let Ok(st) = std::str::from_utf8(&data[s..e]) {
                            distinct_set.insert(st.to_string());
                            min_val = Some(match min_val {
                                Some(ref cur) => {
                                    if st < cur.as_str() {
                                        st.to_string()
                                    } else {
                                        cur.clone()
                                    }
                                }
                                None => st.to_string(),
                            });
                            max_val = Some(match max_val {
                                Some(ref cur) => {
                                    if st > cur.as_str() {
                                        st.to_string()
                                    } else {
                                        cur.clone()
                                    }
                                }
                                None => st.to_string(),
                            });
                        }
                    }
                }
                let byte_sz =
                    offsets.len() * std::mem::size_of::<u32>() + data.len() + validity.bits.len();
                ColumnStatistics {
                    min: min_val.map(ColumnScalar::Utf8),
                    max: max_val.map(ColumnScalar::Utf8),
                    null_count: null_cnt,
                    distinct_estimate: distinct_set.len(),
                    byte_size: byte_sz,
                }
            }
        }
    }
}

/// An Apache Arrow-style columnar record batch containing a schema and columns.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RecordBatch {
    pub schema: Vec<FieldSpec>,
    pub columns: Vec<ColumnArray>,
    pub num_rows: usize,
}

impl RecordBatch {
    /// Validates schema against columns and constructs a new `RecordBatch`.
    pub fn try_new(schema: Vec<FieldSpec>, columns: Vec<ColumnArray>) -> Result<Self, BatchError> {
        if schema.len() != columns.len() {
            return Err(BatchError::SchemaMismatch(format!(
                "Schema has {} fields but received {} columns",
                schema.len(),
                columns.len()
            )));
        }
        let num_rows = if columns.is_empty() {
            0
        } else {
            let first_len = columns[0].len();
            for (i, col) in columns.iter().enumerate() {
                if col.len() != first_len {
                    return Err(BatchError::ColumnLengthMismatch {
                        expected: first_len,
                        found: col.len(),
                    });
                }
                if col.data_type() != schema[i].data_type {
                    return Err(BatchError::TypeMismatch {
                        expected: schema[i].data_type,
                        found: col.data_type(),
                    });
                }
            }
            first_len
        };
        Ok(Self {
            schema,
            columns,
            num_rows,
        })
    }

    pub fn num_rows(&self) -> usize {
        self.num_rows
    }

    pub fn num_columns(&self) -> usize {
        self.columns.len()
    }

    pub fn is_empty(&self) -> bool {
        self.num_rows == 0
    }

    pub fn schema(&self) -> &[FieldSpec] {
        &self.schema
    }

    pub fn columns(&self) -> &[ColumnArray] {
        &self.columns
    }

    pub fn column(&self, idx: usize) -> Option<&ColumnArray> {
        self.columns.get(idx)
    }

    pub fn column_by_name(&self, name: &str) -> Option<&ColumnArray> {
        self.schema
            .iter()
            .position(|f| f.name == name)
            .and_then(|idx| self.columns.get(idx))
    }

    pub fn project(&self, names: &[&str]) -> Result<Self, BatchError> {
        let mut new_schema = Vec::with_capacity(names.len());
        let mut new_columns = Vec::with_capacity(names.len());
        for &name in names {
            let idx = self
                .schema
                .iter()
                .position(|f| f.name == name)
                .ok_or_else(|| BatchError::ColumnNotFound(name.to_string()))?;
            new_schema.push(self.schema[idx].clone());
            new_columns.push(self.columns[idx].clone());
        }
        Ok(Self {
            schema: new_schema,
            columns: new_columns,
            num_rows: self.num_rows,
        })
    }

    pub fn slice(&self, offset: usize, length: usize) -> Result<Self, BatchError> {
        if offset + length > self.num_rows {
            return Err(BatchError::SliceOutOfBounds {
                offset,
                length,
                total: self.num_rows,
            });
        }
        let mut sliced_cols = Vec::with_capacity(self.columns.len());
        for col in &self.columns {
            sliced_cols.push(col.slice(offset, length)?);
        }
        Ok(Self {
            schema: self.schema.clone(),
            columns: sliced_cols,
            num_rows: length,
        })
    }

    pub fn filter_by_mask(&self, mask: &ValidityBitmap) -> Result<Self, BatchError> {
        if mask.len() != self.num_rows {
            return Err(BatchError::ColumnLengthMismatch {
                expected: self.num_rows,
                found: mask.len(),
            });
        }
        let mut indices = Vec::new();
        for i in 0..mask.len() {
            if mask.is_valid(i) {
                indices.push(i);
            }
        }
        self.take_by_indices(&indices)
    }

    pub fn take_by_indices(&self, indices: &[usize]) -> Result<Self, BatchError> {
        let mut taken_cols = Vec::with_capacity(self.columns.len());
        for col in &self.columns {
            taken_cols.push(col.take_by_indices(indices)?);
        }
        Ok(Self {
            schema: self.schema.clone(),
            columns: taken_cols,
            num_rows: indices.len(),
        })
    }

    pub fn compute_statistics(&self) -> Vec<ColumnStatistics> {
        self.columns
            .iter()
            .map(|c| c.compute_statistics())
            .collect()
    }

    pub fn to_ipc_bytes(&self) -> Result<Vec<u8>, BatchError> {
        to_ipc_bytes(self)
    }

    pub fn from_ipc_bytes(bytes: &[u8]) -> Result<Self, BatchError> {
        from_ipc_bytes(bytes)
    }
}

/// Concatenates multiple record batches with matching schemas.
pub fn concat_batches(batches: &[&RecordBatch]) -> Result<RecordBatch, BatchError> {
    if batches.is_empty() {
        return Err(BatchError::IpcError(
            "No batches to concatenate".to_string(),
        ));
    }
    let schema = batches[0].schema.clone();
    for b in batches.iter().skip(1) {
        if b.schema != schema {
            return Err(BatchError::SchemaMismatch(
                "Cannot concatenate batches with mismatched schemas".to_string(),
            ));
        }
    }
    let num_cols = schema.len();
    let mut new_columns = Vec::with_capacity(num_cols);
    for col_idx in 0..num_cols {
        let col_refs: Vec<&ColumnArray> = batches.iter().map(|b| &b.columns[col_idx]).collect();
        new_columns.push(ColumnArray::concat(&col_refs)?);
    }
    let total_rows: usize = batches.iter().map(|b| b.num_rows).sum();
    Ok(RecordBatch {
        schema,
        columns: new_columns,
        num_rows: total_rows,
    })
}

/// Fast standard IEEE 802.3 CRC-32 checksum calculation.
pub fn crc32_compute(data: &[u8]) -> u32 {
    let mut crc: u32 = 0xFFFF_FFFF;
    for &byte in data {
        crc ^= byte as u32;
        for _ in 0..8 {
            let mask = -((crc & 1) as i32) as u32;
            crc = (crc >> 1) ^ (0xEDB8_8320 & mask);
        }
    }
    !crc
}

fn pad_to_8(buf: &mut Vec<u8>) {
    let remainder = buf.len() % 8;
    if remainder != 0 {
        let padding = 8 - remainder;
        buf.extend(std::iter::repeat_n(0u8, padding));
    }
}

/// Serializer for the engine's internal batch format with alignment and CRC-32 checksums.
pub struct ArrowIpcWriter {
    buffer: Vec<u8>,
}

impl Default for ArrowIpcWriter {
    fn default() -> Self {
        Self::new()
    }
}

impl ArrowIpcWriter {
    pub fn new() -> Self {
        Self { buffer: Vec::new() }
    }

    pub fn write_batch(&mut self, batch: &RecordBatch) -> Result<(), BatchError> {
        self.buffer.extend_from_slice(b"ARRW");
        self.buffer.extend_from_slice(&1u16.to_le_bytes()); // IPC format version 1
        self.buffer.extend_from_slice(&0u16.to_le_bytes()); // Reserved flags

        // Serialize schema dictionary
        self.buffer
            .extend_from_slice(&(batch.schema.len() as u32).to_le_bytes());
        for field in &batch.schema {
            let name_bytes = field.name.as_bytes();
            self.buffer
                .extend_from_slice(&(name_bytes.len() as u32).to_le_bytes());
            self.buffer.extend_from_slice(name_bytes);
            let tag: u8 = match field.data_type {
                ColumnType::Int64 => 0,
                ColumnType::Float64 => 1,
                ColumnType::Bool => 2,
                ColumnType::Utf8 => 3,
            };
            self.buffer.push(tag);
            self.buffer.push(if field.nullable { 1 } else { 0 });
        }

        // Batch header
        self.buffer
            .extend_from_slice(&(batch.num_rows as u64).to_le_bytes());
        self.buffer
            .extend_from_slice(&(batch.columns.len() as u32).to_le_bytes());

        // Column buffers aligned to 8-byte boundaries
        for col in &batch.columns {
            pad_to_8(&mut self.buffer);
            let tag: u8 = match col.data_type() {
                ColumnType::Int64 => 0,
                ColumnType::Float64 => 1,
                ColumnType::Bool => 2,
                ColumnType::Utf8 => 3,
            };
            self.buffer.push(tag);
            self.buffer
                .extend_from_slice(&(col.null_count() as u64).to_le_bytes());
            let val_bits = &col.validity().bits;
            self.buffer
                .extend_from_slice(&(val_bits.len() as u64).to_le_bytes());
            self.buffer.extend_from_slice(val_bits);

            pad_to_8(&mut self.buffer);
            match col {
                ColumnArray::Int64 { values, .. } => {
                    self.buffer
                        .extend_from_slice(&(values.len() as u64).to_le_bytes());
                    for v in values {
                        self.buffer.extend_from_slice(&v.to_le_bytes());
                    }
                }
                ColumnArray::Float64 { values, .. } => {
                    self.buffer
                        .extend_from_slice(&(values.len() as u64).to_le_bytes());
                    for v in values {
                        self.buffer.extend_from_slice(&v.to_le_bytes());
                    }
                }
                ColumnArray::Bool { values, .. } => {
                    self.buffer
                        .extend_from_slice(&(values.len() as u64).to_le_bytes());
                    for v in values {
                        self.buffer.push(if *v { 1 } else { 0 });
                    }
                }
                ColumnArray::Utf8 { offsets, data, .. } => {
                    self.buffer
                        .extend_from_slice(&(offsets.len() as u64).to_le_bytes());
                    for off in offsets {
                        self.buffer.extend_from_slice(&off.to_le_bytes());
                    }
                    pad_to_8(&mut self.buffer);
                    self.buffer
                        .extend_from_slice(&(data.len() as u64).to_le_bytes());
                    self.buffer.extend_from_slice(data);
                }
            }
        }

        pad_to_8(&mut self.buffer);
        let checksum = crc32_compute(&self.buffer);
        self.buffer.extend_from_slice(&checksum.to_le_bytes());
        self.buffer.extend_from_slice(b"ARRW");
        Ok(())
    }

    pub fn finish(self) -> Vec<u8> {
        self.buffer
    }
}

/// Deserializer for the engine's internal batch format with integrity checks.
pub struct ArrowIpcReader<'a> {
    data: &'a [u8],
    cursor: usize,
}

impl<'a> ArrowIpcReader<'a> {
    pub fn new(data: &'a [u8]) -> Self {
        Self { data, cursor: 0 }
    }

    fn ensure_remaining(&self, count: usize) -> Result<(), BatchError> {
        if self.cursor + count > self.data.len() {
            Err(BatchError::IpcError(
                "Unexpected end of IPC stream".to_string(),
            ))
        } else {
            Ok(())
        }
    }

    fn read_exact(&mut self, len: usize) -> Result<&'a [u8], BatchError> {
        self.ensure_remaining(len)?;
        let slice = &self.data[self.cursor..self.cursor + len];
        self.cursor += len;
        Ok(slice)
    }

    fn read_u8(&mut self) -> Result<u8, BatchError> {
        let b = self.read_exact(1)?;
        Ok(b[0])
    }

    fn read_u16_le(&mut self) -> Result<u16, BatchError> {
        let b = self.read_exact(2)?;
        Ok(u16::from_le_bytes([b[0], b[1]]))
    }

    fn read_u32_le(&mut self) -> Result<u32, BatchError> {
        let b = self.read_exact(4)?;
        Ok(u32::from_le_bytes([b[0], b[1], b[2], b[3]]))
    }

    fn read_u64_le(&mut self) -> Result<u64, BatchError> {
        let b = self.read_exact(8)?;
        Ok(u64::from_le_bytes([
            b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7],
        ]))
    }

    fn align_8(&mut self) -> Result<(), BatchError> {
        let remainder = self.cursor % 8;
        if remainder != 0 {
            let pad = 8 - remainder;
            self.ensure_remaining(pad)?;
            self.cursor += pad;
        }
        Ok(())
    }

    pub fn read_batch(&mut self) -> Result<RecordBatch, BatchError> {
        if self.data.len() < 16 {
            return Err(BatchError::IpcError(
                "Data buffer too small for IPC batch".to_string(),
            ));
        }

        let footer_pos = self.data.len() - 8;
        let expected_footer_magic = &self.data[self.data.len() - 4..];
        if expected_footer_magic != b"ARRW" {
            return Err(BatchError::IpcError(
                "Invalid IPC footer magic bytes".to_string(),
            ));
        }

        let stored_crc = u32::from_le_bytes([
            self.data[footer_pos],
            self.data[footer_pos + 1],
            self.data[footer_pos + 2],
            self.data[footer_pos + 3],
        ]);
        let computed_crc = crc32_compute(&self.data[..footer_pos]);
        if stored_crc != computed_crc {
            return Err(BatchError::CorruptedData(format!(
                "CRC32 mismatch: expected {:08X}, got {:08X}",
                stored_crc, computed_crc
            )));
        }

        let magic = self.read_exact(4)?;
        if magic != b"ARRW" {
            return Err(BatchError::IpcError(
                "Invalid IPC header magic bytes".to_string(),
            ));
        }

        let version = self.read_u16_le()?;
        if version != 1 {
            return Err(BatchError::IpcError(format!(
                "Unsupported IPC version: {}",
                version
            )));
        }

        let _flags = self.read_u16_le()?;
        let num_fields = self.read_u32_le()? as usize;
        let mut schema = Vec::with_capacity(num_fields);
        for _ in 0..num_fields {
            let name_len = self.read_u32_le()? as usize;
            let name_bytes = self.read_exact(name_len)?;
            let name = std::str::from_utf8(name_bytes)
                .map_err(|e| BatchError::IpcError(format!("Invalid field name UTF-8: {}", e)))?
                .to_string();
            let type_tag = self.read_u8()?;
            let nullable_byte = self.read_u8()?;
            let data_type = match type_tag {
                0 => ColumnType::Int64,
                1 => ColumnType::Float64,
                2 => ColumnType::Bool,
                3 => ColumnType::Utf8,
                other => return Err(BatchError::IpcError(format!("Unknown type tag: {}", other))),
            };
            schema.push(FieldSpec::new(name, data_type, nullable_byte != 0));
        }

        let num_rows = self.read_u64_le()? as usize;
        let num_columns = self.read_u32_le()? as usize;

        if num_columns != num_fields {
            return Err(BatchError::SchemaMismatch(format!(
                "Schema declares {} fields, batch has {} columns",
                num_fields, num_columns
            )));
        }

        let mut columns = Vec::with_capacity(num_columns);
        for field in schema.iter().take(num_columns) {
            self.align_8()?;
            let type_tag = self.read_u8()?;
            let _null_count = self.read_u64_le()?;
            let validity_bytes_len = self.read_u64_le()? as usize;
            let validity_bytes = self.read_exact(validity_bytes_len)?;
            let validity = ValidityBitmap {
                bits: validity_bytes.to_vec(),
                len: num_rows,
            };

            self.align_8()?;
            let col = match type_tag {
                0 => {
                    let count = self.read_u64_le()? as usize;
                    let mut values = Vec::with_capacity(count);
                    for _ in 0..count {
                        let b = self.read_exact(8)?;
                        values.push(i64::from_le_bytes([
                            b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7],
                        ]));
                    }
                    ColumnArray::Int64 { values, validity }
                }
                1 => {
                    let count = self.read_u64_le()? as usize;
                    let mut values = Vec::with_capacity(count);
                    for _ in 0..count {
                        let b = self.read_exact(8)?;
                        values.push(f64::from_le_bytes([
                            b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7],
                        ]));
                    }
                    ColumnArray::Float64 { values, validity }
                }
                2 => {
                    let count = self.read_u64_le()? as usize;
                    let mut values = Vec::with_capacity(count);
                    for _ in 0..count {
                        let b = self.read_u8()?;
                        values.push(b != 0);
                    }
                    ColumnArray::Bool { values, validity }
                }
                3 => {
                    let offsets_count = self.read_u64_le()? as usize;
                    let mut offsets = Vec::with_capacity(offsets_count);
                    for _ in 0..offsets_count {
                        let b = self.read_exact(4)?;
                        offsets.push(u32::from_le_bytes([b[0], b[1], b[2], b[3]]));
                    }
                    self.align_8()?;
                    let data_len = self.read_u64_le()? as usize;
                    let data_bytes = self.read_exact(data_len)?;
                    ColumnArray::Utf8 {
                        offsets,
                        data: data_bytes.to_vec(),
                        validity,
                    }
                }
                other => {
                    return Err(BatchError::IpcError(format!(
                        "Unknown column type tag: {}",
                        other
                    )))
                }
            };

            if col.data_type() != field.data_type {
                return Err(BatchError::TypeMismatch {
                    expected: field.data_type,
                    found: col.data_type(),
                });
            }
            columns.push(col);
        }

        RecordBatch::try_new(schema, columns)
    }
}

pub fn to_ipc_bytes(batch: &RecordBatch) -> Result<Vec<u8>, BatchError> {
    let mut writer = ArrowIpcWriter::new();
    writer.write_batch(batch)?;
    Ok(writer.finish())
}

pub fn from_ipc_bytes(bytes: &[u8]) -> Result<RecordBatch, BatchError> {
    let mut reader = ArrowIpcReader::new(bytes);
    reader.read_batch()
}

enum ColumnBuilder {
    Int64 {
        values: Vec<i64>,
        validity: ValidityBitmap,
    },
    Float64 {
        values: Vec<f64>,
        validity: ValidityBitmap,
    },
    Bool {
        values: Vec<bool>,
        validity: ValidityBitmap,
    },
    Utf8 {
        offsets: Vec<u32>,
        data: Vec<u8>,
        validity: ValidityBitmap,
    },
}

/// Incremental builder for streaming ingestion and column compaction.
pub struct RecordBatchBuilder {
    schema: Vec<FieldSpec>,
    columns: Vec<ColumnBuilder>,
}

impl RecordBatchBuilder {
    pub fn new(schema: Vec<FieldSpec>, capacity: usize) -> Self {
        let mut columns = Vec::with_capacity(schema.len());
        for field in &schema {
            match field.data_type {
                ColumnType::Int64 => {
                    columns.push(ColumnBuilder::Int64 {
                        values: Vec::with_capacity(capacity),
                        validity: ValidityBitmap::new_all_null(0),
                    });
                }
                ColumnType::Float64 => {
                    columns.push(ColumnBuilder::Float64 {
                        values: Vec::with_capacity(capacity),
                        validity: ValidityBitmap::new_all_null(0),
                    });
                }
                ColumnType::Bool => {
                    columns.push(ColumnBuilder::Bool {
                        values: Vec::with_capacity(capacity),
                        validity: ValidityBitmap::new_all_null(0),
                    });
                }
                ColumnType::Utf8 => {
                    let mut offsets = Vec::with_capacity(capacity + 1);
                    offsets.push(0);
                    columns.push(ColumnBuilder::Utf8 {
                        offsets,
                        data: Vec::with_capacity(capacity * 16),
                        validity: ValidityBitmap::new_all_null(0),
                    });
                }
            }
        }
        Self { schema, columns }
    }

    pub fn append_i64(&mut self, col_idx: usize, val: Option<i64>) -> Result<(), BatchError> {
        let col = self
            .columns
            .get_mut(col_idx)
            .ok_or_else(|| BatchError::ColumnNotFound(format!("Index {} out of range", col_idx)))?;
        if let ColumnBuilder::Int64 { values, validity } = col {
            let idx = values.len();
            values.push(val.unwrap_or(0));
            validity.grow_and_set(idx, val.is_some());
            Ok(())
        } else {
            Err(BatchError::TypeMismatch {
                expected: ColumnType::Int64,
                found: self.schema[col_idx].data_type,
            })
        }
    }

    pub fn append_f64(&mut self, col_idx: usize, val: Option<f64>) -> Result<(), BatchError> {
        let col = self
            .columns
            .get_mut(col_idx)
            .ok_or_else(|| BatchError::ColumnNotFound(format!("Index {} out of range", col_idx)))?;
        if let ColumnBuilder::Float64 { values, validity } = col {
            let idx = values.len();
            values.push(val.unwrap_or(0.0));
            validity.grow_and_set(idx, val.is_some());
            Ok(())
        } else {
            Err(BatchError::TypeMismatch {
                expected: ColumnType::Float64,
                found: self.schema[col_idx].data_type,
            })
        }
    }

    pub fn append_bool(&mut self, col_idx: usize, val: Option<bool>) -> Result<(), BatchError> {
        let col = self
            .columns
            .get_mut(col_idx)
            .ok_or_else(|| BatchError::ColumnNotFound(format!("Index {} out of range", col_idx)))?;
        if let ColumnBuilder::Bool { values, validity } = col {
            let idx = values.len();
            values.push(val.unwrap_or(false));
            validity.grow_and_set(idx, val.is_some());
            Ok(())
        } else {
            Err(BatchError::TypeMismatch {
                expected: ColumnType::Bool,
                found: self.schema[col_idx].data_type,
            })
        }
    }

    pub fn append_utf8(&mut self, col_idx: usize, val: Option<&str>) -> Result<(), BatchError> {
        let col = self
            .columns
            .get_mut(col_idx)
            .ok_or_else(|| BatchError::ColumnNotFound(format!("Index {} out of range", col_idx)))?;
        if let ColumnBuilder::Utf8 {
            offsets,
            data,
            validity,
        } = col
        {
            let idx = offsets.len() - 1;
            if let Some(s) = val {
                data.extend_from_slice(s.as_bytes());
                offsets.push(data.len() as u32);
                validity.grow_and_set(idx, true);
            } else {
                offsets.push(data.len() as u32);
                validity.grow_and_set(idx, false);
            }
            Ok(())
        } else {
            Err(BatchError::TypeMismatch {
                expected: ColumnType::Utf8,
                found: self.schema[col_idx].data_type,
            })
        }
    }

    pub fn append_null(&mut self, col_idx: usize) -> Result<(), BatchError> {
        match self.schema.get(col_idx).map(|s| s.data_type) {
            Some(ColumnType::Int64) => self.append_i64(col_idx, None),
            Some(ColumnType::Float64) => self.append_f64(col_idx, None),
            Some(ColumnType::Bool) => self.append_bool(col_idx, None),
            Some(ColumnType::Utf8) => self.append_utf8(col_idx, None),
            None => Err(BatchError::ColumnNotFound(format!(
                "Index {} out of range",
                col_idx
            ))),
        }
    }

    pub fn finish(self) -> Result<RecordBatch, BatchError> {
        let mut arrays = Vec::with_capacity(self.columns.len());
        for col in self.columns {
            match col {
                ColumnBuilder::Int64 { values, validity } => {
                    arrays.push(ColumnArray::Int64 { values, validity });
                }
                ColumnBuilder::Float64 { values, validity } => {
                    arrays.push(ColumnArray::Float64 { values, validity });
                }
                ColumnBuilder::Bool { values, validity } => {
                    arrays.push(ColumnArray::Bool { values, validity });
                }
                ColumnBuilder::Utf8 {
                    offsets,
                    data,
                    validity,
                } => {
                    arrays.push(ColumnArray::Utf8 {
                        offsets,
                        data,
                        validity,
                    });
                }
            }
        }
        RecordBatch::try_new(self.schema, arrays)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_validity_bitmap_operations() {
        let mut bitmap = ValidityBitmap::new_all_valid(10);
        assert_eq!(bitmap.len(), 10);
        assert_eq!(bitmap.valid_count(), 10);
        assert_eq!(bitmap.null_count(), 0);

        bitmap.set(3, false);
        bitmap.set(7, false);
        assert!(!bitmap.is_valid(3));
        assert!(!bitmap.is_valid(7));
        assert!(bitmap.is_valid(2));
        assert_eq!(bitmap.valid_count(), 8);
        assert_eq!(bitmap.null_count(), 2);

        let sliced = bitmap.slice(2, 4).unwrap();
        assert_eq!(sliced.len(), 4);
        assert!(sliced.is_valid(0)); // original index 2
        assert!(!sliced.is_valid(1)); // original index 3
        assert!(sliced.is_valid(2)); // original index 4
        assert!(sliced.is_valid(3)); // original index 5
    }

    #[test]
    fn test_column_array_constructors() {
        let col_i64 = ColumnArray::from_i64(&[10, 20, 30]);
        assert_eq!(col_i64.len(), 3);
        assert_eq!(col_i64.null_count(), 0);
        assert_eq!(col_i64.get_value_display(1), Some("20".to_string()));

        let col_opt = ColumnArray::from_opt_i64(&[Some(1), None, Some(3)]);
        assert_eq!(col_opt.len(), 3);
        assert_eq!(col_opt.null_count(), 1);
        assert_eq!(col_opt.get_value_display(1), None);
        assert_eq!(col_opt.get_value_display(2), Some("3".to_string()));

        let col_utf8 = ColumnArray::from_utf8(&["alpha", "beta", "gamma"]);
        assert_eq!(col_utf8.len(), 3);
        assert_eq!(col_utf8.get_value_display(0), Some("alpha".to_string()));
    }

    #[test]
    fn test_column_array_slice() {
        let col = ColumnArray::from_utf8(&["red", "green", "blue", "yellow", "orange"]);
        let sliced = col.slice(1, 3).unwrap();
        assert_eq!(sliced.len(), 3);
        assert_eq!(sliced.get_value_display(0), Some("green".to_string()));
        assert_eq!(sliced.get_value_display(1), Some("blue".to_string()));
        assert_eq!(sliced.get_value_display(2), Some("yellow".to_string()));
    }

    #[test]
    fn test_record_batch_creation_and_projection() {
        let schema = vec![
            FieldSpec::new("id", ColumnType::Int64, false),
            FieldSpec::new("name", ColumnType::Utf8, false),
        ];
        let cols = vec![
            ColumnArray::from_i64(&[1, 2, 3]),
            ColumnArray::from_utf8(&["alice", "bob", "charlie"]),
        ];
        let batch = RecordBatch::try_new(schema, cols).unwrap();
        assert_eq!(batch.num_rows(), 3);
        assert_eq!(batch.num_columns(), 2);

        let projected = batch.project(&["name"]).unwrap();
        assert_eq!(projected.num_columns(), 1);
        assert_eq!(projected.schema()[0].name, "name");
        assert!(projected.column_by_name("id").is_none());
        assert!(projected.column_by_name("name").is_some());
    }

    #[test]
    fn test_record_batch_slice() {
        let schema = vec![
            FieldSpec::new("val", ColumnType::Int64, false),
            FieldSpec::new("active", ColumnType::Bool, false),
        ];
        let cols = vec![
            ColumnArray::from_i64(&[10, 20, 30, 40, 50]),
            ColumnArray::from_bool(&[true, false, true, false, true]),
        ];
        let batch = RecordBatch::try_new(schema, cols).unwrap();
        let sliced = batch.slice(2, 2).unwrap();
        assert_eq!(sliced.num_rows(), 2);
        assert_eq!(
            sliced.column(0).unwrap().get_value_display(0),
            Some("30".to_string())
        );
        assert_eq!(
            sliced.column(0).unwrap().get_value_display(1),
            Some("40".to_string())
        );
    }

    #[test]
    fn test_statistics_int64() {
        let col = ColumnArray::from_opt_i64(&[Some(10), None, Some(-5), Some(20), Some(10)]);
        let stats = col.compute_statistics();
        assert_eq!(stats.min, Some(ColumnScalar::Int64(-5)));
        assert_eq!(stats.max, Some(ColumnScalar::Int64(20)));
        assert_eq!(stats.null_count, 1);
        assert_eq!(stats.distinct_estimate, 3);
        assert!(stats.byte_size > 0);
    }

    #[test]
    fn test_statistics_float64() {
        let col = ColumnArray::from_opt_f64(&[Some(1.5), Some(-3.2), None, Some(8.9)]);
        let stats = col.compute_statistics();
        assert_eq!(stats.min, Some(ColumnScalar::Float64(-3.2)));
        assert_eq!(stats.max, Some(ColumnScalar::Float64(8.9)));
        assert_eq!(stats.null_count, 1);
        assert_eq!(stats.distinct_estimate, 3);
    }

    #[test]
    fn test_statistics_utf8() {
        let col = ColumnArray::from_utf8(&["banana", "apple", "cherry", "apple"]);
        let stats = col.compute_statistics();
        assert_eq!(stats.min, Some(ColumnScalar::Utf8("apple".to_string())));
        assert_eq!(stats.max, Some(ColumnScalar::Utf8("cherry".to_string())));
        assert_eq!(stats.null_count, 0);
        assert_eq!(stats.distinct_estimate, 3);
    }

    #[test]
    fn test_filter_by_mask() {
        let schema = vec![FieldSpec::new("num", ColumnType::Int64, false)];
        let cols = vec![ColumnArray::from_i64(&[10, 20, 30, 40, 50])];
        let batch = RecordBatch::try_new(schema, cols).unwrap();

        let mut mask = ValidityBitmap::new_all_null(5);
        mask.set(0, true);
        mask.set(2, true);
        mask.set(4, true);

        let filtered = batch.filter_by_mask(&mask).unwrap();
        assert_eq!(filtered.num_rows(), 3);
        assert_eq!(
            filtered.column(0).unwrap().get_value_display(0),
            Some("10".to_string())
        );
        assert_eq!(
            filtered.column(0).unwrap().get_value_display(1),
            Some("30".to_string())
        );
        assert_eq!(
            filtered.column(0).unwrap().get_value_display(2),
            Some("50".to_string())
        );
    }

    #[test]
    fn test_take_by_indices() {
        let schema = vec![FieldSpec::new("tag", ColumnType::Utf8, false)];
        let cols = vec![ColumnArray::from_utf8(&["a", "b", "c", "d", "e"])];
        let batch = RecordBatch::try_new(schema, cols).unwrap();

        let indices = vec![4, 1, 3, 1];
        let taken = batch.take_by_indices(&indices).unwrap();
        assert_eq!(taken.num_rows(), 4);
        assert_eq!(
            taken.column(0).unwrap().get_value_display(0),
            Some("e".to_string())
        );
        assert_eq!(
            taken.column(0).unwrap().get_value_display(1),
            Some("b".to_string())
        );
        assert_eq!(
            taken.column(0).unwrap().get_value_display(2),
            Some("d".to_string())
        );
        assert_eq!(
            taken.column(0).unwrap().get_value_display(3),
            Some("b".to_string())
        );
    }

    #[test]
    fn test_concat_batches() {
        let schema = vec![
            FieldSpec::new("id", ColumnType::Int64, false),
            FieldSpec::new("value", ColumnType::Float64, false),
        ];
        let b1 = RecordBatch::try_new(
            schema.clone(),
            vec![
                ColumnArray::from_i64(&[1, 2]),
                ColumnArray::from_f64(&[1.1, 2.2]),
            ],
        )
        .unwrap();
        let b2 = RecordBatch::try_new(
            schema,
            vec![
                ColumnArray::from_i64(&[3, 4, 5]),
                ColumnArray::from_f64(&[3.3, 4.4, 5.5]),
            ],
        )
        .unwrap();

        let merged = concat_batches(&[&b1, &b2]).unwrap();
        assert_eq!(merged.num_rows(), 5);
        assert_eq!(
            merged.column(0).unwrap().get_value_display(4),
            Some("5".to_string())
        );
        assert_eq!(
            merged.column(1).unwrap().get_value_display(4),
            Some("5.5".to_string())
        );
    }

    #[test]
    fn test_ipc_roundtrip_basic() {
        let schema = vec![
            FieldSpec::new("id", ColumnType::Int64, false),
            FieldSpec::new("metric", ColumnType::Float64, false),
            FieldSpec::new("flag", ColumnType::Bool, false),
        ];
        let cols = vec![
            ColumnArray::from_i64(&[100, 200, 300]),
            ColumnArray::from_f64(&[12.34, 56.78, 90.12]),
            ColumnArray::from_bool(&[true, false, true]),
        ];
        let original = RecordBatch::try_new(schema, cols).unwrap();
        let ipc_bytes = original.to_ipc_bytes().unwrap();
        let decoded = RecordBatch::from_ipc_bytes(&ipc_bytes).unwrap();
        assert_eq!(original, decoded);
    }

    #[test]
    fn test_ipc_roundtrip_with_nulls_and_strings() {
        let schema = vec![
            FieldSpec::new("key", ColumnType::Int64, true),
            FieldSpec::new("desc", ColumnType::Utf8, true),
        ];
        let cols = vec![
            ColumnArray::from_opt_i64(&[Some(1), None, Some(3)]),
            ColumnArray::from_opt_utf8(&[Some("hello"), None, Some("world!")]),
        ];
        let original = RecordBatch::try_new(schema, cols).unwrap();
        let mut ipc_bytes = original.to_ipc_bytes().unwrap();

        let decoded = RecordBatch::from_ipc_bytes(&ipc_bytes).unwrap();
        assert_eq!(original, decoded);

        // Intentionally corrupt a payload byte and verify CRC32 triggers CorruptedData error
        let corrupt_idx = 10;
        ipc_bytes[corrupt_idx] ^= 0xFF;
        let result = RecordBatch::from_ipc_bytes(&ipc_bytes);
        assert!(matches!(result, Err(BatchError::CorruptedData(_))));
    }

    #[test]
    fn test_record_batch_builder_incremental() {
        let schema = vec![
            FieldSpec::new("id", ColumnType::Int64, false),
            FieldSpec::new("score", ColumnType::Float64, true),
            FieldSpec::new("label", ColumnType::Utf8, true),
        ];
        let mut builder = RecordBatchBuilder::new(schema, 4);

        builder.append_i64(0, Some(101)).unwrap();
        builder.append_f64(1, Some(99.5)).unwrap();
        builder.append_utf8(2, Some("pass")).unwrap();

        builder.append_i64(0, Some(102)).unwrap();
        builder.append_f64(1, None).unwrap();
        builder.append_null(2).unwrap();

        let batch = builder.finish().unwrap();
        assert_eq!(batch.num_rows(), 2);
        assert_eq!(
            batch.column(0).unwrap().get_value_display(0),
            Some("101".to_string())
        );
        assert_eq!(batch.column(1).unwrap().get_value_display(1), None);
        assert_eq!(batch.column(2).unwrap().get_value_display(1), None);
    }
}
