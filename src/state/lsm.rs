//! Log-Structured Merge (LSM) state tree implementation.
//!
//! Provides a high-throughput, write-optimized key-value store with in-memory memtable,
//! immutable SSTable segments at tiered levels (L0 and L1), sparse indexing,
//! CRC32 data integrity validation, prefix/range scanning, and tombstone purging compaction.

use std::cell::Cell;
use std::collections::BTreeMap;
use std::io;

use crate::error::StreamError;

/// Default interval of keys between sparse index entries in an SSTable.
pub const DEFAULT_SPARSE_INDEX_INTERVAL: usize = 16;

/// Magic 4-byte header identifying SSTable format v1.
pub const SSTABLE_MAGIC: &[u8; 4] = b"SST1";

/// Format version identifier.
pub const SSTABLE_VERSION: u32 = 1;

/// Standard IEEE 802.3 CRC32 calculation.
pub(crate) fn compute_crc32(data: &[u8]) -> u32 {
    let mut crc = 0xFFFF_FFFFu32;
    for &byte in data {
        crc ^= byte as u32;
        for _ in 0..8 {
            let mask = (crc & 1).wrapping_neg();
            crc = (crc >> 1) ^ (0xEDB8_8320 & mask);
        }
    }
    !crc
}

/// Represents an entry inside the memtable or SSTable segment.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LsmEntry {
    /// Active key-value pair payload.
    Value(Vec<u8>),
    /// Deletion marker (tombstone) shadowing older versions across levels.
    Tombstone,
}

impl LsmEntry {
    /// Returns true if the entry is a tombstone marker.
    #[inline]
    pub fn is_tombstone(&self) -> bool {
        matches!(self, LsmEntry::Tombstone)
    }

    /// Returns a slice to the value bytes if this is a `Value` entry.
    #[inline]
    pub fn value(&self) -> Option<&[u8]> {
        match self {
            LsmEntry::Value(v) => Some(v.as_slice()),
            LsmEntry::Tombstone => None,
        }
    }
}

/// An immutable sorted string table (SSTable) segment.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SsTableSegment {
    /// Unique monotonically increasing identifier for this segment.
    pub id: u64,
    /// Storage hierarchy level (e.g. 0 for L0, 1 for L1).
    pub level: usize,
    /// Sorted key-value/tombstone entries.
    pub entries: BTreeMap<Vec<u8>, LsmEntry>,
    /// Minimum key contained in this segment.
    pub min_key: Vec<u8>,
    /// Maximum key contained in this segment.
    pub max_key: Vec<u8>,
    /// Sparse index mapping sampled keys to their ordinal entry offsets.
    pub sparse_index: Vec<(Vec<u8>, usize)>,
    /// CRC32 checksum protecting the payload integrity.
    pub crc32: u32,
}

impl SsTableSegment {
    /// Constructs a new `SsTableSegment` from a sorted map of entries.
    pub fn new(id: u64, level: usize, entries: BTreeMap<Vec<u8>, LsmEntry>) -> Self {
        let (min_key, max_key) = if let (Some((first, _)), Some((last, _))) =
            (entries.first_key_value(), entries.last_key_value())
        {
            (first.clone(), last.clone())
        } else {
            (Vec::new(), Vec::new())
        };

        let mut sparse_index = Vec::new();
        for (idx, key) in entries.keys().enumerate() {
            if idx % DEFAULT_SPARSE_INDEX_INTERVAL == 0 {
                sparse_index.push((key.clone(), idx));
            }
        }

        let mut segment = Self {
            id,
            level,
            entries,
            min_key,
            max_key,
            sparse_index,
            crc32: 0,
        };

        let encoded = segment.encode_bytes();
        let crc = u32::from_le_bytes(encoded[encoded.len() - 4..].try_into().unwrap());
        segment.crc32 = crc;
        segment
    }

    /// Quick key range filter check.
    ///
    /// Returns `false` if `key` definitely falls outside the `[min_key, max_key]` range.
    #[inline]
    pub fn may_contain_key(&self, key: &[u8]) -> bool {
        if self.entries.is_empty() {
            return false;
        }
        key >= self.min_key.as_slice() && key <= self.max_key.as_slice()
    }

    /// Finds the closest sampled sparse index entry less than or equal to `key`.
    pub fn find_sparse_offset(&self, key: &[u8]) -> Option<usize> {
        if self.sparse_index.is_empty() {
            return None;
        }
        let mut best_offset = None;
        for (indexed_key, offset) in &self.sparse_index {
            if indexed_key.as_slice() <= key {
                best_offset = Some(*offset);
            } else {
                break;
            }
        }
        best_offset
    }

    /// Serializes this segment into a binary format with a 4-byte CRC32 trailer.
    pub fn encode_bytes(&self) -> Vec<u8> {
        let mut buf = Vec::new();
        buf.extend_from_slice(SSTABLE_MAGIC);
        buf.extend_from_slice(&SSTABLE_VERSION.to_le_bytes());
        buf.extend_from_slice(&self.id.to_le_bytes());
        buf.extend_from_slice(&(self.level as u64).to_le_bytes());

        // min_key
        buf.extend_from_slice(&(self.min_key.len() as u32).to_le_bytes());
        buf.extend_from_slice(&self.min_key);

        // max_key
        buf.extend_from_slice(&(self.max_key.len() as u32).to_le_bytes());
        buf.extend_from_slice(&self.max_key);

        // sparse_index
        buf.extend_from_slice(&(self.sparse_index.len() as u32).to_le_bytes());
        for (key, offset) in &self.sparse_index {
            buf.extend_from_slice(&(key.len() as u32).to_le_bytes());
            buf.extend_from_slice(key);
            buf.extend_from_slice(&(*offset as u64).to_le_bytes());
        }

        // entries
        buf.extend_from_slice(&(self.entries.len() as u32).to_le_bytes());
        for (key, entry) in &self.entries {
            buf.extend_from_slice(&(key.len() as u32).to_le_bytes());
            buf.extend_from_slice(key);
            match entry {
                LsmEntry::Tombstone => {
                    buf.push(0u8);
                }
                LsmEntry::Value(val) => {
                    buf.push(1u8);
                    buf.extend_from_slice(&(val.len() as u32).to_le_bytes());
                    buf.extend_from_slice(val);
                }
            }
        }

        // Compute CRC32 over the payload and append trailer
        let crc = compute_crc32(&buf);
        buf.extend_from_slice(&crc.to_le_bytes());
        buf
    }

    /// Deserializes an `SsTableSegment` from bytes, verifying CRC32 integrity.
    pub fn decode_bytes(bytes: &[u8]) -> Result<Self, StreamError> {
        if bytes.len() < 32 {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "SsTableSegment payload too small to be valid",
            )
            .into());
        }

        let payload_len = bytes.len() - 4;
        let expected_crc = u32::from_le_bytes(bytes[payload_len..].try_into().unwrap());
        let computed_crc = compute_crc32(&bytes[..payload_len]);
        if computed_crc != expected_crc {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "CRC32 mismatch in SsTableSegment: expected {expected_crc:#010x}, calculated {computed_crc:#010x}"
                ),
            )
            .into());
        }

        let mut cursor = &bytes[..payload_len];

        // Magic
        if cursor.len() < 4 || &cursor[..4] != SSTABLE_MAGIC {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "Invalid SsTableSegment magic header",
            )
            .into());
        }
        cursor = &cursor[4..];

        // Version
        let version = read_u32(&mut cursor)?;
        if version != SSTABLE_VERSION {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("Unsupported SsTableSegment version: {version}"),
            )
            .into());
        }

        let id = read_u64(&mut cursor)?;
        let level = read_u64(&mut cursor)? as usize;
        let min_key = read_bytes_with_len(&mut cursor)?;
        let max_key = read_bytes_with_len(&mut cursor)?;

        let sparse_count = read_u32(&mut cursor)? as usize;
        let mut sparse_index = Vec::with_capacity(sparse_count);
        for _ in 0..sparse_count {
            let key = read_bytes_with_len(&mut cursor)?;
            let offset = read_u64(&mut cursor)? as usize;
            sparse_index.push((key, offset));
        }

        let entries_count = read_u32(&mut cursor)? as usize;
        let mut entries = BTreeMap::new();
        for _ in 0..entries_count {
            let key = read_bytes_with_len(&mut cursor)?;
            if cursor.is_empty() {
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "Unexpected EOF reading entry tag",
                )
                .into());
            }
            let tag = cursor[0];
            cursor = &cursor[1..];
            let entry = match tag {
                0 => LsmEntry::Tombstone,
                1 => {
                    let val = read_bytes_with_len(&mut cursor)?;
                    LsmEntry::Value(val)
                }
                other => {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!("Unknown entry tag: {other}"),
                    )
                    .into());
                }
            };
            entries.insert(key, entry);
        }

        if !cursor.is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("Unconsumed bytes in segment decode: {}", cursor.len()),
            )
            .into());
        }

        Ok(Self {
            id,
            level,
            entries,
            min_key,
            max_key,
            sparse_index,
            crc32: expected_crc,
        })
    }
}

fn read_u32(cursor: &mut &[u8]) -> Result<u32, io::Error> {
    if cursor.len() < 4 {
        return Err(io::Error::new(
            io::ErrorKind::UnexpectedEof,
            "Unexpected EOF reading u32",
        ));
    }
    let val = u32::from_le_bytes((*cursor)[..4].try_into().unwrap());
    *cursor = &(*cursor)[4..];
    Ok(val)
}

fn read_u64(cursor: &mut &[u8]) -> Result<u64, io::Error> {
    if cursor.len() < 8 {
        return Err(io::Error::new(
            io::ErrorKind::UnexpectedEof,
            "Unexpected EOF reading u64",
        ));
    }
    let val = u64::from_le_bytes((*cursor)[..8].try_into().unwrap());
    *cursor = &(*cursor)[8..];
    Ok(val)
}

fn read_bytes_with_len(cursor: &mut &[u8]) -> Result<Vec<u8>, io::Error> {
    let len = read_u32(cursor)? as usize;
    if cursor.len() < len {
        return Err(io::Error::new(
            io::ErrorKind::UnexpectedEof,
            "Unexpected EOF reading bytes payload",
        ));
    }
    let slice = &(*cursor)[..len];
    *cursor = &(*cursor)[len..];
    Ok(slice.to_vec())
}

/// Runtime telemetry counters for LSM operations.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct LsmMetrics {
    pub puts: u64,
    pub deletes: u64,
    pub gets: u64,
    pub flushes: u64,
    pub compactions: u64,
    pub tombstones_purged: u64,
}

/// An LSM (Log-Structured Merge) Tree maintaining an active memtable and tiered SSTable levels.
#[derive(Debug)]
pub struct LsmStateTree {
    memtable: BTreeMap<Vec<u8>, LsmEntry>,
    memtable_capacity: usize,
    l0_compaction_trigger: usize,
    next_segment_id: u64,
    l0: Vec<SsTableSegment>,
    l1: Vec<SsTableSegment>,
    metrics: Cell<LsmMetrics>,
}

impl Clone for LsmStateTree {
    fn clone(&self) -> Self {
        Self {
            memtable: self.memtable.clone(),
            memtable_capacity: self.memtable_capacity,
            l0_compaction_trigger: self.l0_compaction_trigger,
            next_segment_id: self.next_segment_id,
            l0: self.l0.clone(),
            l1: self.l1.clone(),
            metrics: Cell::new(self.metrics()),
        }
    }
}

impl LsmStateTree {
    /// Creates a new `LsmStateTree` with configured thresholds.
    pub fn new(memtable_capacity: usize, l0_compaction_trigger: usize) -> Self {
        Self {
            memtable: BTreeMap::new(),
            memtable_capacity,
            l0_compaction_trigger,
            next_segment_id: 1,
            l0: Vec::new(),
            l1: Vec::new(),
            metrics: Cell::new(LsmMetrics::default()),
        }
    }

    fn update_metrics(&self, update: impl FnOnce(&mut LsmMetrics)) {
        let mut metrics = self.metrics.get();
        update(&mut metrics);
        self.metrics.set(metrics);
    }

    /// Inserts or updates a key-value entry.
    pub fn put(&mut self, key: Vec<u8>, value: Vec<u8>) {
        self.update_metrics(|metrics| metrics.puts += 1);
        self.memtable.insert(key, LsmEntry::Value(value));
        if self.memtable_capacity > 0 && self.memtable.len() >= self.memtable_capacity {
            self.flush();
        }
    }

    /// Writes a tombstone marker for the given key.
    pub fn delete(&mut self, key: Vec<u8>) {
        self.update_metrics(|metrics| metrics.deletes += 1);
        self.memtable.insert(key, LsmEntry::Tombstone);
        if self.memtable_capacity > 0 && self.memtable.len() >= self.memtable_capacity {
            self.flush();
        }
    }

    /// Looks up a key across memtable, L0 (newest to oldest), and L1.
    pub fn get(&self, key: &[u8]) -> Option<&[u8]> {
        self.update_metrics(|metrics| metrics.gets += 1);

        // 1. Memtable check
        if let Some(entry) = self.memtable.get(key) {
            return match entry {
                LsmEntry::Value(v) => Some(v.as_slice()),
                LsmEntry::Tombstone => None,
            };
        }

        // 2. L0 segments check (newest to oldest)
        for segment in self.l0.iter().rev() {
            if segment.may_contain_key(key) {
                if let Some(entry) = segment.entries.get(key) {
                    return match entry {
                        LsmEntry::Value(v) => Some(v.as_slice()),
                        LsmEntry::Tombstone => None,
                    };
                }
            }
        }

        // 3. L1 segments check (newest to oldest)
        for segment in self.l1.iter().rev() {
            if segment.may_contain_key(key) {
                if let Some(entry) = segment.entries.get(key) {
                    return match entry {
                        LsmEntry::Value(v) => Some(v.as_slice()),
                        LsmEntry::Tombstone => None,
                    };
                }
            }
        }

        None
    }

    /// Scans all active key-value pairs whose keys match the given prefix.
    pub fn scan_prefix(&self, prefix: &[u8]) -> Vec<(Vec<u8>, Vec<u8>)> {
        let mut map: BTreeMap<Vec<u8>, Option<Vec<u8>>> = BTreeMap::new();

        // 1. L1 (oldest base)
        for seg in &self.l1 {
            for (k, entry) in &seg.entries {
                if k.starts_with(prefix) {
                    match entry {
                        LsmEntry::Value(v) => {
                            map.insert(k.clone(), Some(v.clone()));
                        }
                        LsmEntry::Tombstone => {
                            map.insert(k.clone(), None);
                        }
                    }
                }
            }
        }

        // 2. L0 (oldest to newest)
        for seg in &self.l0 {
            for (k, entry) in &seg.entries {
                if k.starts_with(prefix) {
                    match entry {
                        LsmEntry::Value(v) => {
                            map.insert(k.clone(), Some(v.clone()));
                        }
                        LsmEntry::Tombstone => {
                            map.insert(k.clone(), None);
                        }
                    }
                }
            }
        }

        // 3. Memtable (newest)
        for (k, entry) in &self.memtable {
            if k.starts_with(prefix) {
                match entry {
                    LsmEntry::Value(v) => {
                        map.insert(k.clone(), Some(v.clone()));
                    }
                    LsmEntry::Tombstone => {
                        map.insert(k.clone(), None);
                    }
                }
            }
        }

        map.into_iter()
            .filter_map(|(k, opt_v)| opt_v.map(|v| (k, v)))
            .collect()
    }

    /// Scans all active key-value pairs within the key range `[start_inclusive, end_exclusive)`.
    pub fn range_scan(
        &self,
        start_inclusive: &[u8],
        end_exclusive: &[u8],
    ) -> Vec<(Vec<u8>, Vec<u8>)> {
        let mut map: BTreeMap<Vec<u8>, Option<Vec<u8>>> = BTreeMap::new();
        let in_range = |k: &[u8]| k >= start_inclusive && k < end_exclusive;

        // 1. L1 (oldest)
        for seg in &self.l1 {
            for (k, entry) in &seg.entries {
                if in_range(k) {
                    match entry {
                        LsmEntry::Value(v) => {
                            map.insert(k.clone(), Some(v.clone()));
                        }
                        LsmEntry::Tombstone => {
                            map.insert(k.clone(), None);
                        }
                    }
                }
            }
        }

        // 2. L0 (oldest to newest)
        for seg in &self.l0 {
            for (k, entry) in &seg.entries {
                if in_range(k) {
                    match entry {
                        LsmEntry::Value(v) => {
                            map.insert(k.clone(), Some(v.clone()));
                        }
                        LsmEntry::Tombstone => {
                            map.insert(k.clone(), None);
                        }
                    }
                }
            }
        }

        // 3. Memtable (newest)
        for (k, entry) in &self.memtable {
            if in_range(k) {
                match entry {
                    LsmEntry::Value(v) => {
                        map.insert(k.clone(), Some(v.clone()));
                    }
                    LsmEntry::Tombstone => {
                        map.insert(k.clone(), None);
                    }
                }
            }
        }

        map.into_iter()
            .filter_map(|(k, opt_v)| opt_v.map(|v| (k, v)))
            .collect()
    }

    /// Flushes the current memtable contents into a new immutable L0 segment.
    pub fn flush(&mut self) -> Option<u64> {
        if self.memtable.is_empty() {
            return None;
        }

        let entries = std::mem::take(&mut self.memtable);
        let segment_id = self.next_segment_id;
        self.next_segment_id += 1;

        let segment = SsTableSegment::new(segment_id, 0, entries);
        self.l0.push(segment);

        self.update_metrics(|metrics| metrics.flushes += 1);

        if self.l0_compaction_trigger > 0 && self.l0.len() >= self.l0_compaction_trigger {
            self.compact_l0_to_l1();
        }

        Some(segment_id)
    }

    /// Compacts all L0 segments into L1, merging entries and purging tombstones.
    ///
    /// Returns the number of L0 segments compacted.
    pub fn compact_l0_to_l1(&mut self) -> usize {
        if self.l0.is_empty() {
            return 0;
        }

        let l0_count = self.l0.len();
        let l0_segments = std::mem::take(&mut self.l0);

        let mut merged: BTreeMap<Vec<u8>, LsmEntry> = BTreeMap::new();

        // 1. Existing L1 entries (oldest)
        for seg in &self.l1 {
            for (k, entry) in &seg.entries {
                merged.insert(k.clone(), entry.clone());
            }
        }

        // 2. L0 entries (sorted by id ascending, older to newer)
        let mut sorted_l0 = l0_segments;
        sorted_l0.sort_by_key(|s| s.id);
        for seg in sorted_l0 {
            for (k, entry) in seg.entries {
                merged.insert(k, entry);
            }
        }

        // 3. Purge tombstones at bottom level (L1)
        let mut purged_tombstones = 0usize;
        let mut active_entries = BTreeMap::new();
        for (k, entry) in merged {
            match entry {
                LsmEntry::Value(v) => {
                    active_entries.insert(k, LsmEntry::Value(v));
                }
                LsmEntry::Tombstone => {
                    purged_tombstones += 1;
                }
            }
        }

        if !active_entries.is_empty() {
            let new_segment_id = self.next_segment_id;
            self.next_segment_id += 1;
            let new_l1_segment = SsTableSegment::new(new_segment_id, 1, active_entries);
            self.l1 = vec![new_l1_segment];
        } else {
            self.l1.clear();
        }

        self.update_metrics(|metrics| {
            metrics.compactions += 1;
            metrics.tombstones_purged += purged_tombstones as u64;
        });

        l0_count
    }

    /// Total number of SSTable segments across L0 and L1.
    #[inline]
    pub fn segment_count(&self) -> usize {
        self.l0.len() + self.l1.len()
    }

    /// Returns a copy of the current runtime metrics counters.
    #[inline]
    pub fn metrics(&self) -> LsmMetrics {
        self.metrics.get()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_put_get_memtable() {
        let mut tree = LsmStateTree::new(10, 4);
        tree.put(b"user:1".to_vec(), b"Alice".to_vec());
        tree.put(b"user:2".to_vec(), b"Bob".to_vec());
        assert_eq!(tree.get(b"user:1"), Some(b"Alice".as_slice()));
        assert_eq!(tree.get(b"user:2"), Some(b"Bob".as_slice()));
        assert_eq!(tree.get(b"user:3"), None);

        tree.put(b"user:1".to_vec(), b"Alicia".to_vec());
        assert_eq!(tree.get(b"user:1"), Some(b"Alicia".as_slice()));
    }

    #[test]
    fn test_delete_tombstone() {
        let mut tree = LsmStateTree::new(10, 4);
        tree.put(b"item:99".to_vec(), b"Widget".to_vec());
        assert_eq!(tree.get(b"item:99"), Some(b"Widget".as_slice()));

        tree.delete(b"item:99".to_vec());
        assert_eq!(tree.get(b"item:99"), None);
    }

    #[test]
    fn test_memtable_auto_flush() {
        let mut tree = LsmStateTree::new(2, 4);
        assert_eq!(tree.segment_count(), 0);

        tree.put(b"k1".to_vec(), b"v1".to_vec());
        assert_eq!(tree.segment_count(), 0);

        tree.put(b"k2".to_vec(), b"v2".to_vec());
        assert_eq!(tree.segment_count(), 1);

        assert_eq!(tree.get(b"k1"), Some(b"v1".as_slice()));
        assert_eq!(tree.get(b"k2"), Some(b"v2".as_slice()));
    }

    #[test]
    fn l0_is_compacted_automatically_at_configured_threshold() {
        let mut tree = LsmStateTree::new(1, 2);
        tree.put(b"k1".to_vec(), b"old".to_vec());
        tree.put(b"k1".to_vec(), b"new".to_vec());
        assert_eq!(tree.segment_count(), 1);
        assert_eq!(tree.metrics().compactions, 1);

        tree.put(b"k2".to_vec(), b"value".to_vec());
        tree.put(b"k3".to_vec(), b"value".to_vec());
        assert_eq!(tree.segment_count(), 1);
        assert_eq!(tree.metrics().compactions, 2);
        assert_eq!(tree.get(b"k1"), Some(b"new".as_slice()));
        assert_eq!(tree.get(b"k2"), Some(b"value".as_slice()));
        assert_eq!(tree.get(b"k3"), Some(b"value".as_slice()));
    }

    #[test]
    fn test_sstable_segment_serialization() {
        let mut entries = BTreeMap::new();
        entries.insert(b"alpha".to_vec(), LsmEntry::Value(b"100".to_vec()));
        entries.insert(b"beta".to_vec(), LsmEntry::Tombstone);
        entries.insert(b"gamma".to_vec(), LsmEntry::Value(b"300".to_vec()));

        let segment = SsTableSegment::new(42, 0, entries);
        assert!(segment.may_contain_key(b"beta"));
        assert!(!segment.may_contain_key(b"zeta"));

        let bytes = segment.encode_bytes();
        let decoded = SsTableSegment::decode_bytes(&bytes).expect("decoding must succeed");

        assert_eq!(decoded.id, segment.id);
        assert_eq!(decoded.level, segment.level);
        assert_eq!(decoded.min_key, segment.min_key);
        assert_eq!(decoded.max_key, segment.max_key);
        assert_eq!(decoded.entries, segment.entries);
        assert_eq!(decoded.crc32, segment.crc32);
    }

    #[test]
    fn test_sstable_segment_crc_corruption() {
        let mut entries = BTreeMap::new();
        entries.insert(b"key".to_vec(), LsmEntry::Value(b"val".to_vec()));
        let segment = SsTableSegment::new(1, 0, entries);
        let mut bytes = segment.encode_bytes();

        let target_idx = bytes.len() / 2;
        bytes[target_idx] ^= 0xFF;

        let res = SsTableSegment::decode_bytes(&bytes);
        assert!(
            res.is_err(),
            "Corrupted payload must fail CRC32 verification"
        );
    }

    #[test]
    fn test_prefix_scan_across_levels() {
        let mut tree = LsmStateTree::new(10, 4);
        tree.put(b"metric:cpu:core0".to_vec(), b"45%".to_vec());
        tree.put(b"metric:cpu:core1".to_vec(), b"55%".to_vec());
        tree.put(b"metric:mem:free".to_vec(), b"8GB".to_vec());
        tree.flush();

        tree.put(b"metric:cpu:core2".to_vec(), b"60%".to_vec());
        tree.delete(b"metric:cpu:core0".to_vec());

        let results = tree.scan_prefix(b"metric:cpu:");
        assert_eq!(
            results,
            vec![
                (b"metric:cpu:core1".to_vec(), b"55%".to_vec()),
                (b"metric:cpu:core2".to_vec(), b"60%".to_vec()),
            ]
        );
    }

    #[test]
    fn test_range_scan_across_levels() {
        let mut tree = LsmStateTree::new(10, 4);
        tree.put(b"k1".to_vec(), b"v1".to_vec());
        tree.put(b"k2".to_vec(), b"v2".to_vec());
        tree.flush();

        tree.put(b"k3".to_vec(), b"v3".to_vec());
        tree.put(b"k4".to_vec(), b"v4".to_vec());
        tree.put(b"k5".to_vec(), b"v5".to_vec());

        let scan = tree.range_scan(b"k2", b"k5");
        assert_eq!(
            scan,
            vec![
                (b"k2".to_vec(), b"v2".to_vec()),
                (b"k3".to_vec(), b"v3".to_vec()),
                (b"k4".to_vec(), b"v4".to_vec()),
            ]
        );
    }

    #[test]
    fn test_manual_compaction_l0_to_l1() {
        let mut tree = LsmStateTree::new(10, 10);
        tree.put(b"key1".to_vec(), b"old_val".to_vec());
        tree.flush();

        tree.put(b"key1".to_vec(), b"new_val".to_vec());
        tree.put(b"key2".to_vec(), b"val2".to_vec());
        tree.flush();

        assert_eq!(tree.segment_count(), 2);
        let compacted = tree.compact_l0_to_l1();
        assert_eq!(compacted, 2);
        assert_eq!(tree.segment_count(), 1);

        assert_eq!(tree.get(b"key1"), Some(b"new_val".as_slice()));
        assert_eq!(tree.get(b"key2"), Some(b"val2".as_slice()));
        assert_eq!(tree.metrics().compactions, 1);
    }

    #[test]
    fn test_tombstone_purging_during_compaction() {
        let mut tree = LsmStateTree::new(10, 10);
        tree.put(b"temp_key".to_vec(), b"val".to_vec());
        tree.flush();

        tree.delete(b"temp_key".to_vec());
        tree.flush();

        assert_eq!(tree.metrics().tombstones_purged, 0);
        let compacted = tree.compact_l0_to_l1();
        assert_eq!(compacted, 2);
        assert_eq!(tree.metrics().tombstones_purged, 1);
        assert_eq!(tree.get(b"temp_key"), None);
        assert_eq!(tree.segment_count(), 0);
    }

    #[test]
    fn test_metrics_accuracy() {
        let mut tree = LsmStateTree::new(5, 5);
        tree.put(b"a".to_vec(), b"1".to_vec());
        tree.put(b"b".to_vec(), b"2".to_vec());
        tree.delete(b"a".to_vec());
        let _ = tree.get(b"a");
        let _ = tree.get(b"b");
        let _ = tree.get(b"c");
        tree.flush();

        let m = tree.metrics();
        assert_eq!(m.puts, 2);
        assert_eq!(m.deletes, 1);
        assert_eq!(m.gets, 3);
        assert_eq!(m.flushes, 1);
    }

    #[test]
    fn metrics_are_snapshots_and_reads_keep_counting_safely() {
        let tree = LsmStateTree::new(5, 5);
        let before = tree.metrics();
        assert_eq!(tree.get(b"missing"), None);
        assert_eq!(before.gets, 0);
        assert_eq!(tree.metrics().gets, 1);
    }
}
