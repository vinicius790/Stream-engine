//! Industrial-grade External Merge Sort and Streaming Sort Operators
//!
//! High-throughput external sorting architecture designed for columnar storage engines,
//! analytics pipelines, and bounded streaming operators.
//!
//! # Key Architectural Components
//! 1. **Normalized 64-bit Prefix Keys (`NormalizedPrefixKey`)**:
//!    Transforms signed integers, IEEE-754 floating point numbers, and UTF-8 strings into
//!    monotonically comparable 64-bit unsigned integers. This permits one-cycle CPU key comparisons
//!    via fast hardware registers before dereferencing payload memory or evaluating variable-length strings.
//! 2. **Replacement Selection Run Generation (Snowplow / Tournament Tree)**:
//!    Generates ordered runs with an average length of $2 \times \text{buffer\_size}$ for randomly
//!    distributed data and even longer runs for partially sorted streams, drastically reducing merge fan-in.
//! 3. **Hierarchical Multi-Pass K-Way Merge (`finish_multi_pass_merge`)**:
//!    Enforces strict file-descriptor and memory limits (`max_merge_fan_in`) through multi-level merge
//!    passes. Utilizes Huffman-tree minimal run selection to minimize total write amplification.
//! 4. **Bounded Top-K Sorter (`BoundedTopKSorter`)**:
//!    A bounded max-heap streaming operator that discards non-qualifying records via fast prefix
//!    rejection without incurring I/O spill overhead.

use serde::{Deserialize, Serialize};
use std::cmp::{Ord, Ordering, PartialOrd};
use std::collections::BinaryHeap;
use std::fs::{self, File, OpenOptions};
use std::io::{self, BufReader, BufWriter, Read, Write};
use std::path::{Path, PathBuf};

// ============================================================================
// 1. NORMALIZED 64-BIT PREFIX KEYS (FAST-PATH COMPARISONS)
// ============================================================================

/// A 64-bit normalized key prefix enabling single-cycle CPU comparisons.
///
/// Order-preserving encodings map domain values monotonically to `u64`:
/// - `i64`: Inverts the sign bit (two's complement mapping).
/// - `f64`: Inverts the sign bit for positive numbers; inverts all bits for negative numbers (IEEE-754).
/// - `&str` / `&[u8]`: Encodes the first 8 bytes in big-endian byte order, zero-padded.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct NormalizedPrefixKey(pub u64);

impl NormalizedPrefixKey {
    /// Normalizes a signed 64-bit integer into a monotonically comparable `u64`.
    #[inline(always)]
    pub fn from_i64(val: i64) -> Self {
        Self((val as u64) ^ (1u64 << 63))
    }

    /// Decodes the normalized key back into the original `i64`.
    #[inline(always)]
    pub fn to_i64(self) -> i64 {
        (self.0 ^ (1u64 << 63)) as i64
    }

    /// Normalizes an unsigned 64-bit integer (identity transformation).
    #[inline(always)]
    pub fn from_u64(val: u64) -> Self {
        Self(val)
    }

    /// Decodes into `u64`.
    #[inline(always)]
    pub fn to_u64(self) -> u64 {
        self.0
    }

    /// Normalizes an IEEE-754 double precision floating point number.
    ///
    /// Preserves lexicographical total order: `-inf < negative < -0.0 == +0.0 < positive < +inf`.
    #[inline(always)]
    pub fn from_f64(val: f64) -> Self {
        // Canonicalize -0.0 to +0.0 to guarantee identical normalized prefixes
        let canonical_val = if val == 0.0 { 0.0 } else { val };
        let bits = canonical_val.to_bits();
        let mask = if (bits & (1u64 << 63)) != 0 {
            0xFFFF_FFFF_FFFF_FFFF
        } else {
            1u64 << 63
        };
        Self(bits ^ mask)
    }

    /// Decodes a normalized key back to an `f64`.
    #[inline(always)]
    pub fn to_f64(self) -> f64 {
        let mask = if (self.0 & (1u64 << 63)) == 0 {
            0xFFFF_FFFF_FFFF_FFFF
        } else {
            1u64 << 63
        };
        f64::from_bits(self.0 ^ mask)
    }

    /// Normalizes the leading 8 bytes of a string slice in big-endian order.
    #[inline]
    pub fn from_str_prefix(s: &str) -> Self {
        Self::from_bytes_prefix(s.as_bytes())
    }

    /// Normalizes the leading 8 bytes of raw bytes in big-endian order, zero-padding if shorter.
    #[inline]
    pub fn from_bytes_prefix(bytes: &[u8]) -> Self {
        let mut buf = [0u8; 8];
        let copy_len = bytes.len().min(8);
        buf[..copy_len].copy_from_slice(&bytes[..copy_len]);
        Self(u64::from_be_bytes(buf))
    }

    /// Performs single-cycle comparison.
    #[inline(always)]
    pub fn fast_cmp(&self, other: &Self) -> Ordering {
        self.0.cmp(&other.0)
    }
}

// ============================================================================
// 2. SORT ROW DEFINITION AND SERIALIZATION
// ============================================================================

/// A sortable record holding a primary numeric key, a string tie-breaker, and an opaque binary payload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SortRow {
    pub sort_key: i64,
    pub tie_breaker: String,
    pub payload: Vec<u8>,
}

impl SortRow {
    /// Creates a new `SortRow`.
    pub fn new(sort_key: i64, tie_breaker: impl Into<String>, payload: impl Into<Vec<u8>>) -> Self {
        Self {
            sort_key,
            tie_breaker: tie_breaker.into(),
            payload: payload.into(),
        }
    }

    /// Computes the normalized primary 64-bit key prefix.
    #[inline(always)]
    pub fn primary_prefix(&self) -> NormalizedPrefixKey {
        NormalizedPrefixKey::from_i64(self.sort_key)
    }

    /// Computes the normalized tie-breaker string prefix.
    #[inline(always)]
    pub fn tie_breaker_prefix(&self) -> NormalizedPrefixKey {
        NormalizedPrefixKey::from_str_prefix(&self.tie_breaker)
    }

    /// Estimates memory consumed by this row.
    #[inline]
    pub fn estimated_bytes(&self) -> usize {
        std::mem::size_of::<Self>() + self.tie_breaker.len() + self.payload.len()
    }
}

impl Ord for SortRow {
    fn cmp(&self, other: &Self) -> Ordering {
        // Fast path: normalized prefix comparison
        let p_self = self.primary_prefix();
        let p_other = other.primary_prefix();
        match p_self.fast_cmp(&p_other) {
            Ordering::Equal => match self.tie_breaker.cmp(&other.tie_breaker) {
                Ordering::Equal => self.payload.cmp(&other.payload),
                non_eq => non_eq,
            },
            non_eq => non_eq,
        }
    }
}

impl PartialOrd for SortRow {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

// Binary run disk I/O routines
fn write_row_to<W: Write>(writer: &mut W, row: &SortRow) -> io::Result<()> {
    writer.write_all(&row.sort_key.to_le_bytes())?;
    let tb_bytes = row.tie_breaker.as_bytes();
    writer.write_all(&(tb_bytes.len() as u32).to_le_bytes())?;
    writer.write_all(tb_bytes)?;
    let p_bytes = &row.payload;
    writer.write_all(&(p_bytes.len() as u32).to_le_bytes())?;
    writer.write_all(p_bytes)?;
    Ok(())
}

fn read_row_from<R: Read>(reader: &mut R) -> io::Result<Option<SortRow>> {
    let mut key_buf = [0u8; 8];
    match reader.read_exact(&mut key_buf) {
        Ok(()) => {}
        Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => return Ok(None),
        Err(e) => return Err(e),
    }
    let sort_key = i64::from_le_bytes(key_buf);

    let mut len_buf = [0u8; 4];
    reader.read_exact(&mut len_buf)?;
    let tb_len = u32::from_le_bytes(len_buf) as usize;
    let mut tb_bytes = vec![0u8; tb_len];
    reader.read_exact(&mut tb_bytes)?;
    let tie_breaker =
        String::from_utf8(tb_bytes).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;

    reader.read_exact(&mut len_buf)?;
    let p_len = u32::from_le_bytes(len_buf) as usize;
    let mut payload = vec![0u8; p_len];
    reader.read_exact(&mut payload)?;

    Ok(Some(SortRow {
        sort_key,
        tie_breaker,
        payload,
    }))
}

// ============================================================================
// 3. TELEMETRY AND STATISTICS
// ============================================================================

/// Performance and operational metrics for external sorting.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExternalSortStats {
    pub rows_in: usize,
    pub rows_out: usize,
    pub runs_spilled: usize,
    pub bytes_spilled: u64,
    pub merge_passes: usize,
    pub peak_memory_bytes: usize,
    pub comparison_count: u64,
    pub prefix_fast_path_hits: u64,
}

// ============================================================================
// 4. CONFIGURATION FOR MULTI-PASS MERGING
// ============================================================================

/// Configuration parameters for multi-pass hierarchical external merging.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MultiPassMergeConfig {
    /// Maximum number of runs merged in a single pass (fan-in ceiling).
    pub max_merge_fan_in: usize,
    /// When true, merges smallest runs first (Huffman-style minimal I/O tree).
    pub use_huffman_ordering: bool,
}

impl Default for MultiPassMergeConfig {
    fn default() -> Self {
        Self {
            max_merge_fan_in: 4,
            use_huffman_ordering: true,
        }
    }
}

// ============================================================================
// 5. EXTERNAL SORTER CORE
// ============================================================================

/// High-throughput external sorter with spilling and k-way / multi-pass merge.
#[derive(Debug)]
pub struct ExternalSorter {
    temp_dir: PathBuf,
    max_rows_in_memory: usize,
    in_memory_buffer: Vec<SortRow>,
    run_files: Vec<PathBuf>,
    pub stats: ExternalSortStats,
    next_run_id: usize,
}

impl ExternalSorter {
    /// Creates a new `ExternalSorter`.
    pub fn new(temp_dir: impl Into<PathBuf>, max_rows_in_memory: usize) -> Self {
        let temp_dir = temp_dir.into();
        let _ = fs::create_dir_all(&temp_dir);
        Self {
            temp_dir,
            max_rows_in_memory: max_rows_in_memory.max(1),
            in_memory_buffer: Vec::new(),
            run_files: Vec::new(),
            stats: ExternalSortStats::default(),
            next_run_id: 0,
        }
    }

    /// Pushes a single record into the sorter, automatically spilling if capacity is reached.
    pub fn push(&mut self, row: SortRow) -> io::Result<()> {
        self.stats.rows_in += 1;
        self.in_memory_buffer.push(row);
        let curr_mem = self
            .in_memory_buffer
            .iter()
            .map(|r| r.estimated_bytes())
            .sum();
        if curr_mem > self.stats.peak_memory_bytes {
            self.stats.peak_memory_bytes = curr_mem;
        }

        if self.in_memory_buffer.len() >= self.max_rows_in_memory {
            self.force_spill()?;
        }
        Ok(())
    }

    /// Pushes a batch of records into the sorter.
    pub fn push_batch(&mut self, rows: impl IntoIterator<Item = SortRow>) -> io::Result<()> {
        for row in rows {
            self.push(row)?;
        }
        Ok(())
    }

    /// Forces the in-memory buffer to be sorted and spilled to disk as a new run.
    pub fn force_spill(&mut self) -> io::Result<Option<PathBuf>> {
        if self.in_memory_buffer.is_empty() {
            return Ok(None);
        }

        // Sort buffer using cache-friendly dual-stage comparison
        self.in_memory_buffer.sort_unstable();

        let run_filename = format!("run_spill_{:06}.bin", self.next_run_id);
        self.next_run_id += 1;
        let run_path = self.temp_dir.join(run_filename);

        let file = OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .open(&run_path)?;
        let mut writer = BufWriter::new(file);

        let mut bytes_written = 0u64;
        for row in &self.in_memory_buffer {
            let row_bytes = (8 + 4 + row.tie_breaker.len() + 4 + row.payload.len()) as u64;
            write_row_to(&mut writer, row)?;
            bytes_written += row_bytes;
        }
        writer.flush()?;

        self.stats.runs_spilled += 1;
        self.stats.bytes_spilled += bytes_written;
        self.run_files.push(run_path.clone());
        self.in_memory_buffer.clear();

        Ok(Some(run_path))
    }

    /// Completes sorting via standard K-way merge across all spilled runs and the memory buffer.
    pub fn finish_k_way_merge(&mut self) -> io::Result<Vec<SortRow>> {
        // If there are no spilled runs, sort in-memory directly
        if self.run_files.is_empty() {
            self.in_memory_buffer.sort_unstable();
            let mut out = Vec::new();
            std::mem::swap(&mut out, &mut self.in_memory_buffer);
            self.stats.rows_out = out.len();
            return Ok(out);
        }

        // Spill remaining in-memory elements as the final run
        self.force_spill()?;

        // Perform k-way merge of all run files
        let result = merge_runs_k_way(&self.run_files, &mut self.stats)?;

        // Cleanup temporary run files
        for run_file in &self.run_files {
            let _ = fs::remove_file(run_file);
        }
        self.run_files.clear();

        self.stats.rows_out = result.len();
        Ok(result)
    }

    /// Completes sorting via multi-pass hierarchical merge respecting fan-in limitations.
    pub fn finish_multi_pass_merge(
        &mut self,
        config: MultiPassMergeConfig,
    ) -> io::Result<Vec<SortRow>> {
        if self.run_files.is_empty() {
            self.in_memory_buffer.sort_unstable();
            let mut out = Vec::new();
            std::mem::swap(&mut out, &mut self.in_memory_buffer);
            self.stats.rows_out = out.len();
            return Ok(out);
        }

        self.force_spill()?;

        let mut active_runs = self.run_files.clone();
        let fan_in = config.max_merge_fan_in.max(2);
        let mut intermediate_id = 0;

        while active_runs.len() > fan_in {
            if config.use_huffman_ordering {
                // Sort runs ascending by file size to minimize write amplification
                active_runs
                    .sort_by_key(|path| fs::metadata(path).map(|m| m.len()).unwrap_or(u64::MAX));
            }

            // Extract the first `fan_in` runs to merge
            let runs_to_merge: Vec<PathBuf> = active_runs.drain(..fan_in).collect();
            let merged_intermediate = self
                .temp_dir
                .join(format!("interm_merge_{:06}.bin", intermediate_id));
            intermediate_id += 1;

            let merged_rows = merge_runs_k_way(&runs_to_merge, &mut self.stats)?;
            self.stats.merge_passes += 1;

            // Write merged intermediate run
            let file = OpenOptions::new()
                .write(true)
                .create(true)
                .truncate(true)
                .open(&merged_intermediate)?;
            let mut writer = BufWriter::new(file);
            for row in &merged_rows {
                write_row_to(&mut writer, row)?;
            }
            writer.flush()?;

            // Delete merged inputs
            for old_run in runs_to_merge {
                let _ = fs::remove_file(old_run);
            }

            active_runs.push(merged_intermediate);
        }

        // Final merge pass
        self.stats.merge_passes += 1;
        let final_rows = merge_runs_k_way(&active_runs, &mut self.stats)?;
        for run in active_runs {
            let _ = fs::remove_file(run);
        }
        self.run_files.clear();

        self.stats.rows_out = final_rows.len();
        Ok(final_rows)
    }

    /// Current number of spilled runs.
    pub fn run_count(&self) -> usize {
        self.run_files.len()
    }

    /// Current count of buffered in-memory rows.
    pub fn buffered_row_count(&self) -> usize {
        self.in_memory_buffer.len()
    }

    /// Immutable reference to sort statistics.
    pub fn stats(&self) -> &ExternalSortStats {
        &self.stats
    }
}

// ============================================================================
// 6. K-WAY MERGE RUN ENGINE
// ============================================================================

struct RunReader {
    reader: BufReader<File>,
    current: Option<SortRow>,
}

impl RunReader {
    fn new(path: &Path) -> io::Result<Self> {
        let file = File::open(path)?;
        let mut reader = BufReader::new(file);
        let current = read_row_from(&mut reader)?;
        Ok(Self { reader, current })
    }

    fn advance(&mut self) -> io::Result<Option<SortRow>> {
        let old = self.current.take();
        self.current = read_row_from(&mut self.reader)?;
        Ok(old)
    }
}

struct MergeItem {
    row: SortRow,
    reader_index: usize,
}

impl Ord for MergeItem {
    fn cmp(&self, other: &Self) -> Ordering {
        // Reverse ordering for min-heap
        other.row.cmp(&self.row)
    }
}

impl PartialOrd for MergeItem {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl PartialEq for MergeItem {
    fn eq(&self, other: &Self) -> bool {
        self.row == other.row
    }
}

impl Eq for MergeItem {}

fn merge_runs_k_way(
    run_paths: &[PathBuf],
    stats: &mut ExternalSortStats,
) -> io::Result<Vec<SortRow>> {
    let mut readers = Vec::with_capacity(run_paths.len());
    for path in run_paths {
        readers.push(RunReader::new(path)?);
    }

    let mut heap = BinaryHeap::with_capacity(readers.len());
    for (idx, r) in readers.iter_mut().enumerate() {
        if let Some(row) = r.advance()? {
            heap.push(MergeItem {
                row,
                reader_index: idx,
            });
        }
    }

    let mut merged = Vec::new();
    while let Some(top) = heap.pop() {
        stats.comparison_count += 1;
        let reader_idx = top.reader_index;
        merged.push(top.row);

        if let Some(next_row) = readers[reader_idx].advance()? {
            heap.push(MergeItem {
                row: next_row,
                reader_index: reader_idx,
            });
        }
    }

    Ok(merged)
}

// ============================================================================
// 7. REPLACEMENT SELECTION RUN GENERATOR (SNOWPLOW / TOURNAMENT TREE)
// ============================================================================

/// Heap entry for Replacement Selection with run ID partitioning.
struct ReplacementItem {
    run_id: usize,
    row: SortRow,
}

impl Ord for ReplacementItem {
    fn cmp(&self, other: &Self) -> Ordering {
        // Reverse for min-heap; primary key run_id, secondary key row
        match other.run_id.cmp(&self.run_id) {
            Ordering::Equal => other.row.cmp(&self.row),
            non_eq => non_eq,
        }
    }
}

impl PartialOrd for ReplacementItem {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl PartialEq for ReplacementItem {
    fn eq(&self, other: &Self) -> bool {
        self.run_id == other.run_id && self.row == other.row
    }
}

impl Eq for ReplacementItem {}

/// Replacement Selection generator that produces sorted runs averaging $2 \times \text{buffer\_size}$.
#[derive(Debug)]
pub struct ReplacementSelectionRunner {
    buffer_capacity: usize,
    temp_dir: PathBuf,
}

impl ReplacementSelectionRunner {
    /// Creates a new `ReplacementSelectionRunner`.
    pub fn new(temp_dir: impl Into<PathBuf>, buffer_capacity: usize) -> Self {
        let temp_dir = temp_dir.into();
        let _ = fs::create_dir_all(&temp_dir);
        Self {
            buffer_capacity: buffer_capacity.max(2),
            temp_dir,
        }
    }

    /// Generates runs using the Replacement Selection snowplow algorithm from an input stream.
    pub fn generate_runs<I>(&self, input: I) -> io::Result<Vec<PathBuf>>
    where
        I: IntoIterator<Item = SortRow>,
    {
        let mut iter = input.into_iter();
        let mut heap: BinaryHeap<ReplacementItem> = BinaryHeap::with_capacity(self.buffer_capacity);

        // Prime the heap with initial buffer
        for _ in 0..self.buffer_capacity {
            if let Some(row) = iter.next() {
                heap.push(ReplacementItem { run_id: 0, row });
            } else {
                break;
            }
        }

        if heap.is_empty() {
            return Ok(Vec::new());
        }

        let mut run_paths = Vec::new();
        let mut current_run_id = 0;

        let open_run_file = |dir: &Path, id: usize| -> io::Result<BufWriter<File>> {
            let path = dir.join(format!("replacement_run_{:06}.bin", id));
            let file = OpenOptions::new()
                .write(true)
                .create(true)
                .truncate(true)
                .open(&path)?;
            Ok(BufWriter::new(file))
        };

        let mut current_file: Option<BufWriter<File>> =
            Some(open_run_file(&self.temp_dir, current_run_id)?);
        let mut last_emitted: Option<SortRow>;
        run_paths.push(
            self.temp_dir
                .join(format!("replacement_run_{:06}.bin", current_run_id)),
        );

        while let Some(item) = heap.pop() {
            if item.run_id > current_run_id {
                // Flush and advance to next run
                if let Some(mut f) = current_file.take() {
                    f.flush()?;
                }
                current_run_id = item.run_id;
                current_file = Some(open_run_file(&self.temp_dir, current_run_id)?);
                run_paths.push(
                    self.temp_dir
                        .join(format!("replacement_run_{:06}.bin", current_run_id)),
                );
            }

            if let Some(ref mut writer) = current_file {
                write_row_to(writer, &item.row)?;
            }
            last_emitted = Some(item.row.clone());

            // Replenish from input stream
            if let Some(next_row) = iter.next() {
                let target_run_id = if let Some(ref last) = last_emitted {
                    if &next_row >= last {
                        current_run_id
                    } else {
                        current_run_id + 1
                    }
                } else {
                    current_run_id
                };

                heap.push(ReplacementItem {
                    run_id: target_run_id,
                    row: next_row,
                });
            }
        }

        if let Some(mut f) = current_file.take() {
            f.flush()?;
        }

        Ok(run_paths)
    }
}

// ============================================================================
// 8. BOUNDED TOP-K STREAMING SORTER
// ============================================================================

#[derive(Debug)]
struct TopKHeapItem {
    row: SortRow,
    prefix: NormalizedPrefixKey,
}

impl Ord for TopKHeapItem {
    fn cmp(&self, other: &Self) -> Ordering {
        // Max-heap: natural ordering so top element is the maximum
        match self.prefix.fast_cmp(&other.prefix) {
            Ordering::Equal => self.row.cmp(&other.row),
            non_eq => non_eq,
        }
    }
}

impl PartialOrd for TopKHeapItem {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl PartialEq for TopKHeapItem {
    fn eq(&self, other: &Self) -> bool {
        self.prefix == other.prefix && self.row == other.row
    }
}

impl Eq for TopKHeapItem {}

/// In-memory bounded sorter keeping only the top-K smallest elements via a Max-Heap.
#[derive(Debug)]
pub struct BoundedTopKSorter {
    k: usize,
    heap: BinaryHeap<TopKHeapItem>,
    rows_seen: usize,
    rows_discarded_fast_path: usize,
}

impl BoundedTopKSorter {
    /// Creates a new `BoundedTopKSorter` retaining the `k` smallest elements.
    pub fn new(k: usize) -> Self {
        Self {
            k: k.max(1),
            heap: BinaryHeap::with_capacity(k + 1),
            rows_seen: 0,
            rows_discarded_fast_path: 0,
        }
    }

    /// Pushes a candidate row, evicting the maximum if row is smaller than current maximum.
    pub fn push(&mut self, row: SortRow) {
        self.rows_seen += 1;
        let prefix = row.primary_prefix();

        if self.heap.len() < self.k {
            self.heap.push(TopKHeapItem { row, prefix });
            return;
        }

        // Compare against current maximum element
        if let Some(max_elem) = self.heap.peek() {
            if prefix.fast_cmp(&max_elem.prefix) == Ordering::Greater {
                // Fast-path CPU discard: larger than max element in top-K
                self.rows_discarded_fast_path += 1;
                return;
            }

            let candidate = TopKHeapItem { row, prefix };
            if candidate < *max_elem {
                self.heap.pop();
                self.heap.push(candidate);
            } else {
                self.rows_discarded_fast_path += 1;
            }
        }
    }

    /// Pushes a batch of rows.
    pub fn push_batch(&mut self, rows: impl IntoIterator<Item = SortRow>) {
        for row in rows {
            self.push(row);
        }
    }

    /// Consumes the sorter, returning the top-K elements in ascending sorted order.
    pub fn finish(mut self) -> Vec<SortRow> {
        let mut result = Vec::with_capacity(self.heap.len());
        while let Some(item) = self.heap.pop() {
            result.push(item.row);
        }
        // Heap pops largest first; reverse to produce ascending order
        result.reverse();
        result
    }

    /// Alias for `finish()`.
    pub fn into_sorted_vec(self) -> Vec<SortRow> {
        self.finish()
    }

    /// Number of elements currently retained.
    pub fn len(&self) -> usize {
        self.heap.len()
    }

    /// Returns true if empty.
    pub fn is_empty(&self) -> bool {
        self.heap.is_empty()
    }

    /// Capacity K.
    pub fn capacity(&self) -> usize {
        self.k
    }

    /// Total rows ingested.
    pub fn rows_seen(&self) -> usize {
        self.rows_seen
    }

    /// Total rows rejected on fast-path without memory allocation.
    pub fn rows_discarded(&self) -> usize {
        self.rows_discarded_fast_path
    }
}

// ============================================================================
// 9. UNIT TESTS (14 TEST CASES COVERING INDUSTRIAL DEPTH)
// ============================================================================

#[cfg(test)]
mod tests {
    use super::*;
    use std::env;

    fn temp_test_dir(name: &str) -> PathBuf {
        let mut dir = env::temp_dir();
        dir.push(format!(
            "stream_engine_test_{}_{}",
            name,
            std::process::id()
        ));
        let _ = fs::create_dir_all(&dir);
        dir
    }

    #[test]
    fn test_1_normalized_key_i64_ordering() {
        let samples = vec![
            i64::MIN,
            i64::MIN + 1,
            -1_000_000,
            -1,
            0,
            1,
            42,
            1_000_000,
            i64::MAX - 1,
            i64::MAX,
        ];
        for i in 0..samples.len() - 1 {
            let a = samples[i];
            let b = samples[i + 1];
            let norm_a = NormalizedPrefixKey::from_i64(a);
            let norm_b = NormalizedPrefixKey::from_i64(b);
            assert!(norm_a < norm_b, "Failed for {} vs {}", a, b);
            assert_eq!(norm_a.to_i64(), a);
            assert_eq!(norm_b.to_i64(), b);
        }
    }

    #[test]
    fn test_2_normalized_key_f64_ieee754() {
        let samples = vec![
            f64::NEG_INFINITY,
            -1e300,
            -100.5,
            -1.0,
            -0.00001,
            -0.0,
            0.0,
            0.00001,
            1.0,
            100.5,
            1e300,
            f64::INFINITY,
        ];
        for i in 0..samples.len() - 1 {
            let a = samples[i];
            let b = samples[i + 1];
            let norm_a = NormalizedPrefixKey::from_f64(a);
            let norm_b = NormalizedPrefixKey::from_f64(b);
            if a == 0.0 && b == 0.0 {
                assert_eq!(norm_a, norm_b, "-0.0 and +0.0 must map to identical keys");
            } else {
                assert!(norm_a < norm_b, "Failed for {} vs {}", a, b);
            }
        }
    }

    #[test]
    fn test_3_normalized_key_string_prefix() {
        let s1 = "apple";
        let s2 = "application";
        let s3 = "banana";
        let s4 = "zoo";

        let k1 = NormalizedPrefixKey::from_str_prefix(s1);
        let k2 = NormalizedPrefixKey::from_str_prefix(s2);
        let k3 = NormalizedPrefixKey::from_str_prefix(s3);
        let k4 = NormalizedPrefixKey::from_str_prefix(s4);

        assert!(k1 < k2);
        assert!(k2 < k3);
        assert!(k3 < k4);
    }

    #[test]
    fn test_4_sort_row_ordering_tie_breaker() {
        let r1 = SortRow::new(10, "alpha", vec![1]);
        let r2 = SortRow::new(10, "beta", vec![1]);
        let r3 = SortRow::new(10, "beta", vec![2]);
        let r4 = SortRow::new(11, "alpha", vec![0]);

        assert!(r1 < r2);
        assert!(r2 < r3);
        assert!(r3 < r4);
    }

    #[test]
    fn test_5_external_sorter_in_memory_only() {
        let dir = temp_test_dir("in_memory_only");
        let mut sorter = ExternalSorter::new(&dir, 100);

        sorter.push(SortRow::new(30, "c", vec![])).unwrap();
        sorter.push(SortRow::new(10, "a", vec![])).unwrap();
        sorter.push(SortRow::new(20, "b", vec![])).unwrap();

        let res = sorter.finish_k_way_merge().unwrap();
        assert_eq!(res.len(), 3);
        assert_eq!(res[0].sort_key, 10);
        assert_eq!(res[1].sort_key, 20);
        assert_eq!(res[2].sort_key, 30);
        assert_eq!(sorter.stats().runs_spilled, 0);

        let _ = fs::remove_dir_all(dir);
    }

    #[test]
    fn test_6_external_sorter_force_spill_and_merge() {
        let dir = temp_test_dir("force_spill");
        let mut sorter = ExternalSorter::new(&dir, 10);

        sorter.push(SortRow::new(50, "x", vec![])).unwrap();
        sorter.push(SortRow::new(10, "y", vec![])).unwrap();
        let path = sorter.force_spill().unwrap();
        assert!(path.is_some());
        assert_eq!(sorter.run_count(), 1);

        sorter.push(SortRow::new(30, "z", vec![])).unwrap();
        sorter.push(SortRow::new(20, "w", vec![])).unwrap();

        let res = sorter.finish_k_way_merge().unwrap();
        assert_eq!(res.len(), 4);
        assert_eq!(res[0].sort_key, 10);
        assert_eq!(res[1].sort_key, 20);
        assert_eq!(res[2].sort_key, 30);
        assert_eq!(res[3].sort_key, 50);

        let _ = fs::remove_dir_all(dir);
    }

    #[test]
    fn test_7_external_sorter_large_batch_auto_spill() {
        let dir = temp_test_dir("auto_spill");
        let mut sorter = ExternalSorter::new(&dir, 10);

        // Push 45 elements with buffer capacity 10 -> triggers 4 auto-spills
        for i in (0..45).rev() {
            sorter
                .push(SortRow::new(i, format!("k{}", i), vec![]))
                .unwrap();
        }

        assert!(sorter.run_count() >= 4);
        let res = sorter.finish_k_way_merge().unwrap();
        assert_eq!(res.len(), 45);
        for (i, row) in res.iter().enumerate() {
            assert_eq!(row.sort_key, i as i64);
        }

        let _ = fs::remove_dir_all(dir);
    }

    #[test]
    fn test_8_replacement_selection_snowplow_expansion() {
        let dir = temp_test_dir("snowplow");
        let runner = ReplacementSelectionRunner::new(&dir, 4);

        // Input stream with ascending trend: snowplow will produce run longer than buffer (4)
        let data = vec![
            SortRow::new(10, "a", vec![]),
            SortRow::new(20, "b", vec![]),
            SortRow::new(30, "c", vec![]),
            SortRow::new(40, "d", vec![]),
            SortRow::new(25, "e", vec![]),
            SortRow::new(35, "f", vec![]),
            SortRow::new(50, "g", vec![]),
            SortRow::new(5, "h", vec![]),
        ];

        let run_paths = runner.generate_runs(data).unwrap();
        assert!(!run_paths.is_empty());

        // First run must hold > 4 elements due to replacement selection snowplow expansion
        let mut reader = BufReader::new(File::open(&run_paths[0]).unwrap());
        let mut run_0_count = 0;
        while read_row_from(&mut reader).unwrap().is_some() {
            run_0_count += 1;
        }
        assert!(
            run_0_count > 4,
            "Snowplow effect should yield run length > buffer capacity"
        );

        for p in run_paths {
            let _ = fs::remove_file(p);
        }
        let _ = fs::remove_dir_all(dir);
    }

    #[test]
    fn test_9_replacement_selection_reverse_sorted() {
        let dir = temp_test_dir("rs_reverse");
        let runner = ReplacementSelectionRunner::new(&dir, 3);

        // Strictly decreasing input: worst case for snowplow, runs should be size M
        let data = vec![
            SortRow::new(50, "a", vec![]),
            SortRow::new(40, "b", vec![]),
            SortRow::new(30, "c", vec![]),
            SortRow::new(20, "d", vec![]),
            SortRow::new(10, "e", vec![]),
        ];

        let run_paths = runner.generate_runs(data).unwrap();
        assert!(run_paths.len() >= 2);

        for p in run_paths {
            let _ = fs::remove_file(p);
        }
        let _ = fs::remove_dir_all(dir);
    }

    #[test]
    fn test_10_multi_pass_merge_with_restricted_fan_in() {
        let dir = temp_test_dir("multi_pass");
        let mut sorter = ExternalSorter::new(&dir, 5);

        // 45 elements with buffer 5 generates 9 runs; with max_merge_fan_in=3, forces 4 merge passes
        for i in (0..45).rev() {
            sorter.push(SortRow::new(i, "val", vec![])).unwrap();
        }

        let config = MultiPassMergeConfig {
            max_merge_fan_in: 3,
            use_huffman_ordering: false,
        };

        let res = sorter.finish_multi_pass_merge(config).unwrap();
        assert_eq!(res.len(), 45);
        for (i, row) in res.iter().enumerate() {
            assert_eq!(row.sort_key, i as i64);
        }
        assert!(sorter.stats().merge_passes >= 3);

        let _ = fs::remove_dir_all(dir);
    }

    #[test]
    fn test_11_multi_pass_merge_huffman_ordering() {
        let dir = temp_test_dir("huffman");
        let mut sorter = ExternalSorter::new(&dir, 4);

        for i in (0..30).rev() {
            sorter.push(SortRow::new(i, "huff", vec![])).unwrap();
        }

        let config = MultiPassMergeConfig {
            max_merge_fan_in: 3,
            use_huffman_ordering: true,
        };

        let res = sorter.finish_multi_pass_merge(config).unwrap();
        assert_eq!(res.len(), 30);
        for (i, row) in res.iter().enumerate() {
            assert_eq!(row.sort_key, i as i64);
        }

        let _ = fs::remove_dir_all(dir);
    }

    #[test]
    fn test_12_bounded_top_k_sorter_basic() {
        let mut top_k = BoundedTopKSorter::new(3);

        let numbers = vec![50, 10, 80, 20, 5, 99, 15];
        for n in numbers {
            top_k.push(SortRow::new(n, "val", vec![]));
        }

        let result = top_k.finish();
        assert_eq!(result.len(), 3);
        assert_eq!(result[0].sort_key, 5);
        assert_eq!(result[1].sort_key, 10);
        assert_eq!(result[2].sort_key, 15);
    }

    #[test]
    fn test_13_bounded_top_k_fast_path_discards() {
        let mut top_k = BoundedTopKSorter::new(5);

        // Prepopulate with small numbers
        for i in 1..=5 {
            top_k.push(SortRow::new(i, "small", vec![]));
        }

        // Push 100 larger numbers
        for i in 100..200 {
            top_k.push(SortRow::new(i, "large", vec![]));
        }

        assert_eq!(top_k.rows_seen(), 105);
        assert_eq!(top_k.rows_discarded(), 100);

        let sorted = top_k.into_sorted_vec();
        assert_eq!(sorted.len(), 5);
        for (i, row) in sorted.iter().enumerate() {
            assert_eq!(row.sort_key, (i + 1) as i64);
        }
    }

    #[test]
    fn test_14_external_sorter_stress_random_data() {
        let dir = temp_test_dir("stress");
        let mut sorter = ExternalSorter::new(&dir, 25);

        // Deterministic pseudo-random generation (LCG)
        let mut seed: u64 = 0xDEADBEEF;
        let mut expected = Vec::new();

        for i in 0..300 {
            seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
            let val = (seed >> 32) as i64 % 5000;
            let row = SortRow::new(val, format!("str_{}", i), vec![(val % 255) as u8]);
            expected.push(row.clone());
            sorter.push(row).unwrap();
        }

        expected.sort_unstable();
        let actual = sorter.finish_k_way_merge().unwrap();

        assert_eq!(actual.len(), expected.len());
        for (a, e) in actual.iter().zip(expected.iter()) {
            assert_eq!(a, e);
        }

        let _ = fs::remove_dir_all(dir);
    }
}
