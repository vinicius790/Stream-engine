//! Local Iceberg-like metadata and snapshot model.
//!
//! This module does not write interoperable Iceberg files or contact a catalog.
//! Use `connector::iceberg_rest` with the `lakehouse` feature for real tables.
//!
//! Provides deterministic in-memory models for:
//! - Merge-on-Read (MoR) with Iceberg v2 Position and Equality Delete Files.
//! - Optimistic Concurrency Control (OCC) snapshot commits with sequence tracking.
//! - Small-file bin-packing compaction planner and Copy-on-Write (CoW) commit execution.
//! - Hidden partitioning transforms (Identity, Bucket, Truncate, DayFromEpochMs).
//! - Snapshot time travel, min/max column statistics data skipping, and snapshot expiration.
//! - Orphan physical data file identification for storage garbage collection.

use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};

/// Errors originating from Iceberg sink operations and snapshot state transitions.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum IcebergSinkError {
    /// Raised when an OCC commit fails due to concurrent modifications.
    OptimisticConcurrencyConflict {
        expected_sequence: i64,
        actual_sequence: i64,
    },
    /// Data or delete file was not found in table metadata.
    FileNotFound(String),
    /// Invalid partitioning specification or transform configuration.
    InvalidPartitionSpec(String),
    /// Commit was attempted without any staged data or delete files.
    EmptyCommit,
    /// Compaction commit failed due to missing bins or conflicting state.
    CompactionConflict(String),
}

impl std::fmt::Display for IcebergSinkError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::OptimisticConcurrencyConflict {
                expected_sequence,
                actual_sequence,
            } => write!(
                f,
                "Iceberg OCC conflict: expected sequence {expected_sequence}, actual table sequence {actual_sequence}"
            ),
            Self::FileNotFound(path) => write!(f, "Iceberg file not found in manifest: {path}"),
            Self::InvalidPartitionSpec(err) => write!(f, "Invalid partition specification: {err}"),
            Self::EmptyCommit => write!(f, "Cannot commit snapshot without staged data or delete files"),
            Self::CompactionConflict(msg) => write!(f, "Iceberg compaction conflict: {msg}"),
        }
    }
}

impl std::error::Error for IcebergSinkError {}

/// Lower/upper bounds and value counts for column-level data skipping (Iceberg metrics).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ColumnStats {
    pub min_value: Option<String>,
    pub max_value: Option<String>,
    pub null_count: u64,
    pub value_count: u64,
}

impl ColumnStats {
    /// Creates a new `ColumnStats` descriptor.
    pub fn new(
        min_value: Option<impl Into<String>>,
        max_value: Option<impl Into<String>>,
        null_count: u64,
        value_count: u64,
    ) -> Self {
        Self {
            min_value: min_value.map(Into::into),
            max_value: max_value.map(Into::into),
            null_count,
            value_count,
        }
    }

    /// Evaluates if a given query range overlaps with the column bounds.
    pub fn overlaps(&self, query_min: Option<&str>, query_max: Option<&str>) -> bool {
        if let (Some(q_min), Some(f_max)) = (query_min, self.max_value.as_deref()) {
            if f_max < q_min {
                return false;
            }
        }
        if let (Some(q_max), Some(f_min)) = (query_max, self.min_value.as_deref()) {
            if f_min > q_max {
                return false;
            }
        }
        true
    }
}

/// Metadata describing a physical Parquet/ORC/AVRO data file in an Iceberg table.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DataFileSpec {
    pub file_path: String,
    pub partition_path: String,
    pub record_count: u64,
    pub file_size_in_bytes: u64,
    pub column_stats: HashMap<String, ColumnStats>,
}

impl DataFileSpec {
    /// Creates a new `DataFileSpec`.
    pub fn new(
        file_path: impl Into<String>,
        partition_path: impl Into<String>,
        record_count: u64,
        file_size_in_bytes: u64,
    ) -> Self {
        Self {
            file_path: file_path.into(),
            partition_path: partition_path.into(),
            record_count,
            file_size_in_bytes,
            column_stats: HashMap::new(),
        }
    }

    /// Adds column-level statistics for data skipping.
    pub fn with_column_stats(mut self, column: impl Into<String>, stats: ColumnStats) -> Self {
        self.column_stats.insert(column.into(), stats);
        self
    }
}

/// Iceberg v2 delete files supporting Merge-on-Read (MoR).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum DeleteFileSpec {
    /// Position delete file storing specific row positions within a target data file.
    PositionDelete {
        delete_file_path: String,
        target_data_file: String,
        row_positions: HashSet<i64>,
        file_size_in_bytes: u64,
    },
    /// Equality delete file specifying deleted column keys across the partition/table.
    EqualityDelete {
        delete_file_path: String,
        equality_columns: Vec<String>,
        deleted_keys: HashSet<String>,
        file_size_in_bytes: u64,
    },
}

impl DeleteFileSpec {
    /// Returns the physical storage path of this delete file.
    pub fn path(&self) -> &str {
        match self {
            Self::PositionDelete {
                delete_file_path, ..
            } => delete_file_path,
            Self::EqualityDelete {
                delete_file_path, ..
            } => delete_file_path,
        }
    }

    /// Returns the size in bytes of this delete file.
    pub fn file_size_in_bytes(&self) -> u64 {
        match self {
            Self::PositionDelete {
                file_size_in_bytes, ..
            } => *file_size_in_bytes,
            Self::EqualityDelete {
                file_size_in_bytes, ..
            } => *file_size_in_bytes,
        }
    }

    /// Returns the target data file path if this is a position delete.
    pub fn target_data_file(&self) -> Option<&str> {
        match self {
            Self::PositionDelete {
                target_data_file, ..
            } => Some(target_data_file),
            Self::EqualityDelete { .. } => None,
        }
    }
}

/// Hidden partitioning transforms natively supported by Iceberg specifications.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum PartitionTransform {
    /// Preserves raw value as partition directory.
    Identity,
    /// Hashes value into deterministic N buckets: `bucket(N, val)`.
    Bucket(u32),
    /// Truncates string to specified character width.
    Truncate(usize),
    /// Extracts calendar date (YYYY-MM-DD) from epoch millisecond timestamp.
    DayFromEpochMs,
}

impl PartitionTransform {
    /// Applies the transformation to an input string value.
    pub fn apply(&self, raw_value: &str) -> String {
        match self {
            Self::Identity => raw_value.to_string(),
            Self::Bucket(num_buckets) => {
                let bucket = hash_string_bucket(raw_value, *num_buckets);
                bucket.to_string()
            }
            Self::Truncate(width) => {
                if raw_value.len() <= *width {
                    raw_value.to_string()
                } else {
                    raw_value[..*width].to_string()
                }
            }
            Self::DayFromEpochMs => {
                let ms: i64 = raw_value.parse().unwrap_or(0);
                let days = ms / 86_400_000;
                epoch_days_to_date(days)
            }
        }
    }
}

/// Defines a partition field binding a source column to a transform.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct PartitionField {
    pub source_column: String,
    pub transform: PartitionTransform,
}

impl PartitionField {
    pub fn new(source_column: impl Into<String>, transform: PartitionTransform) -> Self {
        Self {
            source_column: source_column.into(),
            transform,
        }
    }
}

/// Partition specification managing table-level partitioning rules.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Default)]
pub struct PartitionSpec {
    pub fields: Vec<PartitionField>,
}

impl PartitionSpec {
    pub fn new(fields: Vec<PartitionField>) -> Self {
        Self { fields }
    }

    pub fn add_field(&mut self, field: PartitionField) {
        self.fields.push(field);
    }

    /// Evaluates row values to generate the Iceberg partition path string (e.g. `region=us/dt=2024-03-01`).
    pub fn compute_partition_path(&self, row_values: &HashMap<String, String>) -> String {
        if self.fields.is_empty() {
            return "unpartitioned".to_string();
        }

        let mut segments = Vec::with_capacity(self.fields.len());
        for field in &self.fields {
            let val = row_values
                .get(&field.source_column)
                .map(|s| s.as_str())
                .unwrap_or("null");
            let transformed = field.transform.apply(val);

            let segment = match field.transform {
                PartitionTransform::Identity => format!("{}={}", field.source_column, transformed),
                PartitionTransform::Bucket(b) => {
                    format!("{}_bucket_{}={}", field.source_column, b, transformed)
                }
                PartitionTransform::Truncate(w) => {
                    format!("{}_trunc_{}={}", field.source_column, w, transformed)
                }
                PartitionTransform::DayFromEpochMs => {
                    format!("{}_date={}", field.source_column, transformed)
                }
            };
            segments.push(segment);
        }
        segments.join("/")
    }
}

/// Bin representing small data files and corresponding deletes grouped for compaction.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CompactionBin {
    pub partition_path: String,
    pub input_data_files: Vec<DataFileSpec>,
    pub input_position_deletes: Vec<DeleteFileSpec>,
    pub total_input_size_bytes: u64,
    pub estimated_output_records: u64,
}

/// Plan containing bin-packed compaction tasks.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Default)]
pub struct CompactionPlan {
    pub bins: Vec<CompactionBin>,
}

/// Represents an immutable point-in-time snapshot of the Iceberg table.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TableSnapshot {
    pub snapshot_id: i64,
    pub parent_snapshot_id: Option<i64>,
    pub sequence_number: i64,
    pub timestamp_ms: i64,
    pub data_files: Vec<DataFileSpec>,
    pub delete_files: Vec<DeleteFileSpec>,
    pub summary: HashMap<String, String>,
}

impl TableSnapshot {
    /// Computes total live records across all active data files in this snapshot.
    pub fn total_records(&self) -> u64 {
        self.data_files.iter().map(|f| f.record_count).sum()
    }

    /// Computes total bytes across all data files in this snapshot.
    pub fn total_bytes(&self) -> u64 {
        self.data_files.iter().map(|f| f.file_size_in_bytes).sum()
    }

    /// Total number of active data files.
    pub fn total_data_files(&self) -> usize {
        self.data_files.len()
    }

    /// Total number of active delete files.
    pub fn total_delete_files(&self) -> usize {
        self.delete_files.len()
    }

    /// Looks up a specific data file by path.
    pub fn find_data_file(&self, path: &str) -> Option<&DataFileSpec> {
        self.data_files.iter().find(|f| f.file_path == path)
    }
}

/// In-memory Iceberg-like state model with staging, OCC, and snapshot helpers.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IcebergTableSink {
    table_name: String,
    table_location: String,
    partition_spec: PartitionSpec,
    current_snapshot_id: Option<i64>,
    current_sequence_number: i64,
    snapshots: Vec<TableSnapshot>,
    staged_data_files: Vec<DataFileSpec>,
    staged_delete_files: Vec<DeleteFileSpec>,
    next_snapshot_id: i64,
}

impl IcebergTableSink {
    /// Initializes an Iceberg table sink targeting a storage location.
    pub fn new(table_location: impl Into<String>) -> Self {
        let loc = table_location.into();
        let name = loc
            .rsplit('/')
            .find(|s| !s.is_empty())
            .unwrap_or("iceberg_table")
            .to_string();

        Self {
            table_name: name,
            table_location: loc,
            partition_spec: PartitionSpec::default(),
            current_snapshot_id: None,
            current_sequence_number: 0,
            snapshots: Vec::new(),
            staged_data_files: Vec::new(),
            staged_delete_files: Vec::new(),
            next_snapshot_id: 1,
        }
    }

    /// Configures the hidden partitioning specification.
    pub fn with_partition_spec(mut self, partition_spec: PartitionSpec) -> Self {
        self.partition_spec = partition_spec;
        self
    }

    pub fn table_location(&self) -> &str {
        &self.table_location
    }

    pub fn table_name(&self) -> &str {
        &self.table_name
    }

    pub fn partition_spec(&self) -> &PartitionSpec {
        &self.partition_spec
    }

    pub fn partition_spec_mut(&mut self) -> &mut PartitionSpec {
        &mut self.partition_spec
    }

    pub fn current_sequence_number(&self) -> i64 {
        self.current_sequence_number
    }

    pub fn current_snapshot(&self) -> Option<&TableSnapshot> {
        self.snapshots.last()
    }

    pub fn snapshots(&self) -> &[TableSnapshot] {
        &self.snapshots
    }

    pub fn staged_data_files(&self) -> &[DataFileSpec] {
        &self.staged_data_files
    }

    pub fn staged_delete_files(&self) -> &[DeleteFileSpec] {
        &self.staged_delete_files
    }

    /// Stages a written Parquet data file into the pending commit buffer.
    pub fn stage_data_file(&mut self, file: DataFileSpec) {
        self.staged_data_files.push(file);
    }

    /// Stages an Iceberg v2 Position or Equality delete file into the pending commit buffer.
    pub fn stage_delete_file(&mut self, delete_file: DeleteFileSpec) {
        self.staged_delete_files.push(delete_file);
    }

    /// Clears any uncommitted staged files.
    pub fn clear_staged_files(&mut self) {
        self.staged_data_files.clear();
        self.staged_delete_files.clear();
    }

    /// Commits staged data and delete files with Optimistic Concurrency Control (OCC).
    ///
    /// If `expected_sequence_number` is `Some(seq)` and the table sequence has advanced,
    /// an `OptimisticConcurrencyConflict` error is returned.
    pub fn commit_snapshot(
        &mut self,
        expected_sequence_number: Option<i64>,
    ) -> Result<TableSnapshot, IcebergSinkError> {
        let now_ms = match self.snapshots.last() {
            Some(last) => last.timestamp_ms + 100,
            None => 1_700_000_000_000,
        };
        self.commit_snapshot_at(expected_sequence_number, now_ms)
    }

    /// Commits a snapshot with an explicit timestamp for deterministic time travel testing.
    pub fn commit_snapshot_at(
        &mut self,
        expected_sequence_number: Option<i64>,
        timestamp_ms: i64,
    ) -> Result<TableSnapshot, IcebergSinkError> {
        if self.staged_data_files.is_empty() && self.staged_delete_files.is_empty() {
            return Err(IcebergSinkError::EmptyCommit);
        }

        if let Some(expected_seq) = expected_sequence_number {
            if self.current_sequence_number != expected_seq {
                return Err(IcebergSinkError::OptimisticConcurrencyConflict {
                    expected_sequence: expected_seq,
                    actual_sequence: self.current_sequence_number,
                });
            }
        }

        self.current_sequence_number += 1;
        let snapshot_id = self.next_snapshot_id;
        self.next_snapshot_id += 1;

        let parent_snapshot_id = self.current_snapshot_id;

        // Inherit active data files from current snapshot and append newly staged ones
        let mut data_files = match self.current_snapshot() {
            Some(s) => s.data_files.clone(),
            None => Vec::new(),
        };
        data_files.append(&mut self.staged_data_files);

        // Inherit active delete files and append newly staged ones
        let mut delete_files = match self.current_snapshot() {
            Some(s) => s.delete_files.clone(),
            None => Vec::new(),
        };
        delete_files.append(&mut self.staged_delete_files);

        let mut summary = HashMap::new();
        summary.insert("operation".to_string(), "append".to_string());
        summary.insert("total_data_files".to_string(), data_files.len().to_string());
        summary.insert(
            "total_delete_files".to_string(),
            delete_files.len().to_string(),
        );

        let snapshot = TableSnapshot {
            snapshot_id,
            parent_snapshot_id,
            sequence_number: self.current_sequence_number,
            timestamp_ms,
            data_files,
            delete_files,
            summary,
        };

        self.current_snapshot_id = Some(snapshot_id);
        self.snapshots.push(snapshot.clone());

        Ok(snapshot)
    }

    /// Looks up historical snapshot state at or immediately before `timestamp_ms` (Time Travel).
    pub fn time_travel_at(&self, timestamp_ms: i64) -> Option<&TableSnapshot> {
        self.snapshots
            .iter()
            .rev()
            .find(|s| s.timestamp_ms <= timestamp_ms)
    }

    /// Looks up historical snapshot state by explicit snapshot ID.
    pub fn time_travel_by_id(&self, snapshot_id: i64) -> Option<&TableSnapshot> {
        self.snapshots.iter().find(|s| s.snapshot_id == snapshot_id)
    }

    /// Prunes data files using min/max column statistics for partition and range queries.
    pub fn prune_files_by_range(
        &self,
        column_name: &str,
        query_min: Option<&str>,
        query_max: Option<&str>,
    ) -> Vec<&DataFileSpec> {
        let current = match self.current_snapshot() {
            Some(s) => s,
            None => return Vec::new(),
        };

        current
            .data_files
            .iter()
            .filter(|file| {
                if let Some(stats) = file.column_stats.get(column_name) {
                    stats.overlaps(query_min, query_max)
                } else {
                    // Conservative fallback: keep file if stats are not tracked for this column
                    true
                }
            })
            .collect()
    }

    /// Computes Merge-on-Read (MoR) effective live records for a given data file by subtracting position deletes.
    pub fn effective_live_records(&self, data_file_path: &str) -> Option<u64> {
        let current = self.current_snapshot()?;
        let target_file = current
            .data_files
            .iter()
            .find(|f| f.file_path == data_file_path)?;

        let mut deleted_positions: HashSet<i64> = HashSet::new();

        for delete_file in &current.delete_files {
            if let DeleteFileSpec::PositionDelete {
                target_data_file,
                row_positions,
                ..
            } = delete_file
            {
                if target_data_file == data_file_path {
                    deleted_positions.extend(row_positions);
                }
            }
        }

        Some(
            target_file
                .record_count
                .saturating_sub(deleted_positions.len() as u64),
        )
    }

    /// Computes the hidden partition directory path for a row using configured transforms.
    pub fn compute_partition_path(&self, row_values: &HashMap<String, String>) -> String {
        self.partition_spec.compute_partition_path(row_values)
    }

    /// Plans a bin-packing compaction job grouping small files smaller than `min_file_size_bytes`
    /// up to `target_file_size_bytes` within identical partitions.
    pub fn plan_bin_pack_compaction(
        &self,
        target_file_size_bytes: u64,
        min_file_size_bytes: u64,
    ) -> CompactionPlan {
        let current = match self.current_snapshot() {
            Some(s) => s,
            None => return CompactionPlan::default(),
        };

        let mut files_by_partition: HashMap<String, Vec<&DataFileSpec>> = HashMap::new();
        for file in &current.data_files {
            if file.file_size_in_bytes <= min_file_size_bytes {
                files_by_partition
                    .entry(file.partition_path.clone())
                    .or_default()
                    .push(file);
            }
        }

        let mut bins = Vec::new();

        for (partition_path, files) in files_by_partition {
            if files.len() < 2 {
                continue;
            }

            let mut current_bin_files: Vec<DataFileSpec> = Vec::new();
            let mut current_bin_size: u64 = 0;

            for file in files {
                if !current_bin_files.is_empty()
                    && (current_bin_size + file.file_size_in_bytes > target_file_size_bytes)
                {
                    if current_bin_files.len() >= 2 {
                        let mut bin_deletes = Vec::new();
                        let mut total_records: u64 = 0;
                        for f in &current_bin_files {
                            total_records += f.record_count;
                            for del in &current.delete_files {
                                if let DeleteFileSpec::PositionDelete {
                                    target_data_file, ..
                                } = del
                                {
                                    if target_data_file == &f.file_path {
                                        bin_deletes.push(del.clone());
                                    }
                                }
                            }
                        }
                        bins.push(CompactionBin {
                            partition_path: partition_path.clone(),
                            input_data_files: current_bin_files,
                            input_position_deletes: bin_deletes,
                            total_input_size_bytes: current_bin_size,
                            estimated_output_records: total_records,
                        });
                    }
                    current_bin_files = Vec::new();
                    current_bin_size = 0;
                }

                current_bin_size += file.file_size_in_bytes;
                current_bin_files.push(file.clone());
            }

            if current_bin_files.len() >= 2 {
                let mut bin_deletes = Vec::new();
                let mut total_records: u64 = 0;
                for f in &current_bin_files {
                    total_records += f.record_count;
                    for del in &current.delete_files {
                        if let DeleteFileSpec::PositionDelete {
                            target_data_file, ..
                        } = del
                        {
                            if target_data_file == &f.file_path {
                                bin_deletes.push(del.clone());
                            }
                        }
                    }
                }
                bins.push(CompactionBin {
                    partition_path: partition_path.clone(),
                    input_data_files: current_bin_files,
                    input_position_deletes: bin_deletes,
                    total_input_size_bytes: current_bin_size,
                    estimated_output_records: total_records,
                });
            }
        }

        CompactionPlan { bins }
    }

    /// Commits compacted data files, removing replaced small files and folding associated position deletes.
    pub fn execute_compaction_commit(
        &mut self,
        plan: &CompactionPlan,
        compacted_files: Vec<DataFileSpec>,
    ) -> Result<TableSnapshot, IcebergSinkError> {
        if plan.bins.is_empty() {
            return Err(IcebergSinkError::CompactionConflict(
                "Compaction plan contains no bins".to_string(),
            ));
        }

        let current = self
            .current_snapshot()
            .ok_or_else(|| {
                IcebergSinkError::CompactionConflict(
                    "Cannot compact empty table without existing snapshot".to_string(),
                )
            })?
            .clone();

        let mut compacted_input_paths: HashSet<String> = HashSet::new();
        let mut resolved_delete_paths: HashSet<String> = HashSet::new();

        for bin in &plan.bins {
            for file in &bin.input_data_files {
                compacted_input_paths.insert(file.file_path.clone());
            }
            for del in &bin.input_position_deletes {
                resolved_delete_paths.insert(del.path().to_string());
            }
        }

        // Retain uncompacted data files + add newly compacted files
        let mut new_data_files: Vec<DataFileSpec> = current
            .data_files
            .iter()
            .filter(|f| !compacted_input_paths.contains(&f.file_path))
            .cloned()
            .collect();
        new_data_files.extend(compacted_files);

        // Retain delete files not folded during this compaction
        let new_delete_files: Vec<DeleteFileSpec> = current
            .delete_files
            .iter()
            .filter(|d| !resolved_delete_paths.contains(d.path()))
            .cloned()
            .collect();

        self.current_sequence_number += 1;
        let new_snapshot_id = self.next_snapshot_id;
        self.next_snapshot_id += 1;

        let mut summary = HashMap::new();
        summary.insert("operation".to_string(), "replace".to_string());
        summary.insert(
            "compacted_input_files".to_string(),
            compacted_input_paths.len().to_string(),
        );
        summary.insert(
            "added_compacted_files".to_string(),
            new_data_files.len().to_string(),
        );

        let snapshot = TableSnapshot {
            snapshot_id: new_snapshot_id,
            parent_snapshot_id: self.current_snapshot_id,
            sequence_number: self.current_sequence_number,
            timestamp_ms: current.timestamp_ms + 50,
            data_files: new_data_files,
            delete_files: new_delete_files,
            summary,
        };

        self.current_snapshot_id = Some(new_snapshot_id);
        self.snapshots.push(snapshot.clone());
        Ok(snapshot)
    }

    /// Expire snapshots older than `older_than_ms`, always keeping the active current snapshot.
    /// Returns the number of purged snapshots.
    pub fn expire_snapshots_older_than(&mut self, older_than_ms: i64) -> usize {
        if self.snapshots.len() <= 1 {
            return 0;
        }

        let current_id = self.current_snapshot_id;
        let initial_count = self.snapshots.len();

        self.snapshots
            .retain(|s| Some(s.snapshot_id) == current_id || s.timestamp_ms >= older_than_ms);

        initial_count - self.snapshots.len()
    }

    /// Identifies physical storage files that are no longer referenced by any active snapshot.
    pub fn orphan_data_files(&self, all_physical_files: &[String]) -> Vec<String> {
        let mut referenced_files: HashSet<&str> = HashSet::new();

        for snapshot in &self.snapshots {
            for data_file in &snapshot.data_files {
                referenced_files.insert(&data_file.file_path);
            }
            for delete_file in &snapshot.delete_files {
                referenced_files.insert(delete_file.path());
            }
        }

        all_physical_files
            .iter()
            .filter(|path| !referenced_files.contains(path.as_str()))
            .cloned()
            .collect()
    }
}

/// Standalone helper to compute partition paths from fields and row values.
pub fn compute_partition_path(
    fields: &[PartitionField],
    row_values: &HashMap<String, String>,
) -> String {
    let spec = PartitionSpec::new(fields.to_vec());
    spec.compute_partition_path(row_values)
}

/// Fast FNV-1a hash mod bucket algorithm for Iceberg bucket partitioning.
fn hash_string_bucket(val: &str, num_buckets: u32) -> u32 {
    if num_buckets <= 1 {
        return 0;
    }
    let mut hash: u32 = 2166136261;
    for b in val.as_bytes() {
        hash ^= *b as u32;
        hash = hash.wrapping_mul(16777619);
    }
    hash % num_buckets
}

/// Converts epoch days into standard ISO 8601 YYYY-MM-DD date representation.
fn epoch_days_to_date(days: i64) -> String {
    let z = days + 719468;
    let era = (if z >= 0 { z } else { z - 146096 }) / 146097;
    let doe = (z - era * 146097) as u32;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365;
    let y = (yoe as i64) + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = if m <= 2 { y + 1 } else { y };
    format!("{:04}-{:02}-{:02}", y, m, d)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_basic_sink_creation_and_empty_state() {
        let sink = IcebergTableSink::new("s3://lakehouse/warehouse/db/events");
        assert_eq!(sink.table_name(), "events");
        assert_eq!(sink.current_snapshot(), None);
        assert_eq!(sink.current_sequence_number(), 0);
        assert!(sink.staged_data_files().is_empty());
        assert!(sink.staged_delete_files().is_empty());
    }

    #[test]
    fn test_stage_and_commit_data_files_occ() {
        let mut sink = IcebergTableSink::new("s3://lakehouse/warehouse/db/events");
        let file1 = DataFileSpec::new(
            "s3://bucket/part-0.parquet",
            "date=2024-01-01",
            1000,
            1024 * 1024,
        );
        sink.stage_data_file(file1);

        let snapshot = sink
            .commit_snapshot(Some(0))
            .expect("Commit with sequence 0 succeeds");
        assert_eq!(snapshot.sequence_number, 1);
        assert_eq!(snapshot.snapshot_id, 1);
        assert_eq!(snapshot.total_records(), 1000);
        assert_eq!(sink.current_sequence_number(), 1);
    }

    #[test]
    fn test_occ_concurrent_commit_conflict() {
        let mut sink = IcebergTableSink::new("s3://lakehouse/warehouse/db/events");
        sink.stage_data_file(DataFileSpec::new("f1.parquet", "p1", 500, 1024));
        sink.commit_snapshot(None).expect("Initial commit succeeds");

        // Concurrent committer advanced sequence to 1; committer expecting 0 must fail
        sink.stage_data_file(DataFileSpec::new("f2.parquet", "p1", 500, 1024));
        let err = sink
            .commit_snapshot(Some(0))
            .expect_err("Must fail OCC conflict");

        match err {
            IcebergSinkError::OptimisticConcurrencyConflict {
                expected_sequence,
                actual_sequence,
            } => {
                assert_eq!(expected_sequence, 0);
                assert_eq!(actual_sequence, 1);
            }
            other => panic!("Unexpected error variant: {other:?}"),
        }
    }

    #[test]
    fn test_time_travel_snapshot_lookup() {
        let mut sink = IcebergTableSink::new("s3://lakehouse/warehouse/db/events");

        sink.stage_data_file(DataFileSpec::new("f1.parquet", "p", 100, 500));
        sink.commit_snapshot_at(None, 1000).unwrap();

        sink.stage_data_file(DataFileSpec::new("f2.parquet", "p", 200, 700));
        sink.commit_snapshot_at(None, 2000).unwrap();

        sink.stage_data_file(DataFileSpec::new("f3.parquet", "p", 300, 900));
        sink.commit_snapshot_at(None, 3000).unwrap();

        assert!(sink.time_travel_at(500).is_none());
        assert_eq!(sink.time_travel_at(1000).unwrap().snapshot_id, 1);
        assert_eq!(sink.time_travel_at(1500).unwrap().snapshot_id, 1);
        assert_eq!(sink.time_travel_at(2500).unwrap().snapshot_id, 2);
        assert_eq!(sink.time_travel_at(4000).unwrap().snapshot_id, 3);
        assert_eq!(sink.time_travel_by_id(2).unwrap().total_records(), 300);
    }

    #[test]
    fn test_min_max_data_skipping_prune() {
        let mut sink = IcebergTableSink::new("s3://lakehouse/warehouse/db/events");

        let f1 = DataFileSpec::new("f1.parquet", "p", 100, 1000)
            .with_column_stats("id", ColumnStats::new(Some("010"), Some("020"), 0, 100));
        let f2 = DataFileSpec::new("f2.parquet", "p", 100, 1000)
            .with_column_stats("id", ColumnStats::new(Some("025"), Some("035"), 0, 100));
        let f3 = DataFileSpec::new("f3.parquet", "p", 100, 1000)
            .with_column_stats("id", ColumnStats::new(Some("040"), Some("050"), 0, 100));

        sink.stage_data_file(f1);
        sink.stage_data_file(f2);
        sink.stage_data_file(f3);
        sink.commit_snapshot(None).unwrap();

        let hit1 = sink.prune_files_by_range("id", Some("015"), Some("018"));
        assert_eq!(hit1.len(), 1);
        assert_eq!(hit1[0].file_path, "f1.parquet");

        let hit2 = sink.prune_files_by_range("id", Some("030"), Some("045"));
        assert_eq!(hit2.len(), 2);
        assert_eq!(hit2[0].file_path, "f2.parquet");
        assert_eq!(hit2[1].file_path, "f3.parquet");

        let hit_miss = sink.prune_files_by_range("id", Some("060"), Some("070"));
        assert!(hit_miss.is_empty());
    }

    #[test]
    fn test_position_delete_files_v2_mor() {
        let mut sink = IcebergTableSink::new("s3://lakehouse/warehouse/db/events");
        sink.stage_data_file(DataFileSpec::new("data_1.parquet", "p", 100, 2048));
        sink.commit_snapshot(None).unwrap();

        let mut positions = HashSet::new();
        positions.insert(10);
        positions.insert(25);
        positions.insert(80);

        let pos_del = DeleteFileSpec::PositionDelete {
            delete_file_path: "del_1.parquet".to_string(),
            target_data_file: "data_1.parquet".to_string(),
            row_positions: positions,
            file_size_in_bytes: 512,
        };

        sink.stage_delete_file(pos_del);
        let snap = sink.commit_snapshot(None).unwrap();

        assert_eq!(snap.total_delete_files(), 1);
        let live = sink.effective_live_records("data_1.parquet").unwrap();
        assert_eq!(live, 97);
    }

    #[test]
    fn test_equality_delete_files_v2_mor() {
        let mut sink = IcebergTableSink::new("s3://lakehouse/warehouse/db/events");
        sink.stage_data_file(DataFileSpec::new("data_1.parquet", "p", 50, 1024));

        let mut keys = HashSet::new();
        keys.insert("tenant_a".to_string());
        keys.insert("tenant_b".to_string());

        let eq_del = DeleteFileSpec::EqualityDelete {
            delete_file_path: "eq_1.parquet".to_string(),
            equality_columns: vec!["tenant_id".to_string()],
            deleted_keys: keys,
            file_size_in_bytes: 256,
        };

        sink.stage_delete_file(eq_del);
        let snap = sink.commit_snapshot(None).unwrap();

        assert_eq!(snap.total_delete_files(), 1);
        assert_eq!(snap.delete_files[0].path(), "eq_1.parquet");
    }

    #[test]
    fn test_effective_live_records_calculation() {
        let mut sink = IcebergTableSink::new("s3://lakehouse/warehouse/db/events");
        sink.stage_data_file(DataFileSpec::new("target.parquet", "p", 1000, 4096));
        sink.commit_snapshot(None).unwrap();

        let mut pos1 = HashSet::new();
        pos1.insert(5);
        pos1.insert(10);

        let mut pos2 = HashSet::new();
        pos2.insert(10); // Overlapping duplicate position
        pos2.insert(20);

        sink.stage_delete_file(DeleteFileSpec::PositionDelete {
            delete_file_path: "d1.parquet".to_string(),
            target_data_file: "target.parquet".to_string(),
            row_positions: pos1,
            file_size_in_bytes: 200,
        });
        sink.stage_delete_file(DeleteFileSpec::PositionDelete {
            delete_file_path: "d2.parquet".to_string(),
            target_data_file: "target.parquet".to_string(),
            row_positions: pos2,
            file_size_in_bytes: 200,
        });
        sink.commit_snapshot(None).unwrap();

        // 3 unique deleted rows (5, 10, 20) out of 1000
        let live = sink.effective_live_records("target.parquet").unwrap();
        assert_eq!(live, 997);
        assert!(sink
            .effective_live_records("non_existent.parquet")
            .is_none());
    }

    #[test]
    fn test_hidden_partition_identity_and_bucket() {
        let spec = PartitionSpec::new(vec![
            PartitionField::new("region", PartitionTransform::Identity),
            PartitionField::new("user_id", PartitionTransform::Bucket(4)),
        ]);

        let sink = IcebergTableSink::new("s3://lake").with_partition_spec(spec);

        let mut row = HashMap::new();
        row.insert("region".to_string(), "us-west-2".to_string());
        row.insert("user_id".to_string(), "usr_12345".to_string());

        let path = sink.compute_partition_path(&row);
        assert!(path.starts_with("region=us-west-2/user_id_bucket_4="));
    }

    #[test]
    fn test_hidden_partition_truncate_and_day() {
        let fields = vec![
            PartitionField::new("sku", PartitionTransform::Truncate(4)),
            PartitionField::new("event_time", PartitionTransform::DayFromEpochMs),
        ];

        let mut row = HashMap::new();
        row.insert("sku".to_string(), "ABCDEFGH".to_string());
        // 1709251200000 = 2024-03-01
        row.insert("event_time".to_string(), "1709251200000".to_string());

        let path = compute_partition_path(&fields, &row);
        assert_eq!(path, "sku_trunc_4=ABCD/event_time_date=2024-03-01");
    }

    #[test]
    fn test_small_file_bin_packing_planner() {
        let mut sink = IcebergTableSink::new("s3://lake");
        sink.stage_data_file(DataFileSpec::new(
            "f1.parquet",
            "dt=2024-01-01",
            100,
            30 * 1024,
        ));
        sink.stage_data_file(DataFileSpec::new(
            "f2.parquet",
            "dt=2024-01-01",
            100,
            40 * 1024,
        ));
        sink.stage_data_file(DataFileSpec::new(
            "f3.parquet",
            "dt=2024-01-01",
            100,
            25 * 1024,
        ));
        sink.stage_data_file(DataFileSpec::new(
            "big.parquet",
            "dt=2024-01-01",
            1000,
            500 * 1024,
        ));
        sink.commit_snapshot(None).unwrap();

        let plan = sink.plan_bin_pack_compaction(100 * 1024, 60 * 1024);
        assert_eq!(plan.bins.len(), 1);
        assert_eq!(plan.bins[0].input_data_files.len(), 3);
        assert_eq!(plan.bins[0].total_input_size_bytes, 95 * 1024);
        assert_eq!(plan.bins[0].estimated_output_records, 300);
    }

    #[test]
    fn test_compaction_commit_cow_replacement() {
        let mut sink = IcebergTableSink::new("s3://lake");
        sink.stage_data_file(DataFileSpec::new("f1.parquet", "p1", 100, 1000));
        sink.stage_data_file(DataFileSpec::new("f2.parquet", "p1", 200, 2000));
        sink.stage_data_file(DataFileSpec::new("keep.parquet", "p2", 500, 5000));
        sink.commit_snapshot(None).unwrap();

        let plan = sink.plan_bin_pack_compaction(5000, 2500);
        let compacted = vec![DataFileSpec::new("compacted_p1.parquet", "p1", 300, 3000)];

        let snap = sink
            .execute_compaction_commit(&plan, compacted)
            .expect("Compaction commit succeeds");
        assert_eq!(snap.data_files.len(), 2);
        assert!(snap.find_data_file("f1.parquet").is_none());
        assert!(snap.find_data_file("f2.parquet").is_none());
        assert!(snap.find_data_file("compacted_p1.parquet").is_some());
        assert!(snap.find_data_file("keep.parquet").is_some());
        assert_eq!(snap.total_records(), 800);
    }

    #[test]
    fn test_expire_old_snapshots_retention() {
        let mut sink = IcebergTableSink::new("s3://lake");

        sink.stage_data_file(DataFileSpec::new("f1.parquet", "p", 10, 100));
        sink.commit_snapshot_at(None, 1000).unwrap();

        sink.stage_data_file(DataFileSpec::new("f2.parquet", "p", 10, 100));
        sink.commit_snapshot_at(None, 2000).unwrap();

        sink.stage_data_file(DataFileSpec::new("f3.parquet", "p", 10, 100));
        sink.commit_snapshot_at(None, 3000).unwrap();

        sink.stage_data_file(DataFileSpec::new("f4.parquet", "p", 10, 100));
        sink.commit_snapshot_at(None, 4000).unwrap();

        assert_eq!(sink.snapshots().len(), 4);

        let purged = sink.expire_snapshots_older_than(2500);
        assert_eq!(purged, 2);
        assert_eq!(sink.snapshots().len(), 2);
        assert_eq!(sink.snapshots()[0].timestamp_ms, 3000);
        assert_eq!(sink.snapshots()[1].timestamp_ms, 4000);
        assert_eq!(sink.current_snapshot().unwrap().snapshot_id, 4);
    }

    #[test]
    fn test_orphan_data_files_detection() {
        let mut sink = IcebergTableSink::new("s3://lake");
        sink.stage_data_file(DataFileSpec::new("s3://lake/active1.parquet", "p", 10, 100));
        sink.stage_data_file(DataFileSpec::new("s3://lake/active2.parquet", "p", 20, 200));
        sink.commit_snapshot(None).unwrap();

        let physical_storage = vec![
            "s3://lake/active1.parquet".to_string(),
            "s3://lake/active2.parquet".to_string(),
            "s3://lake/orphan_old1.parquet".to_string(),
            "s3://lake/orphan_aborted2.parquet".to_string(),
        ];

        let orphans = sink.orphan_data_files(&physical_storage);
        assert_eq!(orphans.len(), 2);
        assert!(orphans.contains(&"s3://lake/orphan_old1.parquet".to_string()));
        assert!(orphans.contains(&"s3://lake/orphan_aborted2.parquet".to_string()));
    }
}
