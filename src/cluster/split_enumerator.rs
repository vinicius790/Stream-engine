//! FLIP-27 Compliant Distributed Source Split Enumerator.
//!
//! Provides enterprise-grade split assignment, continuous partition discovery,
//! dynamic split splitting for straggler mitigation, byte-weighted load balancing,
//! split progress tracking, and FLIP-27 watermark alignment across heterogeneous workers.

#![allow(dead_code)]

use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet, VecDeque};

/// Represents an atomic chunk of streaming or batch input data
/// (e.g., Kafka partition segment, Iceberg data file split, Kinesis shard, or CDC binlog range).
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct SourceSplit {
    /// Unique identifier for this split across the whole cluster.
    pub split_id: String,
    /// Partition or shard index to which this split belongs.
    pub partition: u32,
    /// Inclusive start offset/record index of the split.
    pub start_offset: u64,
    /// Exclusive end offset/record index of the split.
    pub end_offset: u64,
    /// Estimated byte footprint of the split used for load balancing and capacity planning.
    pub estimated_bytes: u64,
}

impl SourceSplit {
    /// Creates a new `SourceSplit` instance.
    pub fn new(
        split_id: impl Into<String>,
        partition: u32,
        start_offset: u64,
        end_offset: u64,
        estimated_bytes: u64,
    ) -> Self {
        Self {
            split_id: split_id.into(),
            partition,
            start_offset,
            end_offset,
            estimated_bytes,
        }
    }

    /// Returns the logical element length of the split range.
    #[inline]
    pub fn length(&self) -> u64 {
        self.end_offset.saturating_sub(self.start_offset)
    }

    /// Returns whether this split represents an empty range.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.start_offset >= self.end_offset
    }
}

/// Tracks the event-time watermark progression and pause status of an individual split.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SplitWatermarkState {
    /// The split identifier.
    pub split_id: String,
    /// Latest reported event-time watermark in epoch milliseconds.
    pub current_watermark: i64,
    /// Epoch timestamp when this watermark was recorded on the enumerator.
    pub last_updated_epoch_ms: u64,
    /// Whether this split is currently paused to allow lagging splits to catch up.
    pub is_paused: bool,
}

impl SplitWatermarkState {
    /// Creates a new watermark tracking entry for a split.
    pub fn new(split_id: impl Into<String>, watermark: i64, epoch_ms: u64) -> Self {
        Self {
            split_id: split_id.into(),
            current_watermark: watermark,
            last_updated_epoch_ms: epoch_ms,
            is_paused: false,
        }
    }
}

/// Actions produced by watermark alignment evaluation according to FLIP-27 semantics.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum SplitAlignmentAction {
    /// Signals the source reader to pause consumption on the given split.
    PauseSplit(String),
    /// Signals the source reader to resume consumption on the given split.
    ResumeSplit(String),
}

impl SplitAlignmentAction {
    /// Returns the target split id for this alignment action.
    pub fn split_id(&self) -> &str {
        match self {
            Self::PauseSplit(id) | Self::ResumeSplit(id) => id,
        }
    }

    /// Returns `true` if this action pauses the split.
    pub fn is_pause(&self) -> bool {
        matches!(self, Self::PauseSplit(_))
    }

    /// Returns `true` if this action resumes the split.
    pub fn is_resume(&self) -> bool {
        matches!(self, Self::ResumeSplit(_))
    }
}

/// Dynamic discovery engine for continuously discovering partitions in scalable sources.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ContinuousSplitDiscovery {
    /// Frequency of background discovery cycles in milliseconds (0 means disabled).
    pub discovery_interval_ms: u64,
    /// Timestamp in epoch milliseconds of the last successful partition scan.
    pub last_discovery_epoch_ms: u64,
    /// Registry of all partition IDs discovered and processed so far.
    pub known_partitions: HashSet<u32>,
    /// Optional upper limit on the number of discoverable partitions.
    pub max_partitions: Option<u32>,
}

impl ContinuousSplitDiscovery {
    /// Instantiates continuous discovery with the given discovery scan interval.
    pub fn new(discovery_interval_ms: u64) -> Self {
        Self {
            discovery_interval_ms,
            last_discovery_epoch_ms: 0,
            known_partitions: HashSet::new(),
            max_partitions: None,
        }
    }

    /// Sets an optional ceiling on discovered partitions.
    pub fn with_max_partitions(mut self, max: u32) -> Self {
        self.max_partitions = Some(max);
        self
    }

    /// Checks if a discovery cycle is due based on current wall-clock epoch ms.
    pub fn should_discover(&self, now_ms: u64) -> bool {
        if self.discovery_interval_ms == 0 {
            return false;
        }
        now_ms.saturating_sub(self.last_discovery_epoch_ms) >= self.discovery_interval_ms
    }

    /// Records that a discovery scan has completed at the given epoch ms.
    pub fn record_discovery(&mut self, now_ms: u64) {
        self.last_discovery_epoch_ms = now_ms;
    }

    /// Returns `true` if the partition has already been registered.
    pub fn is_known(&self, partition: u32) -> bool {
        self.known_partitions.contains(&partition)
    }

    /// Registers a partition. Returns `true` if the partition was newly discovered.
    pub fn register_partition(&mut self, partition: u32) -> bool {
        if let Some(max) = self.max_partitions {
            if self.known_partitions.len() as u32 >= max
                && !self.known_partitions.contains(&partition)
            {
                return false;
            }
        }
        self.known_partitions.insert(partition)
    }
}

/// Detailed execution progress report for an assigned split.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SplitProgressReport {
    /// Unique identifier of the split.
    pub split_id: String,
    /// Assigned reader node identifier.
    pub reader_id: String,
    /// Current read offset reported by the reader.
    pub current_offset: u64,
    /// Total bytes ingested from this split so far.
    pub bytes_read: u64,
    /// Remaining unconsumed bytes in the split.
    pub remaining_bytes: u64,
    /// Whether the split has reached end-of-stream.
    pub is_completed: bool,
}

impl SplitProgressReport {
    /// Creates a new progress report.
    pub fn new(
        split_id: impl Into<String>,
        reader_id: impl Into<String>,
        current_offset: u64,
        bytes_read: u64,
        remaining_bytes: u64,
    ) -> Self {
        Self {
            split_id: split_id.into(),
            reader_id: reader_id.into(),
            current_offset,
            bytes_read,
            remaining_bytes,
            is_completed: remaining_bytes == 0,
        }
    }

    /// Computes percentage progress completed between 0.0 and 100.0.
    pub fn progress_percentage(&self) -> f64 {
        let total = self.bytes_read + self.remaining_bytes;
        if total == 0 {
            100.0
        } else {
            (self.bytes_read as f64 / total as f64) * 100.0
        }
    }
}

/// Assigner calculating cumulative byte pressure per worker for balanced split distribution.
#[derive(Debug, Clone, Default)]
pub struct WeightedSplitAssigner;

impl WeightedSplitAssigner {
    /// Selects the registered reader with the minimal active byte load.
    pub fn select_least_loaded_reader<'a>(
        readers: impl IntoIterator<Item = &'a String>,
        assigned_splits: &HashMap<String, Vec<SourceSplit>>,
        progress_reports: &HashMap<String, SplitProgressReport>,
    ) -> Option<String> {
        let mut min_bytes = u64::MAX;
        let mut selected: Option<String> = None;

        for reader_id in readers {
            let load = Self::compute_reader_load(reader_id, assigned_splits, progress_reports);
            if load < min_bytes {
                min_bytes = load;
                selected = Some(reader_id.clone());
            }
        }
        selected
    }

    /// Calculates total active byte load currently processing on a reader.
    pub fn compute_reader_load(
        reader_id: &str,
        assigned_splits: &HashMap<String, Vec<SourceSplit>>,
        progress_reports: &HashMap<String, SplitProgressReport>,
    ) -> u64 {
        if let Some(splits) = assigned_splits.get(reader_id) {
            splits
                .iter()
                .map(|s| {
                    if let Some(prog) = progress_reports.get(&s.split_id) {
                        prog.remaining_bytes
                    } else {
                        s.estimated_bytes
                    }
                })
                .sum()
        } else {
            0
        }
    }
}

/// Snapshot structure serializing enumerator state for checkpointing and crash recovery.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EnumeratorSnapshot {
    /// Splits awaiting assignment to readers.
    pub unassigned_splits: Vec<SourceSplit>,
    /// Splits currently assigned to active reader instances.
    pub assigned_splits: HashMap<String, Vec<SourceSplit>>,
    /// Set of split IDs that have finished processing.
    pub finished_split_ids: HashSet<String>,
    /// Active registered readers at snapshot time.
    pub registered_readers: HashSet<String>,
    /// State of split watermark alignment trackers.
    pub split_watermarks: HashMap<String, SplitWatermarkState>,
    /// Active reader progress reports.
    pub progress_reports: HashMap<String, SplitProgressReport>,
    /// State of continuous partition discovery.
    pub continuous_discovery: ContinuousSplitDiscovery,
    /// Maximum allowed watermark drift in milliseconds.
    pub max_split_drift_ms: i64,
}

impl EnumeratorSnapshot {
    /// Reference to unassigned splits.
    pub fn unassigned(&self) -> &[SourceSplit] {
        &self.unassigned_splits
    }

    /// Reference to assigned splits map.
    pub fn assigned(&self) -> &HashMap<String, Vec<SourceSplit>> {
        &self.assigned_splits
    }
}

/// Central coordinator for discovering, assigning, and aligning source splits across cluster workers.
pub struct SplitEnumerator {
    unassigned_splits: VecDeque<SourceSplit>,
    assigned_splits: HashMap<String, Vec<SourceSplit>>,
    finished_split_ids: HashSet<String>,
    registered_readers: HashSet<String>,
    split_watermarks: HashMap<String, SplitWatermarkState>,
    progress_reports: HashMap<String, SplitProgressReport>,
    continuous_discovery: ContinuousSplitDiscovery,
    max_split_drift_ms: i64,
}

impl SplitEnumerator {
    /// Creates a new empty `SplitEnumerator` instance with default alignment tolerances.
    pub fn new() -> Self {
        Self {
            unassigned_splits: VecDeque::new(),
            assigned_splits: HashMap::new(),
            finished_split_ids: HashSet::new(),
            registered_readers: HashSet::new(),
            split_watermarks: HashMap::new(),
            progress_reports: HashMap::new(),
            continuous_discovery: ContinuousSplitDiscovery::new(0),
            max_split_drift_ms: 5000,
        }
    }

    /// Registers a source reader worker ready to accept splits.
    pub fn register_reader(&mut self, reader_id: &str) {
        self.registered_readers.insert(reader_id.to_string());
        self.assigned_splits
            .entry(reader_id.to_string())
            .or_default();
    }

    /// Enqueues new source splits into the enumerator backlog.
    pub fn add_splits(&mut self, splits: Vec<SourceSplit>) {
        for split in splits {
            if !self.finished_split_ids.contains(&split.split_id) {
                self.continuous_discovery
                    .register_partition(split.partition);
                self.unassigned_splits.push_back(split);
            }
        }
    }

    /// Pulls the next available unassigned split and assigns it to the specified reader.
    pub fn request_split(&mut self, reader_id: &str) -> Option<SourceSplit> {
        if !self.registered_readers.contains(reader_id) {
            return None;
        }

        if let Some(split) = self.unassigned_splits.pop_front() {
            self.assigned_splits
                .entry(reader_id.to_string())
                .or_default()
                .push(split.clone());

            self.progress_reports.insert(
                split.split_id.clone(),
                SplitProgressReport::new(
                    split.split_id.clone(),
                    reader_id,
                    split.start_offset,
                    0,
                    split.estimated_bytes,
                ),
            );

            Some(split)
        } else {
            None
        }
    }

    /// Reclaims splits from a failed reader, adjusting offsets to prevent duplicated processing.
    pub fn handle_reader_failure(&mut self, reader_id: &str) {
        self.registered_readers.remove(reader_id);
        if let Some(assigned) = self.assigned_splits.remove(reader_id) {
            for split in assigned {
                if !self.finished_split_ids.contains(&split.split_id) {
                    let split_to_requeue =
                        if let Some(prog) = self.progress_reports.get(&split.split_id) {
                            if prog.current_offset > split.start_offset
                                && prog.current_offset < split.end_offset
                            {
                                SourceSplit::new(
                                    split.split_id.clone(),
                                    split.partition,
                                    prog.current_offset,
                                    split.end_offset,
                                    prog.remaining_bytes,
                                )
                            } else {
                                split
                            }
                        } else {
                            split
                        };

                    self.unassigned_splits.push_front(split_to_requeue);
                }
            }
        }
    }

    /// Marks a split as completely finished and cleans up associated runtime state.
    pub fn mark_split_finished(&mut self, reader_id: &str, split_id: &str) {
        self.finished_split_ids.insert(split_id.to_string());

        if let Some(splits) = self.assigned_splits.get_mut(reader_id) {
            splits.retain(|s| s.split_id != split_id);
        }

        if let Some(prog) = self.progress_reports.get_mut(split_id) {
            prog.is_completed = true;
            prog.remaining_bytes = 0;
        }

        self.split_watermarks.remove(split_id);
    }

    /// Creates a complete snapshot of the enumerator state for durable checkpointing.
    pub fn snapshot(&self) -> EnumeratorSnapshot {
        EnumeratorSnapshot {
            unassigned_splits: self.unassigned_splits.iter().cloned().collect(),
            assigned_splits: self.assigned_splits.clone(),
            finished_split_ids: self.finished_split_ids.clone(),
            registered_readers: self.registered_readers.clone(),
            split_watermarks: self.split_watermarks.clone(),
            progress_reports: self.progress_reports.clone(),
            continuous_discovery: self.continuous_discovery.clone(),
            max_split_drift_ms: self.max_split_drift_ms,
        }
    }

    /// Recreates a `SplitEnumerator` instance from a durable snapshot.
    pub fn restore(snapshot: EnumeratorSnapshot) -> Self {
        let mut unassigned = VecDeque::new();
        for s in snapshot.unassigned_splits {
            unassigned.push_back(s);
        }

        Self {
            unassigned_splits: unassigned,
            assigned_splits: snapshot.assigned_splits,
            finished_split_ids: snapshot.finished_split_ids,
            registered_readers: snapshot.registered_readers,
            split_watermarks: snapshot.split_watermarks,
            progress_reports: snapshot.progress_reports,
            continuous_discovery: snapshot.continuous_discovery,
            max_split_drift_ms: snapshot.max_split_drift_ms,
        }
    }

    /// Returns the number of splits currently waiting in the assignment queue.
    pub fn pending_count(&self) -> usize {
        self.unassigned_splits.len()
    }

    /// Returns all splits currently assigned to a reader.
    pub fn assigned_to(&self, reader_id: &str) -> Vec<SourceSplit> {
        self.assigned_splits
            .get(reader_id)
            .cloned()
            .unwrap_or_default()
    }

    // --- FLIP-27 Watermark Alignment ---

    /// Sets the maximum allowable watermark drift across active splits before pausing occurs.
    pub fn set_max_split_drift_ms(&mut self, drift_ms: i64) {
        self.max_split_drift_ms = drift_ms;
    }

    /// Returns the current maximum allowable watermark drift in milliseconds.
    pub fn max_split_drift_ms(&self) -> i64 {
        self.max_split_drift_ms
    }

    /// Updates the event-time watermark reported for an individual split.
    pub fn update_split_watermark(&mut self, split_id: &str, watermark: i64) {
        if let Some(state) = self.split_watermarks.get_mut(split_id) {
            state.current_watermark = watermark;
        } else {
            self.split_watermarks.insert(
                split_id.to_string(),
                SplitWatermarkState::new(split_id, watermark, 0),
            );
        }
    }

    /// Updates the event-time watermark along with update timestamp.
    pub fn update_split_watermark_with_time(
        &mut self,
        split_id: &str,
        watermark: i64,
        epoch_ms: u64,
    ) {
        if let Some(state) = self.split_watermarks.get_mut(split_id) {
            state.current_watermark = watermark;
            state.last_updated_epoch_ms = epoch_ms;
        } else {
            self.split_watermarks.insert(
                split_id.to_string(),
                SplitWatermarkState::new(split_id, watermark, epoch_ms),
            );
        }
    }

    /// Evaluates watermark drift across all active splits and emits Pause/Resume actions.
    pub fn evaluate_split_alignment(&mut self) -> Vec<SplitAlignmentAction> {
        let mut actions = Vec::new();

        let mut active_watermarks = Vec::new();
        for (split_id, state) in &self.split_watermarks {
            if !self.finished_split_ids.contains(split_id) {
                active_watermarks.push(state.current_watermark);
            }
        }

        if active_watermarks.is_empty() {
            return actions;
        }

        let min_watermark = match active_watermarks.into_iter().min() {
            Some(wm) => wm,
            None => return actions,
        };

        for (split_id, state) in self.split_watermarks.iter_mut() {
            if self.finished_split_ids.contains(split_id) {
                continue;
            }

            let drift = state.current_watermark.saturating_sub(min_watermark);
            if drift > self.max_split_drift_ms {
                if !state.is_paused {
                    state.is_paused = true;
                    actions.push(SplitAlignmentAction::PauseSplit(split_id.clone()));
                }
            } else if state.is_paused {
                state.is_paused = false;
                actions.push(SplitAlignmentAction::ResumeSplit(split_id.clone()));
            }
        }

        actions
    }

    /// Checks whether a split is currently paused by watermark alignment.
    pub fn is_split_paused(&self, split_id: &str) -> bool {
        self.split_watermarks
            .get(split_id)
            .map(|s| s.is_paused)
            .unwrap_or(false)
    }

    /// Returns the current watermark for a split if tracked.
    pub fn split_watermark(&self, split_id: &str) -> Option<i64> {
        self.split_watermarks
            .get(split_id)
            .map(|s| s.current_watermark)
    }

    // --- Dynamic Split Splitting for Straggler Mitigation ---

    /// Dynamically splits an oversized unassigned split into two smaller sub-splits.
    pub fn split_oversized_range(
        &mut self,
        split_id: &str,
        threshold_bytes: u64,
    ) -> Option<(SourceSplit, SourceSplit)> {
        let pos = self
            .unassigned_splits
            .iter()
            .position(|s| s.split_id == split_id)?;

        let split = self.unassigned_splits.remove(pos)?;
        if split.estimated_bytes > threshold_bytes && split.end_offset > split.start_offset + 1 {
            let mid = split.start_offset + (split.end_offset - split.start_offset) / 2;
            let bytes_first = split.estimated_bytes / 2;
            let bytes_second = split.estimated_bytes.saturating_sub(bytes_first);

            let s1 = SourceSplit::new(
                format!("{}_part0", split.split_id),
                split.partition,
                split.start_offset,
                mid,
                bytes_first,
            );
            let s2 = SourceSplit::new(
                format!("{}_part1", split.split_id),
                split.partition,
                mid,
                split.end_offset,
                bytes_second,
            );

            self.unassigned_splits.insert(pos, s2.clone());
            self.unassigned_splits.insert(pos, s1.clone());

            Some((s1, s2))
        } else {
            self.unassigned_splits.insert(pos, split);
            None
        }
    }

    /// Dynamically truncates the unconsumed tail of an active straggler split on a reader
    /// and enqueues the tail back into the unassigned queue for other idle workers.
    pub fn split_active_split_tail(
        &mut self,
        reader_id: &str,
        split_id: &str,
        current_offset: u64,
        min_remaining_bytes: u64,
    ) -> Option<SourceSplit> {
        let splits = self.assigned_splits.get_mut(reader_id)?;
        let active_split = splits.iter_mut().find(|s| s.split_id == split_id)?;

        if active_split.end_offset > current_offset + 1 {
            let total_range = active_split
                .end_offset
                .saturating_sub(active_split.start_offset);
            let remaining_range = active_split.end_offset.saturating_sub(current_offset);
            let rem_bytes = (active_split.estimated_bytes * remaining_range)
                .checked_div(total_range)
                .unwrap_or(0);

            if rem_bytes >= min_remaining_bytes {
                let tail_start = current_offset + 1;
                let tail_end = active_split.end_offset;
                let tail_bytes = rem_bytes;

                active_split.end_offset = tail_start;
                active_split.estimated_bytes =
                    active_split.estimated_bytes.saturating_sub(tail_bytes);

                let tail_split = SourceSplit::new(
                    format!("{}_tail", active_split.split_id),
                    active_split.partition,
                    tail_start,
                    tail_end,
                    tail_bytes,
                );

                self.unassigned_splits.push_back(tail_split.clone());
                return Some(tail_split);
            }
        }
        None
    }

    // --- Continuous Partition Discovery ---

    /// Accesses the continuous partition discovery configuration.
    pub fn continuous_discovery(&self) -> &ContinuousSplitDiscovery {
        &self.continuous_discovery
    }

    /// Mutably accesses the continuous partition discovery configuration.
    pub fn continuous_discovery_mut(&mut self) -> &mut ContinuousSplitDiscovery {
        &mut self.continuous_discovery
    }

    /// Configures the partition discovery cycle interval in milliseconds.
    pub fn set_discovery_interval_ms(&mut self, interval_ms: u64) {
        self.continuous_discovery.discovery_interval_ms = interval_ms;
    }

    /// Registers freshly detected partitions and generates initial source splits for them.
    pub fn discover_new_partitions(
        &mut self,
        available_partitions: &[u32],
        default_split_bytes: u64,
    ) -> Vec<SourceSplit> {
        let mut new_splits = Vec::new();
        for &part in available_partitions {
            if self.continuous_discovery.register_partition(part) {
                let split_id = format!("partition_{}_initial", part);
                let split = SourceSplit::new(split_id, part, 0, 1000, default_split_bytes);
                new_splits.push(split);
            }
        }
        if !new_splits.is_empty() {
            self.add_splits(new_splits.clone());
        }
        new_splits
    }

    // --- Byte-Weighted Load Balancing ---

    /// Computes the total byte footprint currently assigned and in flight for a reader.
    pub fn worker_load_bytes(&self, reader_id: &str) -> u64 {
        WeightedSplitAssigner::compute_reader_load(
            reader_id,
            &self.assigned_splits,
            &self.progress_reports,
        )
    }

    /// Identifies the registered reader currently carrying the lowest byte workload.
    pub fn least_loaded_reader(&self) -> Option<String> {
        WeightedSplitAssigner::select_least_loaded_reader(
            &self.registered_readers,
            &self.assigned_splits,
            &self.progress_reports,
        )
    }

    /// Assigns the next split specifically to the worker with the lowest byte load.
    pub fn request_split_weighted(&mut self) -> Option<(String, SourceSplit)> {
        let reader = self.least_loaded_reader()?;
        let split = self.request_split(&reader)?;
        Some((reader, split))
    }

    // --- Split Progress Tracking ---

    /// Records reader progress report and updates remaining byte calculations.
    pub fn update_split_offset(
        &mut self,
        reader_id: &str,
        split_id: &str,
        current_offset: u64,
        bytes_read: u64,
    ) {
        let (start_offset, end_offset, est_bytes) = self
            .assigned_splits
            .get(reader_id)
            .and_then(|splits| {
                splits
                    .iter()
                    .find(|s| s.split_id == split_id)
                    .map(|s| (s.start_offset, s.end_offset, s.estimated_bytes))
            })
            .unwrap_or((0, current_offset, bytes_read));

        let total_range = end_offset.saturating_sub(start_offset);
        let remaining_range = end_offset.saturating_sub(current_offset);
        let remaining_bytes = (est_bytes.saturating_mul(remaining_range))
            .checked_div(total_range)
            .unwrap_or(0);

        let report = SplitProgressReport::new(
            split_id,
            reader_id,
            current_offset,
            bytes_read,
            remaining_bytes,
        );
        self.progress_reports.insert(split_id.to_string(), report);
    }

    /// Calculates total unconsumed byte backlog across both queued and assigned splits.
    pub fn total_remaining_bytes(&self) -> u64 {
        let unassigned_bytes: u64 = self
            .unassigned_splits
            .iter()
            .map(|s| s.estimated_bytes)
            .sum();
        let assigned_remaining_bytes: u64 = self
            .assigned_splits
            .values()
            .flat_map(|splits| splits.iter())
            .map(|s| {
                if let Some(report) = self.progress_reports.get(&s.split_id) {
                    report.remaining_bytes
                } else {
                    s.estimated_bytes
                }
            })
            .sum();

        unassigned_bytes + assigned_remaining_bytes
    }

    /// Returns a reference to the latest progress report for a split.
    pub fn split_progress(&self, split_id: &str) -> Option<&SplitProgressReport> {
        self.progress_reports.get(split_id)
    }
}

impl Default for SplitEnumerator {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_basic_lifecycle_register_request_finish() {
        let mut enumerator = SplitEnumerator::new();
        enumerator.register_reader("reader-1");

        let splits = vec![
            SourceSplit::new("split-0", 0, 0, 100, 1024),
            SourceSplit::new("split-1", 1, 0, 100, 2048),
        ];
        enumerator.add_splits(splits);
        assert_eq!(enumerator.pending_count(), 2);

        let split = enumerator.request_split("reader-1");
        assert!(split.is_some());
        let s = split.unwrap();
        assert_eq!(s.split_id, "split-0");
        assert_eq!(enumerator.pending_count(), 1);

        let assigned = enumerator.assigned_to("reader-1");
        assert_eq!(assigned.len(), 1);
        assert_eq!(assigned[0].split_id, "split-0");

        enumerator.mark_split_finished("reader-1", "split-0");
        assert_eq!(enumerator.assigned_to("reader-1").len(), 0);
    }

    #[test]
    fn test_flip27_watermark_alignment_pause_drift() {
        let mut enumerator = SplitEnumerator::new();
        enumerator.register_reader("reader-1");
        enumerator.register_reader("reader-2");

        enumerator.add_splits(vec![
            SourceSplit::new("split-fast", 0, 0, 1000, 5000),
            SourceSplit::new("split-slow", 1, 0, 1000, 5000),
        ]);

        enumerator.request_split("reader-1");
        enumerator.request_split("reader-2");

        enumerator.set_max_split_drift_ms(2000);
        enumerator.update_split_watermark("split-slow", 1000);
        enumerator.update_split_watermark("split-fast", 4000);

        let actions = enumerator.evaluate_split_alignment();
        assert_eq!(actions.len(), 1);
        assert_eq!(
            actions[0],
            SplitAlignmentAction::PauseSplit("split-fast".to_string())
        );
        assert!(enumerator.is_split_paused("split-fast"));
        assert!(!enumerator.is_split_paused("split-slow"));
    }

    #[test]
    fn test_flip27_watermark_alignment_resume_catchup() {
        let mut enumerator = SplitEnumerator::new();
        enumerator.register_reader("reader-1");
        enumerator.register_reader("reader-2");

        enumerator.add_splits(vec![
            SourceSplit::new("split-fast", 0, 0, 1000, 5000),
            SourceSplit::new("split-slow", 1, 0, 1000, 5000),
        ]);

        enumerator.request_split("reader-1");
        enumerator.request_split("reader-2");

        enumerator.set_max_split_drift_ms(2000);
        enumerator.update_split_watermark("split-slow", 1000);
        enumerator.update_split_watermark("split-fast", 4000);

        let actions1 = enumerator.evaluate_split_alignment();
        assert_eq!(
            actions1,
            vec![SplitAlignmentAction::PauseSplit("split-fast".to_string())]
        );

        // Slow split catches up to watermark 3500 (drift is now 500 <= 2000)
        enumerator.update_split_watermark("split-slow", 3500);
        let actions2 = enumerator.evaluate_split_alignment();
        assert_eq!(
            actions2,
            vec![SplitAlignmentAction::ResumeSplit("split-fast".to_string())]
        );
        assert!(!enumerator.is_split_paused("split-fast"));
    }

    #[test]
    fn test_flip27_watermark_multiple_splits_alignment() {
        let mut enumerator = SplitEnumerator::new();
        for i in 0..4 {
            enumerator.register_reader(&format!("r-{}", i));
            enumerator.add_splits(vec![SourceSplit::new(format!("s-{}", i), i, 0, 100, 1000)]);
            enumerator.request_split(&format!("r-{}", i));
        }

        enumerator.set_max_split_drift_ms(2000);
        enumerator.update_split_watermark("s-0", 1000); // min
        enumerator.update_split_watermark("s-1", 2000); // drift = 1000 (ok)
        enumerator.update_split_watermark("s-2", 4500); // drift = 3500 (pause)
        enumerator.update_split_watermark("s-3", 5000); // drift = 4000 (pause)

        let actions = enumerator.evaluate_split_alignment();
        assert_eq!(actions.len(), 2);
        assert!(actions.contains(&SplitAlignmentAction::PauseSplit("s-2".to_string())));
        assert!(actions.contains(&SplitAlignmentAction::PauseSplit("s-3".to_string())));
    }

    #[test]
    fn test_dynamic_split_oversized_range() {
        let mut enumerator = SplitEnumerator::new();
        let big_split = SourceSplit::new("giant-split", 0, 0, 1000, 100_000_000);
        enumerator.add_splits(vec![big_split]);
        assert_eq!(enumerator.pending_count(), 1);

        let res = enumerator.split_oversized_range("giant-split", 50_000_000);
        assert!(res.is_some());
        let (s1, s2) = res.unwrap();

        assert_eq!(s1.split_id, "giant-split_part0");
        assert_eq!(s1.start_offset, 0);
        assert_eq!(s1.end_offset, 500);
        assert_eq!(s1.estimated_bytes, 50_000_000);

        assert_eq!(s2.split_id, "giant-split_part1");
        assert_eq!(s2.start_offset, 500);
        assert_eq!(s2.end_offset, 1000);
        assert_eq!(s2.estimated_bytes, 50_000_000);

        assert_eq!(enumerator.pending_count(), 2);
    }

    #[test]
    fn test_dynamic_split_rejects_undersized() {
        let mut enumerator = SplitEnumerator::new();
        let regular_split = SourceSplit::new("normal-split", 0, 0, 100, 10_000_000);
        enumerator.add_splits(vec![regular_split]);

        let res = enumerator.split_oversized_range("normal-split", 50_000_000);
        assert!(res.is_none());
        assert_eq!(enumerator.pending_count(), 1);
    }

    #[test]
    fn test_continuous_partition_discovery() {
        let mut enumerator = SplitEnumerator::new();
        let new_splits1 = enumerator.discover_new_partitions(&[0, 1, 2], 5000);
        assert_eq!(new_splits1.len(), 3);
        assert_eq!(enumerator.pending_count(), 3);

        let new_splits2 = enumerator.discover_new_partitions(&[1, 2, 3], 5000);
        assert_eq!(new_splits2.len(), 1);
        assert_eq!(new_splits2[0].partition, 3);
        assert_eq!(enumerator.pending_count(), 4);
    }

    #[test]
    fn test_continuous_discovery_interval_timing() {
        let mut discovery = ContinuousSplitDiscovery::new(10_000);
        assert!(!discovery.should_discover(5_000));
        assert!(discovery.should_discover(10_500));

        discovery.record_discovery(10_500);
        assert!(!discovery.should_discover(15_000));
        assert!(discovery.should_discover(21_000));
    }

    #[test]
    fn test_weighted_worker_load_bytes() {
        let mut enumerator = SplitEnumerator::new();
        enumerator.register_reader("r-light");
        enumerator.register_reader("r-heavy");

        enumerator.add_splits(vec![
            SourceSplit::new("s-light", 0, 0, 100, 10_000),
            SourceSplit::new("s-heavy", 1, 0, 100, 80_000),
        ]);

        enumerator.request_split("r-light");
        enumerator.request_split("r-heavy");

        assert_eq!(enumerator.worker_load_bytes("r-light"), 10_000);
        assert_eq!(enumerator.worker_load_bytes("r-heavy"), 80_000);
    }

    #[test]
    fn test_least_loaded_reader_balancing() {
        let mut enumerator = SplitEnumerator::new();
        enumerator.register_reader("r-1");
        enumerator.register_reader("r-2");

        enumerator.add_splits(vec![
            SourceSplit::new("s-1", 0, 0, 100, 50_000),
            SourceSplit::new("s-2", 1, 0, 100, 10_000),
            SourceSplit::new("s-3", 2, 0, 100, 20_000),
        ]);

        enumerator.request_split("r-1"); // r-1 gets 50_000
        enumerator.request_split("r-2"); // r-2 gets 10_000

        assert_eq!(enumerator.least_loaded_reader(), Some("r-2".to_string()));

        let assigned = enumerator.request_split_weighted();
        assert!(assigned.is_some());
        let (reader, split) = assigned.unwrap();
        assert_eq!(reader, "r-2");
        assert_eq!(split.split_id, "s-3");
    }

    #[test]
    fn test_split_progress_and_total_remaining_bytes() {
        let mut enumerator = SplitEnumerator::new();
        enumerator.register_reader("r-1");

        enumerator.add_splits(vec![
            SourceSplit::new("s-assigned", 0, 0, 1000, 20_000),
            SourceSplit::new("s-pending", 1, 0, 500, 10_000),
        ]);

        enumerator.request_split("r-1");
        assert_eq!(enumerator.total_remaining_bytes(), 30_000);

        // Advance 50% through s-assigned
        enumerator.update_split_offset("r-1", "s-assigned", 500, 10_000);
        assert_eq!(enumerator.total_remaining_bytes(), 20_000);

        let prog = enumerator.split_progress("s-assigned").unwrap();
        assert_eq!(prog.remaining_bytes, 10_000);
        assert_eq!(prog.progress_percentage(), 50.0);
    }

    #[test]
    fn test_reader_failure_reassigns_splits() {
        let mut enumerator = SplitEnumerator::new();
        enumerator.register_reader("r-failing");
        enumerator.register_reader("r-survivor");

        enumerator.add_splits(vec![SourceSplit::new("split-lost", 0, 0, 100, 4000)]);
        enumerator.request_split("r-failing");
        assert_eq!(enumerator.pending_count(), 0);

        enumerator.handle_reader_failure("r-failing");
        assert_eq!(enumerator.pending_count(), 1);

        let recovered = enumerator.request_split("r-survivor");
        assert!(recovered.is_some());
        assert_eq!(recovered.unwrap().split_id, "split-lost");
    }

    #[test]
    fn test_snapshot_and_restore_full_fidelity() {
        let mut enumerator = SplitEnumerator::new();
        enumerator.register_reader("r-1");
        enumerator.add_splits(vec![
            SourceSplit::new("s-1", 0, 0, 1000, 25_000),
            SourceSplit::new("s-2", 1, 0, 1000, 50_000),
        ]);

        enumerator.request_split("r-1");
        enumerator.set_max_split_drift_ms(3000);
        enumerator.update_split_watermark("s-1", 7000);
        enumerator.update_split_offset("r-1", "s-1", 500, 12_500);

        let snapshot = enumerator.snapshot();
        assert_eq!(snapshot.unassigned().len(), 1);
        assert_eq!(snapshot.assigned().get("r-1").unwrap().len(), 1);

        let restored = SplitEnumerator::restore(snapshot);
        assert_eq!(restored.pending_count(), 1);
        assert_eq!(restored.assigned_to("r-1").len(), 1);
        assert_eq!(restored.max_split_drift_ms(), 3000);
        assert_eq!(restored.split_watermark("s-1"), Some(7000));
        assert_eq!(restored.worker_load_bytes("r-1"), 12_500);
    }

    #[test]
    fn test_dynamic_straggler_tail_splitting() {
        let mut enumerator = SplitEnumerator::new();
        enumerator.register_reader("r-busy");
        enumerator.register_reader("r-idle");

        enumerator.add_splits(vec![SourceSplit::new("straggler", 0, 0, 10_000, 100_000)]);
        enumerator.request_split("r-busy");

        // r-busy is at offset 2000; steal tail [2001, 10000)
        let tail = enumerator.split_active_split_tail("r-busy", "straggler", 2000, 30_000);
        assert!(tail.is_some());
        let t = tail.unwrap();
        assert_eq!(t.split_id, "straggler_tail");
        assert_eq!(t.start_offset, 2001);
        assert_eq!(t.end_offset, 10_000);

        // Idle reader gets the stolen tail
        let assigned_tail = enumerator.request_split("r-idle");
        assert!(assigned_tail.is_some());
        assert_eq!(assigned_tail.unwrap().split_id, "straggler_tail");
    }
}
