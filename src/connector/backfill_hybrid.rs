//! # Hybrid Backfill and Live Streaming Connector
//!
//! Provides enterprise-grade hybrid source capabilities combining cold historical storage
//! (e.g., Apache Iceberg, Delta Lake, Apache Parquet on object storage) with hot real-time
//! streaming feeds (e.g., Apache Kafka, Redpanda).
//!
//! ## Architectural Foundations
//!
//! A hybrid source transitions through three explicit execution phases:
//! 1. `HistoricalBackfill`: Fast-catchup phase replaying historical batches. Real-time events
//!    arriving concurrently are absorbed into a managed backpressure buffer.
//! 2. `CutoverOverlap`: Dual-consumption window `[cutover - overlap, cutover + overlap]`.
//!    Events are reordered deterministically by event-time and deduplicated against historical records.
//! 3. `LiveStreaming`: Steady-state processing where real-time events are polled directly
//!    with sub-millisecond latencies.
//!
//! ## Cutover Watermark Monotonicity
//!
//! For multi-partition sources with partitions $p \in [0, P)$, each partition transitions
//! independently. The global watermark $W_{\text{global}}(t)$ is monotonically non-decreasing:
//!
//! $$W_{\text{global}}(t) = \max\left(W_{\text{global}}(t-1), \min_{p \in [0, P)} W_p(t)\right)$$
//!
//! This guarantees that downstream event-time window operators never observe backwards clock jumps.

use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};

/// Execution phase of the hybrid source connector.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum HybridPhase {
    /// Replaying cold historical storage. Live events are buffered.
    HistoricalBackfill,
    /// Overlap transition zone where historical and live data boundaries merge.
    CutoverOverlap,
    /// Normal operation processing real-time streaming records.
    LiveStreaming,
}

/// A stream record flowing through the hybrid connector.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HybridRecord {
    /// Unique identifier used for boundary deduplication.
    pub id: String,
    /// Event-time timestamp in milliseconds since Unix epoch.
    pub timestamp: i64,
    /// Raw payload bytes.
    pub payload: Vec<u8>,
    /// Partition identifier (0 for single-partition sources).
    pub partition: u32,
}

impl HybridRecord {
    /// Creates a new `HybridRecord` defaulting to partition 0.
    pub fn new(id: impl Into<String>, timestamp: i64, payload: Vec<u8>) -> Self {
        Self {
            id: id.into(),
            timestamp,
            payload,
            partition: 0,
        }
    }

    /// Attaches an explicit partition identifier.
    pub fn with_partition(mut self, partition: u32) -> Self {
        self.partition = partition;
        self
    }
}

/// Backpressure spill policy applied to the real-time buffer during historical catchup.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum LiveBufferSpillPolicy {
    /// Drops the oldest buffered live record when capacity is exceeded.
    DropOldest,
    /// Drops the newest buffered live record in favor of incoming records.
    DropNewest,
    /// Rejects/drops incoming live records when buffer is saturated.
    RejectNew,
    /// Unbounded in-memory allocation (use only when memory capacity is guaranteed).
    SpillToMemory,
}

/// Reordering buffer ordering events by event-time `(timestamp, id)` in the cutover window.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CutoverReorderBuffer {
    overlap_window_ms: i64,
    buffer: BTreeMap<(i64, String), HybridRecord>,
}

impl CutoverReorderBuffer {
    /// Creates an empty reorder buffer with the specified overlap window duration.
    pub fn new(overlap_window_ms: i64) -> Self {
        Self {
            overlap_window_ms,
            buffer: BTreeMap::new(),
        }
    }

    /// Inserts a record into the sorted buffer.
    pub fn insert(&mut self, record: HybridRecord) {
        let key = (record.timestamp, record.id.clone());
        self.buffer.insert(key, record);
    }

    /// Pops the lowest event-time record from the buffer.
    pub fn pop_next(&mut self) -> Option<HybridRecord> {
        let first_key = self.buffer.keys().next().cloned()?;
        self.buffer.remove(&first_key)
    }

    /// Drains all records whose event timestamp is less than or equal to `watermark`.
    pub fn drain_ordered_until(&mut self, watermark: i64) -> Vec<HybridRecord> {
        let mut ready = Vec::new();
        while let Some(key) = self.buffer.keys().next().cloned() {
            if key.0 <= watermark {
                if let Some(record) = self.buffer.remove(&key) {
                    ready.push(record);
                }
            } else {
                break;
            }
        }
        ready
    }

    /// Drains all currently buffered records in strictly increasing event-time order.
    pub fn drain_all(&mut self) -> Vec<HybridRecord> {
        let mut all = Vec::with_capacity(self.buffer.len());
        while let Some(key) = self.buffer.keys().next().cloned() {
            if let Some(record) = self.buffer.remove(&key) {
                all.push(record);
            }
        }
        all
    }

    /// Returns `true` if no records are buffered.
    pub fn is_empty(&self) -> bool {
        self.buffer.is_empty()
    }

    /// Number of records currently buffered.
    pub fn len(&self) -> usize {
        self.buffer.len()
    }

    /// Configured overlap window in milliseconds.
    pub fn overlap_window_ms(&self) -> i64 {
        self.overlap_window_ms
    }
}

/// Exact state snapshot for `HybridBackfillSource` persistence.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HybridSourceSnapshot {
    pub phase: HybridPhase,
    pub backfill_eof: bool,
    pub cutover_timestamp: Option<i64>,
    pub watermark: i64,
    pub duplicates_dropped: usize,
    pub dedup_ids: HashSet<String>,
    pub historical_buffer: Vec<HybridRecord>,
    pub live_buffer: Vec<HybridRecord>,
    pub reorder_records: Vec<HybridRecord>,
    pub max_live_capacity: usize,
    pub overlap_window_ms: i64,
    pub spill_policy: LiveBufferSpillPolicy,
}

/// Industrial hybrid source combining historical backfill and live streaming.
#[derive(Debug, Clone)]
pub struct HybridBackfillSource {
    phase: HybridPhase,
    overlap_window_ms: i64,
    max_live_capacity: usize,
    spill_policy: LiveBufferSpillPolicy,
    backfill_eof: bool,
    cutover_timestamp: Option<i64>,
    watermark: i64,
    duplicates_dropped: usize,
    dedup_ids: HashSet<String>,
    historical_buffer: VecDeque<HybridRecord>,
    live_buffer: VecDeque<HybridRecord>,
    reorder_buffer: CutoverReorderBuffer,
}

impl HybridBackfillSource {
    /// Constructs a hybrid backfill source with default live capacity and drop-oldest spill policy.
    pub fn new(overlap_window_ms: i64) -> Self {
        Self::with_capacity(overlap_window_ms, 10_000, LiveBufferSpillPolicy::DropOldest)
    }

    /// Constructs a hybrid source with explicit buffer capacity limits and spill policy.
    pub fn with_capacity(
        overlap_window_ms: i64,
        max_live_capacity: usize,
        spill_policy: LiveBufferSpillPolicy,
    ) -> Self {
        Self {
            phase: HybridPhase::HistoricalBackfill,
            overlap_window_ms,
            max_live_capacity,
            spill_policy,
            backfill_eof: false,
            cutover_timestamp: None,
            watermark: 0,
            duplicates_dropped: 0,
            dedup_ids: HashSet::new(),
            historical_buffer: VecDeque::new(),
            live_buffer: VecDeque::new(),
            reorder_buffer: CutoverReorderBuffer::new(overlap_window_ms),
        }
    }

    /// Ingests a record from the historical backfill reader.
    pub fn push_historical(&mut self, record: HybridRecord) {
        self.historical_buffer.push_back(record);
    }

    /// Ingests a real-time record from the live streaming reader.
    pub fn push_live(&mut self, record: HybridRecord) {
        // If cutover transition condition is already active, evaluate immediately
        self.check_and_apply_cutover_transition();

        match self.phase {
            HybridPhase::HistoricalBackfill => {
                if self.live_buffer.len() >= self.max_live_capacity {
                    match self.spill_policy {
                        LiveBufferSpillPolicy::DropOldest => {
                            self.live_buffer.pop_front();
                            self.live_buffer.push_back(record);
                        }
                        LiveBufferSpillPolicy::DropNewest => {
                            self.live_buffer.pop_back();
                            self.live_buffer.push_back(record);
                        }
                        LiveBufferSpillPolicy::RejectNew => {
                            // Rejected due to backpressure saturation
                        }
                        LiveBufferSpillPolicy::SpillToMemory => {
                            self.live_buffer.push_back(record);
                        }
                    }
                } else {
                    self.live_buffer.push_back(record);
                }
            }
            HybridPhase::CutoverOverlap => {
                let cutover_ts = self.cutover_timestamp.unwrap_or(self.watermark);
                if self.dedup_ids.contains(&record.id) {
                    self.duplicates_dropped += 1;
                    return;
                }
                if record.timestamp <= cutover_ts + self.overlap_window_ms {
                    self.reorder_buffer.insert(record);
                } else {
                    self.live_buffer.push_back(record);
                }
            }
            HybridPhase::LiveStreaming => {
                if self.dedup_ids.contains(&record.id) {
                    self.duplicates_dropped += 1;
                    return;
                }
                self.live_buffer.push_back(record);
            }
        }
    }

    /// Signals that historical storage has reached EOF (End Of File).
    pub fn mark_backfill_eof(&mut self) {
        self.backfill_eof = true;
        self.check_and_apply_cutover_transition();
    }

    /// Checks if historical data is exhausted and triggers cutover transition if appropriate.
    fn check_and_apply_cutover_transition(&mut self) {
        if self.backfill_eof
            && self.historical_buffer.is_empty()
            && self.phase == HybridPhase::HistoricalBackfill
        {
            let cutover_ts = self.watermark;
            self.cutover_timestamp = Some(cutover_ts);

            if self.overlap_window_ms > 0 {
                self.phase = HybridPhase::CutoverOverlap;

                let mut remaining_live = VecDeque::new();
                while let Some(rec) = self.live_buffer.pop_front() {
                    if self.dedup_ids.contains(&rec.id) {
                        self.duplicates_dropped += 1;
                    } else if rec.timestamp <= cutover_ts + self.overlap_window_ms {
                        self.reorder_buffer.insert(rec);
                    } else {
                        remaining_live.push_back(rec);
                    }
                }
                self.live_buffer = remaining_live;
            } else {
                self.phase = HybridPhase::LiveStreaming;
            }
        }
    }

    /// Polls the next record according to current phase semantics and event-time ordering.
    pub fn poll_next(&mut self) -> Option<HybridRecord> {
        loop {
            match self.phase {
                HybridPhase::HistoricalBackfill => {
                    if let Some(record) = self.historical_buffer.pop_front() {
                        self.dedup_ids.insert(record.id.clone());
                        self.watermark = self.watermark.max(record.timestamp);
                        return Some(record);
                    }

                    if self.backfill_eof {
                        self.check_and_apply_cutover_transition();
                        continue;
                    }

                    return None;
                }

                HybridPhase::CutoverOverlap => {
                    while let Some(record) = self.reorder_buffer.pop_next() {
                        if self.dedup_ids.contains(&record.id) {
                            self.duplicates_dropped += 1;
                            continue;
                        }
                        self.dedup_ids.insert(record.id.clone());
                        self.watermark = self.watermark.max(record.timestamp);
                        // Overlap drenado: o cutover termina junto com o último registro.
                        if self.reorder_buffer.is_empty() {
                            self.phase = HybridPhase::LiveStreaming;
                        }
                        return Some(record);
                    }

                    self.phase = HybridPhase::LiveStreaming;
                    continue;
                }

                HybridPhase::LiveStreaming => {
                    while let Some(record) = self.live_buffer.pop_front() {
                        if self.dedup_ids.contains(&record.id) {
                            self.duplicates_dropped += 1;
                            continue;
                        }
                        self.dedup_ids.insert(record.id.clone());
                        self.watermark = self.watermark.max(record.timestamp);
                        return Some(record);
                    }
                    return None;
                }
            }
        }
    }

    /// Current operational phase.
    pub fn phase(&self) -> HybridPhase {
        self.phase
    }

    /// Total number of duplicate records dropped across the cutover boundary.
    pub fn duplicates_dropped(&self) -> usize {
        self.duplicates_dropped
    }

    /// Current monotonic event-time watermark in milliseconds.
    pub fn watermark(&self) -> i64 {
        self.watermark
    }

    /// Current fill ratio of the live buffer relative to maximum capacity: `[0.0, 1.0]`.
    pub fn live_buffer_utilization(&self) -> f64 {
        if self.max_live_capacity == 0 {
            0.0
        } else {
            self.live_buffer.len() as f64 / self.max_live_capacity as f64
        }
    }

    /// Number of records currently buffered in the live queue.
    pub fn live_buffer_len(&self) -> usize {
        self.live_buffer.len()
    }

    /// Configured maximum live buffer capacity.
    pub fn live_buffer_capacity(&self) -> usize {
        self.max_live_capacity
    }

    /// Updates the backpressure spill policy.
    pub fn set_spill_policy(&mut self, policy: LiveBufferSpillPolicy) {
        self.spill_policy = policy;
    }

    /// Takes a full serializable snapshot of the current state.
    pub fn snapshot_state(&self) -> HybridSourceSnapshot {
        HybridSourceSnapshot {
            phase: self.phase,
            backfill_eof: self.backfill_eof,
            cutover_timestamp: self.cutover_timestamp,
            watermark: self.watermark,
            duplicates_dropped: self.duplicates_dropped,
            dedup_ids: self.dedup_ids.clone(),
            historical_buffer: self.historical_buffer.iter().cloned().collect(),
            live_buffer: self.live_buffer.iter().cloned().collect(),
            reorder_records: self.reorder_buffer.buffer.values().cloned().collect(),
            max_live_capacity: self.max_live_capacity,
            overlap_window_ms: self.overlap_window_ms,
            spill_policy: self.spill_policy,
        }
    }

    /// Restores complete state from a previous snapshot.
    pub fn restore_state(&mut self, snapshot: HybridSourceSnapshot) {
        self.phase = snapshot.phase;
        self.backfill_eof = snapshot.backfill_eof;
        self.cutover_timestamp = snapshot.cutover_timestamp;
        self.watermark = snapshot.watermark;
        self.duplicates_dropped = snapshot.duplicates_dropped;
        self.dedup_ids = snapshot.dedup_ids;
        self.historical_buffer = snapshot.historical_buffer.into();
        self.live_buffer = snapshot.live_buffer.into();
        self.max_live_capacity = snapshot.max_live_capacity;
        self.overlap_window_ms = snapshot.overlap_window_ms;
        self.spill_policy = snapshot.spill_policy;

        let mut reorder = CutoverReorderBuffer::new(snapshot.overlap_window_ms);
        for record in snapshot.reorder_records {
            reorder.insert(record);
        }
        self.reorder_buffer = reorder;
    }
}

/// Cutover status for an individual partition.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PartitionCutoverState {
    pub partition_id: u32,
    pub phase: HybridPhase,
    pub last_historical_ts: Option<i64>,
    pub last_live_ts: Option<i64>,
    pub eof_reached: bool,
    pub watermark: i64,
    pub duplicates_dropped: usize,
}

impl PartitionCutoverState {
    /// Initializes state for a partition.
    pub fn new(partition_id: u32) -> Self {
        Self {
            partition_id,
            phase: HybridPhase::HistoricalBackfill,
            last_historical_ts: None,
            last_live_ts: None,
            eof_reached: false,
            watermark: 0,
            duplicates_dropped: 0,
        }
    }
}

/// Serializable state snapshot for multi-partition hybrid coordinators.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MultiPartitionSnapshot {
    pub num_partitions: u32,
    pub overlap_window_ms: i64,
    pub last_global_watermark: i64,
    pub rr_cursor: u32,
    pub partitions: HashMap<u32, HybridSourceSnapshot>,
    pub last_historical_ts: HashMap<u32, i64>,
    pub last_live_ts: HashMap<u32, i64>,
}

/// Multi-partition cutover coordinator managing independent partition cutovers
/// while guaranteeing global monotonic watermark progress.
#[derive(Debug, Clone)]
pub struct MultiPartitionHybridCoordinator {
    num_partitions: u32,
    overlap_window_ms: i64,
    last_global_watermark: i64,
    rr_cursor: u32,
    sources: BTreeMap<u32, HybridBackfillSource>,
    last_historical_ts: HashMap<u32, i64>,
    last_live_ts: HashMap<u32, i64>,
}

impl MultiPartitionHybridCoordinator {
    /// Creates a coordinator for `num_partitions` with default live buffer capacity.
    pub fn new(num_partitions: u32, overlap_window_ms: i64) -> Self {
        Self::with_spill_policy(
            num_partitions,
            overlap_window_ms,
            10_000,
            LiveBufferSpillPolicy::DropOldest,
        )
    }

    /// Creates a coordinator with custom per-partition live capacity and spill policy.
    pub fn with_spill_policy(
        num_partitions: u32,
        overlap_window_ms: i64,
        live_capacity_per_partition: usize,
        policy: LiveBufferSpillPolicy,
    ) -> Self {
        let mut sources = BTreeMap::new();
        for p in 0..num_partitions {
            sources.insert(
                p,
                HybridBackfillSource::with_capacity(
                    overlap_window_ms,
                    live_capacity_per_partition,
                    policy,
                ),
            );
        }
        Self {
            num_partitions,
            overlap_window_ms,
            last_global_watermark: 0,
            rr_cursor: 0,
            sources,
            last_historical_ts: HashMap::new(),
            last_live_ts: HashMap::new(),
        }
    }

    /// Pushes a historical record into a specific partition.
    pub fn push_historical(&mut self, partition: u32, record: HybridRecord) {
        let ts = record.timestamp;
        if let Some(source) = self.sources.get_mut(&partition) {
            source.push_historical(record.with_partition(partition));
            self.last_historical_ts.insert(partition, ts);
        }
    }

    /// Pushes a live real-time record into a specific partition.
    pub fn push_live(&mut self, partition: u32, record: HybridRecord) {
        let ts = record.timestamp;
        if let Some(source) = self.sources.get_mut(&partition) {
            source.push_live(record.with_partition(partition));
            self.last_live_ts.insert(partition, ts);
        }
    }

    /// Signals historical EOF for a specific partition.
    pub fn mark_partition_eof(&mut self, partition: u32) {
        if let Some(source) = self.sources.get_mut(&partition) {
            source.mark_backfill_eof();
        }
    }

    /// Polls the next record directly from a specific partition.
    pub fn poll_partition(&mut self, partition: u32) -> Option<HybridRecord> {
        let rec = self.sources.get_mut(&partition)?.poll_next();
        self.update_global_watermark();
        rec
    }

    /// Polls the next available record using fair round-robin scheduling across partitions.
    pub fn poll_next_round_robin(&mut self) -> Option<HybridRecord> {
        if self.num_partitions == 0 {
            return None;
        }

        for i in 0..self.num_partitions {
            let partition = (self.rr_cursor + i) % self.num_partitions;
            if let Some(source) = self.sources.get_mut(&partition) {
                if let Some(record) = source.poll_next() {
                    self.rr_cursor = (partition + 1) % self.num_partitions;
                    self.update_global_watermark();
                    return Some(record);
                }
            }
        }
        None
    }

    /// Updates the global watermark based on the minimum watermark across active partitions.
    fn update_global_watermark(&mut self) {
        if self.sources.is_empty() {
            return;
        }
        let min_wm = self
            .sources
            .values()
            .map(|s| s.watermark())
            .min()
            .unwrap_or(0);

        if min_wm > self.last_global_watermark {
            self.last_global_watermark = min_wm;
        }
    }

    /// Current monotonically advancing global watermark.
    pub fn global_watermark(&self) -> i64 {
        self.last_global_watermark
    }

    /// Returns `true` if all partitions have successfully completed cutover to `LiveStreaming`.
    pub fn all_live(&self) -> bool {
        self.sources
            .values()
            .all(|s| s.phase() == HybridPhase::LiveStreaming)
    }

    /// Sum of all duplicate records dropped across all partitions.
    pub fn total_duplicates_dropped(&self) -> usize {
        self.sources.values().map(|s| s.duplicates_dropped()).sum()
    }

    /// Retrieves current state inspection metadata for a partition.
    pub fn partition_state(&self, partition: u32) -> Option<PartitionCutoverState> {
        let source = self.sources.get(&partition)?;
        Some(PartitionCutoverState {
            partition_id: partition,
            phase: source.phase(),
            last_historical_ts: self.last_historical_ts.get(&partition).copied(),
            last_live_ts: self.last_live_ts.get(&partition).copied(),
            eof_reached: source.backfill_eof,
            watermark: source.watermark(),
            duplicates_dropped: source.duplicates_dropped(),
        })
    }

    /// Creates a complete snapshot of all coordinator partition sources.
    pub fn snapshot_state(&self) -> MultiPartitionSnapshot {
        let mut partition_snapshots = HashMap::new();
        for (&p, source) in &self.sources {
            partition_snapshots.insert(p, source.snapshot_state());
        }

        MultiPartitionSnapshot {
            num_partitions: self.num_partitions,
            overlap_window_ms: self.overlap_window_ms,
            last_global_watermark: self.last_global_watermark,
            rr_cursor: self.rr_cursor,
            partitions: partition_snapshots,
            last_historical_ts: self.last_historical_ts.clone(),
            last_live_ts: self.last_live_ts.clone(),
        }
    }

    /// Restores full coordinator state across all partitions.
    pub fn restore_state(&mut self, snapshot: MultiPartitionSnapshot) {
        self.num_partitions = snapshot.num_partitions;
        self.overlap_window_ms = snapshot.overlap_window_ms;
        self.last_global_watermark = snapshot.last_global_watermark;
        self.rr_cursor = snapshot.rr_cursor;
        self.last_historical_ts = snapshot.last_historical_ts;
        self.last_live_ts = snapshot.last_live_ts;
        self.sources.clear();

        for (p, snap) in snapshot.partitions {
            let mut src = HybridBackfillSource::new(self.overlap_window_ms);
            src.restore_state(snap);
            self.sources.insert(p, src);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_single_partition_simple_transition() {
        let mut source = HybridBackfillSource::new(0);
        assert_eq!(source.phase(), HybridPhase::HistoricalBackfill);

        source.push_historical(HybridRecord::new("h1", 10, vec![1, 2]));
        source.push_historical(HybridRecord::new("h2", 20, vec![3, 4]));
        source.push_live(HybridRecord::new("l1", 30, vec![5, 6]));

        let r1 = source.poll_next().unwrap();
        assert_eq!(r1.id, "h1");
        assert_eq!(r1.timestamp, 10);
        assert_eq!(source.phase(), HybridPhase::HistoricalBackfill);

        let r2 = source.poll_next().unwrap();
        assert_eq!(r2.id, "h2");
        assert_eq!(r2.timestamp, 20);

        source.mark_backfill_eof();
        let r3 = source.poll_next().unwrap();
        assert_eq!(r3.id, "l1");
        assert_eq!(r3.timestamp, 30);
        assert_eq!(source.phase(), HybridPhase::LiveStreaming);

        assert!(source.poll_next().is_none());
        assert_eq!(source.duplicates_dropped(), 0);
    }

    #[test]
    fn test_boundary_deduplication() {
        let mut source = HybridBackfillSource::new(1000);

        source.push_historical(HybridRecord::new("h1", 1000, vec![1]));
        source.push_historical(HybridRecord::new("dup_boundary", 1500, vec![2]));

        source.push_live(HybridRecord::new("dup_boundary", 1500, vec![2]));
        source.push_live(HybridRecord::new("live_fresh", 1800, vec![3]));

        assert_eq!(source.poll_next().unwrap().id, "h1");
        assert_eq!(source.poll_next().unwrap().id, "dup_boundary");
        source.mark_backfill_eof();

        let next = source.poll_next().unwrap();
        assert_eq!(next.id, "live_fresh");
        assert_eq!(source.duplicates_dropped(), 1);
        assert!(source.poll_next().is_none());
    }

    #[test]
    fn test_out_of_order_event_time_reordering() {
        let mut source = HybridBackfillSource::new(500);

        source.push_historical(HybridRecord::new("h_cutover", 1000, vec![]));
        assert_eq!(source.poll_next().unwrap().id, "h_cutover");
        assert_eq!(source.watermark(), 1000);

        source.mark_backfill_eof();

        source.push_live(HybridRecord::new("l3", 1400, vec![]));
        source.push_live(HybridRecord::new("l1", 1100, vec![]));
        source.push_live(HybridRecord::new("l2", 1250, vec![]));

        let r1 = source.poll_next().unwrap();
        assert_eq!(r1.id, "l1");
        assert_eq!(r1.timestamp, 1100);

        let r2 = source.poll_next().unwrap();
        assert_eq!(r2.id, "l2");
        assert_eq!(r2.timestamp, 1250);

        let r3 = source.poll_next().unwrap();
        assert_eq!(r3.id, "l3");
        assert_eq!(r3.timestamp, 1400);

        assert!(source.poll_next().is_none());
    }

    #[test]
    fn test_mark_backfill_eof_transition_phases() {
        let mut source = HybridBackfillSource::new(200);
        assert_eq!(source.phase(), HybridPhase::HistoricalBackfill);

        source.push_historical(HybridRecord::new("h1", 100, vec![]));
        source.push_live(HybridRecord::new("l1", 150, vec![]));

        let r1 = source.poll_next().unwrap();
        assert_eq!(r1.id, "h1");

        source.mark_backfill_eof();
        assert_eq!(source.phase(), HybridPhase::CutoverOverlap);

        let r2 = source.poll_next().unwrap();
        assert_eq!(r2.id, "l1");

        assert!(source.poll_next().is_none());
        assert_eq!(source.phase(), HybridPhase::LiveStreaming);
    }

    #[test]
    fn test_live_buffer_backpressure_drop_oldest() {
        let mut source =
            HybridBackfillSource::with_capacity(100, 2, LiveBufferSpillPolicy::DropOldest);
        assert_eq!(source.live_buffer_capacity(), 2);
        assert_eq!(source.live_buffer_len(), 0);
        assert_eq!(source.live_buffer_utilization(), 0.0);

        source.push_live(HybridRecord::new("l1", 100, vec![]));
        assert_eq!(source.live_buffer_len(), 1);
        assert_eq!(source.live_buffer_utilization(), 0.5);

        source.push_live(HybridRecord::new("l2", 200, vec![]));
        assert_eq!(source.live_buffer_len(), 2);
        assert_eq!(source.live_buffer_utilization(), 1.0);

        source.push_live(HybridRecord::new("l3", 300, vec![]));
        assert_eq!(source.live_buffer_len(), 2);
        assert_eq!(source.live_buffer_utilization(), 1.0);

        source.mark_backfill_eof();
        let r1 = source.poll_next().unwrap();
        assert_eq!(r1.id, "l2");
        let r2 = source.poll_next().unwrap();
        assert_eq!(r2.id, "l3");
        assert!(source.poll_next().is_none());
    }

    #[test]
    fn test_live_buffer_backpressure_drop_newest() {
        let mut source =
            HybridBackfillSource::with_capacity(100, 2, LiveBufferSpillPolicy::DropNewest);
        source.push_live(HybridRecord::new("l1", 100, vec![]));
        source.push_live(HybridRecord::new("l2", 200, vec![]));
        source.push_live(HybridRecord::new("l3", 300, vec![]));
        assert_eq!(source.live_buffer_len(), 2);

        source.mark_backfill_eof();
        let r1 = source.poll_next().unwrap();
        assert_eq!(r1.id, "l1");
        let r2 = source.poll_next().unwrap();
        assert_eq!(r2.id, "l3");
        assert!(source.poll_next().is_none());
    }

    #[test]
    fn test_live_buffer_backpressure_reject_new() {
        let mut source =
            HybridBackfillSource::with_capacity(100, 2, LiveBufferSpillPolicy::RejectNew);
        source.push_live(HybridRecord::new("l1", 100, vec![]));
        source.push_live(HybridRecord::new("l2", 200, vec![]));
        source.push_live(HybridRecord::new("l3", 300, vec![]));
        assert_eq!(source.live_buffer_len(), 2);

        source.mark_backfill_eof();
        let r1 = source.poll_next().unwrap();
        assert_eq!(r1.id, "l1");
        let r2 = source.poll_next().unwrap();
        assert_eq!(r2.id, "l2");
        assert!(source.poll_next().is_none());
    }

    #[test]
    fn test_multi_partition_independent_cutover() {
        let mut coordinator = MultiPartitionHybridCoordinator::new(2, 50);

        coordinator.push_historical(0, HybridRecord::new("p0_h", 100, vec![]));
        coordinator.push_live(0, HybridRecord::new("p0_l", 120, vec![]));
        coordinator.mark_partition_eof(0);

        coordinator.push_historical(1, HybridRecord::new("p1_h1", 50, vec![]));
        coordinator.push_historical(1, HybridRecord::new("p1_h2", 80, vec![]));

        let r0 = coordinator.poll_partition(0);
        assert_eq!(r0.unwrap().id, "p0_h");

        let r0_live = coordinator.poll_partition(0);
        assert_eq!(r0_live.unwrap().id, "p0_l");

        assert_eq!(
            coordinator.partition_state(0).unwrap().phase,
            HybridPhase::LiveStreaming
        );
        assert_eq!(
            coordinator.partition_state(1).unwrap().phase,
            HybridPhase::HistoricalBackfill
        );
        assert!(!coordinator.all_live());

        coordinator.mark_partition_eof(1);
        let r1_1 = coordinator.poll_partition(1);
        assert_eq!(r1_1.unwrap().id, "p1_h1");
        let r1_2 = coordinator.poll_partition(1);
        assert_eq!(r1_2.unwrap().id, "p1_h2");

        let _ = coordinator.poll_partition(1);
        assert_eq!(
            coordinator.partition_state(1).unwrap().phase,
            HybridPhase::LiveStreaming
        );
        assert!(coordinator.all_live());
    }

    #[test]
    fn test_multi_partition_monotonic_global_watermark() {
        let mut coordinator = MultiPartitionHybridCoordinator::new(2, 100);
        assert_eq!(coordinator.global_watermark(), 0);

        coordinator.push_historical(0, HybridRecord::new("p0_1", 1000, vec![]));
        coordinator.push_historical(0, HybridRecord::new("p0_2", 2000, vec![]));
        coordinator.push_historical(1, HybridRecord::new("p1_1", 500, vec![]));
        coordinator.push_historical(1, HybridRecord::new("p1_2", 1500, vec![]));

        let _ = coordinator.poll_partition(0);
        assert_eq!(coordinator.global_watermark(), 0);

        let _ = coordinator.poll_partition(1);
        assert_eq!(coordinator.global_watermark(), 500);

        let _ = coordinator.poll_partition(1);
        assert_eq!(coordinator.global_watermark(), 1000);

        let _ = coordinator.poll_partition(0);
        assert_eq!(coordinator.global_watermark(), 1500);
        assert!(coordinator.global_watermark() >= 1500);
    }

    #[test]
    fn test_multi_partition_round_robin_polling() {
        let mut coordinator = MultiPartitionHybridCoordinator::new(3, 50);

        coordinator.push_historical(0, HybridRecord::new("p0_1", 100, vec![]));
        coordinator.push_historical(1, HybridRecord::new("p1_1", 101, vec![]));
        coordinator.push_historical(2, HybridRecord::new("p2_1", 102, vec![]));
        coordinator.push_historical(0, HybridRecord::new("p0_2", 103, vec![]));

        let r1 = coordinator.poll_next_round_robin().unwrap();
        assert_eq!(r1.id, "p0_1");
        assert_eq!(r1.partition, 0);

        let r2 = coordinator.poll_next_round_robin().unwrap();
        assert_eq!(r2.id, "p1_1");
        assert_eq!(r2.partition, 1);

        let r3 = coordinator.poll_next_round_robin().unwrap();
        assert_eq!(r3.id, "p2_1");
        assert_eq!(r3.partition, 2);

        let r4 = coordinator.poll_next_round_robin().unwrap();
        assert_eq!(r4.id, "p0_2");
        assert_eq!(r4.partition, 0);

        assert!(coordinator.poll_next_round_robin().is_none());
    }

    #[test]
    fn test_snapshot_restore_during_historical_phase() {
        let mut source = HybridBackfillSource::new(100);
        source.push_historical(HybridRecord::new("h1", 10, vec![]));
        source.push_historical(HybridRecord::new("h2", 20, vec![]));
        source.push_live(HybridRecord::new("l1", 30, vec![]));

        let r1 = source.poll_next().unwrap();
        assert_eq!(r1.id, "h1");

        let snapshot = source.snapshot_state();
        assert_eq!(snapshot.phase, HybridPhase::HistoricalBackfill);
        assert_eq!(snapshot.watermark, 10);
        assert_eq!(snapshot.historical_buffer.len(), 1);
        assert_eq!(snapshot.live_buffer.len(), 1);

        let mut restored = HybridBackfillSource::new(100);
        restored.restore_state(snapshot);

        assert_eq!(restored.phase(), HybridPhase::HistoricalBackfill);
        assert_eq!(restored.watermark(), 10);

        let r2 = restored.poll_next().unwrap();
        assert_eq!(r2.id, "h2");

        restored.mark_backfill_eof();
        let r3 = restored.poll_next().unwrap();
        assert_eq!(r3.id, "l1");
        assert_eq!(restored.phase(), HybridPhase::LiveStreaming);
    }

    #[test]
    fn test_snapshot_restore_during_cutover_overlap() {
        let mut source = HybridBackfillSource::new(500);
        source.push_historical(HybridRecord::new("h1", 1000, vec![]));
        let _ = source.poll_next();

        source.mark_backfill_eof();
        assert_eq!(source.phase(), HybridPhase::CutoverOverlap);

        source.push_live(HybridRecord::new("l2", 1300, vec![]));
        source.push_live(HybridRecord::new("l1", 1100, vec![]));

        let snapshot = source.snapshot_state();
        assert_eq!(snapshot.phase, HybridPhase::CutoverOverlap);
        assert_eq!(snapshot.reorder_records.len(), 2);

        let mut restored = HybridBackfillSource::new(500);
        restored.restore_state(snapshot);

        assert_eq!(restored.phase(), HybridPhase::CutoverOverlap);
        let r1 = restored.poll_next().unwrap();
        assert_eq!(r1.id, "l1");
        assert_eq!(r1.timestamp, 1100);

        let r2 = restored.poll_next().unwrap();
        assert_eq!(r2.id, "l2");
        assert_eq!(r2.timestamp, 1300);

        assert!(restored.poll_next().is_none());
        assert_eq!(restored.phase(), HybridPhase::LiveStreaming);
    }

    #[test]
    fn test_snapshot_restore_during_live_streaming() {
        let mut source = HybridBackfillSource::new(0);
        source.mark_backfill_eof();
        source.push_live(HybridRecord::new("l1", 100, vec![]));

        let r1 = source.poll_next().unwrap();
        assert_eq!(r1.id, "l1");
        assert_eq!(source.phase(), HybridPhase::LiveStreaming);

        source.push_live(HybridRecord::new("l2", 200, vec![]));
        let snapshot = source.snapshot_state();
        assert_eq!(snapshot.phase, HybridPhase::LiveStreaming);

        let mut restored = HybridBackfillSource::new(0);
        restored.restore_state(snapshot);
        assert_eq!(restored.phase(), HybridPhase::LiveStreaming);

        restored.push_live(HybridRecord::new("l3", 300, vec![]));

        let r2 = restored.poll_next().unwrap();
        assert_eq!(r2.id, "l2");
        let r3 = restored.poll_next().unwrap();
        assert_eq!(r3.id, "l3");
        assert!(restored.poll_next().is_none());
    }

    #[test]
    fn test_multi_partition_coordinator_snapshot_restore() {
        let mut coordinator = MultiPartitionHybridCoordinator::new(3, 100);

        coordinator.push_historical(0, HybridRecord::new("p0_h", 50, vec![]));

        coordinator.push_historical(1, HybridRecord::new("p1_h", 60, vec![]));
        coordinator.mark_partition_eof(1);
        let _ = coordinator.poll_partition(1);
        let _ = coordinator.poll_partition(1);
        coordinator.push_live(1, HybridRecord::new("p1_l", 150, vec![]));

        coordinator.push_historical(2, HybridRecord::new("p2_h", 70, vec![]));

        let snapshot = coordinator.snapshot_state();
        assert_eq!(snapshot.num_partitions, 3);
        assert_eq!(snapshot.partitions.len(), 3);

        let mut restored = MultiPartitionHybridCoordinator::new(3, 100);
        restored.restore_state(snapshot);

        assert_eq!(
            restored.partition_state(0).unwrap().phase,
            HybridPhase::HistoricalBackfill
        );
        assert_eq!(
            restored.partition_state(1).unwrap().phase,
            HybridPhase::LiveStreaming
        );
        assert_eq!(
            restored.partition_state(2).unwrap().phase,
            HybridPhase::HistoricalBackfill
        );

        let r_p1 = restored.poll_partition(1).unwrap();
        assert_eq!(r_p1.id, "p1_l");

        let r_p0 = restored.poll_partition(0).unwrap();
        assert_eq!(r_p0.id, "p0_h");

        let r_p2 = restored.poll_partition(2).unwrap();
        assert_eq!(r_p2.id, "p2_h");
    }
}
