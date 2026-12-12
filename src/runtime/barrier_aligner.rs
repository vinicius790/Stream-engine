//! Asynchronous barrier alignment for stream processing checkpointing.
//!
//! Implements Chandy-Lamport / Asynchronous Barrier Snapshotting (ABS) alignment
//! semantics across multiple input channels. Supports aligned, unaligned, and
//! timeout-based hybrid fallback alignment modes.

use crate::error::StreamError;
use serde::{Deserialize, Serialize};
use std::collections::VecDeque;

/// Alignment mode configuration for the barrier aligner.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum AlignmentMode {
    /// Traditional aligned checkpointing: channels are blocked upon receiving
    /// a barrier until all channels have received the barrier.
    Aligned,
    /// Unaligned checkpointing: triggers checkpoint snapshot immediately on
    /// the first barrier without blocking channels.
    Unaligned,
    /// Aligned checkpointing with a timeout: if alignment takes longer than
    /// `timeout_ms`, falls back to unaligned checkpointing.
    AlignedWithTimeout { timeout_ms: i64 },
}

/// Information emitted when a checkpoint alignment completes or triggers.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AlignedCheckpointTrigger<T> {
    /// Identifier of the triggered checkpoint.
    pub checkpoint_id: u64,
    /// Timestamp associated with the checkpoint barrier.
    pub timestamp: i64,
    /// The alignment mode under which this checkpoint was triggered.
    pub mode: AlignmentMode,
    /// In-flight records captured during unaligned fallback (empty for aligned).
    pub in_flight_records: Vec<(usize, T)>,
}

/// Output item emitted by the barrier aligner when processing records or barriers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AlignerOutput<T> {
    /// A regular user record that should be processed by downstream operators.
    Record(usize, T),
    /// A checkpoint trigger notification indicating alignment is complete.
    CheckpointTriggered(AlignedCheckpointTrigger<T>),
    /// Notification that an incoming record was buffered due to channel alignment.
    Buffered(usize),
}

/// Cumulative and peak metrics for barrier alignment tracking.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct AlignerMetrics {
    /// Total number of barrier events processed.
    pub barriers_processed: u64,
    /// Number of checkpoints successfully aligned in aligned mode.
    pub aligned_checkpoints: u64,
    /// Number of times aligned checkpointing timed out and fell back to unaligned.
    pub unaligned_fallbacks: u64,
    /// Total number of records that entered the alignment buffer.
    pub records_buffered_total: u64,
    /// Peak number of records concurrently held in the alignment buffer.
    pub peak_buffered_records: usize,
}

/// Serializable snapshot representing the exact internal state of a `BarrierAligner`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BarrierAlignerSnapshot<T> {
    /// Total number of input channels managed by this aligner.
    pub num_channels: usize,
    /// Active alignment mode.
    pub mode: AlignmentMode,
    /// Maximum capacity of the record buffer.
    pub max_buffered: usize,
    /// Currently aligning checkpoint identifier, if any.
    pub active_checkpoint: Option<u64>,
    /// Wall-clock or stream timestamp when the first barrier for `active_checkpoint` arrived.
    pub alignment_start_time: Option<i64>,
    /// Flags indicating which channels have received the barrier for the current checkpoint.
    pub barriers_received: Vec<bool>,
    /// Buffer of records held during channel alignment.
    pub buffered_records: Vec<(usize, T)>,
    /// Highest checkpoint ID that has finished alignment.
    pub last_completed_checkpoint: u64,
    /// Accumulated operational metrics.
    pub metrics: AlignerMetrics,
}

/// Coordinates checkpoint barrier alignment across multiple upstream streaming channels.
pub struct BarrierAligner<T> {
    num_channels: usize,
    mode: AlignmentMode,
    max_buffered: usize,
    active_checkpoint: Option<u64>,
    alignment_start_time: Option<i64>,
    barriers_received: Vec<bool>,
    buffered_records: VecDeque<(usize, T)>,
    last_completed_checkpoint: u64,
    metrics: AlignerMetrics,
}

impl<T> BarrierAligner<T> {
    /// Creates a new `BarrierAligner` with the given channel count, mode, and max buffer capacity.
    pub fn new(num_channels: usize, mode: AlignmentMode, max_buffered: usize) -> Self {
        Self {
            num_channels,
            mode,
            max_buffered,
            active_checkpoint: None,
            alignment_start_time: None,
            barriers_received: vec![false; num_channels],
            buffered_records: VecDeque::new(),
            last_completed_checkpoint: 0,
            metrics: AlignerMetrics::default(),
        }
    }

    /// Number of input channels.
    pub fn num_channels(&self) -> usize {
        self.num_channels
    }

    /// Current alignment mode.
    pub fn mode(&self) -> AlignmentMode {
        self.mode
    }

    /// Maximum capacity of buffered records before erroring.
    pub fn max_buffered(&self) -> usize {
        self.max_buffered
    }

    /// Number of records currently buffered waiting for alignment to finish.
    pub fn buffered_count(&self) -> usize {
        self.buffered_records.len()
    }

    /// Identifier of the currently active aligning checkpoint, if one is in progress.
    pub fn active_checkpoint(&self) -> Option<u64> {
        self.active_checkpoint
    }

    /// Returns a reference to the alignment metrics.
    pub fn metrics(&self) -> &AlignerMetrics {
        &self.metrics
    }

    /// Checks whether a specific channel is currently blocked awaiting other channel barriers.
    pub fn is_channel_blocked(&self, channel: usize) -> bool {
        if channel >= self.num_channels {
            return false;
        }
        match self.mode {
            AlignmentMode::Aligned | AlignmentMode::AlignedWithTimeout { .. } => {
                self.active_checkpoint.is_some() && self.barriers_received[channel]
            }
            AlignmentMode::Unaligned => false,
        }
    }

    /// Processes an incoming data record from the specified channel.
    ///
    /// If the channel is currently blocked for barrier alignment, the record is buffered
    /// and `AlignerOutput::Buffered(channel)` is returned. Otherwise, the record passes through
    /// immediately as `AlignerOutput::Record(channel, record)`.
    pub fn on_record(
        &mut self,
        channel: usize,
        record: T,
    ) -> Result<Vec<AlignerOutput<T>>, StreamError> {
        if channel >= self.num_channels {
            return Err(StreamError::Checkpoint(format!(
                "Barrier aligner channel index out of bounds: {} >= {}",
                channel, self.num_channels
            )));
        }

        if self.is_channel_blocked(channel) {
            if self.buffered_records.len() >= self.max_buffered {
                return Err(StreamError::Checkpoint(format!(
                    "Barrier aligner buffer overflow: reached maximum buffered limit of {} records",
                    self.max_buffered
                )));
            }

            self.buffered_records.push_back((channel, record));
            self.metrics.records_buffered_total += 1;
            let current_len = self.buffered_records.len();
            if current_len > self.metrics.peak_buffered_records {
                self.metrics.peak_buffered_records = current_len;
            }

            Ok(vec![AlignerOutput::Buffered(channel)])
        } else {
            Ok(vec![AlignerOutput::Record(channel, record)])
        }
    }

    /// Processes an incoming checkpoint barrier on the specified channel.
    pub fn on_barrier(
        &mut self,
        channel: usize,
        checkpoint_id: u64,
        timestamp: i64,
    ) -> Result<Vec<AlignerOutput<T>>, StreamError> {
        if channel >= self.num_channels {
            return Err(StreamError::Checkpoint(format!(
                "Barrier aligner channel index out of bounds: {} >= {}",
                channel, self.num_channels
            )));
        }

        self.metrics.barriers_processed += 1;

        // Ignore stale barriers from checkpoints that are already completed.
        if checkpoint_id <= self.last_completed_checkpoint {
            return Ok(Vec::new());
        }

        if let Some(active_id) = self.active_checkpoint {
            if checkpoint_id < active_id {
                // Stale barrier from an older superseded checkpoint.
                return Ok(Vec::new());
            } else if checkpoint_id > active_id {
                // Newer barrier supersedes the active alignment.
                self.supersede_barrier(checkpoint_id, timestamp);
            }
        } else {
            // First barrier for a new checkpoint.
            self.active_checkpoint = Some(checkpoint_id);
            self.alignment_start_time = Some(timestamp);
            self.barriers_received.fill(false);
        }

        match self.mode {
            AlignmentMode::Unaligned => {
                let is_first_barrier = self.barriers_received.iter().all(|&b| !b);
                self.barriers_received[channel] = true;

                let mut outputs = Vec::new();
                if is_first_barrier {
                    let trigger = AlignedCheckpointTrigger {
                        checkpoint_id,
                        timestamp,
                        mode: AlignmentMode::Unaligned,
                        in_flight_records: Vec::new(),
                    };
                    outputs.push(AlignerOutput::CheckpointTriggered(trigger));
                }

                if self.barriers_received.iter().all(|&b| b) {
                    self.active_checkpoint = None;
                    self.last_completed_checkpoint = checkpoint_id;
                    self.barriers_received.fill(false);
                }

                Ok(outputs)
            }
            AlignmentMode::Aligned | AlignmentMode::AlignedWithTimeout { .. } => {
                self.barriers_received[channel] = true;

                if self.barriers_received.iter().all(|&b| b) {
                    // All channels have received the barrier: alignment complete!
                    self.metrics.aligned_checkpoints += 1;
                    self.active_checkpoint = None;
                    self.last_completed_checkpoint = checkpoint_id;
                    self.alignment_start_time = None;
                    self.barriers_received.fill(false);

                    let trigger = AlignedCheckpointTrigger {
                        checkpoint_id,
                        timestamp,
                        mode: AlignmentMode::Aligned,
                        in_flight_records: Vec::new(),
                    };

                    let mut outputs = Vec::with_capacity(1 + self.buffered_records.len());
                    outputs.push(AlignerOutput::CheckpointTriggered(trigger));

                    // Drain all buffered records in FIFO order.
                    while let Some((ch, rec)) = self.buffered_records.pop_front() {
                        outputs.push(AlignerOutput::Record(ch, rec));
                    }

                    Ok(outputs)
                } else {
                    // Waiting for remaining channel barriers. Channel is now blocked.
                    Ok(Vec::new())
                }
            }
        }
    }

    /// Checks if the active aligned checkpoint has exceeded its configured timeout.
    ///
    /// If timed out, converts alignment to unaligned fallback, unblocks all channels,
    /// captures all buffered records as in-flight state, and returns the triggered checkpoint.
    pub fn check_timeout(&mut self, now_ms: i64) -> Option<AlignedCheckpointTrigger<T>> {
        let timeout_ms = match self.mode {
            AlignmentMode::AlignedWithTimeout { timeout_ms } => timeout_ms,
            _ => return None,
        };

        let active_id = self.active_checkpoint?;
        let start_time = self.alignment_start_time?;

        if now_ms - start_time >= timeout_ms {
            self.metrics.unaligned_fallbacks += 1;
            self.last_completed_checkpoint = active_id;
            self.active_checkpoint = None;
            self.alignment_start_time = None;
            self.barriers_received.fill(false);

            // In-flight records captured during the unaligned fallback transition.
            let in_flight_records: Vec<(usize, T)> = self.buffered_records.drain(..).collect();

            Some(AlignedCheckpointTrigger {
                checkpoint_id: active_id,
                timestamp: now_ms,
                mode: AlignmentMode::Unaligned,
                in_flight_records,
            })
        } else {
            None
        }
    }

    /// Supersedes the current active checkpoint with a newer checkpoint ID.
    pub fn supersede_barrier(&mut self, newer_checkpoint_id: u64, timestamp: i64) {
        if self
            .active_checkpoint
            .is_none_or(|curr| newer_checkpoint_id > curr)
        {
            self.active_checkpoint = Some(newer_checkpoint_id);
            self.alignment_start_time = Some(timestamp);
            self.barriers_received.fill(false);
        }
    }

    /// Creates a complete snapshot of the aligner's internal state.
    pub fn snapshot(&self) -> BarrierAlignerSnapshot<T>
    where
        T: Clone,
    {
        BarrierAlignerSnapshot {
            num_channels: self.num_channels,
            mode: self.mode,
            max_buffered: self.max_buffered,
            active_checkpoint: self.active_checkpoint,
            alignment_start_time: self.alignment_start_time,
            barriers_received: self.barriers_received.clone(),
            buffered_records: self.buffered_records.iter().cloned().collect(),
            last_completed_checkpoint: self.last_completed_checkpoint,
            metrics: self.metrics.clone(),
        }
    }

    /// Restores the aligner state from a previously captured snapshot.
    pub fn restore(&mut self, snap: BarrierAlignerSnapshot<T>) {
        self.num_channels = snap.num_channels;
        self.mode = snap.mode;
        self.max_buffered = snap.max_buffered;
        self.active_checkpoint = snap.active_checkpoint;
        self.alignment_start_time = snap.alignment_start_time;
        self.barriers_received = snap.barriers_received;
        self.buffered_records = snap.buffered_records.into();
        self.last_completed_checkpoint = snap.last_completed_checkpoint;
        self.metrics = snap.metrics;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_aligner_initial_state() {
        let aligner: BarrierAligner<String> = BarrierAligner::new(3, AlignmentMode::Aligned, 100);
        assert_eq!(aligner.num_channels(), 3);
        assert_eq!(aligner.buffered_count(), 0);
        assert_eq!(aligner.active_checkpoint(), None);
        assert_eq!(aligner.metrics().barriers_processed, 0);
        assert_eq!(aligner.metrics().aligned_checkpoints, 0);
        assert_eq!(aligner.metrics().unaligned_fallbacks, 0);
        assert_eq!(aligner.metrics().records_buffered_total, 0);
        assert_eq!(aligner.metrics().peak_buffered_records, 0);
    }

    #[test]
    fn test_aligned_single_channel() {
        let mut aligner: BarrierAligner<i32> = BarrierAligner::new(1, AlignmentMode::Aligned, 100);
        let out = aligner.on_barrier(0, 10, 1000).unwrap();
        assert_eq!(out.len(), 1);
        match &out[0] {
            AlignerOutput::CheckpointTriggered(trigger) => {
                assert_eq!(trigger.checkpoint_id, 10);
                assert_eq!(trigger.timestamp, 1000);
                assert_eq!(trigger.mode, AlignmentMode::Aligned);
                assert!(trigger.in_flight_records.is_empty());
            }
            _ => panic!("Expected CheckpointTriggered"),
        }
        assert_eq!(aligner.active_checkpoint(), None);
        assert_eq!(aligner.metrics().aligned_checkpoints, 1);
    }

    #[test]
    fn test_aligned_multi_channel_blocking_and_draining() {
        let mut aligner = BarrierAligner::new(3, AlignmentMode::Aligned, 100);

        // Record on unblocked channel passes through
        let rec0 = aligner.on_record(0, "r0").unwrap();
        assert_eq!(rec0, vec![AlignerOutput::Record(0, "r0")]);

        // Channel 0 receives barrier -> blocked
        let b0 = aligner.on_barrier(0, 1, 100).unwrap();
        assert!(b0.is_empty());
        assert!(aligner.is_channel_blocked(0));
        assert!(!aligner.is_channel_blocked(1));

        // Record on blocked channel 0 is buffered
        let rec_buf = aligner.on_record(0, "r0_after").unwrap();
        assert_eq!(rec_buf, vec![AlignerOutput::Buffered(0)]);
        assert_eq!(aligner.buffered_count(), 1);

        // Record on unblocked channel 1 passes through
        let rec1 = aligner.on_record(1, "r1").unwrap();
        assert_eq!(rec1, vec![AlignerOutput::Record(1, "r1")]);

        // Channel 1 receives barrier
        let b1 = aligner.on_barrier(1, 1, 105).unwrap();
        assert!(b1.is_empty());

        // Channel 2 receives barrier -> Alignment complete!
        let b2 = aligner.on_barrier(2, 1, 110).unwrap();
        assert_eq!(b2.len(), 2);
        match &b2[0] {
            AlignerOutput::CheckpointTriggered(trig) => {
                assert_eq!(trig.checkpoint_id, 1);
                assert_eq!(trig.mode, AlignmentMode::Aligned);
            }
            _ => panic!("Expected CheckpointTriggered"),
        }
        assert_eq!(b2[1], AlignerOutput::Record(0, "r0_after"));
        assert_eq!(aligner.buffered_count(), 0);
        assert_eq!(aligner.metrics().aligned_checkpoints, 1);
        assert_eq!(aligner.metrics().records_buffered_total, 1);
        assert_eq!(aligner.metrics().peak_buffered_records, 1);
    }

    #[test]
    fn test_unaligned_immediate_trigger() {
        let mut aligner = BarrierAligner::new(2, AlignmentMode::Unaligned, 100);

        // First barrier triggers checkpoint immediately
        let b0 = aligner.on_barrier(0, 5, 500).unwrap();
        assert_eq!(b0.len(), 1);
        match &b0[0] {
            AlignerOutput::CheckpointTriggered(trig) => {
                assert_eq!(trig.checkpoint_id, 5);
                assert_eq!(trig.mode, AlignmentMode::Unaligned);
            }
            _ => panic!("Expected CheckpointTriggered"),
        }

        // Channel 0 is NOT blocked in unaligned mode
        assert!(!aligner.is_channel_blocked(0));
        let r0 = aligner.on_record(0, "data").unwrap();
        assert_eq!(r0, vec![AlignerOutput::Record(0, "data")]);

        // Subsequent barrier completes tracking without duplicate trigger
        let b1 = aligner.on_barrier(1, 5, 510).unwrap();
        assert!(b1.is_empty());
        assert_eq!(aligner.active_checkpoint(), None);
    }

    #[test]
    fn test_timeout_fallback_to_unaligned() {
        let mut aligner =
            BarrierAligner::new(2, AlignmentMode::AlignedWithTimeout { timeout_ms: 50 }, 100);

        aligner.on_barrier(0, 1, 1000).unwrap();
        aligner.on_record(0, "in_flight_1").unwrap();
        aligner.on_record(0, "in_flight_2").unwrap();
        assert_eq!(aligner.buffered_count(), 2);

        // Before timeout
        assert!(aligner.check_timeout(1040).is_none());
        assert_eq!(aligner.buffered_count(), 2);

        // At/after timeout
        let trigger = aligner
            .check_timeout(1050)
            .expect("Expected timeout trigger");
        assert_eq!(trigger.checkpoint_id, 1);
        assert_eq!(trigger.mode, AlignmentMode::Unaligned);
        assert_eq!(trigger.in_flight_records.len(), 2);
        assert_eq!(trigger.in_flight_records[0], (0, "in_flight_1"));
        assert_eq!(trigger.in_flight_records[1], (0, "in_flight_2"));

        assert_eq!(aligner.buffered_count(), 0);
        assert!(!aligner.is_channel_blocked(0));
        assert_eq!(aligner.metrics().unaligned_fallbacks, 1);

        // Record now passes directly through
        let rec = aligner.on_record(0, "post_timeout").unwrap();
        assert_eq!(rec, vec![AlignerOutput::Record(0, "post_timeout")]);
    }

    #[test]
    fn test_buffer_overflow_error() {
        let mut aligner = BarrierAligner::new(2, AlignmentMode::Aligned, 1);
        aligner.on_barrier(0, 1, 100).unwrap();

        // First record buffers up to max_buffered (1)
        aligner.on_record(0, "rec1").unwrap();
        assert_eq!(aligner.buffered_count(), 1);

        // Second record exceeds capacity
        let err = aligner.on_record(0, "rec2");
        assert!(err.is_err());
    }

    #[test]
    fn test_invalid_channel_error() {
        let mut aligner: BarrierAligner<i32> = BarrierAligner::new(2, AlignmentMode::Aligned, 10);
        assert!(aligner.on_record(2, 42).is_err());
        assert!(aligner.on_barrier(3, 1, 100).is_err());
    }

    #[test]
    fn test_supersede_barrier_newer_checkpoint() {
        let mut aligner: BarrierAligner<i32> = BarrierAligner::new(2, AlignmentMode::Aligned, 100);
        aligner.on_barrier(0, 1, 100).unwrap();
        assert_eq!(aligner.active_checkpoint(), Some(1));

        // Barrier with higher ID arrives
        aligner.on_barrier(1, 2, 200).unwrap();
        assert_eq!(aligner.active_checkpoint(), Some(2));
        assert!(aligner.is_channel_blocked(1));
        assert!(!aligner.is_channel_blocked(0)); // channel 0 reset for checkpoint 2
    }

    #[test]
    fn test_stale_barrier_ignored() {
        let mut aligner: BarrierAligner<i32> = BarrierAligner::new(1, AlignmentMode::Aligned, 10);
        aligner.on_barrier(0, 10, 1000).unwrap();

        // Stale barrier for older or completed checkpoint
        let stale = aligner.on_barrier(0, 10, 1050).unwrap();
        assert!(stale.is_empty());
        let older = aligner.on_barrier(0, 9, 1060).unwrap();
        assert!(older.is_empty());
    }

    #[test]
    fn test_snapshot_and_restore() {
        let mut aligner = BarrierAligner::new(2, AlignmentMode::Aligned, 100);
        aligner.on_barrier(0, 42, 500).unwrap();
        aligner.on_record(0, "saved_record".to_string()).unwrap();

        let snap = aligner.snapshot();
        assert_eq!(snap.active_checkpoint, Some(42));
        assert_eq!(snap.buffered_records.len(), 1);

        // Verify serialization round-trip
        let serialized = serde_json::to_string(&snap).unwrap();
        let deserialized: BarrierAlignerSnapshot<String> =
            serde_json::from_str(&serialized).unwrap();
        assert_eq!(snap, deserialized);

        // Restore into new aligner
        let mut restored = BarrierAligner::new(2, AlignmentMode::Aligned, 100);
        restored.restore(deserialized);
        assert_eq!(restored.active_checkpoint(), Some(42));
        assert_eq!(restored.buffered_count(), 1);
        assert!(restored.is_channel_blocked(0));

        // Complete alignment on restored instance
        let out = restored.on_barrier(1, 42, 550).unwrap();
        assert_eq!(out.len(), 2);
        assert_eq!(out[1], AlignerOutput::Record(0, "saved_record".to_string()));
    }
}
