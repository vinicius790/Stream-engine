//! Production-grade Multi-Channel Watermark Alignment and Skew Control.
//!
//! In distributed stream processing engines (similar to Apache Flink), multiple input channels
//! or partitions may emit watermarks at different rates. Watermark alignment ensures that:
//! 1. The aligned watermark only advances to the minimum watermark of all active (non-idle) channels.
//! 2. Channels whose watermarks drift too far ahead of the aligned watermark are paused
//!    (`paused_by_drift`) to prevent downstream state and buffer bloat.
//! 3. Inactive or lagging channels that have not emitted updates within `idle_timeout_ms` can be
//!    marked idle so they do not hold back global progress.
//! 4. Watermarks are strictly monotonic per channel and globally.

/// Status report returned after updating watermarks or evaluating channel idleness.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WatermarkAlignReport {
    /// Current globally aligned watermark across all active channels.
    pub aligned_watermark: i64,
    /// Whether the aligned watermark advanced as a result of this operation.
    pub advanced: bool,
    /// Total count of channels currently paused due to excessive watermark drift.
    pub paused_channels: usize,
    /// Total count of active (non-idle) channels.
    pub active_channels: usize,
}

/// Detailed runtime state for an individual input channel.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChannelWatermarkState {
    /// Zero-based identifier of the channel.
    pub channel_id: usize,
    /// Highest watermark observed for this channel (`i64::MIN` if uninitialized).
    pub watermark: i64,
    /// Processing timestamp (in milliseconds) when this channel last updated.
    pub last_update_processing_ms: i64,
    /// Whether this channel is currently marked idle.
    pub idle: bool,
    /// Whether this channel is paused because its watermark exceeds `max_drift_ms`.
    pub paused_by_drift: bool,
    /// Total number of watermark updates received on this channel.
    pub updates_count: u64,
}

impl ChannelWatermarkState {
    /// Creates a new uninitialized channel state.
    pub fn new(channel_id: usize) -> Self {
        Self {
            channel_id,
            watermark: i64::MIN,
            last_update_processing_ms: 0,
            idle: false,
            paused_by_drift: false,
            updates_count: 0,
        }
    }
}

/// Multi-channel watermark aligner with drift throttling and idle timeout management.
#[derive(Debug, Clone)]
pub struct MultiChannelWatermarkAligner {
    channels: Vec<ChannelWatermarkState>,
    aligned_watermark: i64,
    idle_timeout_ms: i64,
    max_drift_ms: i64,
}

impl MultiChannelWatermarkAligner {
    /// Creates a new `MultiChannelWatermarkAligner`.
    ///
    /// # Arguments
    /// * `num_channels` - Number of input channels to manage.
    /// * `idle_timeout_ms` - Inactivity duration before an active channel can be marked idle (<= 0 disables idle timeout).
    /// * `max_drift_ms` - Maximum allowable drift beyond `aligned_watermark` before pausing a channel (<= 0 disables drift pausing).
    pub fn new(num_channels: usize, idle_timeout_ms: i64, max_drift_ms: i64) -> Self {
        let channels = (0..num_channels).map(ChannelWatermarkState::new).collect();

        Self {
            channels,
            aligned_watermark: i64::MIN,
            idle_timeout_ms,
            max_drift_ms,
        }
    }

    /// Updates the watermark for a given channel and recalculates alignment and drift.
    ///
    /// Monotonicity guarantee: The channel's watermark will never decrease.
    /// Updating a channel automatically clears its `idle` status and records the processing timestamp.
    pub fn update_watermark(
        &mut self,
        channel: usize,
        watermark: i64,
        now_processing_ms: i64,
    ) -> WatermarkAlignReport {
        if let Some(ch) = self.channels.get_mut(channel) {
            ch.watermark = ch.watermark.max(watermark);
            ch.last_update_processing_ms = now_processing_ms;
            ch.idle = false;
            ch.updates_count += 1;
        }

        self.recompute()
    }

    /// Evaluates channel activity and marks channels as idle if their inactivity duration
    /// equals or exceeds `idle_timeout_ms`.
    ///
    /// When channels become idle, the aligned watermark may advance if those channels were holding it back.
    pub fn mark_idle_channels(&mut self, now_processing_ms: i64) -> WatermarkAlignReport {
        if self.idle_timeout_ms > 0 {
            for ch in &mut self.channels {
                if !ch.idle {
                    let elapsed = now_processing_ms.saturating_sub(ch.last_update_processing_ms);
                    if elapsed >= self.idle_timeout_ms {
                        ch.idle = true;
                    }
                }
            }
        }

        self.recompute()
    }

    /// Returns whether the specified channel should currently be paused due to drift.
    pub fn should_pause_channel(&self, channel: usize) -> bool {
        self.channels
            .get(channel)
            .map(|c| c.paused_by_drift)
            .unwrap_or(false)
    }

    /// Returns the current globally aligned watermark.
    pub fn aligned_watermark(&self) -> i64 {
        self.aligned_watermark
    }

    /// Computes the inter-channel skew (in milliseconds) among active channels that have reported watermarks.
    ///
    /// Returns 0 if fewer than 2 active channels have emitted valid watermarks.
    pub fn inter_channel_skew_ms(&self) -> i64 {
        let active_watermarks: Vec<i64> = self
            .channels
            .iter()
            .filter(|c| !c.idle && c.watermark != i64::MIN)
            .map(|c| c.watermark)
            .collect();

        if active_watermarks.len() < 2 {
            0
        } else {
            let min_wm = *active_watermarks.iter().min().unwrap();
            let max_wm = *active_watermarks.iter().max().unwrap();
            max_wm.saturating_sub(min_wm).max(0)
        }
    }

    /// Retrieves an immutable reference to the state of a specific channel.
    pub fn channel_state(&self, channel: usize) -> Option<&ChannelWatermarkState> {
        self.channels.get(channel)
    }

    /// Retrieves a mutable reference to the state of a specific channel.
    pub fn channel_state_mut(&mut self, channel: usize) -> Option<&mut ChannelWatermarkState> {
        self.channels.get_mut(channel)
    }

    /// Returns an immutable slice of all channel states.
    pub fn channel_states(&self) -> &[ChannelWatermarkState] {
        &self.channels
    }

    /// Total number of configured channels.
    pub fn num_channels(&self) -> usize {
        self.channels.len()
    }

    /// Configured idle timeout in milliseconds.
    pub fn idle_timeout_ms(&self) -> i64 {
        self.idle_timeout_ms
    }

    /// Configured maximum drift in milliseconds.
    pub fn max_drift_ms(&self) -> i64 {
        self.max_drift_ms
    }

    /// Explicitly sets the idle state for a specific channel.
    pub fn set_channel_idle(&mut self, channel: usize, idle: bool) -> WatermarkAlignReport {
        if let Some(ch) = self.channels.get_mut(channel) {
            ch.idle = idle;
        }
        self.recompute()
    }

    /// Explicitly marks a channel as idle.
    pub fn mark_channel_idle(&mut self, channel: usize) -> WatermarkAlignReport {
        self.set_channel_idle(channel, true)
    }

    /// Explicitly marks a channel as active.
    pub fn mark_channel_active(&mut self, channel: usize) -> WatermarkAlignReport {
        self.set_channel_idle(channel, false)
    }

    /// Returns a list of channel IDs currently paused by drift.
    pub fn paused_channels(&self) -> Vec<usize> {
        self.channels
            .iter()
            .filter(|c| c.paused_by_drift)
            .map(|c| c.channel_id)
            .collect()
    }

    /// Resets all channels and the aligned watermark to their initial state.
    pub fn reset(&mut self) {
        self.aligned_watermark = i64::MIN;
        for ch in &mut self.channels {
            ch.watermark = i64::MIN;
            ch.last_update_processing_ms = 0;
            ch.idle = false;
            ch.paused_by_drift = false;
            ch.updates_count = 0;
        }
    }

    /// Internal helper that recomputes aligned watermark and drift pausing states.
    fn recompute(&mut self) -> WatermarkAlignReport {
        let prev_aligned = self.aligned_watermark;
        let active_channels_count = self.channels.iter().filter(|c| !c.idle).count();

        if active_channels_count > 0 {
            let min_active = self
                .channels
                .iter()
                .filter(|c| !c.idle)
                .map(|c| c.watermark)
                .min()
                .unwrap_or(i64::MIN);

            // Watermark alignment is monotonically non-decreasing
            if min_active > self.aligned_watermark {
                self.aligned_watermark = min_active;
            }
        }

        // Drift evaluation: channels advancing beyond aligned_watermark + max_drift_ms pause
        let mut paused_count = 0;
        if self.max_drift_ms > 0 && self.aligned_watermark != i64::MIN {
            for ch in &mut self.channels {
                if ch.idle {
                    ch.paused_by_drift = false;
                } else {
                    let drift = ch.watermark.saturating_sub(self.aligned_watermark);
                    ch.paused_by_drift = drift > self.max_drift_ms;
                    if ch.paused_by_drift {
                        paused_count += 1;
                    }
                }
            }
        } else {
            for ch in &mut self.channels {
                ch.paused_by_drift = false;
            }
        }

        WatermarkAlignReport {
            aligned_watermark: self.aligned_watermark,
            advanced: self.aligned_watermark > prev_aligned,
            paused_channels: paused_count,
            active_channels: active_channels_count,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_aligner_initial_state() {
        let aligner = MultiChannelWatermarkAligner::new(3, 5000, 1000);
        assert_eq!(aligner.num_channels(), 3);
        assert_eq!(aligner.aligned_watermark(), i64::MIN);
        assert_eq!(aligner.inter_channel_skew_ms(), 0);
        assert_eq!(aligner.idle_timeout_ms(), 5000);
        assert_eq!(aligner.max_drift_ms(), 1000);

        for i in 0..3 {
            let state = aligner.channel_state(i).expect("channel state exists");
            assert_eq!(state.channel_id, i);
            assert_eq!(state.watermark, i64::MIN);
            assert_eq!(state.updates_count, 0);
            assert!(!state.idle);
            assert!(!state.paused_by_drift);
            assert!(!aligner.should_pause_channel(i));
        }
    }

    #[test]
    fn test_single_channel_advancement() {
        let mut aligner = MultiChannelWatermarkAligner::new(1, 10_000, 2000);

        let r1 = aligner.update_watermark(0, 100, 10);
        assert_eq!(r1.aligned_watermark, 100);
        assert!(r1.advanced);
        assert_eq!(r1.active_channels, 1);
        assert_eq!(r1.paused_channels, 0);

        let r2 = aligner.update_watermark(0, 200, 20);
        assert_eq!(r2.aligned_watermark, 200);
        assert!(r2.advanced);

        // Duplicate watermark does not advance
        let r3 = aligner.update_watermark(0, 200, 30);
        assert_eq!(r3.aligned_watermark, 200);
        assert!(!r3.advanced);
    }

    #[test]
    fn test_multi_channel_alignment() {
        let mut aligner = MultiChannelWatermarkAligner::new(2, 5000, 1000);

        // Channel 0 advances, Channel 1 still at i64::MIN -> aligned watermark remains i64::MIN
        let r1 = aligner.update_watermark(0, 1000, 100);
        assert_eq!(r1.aligned_watermark, i64::MIN);
        assert!(!r1.advanced);

        // Channel 1 advances to 800 -> aligned watermark becomes min(1000, 800) = 800
        let r2 = aligner.update_watermark(1, 800, 150);
        assert_eq!(r2.aligned_watermark, 800);
        assert!(r2.advanced);

        // Channel 1 catches up and surpasses to 1200 -> aligned watermark becomes min(1000, 1200) = 1000
        let r3 = aligner.update_watermark(1, 1200, 200);
        assert_eq!(r3.aligned_watermark, 1000);
        assert!(r3.advanced);
    }

    #[test]
    fn test_monotonicity_guarantee() {
        let mut aligner = MultiChannelWatermarkAligner::new(1, 5000, 1000);

        aligner.update_watermark(0, 500, 10);
        assert_eq!(aligner.aligned_watermark(), 500);

        // Lower watermark must be ignored
        let report = aligner.update_watermark(0, 300, 20);
        assert_eq!(report.aligned_watermark, 500);
        assert!(!report.advanced);
        assert_eq!(aligner.channel_state(0).unwrap().watermark, 500);
    }

    #[test]
    fn test_idle_timeout_advancement() {
        let mut aligner = MultiChannelWatermarkAligner::new(2, 3000, 1000);

        aligner.update_watermark(0, 1000, 100);
        aligner.update_watermark(1, 500, 100);
        assert_eq!(aligner.aligned_watermark(), 500);

        // Channel 0 continues updating
        aligner.update_watermark(0, 2000, 3200);

        // At processing time 3200, channel 1 has been inactive for 3100ms >= 3000ms idle timeout
        let report = aligner.mark_idle_channels(3200);
        assert!(aligner.channel_state(1).unwrap().idle);
        assert!(!aligner.channel_state(0).unwrap().idle);
        assert_eq!(report.active_channels, 1);
        // Channel 0 is the only active channel now, so aligned watermark jumps to 2000
        assert_eq!(report.aligned_watermark, 2000);
        assert!(report.advanced);
    }

    #[test]
    fn test_idle_channel_reactivation() {
        let mut aligner = MultiChannelWatermarkAligner::new(2, 2000, 1000);

        // Channel 0 reports at t=1000, so at t=2500 it is still within the 2000ms idle timeout
        // (the old t=0 made it idle too); only the never-updated channel 1 goes idle.
        aligner.update_watermark(0, 1000, 1000);
        aligner.mark_idle_channels(2500);
        assert!(aligner.channel_state(1).unwrap().idle);

        // New event on channel 1 reactivates it
        let report = aligner.update_watermark(1, 1500, 2600);
        let ch1 = aligner.channel_state(1).unwrap();
        assert!(!ch1.idle);
        assert_eq!(report.active_channels, 2);
        assert_eq!(report.aligned_watermark, 1000); // min(1000, 1500)
    }

    #[test]
    fn test_drift_pause_and_resume() {
        let mut aligner = MultiChannelWatermarkAligner::new(2, 10_000, 1000);

        aligner.update_watermark(0, 1000, 0);
        aligner.update_watermark(1, 1000, 0);
        assert_eq!(aligner.aligned_watermark(), 1000);

        // Channel 0 advances to 2500 (drift is 1500ms > max_drift 1000ms) -> pause channel 0
        let r1 = aligner.update_watermark(0, 2500, 100);
        assert_eq!(r1.paused_channels, 1);
        assert!(aligner.should_pause_channel(0));
        assert!(!aligner.should_pause_channel(1));
        assert_eq!(aligner.paused_channels(), vec![0]);

        // Channel 1 catches up to 2000 -> aligned watermark becomes 2000 -> drift is now 500ms <= 1000ms -> unpause
        let r2 = aligner.update_watermark(1, 2000, 200);
        assert_eq!(r2.aligned_watermark, 2000);
        assert_eq!(r2.paused_channels, 0);
        assert!(!aligner.should_pause_channel(0));
        assert!(!aligner.should_pause_channel(1));
    }

    #[test]
    fn test_inter_channel_skew_calculation() {
        let mut aligner = MultiChannelWatermarkAligner::new(3, 5000, 1000);

        assert_eq!(aligner.inter_channel_skew_ms(), 0);

        aligner.update_watermark(0, 1000, 10);
        assert_eq!(aligner.inter_channel_skew_ms(), 0); // only 1 channel reported

        aligner.update_watermark(1, 1400, 10);
        assert_eq!(aligner.inter_channel_skew_ms(), 400); // 1400 - 1000

        aligner.update_watermark(2, 2200, 10);
        assert_eq!(aligner.inter_channel_skew_ms(), 1200); // 2200 - 1000

        // If channel 0 is marked idle, skew is between remaining active channels (2200 - 1400 = 800)
        aligner.set_channel_idle(0, true);
        assert_eq!(aligner.inter_channel_skew_ms(), 800);
    }

    #[test]
    fn test_out_of_bounds_and_disabled_drift() {
        let mut aligner = MultiChannelWatermarkAligner::new(2, 0, 0); // idle timeout and drift pausing disabled

        // Updating an invalid channel does not panic
        let report = aligner.update_watermark(99, 1000, 100);
        assert!(!report.advanced);
        assert_eq!(aligner.channel_state(99), None);
        assert!(!aligner.should_pause_channel(99));

        // When max_drift_ms <= 0, no channels are ever paused
        aligner.update_watermark(0, 1000, 100);
        aligner.update_watermark(1, 100_000, 100);
        assert_eq!(aligner.aligned_watermark(), 1000);
        assert!(!aligner.should_pause_channel(1));
    }

    #[test]
    fn test_explicit_idle_and_reset() {
        let mut aligner = MultiChannelWatermarkAligner::new(2, 5000, 1000);

        aligner.update_watermark(0, 1000, 10);
        aligner.update_watermark(1, 1000, 10);

        aligner.mark_channel_idle(1);
        assert!(aligner.channel_state(1).unwrap().idle);

        aligner.mark_channel_active(1);
        assert!(!aligner.channel_state(1).unwrap().idle);

        aligner.reset();
        assert_eq!(aligner.aligned_watermark(), i64::MIN);
        for ch in aligner.channel_states() {
            assert_eq!(ch.watermark, i64::MIN);
            assert_eq!(ch.updates_count, 0);
            assert!(!ch.idle);
            assert!(!ch.paused_by_drift);
        }
    }
}
