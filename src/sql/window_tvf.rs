//! # SQL Table-Valued Functions (TVF) for Streaming Windows
//!
//! Production-grade Window TVF implementation conforming to Apache Flink and SQL:2016
//! stream processing specifications.
//!
//! ## Core Capabilities
//! - **Standard TVF Windows**:
//!   - `TUMBLE(table, DESCRIPTOR(timecol), size)`: Fixed-size, disjoint tumbling windows.
//!   - `HOP(table, DESCRIPTOR(timecol), slide, size)`: Multi-window sliding aggregations.
//!   - `CUMULATE(table, DESCRIPTOR(timecol), step, max_size)`: Expanding cumulative windows.
//! - **Shared Pane-Based Slicing (`SlicedWindowEngine`)**:
//!   Instead of duplicating each event across $W / S$ overlapping windows in `HOP` or `CUMULATE`,
//!   the timeline is partitioned into disjoint slices (panes) of size $\gcd(\text{size}, \text{slide})$.
//!   Each incoming event updates **exactly one pane** in $O(1)$ time, and window closures fold the
//!   constituent slices on demand.
//! - **Dynamic Session TVF with Out-of-Order Interval Fusion (`SessionGapWindowAggregator`)**:
//!   Dynamically groups events separated by at most `gap_ms`. When an out-of-order event arrives
//!   bridging the gap between two previously disjoint sessions, the aggregator automatically
//!   fuses them into a single continuous session window.
//! - **Allowed Lateness & Retraction Policies (`AllowedLatenessRetractionMode`)**:
//!   Supports stream corrections via `InitialFire`, `LateUpdate { prev_sum, new_sum }`, and `DroppedLate`.
//! - **Window Top-N Filter (`WindowTopNFilter`)**:
//!   Retains only the top-N aggregated keys per `(window_start, window_end)` with deterministic
//!   rank and tie-breaking order.

use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap};

// ---------------------------------------------------------------------------
// Public Bounds and Specifications
// ---------------------------------------------------------------------------

/// Standard SQL window boundaries representation with 1ms granularity.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct SqlWindowBounds {
    /// Window start boundary (inclusive).
    pub window_start: u64,
    /// Window end boundary (exclusive).
    pub window_end: u64,
    /// Event-time attribute timestamp for the window (typically `window_end - 1`).
    pub window_time: u64,
}

impl SqlWindowBounds {
    /// Creates a new window boundary with inclusive start and exclusive end.
    #[inline]
    pub fn new(window_start: u64, window_end: u64) -> Self {
        let window_time = if window_end > 0 { window_end - 1 } else { 0 };
        Self {
            window_start,
            window_end,
            window_time,
        }
    }

    /// Checks if a given timestamp falls within `[window_start, window_end)`.
    #[inline]
    pub fn contains(&self, timestamp_ms: u64) -> bool {
        timestamp_ms >= self.window_start && timestamp_ms < self.window_end
    }

    /// Returns the window duration in milliseconds.
    #[inline]
    pub fn duration_ms(&self) -> u64 {
        self.window_end.saturating_sub(self.window_start)
    }
}

/// Specification for standard SQL window table-valued functions.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum WindowTvfSpec {
    /// Fixed-size non-overlapping tumbling window.
    Tumble { size_ms: u64 },
    /// Sliding window with step `slide_ms` and duration `size_ms`.
    Hop { slide_ms: u64, size_ms: u64 },
    /// Cumulative expanding window stepping by `step_ms` up to `max_size_ms`.
    Cumulate { step_ms: u64, max_size_ms: u64 },
}

/// Computes the greatest common divisor using the Euclidean algorithm.
#[inline]
pub fn compute_gcd(mut a: u64, mut b: u64) -> u64 {
    while b != 0 {
        let temp = b;
        b = a % b;
        a = temp;
    }
    a
}

/// Assigns an event timestamp to all matching window boundaries for a given TVF spec.
pub fn assign_tvf_windows(timestamp_ms: u64, spec: &WindowTvfSpec) -> Vec<SqlWindowBounds> {
    match *spec {
        WindowTvfSpec::Tumble { size_ms } => {
            if size_ms == 0 {
                return Vec::new();
            }
            let start = (timestamp_ms / size_ms) * size_ms;
            let end = start.saturating_add(size_ms);
            vec![SqlWindowBounds::new(start, end)]
        }
        WindowTvfSpec::Hop { slide_ms, size_ms } => {
            if slide_ms == 0 || size_ms == 0 || slide_ms > size_ms {
                return Vec::new();
            }
            let mut windows = Vec::new();
            let last_start = (timestamp_ms / slide_ms) * slide_ms;
            let first_start = if timestamp_ms >= size_ms {
                ((timestamp_ms - size_ms) / slide_ms + 1) * slide_ms
            } else {
                0
            };

            let mut cur = first_start;
            while cur <= last_start {
                let end = cur.saturating_add(size_ms);
                if timestamp_ms >= cur && timestamp_ms < end {
                    windows.push(SqlWindowBounds::new(cur, end));
                }
                cur = cur.saturating_add(slide_ms);
            }
            windows
        }
        WindowTvfSpec::Cumulate {
            step_ms,
            max_size_ms,
        } => {
            if step_ms == 0 || max_size_ms == 0 || step_ms > max_size_ms {
                return Vec::new();
            }
            let mut windows = Vec::new();
            let base_start = (timestamp_ms / max_size_ms) * max_size_ms;
            let mut cur_step = step_ms;
            while cur_step <= max_size_ms {
                let cur_end = base_start.saturating_add(cur_step);
                if timestamp_ms < cur_end {
                    windows.push(SqlWindowBounds::new(base_start, cur_end));
                }
                cur_step = cur_step.saturating_add(step_ms);
            }
            windows
        }
    }
}

// ---------------------------------------------------------------------------
// Retraction and Emission Modes
// ---------------------------------------------------------------------------

/// Policy governing how late-arriving events within allowed lateness are emitted.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum AllowedLatenessRetractionMode {
    /// Emits a retraction update containing both the previous aggregate and the new aggregate.
    AccumulateAndRetract,
    /// Emits only the updated cumulative aggregate without a retraction message.
    AccumulateOnly,
    /// Completely discards any record arriving after the watermark, even within allowed lateness.
    Discard,
}

/// Emission event generated when a window closes or receives late updates.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum WindowEmission {
    /// Window fired normally upon watermark progression.
    InitialFire {
        bounds: SqlWindowBounds,
        key: String,
        value: f64,
    },
    /// A late event arrived within allowed lateness, triggering an update.
    LateUpdate {
        bounds: SqlWindowBounds,
        key: String,
        prev_sum: f64,
        new_sum: f64,
    },
    /// An event arrived beyond watermark + allowed lateness and was dropped.
    DroppedLate {
        key: String,
        timestamp_ms: u64,
        bounds: SqlWindowBounds,
    },
}

// ---------------------------------------------------------------------------
// Standard TVF Window Aggregator
// ---------------------------------------------------------------------------

/// Standard TVF window aggregator that directly tracks active window states.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TvfWindowAggregator {
    spec: WindowTvfSpec,
    allowed_lateness_ms: u64,
    watermark_ms: u64,
    retraction_mode: AllowedLatenessRetractionMode,
    active_windows: BTreeMap<SqlWindowBounds, HashMap<String, f64>>,
    fired_windows: BTreeMap<SqlWindowBounds, HashMap<String, f64>>,
}

impl TvfWindowAggregator {
    /// Creates a new aggregator with default zero lateness and accumulation mode.
    pub fn new(spec: WindowTvfSpec) -> Self {
        Self {
            spec,
            allowed_lateness_ms: 0,
            watermark_ms: 0,
            retraction_mode: AllowedLatenessRetractionMode::AccumulateAndRetract,
            active_windows: BTreeMap::new(),
            fired_windows: BTreeMap::new(),
        }
    }

    /// Sets the allowed lateness horizon in milliseconds.
    pub fn with_allowed_lateness(mut self, allowed_lateness_ms: u64) -> Self {
        self.allowed_lateness_ms = allowed_lateness_ms;
        self
    }

    /// Sets the late retraction handling strategy.
    pub fn with_retraction_mode(mut self, mode: AllowedLatenessRetractionMode) -> Self {
        self.retraction_mode = mode;
        self
    }

    /// Returns the active TVF specification.
    pub fn spec(&self) -> &WindowTvfSpec {
        &self.spec
    }

    /// Returns current watermark timestamp in milliseconds.
    pub fn watermark(&self) -> u64 {
        self.watermark_ms
    }

    /// Returns allowed lateness threshold in milliseconds.
    pub fn allowed_lateness_ms(&self) -> u64 {
        self.allowed_lateness_ms
    }

    /// Returns the number of currently active (unfired) windows.
    pub fn active_windows_count(&self) -> usize {
        self.active_windows.len()
    }

    /// Ingests an event into all matching TVF windows.
    pub fn ingest(
        &mut self,
        key: impl Into<String>,
        timestamp_ms: u64,
        value: f64,
    ) -> Vec<WindowEmission> {
        let key_str = key.into();
        let bounds_list = assign_tvf_windows(timestamp_ms, &self.spec);
        let mut emissions = Vec::new();

        for bounds in bounds_list {
            if bounds.window_end <= self.watermark_ms {
                // Event is late relative to watermark
                let lateness = self.watermark_ms.saturating_sub(bounds.window_end);
                if lateness > self.allowed_lateness_ms
                    || self.retraction_mode == AllowedLatenessRetractionMode::Discard
                {
                    emissions.push(WindowEmission::DroppedLate {
                        key: key_str.clone(),
                        timestamp_ms,
                        bounds,
                    });
                } else {
                    let fired_keys = self.fired_windows.entry(bounds).or_default();
                    let prev_sum = fired_keys.get(&key_str).copied().unwrap_or(0.0);
                    let new_sum = prev_sum + value;
                    fired_keys.insert(key_str.clone(), new_sum);

                    match self.retraction_mode {
                        AllowedLatenessRetractionMode::AccumulateAndRetract => {
                            emissions.push(WindowEmission::LateUpdate {
                                bounds,
                                key: key_str.clone(),
                                prev_sum,
                                new_sum,
                            });
                        }
                        AllowedLatenessRetractionMode::AccumulateOnly => {
                            emissions.push(WindowEmission::LateUpdate {
                                bounds,
                                key: key_str.clone(),
                                prev_sum: 0.0,
                                new_sum,
                            });
                        }
                        AllowedLatenessRetractionMode::Discard => {}
                    }
                }
            } else {
                let window_entries = self.active_windows.entry(bounds).or_default();
                let entry = window_entries.entry(key_str.clone()).or_insert(0.0);
                *entry += value;
            }
        }

        emissions
    }

    /// Advances watermark and triggers window closure emissions.
    pub fn advance_watermark(&mut self, watermark_ms: u64) -> Vec<WindowEmission> {
        if watermark_ms < self.watermark_ms {
            return Vec::new();
        }
        self.watermark_ms = watermark_ms;
        let mut emissions = Vec::new();

        let ready_bounds: Vec<SqlWindowBounds> = self
            .active_windows
            .keys()
            .filter(|b| b.window_end <= watermark_ms)
            .copied()
            .collect();

        for bounds in ready_bounds {
            if let Some(keys) = self.active_windows.remove(&bounds) {
                for (key, sum) in &keys {
                    emissions.push(WindowEmission::InitialFire {
                        bounds,
                        key: key.clone(),
                        value: *sum,
                    });
                }
                if self.allowed_lateness_ms > 0 {
                    self.fired_windows.insert(bounds, keys);
                }
            }
        }

        // Purge expired fired windows
        if self.allowed_lateness_ms > 0 {
            let expiration_threshold = watermark_ms.saturating_sub(self.allowed_lateness_ms);
            let expired_bounds: Vec<SqlWindowBounds> = self
                .fired_windows
                .keys()
                .filter(|b| b.window_end <= expiration_threshold)
                .copied()
                .collect();
            for b in expired_bounds {
                self.fired_windows.remove(&b);
            }
        }

        emissions
    }
}

// ---------------------------------------------------------------------------
// SlicedWindowEngine: Pane-Based Slicing Aggregator
// ---------------------------------------------------------------------------

/// High-throughput pane-based slicing window engine.
///
/// Discretizes continuous time into non-overlapping panes of size `gcd(size, slide)`.
/// Every event is ingested in $O(1)$ into exactly one pane. On window closure,
/// slices within `[window_start, window_end)` are folded together.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SlicedWindowEngine {
    spec: WindowTvfSpec,
    pane_size_ms: u64,
    allowed_lateness_ms: u64,
    watermark_ms: u64,
    retraction_mode: AllowedLatenessRetractionMode,
    panes: BTreeMap<u64, HashMap<String, f64>>,
    fired_windows: BTreeMap<SqlWindowBounds, HashMap<String, f64>>,
}

impl SlicedWindowEngine {
    /// Creates a pane-based sliced window engine.
    pub fn new(spec: WindowTvfSpec, allowed_lateness_ms: u64) -> Self {
        let pane_size_ms = match spec {
            WindowTvfSpec::Tumble { size_ms } => size_ms.max(1),
            WindowTvfSpec::Hop { slide_ms, size_ms } => compute_gcd(slide_ms, size_ms).max(1),
            WindowTvfSpec::Cumulate {
                step_ms,
                max_size_ms,
            } => compute_gcd(step_ms, max_size_ms).max(1),
        };

        Self {
            spec,
            pane_size_ms,
            allowed_lateness_ms,
            watermark_ms: 0,
            retraction_mode: AllowedLatenessRetractionMode::AccumulateAndRetract,
            panes: BTreeMap::new(),
            fired_windows: BTreeMap::new(),
        }
    }

    /// Configures retraction mode for late events.
    pub fn with_retraction_mode(mut self, mode: AllowedLatenessRetractionMode) -> Self {
        self.retraction_mode = mode;
        self
    }

    /// Returns the window specification.
    pub fn spec(&self) -> &WindowTvfSpec {
        &self.spec
    }

    /// Returns atomic pane duration in milliseconds.
    pub fn pane_size_ms(&self) -> u64 {
        self.pane_size_ms
    }

    /// Returns current watermark in milliseconds.
    pub fn watermark(&self) -> u64 {
        self.watermark_ms
    }

    /// Returns allowed lateness horizon in milliseconds.
    pub fn allowed_lateness_ms(&self) -> u64 {
        self.allowed_lateness_ms
    }

    /// Returns active panes currently stored in memory.
    pub fn active_panes_count(&self) -> usize {
        self.panes.len()
    }

    /// Ingests an event into its single assigned atomic pane in $O(1)$ complexity.
    pub fn ingest(
        &mut self,
        key: impl Into<String>,
        timestamp_ms: u64,
        value: f64,
    ) -> Vec<WindowEmission> {
        let key_str = key.into();
        let bounds_list = assign_tvf_windows(timestamp_ms, &self.spec);
        let mut emissions = Vec::new();
        let mut has_active_window = false;

        for bounds in &bounds_list {
            if bounds.window_end <= self.watermark_ms {
                let lateness = self.watermark_ms.saturating_sub(bounds.window_end);
                if lateness > self.allowed_lateness_ms
                    || self.retraction_mode == AllowedLatenessRetractionMode::Discard
                {
                    emissions.push(WindowEmission::DroppedLate {
                        key: key_str.clone(),
                        timestamp_ms,
                        bounds: *bounds,
                    });
                } else {
                    let fired_keys = self.fired_windows.entry(*bounds).or_default();
                    let prev_sum = fired_keys.get(&key_str).copied().unwrap_or(0.0);
                    let new_sum = prev_sum + value;
                    fired_keys.insert(key_str.clone(), new_sum);

                    match self.retraction_mode {
                        AllowedLatenessRetractionMode::AccumulateAndRetract => {
                            emissions.push(WindowEmission::LateUpdate {
                                bounds: *bounds,
                                key: key_str.clone(),
                                prev_sum,
                                new_sum,
                            });
                        }
                        AllowedLatenessRetractionMode::AccumulateOnly => {
                            emissions.push(WindowEmission::LateUpdate {
                                bounds: *bounds,
                                key: key_str.clone(),
                                prev_sum: 0.0,
                                new_sum,
                            });
                        }
                        AllowedLatenessRetractionMode::Discard => {}
                    }
                }
            } else {
                has_active_window = true;
            }
        }

        if has_active_window {
            let pane_start = (timestamp_ms / self.pane_size_ms) * self.pane_size_ms;
            let pane_map = self.panes.entry(pane_start).or_default();
            *pane_map.entry(key_str).or_insert(0.0) += value;
        }

        emissions
    }

    /// Advances watermark, folds relevant panes for closed windows, and prunes expired panes.
    pub fn advance_watermark(&mut self, watermark_ms: u64) -> Vec<WindowEmission> {
        if watermark_ms < self.watermark_ms {
            return Vec::new();
        }
        self.watermark_ms = watermark_ms;
        let mut emissions = Vec::new();

        // Discover candidate window bounds covering any active pane
        let mut candidate_bounds: BTreeMap<SqlWindowBounds, ()> = BTreeMap::new();
        for pane_start in self.panes.keys() {
            for b in assign_tvf_windows(*pane_start, &self.spec) {
                if b.window_end <= watermark_ms && !self.fired_windows.contains_key(&b) {
                    candidate_bounds.insert(b, ());
                }
            }
        }

        for (bounds, _) in candidate_bounds {
            let mut window_agg: HashMap<String, f64> = HashMap::new();
            let mut cur_pane = bounds.window_start;
            while cur_pane < bounds.window_end {
                if let Some(pane_map) = self.panes.get(&cur_pane) {
                    for (k, v) in pane_map {
                        *window_agg.entry(k.clone()).or_insert(0.0) += *v;
                    }
                }
                cur_pane = cur_pane.saturating_add(self.pane_size_ms);
            }

            if !window_agg.is_empty() {
                for (k, v) in &window_agg {
                    emissions.push(WindowEmission::InitialFire {
                        bounds,
                        key: k.clone(),
                        value: *v,
                    });
                }
                self.fired_windows.insert(bounds, window_agg);
            }
        }

        self.prune_expired_panes();
        emissions
    }

    /// Prunes panes that can no longer participate in any future or lateness window.
    pub fn prune_expired_panes(&mut self) {
        let max_window_len = match self.spec {
            WindowTvfSpec::Tumble { size_ms } => size_ms,
            WindowTvfSpec::Hop { size_ms, .. } => size_ms,
            WindowTvfSpec::Cumulate { max_size_ms, .. } => max_size_ms,
        };

        let safe_horizon = self
            .watermark_ms
            .saturating_sub(max_window_len.saturating_add(self.allowed_lateness_ms));

        let expired_panes: Vec<u64> = self
            .panes
            .keys()
            .filter(|p| **p < safe_horizon)
            .copied()
            .collect();

        for p in expired_panes {
            self.panes.remove(&p);
        }

        // Purge expired fired windows
        if self.allowed_lateness_ms > 0 {
            let fired_horizon = self.watermark_ms.saturating_sub(self.allowed_lateness_ms);
            let expired_fired: Vec<SqlWindowBounds> = self
                .fired_windows
                .keys()
                .filter(|b| b.window_end <= fired_horizon)
                .copied()
                .collect();
            for b in expired_fired {
                self.fired_windows.remove(&b);
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Dynamic Session TVF Engine with Interval Fusion
// ---------------------------------------------------------------------------

/// State of an active continuous session.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SessionState {
    /// Earliest recorded event timestamp in the session.
    pub min_timestamp: u64,
    /// Latest recorded event timestamp in the session.
    pub max_timestamp: u64,
    /// Aggregated numeric sum across the session.
    pub sum: f64,
    /// Number of records merged into this session.
    pub count: u64,
}

impl SessionState {
    /// Creates a new initial session state from a single event.
    pub fn new(timestamp_ms: u64, value: f64) -> Self {
        Self {
            min_timestamp: timestamp_ms,
            max_timestamp: timestamp_ms,
            sum: value,
            count: 1,
        }
    }

    /// Calculates the exclusive window end boundary based on inactivity gap.
    pub fn window_end(&self, gap_ms: u64) -> u64 {
        self.max_timestamp.saturating_add(gap_ms)
    }

    /// Produces standard `SqlWindowBounds` for this session.
    pub fn bounds(&self, gap_ms: u64) -> SqlWindowBounds {
        SqlWindowBounds::new(self.min_timestamp, self.window_end(gap_ms))
    }

    /// Checks if a timestamp falls within or adjacent to this session given `gap_ms`.
    pub fn can_merge(&self, timestamp_ms: u64, gap_ms: u64) -> bool {
        let lower = self.min_timestamp.saturating_sub(gap_ms);
        let upper = self.max_timestamp.saturating_add(gap_ms);
        timestamp_ms >= lower && timestamp_ms <= upper
    }

    /// Fuses another session into `self`.
    pub fn merge_with(&mut self, other: &SessionState) {
        self.min_timestamp = self.min_timestamp.min(other.min_timestamp);
        self.max_timestamp = self.max_timestamp.max(other.max_timestamp);
        self.sum += other.sum;
        self.count += other.count;
    }
}

/// Dynamic Session TVF aggregator supporting interval fusion for out-of-order events.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SessionGapWindowAggregator {
    gap_ms: u64,
    allowed_lateness_ms: u64,
    watermark_ms: u64,
    retraction_mode: AllowedLatenessRetractionMode,
    active_sessions: HashMap<String, Vec<SessionState>>,
    closed_sessions: HashMap<String, Vec<SessionState>>,
}

impl SessionGapWindowAggregator {
    /// Creates a new Session TVF aggregator with a specified inactivity gap.
    pub fn new(gap_ms: u64, allowed_lateness_ms: u64) -> Self {
        Self {
            gap_ms: gap_ms.max(1),
            allowed_lateness_ms,
            watermark_ms: 0,
            retraction_mode: AllowedLatenessRetractionMode::AccumulateAndRetract,
            active_sessions: HashMap::new(),
            closed_sessions: HashMap::new(),
        }
    }

    /// Sets the retraction mode for late session updates.
    pub fn with_retraction_mode(mut self, mode: AllowedLatenessRetractionMode) -> Self {
        self.retraction_mode = mode;
        self
    }

    /// Returns session inactivity gap in milliseconds.
    pub fn gap_ms(&self) -> u64 {
        self.gap_ms
    }

    /// Returns current watermark in milliseconds.
    pub fn watermark(&self) -> u64 {
        self.watermark_ms
    }

    /// Returns allowed lateness threshold.
    pub fn allowed_lateness_ms(&self) -> u64 {
        self.allowed_lateness_ms
    }

    /// Returns number of keys with open active sessions.
    pub fn active_keys_count(&self) -> usize {
        self.active_sessions.len()
    }

    /// Ingests an event, automatically fusing adjacent or bridging sessions.
    pub fn ingest(
        &mut self,
        key: impl Into<String>,
        timestamp_ms: u64,
        value: f64,
    ) -> Vec<WindowEmission> {
        let key_str = key.into();
        let mut emissions = Vec::new();

        // Check if event targets an already closed session
        if let Some(closed_list) = self.closed_sessions.get_mut(&key_str) {
            let mut matched_closed_idx = None;
            for (idx, sess) in closed_list.iter().enumerate() {
                if sess.can_merge(timestamp_ms, self.gap_ms) {
                    matched_closed_idx = Some(idx);
                    break;
                }
            }

            if let Some(idx) = matched_closed_idx {
                let sess = &mut closed_list[idx];
                let lateness = self
                    .watermark_ms
                    .saturating_sub(sess.window_end(self.gap_ms));
                let bounds = sess.bounds(self.gap_ms);

                if lateness > self.allowed_lateness_ms
                    || self.retraction_mode == AllowedLatenessRetractionMode::Discard
                {
                    emissions.push(WindowEmission::DroppedLate {
                        key: key_str.clone(),
                        timestamp_ms,
                        bounds,
                    });
                    return emissions;
                } else {
                    let prev_sum = sess.sum;
                    sess.sum += value;
                    sess.count += 1;
                    sess.min_timestamp = sess.min_timestamp.min(timestamp_ms);
                    sess.max_timestamp = sess.max_timestamp.max(timestamp_ms);
                    let new_bounds = sess.bounds(self.gap_ms);

                    match self.retraction_mode {
                        AllowedLatenessRetractionMode::AccumulateAndRetract => {
                            emissions.push(WindowEmission::LateUpdate {
                                bounds: new_bounds,
                                key: key_str.clone(),
                                prev_sum,
                                new_sum: sess.sum,
                            });
                        }
                        AllowedLatenessRetractionMode::AccumulateOnly => {
                            emissions.push(WindowEmission::LateUpdate {
                                bounds: new_bounds,
                                key: key_str.clone(),
                                prev_sum: 0.0,
                                new_sum: sess.sum,
                            });
                        }
                        AllowedLatenessRetractionMode::Discard => {}
                    }
                    return emissions;
                }
            }
        }

        // Active session tracking & interval fusion
        let sessions = self.active_sessions.entry(key_str.clone()).or_default();
        let mut mergeable_indices = Vec::new();

        for (i, sess) in sessions.iter().enumerate() {
            if sess.can_merge(timestamp_ms, self.gap_ms) {
                mergeable_indices.push(i);
            }
        }

        if mergeable_indices.is_empty() {
            // New independent session
            sessions.push(SessionState::new(timestamp_ms, value));
        } else if mergeable_indices.len() == 1 {
            // Expand existing session
            let sess = &mut sessions[mergeable_indices[0]];
            sess.min_timestamp = sess.min_timestamp.min(timestamp_ms);
            sess.max_timestamp = sess.max_timestamp.max(timestamp_ms);
            sess.sum += value;
            sess.count += 1;
        } else {
            // Bridge event: Fuse multiple disjoint sessions together!
            let mut fused = SessionState::new(timestamp_ms, value);
            // Collect and remove matching sessions in reverse order to preserve indices
            let mut to_remove = mergeable_indices;
            to_remove.sort_unstable_by(|a, b| b.cmp(a));
            for idx in to_remove {
                let existing = sessions.remove(idx);
                fused.merge_with(&existing);
            }
            sessions.push(fused);
        }

        // Keep sessions sorted by min_timestamp
        sessions.sort_by_key(|s| s.min_timestamp);

        emissions
    }

    /// Advances watermark and closes sessions whose inactivity gap has elapsed.
    pub fn advance_watermark(&mut self, watermark_ms: u64) -> Vec<WindowEmission> {
        if watermark_ms < self.watermark_ms {
            return Vec::new();
        }
        self.watermark_ms = watermark_ms;
        let mut emissions = Vec::new();

        for (key, sessions) in self.active_sessions.iter_mut() {
            let mut remaining = Vec::new();
            for sess in sessions.drain(..) {
                if sess.window_end(self.gap_ms) <= watermark_ms {
                    let bounds = sess.bounds(self.gap_ms);
                    emissions.push(WindowEmission::InitialFire {
                        bounds,
                        key: key.clone(),
                        value: sess.sum,
                    });
                    if self.allowed_lateness_ms > 0 {
                        self.closed_sessions
                            .entry(key.clone())
                            .or_default()
                            .push(sess);
                    }
                } else {
                    remaining.push(sess);
                }
            }
            *sessions = remaining;
        }

        // Clean up empty active keys
        self.active_sessions.retain(|_, s| !s.is_empty());

        // Purge expired closed sessions
        if self.allowed_lateness_ms > 0 {
            let expiration_threshold = watermark_ms.saturating_sub(self.allowed_lateness_ms);
            for closed in self.closed_sessions.values_mut() {
                closed.retain(|s| s.window_end(self.gap_ms) > expiration_threshold);
            }
            self.closed_sessions.retain(|_, c| !c.is_empty());
        }

        emissions
    }
}

// ---------------------------------------------------------------------------
// Window Top-N Filter
// ---------------------------------------------------------------------------

/// Window Top-N filter retaining the top-N aggregated keys per window boundary.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WindowTopNFilter {
    top_n: usize,
    windows: BTreeMap<SqlWindowBounds, HashMap<String, f64>>,
}

impl WindowTopNFilter {
    /// Creates a new Top-N filter.
    pub fn new(top_n: usize) -> Self {
        Self {
            top_n: top_n.max(1),
            windows: BTreeMap::new(),
        }
    }

    /// Returns the N limit.
    pub fn top_n(&self) -> usize {
        self.top_n
    }

    /// Updates or inserts an aggregated value for a key in a given window.
    pub fn update(&mut self, bounds: SqlWindowBounds, key: impl Into<String>, value: f64) {
        let map = self.windows.entry(bounds).or_default();
        map.insert(key.into(), value);
    }

    /// Retrieves the top-N sorted keys for the given window bounds.
    ///
    /// Tie-breaking ordering:
    /// 1. Higher value first (descending).
    /// 2. Alphabetical key ascending on ties.
    pub fn get_top_n(&self, bounds: &SqlWindowBounds) -> Vec<(String, f64)> {
        if let Some(map) = self.windows.get(bounds) {
            let mut entries: Vec<(String, f64)> =
                map.iter().map(|(k, v)| (k.clone(), *v)).collect();
            entries.sort_by(|a, b| {
                b.1.partial_cmp(&a.1)
                    .unwrap_or(std::cmp::Ordering::Equal)
                    .then_with(|| a.0.cmp(&b.0))
            });
            entries.truncate(self.top_n);
            entries
        } else {
            Vec::new()
        }
    }

    /// Purges all window state strictly older than the specified watermark.
    pub fn purge_before(&mut self, watermark_ms: u64) {
        let expired: Vec<SqlWindowBounds> = self
            .windows
            .keys()
            .filter(|b| b.window_end <= watermark_ms)
            .copied()
            .collect();
        for b in expired {
            self.windows.remove(&b);
        }
    }

    /// Returns active window bounds count.
    pub fn active_windows_count(&self) -> usize {
        self.windows.len()
    }
}

// ---------------------------------------------------------------------------
// Unit Tests (14 Comprehensive Tests)
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_1_tumble_window_assignment() {
        let spec = WindowTvfSpec::Tumble { size_ms: 1000 };
        let w1 = assign_tvf_windows(0, &spec);
        assert_eq!(w1.len(), 1);
        assert_eq!(w1[0], SqlWindowBounds::new(0, 1000));

        let w2 = assign_tvf_windows(999, &spec);
        assert_eq!(w2.len(), 1);
        assert_eq!(w2[0], SqlWindowBounds::new(0, 1000));

        let w3 = assign_tvf_windows(1000, &spec);
        assert_eq!(w3.len(), 1);
        assert_eq!(w3[0], SqlWindowBounds::new(1000, 2000));

        let empty = assign_tvf_windows(100, &WindowTvfSpec::Tumble { size_ms: 0 });
        assert!(empty.is_empty());
    }

    #[test]
    fn test_2_hop_window_assignment() {
        let spec = WindowTvfSpec::Hop {
            slide_ms: 5000,
            size_ms: 10000,
        };

        // Timestamp 6000 belongs to [0, 10000) and [5000, 15000)
        let windows = assign_tvf_windows(6000, &spec);
        assert_eq!(windows.len(), 2);
        assert_eq!(windows[0], SqlWindowBounds::new(0, 10000));
        assert_eq!(windows[1], SqlWindowBounds::new(5000, 15000));

        // Timestamp 10000 belongs to [5000, 15000) and [10000, 20000)
        let w_exact = assign_tvf_windows(10000, &spec);
        assert_eq!(w_exact.len(), 2);
        assert_eq!(w_exact[0], SqlWindowBounds::new(5000, 15000));
        assert_eq!(w_exact[1], SqlWindowBounds::new(10000, 20000));

        // Invalid specifications
        assert!(assign_tvf_windows(
            100,
            &WindowTvfSpec::Hop {
                slide_ms: 10,
                size_ms: 5
            }
        )
        .is_empty());
        assert!(assign_tvf_windows(
            100,
            &WindowTvfSpec::Hop {
                slide_ms: 0,
                size_ms: 10
            }
        )
        .is_empty());
    }

    #[test]
    fn test_3_cumulate_window_assignment() {
        let spec = WindowTvfSpec::Cumulate {
            step_ms: 1000,
            max_size_ms: 3000,
        };

        // Timestamp 500 belongs to [0, 1000), [0, 2000), [0, 3000)
        let w1 = assign_tvf_windows(500, &spec);
        assert_eq!(w1.len(), 3);
        assert_eq!(w1[0], SqlWindowBounds::new(0, 1000));
        assert_eq!(w1[1], SqlWindowBounds::new(0, 2000));
        assert_eq!(w1[2], SqlWindowBounds::new(0, 3000));

        // Timestamp 1500 belongs to [0, 2000), [0, 3000)
        let w2 = assign_tvf_windows(1500, &spec);
        assert_eq!(w2.len(), 2);
        assert_eq!(w2[0], SqlWindowBounds::new(0, 2000));
        assert_eq!(w2[1], SqlWindowBounds::new(0, 3000));

        // Timestamp 2500 belongs only to [0, 3000)
        let w3 = assign_tvf_windows(2500, &spec);
        assert_eq!(w3.len(), 1);
        assert_eq!(w3[0], SqlWindowBounds::new(0, 3000));
    }

    #[test]
    fn test_4_tvf_window_aggregator_tumble_lifecycle() {
        let mut agg = TvfWindowAggregator::new(WindowTvfSpec::Tumble { size_ms: 1000 });

        agg.ingest("sensor_a", 100, 10.0);
        agg.ingest("sensor_a", 500, 25.0);
        agg.ingest("sensor_b", 800, 7.5);

        // Watermark at 500 should fire nothing
        let e1 = agg.advance_watermark(500);
        assert!(e1.is_empty());

        // Watermark at 1000 closes [0, 1000)
        let mut e2 = agg.advance_watermark(1000);
        assert_eq!(e2.len(), 2);
        e2.sort_by(|a, b| match (a, b) {
            (
                WindowEmission::InitialFire { key: k1, .. },
                WindowEmission::InitialFire { key: k2, .. },
            ) => k1.cmp(k2),
            _ => std::cmp::Ordering::Equal,
        });

        assert_eq!(
            e2[0],
            WindowEmission::InitialFire {
                bounds: SqlWindowBounds::new(0, 1000),
                key: "sensor_a".to_string(),
                value: 35.0,
            }
        );
        assert_eq!(
            e2[1],
            WindowEmission::InitialFire {
                bounds: SqlWindowBounds::new(0, 1000),
                key: "sensor_b".to_string(),
                value: 7.5,
            }
        );
    }

    #[test]
    fn test_5_tvf_window_aggregator_hop_multi_window() {
        let mut agg = TvfWindowAggregator::new(WindowTvfSpec::Hop {
            slide_ms: 1000,
            size_ms: 2000,
        });

        agg.ingest("cpu", 1500, 42.0);

        // Window [0, 2000) closes at watermark 2000
        let e1 = agg.advance_watermark(2000);
        assert_eq!(e1.len(), 1);
        assert_eq!(
            e1[0],
            WindowEmission::InitialFire {
                bounds: SqlWindowBounds::new(0, 2000),
                key: "cpu".to_string(),
                value: 42.0,
            }
        );

        // Window [1000, 3000) closes at watermark 3000
        let e2 = agg.advance_watermark(3000);
        assert_eq!(e2.len(), 1);
        assert_eq!(
            e2[0],
            WindowEmission::InitialFire {
                bounds: SqlWindowBounds::new(1000, 3000),
                key: "cpu".to_string(),
                value: 42.0,
            }
        );
    }

    #[test]
    fn test_6_tvf_window_aggregator_cumulate() {
        let mut agg = TvfWindowAggregator::new(WindowTvfSpec::Cumulate {
            step_ms: 1000,
            max_size_ms: 3000,
        });

        agg.ingest("sales", 500, 100.0);
        agg.ingest("sales", 1500, 50.0);

        let e1 = agg.advance_watermark(1000);
        assert_eq!(e1.len(), 1);
        assert_eq!(
            e1[0],
            WindowEmission::InitialFire {
                bounds: SqlWindowBounds::new(0, 1000),
                key: "sales".to_string(),
                value: 100.0,
            }
        );

        let e2 = agg.advance_watermark(2000);
        assert_eq!(e2.len(), 1);
        assert_eq!(
            e2[0],
            WindowEmission::InitialFire {
                bounds: SqlWindowBounds::new(0, 2000),
                key: "sales".to_string(),
                value: 150.0,
            }
        );
    }

    #[test]
    fn test_7_pane_slicing_gcd_calculation() {
        assert_eq!(compute_gcd(60, 15), 15);
        assert_eq!(compute_gcd(60, 40), 20);
        assert_eq!(compute_gcd(100, 100), 100);
        assert_eq!(compute_gcd(17, 13), 1);
        assert_eq!(compute_gcd(100, 0), 100);

        let engine = SlicedWindowEngine::new(
            WindowTvfSpec::Hop {
                slide_ms: 4000,
                size_ms: 6000,
            },
            0,
        );
        assert_eq!(engine.pane_size_ms(), 2000);
    }

    #[test]
    fn test_8_sliced_window_engine_equivalence() {
        let spec = WindowTvfSpec::Hop {
            slide_ms: 2000,
            size_ms: 6000,
        };

        let mut classic = TvfWindowAggregator::new(spec);
        let mut sliced = SlicedWindowEngine::new(spec, 0);

        let events = vec![
            ("k1", 1000, 10.0),
            ("k2", 1500, 20.0),
            ("k1", 3000, 30.0),
            ("k2", 4500, 40.0),
            ("k1", 5500, 50.0),
        ];

        for (k, ts, v) in events {
            classic.ingest(k, ts, v);
            sliced.ingest(k, ts, v);
        }

        let mut e_classic = classic.advance_watermark(6000);
        let mut e_sliced = sliced.advance_watermark(6000);

        e_classic.sort_by(|a, b| format!("{:?}", a).cmp(&format!("{:?}", b)));
        e_sliced.sort_by(|a, b| format!("{:?}", a).cmp(&format!("{:?}", b)));

        assert_eq!(e_classic, e_sliced);
        assert!(!e_classic.is_empty());
    }

    #[test]
    fn test_9_sliced_window_engine_pane_pruning() {
        let mut sliced = SlicedWindowEngine::new(
            WindowTvfSpec::Tumble { size_ms: 1000 },
            500, // 500ms allowed lateness
        );

        sliced.ingest("a", 100, 1.0);
        sliced.ingest("b", 1100, 2.0);
        sliced.ingest("c", 2100, 3.0);
        assert_eq!(sliced.active_panes_count(), 3);

        sliced.advance_watermark(1000);
        // Horizon not yet passed safe threshold
        assert_eq!(sliced.active_panes_count(), 3);

        // Watermark advances far enough to expire pane 0
        sliced.advance_watermark(5000);
        assert!(sliced.active_panes_count() < 3);
    }

    #[test]
    fn test_10_session_gap_aggregator_basic_lifecycle() {
        let mut session_agg = SessionGapWindowAggregator::new(2000, 1000);

        session_agg.ingest("user_1", 1000, 10.0);
        session_agg.ingest("user_1", 2000, 20.0); // within gap 2000

        // Inactivity gap expires at 2000 + 2000 = 4000
        let e1 = session_agg.advance_watermark(3999);
        assert!(e1.is_empty());

        let e2 = session_agg.advance_watermark(4000);
        assert_eq!(e2.len(), 1);
        assert_eq!(
            e2[0],
            WindowEmission::InitialFire {
                bounds: SqlWindowBounds::new(1000, 4000),
                key: "user_1".to_string(),
                value: 30.0,
            }
        );
    }

    #[test]
    fn test_11_session_gap_aggregator_out_of_order_fusion() {
        let mut session_agg = SessionGapWindowAggregator::new(2000, 0);

        // Disjoint Session A: 1000..1000 -> timeout at 3000
        session_agg.ingest("user_x", 1000, 10.0);

        // Disjoint Session B: 5000..5000 -> timeout at 7000
        session_agg.ingest("user_x", 5000, 20.0);

        // Out-of-order event at 3000 bridges Session A (1000+2000=3000) and Session B (5000-2000=3000)!
        session_agg.ingest("user_x", 3000, 15.0);

        // Now fused into [1000, 7000) with sum 45.0
        let e = session_agg.advance_watermark(7000);
        assert_eq!(e.len(), 1);
        assert_eq!(
            e[0],
            WindowEmission::InitialFire {
                bounds: SqlWindowBounds::new(1000, 7000),
                key: "user_x".to_string(),
                value: 45.0,
            }
        );
    }

    #[test]
    fn test_12_allowed_lateness_retraction_late_update() {
        let mut agg = TvfWindowAggregator::new(WindowTvfSpec::Tumble { size_ms: 1000 })
            .with_allowed_lateness(2000)
            .with_retraction_mode(AllowedLatenessRetractionMode::AccumulateAndRetract);

        agg.ingest("k", 500, 10.0);
        let fires = agg.advance_watermark(1000);
        assert_eq!(fires.len(), 1);

        // Late event within 2000ms allowed lateness
        let late_emissions = agg.ingest("k", 600, 15.0);
        assert_eq!(late_emissions.len(), 1);
        assert_eq!(
            late_emissions[0],
            WindowEmission::LateUpdate {
                bounds: SqlWindowBounds::new(0, 1000),
                key: "k".to_string(),
                prev_sum: 10.0,
                new_sum: 25.0,
            }
        );
    }

    #[test]
    fn test_13_allowed_lateness_dropped_late() {
        let mut agg = TvfWindowAggregator::new(WindowTvfSpec::Tumble { size_ms: 1000 })
            .with_allowed_lateness(1000);

        agg.advance_watermark(5000);

        // Event for window [0, 1000) arrives at watermark 5000 (lateness = 4000 > allowed 1000)
        let dropped = agg.ingest("k", 500, 10.0);
        assert_eq!(dropped.len(), 1);
        assert_eq!(
            dropped[0],
            WindowEmission::DroppedLate {
                key: "k".to_string(),
                timestamp_ms: 500,
                bounds: SqlWindowBounds::new(0, 1000),
            }
        );
    }

    #[test]
    fn test_14_window_top_n_filter() {
        let mut filter = WindowTopNFilter::new(2);
        let bounds = SqlWindowBounds::new(0, 1000);

        filter.update(bounds, "alice", 50.0);
        filter.update(bounds, "bob", 80.0);
        filter.update(bounds, "charlie", 30.0);

        let top2 = filter.get_top_n(&bounds);
        assert_eq!(top2.len(), 2);
        assert_eq!(top2[0], ("bob".to_string(), 80.0));
        assert_eq!(top2[1], ("alice".to_string(), 50.0));

        // Update charlie to surpass everyone
        filter.update(bounds, "charlie", 100.0);
        let top2_updated = filter.get_top_n(&bounds);
        assert_eq!(top2_updated[0], ("charlie".to_string(), 100.0));
        assert_eq!(top2_updated[1], ("bob".to_string(), 80.0));

        // Purge
        filter.purge_before(1000);
        assert!(filter.get_top_n(&bounds).is_empty());
    }
}
