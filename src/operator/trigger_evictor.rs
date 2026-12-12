//! Trigger and Evictor subsystem for windowed stream operations.
//!
//! Provides fine-grained window lifecycle control:
//! - [`TriggerAction`]: Actions resulting from trigger evaluation (`Continue`, `Fire`, `Purge`, `FireAndPurge`).
//! - [`TriggerSpec`]: Declarative trigger conditions (event-time, count, delta thresholds, composite triggers).
//! - [`EvictorSpec`]: Policies for retaining or pruning elements before or after trigger evaluation.
//! - [`TriggeredWindowPane`]: Stateful window pane combining triggers and pre/post evictors.

use std::fmt::Debug;

/// Represents the action to be taken on a window pane when a trigger evaluates.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum TriggerAction {
    /// No action is taken; continue accumulating elements.
    Continue,
    /// Fire the window pane (emit accumulated elements), retaining pane state.
    Fire,
    /// Purge accumulated elements from the pane without firing.
    Purge,
    /// Fire the window pane (emit elements) and immediately purge the pane state.
    FireAndPurge,
}

impl TriggerAction {
    /// Returns true if this action dictates firing window contents.
    #[inline]
    pub fn is_fire(&self) -> bool {
        matches!(self, TriggerAction::Fire | TriggerAction::FireAndPurge)
    }

    /// Returns true if this action dictates purging window contents.
    #[inline]
    pub fn is_purge(&self) -> bool {
        matches!(self, TriggerAction::Purge | TriggerAction::FireAndPurge)
    }

    /// Merges two actions together:
    /// - If either fires, the result fires.
    /// - If either purges, the result purges.
    #[inline]
    pub fn merge(self, other: TriggerAction) -> TriggerAction {
        let fire = self.is_fire() || other.is_fire();
        let purge = self.is_purge() || other.is_purge();
        match (fire, purge) {
            (true, true) => TriggerAction::FireAndPurge,
            (true, false) => TriggerAction::Fire,
            (false, true) => TriggerAction::Purge,
            (false, false) => TriggerAction::Continue,
        }
    }
}

/// Specification of trigger policies that determine when a window pane fires or purges.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TriggerSpec {
    /// Fires when the watermark passes the window end timestamp.
    EventTime,
    /// Fires when the accumulated element count reaches or exceeds `usize`.
    Count(usize),
    /// Fires when the absolute delta between current element and first element reaches or exceeds threshold.
    DeltaThreshold(i64),
    /// Fires and purges when element count reaches `usize`.
    PurgingCount(usize),
    /// Fires periodically as the watermark advances by intervals of `interval_ms`.
    ContinuousEventTime { interval_ms: i64 },
    /// Composite trigger: all sub-triggers must produce a non-continue action.
    All(Vec<TriggerSpec>),
    /// Composite trigger: any sub-trigger producing a non-continue action activates.
    Any(Vec<TriggerSpec>),
}

impl TriggerSpec {
    /// Evaluates the trigger against current window metrics.
    ///
    /// # Arguments
    /// * `elem_count` - Number of elements currently in the pane.
    /// * `delta_from_first` - Difference between the current element and the first element in the pane.
    /// * `watermark` - Current event-time watermark.
    /// * `window_end` - End timestamp of the window pane.
    pub fn evaluate(
        &self,
        elem_count: usize,
        delta_from_first: i64,
        watermark: i64,
        window_end: i64,
    ) -> TriggerAction {
        match self {
            TriggerSpec::EventTime => {
                if watermark >= window_end {
                    TriggerAction::Fire
                } else {
                    TriggerAction::Continue
                }
            }
            TriggerSpec::Count(threshold) => {
                if *threshold > 0 && elem_count >= *threshold {
                    TriggerAction::Fire
                } else {
                    TriggerAction::Continue
                }
            }
            TriggerSpec::PurgingCount(threshold) => {
                if *threshold > 0 && elem_count >= *threshold {
                    TriggerAction::FireAndPurge
                } else {
                    TriggerAction::Continue
                }
            }
            TriggerSpec::DeltaThreshold(threshold) => {
                if delta_from_first.abs() >= *threshold {
                    TriggerAction::Fire
                } else {
                    TriggerAction::Continue
                }
            }
            TriggerSpec::ContinuousEventTime { interval_ms } => {
                if watermark >= window_end
                    || (*interval_ms > 0 && watermark > 0 && (watermark % *interval_ms == 0))
                {
                    TriggerAction::Fire
                } else {
                    TriggerAction::Continue
                }
            }
            TriggerSpec::All(specs) => {
                if specs.is_empty() {
                    return TriggerAction::Continue;
                }
                let mut merged = TriggerAction::Continue;
                for spec in specs {
                    let action = spec.evaluate(elem_count, delta_from_first, watermark, window_end);
                    if action == TriggerAction::Continue {
                        return TriggerAction::Continue;
                    }
                    merged = merged.merge(action);
                }
                merged
            }
            TriggerSpec::Any(specs) => {
                let mut merged = TriggerAction::Continue;
                for spec in specs {
                    let action = spec.evaluate(elem_count, delta_from_first, watermark, window_end);
                    if action != TriggerAction::Continue {
                        merged = merged.merge(action);
                    }
                }
                merged
            }
        }
    }
}

/// Eviction specification for discarding elements before or after window firing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EvictorSpec {
    /// Keeps only the most recent `usize` elements in the pane.
    KeepLastCount(usize),
    /// Keeps elements within `reference_ts - KeepRecentTimeMs ..= reference_ts`.
    KeepRecentTimeMs(i64),
    /// Drops any element whose value or timestamp falls outside `[min_val, max_val]`.
    DropOutliers { min_val: i64, max_val: i64 },
}

impl EvictorSpec {
    /// Evicts elements from the provided vector according to the policy.
    /// Returns the number of evicted elements.
    pub fn evict<T>(&self, elements: &mut Vec<(i64, T)>, reference_ts: i64) -> usize {
        let initial_len = elements.len();
        match self {
            EvictorSpec::KeepLastCount(count) => {
                if elements.len() > *count {
                    let to_remove = elements.len() - *count;
                    elements.drain(0..to_remove);
                }
            }
            EvictorSpec::KeepRecentTimeMs(max_age) => {
                if *max_age >= 0 {
                    let cutoff = reference_ts.saturating_sub(*max_age);
                    elements.retain(|(ts, _)| *ts >= cutoff);
                }
            }
            EvictorSpec::DropOutliers { min_val, max_val } => {
                elements.retain(|(metric, _)| *metric >= *min_val && *metric <= *max_val);
            }
        }
        initial_len.saturating_sub(elements.len())
    }
}

/// A triggered and evicting window pane that manages elements and firing lifecycle.
#[derive(Debug, Clone)]
pub struct TriggeredWindowPane<T> {
    /// Window start timestamp (inclusive).
    pub window_start: i64,
    /// Window end timestamp (exclusive).
    pub window_end: i64,
    /// Trigger specification controlling firing decisions.
    pub trigger: TriggerSpec,
    /// Optional pre-evictor executed on element ingestion.
    pub pre_evictor: Option<EvictorSpec>,
    /// Optional post-evictor executed after firing.
    pub post_evictor: Option<EvictorSpec>,
    /// Buffer of elements currently stored in this pane: (timestamp_or_metric, value).
    pub elements: Vec<(i64, T)>,
    first_ts: Option<i64>,
}

impl<T> TriggeredWindowPane<T> {
    /// Creates a new `TriggeredWindowPane` with the given bounds and trigger.
    pub fn new(window_start: i64, window_end: i64, trigger: TriggerSpec) -> Self {
        Self {
            window_start,
            window_end,
            trigger,
            pre_evictor: None,
            post_evictor: None,
            elements: Vec::new(),
            first_ts: None,
        }
    }

    /// Attaches a pre-evictor to this window pane.
    pub fn with_pre_evictor(mut self, evictor: EvictorSpec) -> Self {
        self.pre_evictor = Some(evictor);
        self
    }

    /// Attaches a post-evictor to this window pane.
    pub fn with_post_evictor(mut self, evictor: EvictorSpec) -> Self {
        self.post_evictor = Some(evictor);
        self
    }

    /// Returns the number of buffered elements.
    #[inline]
    pub fn len(&self) -> usize {
        self.elements.len()
    }

    /// Returns true if the pane buffer is empty.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.elements.is_empty()
    }
}

impl<T: Clone> TriggeredWindowPane<T> {
    /// Ingests a new element into the pane, running pre-eviction, trigger evaluation,
    /// and post-eviction if fired.
    ///
    /// # Arguments
    /// * `ts` - Element timestamp or key metric.
    /// * `delta` - External delta metric (if 0, internally computed from first seen timestamp).
    /// * `val` - Element payload value.
    /// * `watermark` - Current event-time watermark.
    pub fn on_element(
        &mut self,
        ts: i64,
        delta: i64,
        val: T,
        watermark: i64,
    ) -> Option<Vec<(i64, T)>> {
        if self.first_ts.is_none() {
            self.first_ts = Some(ts);
        }

        // Buffer the element
        self.elements.push((ts, val));

        // Execute pre-evictor if configured
        if let Some(ref evictor) = self.pre_evictor {
            evictor.evict(&mut self.elements, ts);
        }

        let delta_from_first = if delta != 0 {
            delta
        } else {
            self.first_ts.map(|f| ts - f).unwrap_or(0)
        };

        let action = self.trigger.evaluate(
            self.elements.len(),
            delta_from_first,
            watermark,
            self.window_end,
        );

        self.handle_action(action, ts)
    }

    /// Evaluates the trigger against a watermark advancement.
    pub fn on_watermark(&mut self, watermark: i64) -> Option<Vec<(i64, T)>> {
        let delta_from_first = self
            .elements
            .last()
            .map(|(last_ts, _)| self.first_ts.map(|f| last_ts - f).unwrap_or(0))
            .unwrap_or(0);

        let action = self.trigger.evaluate(
            self.elements.len(),
            delta_from_first,
            watermark,
            self.window_end,
        );

        self.handle_action(action, watermark)
    }

    fn handle_action(&mut self, action: TriggerAction, reference_ts: i64) -> Option<Vec<(i64, T)>> {
        match action {
            TriggerAction::Continue => None,
            TriggerAction::Fire => {
                let fired = self.elements.clone();
                if let Some(ref evictor) = self.post_evictor {
                    evictor.evict(&mut self.elements, reference_ts);
                }
                Some(fired)
            }
            TriggerAction::Purge => {
                self.elements.clear();
                self.first_ts = None;
                None
            }
            TriggerAction::FireAndPurge => {
                let fired = std::mem::take(&mut self.elements);
                self.first_ts = None;
                Some(fired)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_trigger_action_predicates_and_merge() {
        assert!(!TriggerAction::Continue.is_fire());
        assert!(!TriggerAction::Continue.is_purge());

        assert!(TriggerAction::Fire.is_fire());
        assert!(!TriggerAction::Fire.is_purge());

        assert!(!TriggerAction::Purge.is_fire());
        assert!(TriggerAction::Purge.is_purge());

        assert!(TriggerAction::FireAndPurge.is_fire());
        assert!(TriggerAction::FireAndPurge.is_purge());

        assert_eq!(
            TriggerAction::Fire.merge(TriggerAction::Purge),
            TriggerAction::FireAndPurge
        );
        assert_eq!(
            TriggerAction::Continue.merge(TriggerAction::Fire),
            TriggerAction::Fire
        );
        assert_eq!(
            TriggerAction::Continue.merge(TriggerAction::Continue),
            TriggerAction::Continue
        );
    }

    #[test]
    fn test_trigger_spec_event_time() {
        let spec = TriggerSpec::EventTime;
        assert_eq!(spec.evaluate(5, 0, 99, 100), TriggerAction::Continue);
        assert_eq!(spec.evaluate(5, 0, 100, 100), TriggerAction::Fire);
        assert_eq!(spec.evaluate(5, 0, 150, 100), TriggerAction::Fire);
    }

    #[test]
    fn test_trigger_spec_count_and_purging_count() {
        let count_trigger = TriggerSpec::Count(3);
        assert_eq!(
            count_trigger.evaluate(2, 0, 0, 100),
            TriggerAction::Continue
        );
        assert_eq!(count_trigger.evaluate(3, 0, 0, 100), TriggerAction::Fire);

        let purging_trigger = TriggerSpec::PurgingCount(4);
        assert_eq!(
            purging_trigger.evaluate(3, 0, 0, 100),
            TriggerAction::Continue
        );
        assert_eq!(
            purging_trigger.evaluate(4, 0, 0, 100),
            TriggerAction::FireAndPurge
        );
    }

    #[test]
    fn test_trigger_spec_delta_threshold() {
        let delta_trigger = TriggerSpec::DeltaThreshold(50);
        assert_eq!(
            delta_trigger.evaluate(1, 30, 0, 100),
            TriggerAction::Continue
        );
        assert_eq!(delta_trigger.evaluate(2, 50, 0, 100), TriggerAction::Fire);
        assert_eq!(delta_trigger.evaluate(3, -60, 0, 100), TriggerAction::Fire);
    }

    #[test]
    fn test_trigger_spec_continuous_event_time() {
        let continuous = TriggerSpec::ContinuousEventTime { interval_ms: 10 };
        assert_eq!(continuous.evaluate(1, 0, 5, 100), TriggerAction::Continue);
        assert_eq!(continuous.evaluate(1, 0, 10, 100), TriggerAction::Fire);
        assert_eq!(continuous.evaluate(1, 0, 20, 100), TriggerAction::Fire);
        assert_eq!(continuous.evaluate(1, 0, 105, 100), TriggerAction::Fire);
    }

    #[test]
    fn test_trigger_spec_composite_all() {
        let all_spec =
            TriggerSpec::All(vec![TriggerSpec::Count(2), TriggerSpec::DeltaThreshold(20)]);
        assert_eq!(all_spec.evaluate(1, 10, 0, 100), TriggerAction::Continue);
        assert_eq!(all_spec.evaluate(2, 10, 0, 100), TriggerAction::Continue);
        assert_eq!(all_spec.evaluate(1, 25, 0, 100), TriggerAction::Continue);
        assert_eq!(all_spec.evaluate(2, 25, 0, 100), TriggerAction::Fire);
    }

    #[test]
    fn test_trigger_spec_composite_any() {
        let any_spec = TriggerSpec::Any(vec![TriggerSpec::Count(5), TriggerSpec::PurgingCount(10)]);
        assert_eq!(any_spec.evaluate(3, 0, 0, 100), TriggerAction::Continue);
        assert_eq!(any_spec.evaluate(5, 0, 0, 100), TriggerAction::Fire);
        assert_eq!(
            any_spec.evaluate(10, 0, 0, 100),
            TriggerAction::FireAndPurge
        );
    }

    #[test]
    fn test_evictor_keep_last_count() {
        let evictor = EvictorSpec::KeepLastCount(2);
        let mut items = vec![(10, "a"), (20, "b"), (30, "c"), (40, "d")];
        let removed = evictor.evict(&mut items, 40);
        assert_eq!(removed, 2);
        assert_eq!(items, vec![(30, "c"), (40, "d")]);
    }

    #[test]
    fn test_evictor_keep_recent_time_and_outliers() {
        let time_evictor = EvictorSpec::KeepRecentTimeMs(50);
        let mut items = vec![(100, 1), (140, 2), (160, 3)];
        let evicted = time_evictor.evict(&mut items, 200);
        // cutoff = 200 - 50 = 150, so both (100, _) and (140, _) are evicted.
        assert_eq!(evicted, 2);
        assert_eq!(items, vec![(160, 3)]);

        let outlier_evictor = EvictorSpec::DropOutliers {
            min_val: 10,
            max_val: 50,
        };
        let mut outlier_items = vec![(5, "x"), (25, "y"), (60, "z")];
        let dropped = outlier_evictor.evict(&mut outlier_items, 0);
        assert_eq!(dropped, 2);
        assert_eq!(outlier_items, vec![(25, "y")]);
    }

    #[test]
    fn test_triggered_window_pane_lifecycle() {
        let mut pane = TriggeredWindowPane::new(0, 100, TriggerSpec::Count(2))
            .with_pre_evictor(EvictorSpec::DropOutliers {
                min_val: 0,
                max_val: 1000,
            })
            .with_post_evictor(EvictorSpec::KeepLastCount(1));

        let res1 = pane.on_element(10, 0, "elem1", 0);
        assert!(res1.is_none());
        assert_eq!(pane.len(), 1);

        let res2 = pane.on_element(20, 0, "elem2", 0);
        assert!(res2.is_some());
        let fired = res2.unwrap();
        assert_eq!(fired.len(), 2);
        // Post-evictor kept last 1
        assert_eq!(pane.len(), 1);

        // Watermark advance triggering
        pane.trigger = TriggerSpec::EventTime;
        let wm_fire = pane.on_watermark(100);
        assert!(wm_fire.is_some());
    }
}
