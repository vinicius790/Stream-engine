//! Complex Event Processing (CEP) engine for stream processing.
//!
//! Provides pattern definition, non-deterministic finite automaton (NFA) state
//! machine evaluation, contiguity constraints (Strict, Relaxed, NonDeterministicRelaxed),
//! time windowing (`within`), quantifiers (`times`), and skip strategies.

use std::collections::HashMap;
use std::fmt;
use std::hash::Hash;

/// Contiguity constraint between consecutive pattern steps.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub enum Contiguity {
    /// The next matching event must occur immediately after the previous one.
    /// Any intervening non-matching event terminates the partial match.
    #[default]
    Strict,
    /// Intervening non-matching events are skipped (relaxed contiguity).
    /// First matching event advances the partial match deterministically.
    Relaxed,
    /// Non-deterministic relaxed contiguity (`followed_by_any`).
    /// Intervening non-matching events are skipped, and all matching events
    /// branch into independent partial matches.
    NonDeterministicRelaxed,
}

/// Strategy for discarding partial matches after a successful match is detected.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub enum AfterMatchSkipStrategy {
    /// Keep all active partial matches (no pruning).
    #[default]
    NoSkip,
    /// Discard any active partial match that started on or before the last
    /// event timestamp of the emitted match.
    SkipPastLastEvent,
}

/// A single step in a CEP pattern specification.
pub struct PatternStep<T> {
    pub name: String,
    pub contiguity: Contiguity,
    pub min_times: usize,
    pub max_times: usize,
    pub predicate: Box<dyn Fn(&T) -> bool + Send + Sync>,
}

impl<T> fmt::Debug for PatternStep<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PatternStep")
            .field("name", &self.name)
            .field("contiguity", &self.contiguity)
            .field("min_times", &self.min_times)
            .field("max_times", &self.max_times)
            .finish()
    }
}

/// A declarative pattern specification for complex event processing.
pub struct CepPattern<T> {
    pub steps: Vec<PatternStep<T>>,
    pub within_ms: Option<i64>,
    pub skip_strategy: AfterMatchSkipStrategy,
}

impl<T> fmt::Debug for CepPattern<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CepPattern")
            .field("steps", &self.steps)
            .field("within_ms", &self.within_ms)
            .field("skip_strategy", &self.skip_strategy)
            .finish()
    }
}

impl<T> CepPattern<T> {
    /// Starts a new pattern with an initial starting step (Strict contiguity).
    pub fn begin(
        name: impl Into<String>,
        pred: impl Fn(&T) -> bool + Send + Sync + 'static,
    ) -> Self {
        Self {
            steps: vec![PatternStep {
                name: name.into(),
                contiguity: Contiguity::Strict,
                min_times: 1,
                max_times: 1,
                predicate: Box::new(pred),
            }],
            within_ms: None,
            skip_strategy: AfterMatchSkipStrategy::NoSkip,
        }
    }

    /// Appends a step with Strict contiguity (`next`).
    /// The matching event must appear immediately after the previous event.
    pub fn next(
        mut self,
        name: impl Into<String>,
        pred: impl Fn(&T) -> bool + Send + Sync + 'static,
    ) -> Self {
        self.steps.push(PatternStep {
            name: name.into(),
            contiguity: Contiguity::Strict,
            min_times: 1,
            max_times: 1,
            predicate: Box::new(pred),
        });
        self
    }

    /// Appends a step with Relaxed contiguity (`followed_by`).
    /// Intervening non-matching events are skipped.
    pub fn followed_by(
        mut self,
        name: impl Into<String>,
        pred: impl Fn(&T) -> bool + Send + Sync + 'static,
    ) -> Self {
        self.steps.push(PatternStep {
            name: name.into(),
            contiguity: Contiguity::Relaxed,
            min_times: 1,
            max_times: 1,
            predicate: Box::new(pred),
        });
        self
    }

    /// Appends a step with Non-Deterministic Relaxed contiguity (`followed_by_any`).
    /// Allows multiple alternative branching matches across incoming events.
    pub fn followed_by_any(
        mut self,
        name: impl Into<String>,
        pred: impl Fn(&T) -> bool + Send + Sync + 'static,
    ) -> Self {
        self.steps.push(PatternStep {
            name: name.into(),
            contiguity: Contiguity::NonDeterministicRelaxed,
            min_times: 1,
            max_times: 1,
            predicate: Box::new(pred),
        });
        self
    }

    /// Sets the repetition count for the most recently added pattern step.
    pub fn times(mut self, count: usize) -> Self {
        let count = count.max(1);
        if let Some(last) = self.steps.last_mut() {
            last.min_times = count;
            last.max_times = count;
        }
        self
    }

    /// Constrains the total duration between the first and last event of a match.
    pub fn within(mut self, duration_ms: i64) -> Self {
        self.within_ms = Some(duration_ms);
        self
    }

    /// Configures the discard policy after an event sequence matches.
    pub fn after_match_skip(mut self, strategy: AfterMatchSkipStrategy) -> Self {
        self.skip_strategy = strategy;
        self
    }
}

/// A matched event sequence for a given key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CepMatch<K, T> {
    pub key: K,
    pub events: Vec<(String, T, i64)>,
    pub start_ts: i64,
    pub end_ts: i64,
}

impl<K, T> CepMatch<K, T> {
    /// Returns the duration of the match in milliseconds.
    pub fn duration_ms(&self) -> i64 {
        self.end_ts.saturating_sub(self.start_ts)
    }

    /// Finds the first event value associated with a step name.
    pub fn get_event(&self, step_name: &str) -> Option<&T> {
        self.events
            .iter()
            .find(|(name, _, _)| name == step_name)
            .map(|(_, val, _)| val)
    }

    /// Returns all event values associated with a step name.
    pub fn get_events(&self, step_name: &str) -> Vec<&T> {
        self.events
            .iter()
            .filter(|(name, _, _)| name == step_name)
            .map(|(_, val, _)| val)
            .collect()
    }
}

/// Runtime metrics for the CEP operator.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct CepMetrics {
    pub events_processed: u64,
    pub matches_emitted: u64,
    pub timeouts_emitted: u64,
    pub active_partial_runs: usize,
}

/// An active partial pattern match under evaluation.
#[derive(Clone)]
struct PartialRun<T> {
    step_idx: usize,
    count_in_step: usize,
    events: Vec<(String, T, i64)>,
    start_ts: i64,
    last_ts: i64,
}

/// Stateful Complex Event Processing operator supporting keyed partitioning.
pub struct CepOperator<K: Eq + Hash + Clone, T: Clone> {
    pattern: CepPattern<T>,
    states: HashMap<K, Vec<PartialRun<T>>>,
    metrics: CepMetrics,
}

impl<K: Eq + Hash + Clone, T: Clone> CepOperator<K, T> {
    /// Creates a new CEP operator for the given pattern specification.
    pub fn new(pattern: CepPattern<T>) -> Self {
        Self {
            pattern,
            states: HashMap::new(),
            metrics: CepMetrics::default(),
        }
    }

    /// Ingests an event with key and timestamp.
    ///
    /// Returns a tuple of `(matches, timeouts)`:
    /// - `matches`: fully completed pattern matches emitted on this event.
    /// - `timeouts`: partial matches that exceeded `within_ms` duration constraint.
    #[allow(clippy::type_complexity)] // (matches, timeouts) pair kept as plain tuple for API stability
    pub fn process(
        &mut self,
        key: K,
        event: T,
        timestamp_ms: i64,
    ) -> (Vec<CepMatch<K, T>>, Vec<CepMatch<K, T>>) {
        self.metrics.events_processed += 1;
        let mut matches = Vec::new();
        let mut timeouts = Vec::new();

        if self.pattern.steps.is_empty() {
            return (matches, timeouts);
        }

        let active_runs = self.states.entry(key.clone()).or_default();

        // 1. Drain and check time-window expiration against existing partial runs
        let mut still_active = Vec::with_capacity(active_runs.len());
        for run in active_runs.drain(..) {
            if let Some(within) = self.pattern.within_ms {
                if timestamp_ms - run.start_ts > within {
                    self.metrics.timeouts_emitted += 1;
                    timeouts.push(CepMatch {
                        key: key.clone(),
                        events: run.events,
                        start_ts: run.start_ts,
                        end_ts: run.last_ts,
                    });
                    continue;
                }
            }
            still_active.push(run);
        }

        // 2. Evaluate existing runs against the incoming event
        let mut next_active = Vec::new();

        for run in still_active {
            let step = &self.pattern.steps[run.step_idx];
            let is_match = (step.predicate)(&event);

            if is_match {
                // Non-deterministic relaxed contiguity preserves the pre-match state
                if step.contiguity == Contiguity::NonDeterministicRelaxed {
                    next_active.push(run.clone());
                }

                let mut advanced = run;
                advanced
                    .events
                    .push((step.name.clone(), event.clone(), timestamp_ms));
                advanced.last_ts = timestamp_ms;
                advanced.count_in_step += 1;

                if advanced.count_in_step >= step.max_times {
                    advanced.step_idx += 1;
                    advanced.count_in_step = 0;
                }

                if advanced.step_idx >= self.pattern.steps.len() {
                    matches.push(CepMatch {
                        key: key.clone(),
                        events: advanced.events,
                        start_ts: advanced.start_ts,
                        end_ts: advanced.last_ts,
                    });
                } else {
                    next_active.push(advanced);
                }
            } else {
                match step.contiguity {
                    Contiguity::Strict => {
                        // Strict contiguity broken; partial run is terminated
                    }
                    Contiguity::Relaxed | Contiguity::NonDeterministicRelaxed => {
                        // Intervening event skipped; run remains active
                        next_active.push(run);
                    }
                }
            }
        }

        // 3. Evaluate starting step (Step 0) for initiating a new partial run
        let step0 = &self.pattern.steps[0];
        if (step0.predicate)(&event) {
            let mut new_run = PartialRun {
                step_idx: 0,
                count_in_step: 1,
                events: vec![(step0.name.clone(), event.clone(), timestamp_ms)],
                start_ts: timestamp_ms,
                last_ts: timestamp_ms,
            };

            if new_run.count_in_step >= step0.max_times {
                new_run.step_idx += 1;
                new_run.count_in_step = 0;
            }

            if new_run.step_idx >= self.pattern.steps.len() {
                matches.push(CepMatch {
                    key: key.clone(),
                    events: new_run.events,
                    start_ts: new_run.start_ts,
                    end_ts: new_run.last_ts,
                });
            } else {
                next_active.push(new_run);
            }
        }

        // 4. Enforce SkipPastLastEvent strategy if configured
        if self.pattern.skip_strategy == AfterMatchSkipStrategy::SkipPastLastEvent
            && !matches.is_empty()
        {
            let mut filtered_matches = Vec::new();
            let mut skip_cutoff: Option<i64> = None;

            for m in matches {
                let should_keep = match skip_cutoff {
                    Some(cutoff) => m.start_ts > cutoff,
                    None => true,
                };
                if should_keep {
                    skip_cutoff = Some(skip_cutoff.map_or(m.end_ts, |c| c.max(m.end_ts)));
                    filtered_matches.push(m);
                }
            }
            matches = filtered_matches;

            if let Some(cutoff) = skip_cutoff {
                next_active.retain(|r| r.start_ts > cutoff);
            }
        }

        self.metrics.matches_emitted += matches.len() as u64;

        if next_active.is_empty() {
            self.states.remove(&key);
        } else {
            self.states.insert(key, next_active);
        }

        self.metrics.active_partial_runs = self.states.values().map(|v| v.len()).sum();

        (matches, timeouts)
    }

    /// Advances watermark timestamp, timing out and returning any expired partial matches.
    pub fn advance_watermark(&mut self, watermark_ms: i64) -> Vec<CepMatch<K, T>> {
        let mut timeouts = Vec::new();
        let within = match self.pattern.within_ms {
            Some(w) => w,
            None => return timeouts,
        };

        let mut keys_to_remove = Vec::new();

        for (key, runs) in self.states.iter_mut() {
            let mut still_active = Vec::with_capacity(runs.len());
            for run in runs.drain(..) {
                if watermark_ms - run.start_ts > within {
                    self.metrics.timeouts_emitted += 1;
                    timeouts.push(CepMatch {
                        key: key.clone(),
                        events: run.events,
                        start_ts: run.start_ts,
                        end_ts: run.last_ts,
                    });
                } else {
                    still_active.push(run);
                }
            }
            *runs = still_active;
            if runs.is_empty() {
                keys_to_remove.push(key.clone());
            }
        }

        for k in keys_to_remove {
            self.states.remove(&k);
        }

        self.metrics.active_partial_runs = self.states.values().map(|v| v.len()).sum();

        timeouts
    }

    /// Returns current operator metrics snapshot.
    pub fn metrics(&self) -> CepMetrics {
        let mut m = self.metrics;
        m.active_partial_runs = self.states.values().map(|v| v.len()).sum();
        m
    }

    /// Reference to the underlying pattern definition.
    pub fn pattern(&self) -> &CepPattern<T> {
        &self.pattern
    }

    /// Clears all internal partial runs and state.
    pub fn clear(&mut self) {
        self.states.clear();
        self.metrics.active_partial_runs = 0;
    }

    /// Returns active partial runs count for a specific key.
    pub fn active_runs_for_key(&self, key: &K) -> usize {
        self.states.get(key).map_or(0, |runs| runs.len())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_strict_contiguity_success() {
        let pattern =
            CepPattern::begin("A", |e: &String| e == "A").next("B", |e: &String| e == "B");
        let mut op = CepOperator::new(pattern);

        let (m1, t1) = op.process("k1".to_string(), "A".to_string(), 100);
        assert!(m1.is_empty());
        assert!(t1.is_empty());

        let (m2, t2) = op.process("k1".to_string(), "B".to_string(), 200);
        assert_eq!(m2.len(), 1);
        assert!(t2.is_empty());
        assert_eq!(m2[0].start_ts, 100);
        assert_eq!(m2[0].end_ts, 200);
        assert_eq!(m2[0].events.len(), 2);
    }

    #[test]
    fn test_strict_contiguity_broken() {
        let pattern =
            CepPattern::begin("A", |e: &String| e == "A").next("B", |e: &String| e == "B");
        let mut op = CepOperator::new(pattern);

        op.process("k1".to_string(), "A".to_string(), 100);
        // Intervening event X breaks strict contiguity
        let (m, _) = op.process("k1".to_string(), "X".to_string(), 150);
        assert!(m.is_empty());

        let (m_b, _) = op.process("k1".to_string(), "B".to_string(), 200);
        assert!(
            m_b.is_empty(),
            "Strict contiguity should have discarded partial run"
        );
        assert_eq!(op.metrics().matches_emitted, 0);
    }

    #[test]
    fn test_relaxed_contiguity() {
        let pattern =
            CepPattern::begin("A", |e: &String| e == "A").followed_by("B", |e: &String| e == "B");
        let mut op = CepOperator::new(pattern);

        op.process("k1".to_string(), "A".to_string(), 100);
        op.process("k1".to_string(), "X".to_string(), 150);
        let (m, _) = op.process("k1".to_string(), "B".to_string(), 200);

        assert_eq!(m.len(), 1);
        assert_eq!(m[0].events[0].0, "A");
        assert_eq!(m[0].events[1].0, "B");
        assert_eq!(m[0].duration_ms(), 100);
    }

    #[test]
    fn test_non_deterministic_relaxed() {
        let pattern = CepPattern::begin("A", |e: &String| e == "A")
            .followed_by_any("B", |e: &String| e.starts_with('B'));
        let mut op = CepOperator::new(pattern);

        op.process("k1".to_string(), "A".to_string(), 100);
        let (m1, _) = op.process("k1".to_string(), "B1".to_string(), 200);
        assert_eq!(m1.len(), 1);
        assert_eq!(m1[0].end_ts, 200);

        let (m2, _) = op.process("k1".to_string(), "B2".to_string(), 300);
        assert_eq!(
            m2.len(),
            1,
            "NonDeterministicRelaxed must allow branch to match B2"
        );
        assert_eq!(m2[0].end_ts, 300);
    }

    #[test]
    fn test_times_quantifier() {
        let pattern = CepPattern::begin("A", |e: &String| e == "A")
            .times(3)
            .next("B", |e: &String| e == "B");
        let mut op = CepOperator::new(pattern);

        assert!(op
            .process("k1".to_string(), "A".to_string(), 100)
            .0
            .is_empty());
        assert!(op
            .process("k1".to_string(), "A".to_string(), 200)
            .0
            .is_empty());
        assert!(op
            .process("k1".to_string(), "A".to_string(), 300)
            .0
            .is_empty());

        let (m, _) = op.process("k1".to_string(), "B".to_string(), 400);
        assert_eq!(m.len(), 1);
        assert_eq!(m[0].events.len(), 4);
        assert_eq!(m[0].get_events("A").len(), 3);
        assert_eq!(m[0].get_event("B"), Some(&"B".to_string()));
    }

    #[test]
    fn test_within_window_timeout_in_process() {
        let pattern = CepPattern::begin("A", |e: &String| e == "A")
            .followed_by("B", |e: &String| e == "B")
            .within(100);
        let mut op = CepOperator::new(pattern);

        op.process("k1".to_string(), "A".to_string(), 100);
        // Arrives at 250ms (delta = 150ms > 100ms)
        let (m, timeouts) = op.process("k1".to_string(), "B".to_string(), 250);

        assert!(m.is_empty());
        assert_eq!(timeouts.len(), 1);
        assert_eq!(timeouts[0].start_ts, 100);
        assert_eq!(op.metrics().timeouts_emitted, 1);
    }

    #[test]
    fn test_within_window_timeout_in_watermark() {
        let pattern = CepPattern::begin("A", |e: &String| e == "A")
            .followed_by("B", |e: &String| e == "B")
            .within(100);
        let mut op = CepOperator::new(pattern);

        op.process("k1".to_string(), "A".to_string(), 100);

        let t_early = op.advance_watermark(150);
        assert!(t_early.is_empty());

        let t_expired = op.advance_watermark(210);
        assert_eq!(t_expired.len(), 1);
        assert_eq!(t_expired[0].events[0].0, "A");
        assert_eq!(op.metrics().active_partial_runs, 0);
    }

    #[test]
    fn test_after_match_skip_past_last_event() {
        let pattern = CepPattern::begin("A", |e: &String| e == "A")
            .followed_by("B", |e: &String| e == "B")
            .after_match_skip(AfterMatchSkipStrategy::SkipPastLastEvent);
        let mut op = CepOperator::new(pattern);

        op.process("k1".to_string(), "A".to_string(), 100);
        op.process("k1".to_string(), "A".to_string(), 150);

        let (m, _) = op.process("k1".to_string(), "B".to_string(), 200);
        assert_eq!(m.len(), 1);
        assert_eq!(m[0].start_ts, 100);

        // Next event B at 250ms should have no active run since A@150 was discarded
        let (m2, _) = op.process("k1".to_string(), "B".to_string(), 250);
        assert!(m2.is_empty());
    }

    #[test]
    fn test_multi_keyed_isolation() {
        let pattern =
            CepPattern::begin("A", |e: &String| e == "A").next("B", |e: &String| e == "B");
        let mut op = CepOperator::new(pattern);

        op.process("user_1".to_string(), "A".to_string(), 100);
        op.process("user_2".to_string(), "A".to_string(), 105);

        let (m1, _) = op.process("user_1".to_string(), "B".to_string(), 200);
        assert_eq!(m1.len(), 1);
        assert_eq!(m1[0].key, "user_1");

        let (m2, _) = op.process("user_2".to_string(), "B".to_string(), 205);
        assert_eq!(m2.len(), 1);
        assert_eq!(m2[0].key, "user_2");
    }

    #[test]
    fn test_metrics_tracking() {
        let pattern =
            CepPattern::begin("A", |e: &String| e == "A").next("B", |e: &String| e == "B");
        let mut op = CepOperator::new(pattern);

        op.process("k1".to_string(), "A".to_string(), 100);
        let m = op.metrics();
        assert_eq!(m.events_processed, 1);
        assert_eq!(m.active_partial_runs, 1);
        assert_eq!(m.matches_emitted, 0);

        op.process("k1".to_string(), "B".to_string(), 200);
        let m2 = op.metrics();
        assert_eq!(m2.events_processed, 2);
        assert_eq!(m2.matches_emitted, 1);
        assert_eq!(m2.active_partial_runs, 0);
    }
}
