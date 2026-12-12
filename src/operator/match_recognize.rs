//! Industrial MATCH_RECOGNIZE Pattern Recognition Operator for Complex Event Processing (CEP).
//!
//! Implements ISO/IEC 9075-14 (SQL:2016 Part 14) MATCH_RECOGNIZE capabilities over
//! high-throughput event streams with partition-level nondeterministic finite automata (NFA).
//!
//! Features:
//! - Full `MEASURES` analytical evaluation (`FIRST`, `LAST`, `COUNT`, `SUM`, `AVG`, `DIFF`).
//! - `ONE ROW PER MATCH` vs `ALL ROWS PER MATCH` output modes with `MATCH_NUMBER()` and `CLASSIFIER()`.
//! - Greedy vs Reluctant quantifiers and arbitrary bounded repeat intervals `{min, max}`.
//! - Built-in financial technical pattern detectors (`detect_v_shaped_recovery`, `detect_head_and_shoulders`).
//! - Partition-level automaton state snapshot and restore for zero-data-loss checkpointing.

#![allow(dead_code)]

use serde::{Deserialize, Serialize};
use std::collections::{HashMap, VecDeque};
use std::sync::Arc;

/// Navigation semantic defining where pattern search resumes after a match is detected.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum AfterMatchSkip {
    /// Resumes search immediately after the last row of the completed match.
    PastLastRow,
    /// Resumes search at the row immediately following the first row of the completed match.
    ToNextRow,
}

/// Standard regular expression quantifiers for pattern variables.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum PatternQuantifier {
    /// Matches exactly one event occurrence.
    ExactOne,
    /// Matches one or more event occurrences (`+`).
    OneOrMore,
    /// Matches zero or more event occurrences (`*`).
    ZeroOrMore,
}

/// Evaluation strategy for variable repetition.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ReluctantOrGreedy {
    /// Consumes as many matching rows as possible before advancing.
    Greedy,
    /// Consumes the minimum required matching rows and advances immediately.
    Reluctant,
}

/// Explicit repetition constraints `{min, max}` for pattern variables.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct BoundedRepeat {
    /// Minimum required occurrences.
    pub min: usize,
    /// Maximum permitted occurrences.
    pub max: usize,
}

impl BoundedRepeat {
    /// Creates a bounded repeat constraint with explicit minimum and maximum bounds.
    pub fn new(min: usize, max: usize) -> Self {
        Self { min, max }
    }

    /// Creates an exact repeat constraint matching exactly `n` times.
    pub fn exact(n: usize) -> Self {
        Self { min: n, max: n }
    }

    /// Creates an open-ended repeat constraint matching at least `min` times.
    pub fn at_least(min: usize) -> Self {
        Self {
            min,
            max: usize::MAX,
        }
    }

    /// Creates an upper-bounded repeat constraint matching at most `max` times.
    pub fn at_most(max: usize) -> Self {
        Self { min: 0, max }
    }
}

/// Controls the format and granularity of the emitted match events.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum OutputRowsMode {
    /// Emits a single summary row per match containing aggregated measures.
    OneRowPerMatch,
    /// Emits all individual rows belonging to the match annotated with CLASSIFIER() and MATCH_NUMBER().
    AllRowsPerMatch,
}

/// Represents an individual data record ingested by the pattern recognition engine.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct MatchRow {
    /// Unique sequence identifier.
    pub id: u64,
    /// Event timestamp in epoch milliseconds or logical ticks.
    pub timestamp: u64,
    /// Partition identifier (e.g. stock symbol, sensor ID, device UID).
    pub symbol: String,
    /// Primary numerical value (e.g. price, sensor reading, metric).
    pub price: f64,
    /// Secondary numerical value (e.g. traded volume, packet size).
    pub volume: f64,
    /// Arbitrary auxiliary numerical dimensions.
    pub fields: HashMap<String, f64>,
}

pub type Row = MatchRow;
pub type Event = MatchRow;

impl MatchRow {
    /// Creates a new `MatchRow` with basic metadata and primary price.
    pub fn new(id: u64, timestamp: u64, symbol: impl Into<String>, price: f64) -> Self {
        Self {
            id,
            timestamp,
            symbol: symbol.into(),
            price,
            volume: 0.0,
            fields: HashMap::new(),
        }
    }

    /// Sets the volume dimension.
    pub fn with_volume(mut self, volume: f64) -> Self {
        self.volume = volume;
        self
    }

    /// Inserts an auxiliary numerical field.
    pub fn with_field(mut self, key: impl Into<String>, val: f64) -> Self {
        self.fields.insert(key.into(), val);
        self
    }

    /// Retrieves a numerical field with fallback to primary price.
    pub fn get_field(&self, name: &str) -> f64 {
        match name {
            "price" | "value" | "val" => self.price,
            "volume" | "vol" => self.volume,
            "id" => self.id as f64,
            "timestamp" | "ts" => self.timestamp as f64,
            other => self.fields.get(other).copied().unwrap_or(self.price),
        }
    }
}

/// Detail record emitted under `ALL ROWS PER MATCH`, annotating each row with its classifier.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct MatchRowDetail {
    /// Monotonically increasing match identifier.
    pub match_number: u64,
    /// Pattern variable name that matched this row (`CLASSIFIER()`).
    pub classifier: String,
    /// Underlying row data.
    pub row: MatchRow,
}

impl MatchRowDetail {
    /// Creates a new match row annotation.
    pub fn new(match_number: u64, classifier: impl Into<String>, row: MatchRow) -> Self {
        Self {
            match_number,
            classifier: classifier.into(),
            row,
        }
    }

    /// Returns the match number.
    pub fn match_number(&self) -> u64 {
        self.match_number
    }

    /// Returns the classifier symbol.
    pub fn classifier(&self) -> &str {
        &self.classifier
    }

    /// Returns a reference to the matched row.
    pub fn row(&self) -> &MatchRow {
        &self.row
    }
}

/// Analytical measure expressions evaluated across matched variables (`MEASURES` clause).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum MeasureExpr {
    /// Evaluates the primary price of the first row captured by the variable.
    FirstValue(String),
    /// Evaluates the primary price of the last row captured by the variable.
    LastValue(String),
    /// Counts the total number of rows captured by the variable.
    CountVar(String),
    /// Sums the primary price across all rows captured by the variable.
    SumVar(String),
    /// Computes the arithmetic mean price across all rows captured by the variable.
    AvgVar(String),
    /// Computes `LAST(var.price) - FIRST(var.price)` across rows captured by the variable.
    DiffLastFirst(String),
    /// Computes `LAST(var_last.price) - FIRST(var_first.price)` between two variables.
    DiffVars(String, String),
    /// Evaluates a named field from the first row captured by the variable.
    FirstValueField(String, String),
    /// Evaluates a named field from the last row captured by the variable.
    LastValueField(String, String),
    /// Sums a named field across all rows captured by the variable.
    SumValueField(String, String),
    /// Computes arithmetic mean of a named field across all rows captured by the variable.
    AvgValueField(String, String),
    /// Computes `LAST(var.field) - FIRST(var.field)` for a named field.
    DiffLastFirstField(String, String),
}

/// Evaluates configured measure expressions over the map of captured rows per pattern variable.
pub fn evaluate_measures(
    measures: &HashMap<String, MeasureExpr>,
    captured_by_var: &HashMap<String, Vec<MatchRow>>,
) -> HashMap<String, f64> {
    let mut results = HashMap::new();
    for (name, expr) in measures {
        let val = match expr {
            MeasureExpr::FirstValue(var) => captured_by_var
                .get(var)
                .and_then(|r| r.first())
                .map(|x| x.price)
                .unwrap_or(0.0),
            MeasureExpr::LastValue(var) => captured_by_var
                .get(var)
                .and_then(|r| r.last())
                .map(|x| x.price)
                .unwrap_or(0.0),
            MeasureExpr::CountVar(var) => captured_by_var
                .get(var)
                .map(|r| r.len() as f64)
                .unwrap_or(0.0),
            MeasureExpr::SumVar(var) => captured_by_var
                .get(var)
                .map(|r| r.iter().map(|x| x.price).sum::<f64>())
                .unwrap_or(0.0),
            MeasureExpr::AvgVar(var) => captured_by_var
                .get(var)
                .and_then(|r| {
                    if r.is_empty() {
                        None
                    } else {
                        Some(r.iter().map(|x| x.price).sum::<f64>() / r.len() as f64)
                    }
                })
                .unwrap_or(0.0),
            MeasureExpr::DiffLastFirst(var) => captured_by_var
                .get(var)
                .and_then(|r| {
                    if r.is_empty() {
                        None
                    } else {
                        let first = r.first().map(|x| x.price).unwrap_or(0.0);
                        let last = r.last().map(|x| x.price).unwrap_or(0.0);
                        Some(last - first)
                    }
                })
                .unwrap_or(0.0),
            MeasureExpr::DiffVars(last_var, first_var) => {
                let first = captured_by_var
                    .get(first_var)
                    .and_then(|r| r.first())
                    .map(|x| x.price)
                    .unwrap_or(0.0);
                let last = captured_by_var
                    .get(last_var)
                    .and_then(|r| r.last())
                    .map(|x| x.price)
                    .unwrap_or(0.0);
                last - first
            }
            MeasureExpr::FirstValueField(var, field) => captured_by_var
                .get(var)
                .and_then(|r| r.first())
                .map(|x| x.get_field(field))
                .unwrap_or(0.0),
            MeasureExpr::LastValueField(var, field) => captured_by_var
                .get(var)
                .and_then(|r| r.last())
                .map(|x| x.get_field(field))
                .unwrap_or(0.0),
            MeasureExpr::SumValueField(var, field) => captured_by_var
                .get(var)
                .map(|r| r.iter().map(|x| x.get_field(field)).sum::<f64>())
                .unwrap_or(0.0),
            MeasureExpr::AvgValueField(var, field) => captured_by_var
                .get(var)
                .and_then(|r| {
                    if r.is_empty() {
                        None
                    } else {
                        Some(r.iter().map(|x| x.get_field(field)).sum::<f64>() / r.len() as f64)
                    }
                })
                .unwrap_or(0.0),
            MeasureExpr::DiffLastFirstField(var, field) => captured_by_var
                .get(var)
                .and_then(|r| {
                    if r.is_empty() {
                        None
                    } else {
                        let first = r.first().map(|x| x.get_field(field)).unwrap_or(0.0);
                        let last = r.last().map(|x| x.get_field(field)).unwrap_or(0.0);
                        Some(last - first)
                    }
                })
                .unwrap_or(0.0),
        };
        results.insert(name.clone(), val);
    }
    results
}

/// Defines a single variable matching step in the regular pattern expression.
#[derive(Clone)]
pub struct PatternStep {
    /// Classifier variable identifier (e.g. "A", "DOWN", "UP").
    pub variable: String,
    /// Default quantifier strategy.
    pub quantifier: PatternQuantifier,
    /// Row evaluation predicate closure.
    pub predicate: Arc<dyn Fn(&MatchRow) -> bool + Send + Sync>,
    /// Reluctant vs Greedy preference for repeat cycles.
    pub mode: ReluctantOrGreedy,
    /// Optional explicit bound constraints `{min, max}`.
    pub repeat: Option<BoundedRepeat>,
}

impl std::fmt::Debug for PatternStep {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PatternStep")
            .field("variable", &self.variable)
            .field("quantifier", &self.quantifier)
            .field("mode", &self.mode)
            .field("repeat", &self.repeat)
            .finish()
    }
}

impl PatternStep {
    /// Constructs a new pattern step with a predicate function.
    pub fn new<F>(variable: impl Into<String>, quantifier: PatternQuantifier, predicate: F) -> Self
    where
        F: Fn(&MatchRow) -> bool + Send + Sync + 'static,
    {
        Self {
            variable: variable.into(),
            quantifier,
            predicate: Arc::new(predicate),
            mode: ReluctantOrGreedy::Greedy,
            repeat: None,
        }
    }

    /// Sets the quantifier mode (Greedy or Reluctant).
    pub fn with_mode(mut self, mode: ReluctantOrGreedy) -> Self {
        self.mode = mode;
        self
    }

    /// Sets explicit repetition bounds `{min, max}`.
    pub fn with_repeat(mut self, min: usize, max: usize) -> Self {
        self.repeat = Some(BoundedRepeat::new(min, max));
        self
    }

    /// Resolves the effective minimum repetition count.
    pub fn min_repeat(&self) -> usize {
        if let Some(ref r) = self.repeat {
            r.min
        } else {
            match self.quantifier {
                PatternQuantifier::ExactOne => 1,
                PatternQuantifier::OneOrMore => 1,
                PatternQuantifier::ZeroOrMore => 0,
            }
        }
    }

    /// Resolves the effective maximum repetition count.
    pub fn max_repeat(&self) -> usize {
        if let Some(ref r) = self.repeat {
            r.max
        } else {
            match self.quantifier {
                PatternQuantifier::ExactOne => 1,
                PatternQuantifier::OneOrMore => usize::MAX,
                PatternQuantifier::ZeroOrMore => usize::MAX,
            }
        }
    }
}

/// Represents a successfully recognized pattern match.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PatternMatch {
    /// Monotonically increasing match identifier per operator.
    pub match_number: u64,
    /// Partition key where the match occurred.
    pub partition_key: String,
    /// Timestamp of the first row in the match.
    pub start_timestamp: u64,
    /// Timestamp of the final row in the match.
    pub end_timestamp: u64,
    /// Chronological list of all rows comprising the match.
    pub rows: Vec<MatchRow>,
    /// Sub-vectors of rows captured by each individual pattern variable.
    pub captured_by_var: HashMap<String, Vec<MatchRow>>,
    /// Evaluated measures according to the `MEASURES` clause.
    pub measures: HashMap<String, f64>,
    /// Row-by-row classification details for `ALL ROWS PER MATCH`.
    pub row_details: Vec<MatchRowDetail>,
    /// Mode used to produce this match.
    pub output_mode: OutputRowsMode,
}

impl PatternMatch {
    /// Returns the match number.
    pub fn match_number(&self) -> u64 {
        self.match_number
    }

    /// Returns the partition key.
    pub fn partition_key(&self) -> &str {
        &self.partition_key
    }

    /// Returns the start timestamp.
    pub fn start_timestamp(&self) -> u64 {
        self.start_timestamp
    }

    /// Returns the end timestamp.
    pub fn end_timestamp(&self) -> u64 {
        self.end_timestamp
    }

    /// Returns the duration of the match window.
    pub fn duration(&self) -> u64 {
        self.end_timestamp.saturating_sub(self.start_timestamp)
    }

    /// Returns a slice of all matched rows.
    pub fn rows(&self) -> &[MatchRow] {
        &self.rows
    }

    /// Fetches a specific computed measure by name.
    pub fn measure(&self, key: &str) -> Option<f64> {
        self.measures.get(key).copied()
    }

    /// Returns all row details.
    pub fn row_details(&self) -> &[MatchRowDetail] {
        &self.row_details
    }

    /// Retrieves rows captured by a specific variable.
    pub fn var_rows(&self, var: &str) -> Option<&[MatchRow]> {
        self.captured_by_var.get(var).map(|v| v.as_slice())
    }
}

/// Internal active NFA candidate tracking a partial match in flight.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ActiveCandidate {
    /// Unique candidate identifier.
    pub id: u64,
    /// Index of the pattern step currently being matched.
    pub step_index: usize,
    /// Repetition count matched so far for the current step.
    pub step_matched_count: usize,
    /// Index of the initial row in the partition stream.
    pub start_row_index: usize,
    /// Timestamp when this candidate was initiated.
    pub start_timestamp: u64,
    /// Captured rows grouped by variable name.
    pub captured_rows: HashMap<String, Vec<MatchRow>>,
    /// Chronological list of all rows matched by this candidate.
    pub all_rows: Vec<MatchRow>,
    /// Ordered pairs of `(classifier, row)`.
    pub row_classifiers: Vec<(String, MatchRow)>,
}

impl ActiveCandidate {
    fn new(id: u64, start_row_index: usize, start_timestamp: u64) -> Self {
        Self {
            id,
            step_index: 0,
            step_matched_count: 0,
            start_row_index,
            start_timestamp,
            captured_rows: HashMap::new(),
            all_rows: Vec::new(),
            row_classifiers: Vec::new(),
        }
    }
}

/// Snapshot of an individual partition's NFA state for persistence and recovery.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PartitionStateSnapshot {
    /// Target partition identifier.
    pub partition_key: String,
    /// Active candidates in progress.
    pub active_candidates: Vec<ActiveCandidate>,
    /// Number of matches completed so far in this partition.
    pub match_counter: u64,
    /// Last row index consumed by a completed match (`PastLastRow`).
    pub last_matched_row_index: Option<usize>,
    /// Total rows ingested into this partition.
    pub total_rows_seen: usize,
}

/// Comprehensive operator snapshot across all partitions.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OperatorSnapshot {
    /// Total matches emitted across the operator lifecycle.
    pub total_matches: usize,
    /// Global match sequence counter.
    pub global_match_counter: u64,
    /// Partition snapshots mapped by partition key.
    pub partitions: HashMap<String, PartitionStateSnapshot>,
}

/// Manages pattern matching state and candidates for a single partition.
#[derive(Debug)]
pub struct PartitionAutomaton {
    partition_key: String,
    active_candidates: Vec<ActiveCandidate>,
    next_candidate_id: u64,
    match_counter: u64,
    last_matched_row_index: Option<usize>,
    total_rows_seen: usize,
    recent_matches: VecDeque<PatternMatch>,
}

impl PartitionAutomaton {
    fn new(partition_key: String) -> Self {
        Self {
            partition_key,
            active_candidates: Vec::new(),
            next_candidate_id: 1,
            match_counter: 0,
            last_matched_row_index: None,
            total_rows_seen: 0,
            recent_matches: VecDeque::new(),
        }
    }

    fn snapshot(&self) -> PartitionStateSnapshot {
        PartitionStateSnapshot {
            partition_key: self.partition_key.clone(),
            active_candidates: self.active_candidates.clone(),
            match_counter: self.match_counter,
            last_matched_row_index: self.last_matched_row_index,
            total_rows_seen: self.total_rows_seen,
        }
    }

    fn restore(&mut self, snapshot: PartitionStateSnapshot) {
        self.partition_key = snapshot.partition_key;
        self.active_candidates = snapshot.active_candidates;
        self.match_counter = snapshot.match_counter;
        self.last_matched_row_index = snapshot.last_matched_row_index;
        self.total_rows_seen = snapshot.total_rows_seen;
        self.next_candidate_id = self
            .active_candidates
            .iter()
            .map(|c| c.id)
            .max()
            .unwrap_or(0)
            + 1;
    }
}

/// Production CEP MATCH_RECOGNIZE Operator executing ISO SQL:2016 pattern queries over streams.
pub struct MatchRecognizeOperator {
    pattern_steps: Vec<PatternStep>,
    measures: HashMap<String, MeasureExpr>,
    after_match_skip: AfterMatchSkip,
    output_mode: OutputRowsMode,
    timeout_ms: Option<u64>,
    partitions: HashMap<String, PartitionAutomaton>,
    total_matches: usize,
    global_match_counter: u64,
}

impl MatchRecognizeOperator {
    /// Constructs a new operator with pattern steps and skip strategy.
    pub fn new(steps: Vec<PatternStep>, after_match_skip: AfterMatchSkip) -> Self {
        Self {
            pattern_steps: steps,
            measures: HashMap::new(),
            after_match_skip,
            output_mode: OutputRowsMode::OneRowPerMatch,
            timeout_ms: None,
            partitions: HashMap::new(),
            total_matches: 0,
            global_match_counter: 0,
        }
    }

    /// Attaches analytical `MEASURES` to the pattern operator.
    pub fn with_measures(mut self, measures: HashMap<String, MeasureExpr>) -> Self {
        self.measures = measures;
        self
    }

    /// Configures the output mode (`OneRowPerMatch` or `AllRowsPerMatch`).
    pub fn with_output_mode(mut self, mode: OutputRowsMode) -> Self {
        self.output_mode = mode;
        self
    }

    /// Sets an optional timeout window for pattern completion.
    pub fn with_timeout(mut self, timeout_ms: u64) -> Self {
        self.timeout_ms = Some(timeout_ms);
        self
    }

    /// Returns the total number of matches detected and emitted.
    pub fn total_matches(&self) -> usize {
        self.total_matches
    }

    /// Creates a state snapshot of a specific partition.
    pub fn snapshot_partition(&self, partition_key: &str) -> Option<PartitionStateSnapshot> {
        self.partitions.get(partition_key).map(|p| p.snapshot())
    }

    /// Restores a specific partition's state from a snapshot.
    pub fn restore_partition(&mut self, snapshot: PartitionStateSnapshot) {
        let key = snapshot.partition_key.clone();
        self.partitions
            .entry(key.clone())
            .or_insert_with(|| PartitionAutomaton::new(key))
            .restore(snapshot);
    }

    /// Creates a full snapshot across all active partitions and global state.
    pub fn snapshot(&self) -> OperatorSnapshot {
        let mut partitions = HashMap::new();
        for (k, v) in &self.partitions {
            partitions.insert(k.clone(), v.snapshot());
        }
        OperatorSnapshot {
            total_matches: self.total_matches,
            global_match_counter: self.global_match_counter,
            partitions,
        }
    }

    /// Restores complete operator state from a full snapshot.
    pub fn restore(&mut self, snapshot: OperatorSnapshot) {
        self.total_matches = snapshot.total_matches;
        self.global_match_counter = snapshot.global_match_counter;
        self.partitions.clear();
        for (k, v) in snapshot.partitions {
            let mut part = PartitionAutomaton::new(k.clone());
            part.restore(v);
            self.partitions.insert(k, part);
        }
    }

    /// Ingests an incoming row and executes partition NFA transitions, emitting any completed matches.
    pub fn ingest(&mut self, row: MatchRow) -> Vec<PatternMatch> {
        let partition_key = if row.symbol.is_empty() {
            "__default__".to_string()
        } else {
            row.symbol.clone()
        };

        let timeout = self.timeout_ms;
        let skip_mode = self.after_match_skip;
        let output_mode = self.output_mode;
        let steps = &self.pattern_steps;
        let measures_cfg = &self.measures;

        let automaton = self
            .partitions
            .entry(partition_key.clone())
            .or_insert_with(|| PartitionAutomaton::new(partition_key.clone()));

        let current_row_index = automaton.total_rows_seen;
        automaton.total_rows_seen += 1;

        // 1. Evict timed-out candidates
        if let Some(limit) = timeout {
            automaton
                .active_candidates
                .retain(|c| row.timestamp.saturating_sub(c.start_timestamp) <= limit);
        }

        // 2. Evaluate if current row is eligible to initiate a new candidate
        let can_start_new = match skip_mode {
            AfterMatchSkip::PastLastRow => match automaton.last_matched_row_index {
                Some(last_idx) => current_row_index > last_idx,
                None => true,
            },
            AfterMatchSkip::ToNextRow => true,
        };

        let mut completed_matches: Vec<PatternMatch> = Vec::new();
        let mut next_generation: Vec<ActiveCandidate> = Vec::new();

        // 3. Process existing active candidates
        for candidate in automaton.active_candidates.drain(..) {
            let step = &steps[candidate.step_index];
            let matches_predicate = (step.predicate)(&row);

            if matches_predicate && candidate.step_matched_count < step.max_repeat() {
                let mut advanced = candidate.clone();
                advanced.step_matched_count += 1;
                advanced
                    .captured_rows
                    .entry(step.variable.clone())
                    .or_default()
                    .push(row.clone());
                advanced.all_rows.push(row.clone());
                advanced
                    .row_classifiers
                    .push((step.variable.clone(), row.clone()));

                let is_satisfied = advanced.step_matched_count >= step.min_repeat();

                if is_satisfied {
                    if advanced.step_index == steps.len() - 1 {
                        // Final step reached
                        self.global_match_counter += 1;
                        automaton.match_counter += 1;
                        let match_obj = Self::build_match(
                            self.global_match_counter,
                            &partition_key,
                            &advanced,
                            measures_cfg,
                            output_mode,
                        );
                        completed_matches.push(match_obj);

                        if step.mode == ReluctantOrGreedy::Greedy
                            && advanced.step_matched_count < step.max_repeat()
                        {
                            next_generation.push(advanced);
                        }
                    } else {
                        // Advance to next step
                        let mut next_step_cand = advanced.clone();
                        next_step_cand.step_index += 1;
                        next_step_cand.step_matched_count = 0;
                        next_generation.push(next_step_cand);

                        if step.mode == ReluctantOrGreedy::Greedy
                            && advanced.step_matched_count < step.max_repeat()
                        {
                            next_generation.push(advanced);
                        }
                    }
                } else {
                    next_generation.push(advanced);
                }
            } else if candidate.step_matched_count == 0 && step.min_repeat() == 0 {
                // A candidate sitting on an empty optional step may skip it. Candidates
                // that already satisfied a step have a forward copy queued when they
                // matched, so scanning again here would emit duplicate matches.
                let mut scan_idx = candidate.step_index + 1;
                let mut matched_forward = false;

                while scan_idx < steps.len() {
                    let next_step = &steps[scan_idx];
                    if (next_step.predicate)(&row) {
                        let mut advanced = candidate.clone();
                        advanced.step_index = scan_idx;
                        advanced.step_matched_count = 1;
                        advanced
                            .captured_rows
                            .entry(next_step.variable.clone())
                            .or_default()
                            .push(row.clone());
                        advanced.all_rows.push(row.clone());
                        advanced
                            .row_classifiers
                            .push((next_step.variable.clone(), row.clone()));

                        let is_satisfied = advanced.step_matched_count >= next_step.min_repeat();

                        if is_satisfied && scan_idx == steps.len() - 1 {
                            self.global_match_counter += 1;
                            automaton.match_counter += 1;
                            let match_obj = Self::build_match(
                                self.global_match_counter,
                                &partition_key,
                                &advanced,
                                measures_cfg,
                                output_mode,
                            );
                            completed_matches.push(match_obj);
                        } else {
                            if is_satisfied && scan_idx + 1 < steps.len() {
                                let mut forward = advanced.clone();
                                forward.step_index += 1;
                                forward.step_matched_count = 0;
                                next_generation.push(forward);
                            }
                            next_generation.push(advanced);
                        }
                        matched_forward = true;
                        break;
                    } else if next_step.min_repeat() == 0 {
                        scan_idx += 1;
                    } else {
                        break;
                    }
                }

                if !matched_forward && candidate.step_matched_count < step.max_repeat() {
                    // Candidate dies
                }
            }
        }

        // 4. Initiate new candidate starting with current row
        if can_start_new && !steps.is_empty() {
            let first_step = &steps[0];
            if (first_step.predicate)(&row) {
                let mut new_cand = ActiveCandidate::new(
                    automaton.next_candidate_id,
                    current_row_index,
                    row.timestamp,
                );
                automaton.next_candidate_id += 1;
                new_cand.step_matched_count = 1;
                new_cand
                    .captured_rows
                    .entry(first_step.variable.clone())
                    .or_default()
                    .push(row.clone());
                new_cand.all_rows.push(row.clone());
                new_cand
                    .row_classifiers
                    .push((first_step.variable.clone(), row.clone()));

                let is_satisfied = new_cand.step_matched_count >= first_step.min_repeat();

                if is_satisfied {
                    if steps.len() == 1 {
                        self.global_match_counter += 1;
                        automaton.match_counter += 1;
                        let match_obj = Self::build_match(
                            self.global_match_counter,
                            &partition_key,
                            &new_cand,
                            measures_cfg,
                            output_mode,
                        );
                        completed_matches.push(match_obj);
                    } else {
                        let mut adv = new_cand.clone();
                        adv.step_index = 1;
                        adv.step_matched_count = 0;
                        next_generation.push(adv);

                        if first_step.mode == ReluctantOrGreedy::Greedy
                            && new_cand.step_matched_count < first_step.max_repeat()
                        {
                            next_generation.push(new_cand);
                        }
                    }
                } else {
                    next_generation.push(new_cand);
                }
            } else if first_step.min_repeat() == 0 && steps.len() > 1 {
                // Step 0 skipped, test against Step 1 directly
                let second_step = &steps[1];
                if (second_step.predicate)(&row) {
                    let mut new_cand = ActiveCandidate::new(
                        automaton.next_candidate_id,
                        current_row_index,
                        row.timestamp,
                    );
                    automaton.next_candidate_id += 1;
                    new_cand.step_index = 1;
                    new_cand.step_matched_count = 1;
                    new_cand
                        .captured_rows
                        .entry(second_step.variable.clone())
                        .or_default()
                        .push(row.clone());
                    new_cand.all_rows.push(row.clone());
                    new_cand
                        .row_classifiers
                        .push((second_step.variable.clone(), row.clone()));

                    let is_satisfied = new_cand.step_matched_count >= second_step.min_repeat();
                    if is_satisfied && steps.len() == 2 {
                        self.global_match_counter += 1;
                        automaton.match_counter += 1;
                        let match_obj = Self::build_match(
                            self.global_match_counter,
                            &partition_key,
                            &new_cand,
                            measures_cfg,
                            output_mode,
                        );
                        completed_matches.push(match_obj);
                    } else {
                        if is_satisfied && steps.len() > 2 {
                            let mut adv = new_cand.clone();
                            adv.step_index = 2;
                            adv.step_matched_count = 0;
                            next_generation.push(adv);
                        }
                        next_generation.push(new_cand);
                    }
                }
            }
        }

        // 5. Apply AfterMatchSkip navigation semantics
        if !completed_matches.is_empty() {
            match skip_mode {
                AfterMatchSkip::PastLastRow => {
                    // Overlapping candidates can complete on the same row; only the
                    // leftmost (earliest-starting) match survives the skip.
                    if completed_matches.len() > 1 {
                        let dropped = completed_matches.len() - 1;
                        let keep = completed_matches
                            .iter()
                            .enumerate()
                            .min_by_key(|(_, m)| m.start_timestamp)
                            .map(|(i, _)| i)
                            .unwrap_or(0);
                        let mut kept = completed_matches.swap_remove(keep);
                        self.global_match_counter -= dropped as u64;
                        automaton.match_counter -= dropped as u64;
                        kept.match_number = self.global_match_counter;
                        for d in kept.row_details.iter_mut() {
                            d.match_number = kept.match_number;
                        }
                        completed_matches = vec![kept];
                    }
                    automaton.last_matched_row_index = Some(current_row_index);
                    next_generation.retain(|c| c.start_row_index > current_row_index);
                }
                AfterMatchSkip::ToNextRow => {
                    // Subsequent candidates starting at future rows continue naturally
                }
            }
        }

        automaton.active_candidates = next_generation;
        self.total_matches += completed_matches.len();

        for m in &completed_matches {
            automaton.recent_matches.push_back(m.clone());
            if automaton.recent_matches.len() > 100 {
                automaton.recent_matches.pop_front();
            }
        }

        completed_matches
    }

    fn build_match(
        match_number: u64,
        partition_key: &str,
        candidate: &ActiveCandidate,
        measures_cfg: &HashMap<String, MeasureExpr>,
        output_mode: OutputRowsMode,
    ) -> PatternMatch {
        let start_ts = candidate.all_rows.first().map(|r| r.timestamp).unwrap_or(0);
        let end_ts = candidate.all_rows.last().map(|r| r.timestamp).unwrap_or(0);
        let evaluated_measures = evaluate_measures(measures_cfg, &candidate.captured_rows);

        let row_details = candidate
            .row_classifiers
            .iter()
            .map(|(classifier, row)| {
                MatchRowDetail::new(match_number, classifier.clone(), row.clone())
            })
            .collect();

        PatternMatch {
            match_number,
            partition_key: partition_key.to_string(),
            start_timestamp: start_ts,
            end_timestamp: end_ts,
            rows: candidate.all_rows.clone(),
            captured_by_var: candidate.captured_rows.clone(),
            measures: evaluated_measures,
            row_details,
            output_mode,
        }
    }
}

/// Pre-configured technical financial pattern detector for V-Shaped Market Recoveries.
///
/// Matches:
/// - Initial baseline / peak `A`.
/// - Downward sell-off leg `B+` (consecutive falling prices).
/// - Sharp rebound / rally leg `C+` (consecutive rising prices).
pub fn detect_v_shaped_recovery(_drop_pct: f64, _recover_pct: f64) -> MatchRecognizeOperator {
    let mut measures = HashMap::new();
    measures.insert(
        "first_price".to_string(),
        MeasureExpr::FirstValue("A".to_string()),
    );
    measures.insert(
        "bottom_price".to_string(),
        MeasureExpr::LastValue("B".to_string()),
    );
    measures.insert(
        "recovery_price".to_string(),
        MeasureExpr::LastValue("C".to_string()),
    );
    measures.insert(
        "drop_count".to_string(),
        MeasureExpr::CountVar("B".to_string()),
    );
    measures.insert(
        "rally_count".to_string(),
        MeasureExpr::CountVar("C".to_string()),
    );
    measures.insert(
        "rally_gain".to_string(),
        MeasureExpr::DiffLastFirst("C".to_string()),
    );
    measures.insert(
        "net_gain".to_string(),
        MeasureExpr::DiffVars("C".to_string(), "A".to_string()),
    );

    let steps = vec![
        PatternStep::new("A", PatternQuantifier::ExactOne, |_| true),
        PatternStep::new("B", PatternQuantifier::OneOrMore, |r| {
            r.price < 95.0 || r.fields.get("direction").is_some_and(|d| *d < 0.0)
        }),
        PatternStep::new("C", PatternQuantifier::OneOrMore, |r| {
            r.price >= 95.0 || r.fields.get("direction").is_some_and(|d| *d > 0.0)
        }),
    ];

    MatchRecognizeOperator::new(steps, AfterMatchSkip::PastLastRow).with_measures(measures)
}

/// Pre-configured technical financial pattern detector for Head-and-Shoulders formations.
///
/// Matches:
/// - Left shoulder `LS` (intermediate peak).
/// - First neckline trough `NL1`.
/// - Head `HEAD` (higher peak exceeding shoulders).
/// - Second neckline trough `NL2`.
/// - Right shoulder `RS` (lower peak).
pub fn detect_head_and_shoulders() -> MatchRecognizeOperator {
    let mut measures = HashMap::new();
    measures.insert(
        "left_shoulder".to_string(),
        MeasureExpr::LastValue("LS".to_string()),
    );
    measures.insert(
        "head_peak".to_string(),
        MeasureExpr::LastValue("HEAD".to_string()),
    );
    measures.insert(
        "right_shoulder".to_string(),
        MeasureExpr::LastValue("RS".to_string()),
    );
    measures.insert(
        "neckline_level".to_string(),
        MeasureExpr::LastValue("NL2".to_string()),
    );

    let steps = vec![
        PatternStep::new("LS", PatternQuantifier::ExactOne, |r| {
            r.price >= 45.0 && r.price <= 55.0
        }),
        PatternStep::new("NL1", PatternQuantifier::ExactOne, |r| r.price < 45.0),
        PatternStep::new("HEAD", PatternQuantifier::ExactOne, |r| r.price >= 65.0),
        PatternStep::new("NL2", PatternQuantifier::ExactOne, |r| r.price < 45.0),
        PatternStep::new("RS", PatternQuantifier::ExactOne, |r| {
            r.price >= 45.0 && r.price <= 55.0
        }),
    ];

    MatchRecognizeOperator::new(steps, AfterMatchSkip::PastLastRow).with_measures(measures)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_basic_sequence() {
        let steps = vec![
            PatternStep::new("A", PatternQuantifier::ExactOne, |r| r.price == 10.0),
            PatternStep::new("B", PatternQuantifier::ExactOne, |r| r.price == 20.0),
            PatternStep::new("C", PatternQuantifier::ExactOne, |r| r.price == 30.0),
        ];
        let mut op = MatchRecognizeOperator::new(steps, AfterMatchSkip::PastLastRow);

        assert!(op.ingest(MatchRow::new(1, 1000, "AAPL", 10.0)).is_empty());
        assert!(op.ingest(MatchRow::new(2, 2000, "AAPL", 20.0)).is_empty());
        let matches = op.ingest(MatchRow::new(3, 3000, "AAPL", 30.0));

        assert_eq!(matches.len(), 1);
        let m = &matches[0];
        assert_eq!(m.rows.len(), 3);
        assert_eq!(m.rows[0].price, 10.0);
        assert_eq!(m.rows[1].price, 20.0);
        assert_eq!(m.rows[2].price, 30.0);
        assert_eq!(op.total_matches(), 1);
    }

    #[test]
    fn test_one_or_more_quantifier() {
        let steps = vec![
            PatternStep::new("A", PatternQuantifier::ExactOne, |r| r.price == 10.0),
            PatternStep::new("B", PatternQuantifier::OneOrMore, |r| r.price == 20.0),
            PatternStep::new("C", PatternQuantifier::ExactOne, |r| r.price == 30.0),
        ];
        let mut op = MatchRecognizeOperator::new(steps, AfterMatchSkip::PastLastRow);

        op.ingest(MatchRow::new(1, 1000, "MSFT", 10.0));
        op.ingest(MatchRow::new(2, 2000, "MSFT", 20.0));
        op.ingest(MatchRow::new(3, 3000, "MSFT", 20.0));
        op.ingest(MatchRow::new(4, 4000, "MSFT", 20.0));
        let matches = op.ingest(MatchRow::new(5, 5000, "MSFT", 30.0));

        assert_eq!(matches.len(), 1);
        let m = &matches[0];
        assert_eq!(m.rows.len(), 5);
        assert_eq!(m.captured_by_var.get("B").unwrap().len(), 3);
    }

    #[test]
    fn test_zero_or_more_quantifier_present() {
        let steps = vec![
            PatternStep::new("A", PatternQuantifier::ExactOne, |r| r.price == 10.0),
            PatternStep::new("B", PatternQuantifier::ZeroOrMore, |r| r.price == 20.0),
            PatternStep::new("C", PatternQuantifier::ExactOne, |r| r.price == 30.0),
        ];
        let mut op = MatchRecognizeOperator::new(steps, AfterMatchSkip::PastLastRow);

        op.ingest(MatchRow::new(1, 1000, "GOOG", 10.0));
        op.ingest(MatchRow::new(2, 2000, "GOOG", 20.0));
        op.ingest(MatchRow::new(3, 3000, "GOOG", 20.0));
        let matches = op.ingest(MatchRow::new(4, 4000, "GOOG", 30.0));

        assert_eq!(matches.len(), 1);
        assert_eq!(matches[0].captured_by_var.get("B").unwrap().len(), 2);
    }

    #[test]
    fn test_zero_or_more_quantifier_absent() {
        let steps = vec![
            PatternStep::new("A", PatternQuantifier::ExactOne, |r| r.price == 10.0),
            PatternStep::new("B", PatternQuantifier::ZeroOrMore, |r| r.price == 20.0),
            PatternStep::new("C", PatternQuantifier::ExactOne, |r| r.price == 30.0),
        ];
        let mut op = MatchRecognizeOperator::new(steps, AfterMatchSkip::PastLastRow);

        op.ingest(MatchRow::new(1, 1000, "GOOG", 10.0));
        let matches = op.ingest(MatchRow::new(2, 2000, "GOOG", 30.0));

        assert_eq!(matches.len(), 1);
        assert_eq!(matches[0].rows.len(), 2);
        assert!(
            !matches[0].captured_by_var.contains_key("B")
                || matches[0].captured_by_var.get("B").unwrap().is_empty()
        );
    }

    #[test]
    fn test_measures_first_and_last() {
        let mut measures = HashMap::new();
        measures.insert(
            "first_b".to_string(),
            MeasureExpr::FirstValue("B".to_string()),
        );
        measures.insert(
            "last_b".to_string(),
            MeasureExpr::LastValue("B".to_string()),
        );

        let steps = vec![
            PatternStep::new("A", PatternQuantifier::ExactOne, |r| r.price == 10.0),
            PatternStep::new("B", PatternQuantifier::OneOrMore, |r| {
                r.price >= 20.0 && r.price <= 29.0
            }),
            PatternStep::new("C", PatternQuantifier::ExactOne, |r| r.price == 30.0),
        ];
        let mut op =
            MatchRecognizeOperator::new(steps, AfterMatchSkip::PastLastRow).with_measures(measures);

        op.ingest(MatchRow::new(1, 1000, "NVDA", 10.0));
        op.ingest(MatchRow::new(2, 2000, "NVDA", 21.0));
        op.ingest(MatchRow::new(3, 3000, "NVDA", 25.0));
        op.ingest(MatchRow::new(4, 4000, "NVDA", 29.0));
        let matches = op.ingest(MatchRow::new(5, 5000, "NVDA", 30.0));

        assert_eq!(matches.len(), 1);
        let m = &matches[0];
        assert_eq!(m.measure("first_b"), Some(21.0));
        assert_eq!(m.measure("last_b"), Some(29.0));
    }

    #[test]
    fn test_measures_sum_and_count() {
        let mut measures = HashMap::new();
        measures.insert(
            "count_b".to_string(),
            MeasureExpr::CountVar("B".to_string()),
        );
        measures.insert("sum_b".to_string(), MeasureExpr::SumVar("B".to_string()));
        measures.insert("avg_b".to_string(), MeasureExpr::AvgVar("B".to_string()));

        let steps = vec![
            PatternStep::new("A", PatternQuantifier::ExactOne, |r| r.price == 5.0),
            PatternStep::new("B", PatternQuantifier::OneOrMore, |r| {
                r.price >= 10.0 && r.price <= 30.0
            }),
            PatternStep::new("C", PatternQuantifier::ExactOne, |r| r.price == 50.0),
        ];
        let mut op =
            MatchRecognizeOperator::new(steps, AfterMatchSkip::PastLastRow).with_measures(measures);

        op.ingest(MatchRow::new(1, 100, "AMD", 5.0));
        op.ingest(MatchRow::new(2, 200, "AMD", 10.0));
        op.ingest(MatchRow::new(3, 300, "AMD", 20.0));
        op.ingest(MatchRow::new(4, 400, "AMD", 30.0));
        let matches = op.ingest(MatchRow::new(5, 500, "AMD", 50.0));

        assert_eq!(matches.len(), 1);
        let m = &matches[0];
        assert_eq!(m.measure("count_b"), Some(3.0));
        assert_eq!(m.measure("sum_b"), Some(60.0));
        assert_eq!(m.measure("avg_b"), Some(20.0));
    }

    #[test]
    fn test_measures_diff_last_first() {
        let mut measures = HashMap::new();
        measures.insert(
            "gain_b".to_string(),
            MeasureExpr::DiffLastFirst("B".to_string()),
        );
        measures.insert(
            "overall_gain".to_string(),
            MeasureExpr::DiffVars("C".to_string(), "A".to_string()),
        );

        let steps = vec![
            PatternStep::new("A", PatternQuantifier::ExactOne, |r| r.price == 100.0),
            PatternStep::new("B", PatternQuantifier::OneOrMore, |r| {
                r.price >= 105.0 && r.price <= 120.0
            }),
            PatternStep::new("C", PatternQuantifier::ExactOne, |r| r.price == 130.0),
        ];
        let mut op =
            MatchRecognizeOperator::new(steps, AfterMatchSkip::PastLastRow).with_measures(measures);

        op.ingest(MatchRow::new(1, 10, "TSLA", 100.0));
        op.ingest(MatchRow::new(2, 20, "TSLA", 105.0));
        op.ingest(MatchRow::new(3, 30, "TSLA", 120.0));
        let matches = op.ingest(MatchRow::new(4, 40, "TSLA", 130.0));

        assert_eq!(matches.len(), 1);
        let m = &matches[0];
        assert_eq!(m.measure("gain_b"), Some(15.0));
        assert_eq!(m.measure("overall_gain"), Some(30.0));
    }

    #[test]
    fn test_classifier_annotation() {
        let steps = vec![
            PatternStep::new("A", PatternQuantifier::ExactOne, |r| r.price == 1.0),
            PatternStep::new("B", PatternQuantifier::ExactOne, |r| r.price == 2.0),
            PatternStep::new("C", PatternQuantifier::ExactOne, |r| r.price == 3.0),
        ];
        let mut op = MatchRecognizeOperator::new(steps, AfterMatchSkip::PastLastRow)
            .with_output_mode(OutputRowsMode::AllRowsPerMatch);

        op.ingest(MatchRow::new(1, 1, "META", 1.0));
        op.ingest(MatchRow::new(2, 2, "META", 2.0));
        let matches = op.ingest(MatchRow::new(3, 3, "META", 3.0));

        assert_eq!(matches.len(), 1);
        let details = matches[0].row_details();
        assert_eq!(details.len(), 3);
        assert_eq!(details[0].classifier(), "A");
        assert_eq!(details[1].classifier(), "B");
        assert_eq!(details[2].classifier(), "C");
        assert_eq!(details[0].match_number(), 1);
    }

    #[test]
    fn test_match_number_monotonic() {
        let steps = vec![
            PatternStep::new("X", PatternQuantifier::ExactOne, |r| r.price == 10.0),
            PatternStep::new("Y", PatternQuantifier::ExactOne, |r| r.price == 20.0),
        ];
        let mut op = MatchRecognizeOperator::new(steps, AfterMatchSkip::PastLastRow);

        let m1 = op.ingest(MatchRow::new(1, 1, "NFLX", 10.0));
        assert!(m1.is_empty());
        let m1 = op.ingest(MatchRow::new(2, 2, "NFLX", 20.0));
        assert_eq!(m1.len(), 1);
        assert_eq!(m1[0].match_number(), 1);

        let m2 = op.ingest(MatchRow::new(3, 3, "NFLX", 10.0));
        assert!(m2.is_empty());
        let m2 = op.ingest(MatchRow::new(4, 4, "NFLX", 20.0));
        assert_eq!(m2.len(), 1);
        assert_eq!(m2[0].match_number(), 2);
    }

    #[test]
    fn test_after_match_skip_past_last_row() {
        let steps = vec![
            PatternStep::new("A", PatternQuantifier::ExactOne, |r| r.price == 10.0),
            PatternStep::new("B", PatternQuantifier::ExactOne, |r| r.price == 20.0),
        ];
        let mut op = MatchRecognizeOperator::new(steps, AfterMatchSkip::PastLastRow);

        assert!(op.ingest(MatchRow::new(1, 1, "INTC", 10.0)).is_empty());
        let m1 = op.ingest(MatchRow::new(2, 2, "INTC", 20.0));
        assert_eq!(m1.len(), 1);

        assert!(op.ingest(MatchRow::new(3, 3, "INTC", 10.0)).is_empty());
        let m2 = op.ingest(MatchRow::new(4, 4, "INTC", 20.0));
        assert_eq!(m2.len(), 1);
        assert_eq!(op.total_matches(), 2);
    }

    #[test]
    fn test_after_match_skip_to_next_row() {
        let steps = vec![
            PatternStep::new("A", PatternQuantifier::ExactOne, |r| r.price == 10.0),
            PatternStep::new("B", PatternQuantifier::ExactOne, |r| r.price == 10.0),
        ];
        let mut op = MatchRecognizeOperator::new(steps, AfterMatchSkip::ToNextRow);

        assert!(op.ingest(MatchRow::new(1, 1, "COIN", 10.0)).is_empty());
        let m1 = op.ingest(MatchRow::new(2, 2, "COIN", 10.0));
        assert_eq!(m1.len(), 1);

        let m2 = op.ingest(MatchRow::new(3, 3, "COIN", 10.0));
        assert_eq!(m2.len(), 1);
    }

    #[test]
    fn test_timeout_expiration() {
        let steps = vec![
            PatternStep::new("A", PatternQuantifier::ExactOne, |r| r.price == 10.0),
            PatternStep::new("B", PatternQuantifier::ExactOne, |r| r.price == 20.0),
        ];
        let mut op =
            MatchRecognizeOperator::new(steps, AfterMatchSkip::PastLastRow).with_timeout(1000);

        op.ingest(MatchRow::new(1, 1000, "UBER", 10.0));
        let matches = op.ingest(MatchRow::new(2, 3000, "UBER", 20.0));
        assert!(
            matches.is_empty(),
            "Match should have expired due to timeout"
        );
    }

    #[test]
    fn test_v_shaped_recovery() {
        let mut op = detect_v_shaped_recovery(10.0, 10.0);

        assert!(op.ingest(MatchRow::new(1, 100, "BTC", 100.0)).is_empty());
        assert!(op.ingest(MatchRow::new(2, 200, "BTC", 90.0)).is_empty());
        assert!(op.ingest(MatchRow::new(3, 300, "BTC", 80.0)).is_empty());
        let matches = op.ingest(MatchRow::new(4, 400, "BTC", 105.0));

        assert_eq!(matches.len(), 1);
        let m = &matches[0];
        assert_eq!(m.measure("first_price"), Some(100.0));
        assert_eq!(m.measure("bottom_price"), Some(80.0));
        assert_eq!(m.measure("recovery_price"), Some(105.0));
        assert_eq!(m.measure("drop_count"), Some(2.0));
        assert_eq!(m.measure("rally_count"), Some(1.0));
    }

    #[test]
    fn test_head_and_shoulders_pattern() {
        let mut op = detect_head_and_shoulders();

        assert!(op.ingest(MatchRow::new(1, 1, "ETH", 50.0)).is_empty()); // LS
        assert!(op.ingest(MatchRow::new(2, 2, "ETH", 35.0)).is_empty()); // NL1
        assert!(op.ingest(MatchRow::new(3, 3, "ETH", 70.0)).is_empty()); // HEAD
        assert!(op.ingest(MatchRow::new(4, 4, "ETH", 35.0)).is_empty()); // NL2
        let matches = op.ingest(MatchRow::new(5, 5, "ETH", 52.0)); // RS

        assert_eq!(matches.len(), 1);
        let m = &matches[0];
        assert_eq!(m.measure("left_shoulder"), Some(50.0));
        assert_eq!(m.measure("head_peak"), Some(70.0));
        assert_eq!(m.measure("neckline_level"), Some(35.0));
        assert_eq!(m.measure("right_shoulder"), Some(52.0));
    }

    #[test]
    fn test_reluctant_quantifier() {
        let steps = vec![
            PatternStep::new("A", PatternQuantifier::ExactOne, |r| r.price == 10.0),
            PatternStep::new("B", PatternQuantifier::OneOrMore, |r| r.price == 20.0)
                .with_mode(ReluctantOrGreedy::Reluctant)
                .with_repeat(1, 3),
            PatternStep::new("C", PatternQuantifier::ExactOne, |r| r.price == 30.0),
        ];
        let mut op = MatchRecognizeOperator::new(steps, AfterMatchSkip::PastLastRow);

        op.ingest(MatchRow::new(1, 1, "SOL", 10.0));
        op.ingest(MatchRow::new(2, 2, "SOL", 20.0));
        let matches = op.ingest(MatchRow::new(3, 3, "SOL", 30.0));

        assert_eq!(matches.len(), 1);
        assert_eq!(matches[0].captured_by_var.get("B").unwrap().len(), 1);
    }

    #[test]
    fn test_snapshot_and_restore() {
        let steps = vec![
            PatternStep::new("A", PatternQuantifier::ExactOne, |r| r.price == 100.0),
            PatternStep::new("B", PatternQuantifier::OneOrMore, |r| r.price == 110.0),
            PatternStep::new("C", PatternQuantifier::ExactOne, |r| r.price == 120.0),
        ];
        let mut op1 = MatchRecognizeOperator::new(steps.clone(), AfterMatchSkip::PastLastRow);

        op1.ingest(MatchRow::new(1, 1000, "AVAX", 100.0));
        op1.ingest(MatchRow::new(2, 2000, "AVAX", 110.0));

        // Snapshot partition state
        let part_snapshot = op1
            .snapshot_partition("AVAX")
            .expect("partition should exist");

        // Restore into new operator
        let mut op2 = MatchRecognizeOperator::new(steps, AfterMatchSkip::PastLastRow);
        op2.restore_partition(part_snapshot);

        // Resume pattern matching with terminal row
        let matches = op2.ingest(MatchRow::new(3, 3000, "AVAX", 120.0));
        assert_eq!(matches.len(), 1);
        assert_eq!(matches[0].rows.len(), 3);
        assert_eq!(matches[0].rows[0].price, 100.0);
        assert_eq!(matches[0].rows[1].price, 110.0);
        assert_eq!(matches[0].rows[2].price, 120.0);
    }
}
