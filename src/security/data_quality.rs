//! Industrial Stream Data Quality & Integrity Firewall
//!
//! Provides enterprise-grade data validation, multi-column cross-rule assertions,
//! streaming column statistical profiling with Deequ-style auto-constraint suggestions,
//! batch circuit breaking on abnormal error rates, and pre-evaluation sanitization.

use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};

/// Standard single-column quality rules enforced by the firewall.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum QualityRule {
    /// Field must exist and not be empty or whitespace only.
    NotEmpty { field: String },
    /// Integer field must be within the specified inclusive range [min, max].
    IntRange { field: String, min: i64, max: i64 },
    /// Value must match one of the allowed categorical strings.
    AllowedValues { field: String, allowed: Vec<String> },
    /// String field must start with the specified prefix.
    PrefixMatch { field: String, prefix: String },
}

/// Advanced multi-column, referential, and cryptographic integrity constraints.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum ExtendedQualityRule {
    /// Ensures `lesser_field <= greater_field` (numeric comparison if both parse, otherwise lexicographical).
    CrossColumnOrder {
        lesser_field: String,
        greater_field: String,
    },
    /// Ensures that the sum of numeric `part_fields` equals `total_field`.
    SumEqualsTotal {
        part_fields: Vec<String>,
        total_field: String,
    },
    /// Ensures timestamps or sequence IDs are strictly non-decreasing per partition key.
    MonotonicField {
        partition_field: String,
        ts_field: String,
    },
    /// Referential integrity: validates that the field value exists in an in-memory dimension lookup set.
    ForeignKeyExists {
        field: String,
        dimension_set: HashSet<String>,
    },
    /// Validates Luhn / Mod10 checksum (e.g. for credit card numbers, IMEIs, or national identifiers).
    CustomChecksumMod10 { field: String },
}

/// Metadata and payload of a quarantined record rejected by the firewall.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct QuarantinedRecord {
    pub record_id: String,
    pub payload: HashMap<String, String>,
    pub failed_rule: String,
    pub timestamp_ms: u64,
}

/// Pre-evaluation sanitization and normalization policy.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Default)]
pub struct SanitizationPolicy {
    /// If true, trims leading and trailing whitespace from all string fields.
    pub trim_whitespace: bool,
    /// Set of fields to be coerced to UPPERCASE.
    pub uppercase_fields: HashSet<String>,
    /// Set of fields to be coerced to lowercase.
    pub lowercase_fields: HashSet<String>,
    /// Default values applied when a field is missing or empty.
    pub default_values: HashMap<String, String>,
}

impl SanitizationPolicy {
    /// Creates a new default sanitization policy.
    pub fn new() -> Self {
        Self::default()
    }

    /// Enables or disables automatic whitespace trimming.
    pub fn with_trim_whitespace(mut self, enabled: bool) -> Self {
        self.trim_whitespace = enabled;
        self
    }

    /// Adds a field that should be coerced to uppercase.
    pub fn add_uppercase_field(&mut self, field: impl Into<String>) {
        self.uppercase_fields.insert(field.into());
    }

    /// Adds a field that should be coerced to lowercase.
    pub fn add_lowercase_field(&mut self, field: impl Into<String>) {
        self.lowercase_fields.insert(field.into());
    }

    /// Registers a fallback default value for a field if missing or empty.
    pub fn add_default_value(&mut self, field: impl Into<String>, default_val: impl Into<String>) {
        self.default_values.insert(field.into(), default_val.into());
    }

    /// Sanitizes an input record according to the configured policies.
    pub fn sanitize(&self, record: &HashMap<String, String>) -> HashMap<String, String> {
        let mut sanitized = record.clone();

        // 1. Populate default values for missing or empty fields
        for (field, default_val) in &self.default_values {
            sanitized
                .entry(field.clone())
                .or_insert_with(|| default_val.clone());
            if let Some(val) = sanitized.get_mut(field) {
                if val.is_empty() {
                    *val = default_val.clone();
                }
            }
        }

        // 2. Perform case transformations and trimming
        for (field, val) in sanitized.iter_mut() {
            if self.trim_whitespace {
                *val = val.trim().to_string();
            }
            if self.uppercase_fields.contains(field) {
                *val = val.to_uppercase();
            } else if self.lowercase_fields.contains(field) {
                *val = val.to_lowercase();
            }
        }

        sanitized
    }
}

/// Sliding-window quality circuit breaker to abort batch commits or alert operators on anomalous error rates.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct QualityCircuitBreaker {
    pub window_size: usize,
    pub max_error_rate_threshold: f64,
    pub min_samples: usize,
    history: Vec<bool>, // true = passed, false = failed
    tripped: bool,
}

impl QualityCircuitBreaker {
    /// Creates a new circuit breaker with window size, maximum error rate ratio (0.0 to 1.0), and min sample threshold.
    pub fn new(window_size: usize, max_error_rate_threshold: f64, min_samples: usize) -> Self {
        Self {
            window_size: window_size.max(1),
            max_error_rate_threshold: max_error_rate_threshold.clamp(0.0, 1.0),
            min_samples: min_samples.max(1),
            history: Vec::with_capacity(window_size),
            tripped: false,
        }
    }

    /// Records the evaluation result of a record (passed/failed).
    pub fn record_result(&mut self, passed: bool) {
        if self.history.len() >= self.window_size {
            self.history.remove(0);
        }
        self.history.push(passed);

        if self.history.len() >= self.min_samples {
            let error_rate = self.current_error_rate();
            if error_rate > self.max_error_rate_threshold {
                self.tripped = true;
            }
        }
    }

    /// Computes the failure rate in the active sliding window.
    pub fn current_error_rate(&self) -> f64 {
        if self.history.is_empty() {
            return 0.0;
        }
        let failed_count = self.history.iter().filter(|&&passed| !passed).count();
        failed_count as f64 / self.history.len() as f64
    }

    /// Returns whether the circuit breaker has tripped.
    pub fn is_tripped(&self) -> bool {
        self.tripped
    }

    /// Resets the circuit breaker state and historical evaluations.
    pub fn reset(&mut self) {
        self.history.clear();
        self.tripped = false;
    }

    /// Returns the number of samples in the current sliding window.
    pub fn window_sample_count(&self) -> usize {
        self.history.len()
    }
}

/// Inferred physical data type from string sample observation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum InferredDataType {
    Integer,
    Float,
    Boolean,
    String,
    Empty,
}

/// Statistical profile metrics collected for an individual column in a stream.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ColumnStats {
    pub total_count: usize,
    pub non_null_count: usize,
    pub distinct_values: HashSet<String>,
    pub frequency_map: HashMap<String, usize>,
    pub min_int: Option<i64>,
    pub max_int: Option<i64>,
    pub min_float: Option<f64>,
    pub max_float: Option<f64>,
    pub inferred_type: InferredDataType,
}

impl ColumnStats {
    /// Instantiates empty column statistics.
    pub fn new() -> Self {
        Self {
            total_count: 0,
            non_null_count: 0,
            distinct_values: HashSet::new(),
            frequency_map: HashMap::new(),
            min_int: None,
            max_int: None,
            min_float: None,
            max_float: None,
            inferred_type: InferredDataType::Empty,
        }
    }

    /// Observes an optional string value for the column.
    pub fn observe_value(&mut self, value: Option<&String>) {
        self.total_count += 1;
        if let Some(raw) = value {
            let trimmed = raw.trim();
            if !trimmed.is_empty() {
                self.non_null_count += 1;
                self.distinct_values.insert(trimmed.to_string());
                *self.frequency_map.entry(trimmed.to_string()).or_insert(0) += 1;

                if let Ok(int_val) = trimmed.parse::<i64>() {
                    self.min_int = Some(self.min_int.map_or(int_val, |m| m.min(int_val)));
                    self.max_int = Some(self.max_int.map_or(int_val, |m| m.max(int_val)));
                    if self.inferred_type == InferredDataType::Empty
                        || self.inferred_type == InferredDataType::Integer
                    {
                        self.inferred_type = InferredDataType::Integer;
                    }
                } else if let Ok(float_val) = trimmed.parse::<f64>() {
                    self.min_float = Some(self.min_float.map_or(float_val, |m| m.min(float_val)));
                    self.max_float = Some(self.max_float.map_or(float_val, |m| m.max(float_val)));
                    if self.inferred_type == InferredDataType::Empty
                        || self.inferred_type == InferredDataType::Integer
                        || self.inferred_type == InferredDataType::Float
                    {
                        self.inferred_type = InferredDataType::Float;
                    }
                } else if trimmed.eq_ignore_ascii_case("true")
                    || trimmed.eq_ignore_ascii_case("false")
                {
                    if self.inferred_type == InferredDataType::Empty
                        || self.inferred_type == InferredDataType::Boolean
                    {
                        self.inferred_type = InferredDataType::Boolean;
                    } else {
                        self.inferred_type = InferredDataType::String;
                    }
                } else {
                    self.inferred_type = InferredDataType::String;
                }
            }
        }
    }
}

impl Default for ColumnStats {
    fn default() -> Self {
        Self::new()
    }
}

/// Comprehensive column profile report for automated schema diagnostics.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ColumnProfileReport {
    pub column_name: String,
    pub total_records: usize,
    pub non_null_records: usize,
    pub completeness_ratio: f64,
    pub cardinality: usize,
    pub inferred_type: InferredDataType,
    pub heavy_hitters: Vec<(String, usize)>,
    pub min_int: Option<i64>,
    pub max_int: Option<i64>,
}

/// Streaming column profiler and automatic constraint suggester (style AWS Deequ).
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct StreamColumnProfiler {
    pub warmup_capacity: usize,
    pub observed_count: usize,
    columns: HashMap<String, ColumnStats>,
}

impl StreamColumnProfiler {
    /// Creates a new profiler with a warmup observation capacity.
    pub fn new(warmup_capacity: usize) -> Self {
        Self {
            warmup_capacity,
            observed_count: 0,
            columns: HashMap::new(),
        }
    }

    /// Observes a single record in the stream and updates statistical metrics across all columns.
    pub fn observe(&mut self, record: &HashMap<String, String>) {
        self.observed_count += 1;

        // Update previously seen columns
        for (col, stats) in self.columns.iter_mut() {
            let val = record.get(col);
            stats.observe_value(val);
        }

        // Register newly discovered columns in this record
        for (col, val) in record {
            if !self.columns.contains_key(col) {
                let mut stats = ColumnStats::new();
                for _ in 1..self.observed_count {
                    stats.observe_value(None);
                }
                stats.observe_value(Some(val));
                self.columns.insert(col.clone(), stats);
            }
        }
    }

    /// Checks if the profiler has observed enough records to complete warmup.
    pub fn is_warmup_complete(&self) -> bool {
        self.observed_count >= self.warmup_capacity
    }

    /// Generates detailed diagnostic profile reports for each column.
    pub fn generate_reports(&self) -> HashMap<String, ColumnProfileReport> {
        let mut reports = HashMap::new();
        for (col, stats) in &self.columns {
            let completeness = if stats.total_count > 0 {
                stats.non_null_count as f64 / stats.total_count as f64
            } else {
                0.0
            };

            let mut freq_vec: Vec<(String, usize)> = stats
                .frequency_map
                .iter()
                .map(|(k, &v)| (k.clone(), v))
                .collect();
            freq_vec.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
            freq_vec.truncate(5);

            reports.insert(
                col.clone(),
                ColumnProfileReport {
                    column_name: col.clone(),
                    total_records: stats.total_count,
                    non_null_records: stats.non_null_count,
                    completeness_ratio: completeness,
                    cardinality: stats.distinct_values.len(),
                    inferred_type: stats.inferred_type,
                    heavy_hitters: freq_vec,
                    min_int: stats.min_int,
                    max_int: stats.max_int,
                },
            );
        }
        reports
    }

    /// Automatically suggests data quality rules based on empirical stream observations.
    pub fn suggest_quality_rules(
        &self,
        min_completeness_threshold: f64,
        max_cardinality_for_enum: usize,
    ) -> Vec<QualityRule> {
        let mut suggested = Vec::new();
        let reports = self.generate_reports();

        let mut cols: Vec<String> = reports.keys().cloned().collect();
        cols.sort();

        for col in cols {
            let report = &reports[&col];
            if report.total_records == 0 {
                continue;
            }

            // 1. High completeness -> NotEmpty rule
            if report.completeness_ratio >= min_completeness_threshold {
                suggested.push(QualityRule::NotEmpty { field: col.clone() });
            }

            // 2. Integer type with valid bounds -> IntRange rule
            if report.inferred_type == InferredDataType::Integer {
                if let (Some(min), Some(max)) = (report.min_int, report.max_int) {
                    suggested.push(QualityRule::IntRange {
                        field: col.clone(),
                        min,
                        max,
                    });
                }
            }

            // 3. Low cardinality categorical strings -> AllowedValues rule
            if report.cardinality > 0
                && report.cardinality <= max_cardinality_for_enum
                && report.inferred_type != InferredDataType::Integer
            {
                let mut allowed: Vec<String> = report
                    .heavy_hitters
                    .iter()
                    .map(|(k, _)| k.clone())
                    .collect();
                allowed.sort();
                suggested.push(QualityRule::AllowedValues {
                    field: col.clone(),
                    allowed,
                });
            }

            // 4. Shared common prefix (>= 3 chars) -> PrefixMatch rule
            if let Some(stats) = self.columns.get(&col) {
                if stats.distinct_values.len() >= 2 {
                    let mut common_prefix: Option<String> = None;
                    for val in &stats.distinct_values {
                        match &common_prefix {
                            None => common_prefix = Some(val.clone()),
                            Some(pref) => {
                                let mut matched = String::new();
                                for (c1, c2) in pref.chars().zip(val.chars()) {
                                    if c1 == c2 {
                                        matched.push(c1);
                                    } else {
                                        break;
                                    }
                                }
                                common_prefix = Some(matched);
                            }
                        }
                    }
                    if let Some(prefix) = common_prefix {
                        if prefix.len() >= 3 {
                            suggested.push(QualityRule::PrefixMatch {
                                field: col.clone(),
                                prefix,
                            });
                        }
                    }
                }
            }
        }

        suggested
    }
}

/// Helper function implementing the standard Luhn Mod10 checksum algorithm.
fn compute_luhn_mod10(value: &str) -> bool {
    let digits: Vec<u32> = value.chars().filter_map(|c| c.to_digit(10)).collect();
    if digits.is_empty() || digits.len() != value.trim().len() {
        return false;
    }
    let mut sum = 0;
    let mut double = false;
    for &digit in digits.iter().rev() {
        if double {
            let doubled = digit * 2;
            sum += if doubled > 9 { doubled - 9 } else { doubled };
        } else {
            sum += digit;
        }
        double = !double;
    }
    sum % 10 == 0
}

/// Production Data Quality Firewall protecting streaming ingestion and checkpoints.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DataQualityFirewall {
    rules: Vec<QualityRule>,
    extended_rules: Vec<ExtendedQualityRule>,
    quarantined: Vec<QuarantinedRecord>,
    total_evaluated: usize,
    total_passed: usize,
    circuit_breaker: Option<QualityCircuitBreaker>,
    sanitization_policy: Option<SanitizationPolicy>,
    monotonic_partition_state: HashMap<String, i64>,
}

impl DataQualityFirewall {
    /// Creates an empty data quality firewall.
    pub fn new() -> Self {
        Self {
            rules: Vec::new(),
            extended_rules: Vec::new(),
            quarantined: Vec::new(),
            total_evaluated: 0,
            total_passed: 0,
            circuit_breaker: None,
            sanitization_policy: None,
            monotonic_partition_state: HashMap::new(),
        }
    }

    /// Adds a standard single-column quality rule.
    pub fn add_rule(&mut self, rule: QualityRule) {
        self.rules.push(rule);
    }

    /// Adds an extended multi-column or referential rule.
    pub fn add_extended_rule(&mut self, rule: ExtendedQualityRule) {
        self.extended_rules.push(rule);
    }

    /// Attaches an automatic batch circuit breaker.
    pub fn with_circuit_breaker(mut self, breaker: QualityCircuitBreaker) -> Self {
        self.circuit_breaker = Some(breaker);
        self
    }

    /// Configures pre-validation sanitization policy using builder pattern.
    pub fn with_sanitization_policy(mut self, policy: SanitizationPolicy) -> Self {
        self.sanitization_policy = Some(policy);
        self
    }

    /// Sets or updates the sanitization policy.
    pub fn set_sanitization_policy(&mut self, policy: SanitizationPolicy) {
        self.sanitization_policy = Some(policy);
    }

    /// Returns a reference to the active circuit breaker if attached.
    pub fn circuit_breaker(&self) -> Option<&QualityCircuitBreaker> {
        self.circuit_breaker.as_ref()
    }

    /// Returns a mutable reference to the circuit breaker.
    pub fn circuit_breaker_mut(&mut self) -> Option<&mut QualityCircuitBreaker> {
        self.circuit_breaker.as_mut()
    }

    /// Returns whether the associated circuit breaker is currently tripped.
    pub fn circuit_breaker_tripped(&self) -> bool {
        self.circuit_breaker
            .as_ref()
            .is_some_and(|cb| cb.is_tripped())
    }

    /// Sanitizes the record first and evaluates all quality rules against the cleaned data.
    pub fn sanitize_and_evaluate(
        &mut self,
        record_id: &str,
        record: &HashMap<String, String>,
        timestamp_ms: u64,
    ) -> (bool, HashMap<String, String>) {
        let cleaned = if let Some(ref policy) = self.sanitization_policy {
            policy.sanitize(record)
        } else {
            record.clone()
        };

        let passed = self.evaluate(record_id, &cleaned, timestamp_ms);
        (passed, cleaned)
    }

    /// Evaluates a raw record against all registered rules. If rules fail or breaker is tripped, record is quarantined.
    pub fn evaluate(
        &mut self,
        record_id: &str,
        record: &HashMap<String, String>,
        timestamp_ms: u64,
    ) -> bool {
        self.total_evaluated += 1;

        // Check if circuit breaker has tripped
        if self.circuit_breaker_tripped() {
            self.quarantined.push(QuarantinedRecord {
                record_id: record_id.to_string(),
                payload: record.clone(),
                failed_rule: "CircuitBreakerTripped".to_string(),
                timestamp_ms,
            });
            if let Some(ref mut cb) = self.circuit_breaker {
                cb.record_result(false);
            }
            return false;
        }

        // 1. Evaluate standard QualityRules
        for rule in &self.rules {
            let pass = match rule {
                QualityRule::NotEmpty { field } => record
                    .get(field)
                    .map(|s| !s.trim().is_empty())
                    .unwrap_or(false),
                QualityRule::IntRange { field, min, max } => record
                    .get(field)
                    .and_then(|s| s.parse::<i64>().ok())
                    .map(|v| v >= *min && v <= *max)
                    .unwrap_or(false),
                QualityRule::AllowedValues { field, allowed } => record
                    .get(field)
                    .map(|s| allowed.contains(s))
                    .unwrap_or(false),
                QualityRule::PrefixMatch { field, prefix } => record
                    .get(field)
                    .map(|s| s.starts_with(prefix))
                    .unwrap_or(false),
            };

            if !pass {
                let rule_desc = format!("{:?}", rule);
                self.quarantined.push(QuarantinedRecord {
                    record_id: record_id.to_string(),
                    payload: record.clone(),
                    failed_rule: rule_desc,
                    timestamp_ms,
                });
                if let Some(ref mut cb) = self.circuit_breaker {
                    cb.record_result(false);
                }
                return false;
            }
        }

        // 2. Evaluate ExtendedQualityRules
        for ext_rule in &self.extended_rules {
            let pass = match ext_rule {
                ExtendedQualityRule::CrossColumnOrder {
                    lesser_field,
                    greater_field,
                } => match (record.get(lesser_field), record.get(greater_field)) {
                    (Some(l_str), Some(g_str)) => {
                        if let (Ok(l_val), Ok(g_val)) = (l_str.parse::<f64>(), g_str.parse::<f64>())
                        {
                            l_val <= g_val
                        } else {
                            l_str <= g_str
                        }
                    }
                    _ => false,
                },
                ExtendedQualityRule::SumEqualsTotal {
                    part_fields,
                    total_field,
                } => {
                    let mut sum = 0i64;
                    let mut valid = true;
                    for part in part_fields {
                        if let Some(v_str) = record.get(part) {
                            if let Ok(v) = v_str.parse::<i64>() {
                                sum += v;
                            } else {
                                valid = false;
                                break;
                            }
                        } else {
                            valid = false;
                            break;
                        }
                    }
                    if valid {
                        if let Some(t_str) = record.get(total_field) {
                            if let Ok(tot) = t_str.parse::<i64>() {
                                sum == tot
                            } else {
                                false
                            }
                        } else {
                            false
                        }
                    } else {
                        false
                    }
                }
                ExtendedQualityRule::MonotonicField {
                    partition_field,
                    ts_field,
                } => {
                    if let (Some(part_val), Some(ts_str)) =
                        (record.get(partition_field), record.get(ts_field))
                    {
                        if let Ok(ts) = ts_str.parse::<i64>() {
                            let key = format!("{}:{}", partition_field, part_val);
                            if let Some(&last_ts) = self.monotonic_partition_state.get(&key) {
                                if ts < last_ts {
                                    false
                                } else {
                                    self.monotonic_partition_state.insert(key, ts);
                                    true
                                }
                            } else {
                                self.monotonic_partition_state.insert(key, ts);
                                true
                            }
                        } else {
                            false
                        }
                    } else {
                        false
                    }
                }
                ExtendedQualityRule::ForeignKeyExists {
                    field,
                    dimension_set,
                } => record
                    .get(field)
                    .map(|v| dimension_set.contains(v))
                    .unwrap_or(false),
                ExtendedQualityRule::CustomChecksumMod10 { field } => record
                    .get(field)
                    .map(|v| compute_luhn_mod10(v))
                    .unwrap_or(false),
            };

            if !pass {
                let rule_desc = format!("{:?}", ext_rule);
                self.quarantined.push(QuarantinedRecord {
                    record_id: record_id.to_string(),
                    payload: record.clone(),
                    failed_rule: rule_desc,
                    timestamp_ms,
                });
                if let Some(ref mut cb) = self.circuit_breaker {
                    cb.record_result(false);
                }
                return false;
            }
        }

        // Passed all rules
        self.total_passed += 1;
        if let Some(ref mut cb) = self.circuit_breaker {
            cb.record_result(true);
        }
        true
    }

    /// Calculates the compliance ratio (passed / evaluated) in range [0.0, 1.0]. Returns 1.0 if empty.
    pub fn compliance_ratio(&self) -> f64 {
        if self.total_evaluated == 0 {
            1.0
        } else {
            self.total_passed as f64 / self.total_evaluated as f64
        }
    }

    /// Returns a slice of all currently quarantined records.
    pub fn quarantined_records(&self) -> &[QuarantinedRecord] {
        &self.quarantined
    }

    /// Total count of evaluated records.
    pub fn total_evaluated(&self) -> usize {
        self.total_evaluated
    }

    /// Total count of successfully passed records.
    pub fn total_passed(&self) -> usize {
        self.total_passed
    }

    /// Total count of quarantined records.
    pub fn total_quarantined(&self) -> usize {
        self.quarantined.len()
    }

    /// Clears the quarantined record buffer.
    pub fn clear_quarantine(&mut self) {
        self.quarantined.clear();
    }
}

impl Default for DataQualityFirewall {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_not_empty_rule() {
        let mut firewall = DataQualityFirewall::new();
        firewall.add_rule(QualityRule::NotEmpty {
            field: "user_id".to_string(),
        });

        let mut valid = HashMap::new();
        valid.insert("user_id".to_string(), "usr_12345".to_string());
        assert!(firewall.evaluate("rec_1", &valid, 1000));

        let mut empty = HashMap::new();
        empty.insert("user_id".to_string(), "   ".to_string());
        assert!(!firewall.evaluate("rec_2", &empty, 1001));

        let missing = HashMap::new();
        assert!(!firewall.evaluate("rec_3", &missing, 1002));
        assert_eq!(firewall.quarantined_records().len(), 2);
    }

    #[test]
    fn test_int_range_rule() {
        let mut firewall = DataQualityFirewall::new();
        firewall.add_rule(QualityRule::IntRange {
            field: "age".to_string(),
            min: 18,
            max: 120,
        });

        let mut rec = HashMap::new();
        rec.insert("age".to_string(), "25".to_string());
        assert!(firewall.evaluate("rec_1", &rec, 1000));

        rec.insert("age".to_string(), "17".to_string());
        assert!(!firewall.evaluate("rec_2", &rec, 1001));

        rec.insert("age".to_string(), "121".to_string());
        assert!(!firewall.evaluate("rec_3", &rec, 1002));

        rec.insert("age".to_string(), "not_a_number".to_string());
        assert!(!firewall.evaluate("rec_4", &rec, 1003));
    }

    #[test]
    fn test_allowed_values_rule() {
        let mut firewall = DataQualityFirewall::new();
        firewall.add_rule(QualityRule::AllowedValues {
            field: "status".to_string(),
            allowed: vec![
                "PENDING".to_string(),
                "ACTIVE".to_string(),
                "ARCHIVED".to_string(),
            ],
        });

        let mut rec = HashMap::new();
        rec.insert("status".to_string(), "ACTIVE".to_string());
        assert!(firewall.evaluate("rec_1", &rec, 1000));

        rec.insert("status".to_string(), "DELETED".to_string());
        assert!(!firewall.evaluate("rec_2", &rec, 1001));
    }

    #[test]
    fn test_prefix_match_rule() {
        let mut firewall = DataQualityFirewall::new();
        firewall.add_rule(QualityRule::PrefixMatch {
            field: "invoice_no".to_string(),
            prefix: "INV-2026-".to_string(),
        });

        let mut rec = HashMap::new();
        rec.insert("invoice_no".to_string(), "INV-2026-00891".to_string());
        assert!(firewall.evaluate("rec_1", &rec, 1000));

        rec.insert("invoice_no".to_string(), "REC-2026-00891".to_string());
        assert!(!firewall.evaluate("rec_2", &rec, 1001));
    }

    #[test]
    fn test_cross_column_order() {
        let mut firewall = DataQualityFirewall::new();
        firewall.add_extended_rule(ExtendedQualityRule::CrossColumnOrder {
            lesser_field: "start_time".to_string(),
            greater_field: "end_time".to_string(),
        });

        let mut valid = HashMap::new();
        valid.insert("start_time".to_string(), "100".to_string());
        valid.insert("end_time".to_string(), "150".to_string());
        assert!(firewall.evaluate("rec_1", &valid, 1000));

        let mut invalid = HashMap::new();
        invalid.insert("start_time".to_string(), "200".to_string());
        invalid.insert("end_time".to_string(), "150".to_string());
        assert!(!firewall.evaluate("rec_2", &invalid, 1001));
    }

    #[test]
    fn test_sum_equals_total() {
        let mut firewall = DataQualityFirewall::new();
        firewall.add_extended_rule(ExtendedQualityRule::SumEqualsTotal {
            part_fields: vec![
                "subtotal".to_string(),
                "tax".to_string(),
                "shipping".to_string(),
            ],
            total_field: "grand_total".to_string(),
        });

        let mut valid = HashMap::new();
        valid.insert("subtotal".to_string(), "100".to_string());
        valid.insert("tax".to_string(), "15".to_string());
        valid.insert("shipping".to_string(), "10".to_string());
        valid.insert("grand_total".to_string(), "125".to_string());
        assert!(firewall.evaluate("rec_1", &valid, 1000));

        let mut invalid = HashMap::new();
        invalid.insert("subtotal".to_string(), "100".to_string());
        invalid.insert("tax".to_string(), "15".to_string());
        invalid.insert("shipping".to_string(), "10".to_string());
        invalid.insert("grand_total".to_string(), "130".to_string());
        assert!(!firewall.evaluate("rec_2", &invalid, 1001));
    }

    #[test]
    fn test_monotonic_field() {
        let mut firewall = DataQualityFirewall::new();
        firewall.add_extended_rule(ExtendedQualityRule::MonotonicField {
            partition_field: "device_id".to_string(),
            ts_field: "sequence_no".to_string(),
        });

        let mut r1 = HashMap::new();
        r1.insert("device_id".to_string(), "dev_A".to_string());
        r1.insert("sequence_no".to_string(), "10".to_string());
        assert!(firewall.evaluate("rec_1", &r1, 1000));

        let mut r2 = HashMap::new();
        r2.insert("device_id".to_string(), "dev_A".to_string());
        r2.insert("sequence_no".to_string(), "15".to_string());
        assert!(firewall.evaluate("rec_2", &r2, 1001));

        // Backward timestamp for dev_A should fail
        let mut r3 = HashMap::new();
        r3.insert("device_id".to_string(), "dev_A".to_string());
        r3.insert("sequence_no".to_string(), "12".to_string());
        assert!(!firewall.evaluate("rec_3", &r3, 1002));

        // Distinct partition dev_B starts independently
        let mut r4 = HashMap::new();
        r4.insert("device_id".to_string(), "dev_B".to_string());
        r4.insert("sequence_no".to_string(), "5".to_string());
        assert!(firewall.evaluate("rec_4", &r4, 1003));
    }

    #[test]
    fn test_foreign_key_exists() {
        let mut valid_tenants = HashSet::new();
        valid_tenants.insert("tenant_alpha".to_string());
        valid_tenants.insert("tenant_beta".to_string());

        let mut firewall = DataQualityFirewall::new();
        firewall.add_extended_rule(ExtendedQualityRule::ForeignKeyExists {
            field: "tenant_id".to_string(),
            dimension_set: valid_tenants,
        });

        let mut rec = HashMap::new();
        rec.insert("tenant_id".to_string(), "tenant_alpha".to_string());
        assert!(firewall.evaluate("rec_1", &rec, 1000));

        rec.insert("tenant_id".to_string(), "tenant_unknown".to_string());
        assert!(!firewall.evaluate("rec_2", &rec, 1001));
    }

    #[test]
    fn test_checksum_mod10_luhn() {
        let mut firewall = DataQualityFirewall::new();
        firewall.add_extended_rule(ExtendedQualityRule::CustomChecksumMod10 {
            field: "cc_number".to_string(),
        });

        // Valid Luhn test numbers
        let mut valid = HashMap::new();
        valid.insert("cc_number".to_string(), "79927398713".to_string());
        assert!(firewall.evaluate("rec_1", &valid, 1000));

        let mut valid_visa = HashMap::new();
        valid_visa.insert("cc_number".to_string(), "49927398716".to_string());
        assert!(firewall.evaluate("rec_2", &valid_visa, 1001));

        // Invalid Luhn checksum
        let mut invalid = HashMap::new();
        invalid.insert("cc_number".to_string(), "79927398714".to_string());
        assert!(!firewall.evaluate("rec_3", &invalid, 1002));
    }

    #[test]
    fn test_circuit_breaker_tripping() {
        let breaker = QualityCircuitBreaker::new(4, 0.40, 4);
        let mut firewall = DataQualityFirewall::new().with_circuit_breaker(breaker);
        firewall.add_rule(QualityRule::NotEmpty {
            field: "id".to_string(),
        });

        let mut good = HashMap::new();
        good.insert("id".to_string(), "1".to_string());
        let bad = HashMap::new();

        // Feed: 2 good, 2 bad -> 50% error rate > 40% threshold -> trips breaker
        assert!(firewall.evaluate("r1", &good, 100));
        assert!(firewall.evaluate("r2", &good, 101));
        assert!(!firewall.evaluate("r3", &bad, 102));
        assert!(!firewall.evaluate("r4", &bad, 103));

        assert!(firewall.circuit_breaker_tripped());
        // Even a good record is rejected once tripped
        assert!(!firewall.evaluate("r5", &good, 104));
        assert_eq!(
            firewall.quarantined_records().last().unwrap().failed_rule,
            "CircuitBreakerTripped"
        );
    }

    #[test]
    fn test_sanitization_policy_and_evaluate() {
        let mut policy = SanitizationPolicy::new().with_trim_whitespace(true);
        policy.add_uppercase_field("country_code");
        policy.add_lowercase_field("email");
        policy.add_default_value("currency", "USD");

        let mut firewall = DataQualityFirewall::new().with_sanitization_policy(policy);
        firewall.add_rule(QualityRule::AllowedValues {
            field: "country_code".to_string(),
            allowed: vec!["US".to_string(), "BR".to_string()],
        });

        let mut raw = HashMap::new();
        raw.insert("country_code".to_string(), "  br  ".to_string());
        raw.insert("email".to_string(), "USER@EXAMPLE.COM ".to_string());

        let (passed, cleaned) = firewall.sanitize_and_evaluate("rec_1", &raw, 1000);
        assert!(passed);
        assert_eq!(cleaned.get("country_code").unwrap(), "BR");
        assert_eq!(cleaned.get("email").unwrap(), "user@example.com");
        assert_eq!(cleaned.get("currency").unwrap(), "USD");
    }

    #[test]
    fn test_stream_column_profiler_statistics() {
        let mut profiler = StreamColumnProfiler::new(10);

        for i in 1..=10 {
            let mut record = HashMap::new();
            record.insert("id".to_string(), i.to_string());
            record.insert(
                "category".to_string(),
                if i % 2 == 0 {
                    "A".to_string()
                } else {
                    "B".to_string()
                },
            );
            record.insert("score".to_string(), format!("{}.5", i));
            if i <= 8 {
                record.insert("optional_field".to_string(), "present".to_string());
            }
            profiler.observe(&record);
        }

        assert!(profiler.is_warmup_complete());
        let reports = profiler.generate_reports();

        let id_rep = reports.get("id").unwrap();
        assert_eq!(id_rep.inferred_type, InferredDataType::Integer);
        assert_eq!(id_rep.min_int, Some(1));
        assert_eq!(id_rep.max_int, Some(10));
        assert_eq!(id_rep.completeness_ratio, 1.0);

        let cat_rep = reports.get("category").unwrap();
        assert_eq!(cat_rep.cardinality, 2);

        let opt_rep = reports.get("optional_field").unwrap();
        assert_eq!(opt_rep.completeness_ratio, 0.8);
    }

    #[test]
    fn test_auto_constraint_suggestion_deequ() {
        let mut profiler = StreamColumnProfiler::new(5);

        for i in 1..=5 {
            let mut record = HashMap::new();
            record.insert("code".to_string(), format!("TXN-{:04}", i));
            record.insert("amount".to_string(), format!("{}", i * 10));
            record.insert("tier".to_string(), "GOLD".to_string());
            profiler.observe(&record);
        }

        let suggestions = profiler.suggest_quality_rules(0.95, 3);
        assert!(!suggestions.is_empty());

        let has_not_empty = suggestions.iter().any(|r| match r {
            QualityRule::NotEmpty { field } => field == "code" || field == "amount",
            _ => false,
        });
        assert!(has_not_empty);

        let has_prefix_match = suggestions.iter().any(|r| match r {
            QualityRule::PrefixMatch { field, prefix } => field == "code" && prefix == "TXN-000",
            _ => false,
        });
        assert!(has_prefix_match);

        let has_int_range = suggestions.iter().any(|r| match r {
            QualityRule::IntRange { field, min, max } => {
                field == "amount" && *min == 10 && *max == 50
            }
            _ => false,
        });
        assert!(has_int_range);
    }

    #[test]
    fn test_full_integrated_data_quality_firewall() {
        let mut policy = SanitizationPolicy::new().with_trim_whitespace(true);
        policy.add_default_value("currency", "BRL");

        let breaker = QualityCircuitBreaker::new(5, 0.50, 2);

        let mut firewall = DataQualityFirewall::new()
            .with_sanitization_policy(policy)
            .with_circuit_breaker(breaker);

        firewall.add_rule(QualityRule::NotEmpty {
            field: "order_id".to_string(),
        });
        firewall.add_rule(QualityRule::AllowedValues {
            field: "currency".to_string(),
            allowed: vec!["BRL".to_string(), "USD".to_string()],
        });
        firewall.add_extended_rule(ExtendedQualityRule::SumEqualsTotal {
            part_fields: vec!["item_total".to_string(), "tax".to_string()],
            total_field: "final_total".to_string(),
        });

        let mut rec1 = HashMap::new();
        rec1.insert("order_id".to_string(), "ORD-1".to_string());
        rec1.insert("item_total".to_string(), "90".to_string());
        rec1.insert("tax".to_string(), "10".to_string());
        rec1.insert("final_total".to_string(), "100".to_string());

        let (passed, _) = firewall.sanitize_and_evaluate("r1", &rec1, 1000);
        assert!(passed);
        assert_eq!(firewall.total_passed(), 1);
        assert_eq!(firewall.compliance_ratio(), 1.0);

        let mut rec2_bad = HashMap::new();
        rec2_bad.insert("order_id".to_string(), "ORD-2".to_string());
        rec2_bad.insert("item_total".to_string(), "50".to_string());
        rec2_bad.insert("tax".to_string(), "5".to_string());
        rec2_bad.insert("final_total".to_string(), "999".to_string());

        let (passed2, _) = firewall.sanitize_and_evaluate("r2", &rec2_bad, 1001);
        assert!(!passed2);
        assert_eq!(firewall.total_quarantined(), 1);
        assert_eq!(firewall.compliance_ratio(), 0.5);
    }
}
