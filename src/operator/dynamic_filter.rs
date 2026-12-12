//! Dynamic filter operator for high-throughput streaming pipelines with zero-downtime hot swapping.
//!
//! Enterprise streaming architectures require updating business filtering logic on the fly
//! without restarting long-running topology state or dropping in-flight elements.
//!
//! This module provides:
//! 1. **Public Core API**: Preserves `RuleCondition`, `RuleAction`, `DynamicRule`, `FilterVerdict`,
//!    and `DynamicFilterOperator` (`new`, `apply_broadcast_rules`, `evaluate`, `active_version`, `stats`).
//! 2. **Composite Boolean Expressions**: Arbitrarily deep boolean trees (`CompositeCondition`: `All`, `Any`, `Not`, `Leaf`).
//! 3. **Predicate Index Engine**: Rete/Pub-Sub inverted indexing (`PredicateIndexEngine`) mapping keys,
//!    tags, and numerical bounds to avoid linear $O(N)$ rule evaluations on large rule sets.
//! 4. **Deterministic Canary / A/B Rollout**: `CanaryRolloutSpec` and `evaluate_with_canary` with
//!    consistent hashing ($\text{hash}(\text{key}) \pmod{100} < \text{canary\_pct}$), candidate impact metrics,
//!    safe promotions (`promote_canary`), and instant rollbacks (`rollback_canary`).
//! 5. **Rule Hit-Count Auditing & Dead-Rule Detection**: Tracks per-rule hit counters (`rule_hit_counts`)
//!    and reports zero-hit / unreachable rules (`dead_rules`).

use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap, HashSet};

/// Primitive leaf condition evaluated against incoming streaming records.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum RuleCondition {
    /// Matches if the stream record key belongs to the given set.
    KeyInSet(HashSet<String>),
    /// Matches if the stream record numerical value is strictly greater than the threshold.
    ValueGreaterThan(i64),
    /// Matches if the stream record numerical value falls within the inclusive range `[min, max]`.
    ValueBetween(i64, i64),
    /// Matches if the record metadata tag equals the expected string value.
    TagEquals { tag: String, expected: String },
}

impl RuleCondition {
    /// Evaluates this primitive condition against record attributes.
    #[inline]
    pub fn matches(&self, key: &str, value: i64, tags: &HashMap<String, String>) -> bool {
        match self {
            RuleCondition::KeyInSet(keys) => keys.contains(key),
            RuleCondition::ValueGreaterThan(threshold) => value > *threshold,
            RuleCondition::ValueBetween(min, max) => value >= *min && value <= *max,
            RuleCondition::TagEquals { tag, expected } => tags.get(tag) == Some(expected),
        }
    }
}

/// Arbitrarily nested boolean condition tree enabling industrial policy expressions.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum CompositeCondition {
    /// Logical AND: all child conditions must evaluate to true (empty evaluates to true).
    All(Vec<CompositeCondition>),
    /// Logical OR: at least one child condition must evaluate to true (empty evaluates to false).
    Any(Vec<CompositeCondition>),
    /// Logical NOT: inverts the evaluation of the nested child condition.
    Not(Box<CompositeCondition>),
    /// Leaf wrapping a primitive `RuleCondition`.
    Leaf(RuleCondition),
}

impl CompositeCondition {
    /// Convenience constructor for a leaf condition.
    pub fn leaf(cond: RuleCondition) -> Self {
        CompositeCondition::Leaf(cond)
    }

    /// Convenience constructor for an AND composite condition.
    pub fn and(conditions: Vec<CompositeCondition>) -> Self {
        CompositeCondition::All(conditions)
    }

    /// Convenience constructor for an OR composite condition.
    pub fn or(conditions: Vec<CompositeCondition>) -> Self {
        CompositeCondition::Any(conditions)
    }

    /// Convenience constructor for a NOT composite condition.
    pub fn negate(condition: CompositeCondition) -> Self {
        CompositeCondition::Not(Box::new(condition))
    }

    /// Evaluates the entire composite expression recursively against record attributes.
    pub fn matches(&self, key: &str, value: i64, tags: &HashMap<String, String>) -> bool {
        match self {
            CompositeCondition::All(children) => {
                children.iter().all(|child| child.matches(key, value, tags))
            }
            CompositeCondition::Any(children) => {
                children.iter().any(|child| child.matches(key, value, tags))
            }
            CompositeCondition::Not(inner) => !inner.matches(key, value, tags),
            CompositeCondition::Leaf(leaf_cond) => leaf_cond.matches(key, value, tags),
        }
    }

    /// Calculates the maximum depth of this expression tree.
    pub fn depth(&self) -> usize {
        match self {
            CompositeCondition::All(children) | CompositeCondition::Any(children) => {
                1 + children.iter().map(|c| c.depth()).max().unwrap_or(0)
            }
            CompositeCondition::Not(inner) => 1 + inner.depth(),
            CompositeCondition::Leaf(_) => 1,
        }
    }

    /// Counts total AST nodes in this composite condition.
    pub fn node_count(&self) -> usize {
        match self {
            CompositeCondition::All(children) | CompositeCondition::Any(children) => {
                1 + children.iter().map(|c| c.node_count()).sum::<usize>()
            }
            CompositeCondition::Not(inner) => 1 + inner.node_count(),
            CompositeCondition::Leaf(_) => 1,
        }
    }
}

/// Action to apply when a rule condition matches.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum RuleAction {
    /// Forward record downstream through the primary output channel.
    Allow,
    /// Discard record immediately from the processing pipeline.
    Drop,
    /// Divert record into an isolated side-output channel for auditing or dead-letter processing.
    RouteToSideOutput(String),
}

/// Decision verdict returned by the dynamic filter operator after evaluation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum FilterVerdict {
    /// Element is accepted and flows through the normal pipeline.
    Allowed,
    /// Element was dropped by a specific rule.
    Dropped { by_rule: String },
    /// Element was diverted to a named side output by a specific rule.
    Routed {
        side_output: String,
        by_rule: String,
    },
}

impl FilterVerdict {
    /// Returns true if the element was allowed through.
    #[inline]
    pub fn is_allowed(&self) -> bool {
        matches!(self, FilterVerdict::Allowed)
    }

    /// Returns true if the element was dropped.
    #[inline]
    pub fn is_dropped(&self) -> bool {
        matches!(self, FilterVerdict::Dropped { .. })
    }

    /// Returns true if the element was routed to a side output.
    #[inline]
    pub fn is_routed(&self) -> bool {
        matches!(self, FilterVerdict::Routed { .. })
    }
}

/// Dynamic filtering rule specification supporting backward compatibility and composite expressions.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DynamicRule {
    /// Unique rule identifier for auditing and telemetry.
    pub id: String,
    /// Primitive condition for backward compatibility.
    pub condition: RuleCondition,
    /// Action to execute when this rule fires.
    pub action: RuleAction,
    /// Execution priority; higher values take precedence during evaluation.
    pub priority: i32,
    /// Optional composite boolean expression. If present, overrides `condition`.
    #[serde(default)]
    pub composite_condition: Option<CompositeCondition>,
}

impl DynamicRule {
    /// Constructs a basic dynamic rule with a single leaf condition.
    pub fn new(
        id: impl Into<String>,
        condition: RuleCondition,
        action: RuleAction,
        priority: i32,
    ) -> Self {
        Self {
            id: id.into(),
            condition,
            action,
            priority,
            composite_condition: None,
        }
    }

    /// Constructs a dynamic rule with a composite boolean expression tree.
    pub fn with_composite(
        id: impl Into<String>,
        composite: CompositeCondition,
        action: RuleAction,
        priority: i32,
    ) -> Self {
        Self {
            id: id.into(),
            condition: RuleCondition::KeyInSet(HashSet::new()),
            action,
            priority,
            composite_condition: Some(composite),
        }
    }

    /// Evaluates this rule against the provided record attributes.
    #[inline]
    pub fn matches(&self, key: &str, value: i64, tags: &HashMap<String, String>) -> bool {
        if let Some(ref comp) = self.composite_condition {
            comp.matches(key, value, tags)
        } else {
            self.condition.matches(key, value, tags)
        }
    }
}

/// Numerical interval condition used in predicate indexing.
#[derive(Debug, Clone, PartialEq, Eq)]
enum NumericBound {
    GreaterThan(i64),
    Between(i64, i64),
}

impl NumericBound {
    #[inline]
    fn matches(&self, val: i64) -> bool {
        match self {
            NumericBound::GreaterThan(t) => val > *t,
            NumericBound::Between(min, max) => val >= *min && val <= *max,
        }
    }
}

/// Inverted predicate index engine (Rete / Pub-Sub pattern) for sub-linear rule candidate selection.
#[derive(Debug, Clone, Default)]
pub struct PredicateIndexEngine {
    /// Inverted index for exact key lookups: key -> list of rule IDs.
    key_to_rules: HashMap<String, Vec<String>>,
    /// Inverted index for tag values: (tag_name, tag_value) -> list of rule IDs.
    tag_to_rules: HashMap<(String, String), Vec<String>>,
    /// Indexed numerical bounds.
    numeric_rules: Vec<(NumericBound, String)>,
    /// Fallback list of rules that cannot be indexed by a simple point predicate.
    universal_rules: Vec<String>,
}

impl PredicateIndexEngine {
    /// Creates an empty inverted index engine.
    pub fn new() -> Self {
        Self::default()
    }

    /// Builds a populated index engine from a slice of dynamic rules.
    pub fn build(rules: &[DynamicRule]) -> Self {
        let mut engine = Self::new();
        for rule in rules {
            engine.index_rule(rule);
        }
        engine
    }

    /// Indexes a single dynamic rule according to its condition structure.
    pub fn index_rule(&mut self, rule: &DynamicRule) {
        if let Some(ref comp) = rule.composite_condition {
            // For composite conditions, index non-negated top-level leaves if present
            let mut indexed_specific = false;
            match comp {
                CompositeCondition::Leaf(cond) => {
                    self.index_primitive(&rule.id, cond);
                    indexed_specific = true;
                }
                CompositeCondition::All(children) => {
                    // In an AND expression, indexing on any leaf is sound
                    for child in children {
                        if let CompositeCondition::Leaf(cond) = child {
                            self.index_primitive(&rule.id, cond);
                            indexed_specific = true;
                            break;
                        }
                    }
                }
                _ => {}
            }
            if !indexed_specific {
                self.universal_rules.push(rule.id.clone());
            }
        } else {
            self.index_primitive(&rule.id, &rule.condition);
        }
    }

    fn index_primitive(&mut self, rule_id: &str, condition: &RuleCondition) {
        match condition {
            RuleCondition::KeyInSet(keys) => {
                for key in keys {
                    self.key_to_rules
                        .entry(key.clone())
                        .or_default()
                        .push(rule_id.to_string());
                }
            }
            RuleCondition::TagEquals { tag, expected } => {
                self.tag_to_rules
                    .entry((tag.clone(), expected.clone()))
                    .or_default()
                    .push(rule_id.to_string());
            }
            RuleCondition::ValueGreaterThan(t) => {
                self.numeric_rules
                    .push((NumericBound::GreaterThan(*t), rule_id.to_string()));
            }
            RuleCondition::ValueBetween(min, max) => {
                self.numeric_rules
                    .push((NumericBound::Between(*min, *max), rule_id.to_string()));
            }
        }
    }

    /// Retrieves the candidate rule IDs that could match the given record attributes.
    pub fn candidate_rules(
        &self,
        key: &str,
        value: i64,
        tags: &HashMap<String, String>,
    ) -> HashSet<String> {
        let mut candidates = HashSet::new();

        // 1. Universal / unindexed rules always qualify for candidate evaluation
        for id in &self.universal_rules {
            candidates.insert(id.clone());
        }

        // 2. Exact key matches
        if let Some(ids) = self.key_to_rules.get(key) {
            for id in ids {
                candidates.insert(id.clone());
            }
        }

        // 3. Exact tag matches
        for (tag_key, tag_val) in tags {
            if let Some(ids) = self.tag_to_rules.get(&(tag_key.clone(), tag_val.clone())) {
                for id in ids {
                    candidates.insert(id.clone());
                }
            }
        }

        // 4. Numerical range matches
        for (bound, id) in &self.numeric_rules {
            if bound.matches(value) {
                candidates.insert(id.clone());
            }
        }

        candidates
    }

    /// Returns diagnostic information about index distribution across dimensions.
    pub fn index_stats(&self) -> PredicateIndexStats {
        PredicateIndexStats {
            indexed_keys_count: self.key_to_rules.len(),
            indexed_tags_count: self.tag_to_rules.len(),
            indexed_numeric_bounds: self.numeric_rules.len(),
            universal_rules_count: self.universal_rules.len(),
        }
    }
}

/// Metadata diagnostics for the inverted predicate index.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PredicateIndexStats {
    pub indexed_keys_count: usize,
    pub indexed_tags_count: usize,
    pub indexed_numeric_bounds: usize,
    pub universal_rules_count: usize,
}

/// Deterministic FNV-1a hash to assign streaming keys to a percentage bucket [0, 99].
fn compute_traffic_bucket(key: &str, salt: &str) -> u8 {
    let mut hash: u64 = 0xcbf29ce484222325;
    for byte in salt.as_bytes().iter().chain(key.as_bytes().iter()) {
        hash ^= *byte as u64;
        hash = hash.wrapping_mul(0x100000001b3);
    }
    (hash % 100) as u8
}

/// Specification for canary / A-B experimentation on candidate rules.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CanaryRolloutSpec {
    /// Candidate version identifier.
    pub candidate_version: u64,
    /// Candidate rule set under evaluation.
    pub candidate_rules: Vec<DynamicRule>,
    /// Percentage of traffic assigned to candidate evaluation (0 to 100).
    pub canary_pct: u8,
    /// Salt string ensuring uniform hash dispersal across experiment runs.
    pub salt: String,
}

impl CanaryRolloutSpec {
    /// Creates a new canary rollout specification.
    pub fn new(
        candidate_version: u64,
        candidate_rules: Vec<DynamicRule>,
        canary_pct: u8,
        salt: impl Into<String>,
    ) -> Self {
        Self {
            candidate_version,
            candidate_rules,
            canary_pct: canary_pct.min(100),
            salt: salt.into(),
        }
    }

    /// Determines whether an incoming record key belongs to the canary cohort.
    #[inline]
    pub fn should_route_canary(&self, key: &str) -> bool {
        if self.canary_pct == 0 {
            return false;
        }
        if self.canary_pct >= 100 {
            return true;
        }
        compute_traffic_bucket(key, &self.salt) < self.canary_pct
    }
}

/// Impact metrics comparing baseline and candidate rule sets during a canary rollout.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CanaryMetrics {
    pub baseline_evaluations: u64,
    pub candidate_evaluations: u64,
    pub baseline_allowed: u64,
    pub baseline_dropped: u64,
    pub baseline_routed: u64,
    pub candidate_allowed: u64,
    pub candidate_dropped: u64,
    pub candidate_routed: u64,
}

/// Operational statistics for the dynamic filter operator.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DynamicFilterStats {
    /// Total element evaluations processed.
    pub total_evaluations: u64,
    /// Total elements permitted through primary channel.
    pub total_allowed: u64,
    /// Total elements dropped.
    pub total_dropped: u64,
    /// Total elements diverted to side outputs.
    pub total_routed: u64,
    /// Number of active rules deployed.
    pub active_rules_count: usize,
    /// Active ruleset version.
    pub active_version: u64,
    /// Number of hot-swaps or rule broadcasts applied.
    pub rule_updates_count: u64,
}

/// Backward compatibility alias.
pub type FilterStats = DynamicFilterStats;

/// Industrial dynamic filter operator with hot-swapping, predicate indexing, and canary rollouts.
#[derive(Debug, Clone)]
pub struct DynamicFilterOperator {
    active_version: u64,
    rules: Vec<DynamicRule>,
    index: PredicateIndexEngine,
    hit_counts: HashMap<String, u64>,
    stats: DynamicFilterStats,
    canary: Option<CanaryRolloutSpec>,
    canary_index: Option<PredicateIndexEngine>,
    canary_metrics: Option<CanaryMetrics>,
}

impl Default for DynamicFilterOperator {
    fn default() -> Self {
        Self::new()
    }
}

impl DynamicFilterOperator {
    /// Instantiates an empty filter operator ready for broadcast rules.
    pub fn new() -> Self {
        Self {
            active_version: 0,
            rules: Vec::new(),
            index: PredicateIndexEngine::new(),
            hit_counts: HashMap::new(),
            stats: DynamicFilterStats::default(),
            canary: None,
            canary_index: None,
            canary_metrics: None,
        }
    }

    /// Instantiates a filter operator with initial rules and version.
    pub fn with_rules(active_version: u64, mut rules: Vec<DynamicRule>) -> Self {
        rules.sort_by_key(|a| std::cmp::Reverse(a.priority));
        let index = PredicateIndexEngine::build(&rules);
        let mut hit_counts = HashMap::new();
        for rule in &rules {
            hit_counts.insert(rule.id.clone(), 0);
        }
        let stats = DynamicFilterStats {
            active_rules_count: rules.len(),
            active_version,
            rule_updates_count: 1,
            ..Default::default()
        };

        Self {
            active_version,
            rules,
            index,
            hit_counts,
            stats,
            canary: None,
            canary_index: None,
            canary_metrics: None,
        }
    }

    /// Returns the currently active ruleset version number.
    #[inline]
    pub fn active_version(&self) -> u64 {
        self.active_version
    }

    /// Returns the current slice of active rules in priority order.
    pub fn rules(&self) -> &[DynamicRule] {
        &self.rules
    }

    /// Returns runtime telemetry statistics.
    pub fn stats(&self) -> DynamicFilterStats {
        self.stats.clone()
    }

    /// Returns an immutable view of per-rule hit counts.
    pub fn rule_hit_counts(&self) -> HashMap<String, u64> {
        self.hit_counts.clone()
    }

    /// Identifies dead rules that have accumulated zero hits since initialization or last reset.
    pub fn dead_rules(&self) -> Vec<String> {
        let mut dead: Vec<String> = self
            .rules
            .iter()
            .filter(|r| self.hit_counts.get(&r.id).copied().unwrap_or(0) == 0)
            .map(|r| r.id.clone())
            .collect();
        dead.sort();
        dead
    }

    /// Generates an ordered breakdown of rule counts grouped by priority.
    pub fn rules_by_priority_map(&self) -> BTreeMap<i32, Vec<String>> {
        let mut map: BTreeMap<i32, Vec<String>> = BTreeMap::new();
        for rule in &self.rules {
            map.entry(rule.priority).or_default().push(rule.id.clone());
        }
        map
    }

    /// Resets all hit count accumulators to zero without changing active rules.
    pub fn reset_hit_counts(&mut self) {
        for count in self.hit_counts.values_mut() {
            *count = 0;
        }
    }

    /// Hot-swaps the active filtering logic with a new broadcast ruleset.
    pub fn apply_broadcast_rules(&mut self, version: u64, mut rules: Vec<DynamicRule>) {
        rules.sort_by_key(|a| std::cmp::Reverse(a.priority));
        self.index = PredicateIndexEngine::build(&rules);

        let mut next_hits = HashMap::new();
        for rule in &rules {
            let existing_count = self.hit_counts.get(&rule.id).copied().unwrap_or(0);
            next_hits.insert(rule.id.clone(), existing_count);
        }
        self.hit_counts = next_hits;
        self.rules = rules;
        self.active_version = version;
        self.stats.active_version = version;
        self.stats.active_rules_count = self.rules.len();
        self.stats.rule_updates_count += 1;
    }

    /// Evaluates an incoming stream record against the active rule set.
    pub fn evaluate(
        &mut self,
        key: &str,
        value: i64,
        tags: &HashMap<String, String>,
    ) -> FilterVerdict {
        self.stats.total_evaluations += 1;
        let candidates = self.index.candidate_rules(key, value, tags);

        for rule in &self.rules {
            if !candidates.contains(&rule.id) {
                continue;
            }
            if rule.matches(key, value, tags) {
                *self.hit_counts.entry(rule.id.clone()).or_insert(0) += 1;
                match &rule.action {
                    RuleAction::Allow => {
                        self.stats.total_allowed += 1;
                        return FilterVerdict::Allowed;
                    }
                    RuleAction::Drop => {
                        self.stats.total_dropped += 1;
                        return FilterVerdict::Dropped {
                            by_rule: rule.id.clone(),
                        };
                    }
                    RuleAction::RouteToSideOutput(target) => {
                        self.stats.total_routed += 1;
                        return FilterVerdict::Routed {
                            side_output: target.clone(),
                            by_rule: rule.id.clone(),
                        };
                    }
                }
            }
        }

        self.stats.total_allowed += 1;
        FilterVerdict::Allowed
    }

    /// Configures and begins a deterministic canary / A-B rollout of candidate rules.
    pub fn start_canary(&mut self, mut spec: CanaryRolloutSpec) {
        spec.candidate_rules
            .sort_by_key(|a| std::cmp::Reverse(a.priority));
        self.canary_index = Some(PredicateIndexEngine::build(&spec.candidate_rules));
        self.canary_metrics = Some(CanaryMetrics::default());
        self.canary = Some(spec);
    }

    /// Evaluates record under canary conditions; returns `(FilterVerdict, is_canary)`.
    pub fn evaluate_with_canary(
        &mut self,
        key: &str,
        value: i64,
        tags: &HashMap<String, String>,
    ) -> (FilterVerdict, bool) {
        let is_canary = self
            .canary
            .as_ref()
            .is_some_and(|spec| spec.should_route_canary(key));

        if is_canary {
            let verdict = self.evaluate_candidate_rules(key, value, tags);
            if let Some(ref mut m) = self.canary_metrics {
                m.candidate_evaluations += 1;
                match &verdict {
                    FilterVerdict::Allowed => m.candidate_allowed += 1,
                    FilterVerdict::Dropped { .. } => m.candidate_dropped += 1,
                    FilterVerdict::Routed { .. } => m.candidate_routed += 1,
                }
            }
            (verdict, true)
        } else {
            let verdict = self.evaluate(key, value, tags);
            if let Some(ref mut m) = self.canary_metrics {
                m.baseline_evaluations += 1;
                match &verdict {
                    FilterVerdict::Allowed => m.baseline_allowed += 1,
                    FilterVerdict::Dropped { .. } => m.baseline_dropped += 1,
                    FilterVerdict::Routed { .. } => m.baseline_routed += 1,
                }
            }
            (verdict, false)
        }
    }

    fn evaluate_candidate_rules(
        &self,
        key: &str,
        value: i64,
        tags: &HashMap<String, String>,
    ) -> FilterVerdict {
        if let (Some(spec), Some(index)) = (&self.canary, &self.canary_index) {
            let candidates = index.candidate_rules(key, value, tags);
            for rule in &spec.candidate_rules {
                if !candidates.contains(&rule.id) {
                    continue;
                }
                if rule.matches(key, value, tags) {
                    return match &rule.action {
                        RuleAction::Allow => FilterVerdict::Allowed,
                        RuleAction::Drop => FilterVerdict::Dropped {
                            by_rule: rule.id.clone(),
                        },
                        RuleAction::RouteToSideOutput(out) => FilterVerdict::Routed {
                            side_output: out.clone(),
                            by_rule: rule.id.clone(),
                        },
                    };
                }
            }
        }
        FilterVerdict::Allowed
    }

    /// Promotes candidate canary rules to active baseline rules and tears down the experiment.
    pub fn promote_canary(&mut self) -> Result<u64, String> {
        if let Some(spec) = self.canary.take() {
            self.canary_index = None;
            self.canary_metrics = None;
            let promoted_version = spec.candidate_version;
            self.apply_broadcast_rules(promoted_version, spec.candidate_rules);
            Ok(promoted_version)
        } else {
            Err("No active canary rollout to promote".to_string())
        }
    }

    /// Aborts the current canary rollout and discards candidate rules.
    pub fn rollback_canary(&mut self) -> Option<u64> {
        if let Some(spec) = self.canary.take() {
            self.canary_index = None;
            self.canary_metrics = None;
            Some(spec.candidate_version)
        } else {
            None
        }
    }

    /// Returns current telemetry metrics of the active canary rollout if running.
    pub fn canary_metrics(&self) -> Option<&CanaryMetrics> {
        self.canary_metrics.as_ref()
    }

    /// Returns the active canary rollout specification if running.
    pub fn canary_spec(&self) -> Option<&CanaryRolloutSpec> {
        self.canary.as_ref()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_default_operator_allows_all() {
        let mut op = DynamicFilterOperator::new();
        let empty_tags = HashMap::new();
        let verdict = op.evaluate("order-101", 50, &empty_tags);
        assert_eq!(verdict, FilterVerdict::Allowed);
        assert_eq!(op.active_version(), 0);
        assert_eq!(op.stats().total_evaluations, 1);
        assert_eq!(op.stats().total_allowed, 1);
    }

    #[test]
    fn test_basic_condition_value_greater_than() {
        let rule = DynamicRule::new(
            "rule-high-value",
            RuleCondition::ValueGreaterThan(100),
            RuleAction::Drop,
            10,
        );
        let mut op = DynamicFilterOperator::with_rules(1, vec![rule]);
        let tags = HashMap::new();

        assert_eq!(
            op.evaluate("k1", 101, &tags),
            FilterVerdict::Dropped {
                by_rule: "rule-high-value".to_string()
            }
        );
        assert_eq!(op.evaluate("k2", 100, &tags), FilterVerdict::Allowed);
        assert_eq!(op.evaluate("k3", 99, &tags), FilterVerdict::Allowed);
    }

    #[test]
    fn test_basic_condition_value_between() {
        let rule = DynamicRule::new(
            "rule-range",
            RuleCondition::ValueBetween(10, 50),
            RuleAction::RouteToSideOutput("dlq".to_string()),
            5,
        );
        let mut op = DynamicFilterOperator::with_rules(1, vec![rule]);
        let tags = HashMap::new();

        assert_eq!(
            op.evaluate("k1", 10, &tags),
            FilterVerdict::Routed {
                side_output: "dlq".to_string(),
                by_rule: "rule-range".to_string()
            }
        );
        assert_eq!(
            op.evaluate("k2", 50, &tags),
            FilterVerdict::Routed {
                side_output: "dlq".to_string(),
                by_rule: "rule-range".to_string()
            }
        );
        assert_eq!(op.evaluate("k3", 9, &tags), FilterVerdict::Allowed);
        assert_eq!(op.evaluate("k4", 51, &tags), FilterVerdict::Allowed);
    }

    #[test]
    fn test_basic_condition_key_in_set() {
        let mut blocked_keys = HashSet::new();
        blocked_keys.insert("fraud-user-1".to_string());
        blocked_keys.insert("fraud-user-2".to_string());

        let rule = DynamicRule::new(
            "fraud-filter",
            RuleCondition::KeyInSet(blocked_keys),
            RuleAction::Drop,
            100,
        );
        let mut op = DynamicFilterOperator::with_rules(1, vec![rule]);
        let tags = HashMap::new();

        assert_eq!(
            op.evaluate("fraud-user-1", 0, &tags),
            FilterVerdict::Dropped {
                by_rule: "fraud-filter".to_string()
            }
        );
        assert_eq!(
            op.evaluate("regular-user", 0, &tags),
            FilterVerdict::Allowed
        );
    }

    #[test]
    fn test_basic_condition_tag_equals() {
        let rule = DynamicRule::new(
            "tag-audit",
            RuleCondition::TagEquals {
                tag: "environment".to_string(),
                expected: "sandbox".to_string(),
            },
            RuleAction::RouteToSideOutput("sandbox-audit".to_string()),
            1,
        );
        let mut op = DynamicFilterOperator::with_rules(1, vec![rule]);

        let mut valid_tags = HashMap::new();
        valid_tags.insert("environment".to_string(), "sandbox".to_string());

        let mut other_tags = HashMap::new();
        other_tags.insert("environment".to_string(), "production".to_string());

        assert_eq!(
            op.evaluate("tx1", 100, &valid_tags),
            FilterVerdict::Routed {
                side_output: "sandbox-audit".to_string(),
                by_rule: "tag-audit".to_string()
            }
        );
        assert_eq!(op.evaluate("tx2", 100, &other_tags), FilterVerdict::Allowed);
    }

    #[test]
    fn test_composite_condition_all() {
        let mut keys = HashSet::new();
        keys.insert("device-99".to_string());

        let comp = CompositeCondition::and(vec![
            CompositeCondition::leaf(RuleCondition::KeyInSet(keys)),
            CompositeCondition::leaf(RuleCondition::ValueGreaterThan(50)),
        ]);
        let rule = DynamicRule::with_composite("rule-and", comp, RuleAction::Drop, 1);
        let mut op = DynamicFilterOperator::with_rules(1, vec![rule]);
        let tags = HashMap::new();

        assert_eq!(
            op.evaluate("device-99", 51, &tags),
            FilterVerdict::Dropped {
                by_rule: "rule-and".to_string()
            }
        );
        assert_eq!(op.evaluate("device-99", 50, &tags), FilterVerdict::Allowed);
        assert_eq!(op.evaluate("device-01", 51, &tags), FilterVerdict::Allowed);
    }

    #[test]
    fn test_composite_condition_any() {
        let mut keys = HashSet::new();
        keys.insert("alpha".to_string());

        let comp = CompositeCondition::or(vec![
            CompositeCondition::leaf(RuleCondition::KeyInSet(keys)),
            CompositeCondition::leaf(RuleCondition::ValueBetween(100, 200)),
        ]);
        let rule = DynamicRule::with_composite("rule-or", comp, RuleAction::Drop, 1);
        let mut op = DynamicFilterOperator::with_rules(1, vec![rule]);
        let tags = HashMap::new();

        assert_eq!(
            op.evaluate("alpha", 1, &tags),
            FilterVerdict::Dropped {
                by_rule: "rule-or".to_string()
            }
        );
        assert_eq!(
            op.evaluate("beta", 150, &tags),
            FilterVerdict::Dropped {
                by_rule: "rule-or".to_string()
            }
        );
        assert_eq!(op.evaluate("beta", 500, &tags), FilterVerdict::Allowed);
    }

    #[test]
    fn test_composite_condition_not() {
        let comp = CompositeCondition::negate(CompositeCondition::leaf(
            RuleCondition::ValueGreaterThan(10),
        ));
        let rule = DynamicRule::with_composite("rule-not", comp, RuleAction::Drop, 1);
        let mut op = DynamicFilterOperator::with_rules(1, vec![rule]);
        let tags = HashMap::new();

        assert_eq!(
            op.evaluate("k", 5, &tags),
            FilterVerdict::Dropped {
                by_rule: "rule-not".to_string()
            }
        );
        assert_eq!(op.evaluate("k", 15, &tags), FilterVerdict::Allowed);
    }

    #[test]
    fn test_composite_condition_nested() {
        let nested = CompositeCondition::and(vec![
            CompositeCondition::or(vec![
                CompositeCondition::leaf(RuleCondition::ValueGreaterThan(100)),
                CompositeCondition::leaf(RuleCondition::TagEquals {
                    tag: "priority".to_string(),
                    expected: "high".to_string(),
                }),
            ]),
            CompositeCondition::negate(CompositeCondition::leaf(RuleCondition::ValueBetween(
                150, 160,
            ))),
        ]);

        assert_eq!(nested.depth(), 3);
        assert_eq!(nested.node_count(), 6);

        let rule = DynamicRule::with_composite("nested-rule", nested, RuleAction::Drop, 10);
        let mut op = DynamicFilterOperator::with_rules(1, vec![rule]);

        let mut tags = HashMap::new();
        tags.insert("priority".to_string(), "high".to_string());

        assert_eq!(
            op.evaluate("k1", 50, &tags),
            FilterVerdict::Dropped {
                by_rule: "nested-rule".to_string()
            }
        );
        assert_eq!(op.evaluate("k2", 155, &tags), FilterVerdict::Allowed);
    }

    #[test]
    fn test_hot_swap_broadcast_rules() {
        let mut op = DynamicFilterOperator::new();
        let tags = HashMap::new();

        let rule_v1 = DynamicRule::new(
            "r1",
            RuleCondition::ValueGreaterThan(10),
            RuleAction::Drop,
            1,
        );
        op.apply_broadcast_rules(1, vec![rule_v1]);
        assert_eq!(op.active_version(), 1);
        assert_eq!(
            op.evaluate("key", 15, &tags),
            FilterVerdict::Dropped {
                by_rule: "r1".to_string()
            }
        );

        let rule_v2 = DynamicRule::new(
            "r2",
            RuleCondition::ValueGreaterThan(50),
            RuleAction::Drop,
            1,
        );
        op.apply_broadcast_rules(2, vec![rule_v2]);
        assert_eq!(op.active_version(), 2);
        assert_eq!(op.evaluate("key", 15, &tags), FilterVerdict::Allowed);
        assert_eq!(
            op.evaluate("key", 55, &tags),
            FilterVerdict::Dropped {
                by_rule: "r2".to_string()
            }
        );
    }

    #[test]
    fn test_rule_priority_ordering() {
        let low_priority_drop = DynamicRule::new(
            "rule-drop",
            RuleCondition::ValueGreaterThan(10),
            RuleAction::Drop,
            1,
        );
        let high_priority_allow = DynamicRule::new(
            "rule-allow",
            RuleCondition::ValueGreaterThan(50),
            RuleAction::Allow,
            100,
        );

        let mut op =
            DynamicFilterOperator::with_rules(1, vec![low_priority_drop, high_priority_allow]);
        let tags = HashMap::new();

        // Value 60 matches both: priority 100 wins (Allowed)
        assert_eq!(op.evaluate("k", 60, &tags), FilterVerdict::Allowed);
        // Value 20 only matches rule-drop
        assert_eq!(
            op.evaluate("k", 20, &tags),
            FilterVerdict::Dropped {
                by_rule: "rule-drop".to_string()
            }
        );

        let prio_map = op.rules_by_priority_map();
        assert_eq!(prio_map.get(&100).unwrap(), &vec!["rule-allow".to_string()]);
        assert_eq!(prio_map.get(&1).unwrap(), &vec!["rule-drop".to_string()]);
    }

    #[test]
    fn test_predicate_index_engine_candidates() {
        let mut keys = HashSet::new();
        keys.insert("alpha".to_string());

        let rule1 = DynamicRule::new("r-key", RuleCondition::KeyInSet(keys), RuleAction::Drop, 1);
        let rule2 = DynamicRule::new(
            "r-val",
            RuleCondition::ValueGreaterThan(100),
            RuleAction::Drop,
            2,
        );
        let rule3 = DynamicRule::new(
            "r-tag",
            RuleCondition::TagEquals {
                tag: "region".to_string(),
                expected: "us-east".to_string(),
            },
            RuleAction::Drop,
            3,
        );

        let index = PredicateIndexEngine::build(&[rule1, rule2, rule3]);
        let stats = index.index_stats();
        assert_eq!(stats.indexed_keys_count, 1);
        assert_eq!(stats.indexed_numeric_bounds, 1);
        assert_eq!(stats.indexed_tags_count, 1);

        let mut tags = HashMap::new();
        tags.insert("region".to_string(), "us-east".to_string());

        let candidates = index.candidate_rules("alpha", 50, &tags);
        assert!(candidates.contains("r-key"));
        assert!(candidates.contains("r-tag"));
        assert!(!candidates.contains("r-val"));
    }

    #[test]
    fn test_canary_rollout_deterministic_and_promote() {
        let base_rule = DynamicRule::new(
            "base",
            RuleCondition::ValueGreaterThan(100),
            RuleAction::Drop,
            1,
        );
        let mut op = DynamicFilterOperator::with_rules(1, vec![base_rule]);

        let candidate_rule = DynamicRule::new(
            "cand",
            RuleCondition::ValueGreaterThan(50),
            RuleAction::Drop,
            1,
        );
        let spec = CanaryRolloutSpec::new(2, vec![candidate_rule], 50, "test-salt");
        op.start_canary(spec);

        let tags = HashMap::new();
        for i in 0..100 {
            let key = format!("entity-{}", i);
            let _ = op.evaluate_with_canary(&key, 60, &tags);
        }

        let metrics = op.canary_metrics().unwrap();
        assert!(metrics.baseline_evaluations > 0);
        assert!(metrics.candidate_evaluations > 0);
        assert_eq!(
            metrics.baseline_evaluations + metrics.candidate_evaluations,
            100
        );

        let promoted = op.promote_canary().unwrap();
        assert_eq!(promoted, 2);
        assert_eq!(op.active_version(), 2);
        assert!(op.canary_metrics().is_none());
    }

    #[test]
    fn test_canary_rollback_and_dead_rules_audit() {
        let rule_active = DynamicRule::new(
            "active",
            RuleCondition::ValueGreaterThan(10),
            RuleAction::Allow,
            2,
        );
        let rule_dead = DynamicRule::new(
            "dead",
            RuleCondition::ValueGreaterThan(1000),
            RuleAction::Drop,
            1,
        );

        let mut op = DynamicFilterOperator::with_rules(1, vec![rule_active, rule_dead]);
        let tags = HashMap::new();

        op.evaluate("k", 50, &tags);
        let dead = op.dead_rules();
        assert_eq!(dead, vec!["dead".to_string()]);

        let hit_counts = op.rule_hit_counts();
        assert_eq!(hit_counts.get("active"), Some(&1));
        assert_eq!(hit_counts.get("dead"), Some(&0));

        let candidate_rule =
            DynamicRule::new("c", RuleCondition::ValueGreaterThan(5), RuleAction::Drop, 1);
        let spec = CanaryRolloutSpec::new(2, vec![candidate_rule], 100, "salt");
        op.start_canary(spec);

        let rolled_back = op.rollback_canary();
        assert_eq!(rolled_back, Some(2));
        assert_eq!(op.active_version(), 1);
        assert!(op.canary_spec().is_none());
    }
}
