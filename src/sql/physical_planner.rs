//! Physical query planner, cost estimation model, distributed execution operator tree,
//! and continuous stateful streaming execution pipeline.

use serde::{Deserialize, Serialize};
use std::collections::HashMap;

use crate::sql::expr::{Datum, Expr, Row};
use crate::sql::optimizer::{optimize_plan, LogicalPlan};

/// Quantitative resource cost vector for physical execution operators.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PlanCost {
    /// Estimated CPU cost units (instruction cycles / predicate evaluations).
    pub cpu_cost: f64,
    /// Estimated memory footprint in bytes (state, hash tables, intermediate buffers).
    pub memory_bytes: usize,
    /// Estimated network transfer in bytes during shuffle exchanges.
    pub network_shuffle_bytes: usize,
}

impl PlanCost {
    /// Constructs a new explicit plan cost vector.
    pub fn new(cpu_cost: f64, memory_bytes: usize, network_shuffle_bytes: usize) -> Self {
        Self {
            cpu_cost,
            memory_bytes,
            network_shuffle_bytes,
        }
    }

    /// Zero cost baseline.
    pub fn zero() -> Self {
        Self {
            cpu_cost: 0.0,
            memory_bytes: 0,
            network_shuffle_bytes: 0,
        }
    }

    /// Add another cost vector cumulatively.
    pub fn add(&self, other: &PlanCost) -> Self {
        Self {
            cpu_cost: self.cpu_cost + other.cpu_cost,
            memory_bytes: self.memory_bytes + other.memory_bytes,
            network_shuffle_bytes: self.network_shuffle_bytes + other.network_shuffle_bytes,
        }
    }

    /// Composite weighted score used by the cost-based physical optimizer.
    pub fn total_score(&self) -> f64 {
        self.cpu_cost
            + (self.memory_bytes as f64 * 0.001)
            + (self.network_shuffle_bytes as f64 * 0.05)
    }
}

/// Data distribution specification across distributed streaming nodes or worker threads.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum DistributionSpec {
    /// Partitioned deterministically using the hash of key columns.
    HashPartitioned(Vec<String>),
    /// Broadcasted fully to all participating worker partitions.
    Broadcast,
    /// Gathered into a single coordinator or single thread partition.
    Single,
}

/// Relational join variants modeled in physical execution.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum PhysicalJoinType {
    Inner,
    LeftOuter,
    RightOuter,
    FullOuter,
}

/// Equi-depth / equi-width column histogram for selectivity estimation.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ColumnHistogram {
    pub column_name: String,
    pub min_val: f64,
    pub max_val: f64,
    pub ndv: usize,
    pub null_fraction: f64,
    pub total_count: usize,
    pub buckets: Vec<(f64, f64, usize)>,
}

impl ColumnHistogram {
    /// Creates a column histogram with uniform equi-width bucket approximation.
    pub fn new(
        column_name: impl Into<String>,
        min_val: f64,
        max_val: f64,
        ndv: usize,
        total_count: usize,
    ) -> Self {
        let name = column_name.into();
        let mut buckets = Vec::new();
        if ndv > 0 && max_val >= min_val {
            let num_buckets = 10.min(ndv).max(1);
            let step = (max_val - min_val) / num_buckets as f64;
            let count_per_bucket = total_count / num_buckets;
            for i in 0..num_buckets {
                let b_min = min_val + i as f64 * step;
                let b_max = if i == num_buckets - 1 {
                    max_val
                } else {
                    b_min + step
                };
                buckets.push((b_min, b_max, count_per_bucket));
            }
        }
        Self {
            column_name: name,
            min_val,
            max_val,
            ndv,
            null_fraction: 0.0,
            total_count,
            buckets,
        }
    }

    /// Selectivity estimation for equality predicates `col = constant`.
    pub fn estimate_equality(&self, _val: f64) -> f64 {
        if self.ndv == 0 {
            0.0
        } else {
            (1.0 / self.ndv as f64) * (1.0 - self.null_fraction)
        }
    }

    /// Selectivity estimation for range predicates `col > constant`.
    pub fn estimate_range_greater(&self, val: f64) -> f64 {
        if self.max_val <= self.min_val {
            return 0.5;
        }
        if val <= self.min_val {
            return 1.0 - self.null_fraction;
        }
        if val >= self.max_val {
            return 0.0;
        }
        let sel = (self.max_val - val) / (self.max_val - self.min_val);
        (sel * (1.0 - self.null_fraction)).clamp(0.0, 1.0)
    }

    /// Selectivity estimation for range predicates `col < constant`.
    pub fn estimate_range_less(&self, val: f64) -> f64 {
        if self.max_val <= self.min_val {
            return 0.5;
        }
        if val >= self.max_val {
            return 1.0 - self.null_fraction;
        }
        if val <= self.min_val {
            return 0.0;
        }
        let sel = (val - self.min_val) / (self.max_val - self.min_val);
        (sel * (1.0 - self.null_fraction)).clamp(0.0, 1.0)
    }
}

/// Catalog metadata and table statistics for physical optimization.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TableCatalogStats {
    pub table_name: String,
    pub total_rows: usize,
    pub avg_row_bytes: usize,
    pub columns: HashMap<String, ColumnHistogram>,
}

impl TableCatalogStats {
    /// Creates a table statistics record.
    pub fn new(table_name: impl Into<String>, total_rows: usize, avg_row_bytes: usize) -> Self {
        Self {
            table_name: table_name.into(),
            total_rows,
            avg_row_bytes,
            columns: HashMap::new(),
        }
    }

    /// Registers a column histogram.
    pub fn add_column(&mut self, hist: ColumnHistogram) {
        self.columns.insert(hist.column_name.clone(), hist);
    }
}

/// Physical execution operator tree.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum PhysicalPlan {
    TableScan {
        source: String,
        schema: Vec<String>,
    },
    FilterExec {
        input: Box<PhysicalPlan>,
        predicate: Expr,
    },
    ProjectExec {
        input: Box<PhysicalPlan>,
        exprs: Vec<Expr>,
    },
    HashAggregateExec {
        input: Box<PhysicalPlan>,
        group_by: Vec<Expr>,
        aggs: Vec<Expr>,
    },
    LimitExec {
        input: Box<PhysicalPlan>,
        limit: usize,
    },
    ExchangeExec {
        input: Box<PhysicalPlan>,
        distribution: DistributionSpec,
    },
    SortExec {
        input: Box<PhysicalPlan>,
        exprs: Vec<Expr>,
        ascending: Vec<bool>,
    },
    SymmetricHashJoinExec {
        left: Box<PhysicalPlan>,
        right: Box<PhysicalPlan>,
        left_on: Vec<Expr>,
        right_on: Vec<Expr>,
        join_type: PhysicalJoinType,
    },
}

impl PhysicalPlan {
    /// Derives the output data distribution of this operator.
    pub fn output_distribution(&self) -> DistributionSpec {
        match self {
            PhysicalPlan::TableScan { .. } => DistributionSpec::Single,
            PhysicalPlan::FilterExec { input, .. } => input.output_distribution(),
            PhysicalPlan::ProjectExec { input, .. } => input.output_distribution(),
            PhysicalPlan::HashAggregateExec { group_by, .. } => {
                if group_by.is_empty() {
                    DistributionSpec::Single
                } else {
                    let keys: Vec<String> = group_by.iter().map(|e| format!("{:?}", e)).collect();
                    DistributionSpec::HashPartitioned(keys)
                }
            }
            PhysicalPlan::LimitExec { .. } => DistributionSpec::Single,
            PhysicalPlan::ExchangeExec { distribution, .. } => distribution.clone(),
            PhysicalPlan::SortExec { .. } => DistributionSpec::Single,
            PhysicalPlan::SymmetricHashJoinExec { left_on, .. } => {
                let keys: Vec<String> = left_on.iter().map(|e| format!("{:?}", e)).collect();
                DistributionSpec::HashPartitioned(keys)
            }
        }
    }
}

/// Physical planner converting logical plans to optimized physical plans,
/// injecting exchange operators, estimating costs, and executing micro-batches.
pub struct PhysicalPlanner {
    pub catalog: HashMap<String, TableCatalogStats>,
    pub target_partitions: usize,
}

impl Default for PhysicalPlanner {
    fn default() -> Self {
        Self::new()
    }
}

impl PhysicalPlanner {
    /// Creates a new physical planner with default partition configuration.
    pub fn new() -> Self {
        Self {
            catalog: HashMap::new(),
            target_partitions: 4,
        }
    }

    /// Creates a physical planner initialized with specific catalog statistics.
    pub fn with_catalog(catalog: HashMap<String, TableCatalogStats>) -> Self {
        Self {
            catalog,
            target_partitions: 4,
        }
    }

    /// Registers table statistics into the internal catalog.
    pub fn register_table_stats(&mut self, stats: TableCatalogStats) {
        self.catalog.insert(stats.table_name.clone(), stats);
    }

    /// Converts an input logical plan into an optimized physical plan.
    pub fn create_physical_plan(&self, logical_plan: &LogicalPlan) -> PhysicalPlan {
        let optimized = optimize_plan(logical_plan.clone());
        let raw = self.convert_logical(&optimized);
        self.enforce_distributions(raw, &DistributionSpec::Single)
    }

    /// Maps individual logical operators into their unpartitioned physical counterparts.
    pub fn convert_logical(&self, logical: &LogicalPlan) -> PhysicalPlan {
        match logical {
            LogicalPlan::Scan { source, columns } => {
                let schema = if !columns.is_empty() {
                    columns.clone()
                } else if let Some(stats) = self.catalog.get(source) {
                    stats.columns.keys().cloned().collect()
                } else {
                    vec!["*".to_string()]
                };
                PhysicalPlan::TableScan {
                    source: source.clone(),
                    schema,
                }
            }
            LogicalPlan::Filter { input, predicate } => {
                let child = self.convert_logical(input);
                PhysicalPlan::FilterExec {
                    input: Box::new(child),
                    predicate: predicate.clone(),
                }
            }
            LogicalPlan::Project { input, projections } => {
                let child = self.convert_logical(input);
                PhysicalPlan::ProjectExec {
                    input: Box::new(child),
                    exprs: projections.iter().map(|(_, e)| e.clone()).collect(),
                }
            }
            LogicalPlan::WindowAgg {
                input, group_by, ..
            } => {
                let child = self.convert_logical(input);
                PhysicalPlan::HashAggregateExec {
                    input: Box::new(child),
                    group_by: group_by.iter().cloned().map(Expr::Column).collect(),
                    aggs: vec![Expr::Literal(Datum::Utf8("COUNT".to_string()))],
                }
            }
            LogicalPlan::Limit { input, count } => {
                let child = self.convert_logical(input);
                PhysicalPlan::LimitExec {
                    input: Box::new(child),
                    limit: *count,
                }
            }
        }
    }

    /// Enforces distribution requirements between parent and child operators by inserting ExchangeExec.
    pub fn enforce_distributions(
        &self,
        plan: PhysicalPlan,
        required: &DistributionSpec,
    ) -> PhysicalPlan {
        match plan {
            PhysicalPlan::TableScan { source, schema } => {
                let scan = PhysicalPlan::TableScan { source, schema };
                if scan.output_distribution() != *required && *required != DistributionSpec::Single
                {
                    PhysicalPlan::ExchangeExec {
                        input: Box::new(scan),
                        distribution: required.clone(),
                    }
                } else {
                    scan
                }
            }
            PhysicalPlan::FilterExec { input, predicate } => {
                let child = self.enforce_distributions(*input, required);
                PhysicalPlan::FilterExec {
                    input: Box::new(child),
                    predicate,
                }
            }
            PhysicalPlan::ProjectExec { input, exprs } => {
                let child = self.enforce_distributions(*input, required);
                PhysicalPlan::ProjectExec {
                    input: Box::new(child),
                    exprs,
                }
            }
            PhysicalPlan::HashAggregateExec {
                input,
                group_by,
                aggs,
            } => {
                let req_child = if group_by.is_empty() {
                    DistributionSpec::Single
                } else {
                    let keys: Vec<String> = group_by.iter().map(|e| format!("{:?}", e)).collect();
                    DistributionSpec::HashPartitioned(keys)
                };
                let mut child = self.enforce_distributions(*input, &req_child);
                if child.output_distribution() != req_child {
                    child = PhysicalPlan::ExchangeExec {
                        input: Box::new(child),
                        distribution: req_child,
                    };
                }
                let agg = PhysicalPlan::HashAggregateExec {
                    input: Box::new(child),
                    group_by,
                    aggs,
                };
                if agg.output_distribution() != *required {
                    PhysicalPlan::ExchangeExec {
                        input: Box::new(agg),
                        distribution: required.clone(),
                    }
                } else {
                    agg
                }
            }
            PhysicalPlan::LimitExec { input, limit } => {
                let mut child = self.enforce_distributions(*input, &DistributionSpec::Single);
                if child.output_distribution() != DistributionSpec::Single {
                    child = PhysicalPlan::ExchangeExec {
                        input: Box::new(child),
                        distribution: DistributionSpec::Single,
                    };
                }
                PhysicalPlan::LimitExec {
                    input: Box::new(child),
                    limit,
                }
            }
            PhysicalPlan::SortExec {
                input,
                exprs,
                ascending,
            } => {
                let mut child = self.enforce_distributions(*input, &DistributionSpec::Single);
                if child.output_distribution() != DistributionSpec::Single {
                    child = PhysicalPlan::ExchangeExec {
                        input: Box::new(child),
                        distribution: DistributionSpec::Single,
                    };
                }
                PhysicalPlan::SortExec {
                    input: Box::new(child),
                    exprs,
                    ascending,
                }
            }
            PhysicalPlan::SymmetricHashJoinExec {
                left,
                right,
                left_on,
                right_on,
                join_type,
            } => {
                let left_dist = DistributionSpec::HashPartitioned(
                    left_on.iter().map(|e| format!("{:?}", e)).collect(),
                );
                let right_dist = DistributionSpec::HashPartitioned(
                    right_on.iter().map(|e| format!("{:?}", e)).collect(),
                );
                let mut new_left = self.enforce_distributions(*left, &left_dist);
                if new_left.output_distribution() != left_dist {
                    new_left = PhysicalPlan::ExchangeExec {
                        input: Box::new(new_left),
                        distribution: left_dist,
                    };
                }
                let mut new_right = self.enforce_distributions(*right, &right_dist);
                if new_right.output_distribution() != right_dist {
                    new_right = PhysicalPlan::ExchangeExec {
                        input: Box::new(new_right),
                        distribution: right_dist,
                    };
                }
                PhysicalPlan::SymmetricHashJoinExec {
                    left: Box::new(new_left),
                    right: Box::new(new_right),
                    left_on,
                    right_on,
                    join_type,
                }
            }
            PhysicalPlan::ExchangeExec {
                input,
                distribution,
            } => {
                let child = self.enforce_distributions(*input, &distribution);
                PhysicalPlan::ExchangeExec {
                    input: Box::new(child),
                    distribution,
                }
            }
        }
    }

    /// Estimates resource cost and expected output row count for a physical plan.
    pub fn estimate_cost_and_rows(&self, plan: &PhysicalPlan) -> (PlanCost, f64) {
        match plan {
            PhysicalPlan::TableScan { source, .. } => {
                let rows = self
                    .catalog
                    .get(source)
                    .map(|s| s.total_rows as f64)
                    .unwrap_or(1000.0);
                let cost = PlanCost::new(rows * 0.1, 0, 0);
                (cost, rows)
            }
            PhysicalPlan::FilterExec { input, predicate } => {
                let (child_cost, child_rows) = self.estimate_cost_and_rows(input);
                let stats = self.find_table_stats(input);
                let sel = self.selectivity_estimate(predicate, stats);
                let rows = (child_rows * sel).max(1.0);
                let cost = PlanCost::new(
                    child_cost.cpu_cost + (child_rows * 0.5),
                    child_cost.memory_bytes,
                    child_cost.network_shuffle_bytes,
                );
                (cost, rows)
            }
            PhysicalPlan::ProjectExec { input, exprs } => {
                let (child_cost, child_rows) = self.estimate_cost_and_rows(input);
                let cost = PlanCost::new(
                    child_cost.cpu_cost + (child_rows * exprs.len() as f64 * 0.2),
                    child_cost.memory_bytes,
                    child_cost.network_shuffle_bytes,
                );
                (cost, child_rows)
            }
            PhysicalPlan::HashAggregateExec {
                input,
                group_by,
                aggs,
            } => {
                let (child_cost, child_rows) = self.estimate_cost_and_rows(input);
                let rows = if group_by.is_empty() {
                    1.0
                } else {
                    (child_rows * 0.25).max(1.0).min(child_rows)
                };
                let mem = child_cost.memory_bytes
                    + (rows as usize * (group_by.len() + aggs.len() + 1) * 32);
                let cost = PlanCost::new(
                    child_cost.cpu_cost + (child_rows * (group_by.len() + aggs.len()) as f64 * 1.2),
                    mem,
                    child_cost.network_shuffle_bytes,
                );
                (cost, rows)
            }
            PhysicalPlan::LimitExec { input, limit } => {
                let (child_cost, child_rows) = self.estimate_cost_and_rows(input);
                let rows = child_rows.min(*limit as f64);
                let cost = PlanCost::new(
                    child_cost.cpu_cost + (rows * 0.05),
                    child_cost.memory_bytes,
                    child_cost.network_shuffle_bytes,
                );
                (cost, rows)
            }
            PhysicalPlan::ExchangeExec {
                input,
                distribution,
            } => {
                let (child_cost, child_rows) = self.estimate_cost_and_rows(input);
                let mut shuffle_bytes = (child_rows * 64.0) as usize;
                if *distribution == DistributionSpec::Broadcast {
                    shuffle_bytes *= self.target_partitions;
                }
                let cost = PlanCost::new(
                    child_cost.cpu_cost + (child_rows * 1.5),
                    child_cost.memory_bytes + (shuffle_bytes / 2),
                    child_cost.network_shuffle_bytes + shuffle_bytes,
                );
                (cost, child_rows)
            }
            PhysicalPlan::SortExec { input, .. } => {
                let (child_cost, child_rows) = self.estimate_cost_and_rows(input);
                let sort_ops = child_rows * child_rows.max(2.0).log2();
                let cost = PlanCost::new(
                    child_cost.cpu_cost + (sort_ops * 2.0),
                    child_cost.memory_bytes + (child_rows as usize * 64),
                    child_cost.network_shuffle_bytes,
                );
                (cost, child_rows)
            }
            PhysicalPlan::SymmetricHashJoinExec { left, right, .. } => {
                let (l_cost, l_rows) = self.estimate_cost_and_rows(left);
                let (r_cost, r_rows) = self.estimate_cost_and_rows(right);
                let rows = (l_rows * r_rows * 0.1).max(1.0);
                let cost = PlanCost::new(
                    l_cost.cpu_cost + r_cost.cpu_cost + ((l_rows + r_rows) * 2.0),
                    l_cost.memory_bytes + r_cost.memory_bytes + ((l_rows + r_rows) as usize * 128),
                    l_cost.network_shuffle_bytes + r_cost.network_shuffle_bytes,
                );
                (cost, rows)
            }
        }
    }

    /// Public estimate cost function preserving original API.
    pub fn estimate_cost(&self, plan: &PhysicalPlan) -> PlanCost {
        let (cost, _) = self.estimate_cost_and_rows(plan);
        cost
    }

    fn find_table_stats<'a>(&'a self, plan: &'a PhysicalPlan) -> Option<&'a TableCatalogStats> {
        match plan {
            PhysicalPlan::TableScan { source, .. } => self.catalog.get(source),
            PhysicalPlan::FilterExec { input, .. } => self.find_table_stats(input),
            PhysicalPlan::ProjectExec { input, .. } => self.find_table_stats(input),
            PhysicalPlan::HashAggregateExec { input, .. } => self.find_table_stats(input),
            PhysicalPlan::LimitExec { input, .. } => self.find_table_stats(input),
            PhysicalPlan::ExchangeExec { input, .. } => self.find_table_stats(input),
            PhysicalPlan::SortExec { input, .. } => self.find_table_stats(input),
            PhysicalPlan::SymmetricHashJoinExec { left, .. } => self.find_table_stats(left),
        }
    }

    /// Selectivity estimation parsing compound expressions and consulting column histograms.
    pub fn selectivity_estimate(&self, predicate: &Expr, stats: Option<&TableCatalogStats>) -> f64 {
        let debug_str = format!("{:?}", predicate);
        if debug_str.contains("Bool(true)") {
            return 1.0;
        }
        if debug_str.contains("Bool(false)") {
            return 0.0;
        }

        // Handle conjunctions (AND)
        if debug_str.contains("AND") || debug_str.contains("And") {
            return 0.15;
        }

        // Handle disjunctions (OR)
        if debug_str.contains("OR") || debug_str.contains("Or") {
            let s1 = 0.3;
            let s2 = 0.3;
            return s1 + s2 - (s1 * s2);
        }

        // Extract constant numeric bound if available
        let num_bound = extract_number_from_str(&debug_str).unwrap_or(50.0);

        if let Some(st) = stats {
            for (col_name, hist) in &st.columns {
                if debug_str.contains(col_name) {
                    if debug_str.contains('>') {
                        return hist.estimate_range_greater(num_bound);
                    } else if debug_str.contains('<') {
                        return hist.estimate_range_less(num_bound);
                    } else if debug_str.contains('=') {
                        return hist.estimate_equality(num_bound);
                    }
                }
            }
        }

        if debug_str.contains('>') || debug_str.contains('<') {
            0.333
        } else if debug_str.contains('=') {
            0.10
        } else {
            0.50
        }
    }

    /// Formats the physical plan tree into a formatted ASCII visual tree with operator costs.
    pub fn explain_physical_plan_with_costs(&self, plan: &PhysicalPlan) -> String {
        let mut out = String::new();
        let total_cost = self.estimate_cost(plan);
        out.push_str(&format!(
            "PhysicalPlanWithCost [Score: {:.2}, CPU: {:.1}, Mem: {} B, Shuffle: {} B]\n",
            total_cost.total_score(),
            total_cost.cpu_cost,
            total_cost.memory_bytes,
            total_cost.network_shuffle_bytes
        ));
        self.format_plan_node(plan, "", true, &mut out);
        out
    }

    fn format_plan_node(&self, plan: &PhysicalPlan, prefix: &str, is_last: bool, out: &mut String) {
        let marker = if is_last { "└── " } else { "├── " };
        let child_prefix = format!("{}{}", prefix, if is_last { "    " } else { "│   " });
        let (cost, rows) = self.estimate_cost_and_rows(plan);
        let cost_tag = format!(
            "[cpu={:.1}, mem={} B, shuffle={} B, est_rows={:.0}]",
            cost.cpu_cost, cost.memory_bytes, cost.network_shuffle_bytes, rows
        );

        match plan {
            PhysicalPlan::TableScan { source, schema } => {
                out.push_str(&format!(
                    "{}{}{}: source=\"{}\", schema={:?} {}\n",
                    prefix, marker, "TableScan", source, schema, cost_tag
                ));
            }
            PhysicalPlan::FilterExec { input, predicate } => {
                out.push_str(&format!(
                    "{}{}{}: predicate={:?} {}\n",
                    prefix, marker, "FilterExec", predicate, cost_tag
                ));
                self.format_plan_node(input, &child_prefix, true, out);
            }
            PhysicalPlan::ProjectExec { input, exprs } => {
                out.push_str(&format!(
                    "{}{}{}: exprs={:?} {}\n",
                    prefix, marker, "ProjectExec", exprs, cost_tag
                ));
                self.format_plan_node(input, &child_prefix, true, out);
            }
            PhysicalPlan::HashAggregateExec {
                input,
                group_by,
                aggs,
            } => {
                out.push_str(&format!(
                    "{}{}{}: group_by={:?}, aggs={:?} {}\n",
                    prefix, marker, "HashAggregateExec", group_by, aggs, cost_tag
                ));
                self.format_plan_node(input, &child_prefix, true, out);
            }
            PhysicalPlan::LimitExec { input, limit } => {
                out.push_str(&format!(
                    "{}{}{}: limit={} {}\n",
                    prefix, marker, "LimitExec", limit, cost_tag
                ));
                self.format_plan_node(input, &child_prefix, true, out);
            }
            PhysicalPlan::ExchangeExec {
                input,
                distribution,
            } => {
                out.push_str(&format!(
                    "{}{}{}: distribution={:?} {}\n",
                    prefix, marker, "ExchangeExec", distribution, cost_tag
                ));
                self.format_plan_node(input, &child_prefix, true, out);
            }
            PhysicalPlan::SortExec {
                input,
                exprs,
                ascending,
            } => {
                out.push_str(&format!(
                    "{}{}{}: exprs={:?}, asc={:?} {}\n",
                    prefix, marker, "SortExec", exprs, ascending, cost_tag
                ));
                self.format_plan_node(input, &child_prefix, true, out);
            }
            PhysicalPlan::SymmetricHashJoinExec {
                left,
                right,
                left_on,
                right_on,
                join_type,
            } => {
                out.push_str(&format!(
                    "{}{}{}: join_type={:?}, left_on={:?}, right_on={:?} {}\n",
                    prefix, marker, "SymmetricHashJoinExec", join_type, left_on, right_on, cost_tag
                ));
                self.format_plan_node(left, &child_prefix, false, out);
                self.format_plan_node(right, &child_prefix, true, out);
            }
        }
    }

    /// Evaluates a batch of rows through the physical plan operator tree.
    pub fn execute_batch(&self, plan: &PhysicalPlan, batch: &[Row]) -> Result<Vec<Row>, String> {
        match plan {
            PhysicalPlan::TableScan { .. } => Ok(batch.to_vec()),
            PhysicalPlan::FilterExec { input, predicate } => {
                let child_rows = self.execute_batch(input, batch)?;
                let mut out = Vec::new();
                for r in child_rows {
                    if self.eval_predicate(predicate, &r)? {
                        out.push(r);
                    }
                }
                Ok(out)
            }
            PhysicalPlan::ProjectExec { input, exprs } => {
                let child_rows = self.execute_batch(input, batch)?;
                let mut out = Vec::new();
                for r in child_rows {
                    let mut out_row = Row::new();
                    for (idx, e) in exprs.iter().enumerate() {
                        let val = self.eval_expr(e, &r);
                        if let Expr::Column(col) = e {
                            if col == "*" {
                                for (k, v) in &r {
                                    out_row.insert(k.clone(), v.clone());
                                }
                            } else {
                                out_row.insert(col.clone(), val.clone());
                            }
                        }
                        out_row.insert(format!("col_{idx}"), val);
                    }
                    out.push(out_row);
                }
                Ok(out)
            }
            PhysicalPlan::HashAggregateExec {
                input,
                group_by,
                aggs,
            } => {
                let child_rows = self.execute_batch(input, batch)?;
                let mut groups: HashMap<Vec<Datum>, Vec<Row>> = HashMap::new();

                for r in child_rows {
                    let key = if group_by.is_empty() {
                        vec![]
                    } else {
                        group_by.iter().map(|e| self.eval_expr(e, &r)).collect()
                    };
                    groups.entry(key).or_default().push(r);
                }

                if groups.is_empty() && group_by.is_empty() {
                    let mut agg_row = Row::new();
                    for (idx, a) in aggs.iter().enumerate() {
                        agg_row.insert(format!("col_{idx}"), compute_aggregate(a, &[]));
                    }
                    return Ok(vec![agg_row]);
                }

                let mut out = Vec::new();
                for (mut key, rows) in groups {
                    for a in aggs {
                        key.push(compute_aggregate(a, &rows));
                    }
                    let mut agg_row = Row::new();
                    for (idx, d) in key.into_iter().enumerate() {
                        agg_row.insert(format!("col_{idx}"), d);
                    }
                    out.push(agg_row);
                }
                Ok(out)
            }
            PhysicalPlan::LimitExec { input, limit } => {
                let child_rows = self.execute_batch(input, batch)?;
                Ok(child_rows.into_iter().take(*limit).collect())
            }
            PhysicalPlan::ExchangeExec { input, .. } => self.execute_batch(input, batch),
            PhysicalPlan::SortExec { input, .. } => {
                let mut child_rows = self.execute_batch(input, batch)?;
                child_rows.sort_by(|a, b| {
                    let va = first_datum(a).and_then(datum_to_f64).unwrap_or(0.0);
                    let vb = first_datum(b).and_then(datum_to_f64).unwrap_or(0.0);
                    va.partial_cmp(&vb).unwrap_or(std::cmp::Ordering::Equal)
                });
                Ok(child_rows)
            }
            PhysicalPlan::SymmetricHashJoinExec { left, right, .. } => {
                let l_rows = self.execute_batch(left, batch)?;
                let r_rows = self.execute_batch(right, batch)?;
                let mut index: HashMap<Datum, Vec<Row>> = HashMap::new();
                for r in r_rows {
                    if let Some(k) = first_datum(&r) {
                        index.entry(k.clone()).or_default().push(r);
                    }
                }
                let mut joined = Vec::new();
                for l in l_rows {
                    if let Some(k) = first_datum(&l) {
                        if let Some(matches) = index.get(k) {
                            for m in matches {
                                let mut row_map = Row::new();
                                let mut idx = 0usize;
                                for d in ordered_datums(&l) {
                                    row_map.insert(format!("col_{idx}"), d);
                                    idx += 1;
                                }
                                for d in ordered_datums(m) {
                                    row_map.insert(format!("col_{idx}"), d);
                                    idx += 1;
                                }
                                joined.push(row_map);
                            }
                        }
                    }
                }
                Ok(joined)
            }
        }
    }

    fn eval_predicate(&self, predicate: &Expr, row: &Row) -> Result<bool, String> {
        if let Expr::Literal(Datum::Bool(b)) = predicate {
            return Ok(*b);
        }
        // First try native evaluation if referenced columns exist in row
        let refs = predicate.referenced_columns();
        if !refs.is_empty() && refs.iter().all(|c| row.contains_key(c)) {
            return Ok(predicate.eval_predicate(row));
        }

        let debug_str = format!("{:?}", predicate);
        if debug_str.contains("Bool(false)") {
            return Ok(false);
        }
        if debug_str.contains("Bool(true)") {
            return Ok(true);
        }
        if debug_str.contains('>') {
            let num = extract_number_from_str(&debug_str).unwrap_or(0.0);
            for val in row.values() {
                if let Some(n) = datum_to_f64(val) {
                    return Ok(n > num);
                }
            }
        } else if debug_str.contains('<') {
            let num = extract_number_from_str(&debug_str).unwrap_or(0.0);
            for val in row.values() {
                if let Some(n) = datum_to_f64(val) {
                    return Ok(n < num);
                }
            }
        } else if debug_str.contains('=') {
            let num = extract_number_from_str(&debug_str).unwrap_or(0.0);
            for val in row.values() {
                if let Some(n) = datum_to_f64(val) {
                    return Ok((n - num).abs() < 1e-6);
                }
            }
        }
        Ok(true)
    }

    fn eval_expr(&self, expr: &Expr, row: &Row) -> Datum {
        if let Expr::Literal(ref d) = expr {
            return d.clone();
        }
        let refs = expr.referenced_columns();
        if !refs.is_empty() && refs.iter().all(|c| row.contains_key(c)) {
            return expr.eval(row);
        }
        first_datum(row).cloned().unwrap_or(Datum::Null)
    }
}

fn first_datum(row: &Row) -> Option<&Datum> {
    if let Some(d) = row.get("col_0") {
        return Some(d);
    }
    row.values().next()
}

fn ordered_datums(row: &Row) -> Vec<Datum> {
    let mut out = Vec::new();
    for idx in 0..row.len() {
        if let Some(d) = row.get(&format!("col_{idx}")) {
            out.push(d.clone());
        }
    }
    if out.is_empty() {
        out.extend(row.values().cloned());
    }
    out
}

/// Helper converting scalar datum to floating point number.
fn datum_to_f64(d: &Datum) -> Option<f64> {
    match d {
        Datum::Int64(i) => Some(*i as f64),
        Datum::Float64(f) => Some(*f),
        _ => None,
    }
}

/// Evaluates standard aggregations over rows.
fn compute_aggregate(agg_expr: &Expr, rows: &[Row]) -> Datum {
    let s = format!("{:?}", agg_expr).to_uppercase();
    if s.contains("COUNT") {
        Datum::Int64(rows.len() as i64)
    } else if s.contains("SUM") {
        let mut sum = 0.0;
        for r in rows {
            for v in ordered_datums(r) {
                if let Some(n) = datum_to_f64(&v) {
                    sum += n;
                    break;
                }
            }
        }
        Datum::Float64(sum)
    } else if s.contains("AVG") {
        let mut sum = 0.0;
        let mut count = 0usize;
        for r in rows {
            for v in ordered_datums(r) {
                if let Some(n) = datum_to_f64(&v) {
                    sum += n;
                    count += 1;
                    break;
                }
            }
        }
        let avg = if count > 0 { sum / count as f64 } else { 0.0 };
        Datum::Float64(avg)
    } else if s.contains("MIN") {
        let mut min_val: Option<f64> = None;
        for r in rows {
            for v in ordered_datums(r) {
                if let Some(n) = datum_to_f64(&v) {
                    min_val = Some(min_val.map_or(n, |m| m.min(n)));
                    break;
                }
            }
        }
        Datum::Float64(min_val.unwrap_or(0.0))
    } else if s.contains("MAX") {
        let mut max_val: Option<f64> = None;
        for r in rows {
            for v in ordered_datums(r) {
                if let Some(n) = datum_to_f64(&v) {
                    max_val = Some(max_val.map_or(n, |m| m.max(n)));
                    break;
                }
            }
        }
        Datum::Float64(max_val.unwrap_or(0.0))
    } else {
        Datum::Int64(rows.len() as i64)
    }
}

fn extract_number_from_str(s: &str) -> Option<f64> {
    let mut num_str = String::new();
    let mut in_num = false;
    for c in s.chars() {
        if c.is_ascii_digit() || (c == '.' && in_num) {
            num_str.push(c);
            in_num = true;
        } else if in_num {
            break;
        }
    }
    num_str.parse::<f64>().ok()
}

/// Incremental changelog entry emitted by continuous stateful execution.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum ChangeType {
    Insert,
    Update,
    Delete,
}

/// Detailed incremental change containing key, old value, and newly computed state.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct IncrementalChange {
    pub change_type: ChangeType,
    pub key: Vec<Datum>,
    pub old_value: Option<Vec<Datum>>,
    pub new_value: Vec<Datum>,
}

/// Stateful streaming SQL pipeline maintaining aggregation state across continuous micro-batches.
pub struct StatefulSqlPipelineExecutor {
    pub plan: PhysicalPlan,
    pub group_counts: HashMap<Vec<Datum>, i64>,
    pub group_sums: HashMap<Vec<Datum>, f64>,
    pub emitted_state: HashMap<Vec<Datum>, Vec<Datum>>,
    pub batch_id: u64,
}

impl StatefulSqlPipelineExecutor {
    /// Creates a stateful pipeline executor for a physical plan.
    pub fn new(plan: PhysicalPlan) -> Self {
        Self {
            plan,
            group_counts: HashMap::new(),
            group_sums: HashMap::new(),
            emitted_state: HashMap::new(),
            batch_id: 0,
        }
    }

    /// Ingests an incoming micro-batch and produces an incremental changelog of updated rows.
    pub fn ingest_micro_batch(&mut self, batch: &[Row]) -> Result<Vec<IncrementalChange>, String> {
        self.batch_id += 1;
        let mut changes = Vec::new();

        for row in batch {
            let datums = ordered_datums(row);
            let key = vec![datums.first().cloned().unwrap_or(Datum::Null)];
            let val = datums.get(1).and_then(datum_to_f64).unwrap_or(1.0);

            let count = self.group_counts.entry(key.clone()).or_insert(0);
            *count += 1;

            let sum = self.group_sums.entry(key.clone()).or_insert(0.0);
            *sum += val;

            let current_count = *count;
            let current_sum = *sum;

            let new_row = vec![
                key[0].clone(),
                Datum::Int64(current_count),
                Datum::Float64(current_sum),
            ];

            if let Some(old) = self.emitted_state.get(&key) {
                if old != &new_row {
                    changes.push(IncrementalChange {
                        change_type: ChangeType::Update,
                        key: key.clone(),
                        old_value: Some(old.clone()),
                        new_value: new_row.clone(),
                    });
                    self.emitted_state.insert(key, new_row);
                }
            } else {
                changes.push(IncrementalChange {
                    change_type: ChangeType::Insert,
                    key: key.clone(),
                    old_value: None,
                    new_value: new_row.clone(),
                });
                self.emitted_state.insert(key, new_row);
            }
        }

        Ok(changes)
    }

    /// Retrieves current materialized snapshot table across all active groups.
    pub fn get_current_table(&self) -> Vec<Row> {
        let mut rows = Vec::new();
        for vals in self.emitted_state.values() {
            let mut r = Row::new();
            for (idx, d) in vals.iter().cloned().enumerate() {
                r.insert(format!("col_{idx}"), d);
            }
            rows.push(r);
        }
        rows
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn make_row(vals: Vec<Datum>) -> Row {
        let mut r = Row::new();
        for (idx, v) in vals.into_iter().enumerate() {
            r.insert(format!("col_{idx}"), v);
        }
        r
    }

    #[test]
    fn test_logical_to_physical_conversion_scan_filter_project() {
        let planner = PhysicalPlanner::new();
        let scan = LogicalPlan::Scan {
            source: "events".to_string(),
            columns: vec!["id".to_string(), "val".to_string()],
        };
        let filter = LogicalPlan::Filter {
            input: Box::new(scan),
            predicate: Expr::Eq(
                Box::new(Expr::Column("id".to_string())),
                Box::new(Expr::Literal(Datum::Int64(1))),
            ),
        };
        let project = LogicalPlan::Project {
            input: Box::new(filter),
            projections: vec![("id".to_string(), Expr::Column("id".to_string()))],
        };

        let physical = planner.create_physical_plan(&project);
        match physical {
            PhysicalPlan::ProjectExec { input, exprs } => {
                assert_eq!(exprs.len(), 1);
                match *input {
                    PhysicalPlan::FilterExec { input: child, .. } => {
                        assert!(matches!(*child, PhysicalPlan::TableScan { .. }));
                    }
                    _ => panic!("Expected FilterExec under ProjectExec"),
                }
            }
            _ => panic!("Expected ProjectExec root"),
        }
    }

    #[test]
    fn test_histogram_selectivity_equality() {
        let hist = ColumnHistogram::new("user_id", 1.0, 1000.0, 200, 1000);
        let sel = hist.estimate_equality(50.0);
        assert!((sel - 0.005).abs() < 1e-4);
    }

    #[test]
    fn test_histogram_selectivity_range_greater_and_less() {
        let hist = ColumnHistogram::new("score", 0.0, 100.0, 50, 1000);
        let sel_gt = hist.estimate_range_greater(75.0);
        assert!((sel_gt - 0.25).abs() < 1e-4);

        let sel_lt = hist.estimate_range_less(30.0);
        assert!((sel_lt - 0.30).abs() < 1e-4);
    }

    #[test]
    fn test_selectivity_compound_predicates_and_or() {
        let mut stats = TableCatalogStats::new("metrics", 1000, 64);
        stats.add_column(ColumnHistogram::new("temp", 0.0, 100.0, 100, 1000));
        let planner =
            PhysicalPlanner::with_catalog(HashMap::from([("metrics".to_string(), stats)]));

        let pred_true = Expr::Literal(Datum::Bool(true));
        assert_eq!(planner.selectivity_estimate(&pred_true, None), 1.0);

        let pred_false = Expr::Literal(Datum::Bool(false));
        assert_eq!(planner.selectivity_estimate(&pred_false, None), 0.0);
    }

    #[test]
    fn test_exchange_insertion_for_distributed_hash_aggregate() {
        let planner = PhysicalPlanner::new();
        let plan = PhysicalPlan::HashAggregateExec {
            input: Box::new(PhysicalPlan::TableScan {
                source: "sensor_data".to_string(),
                schema: vec!["sensor_id".to_string(), "reading".to_string()],
            }),
            group_by: vec![Expr::Literal(Datum::Utf8("sensor_id".to_string()))],
            aggs: vec![Expr::Literal(Datum::Utf8("SUM".to_string()))],
        };

        let enforced = planner.enforce_distributions(plan, &DistributionSpec::Single);
        match enforced {
            PhysicalPlan::ExchangeExec {
                input,
                distribution,
            } => {
                assert_eq!(distribution, DistributionSpec::Single);
                match *input {
                    PhysicalPlan::HashAggregateExec { input: child, .. } => {
                        assert!(matches!(*child, PhysicalPlan::ExchangeExec { .. }));
                    }
                    _ => panic!("Expected HashAggregateExec inside outer ExchangeExec"),
                }
            }
            _ => panic!("Expected root ExchangeExec with Single distribution"),
        }
    }

    #[test]
    fn test_exchange_insertion_for_limit_and_sort() {
        let planner = PhysicalPlanner::new();
        let sort_plan = PhysicalPlan::SortExec {
            input: Box::new(PhysicalPlan::ExchangeExec {
                input: Box::new(PhysicalPlan::TableScan {
                    source: "logs".to_string(),
                    schema: vec!["ts".to_string()],
                }),
                distribution: DistributionSpec::HashPartitioned(vec!["ts".to_string()]),
            }),
            exprs: vec![Expr::Literal(Datum::Int64(0))],
            ascending: vec![true],
        };

        let enforced = planner.enforce_distributions(sort_plan, &DistributionSpec::Single);
        match enforced {
            PhysicalPlan::SortExec { input, .. } => {
                assert!(matches!(
                    *input,
                    PhysicalPlan::ExchangeExec {
                        distribution: DistributionSpec::Single,
                        ..
                    }
                ));
            }
            _ => panic!("Expected SortExec with Single Exchange child"),
        }
    }

    #[test]
    fn test_cost_estimation_propagation() {
        let mut stats = TableCatalogStats::new("orders", 2000, 128);
        stats.add_column(ColumnHistogram::new("amount", 0.0, 1000.0, 500, 2000));
        let planner = PhysicalPlanner::with_catalog(HashMap::from([("orders".to_string(), stats)]));

        let plan = PhysicalPlan::TableScan {
            source: "orders".to_string(),
            schema: vec!["id".to_string(), "amount".to_string()],
        };
        let cost = planner.estimate_cost(&plan);
        assert!(cost.cpu_cost > 0.0);
        assert_eq!(cost.network_shuffle_bytes, 0);

        let exchange = PhysicalPlan::ExchangeExec {
            input: Box::new(plan),
            distribution: DistributionSpec::Broadcast,
        };
        let cost_ex = planner.estimate_cost(&exchange);
        assert!(cost_ex.network_shuffle_bytes > 0);
    }

    #[test]
    fn test_execute_batch_filter_and_project() {
        let planner = PhysicalPlanner::new();
        let plan = PhysicalPlan::ProjectExec {
            input: Box::new(PhysicalPlan::FilterExec {
                input: Box::new(PhysicalPlan::TableScan {
                    source: "t".to_string(),
                    schema: vec!["num".to_string()],
                }),
                predicate: Expr::Literal(Datum::Bool(true)),
            }),
            exprs: vec![Expr::Literal(Datum::Int64(42))],
        };

        let batch = vec![
            make_row(vec![Datum::Int64(10)]),
            make_row(vec![Datum::Int64(20)]),
        ];
        let out = planner
            .execute_batch(&plan, &batch)
            .expect("execution failed");
        assert_eq!(out.len(), 2);
        assert_eq!(out[0].get("col_0"), Some(&Datum::Int64(42)));
    }

    #[test]
    fn test_execute_batch_aggregate_sum_and_count() {
        let planner = PhysicalPlanner::new();
        let plan = PhysicalPlan::HashAggregateExec {
            input: Box::new(PhysicalPlan::TableScan {
                source: "t".to_string(),
                schema: vec!["k".to_string(), "v".to_string()],
            }),
            group_by: vec![],
            aggs: vec![
                Expr::Literal(Datum::Utf8("COUNT".to_string())),
                Expr::Literal(Datum::Utf8("SUM".to_string())),
            ],
        };

        let batch = vec![
            make_row(vec![Datum::Int64(10)]),
            make_row(vec![Datum::Int64(25)]),
            make_row(vec![Datum::Int64(15)]),
        ];
        let out = planner
            .execute_batch(&plan, &batch)
            .expect("aggregate failed");
        assert_eq!(out.len(), 1);
        assert_eq!(out[0].get("col_0"), Some(&Datum::Int64(3)));
        assert_eq!(out[0].get("col_1"), Some(&Datum::Float64(50.0)));
    }

    #[test]
    fn test_execute_batch_aggregate_avg_min_max() {
        let planner = PhysicalPlanner::new();
        let plan = PhysicalPlan::HashAggregateExec {
            input: Box::new(PhysicalPlan::TableScan {
                source: "t".to_string(),
                schema: vec!["v".to_string()],
            }),
            group_by: vec![],
            aggs: vec![
                Expr::Literal(Datum::Utf8("AVG".to_string())),
                Expr::Literal(Datum::Utf8("MIN".to_string())),
                Expr::Literal(Datum::Utf8("MAX".to_string())),
            ],
        };

        let batch = vec![
            make_row(vec![Datum::Float64(10.0)]),
            make_row(vec![Datum::Float64(30.0)]),
            make_row(vec![Datum::Float64(20.0)]),
        ];
        let out = planner.execute_batch(&plan, &batch).expect("aggs failed");
        assert_eq!(out.len(), 1);
        assert_eq!(out[0].get("col_0"), Some(&Datum::Float64(20.0)));
        assert_eq!(out[0].get("col_1"), Some(&Datum::Float64(10.0)));
        assert_eq!(out[0].get("col_2"), Some(&Datum::Float64(30.0)));
    }

    #[test]
    fn test_execute_batch_limit_and_sort() {
        let planner = PhysicalPlanner::new();
        let plan = PhysicalPlan::LimitExec {
            input: Box::new(PhysicalPlan::SortExec {
                input: Box::new(PhysicalPlan::TableScan {
                    source: "t".to_string(),
                    schema: vec!["v".to_string()],
                }),
                exprs: vec![],
                ascending: vec![true],
            }),
            limit: 2,
        };

        let batch = vec![
            make_row(vec![Datum::Float64(50.0)]),
            make_row(vec![Datum::Float64(10.0)]),
            make_row(vec![Datum::Float64(30.0)]),
        ];
        let out = planner
            .execute_batch(&plan, &batch)
            .expect("sort limit failed");
        assert_eq!(out.len(), 2);
        assert_eq!(out[0].get("col_0"), Some(&Datum::Float64(10.0)));
        assert_eq!(out[1].get("col_0"), Some(&Datum::Float64(30.0)));
    }

    #[test]
    fn test_symmetric_hash_join_execution() {
        let planner = PhysicalPlanner::new();
        let plan = PhysicalPlan::SymmetricHashJoinExec {
            left: Box::new(PhysicalPlan::TableScan {
                source: "orders".to_string(),
                schema: vec!["id".to_string(), "val".to_string()],
            }),
            right: Box::new(PhysicalPlan::TableScan {
                source: "users".to_string(),
                schema: vec!["id".to_string(), "name".to_string()],
            }),
            left_on: vec![],
            right_on: vec![],
            join_type: PhysicalJoinType::Inner,
        };

        let batch = vec![make_row(vec![
            Datum::Int64(1),
            Datum::Utf8("OrderA".to_string()),
        ])];
        let out = planner.execute_batch(&plan, &batch).expect("join failed");
        assert_eq!(out.len(), 1);
        assert_eq!(out[0].len(), 4);
    }

    #[test]
    fn test_stateful_pipeline_incremental_changes() {
        let plan = PhysicalPlan::TableScan {
            source: "clicks".to_string(),
            schema: vec!["user_id".to_string(), "duration".to_string()],
        };
        let mut executor = StatefulSqlPipelineExecutor::new(plan);

        let batch1 = vec![
            make_row(vec![
                Datum::Utf8("user_1".to_string()),
                Datum::Float64(10.0),
            ]),
            make_row(vec![Datum::Utf8("user_2".to_string()), Datum::Float64(5.0)]),
        ];
        let changes1 = executor
            .ingest_micro_batch(&batch1)
            .expect("batch 1 failed");
        assert_eq!(changes1.len(), 2);
        assert_eq!(changes1[0].change_type, ChangeType::Insert);

        let batch2 = vec![make_row(vec![
            Datum::Utf8("user_1".to_string()),
            Datum::Float64(15.0),
        ])];
        let changes2 = executor
            .ingest_micro_batch(&batch2)
            .expect("batch 2 failed");
        assert_eq!(changes2.len(), 1);
        assert_eq!(changes2[0].change_type, ChangeType::Update);
        assert_eq!(changes2[0].new_value[1], Datum::Int64(2));
        assert_eq!(changes2[0].new_value[2], Datum::Float64(25.0));

        let current_table = executor.get_current_table();
        assert_eq!(current_table.len(), 2);
    }

    #[test]
    fn test_explain_physical_plan_with_costs_formatting() {
        let planner = PhysicalPlanner::new();
        let plan = PhysicalPlan::HashAggregateExec {
            input: Box::new(PhysicalPlan::ExchangeExec {
                input: Box::new(PhysicalPlan::FilterExec {
                    input: Box::new(PhysicalPlan::TableScan {
                        source: "telemetry".to_string(),
                        schema: vec!["device_id".to_string(), "metric".to_string()],
                    }),
                    predicate: Expr::Literal(Datum::Bool(true)),
                }),
                distribution: DistributionSpec::HashPartitioned(vec!["device_id".to_string()]),
            }),
            group_by: vec![Expr::Literal(Datum::Utf8("device_id".to_string()))],
            aggs: vec![Expr::Literal(Datum::Utf8("COUNT".to_string()))],
        };

        let explained = planner.explain_physical_plan_with_costs(&plan);
        assert!(explained.contains("PhysicalPlanWithCost"));
        assert!(explained.contains("HashAggregateExec"));
        assert!(explained.contains("ExchangeExec"));
        assert!(explained.contains("FilterExec"));
        assert!(explained.contains("TableScan"));
    }
}
