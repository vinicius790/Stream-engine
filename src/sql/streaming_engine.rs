//! Motor contínuo de SQL baseado em custo (`PhysicalPlanner`) com suporte a estatísticas `SEF1` e changelog incremental.

use std::path::Path;
use std::time::Instant;
use crate::error::{Result, StreamError};
use crate::operator::changelog::{ChangelogRecord, RowKind};
use crate::sql::expr::{Datum, Row};
use crate::sql::lexer_parser::{compile_to_logical_plan, parse_streaming_sql, ParsedQuery};
use crate::sql::physical_planner::{ChangeType, PhysicalPlan, PhysicalPlanner, StatefulSqlPipelineExecutor, TableCatalogStats};
use crate::sql::sef_catalog::SefCatalogStatsBridge;

#[derive(Debug, Clone)]
pub struct ExplainAnalyzeReport {
    pub plan_text: String, pub estimated_cost_score: f64, pub rows_in: u64, pub rows_filtered: u64,
    pub changelog_emitted: u64, pub elapsed_micros: u128, pub changelog: Vec<ChangelogRecord<String, Row>>,
}

pub struct ContinuousSqlEngine {
    raw_sql: String, parsed: ParsedQuery, planner: PhysicalPlanner, physical_plan: PhysicalPlan,
    stateful_executor: StatefulSqlPipelineExecutor, seq: u64, rows_in: u64, rows_filtered: u64,
}

impl ContinuousSqlEngine {
    pub fn compile(sql: &str) -> Result<Self> {
        let parsed = parse_streaming_sql(sql).map_err(StreamError::Config)?;
        let logical = compile_to_logical_plan(&parsed).map_err(StreamError::Config)?;
        let planner = PhysicalPlanner::new();
        let physical_plan = planner.create_physical_plan(&logical);
        let stateful_executor = StatefulSqlPipelineExecutor::new(physical_plan.clone());
        Ok(Self { raw_sql: sql.to_string(), parsed, planner, physical_plan, stateful_executor, seq: 0, rows_in: 0, rows_filtered: 0 })
    }
    pub fn register_table_stats(&mut self, stats: TableCatalogStats) {
        self.planner.register_table_stats(stats);
        if let Ok(logical) = compile_to_logical_plan(&self.parsed) {
            self.physical_plan = self.planner.create_physical_plan(&logical);
            self.stateful_executor = StatefulSqlPipelineExecutor::new(self.physical_plan.clone());
        }
    }
    pub fn register_sef_table_stats(&mut self, table_name: impl Into<String>, sef_path: impl AsRef<Path>) -> Result<TableCatalogStats> {
        let stats = SefCatalogStatsBridge::register_sef_table(&mut self.planner, table_name, sef_path)?;
        if let Ok(logical) = compile_to_logical_plan(&self.parsed) {
            self.physical_plan = self.planner.create_physical_plan(&logical);
            self.stateful_executor = StatefulSqlPipelineExecutor::new(self.physical_plan.clone());
        }
        Ok(stats)
    }
    pub fn raw_sql(&self) -> &str { &self.raw_sql }
    pub fn explain(&self) -> String { self.planner.explain_physical_plan_with_costs(&self.physical_plan) }
    pub fn estimated_cost_score(&self) -> f64 { self.planner.estimate_cost(&self.physical_plan).total_score() }
    pub fn ingest_batch(&mut self, rows: &[Row]) -> Result<Vec<ChangelogRecord<String, Row>>> {
        self.rows_in += rows.len() as u64;
        let filtered = self.planner.execute_batch(&self.physical_plan, rows).map_err(StreamError::Execution)?;
        self.rows_filtered += rows.len().saturating_sub(filtered.len()) as u64;
        let mut out = Vec::new();
        if self.parsed.group_by.is_empty() {
            for row in filtered {
                self.seq += 1;
                let key = row.values().next().map(|d| format!("{d:?}")).unwrap_or_else(|| format!("row-{}", self.seq));
                let ts = match row.get("ts").or_else(|| row.get("event_time")) { Some(Datum::Int64(t)) => *t, _ => (self.seq as i64) * 1000 };
                out.push(ChangelogRecord::insert(key, row, ts));
            }
            if let Some(limit) = self.parsed.limit { out.truncate(limit); }
            return Ok(out);
        }
        let group_col = self.parsed.group_by[0].clone();
        let val_col = self.parsed.select.get(1).cloned().unwrap_or_else(|| "amount".to_string());
        let mut projected_batch = Vec::with_capacity(filtered.len());
        for row in &filtered {
            let key_datum = row.get(&group_col).cloned().unwrap_or(Datum::Utf8("null".into()));
            let val_datum = row.values().find(|d| matches!(d, Datum::Int64(_) | Datum::Float64(_)) && Some(*d) != row.get(&group_col)).cloned().unwrap_or(Datum::Int64(1));
            let mut proj = Row::new(); proj.insert("0_key".into(), key_datum); proj.insert("1_val".into(), val_datum); projected_batch.push(proj);
        }
        let changes = self.stateful_executor.ingest_micro_batch(&projected_batch).map_err(StreamError::Execution)?;
        for change in changes {
            self.seq += 1;
            let ts = (self.seq as i64) * 1000;
            let key_str = match change.key.first() { Some(Datum::Utf8(s)) => s.clone(), Some(Datum::Int64(i)) => i.to_string(), other => format!("{other:?}") };
            let to_row = |vals: &[Datum]| -> Row {
                let mut r = Row::new(); r.insert(group_col.clone(), vals.first().cloned().unwrap_or(Datum::Null));
                r.insert("count".into(), vals.get(1).cloned().unwrap_or(Datum::Int64(0)));
                r.insert(val_col.clone(), vals.get(2).cloned().unwrap_or(Datum::Float64(0.0))); r
            };
            match change.change_type {
                ChangeType::Insert => out.push(ChangelogRecord::new(RowKind::Insert, key_str, to_row(&change.new_value), ts)),
                ChangeType::Update => {
                    if let Some(old_vals) = &change.old_value { out.push(ChangelogRecord::new(RowKind::UpdateBefore, key_str.clone(), to_row(old_vals), ts)); }
                    out.push(ChangelogRecord::new(RowKind::UpdateAfter, key_str, to_row(&change.new_value), ts));
                }
                ChangeType::Delete => out.push(ChangelogRecord::new(RowKind::Delete, key_str, to_row(&change.new_value), ts)),
            }
        }
        if let Some(limit) = self.parsed.limit { out.truncate(limit); }
        Ok(out)
    }
    pub fn materialized_snapshot(&self) -> Vec<Row> { self.stateful_executor.get_current_table() }
    pub fn explain_analyze(&mut self, rows: &[Row]) -> Result<ExplainAnalyzeReport> {
        let t0 = Instant::now(); let changelog = self.ingest_batch(rows)?; let elapsed_micros = t0.elapsed().as_micros();
        let estimated_cost_score = self.estimated_cost_score();
        let plan_text = format!("{}\n-- Execution Telemetry: rows_in={} filtered={} changelog_emitted={} cost_score={:.2} elapsed={}us", self.explain(), self.rows_in, self.rows_filtered, changelog.len(), estimated_cost_score, elapsed_micros);
        Ok(ExplainAnalyzeReport { plan_text, estimated_cost_score, rows_in: self.rows_in, rows_filtered: self.rows_filtered, changelog_emitted: changelog.len() as u64, elapsed_micros, changelog })
    }
}
