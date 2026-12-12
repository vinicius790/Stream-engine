//! Ponte entre estatísticas de rodapé `SEF1` (`min`, `max`, `null_count`) e o otimizador físico baseado em custo (`PhysicalPlanner`).

use std::fs::File;
use std::path::Path;
use crate::error::{Result, StreamError};
use crate::format::{DataType, FileMeta, Predicate, ScanOptions, ScanResult, SefReader, Value};
use crate::sql::physical_planner::{ColumnHistogram, PhysicalPlanner, TableCatalogStats};

pub struct SefCatalogStatsBridge;
impl SefCatalogStatsBridge {
    pub fn build_stats_from_meta(table_name: impl Into<String>, meta: &FileMeta) -> TableCatalogStats {
        let total_rows = meta.total_rows().min(usize::MAX as u64) as usize;
        let total_bytes: u64 = meta.row_groups.iter().flat_map(|rg| rg.columns.iter().map(|c| c.length)).sum();
        let avg_row_bytes = if total_rows == 0 { 64 } else { ((total_bytes as usize) / total_rows).max(8) };
        let mut table_stats = TableCatalogStats::new(table_name, total_rows, avg_row_bytes);
        for (col_idx, field) in meta.schema.fields().iter().enumerate() {
            let (mut min_num, mut max_num, mut null_total) = (f64::INFINITY, f64::NEG_INFINITY, 0usize);
            for rg in &meta.row_groups {
                if let Some(chunk) = rg.columns.get(col_idx) {
                    null_total = null_total.saturating_add(chunk.stats.null_count as usize);
                    if let Some(v) = &chunk.stats.min { if let Some(n) = value_to_f64(v) { min_num = min_num.min(n); } }
                    if let Some(v) = &chunk.stats.max { if let Some(n) = value_to_f64(v) { max_num = max_num.max(n); } }
                }
            }
            if !min_num.is_finite() { min_num = 0.0; }
            if !max_num.is_finite() { max_num = min_num; }
            let non_null = total_rows.saturating_sub(null_total);
            let ndv = match field.dtype {
                DataType::Bool => non_null.min(2),
                DataType::Int64 | DataType::Float64 => non_null.min(((max_num - min_num).abs() as usize).saturating_add(1)).max(usize::from(non_null > 0)),
                DataType::Utf8 => (non_null / 2).max(usize::from(non_null > 0)),
            };
            let mut hist = ColumnHistogram::new(&field.name, min_num, max_num, ndv, total_rows);
            if total_rows > 0 { hist.null_fraction = (null_total as f64 / total_rows as f64).clamp(0.0, 1.0); }
            table_stats.add_column(hist);
        }
        table_stats
    }

    pub fn register_sef_table(planner: &mut PhysicalPlanner, table_name: impl Into<String>, sef_path: impl AsRef<Path>) -> Result<TableCatalogStats> {
        let reader = SefReader::open(File::open(sef_path)?).map_err(|e| StreamError::Schema(e.to_string()))?;
        let stats = Self::build_stats_from_meta(table_name, reader.meta());
        planner.register_table_stats(stats.clone());
        Ok(stats)
    }

    pub fn scan_with_pushdown(sef_path: impl AsRef<Path>, projected_cols: &[&str], predicates: Vec<Predicate>) -> Result<ScanResult> {
        let mut reader = SefReader::open(File::open(sef_path)?).map_err(|e| StreamError::Schema(e.to_string()))?;
        let mut opts = ScanOptions::default();
        if !projected_cols.is_empty() { opts = opts.project(projected_cols); }
        for pred in predicates { opts = opts.filter(pred); }
        reader.scan(&opts).map_err(|e| StreamError::Execution(e.to_string()))
    }
}

fn value_to_f64(val: &Value) -> Option<f64> {
    match val {
        Value::Int64(i) => Some(*i as f64),
        Value::Float64(f) => Some(*f),
        Value::Bool(b) => Some(if *b { 1.0 } else { 0.0 }),
        Value::Utf8(s) => Some(s.len() as f64),
        Value::Null => None,
    }
}
