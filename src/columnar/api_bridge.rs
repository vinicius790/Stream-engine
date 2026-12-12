//! Execução vetorizada da API fluente (`api::Environment` / `LocalExecutor`) sobre `RecordBatch` e kernels SIMD.

use std::collections::BTreeMap;
use crate::api::{Environment, ExecConfig, LocalExecutor, Windowed};
use crate::columnar::abi::{export_record_batch_to_arrow_c_abi, ArrowArrayFFI, ArrowSchemaFFI};
use crate::columnar::arrow_batch::{ColumnArray, ColumnType, FieldSpec, RecordBatch};
use crate::columnar::simd_kernels::{filter_gt_i64, filter_range_i64, min_max_i64, sum_i64_selected};
use crate::error::{Result, StreamError};

#[derive(Debug, Clone)]
pub struct VectorizedApiBatchReport { pub input_rows: usize, pub surviving_rows: usize, pub simd_selected_sum: i64, pub simd_min_max: Option<(i64, i64)>, pub tumbling_windows: Vec<Windowed<String, i64>>, pub exported_arrow_columns: usize }

pub struct VectorizedDataStreamExecutor { window_ms: i64, parallelism: usize }
impl VectorizedDataStreamExecutor {
    pub fn new(window_ms: i64, parallelism: usize) -> Result<Self> {
        if window_ms <= 0 { return Err(StreamError::Config("window_ms deve ser > 0".into())); }
        Ok(Self { window_ms, parallelism: parallelism.max(1) })
    }
    pub fn execute_filtered_tumbling_sum(&self, records: &[(String, i64, i64)], min_inclusive: i64, max_inclusive: i64) -> Result<(VectorizedApiBatchReport, ArrowSchemaFFI, Vec<ArrowArrayFFI>)> {
        let keys: Vec<&str> = records.iter().map(|(k, _, _)| k.as_str()).collect();
        let vals: Vec<i64> = records.iter().map(|(_, v, _)| *v).collect();
        let times: Vec<i64> = records.iter().map(|(_, _, t)| *t).collect();
        let simd_min_max = min_max_i64(&vals);
        let sel = if max_inclusive == i64::MAX { filter_gt_i64(&vals, min_inclusive.saturating_sub(1)) } else { filter_range_i64(&vals, min_inclusive, max_inclusive) };
        let simd_selected_sum = sum_i64_selected(&vals, &sel);
        let mut surviving = Vec::with_capacity(sel.len());
        for &idx in sel.as_slice() { surviving.push((keys[idx].to_string(), vals[idx], times[idx])); }
        let surviving_rows = surviving.len();

        let env = Environment::new().with_parallelism(self.parallelism);
        let collect_handle = env.from_vec_with_ts(surviving, |r| r.2).key_by(|r| r.0.clone()).map(|r| r.1).window_tumbling(self.window_ms).sum().parallelism(self.parallelism).collect();
        let _ = LocalExecutor::new(ExecConfig::default()).execute(&env).map_err(|e| StreamError::Execution(e.to_string()))?;

        let mut consolidated: BTreeMap<(i64, i64, String), i64> = BTreeMap::new();
        for w in collect_handle.take() { *consolidated.entry((w.start, w.end, w.key)).or_insert(0) += w.value; }
        let tumbling_windows: Vec<Windowed<String, i64>> = consolidated.into_iter().map(|((start, end, key), value)| Windowed { key, start, end, value }).collect();

        let out_keys: Vec<&str> = tumbling_windows.iter().map(|w| w.key.as_str()).collect();
        let out_starts: Vec<i64> = tumbling_windows.iter().map(|w| w.start).collect();
        let out_ends: Vec<i64> = tumbling_windows.iter().map(|w| w.end).collect();
        let out_vals: Vec<i64> = tumbling_windows.iter().map(|w| w.value).collect();
        let out_batch = RecordBatch::try_new(
            vec![FieldSpec::new("key", ColumnType::Utf8, false), FieldSpec::new("window_start", ColumnType::Int64, false), FieldSpec::new("window_end", ColumnType::Int64, false), FieldSpec::new("aggregate", ColumnType::Int64, false)],
            vec![ColumnArray::from_utf8(&out_keys), ColumnArray::from_i64(&out_starts), ColumnArray::from_i64(&out_ends), ColumnArray::from_i64(&out_vals)],
        ).map_err(|e| StreamError::Execution(e.to_string()))?;
        let (arrow_schema, arrow_arrays) = export_record_batch_to_arrow_c_abi(&out_batch).map_err(|e| StreamError::Execution(e.to_string()))?;
        Ok((VectorizedApiBatchReport { input_rows: records.len(), surviving_rows, simd_selected_sum, simd_min_max, tumbling_windows, exported_arrow_columns: arrow_arrays.len() }, arrow_schema, arrow_arrays))
    }
}
