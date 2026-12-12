//! Motor Colunar Vetorizado (`ColumnarStreamEngine`) + Sink Colunar `SEF1` (`SefWindowSink`).

use std::collections::BTreeMap;
use std::fs::File;
use std::io::BufWriter;
use std::path::{Path, PathBuf};
use crate::columnar::arrow_batch::{ColumnArray, ColumnType, FieldSpec, RecordBatch, ValidityBitmap};
use crate::error::{Result, StreamError};
use crate::format::{DataType, Field, Schema, SefReader, SefWriter, Value, WriterOptions};
use crate::sink::Sink;
use crate::types::{Offset, Record, WindowResult};

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ColumnarEngineStats { pub batches_processed: u64, pub rows_in: u64, pub rows_after_filter: u64, pub windows_emitted: u64 }

pub struct ColumnarStreamEngine {
    batch_size: usize, window_ms: i64, min_value: Option<i64>, max_value: Option<i64>,
    buffer: Vec<Record<String, i64>>, agg_state: BTreeMap<(String, i64), (i64, i64, Offset)>, stats: ColumnarEngineStats,
}
impl ColumnarStreamEngine {
    pub fn new(batch_size: usize, window_ms: i64) -> Result<Self> {
        if window_ms <= 0 { return Err(StreamError::Config("window_ms > 0".into())); }
        Ok(Self { batch_size: batch_size.max(1), window_ms, min_value: None, max_value: None, buffer: Vec::with_capacity(batch_size.clamp(1, 8192)), agg_state: BTreeMap::new(), stats: Default::default() })
    }
    pub fn with_value_range(mut self, min_v: Option<i64>, max_v: Option<i64>) -> Self { self.min_value = min_v; self.max_value = max_v; self }
    pub fn stats(&self) -> ColumnarEngineStats { self.stats }
    pub fn push(&mut self, record: Record<String, i64>) -> Result<()> { self.buffer.push(record); if self.buffer.len() >= self.batch_size { self.flush_batch()?; } Ok(()) }
    pub fn flush_batch(&mut self) -> Result<()> {
        if self.buffer.is_empty() { return Ok(()); }
        let schema = vec![FieldSpec::new("key", ColumnType::Utf8, false), FieldSpec::new("value", ColumnType::Int64, false), FieldSpec::new("event_time", ColumnType::Int64, false), FieldSpec::new("partition", ColumnType::Int64, false), FieldSpec::new("offset", ColumnType::Int64, false)];
        let keys: Vec<&str> = self.buffer.iter().map(|r| r.key.as_str()).collect();
        let vals: Vec<i64> = self.buffer.iter().map(|r| r.value).collect();
        let times: Vec<i64> = self.buffer.iter().map(|r| r.event_time).collect();
        let parts: Vec<i64> = self.buffer.iter().map(|r| i64::from(r.offset.partition)).collect();
        let offs: Vec<i64> = self.buffer.iter().map(|r| i64::try_from(r.offset.offset).unwrap_or(i64::MAX)).collect();
        let batch = RecordBatch::try_new(schema, vec![ColumnArray::from_utf8(&keys), ColumnArray::from_i64(&vals), ColumnArray::from_i64(&times), ColumnArray::from_i64(&parts), ColumnArray::from_i64(&offs)]).map_err(|e| StreamError::Execution(e.to_string()))?;
        self.stats.batches_processed += 1; self.stats.rows_in += batch.num_rows() as u64;
        let mut mask = ValidityBitmap::new_all_valid(batch.num_rows());
        if let Some(ColumnArray::Int64 { values, .. }) = batch.column_by_name("value") {
            for (idx, &val) in values.iter().enumerate() { mask.set(idx, self.min_value.is_none_or(|lo| val >= lo) && self.max_value.is_none_or(|hi| val <= hi)); }
        }
        let filtered = batch.filter_by_mask(&mask).map_err(|e| StreamError::Execution(e.to_string()))?;
        self.stats.rows_after_filter += filtered.num_rows() as u64;
        if let (Some(kc), Some(ColumnArray::Int64 { values: vs, .. }), Some(ColumnArray::Int64 { values: ts, .. }), Some(ColumnArray::Int64 { values: ps, .. }), Some(ColumnArray::Int64 { values: os, .. })) = (filtered.column_by_name("key"), filtered.column_by_name("value"), filtered.column_by_name("event_time"), filtered.column_by_name("partition"), filtered.column_by_name("offset")) {
            for row in 0..filtered.num_rows() {
                let key = kc.get_value_display(row).unwrap_or_default();
                let ws = ts[row].div_euclid(self.window_ms).saturating_mul(self.window_ms);
                let off = Offset::new(ps[row].max(0) as u32, os[row].max(0) as u64);
                self.agg_state.entry((key, ws)).and_modify(|(s, c, mo)| { *s = s.saturating_add(vs[row]); *c += 1; if off > *mo { *mo = off; } }).or_insert((vs[row], 1, off));
            }
        }
        self.buffer.clear(); Ok(())
    }
    pub fn finish_to_sink<SNK: Sink<String, i64>>(&mut self, sink: &mut SNK) -> Result<Vec<WindowResult<String, i64>>> {
        self.flush_batch()?; let mut out = Vec::new();
        for ((key, ws), (sum, _, max_offset)) in std::mem::take(&mut self.agg_state) {
            let res = WindowResult { key, window_start: ws, window_end: ws + self.window_ms, aggregate: sum, max_offset };
            sink.invoke(&res)?; self.stats.windows_emitted += 1; out.push(res);
        }
        sink.flush()?; Ok(out)
    }
}

pub struct SefWindowSink { path: PathBuf, writer: Option<SefWriter<BufWriter<File>>>, rows_written: u64, name: String }
impl SefWindowSink {
    pub fn schema() -> Result<Schema> {
        Schema::new(vec![Field::new("key", DataType::Utf8, false), Field::new("window_start", DataType::Int64, false), Field::new("window_end", DataType::Int64, false), Field::new("aggregate", DataType::Int64, false), Field::new("source_partition", DataType::Int64, false), Field::new("source_offset", DataType::Int64, false)]).map_err(|e| StreamError::Schema(e.to_string()))
    }
    pub fn create(path: impl AsRef<Path>, row_group_size: usize) -> Result<Self> {
        let path = path.as_ref().to_path_buf();
        if let Some(p) = path.parent() { if !p.as_os_str().is_empty() { std::fs::create_dir_all(p)?; } }
        let writer = SefWriter::new(BufWriter::new(File::create(&path)?), Self::schema()?, WriterOptions { row_group_size: row_group_size.max(1), ..Default::default() }).map_err(|e| StreamError::Codec(e.to_string()))?;
        Ok(Self { name: format!("sef-sink:{}", path.display()), path, writer: Some(writer), rows_written: 0 })
    }
    pub fn read_row_count(path: impl AsRef<Path>) -> Result<u64> { Ok(SefReader::open(File::open(path)?).map_err(|e| StreamError::Codec(e.to_string()))?.meta().total_rows()) }
}
impl Sink<String, i64> for SefWindowSink {
    fn invoke(&mut self, r: &WindowResult<String, i64>) -> Result<()> {
        let Some(w) = self.writer.as_mut() else { return Err(StreamError::InvalidState("SefWindowSink fechado".into())); };
        w.write_row(&[Value::Utf8(r.key.clone()), Value::Int64(r.window_start), Value::Int64(r.window_end), Value::Int64(r.aggregate), Value::Int64(i64::from(r.max_offset.partition)), Value::Int64(i64::try_from(r.max_offset.offset).unwrap_or(i64::MAX))]).map_err(|e| StreamError::Codec(e.to_string()))?;
        self.rows_written += 1; Ok(())
    }
    fn flush(&mut self) -> Result<()> { if let Some(w) = self.writer.take() { let _ = w.finish().map_err(|e| StreamError::Codec(e.to_string()))?; } Ok(()) }
    fn name(&self) -> &str { &self.name }
}
