//! Motor de Dataflow Paralelo Multi-Thread Particionado por Key-Groups ([`DataflowEngine`]).

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::mpsc::sync_channel;
use std::thread;
use crate::adaptive::skew::SkewMetrics;
use crate::error::{Result, StreamError};
use crate::operator::{AggregateFn, BackedSessionWindow, BackedSlidingWindow, BackedTumblingWindow, WindowAcc};
use crate::pipeline::builder::WindowKind;
use crate::runtime::key_group::KeyGroupAssigner;
use crate::state::{open_disk_lsm_state_backend, open_file_state_backend, KeyedState, SavepointV2};
use crate::types::{Record, StreamElement, WindowResult};

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub enum WorkerStateMode { #[default] Memory, WalDir(PathBuf), DiskLsmDir(PathBuf) }

#[derive(Debug, Clone)]
pub struct DataflowConfig {
    pub parallelism: u32, pub max_parallelism: u32, pub channel_capacity: usize,
    pub window: WindowKind, pub window_ms: i64, pub agg: AggregateFn,
    pub allowed_lateness_ms: i64, pub out_of_orderness_ms: i64, pub auto_watermark: bool, pub state_mode: WorkerStateMode,
}
impl Default for DataflowConfig {
    fn default() -> Self { Self { parallelism: 4, max_parallelism: 128, channel_capacity: 256, window: WindowKind::Tumbling, window_ms: 1000, agg: AggregateFn::Sum, allowed_lateness_ms: 0, out_of_orderness_ms: 0, auto_watermark: false, state_mode: WorkerStateMode::Memory } }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct WorkerMetrics { pub subtask_id: u32, pub records_processed: u64, pub watermarks_processed: u64, pub barriers_processed: u64, pub windows_emitted: u64, pub open_windows_at_end: usize }

#[derive(Debug, Clone)]
pub struct DataflowReport { pub results: Vec<WindowResult<String, i64>>, pub workers: Vec<WorkerMetrics>, pub total_records: u64, pub total_windows: u64, pub skew_max_over_mean: f64, pub skew_gini: f64, pub savepoint: Option<SavepointV2> }

enum WorkerMsg { Record(Record<String, i64>), Watermark(i64), Barrier(u64), Finish { close_windows: bool } }
type WorkerOutput = (WorkerMetrics, Vec<WindowResult<String, i64>>, Vec<(Vec<u8>, Vec<u8>)>);

pub struct DataflowEngine { config: DataflowConfig }
impl DataflowEngine {
    pub fn new(config: DataflowConfig) -> Result<Self> {
        if config.parallelism == 0 || config.parallelism > config.max_parallelism { return Err(StreamError::Config("parallelism inválido".into())); }
        if config.window_ms <= 0 && !matches!(config.window, WindowKind::Session { .. }) { return Err(StreamError::Config("window_ms > 0".into())); }
        Ok(Self { config })
    }
    pub fn execute(&self, elements: Vec<StreamElement<String, i64>>, restore_from: Option<&SavepointV2>, capture_sp_id: Option<u64>) -> Result<DataflowReport> {
        let p = self.config.parallelism;
        let max_p = restore_from.map_or(self.config.max_parallelism, |s| s.max_parallelism);
        let assigner = KeyGroupAssigner::new(max_p, p)?;
        let mut seeds: Vec<Vec<(String, i64, WindowAcc)>> = vec![Vec::new(); p as usize];
        let init_wm = restore_from.and_then(|s| s.watermark);
        if let Some(sp) = restore_from {
            for (st, (_, pairs)) in sp.rescale_operator("dataflow_tumbling", p)?.into_iter().enumerate() {
                for (kb, vb) in pairs {
                    let (k, ws): (String, i64) = bincode::deserialize(&kb).map_err(|e| StreamError::Serialization(e.to_string()))?;
                    let a: WindowAcc = bincode::deserialize(&vb).map_err(|e| StreamError::Serialization(e.to_string()))?;
                    seeds[st].push((k, ws, a));
                }
            }
        }
        let (mut txs, mut handles) = (Vec::with_capacity(p as usize), Vec::with_capacity(p as usize));
        for id in 0..p {
            let (tx, rx) = sync_channel(self.config.channel_capacity.max(1));
            txs.push(tx);
            let cfg = self.config.clone(); let seed = std::mem::take(&mut seeds[id as usize]);
            handles.push(thread::spawn(move || run_worker(id, cfg, rx, seed, init_wm)));
        }
        let mut offs: HashMap<u32, u64> = restore_from.map(|s| s.committed_offsets.clone()).unwrap_or_default();
        let mut last_wm = init_wm;
        for el in elements {
            match el {
                StreamElement::Record(r) => {
                    offs.entry(r.offset.partition).and_modify(|o| *o = (*o).max(r.offset.offset)).or_insert(r.offset.offset);
                    let (_, st) = assigner.route_key(r.key.as_bytes());
                    txs[st as usize].send(WorkerMsg::Record(r)).map_err(|_| StreamError::Execution("worker encerrado".into()))?;
                }
                StreamElement::Watermark(w) => { last_wm = Some(last_wm.map_or(w, |pr| pr.max(w))); for tx in &txs { tx.send(WorkerMsg::Watermark(w)).map_err(|_| StreamError::Execution("worker encerrado".into()))?; } }
                StreamElement::CheckpointBarrier(id) => { for tx in &txs { tx.send(WorkerMsg::Barrier(id)).map_err(|_| StreamError::Execution("worker encerrado".into()))?; } }
            }
        }
        let close_windows = capture_sp_id.is_none();
        for tx in txs { let _ = tx.send(WorkerMsg::Finish { close_windows }); }
        let (mut results, mut workers, mut exported, mut total_records) = (Vec::new(), Vec::new(), Vec::new(), 0u64);
        for h in handles {
            let (m, r, exp) = h.join().map_err(|_| StreamError::Execution("panic em worker".into()))??;
            total_records += m.records_processed; workers.push(m); results.extend(r); exported.extend(exp);
        }
        results.sort_by(|a, b| a.window_start.cmp(&b.window_start).then_with(|| a.window_end.cmp(&b.window_end)).then_with(|| a.key.cmp(&b.key)));
        let loads: Vec<u64> = workers.iter().map(|w| w.records_processed).collect();
        let (skew_max_over_mean, skew_gini) = SkewMetrics::compute(&loads).map(|s| (s.max_over_mean, s.gini)).unwrap_or((1.0, 0.0));
        let savepoint = if let Some(id) = capture_sp_id {
            let mut sp = SavepointV2::new(id, last_wm.unwrap_or(0), max_p, p, last_wm, offs);
            sp.insert_operator_entries("dataflow_tumbling", exported)?; Some(sp)
        } else { None };
        let total_windows = results.len() as u64;
        Ok(DataflowReport { results, workers, total_records, total_windows, skew_max_over_mean, skew_gini, savepoint })
    }
}

fn run_worker(id: u32, cfg: DataflowConfig, rx: std::sync::mpsc::Receiver<WorkerMsg>, seed: Vec<(String, i64, WindowAcc)>, wm: Option<i64>) -> Result<WorkerOutput> {
    match cfg.window {
        WindowKind::Tumbling => match &cfg.state_mode {
            WorkerStateMode::Memory => run_tumbling(id, cfg, rx, KeyedState::new(), seed, wm),
            WorkerStateMode::WalDir(d) => { std::fs::create_dir_all(d)?; run_tumbling(id, cfg, rx, open_file_state_backend(d.join(format!("subtask-{id}.wal")))?, seed, wm) }
            WorkerStateMode::DiskLsmDir(d) => run_tumbling(id, cfg, rx, open_disk_lsm_state_backend(d.join(format!("subtask-{id}")))?, seed, wm),
        },
        WindowKind::Sliding { slide_ms } => {
            let mut w = BackedSlidingWindow::new(cfg.window_ms, slide_ms, cfg.agg, KeyedState::new()).with_lateness(cfg.allowed_lateness_ms, cfg.out_of_orderness_ms);
            if let Some(t) = wm { let _ = w.on_watermark(t)?; }
            let (mut m, mut out) = (WorkerMetrics { subtask_id: id, ..Default::default() }, Vec::new());
            while let Ok(msg) = rx.recv() {
                match msg {
                    WorkerMsg::Record(r) => { m.records_processed += 1; let f = if cfg.auto_watermark { w.on_record(&r)? } else { w.on_record_no_auto_wm(&r)? }; m.windows_emitted += f.len() as u64; out.extend(f); }
                    WorkerMsg::Watermark(t) => { m.watermarks_processed += 1; let f = w.on_watermark(t)?; m.windows_emitted += f.len() as u64; out.extend(f); }
                    WorkerMsg::Barrier(_) => m.barriers_processed += 1,
                    WorkerMsg::Finish { close_windows } => { if close_windows { let f = w.close_all()?; m.windows_emitted += f.len() as u64; out.extend(f); } m.open_windows_at_end = w.open_windows(); break; }
                }
            }
            Ok((m, out, Vec::new()))
        }
        WindowKind::Session { gap_ms } => {
            let mut w = BackedSessionWindow::new(gap_ms, cfg.agg, KeyedState::new()).with_lateness(cfg.allowed_lateness_ms, cfg.out_of_orderness_ms);
            if let Some(t) = wm { let _ = w.on_watermark(t)?; }
            let (mut m, mut out) = (WorkerMetrics { subtask_id: id, ..Default::default() }, Vec::new());
            while let Ok(msg) = rx.recv() {
                match msg {
                    WorkerMsg::Record(r) => { m.records_processed += 1; let f = if cfg.auto_watermark { w.on_record(&r)? } else { w.on_record_no_auto_wm(&r)? }; m.windows_emitted += f.len() as u64; out.extend(f); }
                    WorkerMsg::Watermark(t) => { m.watermarks_processed += 1; let f = w.on_watermark(t)?; m.windows_emitted += f.len() as u64; out.extend(f); }
                    WorkerMsg::Barrier(_) => m.barriers_processed += 1,
                    WorkerMsg::Finish { close_windows } => { if close_windows { let f = w.close_all()?; m.windows_emitted += f.len() as u64; out.extend(f); } m.open_windows_at_end = w.active_keys(); break; }
                }
            }
            Ok((m, out, Vec::new()))
        }
    }
}

fn run_tumbling<B: crate::state::OwnedStateBackend<(String, i64), WindowAcc>>(id: u32, cfg: DataflowConfig, rx: std::sync::mpsc::Receiver<WorkerMsg>, backend: B, seed: Vec<(String, i64, WindowAcc)>, wm: Option<i64>) -> Result<WorkerOutput> {
    let mut w = BackedTumblingWindow::new(cfg.window_ms, cfg.agg, backend).with_lateness(cfg.allowed_lateness_ms, cfg.out_of_orderness_ms);
    if !seed.is_empty() { let _ = w.import_entries(seed)?; }
    if let Some(t) = wm { let _ = w.on_watermark(t)?; }
    let (mut m, mut out, mut exp) = (WorkerMetrics { subtask_id: id, ..Default::default() }, Vec::new(), Vec::new());
    while let Ok(msg) = rx.recv() {
        match msg {
            WorkerMsg::Record(r) => { m.records_processed += 1; let f = if cfg.auto_watermark { w.on_record(&r)? } else { w.on_record_no_auto_wm(&r)? }; m.windows_emitted += f.len() as u64; out.extend(f); }
            WorkerMsg::Watermark(t) => { m.watermarks_processed += 1; let f = w.on_watermark(t)?; m.windows_emitted += f.len() as u64; out.extend(f); }
            WorkerMsg::Barrier(_) => { m.barriers_processed += 1; w.backend_mut().flush_owned()?; }
            WorkerMsg::Finish { close_windows } => {
                if close_windows { let f = w.close_all()?; m.windows_emitted += f.len() as u64; out.extend(f); }
                else {
                    for (k, ws, a) in w.export_entries()? {
                        exp.push((bincode::serialize(&(k, ws)).map_err(|e| StreamError::Serialization(e.to_string()))?, bincode::serialize(&a).map_err(|e| StreamError::Serialization(e.to_string()))?));
                    }
                    w.backend_mut().flush_owned()?;
                }
                m.open_windows_at_end = w.open_windows(); break;
            }
        }
    }
    Ok((m, out, exp))
}
