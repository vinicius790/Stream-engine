//! Cluster multi-nó sobre sockets TCP locais com framing `WireFrame`, SplitEnumerator, TaskManager e JobManager.

use std::collections::HashMap;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread::{self, JoinHandle};
use std::time::Duration;
use serde::{Deserialize, Serialize};
use crate::cluster::job_manager::{ExecutionVertex, JobDescriptor, JobManager};
use crate::cluster::split_enumerator::{SourceSplit, SplitEnumerator};
use crate::cluster::task_manager::TaskManager;
use crate::codec::wire_frame::WireFrame;
use crate::error::{Result, StreamError};
use crate::operator::{AggregateFn, TumblingWindow};
use crate::types::{Record, WindowResult};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum ClusterWireMsg {
    ExecuteSplit { split_id: String, window_ms: i64, records: Vec<Record<String, i64>>, watermark_ms: i64 },
    SplitResult { split_id: String, worker_id: u32, results: Vec<WindowResult<String, i64>> },
    HealthPing, HealthPong { worker_id: u32, splits_processed: u64 }, Shutdown,
}
fn write_wire_frame(stream: &mut TcpStream, seq: u64, msg: &ClusterWireMsg) -> Result<()> {
    let payload = bincode::serialize(msg).map_err(|e| StreamError::Serialization(e.to_string()))?;
    let mut frame = WireFrame::new(seq, 0, payload);
    frame.set_rle_compressed(true);
    let encoded = frame.encode();
    stream.write_all(&(encoded.len() as u32).to_le_bytes())?; stream.write_all(&encoded)?; stream.flush()?; Ok(())
}
fn read_wire_frame(stream: &mut TcpStream) -> Result<ClusterWireMsg> {
    let mut len_buf = [0u8; 4]; stream.read_exact(&mut len_buf)?;
    let len = u32::from_le_bytes(len_buf) as usize;
    if len == 0 || len > 32 * 1024 * 1024 { return Err(StreamError::Codec(format!("frame inválido: {len}"))); }
    let mut buf = vec![0u8; len]; stream.read_exact(&mut buf)?;
    let frame = WireFrame::decode(&buf)?;
    bincode::deserialize(&frame.payload).map_err(|e| StreamError::Serialization(e.to_string()))
}

pub struct LiveWorkerNode { pub worker_id: u32, pub addr: SocketAddr, alive: Arc<AtomicBool>, handle: Option<JoinHandle<()>> }
impl LiveWorkerNode {
    pub fn spawn(worker_id: u32) -> Result<Self> {
        let listener = TcpListener::bind("127.0.0.1:0")?; let addr = listener.local_addr()?; listener.set_nonblocking(true)?;
        let alive = Arc::new(AtomicBool::new(true)); let alive_flag = Arc::clone(&alive);
        let handle = thread::spawn(move || {
            let (mut sp, mut seq) = (0u64, 0u64);
            while alive_flag.load(Ordering::Relaxed) {
                match listener.accept() {
                    Ok((mut stream, _)) => {
                        let _ = stream.set_nonblocking(false); let _ = stream.set_read_timeout(Some(Duration::from_secs(3))); let _ = stream.set_write_timeout(Some(Duration::from_secs(3)));
                        if let Ok(msg) = read_wire_frame(&mut stream) {
                            seq += 1;
                            match msg {
                                ClusterWireMsg::ExecuteSplit { split_id, window_ms, records, watermark_ms } => {
                                    let mut win = TumblingWindow::new(window_ms, AggregateFn::Sum); let mut emitted = Vec::new();
                                    for rec in &records { emitted.extend(win.on_record_no_auto_wm(rec)); }
                                    emitted.extend(win.on_watermark(watermark_ms)); emitted.extend(win.close_all()); sp += 1;
                                    let _ = write_wire_frame(&mut stream, seq, &ClusterWireMsg::SplitResult { split_id, worker_id, results: emitted });
                                }
                                ClusterWireMsg::HealthPing => { let _ = write_wire_frame(&mut stream, seq, &ClusterWireMsg::HealthPong { worker_id, splits_processed: sp }); }
                                ClusterWireMsg::Shutdown => { alive_flag.store(false, Ordering::Relaxed); break; }
                                _ => {}
                            }
                        }
                    }
                    Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => thread::sleep(Duration::from_millis(5)),
                    Err(_) => break,
                }
            }
        });
        Ok(Self { worker_id, addr, alive, handle: Some(handle) })
    }
    pub fn kill(&mut self) { self.alive.store(false, Ordering::Relaxed); if let Some(h) = self.handle.take() { let _ = h.join(); } }
}
impl Drop for LiveWorkerNode { fn drop(&mut self) { self.kill(); } }

#[derive(Debug, Clone)]
pub struct LiveClusterReport { pub workers_started: usize, pub workers_healthy: usize, pub splits_dispatched: usize, pub splits_failed_over: usize, pub wire_frames_exchanged: u64, pub task_managers_active: usize, pub results: Vec<WindowResult<String, i64>> }
pub struct LiveCluster { workers: Vec<LiveWorkerNode> }
impl LiveCluster {
    pub fn start(num_workers: usize) -> Result<Self> { Ok(Self { workers: (0..num_workers.max(1)).map(|id| LiveWorkerNode::spawn(id as u32)).collect::<Result<Vec<_>>>()? }) }
    pub fn kill_worker(&mut self, index: usize) { if let Some(w) = self.workers.get_mut(index) { w.kill(); } }
    pub fn healthy_workers(&self) -> Vec<usize> {
        self.workers.iter().enumerate().filter_map(|(idx, worker)| {
            let mut stream = TcpStream::connect_timeout(&worker.addr, Duration::from_millis(200)).ok()?;
            let _ = stream.set_read_timeout(Some(Duration::from_millis(300)));
            write_wire_frame(&mut stream, 1, &ClusterWireMsg::HealthPing).ok()?;
            matches!(read_wire_frame(&mut stream), Ok(ClusterWireMsg::HealthPong { .. })).then_some(idx)
        }).collect()
    }
    pub fn execute_job(&self, records: Vec<Record<String, i64>>, window_ms: i64, watermark_ms: i64, num_splits: usize) -> Result<LiveClusterReport> {
        let splits_n = num_splits.max(1);
        let mut buckets: Vec<Vec<Record<String, i64>>> = vec![Vec::new(); splits_n];
        for rec in records {
            let mut hash = 0xcbf2_9ce4_8422_2325u64;
            for b in rec.key.as_bytes() { hash = (hash ^ u64::from(*b)).wrapping_mul(0x0000_0100_0000_01b3); }
            buckets[(hash as usize) % splits_n].push(rec);
        }
        let mut job_mgr = JobManager::new();
        let mut task_managers: Vec<TaskManager> = self.workers.iter().map(|w| {
            let mut tm = TaskManager::new(format!("tm-{}", w.worker_id), 4, 64 * 1024 * 1024);
            let _ = tm.allocate_slot(0, "live-tcp-job", "window-op"); let _ = tm.activate_slot(0); tm
        }).collect();
        job_mgr.set_available_workers(self.workers.iter().map(|w| w.worker_id).collect());
        job_mgr.submit_job(JobDescriptor::new("live-tcp-job", vec![ExecutionVertex::new("window-op", self.workers.len() as u32)])).map_err(StreamError::Execution)?;
        job_mgr.schedule_job("live-tcp-job").map_err(StreamError::Execution)?;

        let mut enumerator = SplitEnumerator::new();
        let mut split_payloads: HashMap<String, Vec<Record<String, i64>>> = HashMap::new();
        let mut initial_splits = Vec::new();
        for (idx, bucket) in buckets.into_iter().enumerate() {
            if bucket.is_empty() { continue; }
            let split_id = format!("split-{idx:04}");
            initial_splits.push(SourceSplit::new(&split_id, idx as u32, 0, bucket.len() as u64));
            split_payloads.insert(split_id, bucket);
        }
        let dispatched_count = initial_splits.len();
        enumerator.add_splits(initial_splits);
        for worker in &self.workers { enumerator.register_reader(&format!("worker-{}", worker.worker_id)); }

        let (mut merged, mut failed_over, mut wire_frames, mut seq, mut rr_cursor, num_workers) = (HashMap::<(String, i64, i64), WindowResult<String, i64>>::new(), 0, 0, 0, 0, self.workers.len());
        while enumerator.pending_count() > 0 {
            let worker_idx = rr_cursor % num_workers; rr_cursor += 1;
            let reader_id = format!("worker-{}", self.workers[worker_idx].worker_id);
            let Some(split) = enumerator.request_split(&reader_id) else { break; };
            let split_id = split.split_id.clone();
            let bucket = split_payloads.get(&split_id).cloned().unwrap_or_default();
            let addr = self.workers[worker_idx].addr;
            let mut succeeded = false;
            if let Ok(mut stream) = TcpStream::connect_timeout(&addr, Duration::from_millis(200)) {
                let _ = stream.set_read_timeout(Some(Duration::from_secs(3))); let _ = stream.set_write_timeout(Some(Duration::from_secs(3)));
                seq += 1;
                if write_wire_frame(&mut stream, seq, &ClusterWireMsg::ExecuteSplit { split_id: split_id.clone(), window_ms, records: bucket, watermark_ms }).is_ok() {
                    wire_frames += 1;
                    if let Ok(ClusterWireMsg::SplitResult { results, .. }) = read_wire_frame(&mut stream) {
                        wire_frames += 1; enumerator.mark_split_finished(&reader_id, &split_id);
                        for w in results { merged.entry((w.key.clone(), w.window_start, w.window_end)).and_modify(|e| { e.aggregate = e.aggregate.saturating_add(w.aggregate); if w.max_offset > e.max_offset { e.max_offset = w.max_offset; } }).or_insert(w); }
                        succeeded = true;
                    }
                }
            }
            if !succeeded {
                enumerator.handle_reader_failure(&reader_id); failed_over += 1;
                if failed_over > num_workers * dispatched_count.max(1) { return Err(StreamError::Execution("sem worker TCP para failover".into())); }
            }
        }
        for tm in &mut task_managers { let _ = tm.free_job_slots("live-tcp-job"); }
        let _ = job_mgr.record_checkpoint("live-tcp-job", 1); let _ = job_mgr.mark_vertex_finished("live-tcp-job", "window-op");
        let mut results: Vec<_> = merged.into_values().collect();
        results.sort_by(|a, b| a.window_start.cmp(&b.window_start).then_with(|| a.key.cmp(&b.key)));
        Ok(LiveClusterReport { workers_started: num_workers, workers_healthy: self.healthy_workers().len(), splits_dispatched: dispatched_count, splits_failed_over: failed_over, wire_frames_exchanged: wire_frames, task_managers_active: task_managers.len(), results })
    }
    pub fn shutdown(mut self) { for w in &mut self.workers { w.kill(); } }
}
