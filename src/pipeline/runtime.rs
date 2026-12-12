//! Runtime Unificado ([`StreamRuntime`]) + Plano de Controle HTTP TCP ([`ControlPlaneHandle`]).

use std::collections::HashMap;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use std::time::Instant;

use crate::adaptive::skew::SkewMetrics;
use crate::alerting::{AlertEngine, Condition, EngineConfig, MetricEvent, Notification, Rule};
use crate::analytics::anomaly_detector::EwmaDetector;
use crate::connector::dlq_router::{DlqEnvelope, ErrorCategory, MultiTierDlqRouter};
use crate::error::{Result, StreamError};
use crate::incremental::{MaterializedView, ZSet};
use crate::metrics::Metrics;
use crate::offset::OffsetStore;
use crate::operator::{AggregateFn, BackedTumblingWindow, WindowAcc};
use crate::pipeline::extensions::{build_authenticated_control_router, PiiMaskingInterceptor, RecordInterceptor, UdfFilterInterceptor};
use crate::pipeline::platform::{MvccStateBackend, StatsSummary, StreamingStatsMonitor};
use crate::queryable::{MemoryView, StateRegistry};
use crate::resilience::rate_limiter::TokenBucketLimiter;
use crate::rest::metrics::HttpMetrics;
use crate::rest::server::{Server, ServerConfig, ShutdownFlag};
use crate::security::audit_ledger::AuditLedger;
use crate::security::data_quality::DataQualityFirewall;
use crate::sink::Sink;
use crate::source::Source;
use crate::state::{open_disk_lsm_state_backend, open_file_state_backend, ChangelogStateBackend, KeyedState, OwnedStateBackend};
use crate::telemetry::exporter::LatencyHistogram;
use crate::telemetry::slo_monitor::SloBurnRateMonitor;
use crate::types::{Offset, StreamElement, WindowResult};
use crate::udf::Limits as UdfLimits;

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub enum StateBackendMode { #[default] Memory, Wal(PathBuf), DiskLsm(PathBuf), ChangelogLsm(PathBuf), Mvcc }

#[derive(Debug, Clone)]
pub struct RuntimeConfig {
    pub window_ms: i64, pub agg: AggregateFn, pub allowed_lateness_ms: i64, pub out_of_orderness_ms: i64,
    pub auto_watermark: bool, pub state_backend: StateBackendMode, pub pii_masking: bool,
    pub udf_filter: Option<String>, pub rate_limit_per_sec: Option<f64>, pub anomaly_threshold_sigma: Option<f64>,
    pub alert_fire_above: Option<f64>, pub audit_actor: String, pub audit_resource: String,
}
impl Default for RuntimeConfig {
    fn default() -> Self { Self { window_ms: 1000, agg: AggregateFn::Sum, allowed_lateness_ms: 0, out_of_orderness_ms: 0, auto_watermark: true, state_backend: StateBackendMode::Memory, pii_masking: false, udf_filter: None, rate_limit_per_sec: None, anomaly_threshold_sigma: None, alert_fire_above: None, audit_actor: "stream-runtime".into(), audit_resource: "default".into() } }
}

#[derive(Debug, Clone)]
pub struct RuntimeReport {
    pub records_in: u64, pub records_pii_redacted: u64, pub records_dq_quarantined: u64, pub records_udf_filtered: u64,
    pub records_rate_throttled: u64, pub windows_emitted: u64, pub anomalies_detected: u64, pub alerts_fired: usize,
    pub dlq_archived: usize, pub audit_entries: usize, pub audit_chain_valid: bool, pub audit_merkle_root: String,
    pub incremental_view_keys: usize, pub key_skew_ratio: Option<f64>, pub agg_p50: f64, pub agg_p95: f64, pub agg_p99: f64,
    pub latency_p50_us: u64, pub latency_p99_us: u64, pub slo_healthy: bool,
}

pub struct ControlPlaneHandle { addr: SocketAddr, shutdown: ShutdownFlag, thread: Option<JoinHandle<()>>, pub metrics: Arc<Metrics>, pub registry: Arc<StateRegistry>, pub audit: Arc<Mutex<AuditLedger>>, pub slo: Arc<Mutex<SloBurnRateMonitor>> }
impl ControlPlaneHandle {
    pub fn start(bind_addr: SocketAddr, bearer_token: impl Into<String>, metrics: Arc<Metrics>, registry: Arc<StateRegistry>, audit: Arc<Mutex<AuditLedger>>, slo: Arc<Mutex<SloBurnRateMonitor>>) -> Result<Self> {
        let router = build_authenticated_control_router(bearer_token, Arc::clone(&metrics), Arc::clone(&registry))?;
        let server = Server::bind(ServerConfig::with_addr(bind_addr), router, Arc::new(HttpMetrics::default())).map_err(|e| StreamError::Execution(e.to_string()))?;
        let addr = server.local_addr().map_err(|e| StreamError::Execution(e.to_string()))?;
        let shutdown = server.shutdown_flag();
        let thread = std::thread::spawn(move || { let _ = server.serve(); });
        Ok(Self { addr, shutdown, thread: Some(thread), metrics, registry, audit, slo })
    }
    pub fn local_addr(&self) -> SocketAddr { self.addr }
    pub fn shutdown(mut self) { self.shutdown.request(); if let Some(t) = self.thread.take() { let _ = t.join(); } }
}
impl Drop for ControlPlaneHandle { fn drop(&mut self) { self.shutdown.request(); if let Some(t) = self.thread.take() { let _ = t.join(); } } }

pub struct StreamRuntime {
    pub config: RuntimeConfig, pub offsets: OffsetStore, pub metrics: Arc<Metrics>, pub registry: Arc<StateRegistry>,
    pub audit: Arc<Mutex<AuditLedger>>, pub slo: Arc<Mutex<SloBurnRateMonitor>>,
    pub firewall: Option<DataQualityFirewall>, pub dlq: MultiTierDlqRouter,
    pub materialized_view: MaterializedView<String>, pub notifications: Vec<Notification>,
}
impl StreamRuntime {
    pub fn new(config: RuntimeConfig, offsets: OffsetStore) -> Self {
        Self { config, offsets, metrics: Arc::new(Metrics::new()), registry: Arc::new(StateRegistry::with_max_views(32)), audit: Arc::new(Mutex::new(AuditLedger::new())), slo: Arc::new(Mutex::new(SloBurnRateMonitor::new("stream_ingest_availability", 0.999, 3_600_000))), firewall: None, dlq: MultiTierDlqRouter::new(), materialized_view: MaterializedView::new(1_000_000), notifications: Vec::new() }
    }
    pub fn with_data_quality(mut self, firewall: DataQualityFirewall) -> Self { self.firewall = Some(firewall); self }
    pub fn start_control_plane(&self, bind: SocketAddr, token: impl Into<String>) -> Result<ControlPlaneHandle> {
        ControlPlaneHandle::start(bind, token, Arc::clone(&self.metrics), Arc::clone(&self.registry), Arc::clone(&self.audit), Arc::clone(&self.slo))
    }
    pub fn execute<S: Source<String, String>, SNK: Sink<String, i64>>(&mut self, source: &mut S, sink: &mut SNK) -> Result<RuntimeReport> {
        if self.config.window_ms <= 0 { return Err(StreamError::Pipeline("window_ms > 0".into())); }
        match self.config.state_backend.clone() {
            StateBackendMode::Memory => self.run_be(source, sink, KeyedState::<(String, i64), WindowAcc>::new()),
            StateBackendMode::Wal(path) => self.run_be(source, sink, open_file_state_backend::<(String, i64), WindowAcc, _>(path)?),
            StateBackendMode::DiskLsm(dir) => self.run_be(source, sink, open_disk_lsm_state_backend::<(String, i64), WindowAcc, _>(dir)?),
            StateBackendMode::ChangelogLsm(dir) => self.run_be(source, sink, ChangelogStateBackend::<(String, i64), WindowAcc>::open(dir, 128)?),
            StateBackendMode::Mvcc => self.run_be(source, sink, MvccStateBackend::<(String, i64), WindowAcc>::new()?),
        }
    }
    fn run_be<S: Source<String, String>, SNK: Sink<String, i64>, B: OwnedStateBackend<(String, i64), WindowAcc>>(&mut self, source: &mut S, sink: &mut SNK, backend: B) -> Result<RuntimeReport> {
        let mut window = BackedTumblingWindow::new(self.config.window_ms, self.config.agg, backend).with_lateness(self.config.allowed_lateness_ms, self.config.out_of_orderness_ms);
        let mut pii = self.config.pii_masking.then(PiiMaskingInterceptor::new);
        let mut udf = match &self.config.udf_filter { Some(expr) => Some(UdfFilterInterceptor::compile(expr, UdfLimits::default())?), None => None };
        let mut limiter = self.config.rate_limit_per_sec.map(|r| TokenBucketLimiter::new(r, r.max(1.0), 0));
        let mut anomaly = self.config.anomaly_threshold_sigma.map(|s| EwmaDetector::new(0.25, s).with_min_samples(3));
        let mut stats_mon = StreamingStatsMonitor::new()?;
        let mut latency_hist = LatencyHistogram::new();
        let mut alert_engine = match self.config.alert_fire_above {
            Some(threshold) => {
                let mut eng = AlertEngine::new(EngineConfig::default()).map_err(|e| StreamError::Config(e.to_string()))?;
                eng.add_rule(Rule::new("window_threshold", Condition::Threshold { metric: "window_aggregate".into(), fire_above: threshold, resolve_below: threshold * 0.8 })).map_err(|e| StreamError::Config(e.to_string()))?;
                Some(eng)
            }
            None => None,
        };
        let (mut r_in, mut dq_q, mut r_th, mut w_em, mut an_d, mut vv) = (0u64, 0u64, 0u64, 0u64, 0u64, 0u64);
        let (mut key_counts, mut latest, mut pending_offsets) = (HashMap::<String, u64>::new(), HashMap::<String, String>::new(), Vec::<Offset>::new());
        let mut late_seen = (0u64, 0u64);

        let mut on_emit = |emitted: Vec<WindowResult<String, i64>>, sink: &mut SNK, metrics: &Arc<Metrics>, registry: &Arc<StateRegistry>, audit: &Arc<Mutex<AuditLedger>>, mv: &mut MaterializedView<String>, anom: &mut Option<EwmaDetector>, alerts: &mut Option<AlertEngine>, sm: &mut StreamingStatsMonitor, notes: &mut Vec<Notification>, latest: &mut HashMap<String, String>, w_em: &mut u64, an_d: &mut u64, vv: &mut u64, actor: &str, res_name: &str| -> Result<()> {
            if emitted.is_empty() { return Ok(()); }
            let mut delta = ZSet::new();
            for r in &emitted {
                sink.invoke(r)?; *w_em += 1; metrics.inc_windows_closed(1); metrics.inc_sink_writes(1);
                let _ = sm.observe(r.aggregate as f64); latest.insert(r.key.clone(), r.aggregate.to_string()); let _ = delta.insert(r.key.clone(), r.aggregate);
                if let Some(det) = anom.as_mut() { if det.observe(r.aggregate as f64).is_anomaly { *an_d += 1; } }
                if let Some(eng) = alerts.as_mut() { if let Ok(fired) = eng.observe(&MetricEvent::new(&r.key, "window_aggregate", r.aggregate as f64, r.window_end.max(0) as u64)) { notes.extend(fired); } }
                if let Ok(mut guard) = audit.lock() { guard.append(actor, "WINDOW_EMIT", res_name, format!("key={} agg={}", r.key, r.aggregate), r.window_end.max(0) as u64); }
            }
            let _ = mv.apply(&delta); *vv += 1;
            if let Ok(view) = MemoryView::from_snapshot(*vv, latest.iter().map(|(k, v)| (k.clone(), v.clone()))) { let _ = registry.publish("default", Arc::new(view)); }
            Ok(())
        };

        while let Some(el) = source.next_element()? {
            match el {
                StreamElement::Record(mut rec) => {
                    let t_rec = Instant::now(); r_in += 1; self.metrics.inc_records_in(1); pending_offsets.push(rec.offset);
                    let ts_u64 = rec.event_time.max(0) as u64;
                    if let Some(lim) = limiter.as_mut() { if !lim.try_acquire(1.0, rec.event_time) { r_th += 1; self.metrics.inc_records_filtered(1); if let Ok(mut s) = self.slo.lock() { s.record_event(ts_u64, false); } continue; } }
                    if let Some(p) = pii.as_mut() { match p.on_record(rec)? { Some(r) => rec = r, None => continue } }
                    if let Some(fw) = self.firewall.as_mut() {
                        let fields = HashMap::from([("key".into(), rec.key.clone()), ("value".into(), rec.value.clone())]);
                        let id = format!("{}:{}", rec.offset.partition, rec.offset.offset);
                        if !fw.evaluate(&id, &fields, ts_u64) { dq_q += 1; let _ = self.dlq.route_failure(DlqEnvelope::new(id, format!("{}={}", rec.key, rec.value).into_bytes(), ErrorCategory::SchemaMismatch, "dq", ts_u64), ts_u64); self.metrics.inc_records_filtered(1); if let Ok(mut s) = self.slo.lock() { s.record_event(ts_u64, false); } continue; }
                    }
                    if let Some(u) = udf.as_mut() { match u.on_record(rec)? { Some(r) => rec = r, None => { self.metrics.inc_records_filtered(1); continue; } } }
                    *key_counts.entry(rec.key.clone()).or_insert(0) += 1;
                    let emitted = if self.config.auto_watermark { window.on_record(&rec)? } else { window.on_record_no_auto_wm(&rec)? };
                    { let (d, a) = (window.late_dropped(), window.late_accepted()); self.metrics.inc_late_records_dropped(d.saturating_sub(late_seen.0)); self.metrics.inc_late_records_accepted(a.saturating_sub(late_seen.1)); late_seen = (d, a); }
                    on_emit(emitted, sink, &self.metrics, &self.registry, &self.audit, &mut self.materialized_view, &mut anomaly, &mut alert_engine, &mut stats_mon, &mut self.notifications, &mut latest, &mut w_em, &mut an_d, &mut vv, &self.config.audit_actor, &self.config.audit_resource)?;
                    if let Ok(mut s) = self.slo.lock() { s.record_event(ts_u64, true); }
                    latency_hist.record_us(t_rec.elapsed().as_micros() as u64);
                }
                StreamElement::Watermark(wm) => {
                    let emitted = window.on_watermark(wm)?;
                    on_emit(emitted, sink, &self.metrics, &self.registry, &self.audit, &mut self.materialized_view, &mut anomaly, &mut alert_engine, &mut stats_mon, &mut self.notifications, &mut latest, &mut w_em, &mut an_d, &mut vv, &self.config.audit_actor, &self.config.audit_resource)?;
                }
                StreamElement::CheckpointBarrier(_) => { window.backend_mut().flush_owned()?; sink.flush()?; self.metrics.inc_checkpoints_completed(1); }
            }
        }
        let remaining = window.close_all()?;
        on_emit(remaining, sink, &self.metrics, &self.registry, &self.audit, &mut self.materialized_view, &mut anomaly, &mut alert_engine, &mut stats_mon, &mut self.notifications, &mut latest, &mut w_em, &mut an_d, &mut vv, &self.config.audit_actor, &self.config.audit_resource)?;
        sink.flush()?;
        if !pending_offsets.is_empty() { self.offsets.commit_max(&pending_offsets)?; self.metrics.inc_offset_commits(1); }
        let loads: Vec<u64> = key_counts.values().copied().collect();
        let key_skew_ratio = if loads.len() >= 2 { SkewMetrics::compute(&loads).ok().map(|s| s.max_over_mean) } else { None };
        let (audit_entries, audit_chain_valid, audit_merkle_root) = self.audit.lock().map(|g| (g.len(), g.verify_chain(), format!("{:016x}", g.compute_merkle_root()))).unwrap_or((0, false, String::new()));
        let slo_healthy = self.slo.lock().map(|mut s| s.evaluate(u64::MAX / 2).is_healthy()).unwrap_or(true);
        let ss = stats_mon.summary().unwrap_or(StatsSummary { count: 0, mean: 0.0, variance: 0.0, p50: 0.0, p95: 0.0, p99: 0.0 });
        Ok(RuntimeReport { records_in: r_in, records_pii_redacted: pii.map_or(0, |p| p.redacted_records), records_dq_quarantined: dq_q, records_udf_filtered: udf.map_or(0, |u| u.filtered_out), records_rate_throttled: r_th, windows_emitted: w_em, anomalies_detected: an_d, alerts_fired: self.notifications.len(), dlq_archived: self.dlq.archived_count(), audit_entries, audit_chain_valid, audit_merkle_root, incremental_view_keys: self.materialized_view.len(), key_skew_ratio, agg_p50: ss.p50, agg_p95: ss.p95, agg_p99: ss.p99, latency_p50_us: latency_hist.percentile_us(50.0), latency_p99_us: latency_hist.percentile_us(99.0), slo_healthy })
    }
}
