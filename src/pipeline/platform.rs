//! Pontes de Domínio para Operadores e Backends de Estado (`MVCC`, `Geo`, `Vector`, `CRDT`, `Router`, `Stats`, `Text`, `TimeSeries`, `Debezium`).

use std::collections::BTreeMap;
use std::fmt::Debug;
use std::hash::Hash;
use std::marker::PhantomData;
use serde::de::DeserializeOwned;
use serde::Serialize;

use crate::connector::cdc_debezium::{CdcEnvelope, ChangelogRecord as CdcChangelog, DebeziumCdcProcessor};
use crate::crdt::{Crdt, PNCounter};
use crate::error::{Result, StreamError};
use crate::geo::{GeoEvent, Geofence, Point, Polygon};
use crate::mvcc::{GcStats, MvccConfig, SharedStore};
use crate::router::{Delivery, QueueConfig, Router as PubSubRouter, RouterConfig, SubscribeOptions};
use crate::sink::Sink;
use crate::state::OwnedStateBackend;
use crate::stats::{Moments, P2Quantile};
use crate::text::{Tokenizer, TokenizerConfig, TrendingConfig, TrendingTerm, TrendingTerms};
use crate::timeseries::{Change, Cusum};
use crate::types::{Offset, Record, WindowResult};
use crate::vector::{Hnsw, HnswConfig, Neighbor, VectorIndex};

pub struct MvccStateBackend<K, V> { store: SharedStore, _types: PhantomData<fn() -> (K, V)> }
impl<K, V> MvccStateBackend<K, V> {
    pub fn new() -> Result<Self> { Ok(Self { store: SharedStore::new(MvccConfig::default()).map_err(|e| StreamError::State(e.to_string()))?, _types: PhantomData }) }
    pub fn gc(&self) -> Result<GcStats> { self.store.gc().map_err(|e| StreamError::State(e.to_string())) }
}
impl<K: Eq + Hash + Clone + Serialize + DeserializeOwned + Debug, V: Clone + Serialize + DeserializeOwned + Debug> OwnedStateBackend<K, V> for MvccStateBackend<K, V> {
    fn get_owned(&mut self, key: &K) -> Result<Option<V>> {
        let kb = bincode::serialize(key).map_err(|e| StreamError::Serialization(e.to_string()))?;
        match self.store.get_committed(&kb).map_err(|e| StreamError::State(e.to_string()))? {
            Some(bytes) => Ok(Some(bincode::deserialize(&bytes).map_err(|e| StreamError::Serialization(e.to_string()))?)),
            None => Ok(None),
        }
    }
    fn put_owned(&mut self, key: K, value: V) -> Result<Option<V>> {
        let prev = self.get_owned(&key)?;
        let (kb, vb) = (bincode::serialize(&key).map_err(|e| StreamError::Serialization(e.to_string()))?, bincode::serialize(&value).map_err(|e| StreamError::Serialization(e.to_string()))?);
        let mut txn = self.store.begin().map_err(|e| StreamError::State(e.to_string()))?;
        txn.put(&kb, &vb).map_err(|e| StreamError::State(e.to_string()))?;
        let _ = txn.commit().map_err(|e| StreamError::State(e.to_string()))?;
        Ok(prev)
    }
    fn remove_owned(&mut self, key: &K) -> Result<Option<V>> {
        let prev = self.get_owned(key)?;
        if prev.is_none() { return Ok(None); }
        let kb = bincode::serialize(key).map_err(|e| StreamError::Serialization(e.to_string()))?;
        let mut txn = self.store.begin().map_err(|e| StreamError::State(e.to_string()))?;
        txn.delete(&kb).map_err(|e| StreamError::State(e.to_string()))?;
        let _ = txn.commit().map_err(|e| StreamError::State(e.to_string()))?;
        Ok(prev)
    }
    fn clear_owned(&mut self) -> Result<()> { self.store = SharedStore::new(MvccConfig::default()).map_err(|e| StreamError::State(e.to_string()))?; Ok(()) }
    fn flush_owned(&mut self) -> Result<()> { let _ = self.gc()?; Ok(()) }
}

pub struct GeofenceStreamProcessor { geofence: Geofence, events_emitted: u64 }
impl GeofenceStreamProcessor {
    pub fn new(max_zones: usize, max_entities: usize) -> Self { Self { geofence: Geofence::new(max_zones, max_entities), events_emitted: 0 } }
    pub fn add_zone(&mut self, id: impl Into<String>, polygon: Polygon) -> Result<()> { self.geofence.add_zone(id, polygon).map_err(|e| StreamError::Config(e.to_string())) }
    pub fn observe(&mut self, entity: &str, lat: f64, lon: f64) -> Result<Vec<GeoEvent>> {
        let evs = self.geofence.update(entity, Point::new(lat, lon).map_err(|e| StreamError::Schema(e.to_string()))?).map_err(|e| StreamError::Execution(e.to_string()))?;
        self.events_emitted += evs.len() as u64; Ok(evs)
    }
}

pub struct VectorKnnEnricher { index: Hnsw, queries_served: u64 }
impl VectorKnnEnricher {
    pub fn new(dim: usize) -> Result<Self> { Ok(Self { index: Hnsw::new(HnswConfig { dim, ..Default::default() }).map_err(|e| StreamError::Config(e.to_string()))?, queries_served: 0 }) }
    pub fn upsert(&mut self, id: u64, vec: &[f32]) -> Result<()> { self.index.insert(id, vec).map_err(|e| StreamError::Execution(e.to_string())) }
    pub fn enrich(&mut self, query: &[f32], k: usize) -> Result<Vec<Neighbor>> { self.queries_served += 1; self.index.search(query, k).map_err(|e| StreamError::Execution(e.to_string())) }
}

#[derive(Debug, Default, Clone)]
pub struct CrdtPartitionMerger { counters: BTreeMap<String, PNCounter> }
impl CrdtPartitionMerger {
    pub fn new() -> Self { Self::default() }
    pub fn apply_delta(&mut self, key: &str, replica: &str, delta: i64) -> Result<i128> {
        let entry = self.counters.entry(key.into()).or_default();
        if delta >= 0 { let _ = entry.inc(replica, delta as u64).map_err(|e| StreamError::State(e.to_string()))?; }
        else { let _ = entry.dec(replica, delta.unsigned_abs()).map_err(|e| StreamError::State(e.to_string()))?; }
        Ok(entry.value())
    }
    pub fn merge_from(&mut self, other: &Self) {
        for (k, c) in &other.counters { self.counters.entry(k.clone()).and_modify(|cur| cur.merge(c)).or_insert_with(|| c.clone()); }
    }
    pub fn value_of(&self, key: &str) -> i128 { self.counters.get(key).map_or(0, PNCounter::value) }
}

pub struct TopicRouterSink { router: PubSubRouter, prefix: String, published: u64, name: String }
impl TopicRouterSink {
    pub fn new(prefix: impl Into<String>) -> Result<Self> {
        let p = prefix.into();
        Ok(Self { name: format!("topic-router:{p}"), prefix: p, router: PubSubRouter::new(RouterConfig::default()).map_err(|e| StreamError::Config(e.to_string()))?, published: 0 })
    }
    pub fn register_subscriber(&mut self, subscriber: &str, filter: &str) -> Result<()> {
        self.router.register(subscriber, QueueConfig::default()).map_err(|e| StreamError::Config(e.to_string()))?;
        let _ = self.router.subscribe(subscriber, filter, SubscribeOptions::default()).map_err(|e| StreamError::Config(e.to_string()))?;
        Ok(())
    }
    pub fn drain(&mut self, subscriber: &str, max: usize) -> Result<Vec<Delivery>> { self.router.drain(subscriber, max).map_err(|e| StreamError::Execution(e.to_string())) }
}
impl<V: Serialize> Sink<String, V> for TopicRouterSink {
    fn invoke(&mut self, r: &WindowResult<String, V>) -> Result<()> {
        let safe_key: String = r.key.chars().map(|c| if c.is_ascii_alphanumeric() || c == '_' || c == '-' { c } else { '_' }).collect();
        let _ = self.router.publish(&format!("{}/{safe_key}", self.prefix), serde_json::to_value(r)?, false, r.window_end.max(0) as u64).map_err(|e| StreamError::Execution(e.to_string()))?;
        self.published += 1; Ok(())
    }
    fn name(&self) -> &str { &self.name }
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct StatsSummary { pub count: u64, pub mean: f64, pub variance: f64, pub p50: f64, pub p95: f64, pub p99: f64 }
pub struct StreamingStatsMonitor { moments: Moments, p50: P2Quantile, p95: P2Quantile, p99: P2Quantile }
impl StreamingStatsMonitor {
    pub fn new() -> Result<Self> {
        Ok(Self { moments: Moments::new(), p50: P2Quantile::new(0.50).map_err(|e| StreamError::Config(e.to_string()))?, p95: P2Quantile::new(0.95).map_err(|e| StreamError::Config(e.to_string()))?, p99: P2Quantile::new(0.99).map_err(|e| StreamError::Config(e.to_string()))? })
    }
    pub fn observe(&mut self, x: f64) -> Result<()> {
        self.moments.push(x).map_err(|e| StreamError::Execution(e.to_string()))?;
        self.p50.push(x).map_err(|e| StreamError::Execution(e.to_string()))?;
        self.p95.push(x).map_err(|e| StreamError::Execution(e.to_string()))?;
        self.p99.push(x).map_err(|e| StreamError::Execution(e.to_string()))?;
        Ok(())
    }
    pub fn summary(&self) -> Result<StatsSummary> {
        Ok(StatsSummary { count: self.moments.count(), mean: self.moments.mean().unwrap_or(0.0), variance: self.moments.variance().unwrap_or(0.0), p50: self.p50.estimate().unwrap_or(0.0), p95: self.p95.estimate().unwrap_or(0.0), p99: self.p99.estimate().unwrap_or(0.0) })
    }
}

pub struct TrendingTextMonitor { tokenizer: Tokenizer, trending: TrendingTerms }
impl TrendingTextMonitor {
    pub fn new() -> Result<Self> {
        Ok(Self { tokenizer: Tokenizer::new(TokenizerConfig::default()).map_err(|e| StreamError::Config(e.to_string()))?, trending: TrendingTerms::new(TrendingConfig::default()).map_err(|e| StreamError::Config(e.to_string()))? })
    }
    pub fn observe(&mut self, text: &str, ts: i64) -> usize { self.trending.observe_text(&self.tokenizer, text, ts) }
    pub fn top_bursting(&self, now: i64, k: usize) -> Vec<TrendingTerm> { self.trending.top_bursting(now, k) }
}

pub struct TimeSeriesChangeDetector { cusum: Cusum, changes_detected: u64 }
impl TimeSeriesChangeDetector {
    pub fn new(target: f64, slack: f64, threshold: f64) -> Result<Self> { Ok(Self { cusum: Cusum::new(target, slack, threshold).map_err(|e| StreamError::Config(e.to_string()))?, changes_detected: 0 }) }
    pub fn observe(&mut self, value: f64) -> Result<Option<Change>> { let ch = self.cusum.update(value).map_err(|e| StreamError::Execution(e.to_string()))?; if ch.is_some() { self.changes_detected += 1; } Ok(ch) }
}

pub struct DebeziumCdcBridge { processor: DebeziumCdcProcessor, seq: u64 }
impl DebeziumCdcBridge {
    pub fn new() -> Self { Self { processor: DebeziumCdcProcessor::new(), seq: 0 } }
    pub fn apply_event(&mut self, event: CdcEnvelope) -> Result<Vec<CdcChangelog>> { self.processor.apply_and_emit_changelog(event).map_err(StreamError::Execution) }
    pub fn apply_to_records(&mut self, event: CdcEnvelope, value_field: &str) -> Result<Vec<Record<String, String>>> {
        let ts = event.ts_ms as i64; let changes = self.apply_event(event)?; let mut out = Vec::with_capacity(changes.len());
        for ch in changes {
            let val = ch.row.get(value_field).cloned().unwrap_or_else(|| "0".into());
            let rec = Record::new(ch.key, format!("{}:{}", ch.kind.as_str(), val), ts, Offset::new(0, self.seq));
            self.seq += 1; out.push(rec);
        }
        Ok(out)
    }
    pub fn processor(&self) -> &DebeziumCdcProcessor { &self.processor }
}
impl Default for DebeziumCdcBridge { fn default() -> Self { Self::new() } }
