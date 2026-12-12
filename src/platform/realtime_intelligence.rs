use crate::analytics::bloom_join::BloomFilteredJoin;
use crate::analytics::forecasting::{ConformalPredictionInterval, HoltWintersForecaster, PredictionBand};
use crate::analytics::graph_stream::{StreamingGraphEngine, StreamingLabelPropagation, TriestTriangleSampler};
use crate::analytics::matrix_profile::StreamingMatrixProfile;
use crate::analytics::online_regression::OnlineSgdModel;
use crate::analytics::session_funnel::{FunnelEvent, SessionFunnelAnalyzer};
use crate::analytics::streaming_kmeans::{ClusterAssignment, StreamingKMeans};
use crate::error::{Result, StreamError};
use crate::feature_store::{build_training_set, FeatureDef, FeatureStore, LabelEvent, TrainingSet, TrainingSpec, Value, ValueType};
use crate::operator::match_recognize::{AfterMatchSkip, MatchRecognizeOperator, MatchRow, PatternMatch, PatternStep};
use crate::operator::temporal_join::{TemporalJoinOutput, TemporalTableJoin};
use crate::vector::{Hnsw, HnswConfig, Neighbor, VectorIndex};

#[derive(Debug, Clone)]
pub struct MlInferenceReport { pub prediction: f64, pub drift_detected: bool, pub forecast_next: f64, pub conformal_band: PredictionBand, pub cluster: ClusterAssignment, pub discord_score: Option<f64>, pub nearest_neighbors: Vec<Neighbor> }

pub struct RealtimeIntelligenceHub {
    pub sgd: OnlineSgdModel, pub forecaster: HoltWintersForecaster, pub conformal: ConformalPredictionInterval,
    pub kmeans: StreamingKMeans, pub graph: StreamingGraphEngine, pub triangles: TriestTriangleSampler,
    pub communities: StreamingLabelPropagation, pub funnel: SessionFunnelAnalyzer, pub matrix_profile: StreamingMatrixProfile,
    pub dim_join: BloomFilteredJoin<String>, pub temporal_rates: TemporalTableJoin<String, f64>,
    pub cep: Option<MatchRecognizeOperator>, pub vector_index: Hnsw, pub feature_store: FeatureStore,
    pub observations: u64, pub drift_events: u64,
}
impl RealtimeIntelligenceHub {
    pub fn new(feature_dim: usize, vector_dim: usize, k_clusters: usize) -> Result<Self> {
        let mut feature_store = FeatureStore::default();
        feature_store.register(FeatureDef::new("risk_score", "entity", ValueType::Float).with_ttl_ms(60_000)).map_err(|e| StreamError::Config(e.to_string()))?;
        let vector_index = Hnsw::new(HnswConfig { dim: vector_dim.max(2), ..Default::default() }).map_err(|e| StreamError::Config(e.to_string()))?;
        Ok(Self { sgd: OnlineSgdModel::new_linear(feature_dim.max(1), 0.05, 0.001).with_drift_detector(0.002), forecaster: HoltWintersForecaster::new(4, 0.3, 0.1, 0.1), conformal: ConformalPredictionInterval::new(64, 0.1), kmeans: StreamingKMeans::new(k_clusters.max(2), feature_dim.max(1), 0.01), graph: StreamingGraphEngine::new(), triangles: TriestTriangleSampler::new(512, 42), communities: StreamingLabelPropagation::new(), funnel: SessionFunnelAnalyzer::new(vec!["view".into(), "cart".into(), "checkout".into(), "purchase".into()]), matrix_profile: StreamingMatrixProfile::new(4, 256), dim_join: BloomFilteredJoin::new(1024, 0.01), temporal_rates: TemporalTableJoin::new(), cep: None, vector_index, feature_store, observations: 0, drift_events: 0 })
    }
    pub fn configure_cep(&mut self, steps: Vec<PatternStep>) { self.cep = Some(MatchRecognizeOperator::new(steps, AfterMatchSkip::PastLastRow)); }
    pub fn ingest_cep_row(&mut self, row: MatchRow) -> Vec<PatternMatch> { self.cep.as_mut().map_or_else(Vec::new, |op| op.ingest(row)) }
    pub fn upsert_temporal_rate(&mut self, currency: impl Into<String>, ts_ms: i64, rate: f64) { self.temporal_rates.upsert_version(currency.into(), ts_ms, rate); }
    pub fn join_with_temporal_rate(&self, currency: &str, amount: f64, event_time_ms: i64) -> Option<TemporalJoinOutput<String, f64, f64>> { self.temporal_rates.join_probe(currency.to_string(), amount, event_time_ms) }
    pub fn index_embedding(&mut self, id: u64, embedding: &[f32]) -> Result<()> { self.vector_index.insert(id, embedding).map_err(|e| StreamError::Execution(e.to_string())) }
    pub fn observe_graph_edge(&mut self, src: &str, dst: &str, weight: f64) { let _ = self.graph.union(src, dst); let _ = self.triangles.sample_edge(src, dst); self.communities.ingest_edge(src, dst, weight); }
    pub fn observe_funnel_step(&mut self, session_id: &str, user_id: &str, step: &str, ts_ms: u64) { self.funnel.process_event(FunnelEvent::new(session_id, step, ts_ms).with_user(user_id)); }
    #[allow(clippy::too_many_arguments)]
    pub fn observe_telemetry_point(&mut self, entity_id: &str, ts_ms: i64, features: &[f64], target_signal: f64, query_embedding: &[f32], top_k: usize) -> Result<MlInferenceReport> {
        self.observations += 1;
        let prediction = self.sgd.predict(features);
        let drift_detected = self.sgd.partial_fit(features, target_signal);
        if drift_detected { self.drift_events += 1; }
        let level_est = self.forecaster.observe(target_signal);
        self.conformal.observe(target_signal, level_est);
        let forecast_next = self.forecaster.forecast(1).into_iter().next().unwrap_or(level_est);
        let conformal_band = self.conformal.compute_band(forecast_next);
        let cluster = self.kmeans.update(features);
        let discord_score = self.matrix_profile.append(target_signal).map(|p| p.distance);
        self.feature_store.ingest("risk_score", entity_id, ts_ms, Value::Float(prediction)).map_err(|e| StreamError::State(e.to_string()))?;
        let nearest_neighbors = if self.vector_index.is_empty() { Vec::new() } else { self.vector_index.search(query_embedding, top_k.max(1)).map_err(|e| StreamError::Execution(e.to_string()))? };
        Ok(MlInferenceReport { prediction, drift_detected, forecast_next, conformal_band, cluster, discord_score, nearest_neighbors })
    }
    pub fn build_point_in_time_training_set(&self, labels: &[LabelEvent], embargo_ms: u64) -> Result<TrainingSet> {
        let spec = TrainingSpec { features: vec!["risk_score".into()], embargo_ms, ..Default::default() };
        let set = build_training_set(&self.feature_store, &[], labels, &spec).map_err(|e| StreamError::State(e.to_string()))?;
        set.verify_no_leakage().map_err(|e| StreamError::State(e.to_string()))?; Ok(set)
    }
}
