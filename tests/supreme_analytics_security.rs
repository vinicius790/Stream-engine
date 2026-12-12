//! Supreme Analytics and Security Integration Test Suite for Stream Engine.
//!
//! Expositions, stress tests, edge conditions, and invariant verifications covering:
//! - `stream_engine::analytics::*`
//!   - `anomaly_detector`: `CusumChangePointDetector`, `EnsembleAnomalyDetector`, `EwmaDetector`,
//!     `HalfSpaceTreeEnsemble`, `MedianAbsoluteDeviationDetector`, `MultivariateAnomalyScorer`,
//!     `SeasonalResidualDetector`, `WelfordTracker`
//!   - `online_regression`: `AdwinDriftDetector`, `FtrlProximalModel`, `OnlineSgdModel`,
//!     `OnlineStandardScaler`, `PageHinkleyDriftDetector`, `PassiveAggressiveModel`,
//!     `PassiveAggressiveVariant`, `PrequentialEvaluator`
//!   - `streaming_kmeans`: `CluStreamFeatureVector`, `StreamingKMeans`
//!   - `graph_stream`: `StreamEdge`, `StreamingGraphEngine`, `WindowedGraphView`
//!   - `session_funnel`: `AttributionModel`, `FunnelEvent`, `SegmentedFunnelTracker`,
//!     `SessionFunnelAnalyzer`
//!   - `forecasting`: `ConformalPredictionInterval`, `DampedTrendHoltWinters`,
//!     `HoltWintersForecaster`, `OnlineSeasonalDecomposition`, `RecursiveLeastSquaresAr`,
//!     `SeasonalType`
//!   - `bloom_join`: `BloomFilteredJoin`, `CountingBloomFilter`, `CuckooDimensionFilter`,
//!     `StarSchemaBloomJoiner`
//!   - `matrix_profile`: `SlidingDotProductTracker`, `StreamingMatrixProfile`
//! - `stream_engine::security::*`
//!   - `rbac_acl`: `AbacCondition`, `AclRule`, `Action`, `ColumnMaskingGrant`,
//!     `DataClassification`, `Effect`, `MaskingStrategy as ClsMaskingStrategy`, `PolicyIssueKind`,
//!     `RbacAclEngine`, `RequestContext`, `Role`, `RowLevelSecurityPolicy`, `TimeWindowUtc`
//!   - `pii_masker`: `CryptoShreddingKeyStore`, `FormatPreservingMasker`, `LaplaceNoiseInjector`,
//!     `MaskingStrategy`, `PiiMasker`, `PiiPatternScanner`, `ShreddingError`,
//!     `evaluate_k_anonymity`, `generate_state_tombstones`, `purge_state_store`
//!   - `envelope_crypto`: `EnvelopeCryptoError`, `EnvelopeKeyManager`, `TenantContext`
//!   - `quota_governor`: `BurstPolicy`, `PenaltyBoxState`, `QuotaDecision`, `ScheduledPacket`,
//!     `TenantPriorityClass`, `TenantQuota`, `TenantQuotaGovernor`
//!   - `data_quality`: `DataQualityFirewall`, `ExtendedQualityRule`, `QualityCircuitBreaker`,
//!     `QualityRule`, `SanitizationPolicy`, `StreamColumnProfiler`
//!   - `audit_ledger`: `AuditLedger`

use std::collections::{HashMap, HashSet};

use stream_engine::analytics::anomaly_detector::{
    CusumChangePointDetector, EnsembleAnomalyDetector, EwmaDetector, HalfSpaceTreeEnsemble,
    MedianAbsoluteDeviationDetector, MultivariateAnomalyScorer, SeasonalResidualDetector,
    WelfordTracker,
};
use stream_engine::analytics::bloom_join::{
    BloomFilteredJoin, CountingBloomFilter, CuckooDimensionFilter, StarSchemaBloomJoiner,
};
use stream_engine::analytics::forecasting::{
    ConformalPredictionInterval, DampedTrendHoltWinters, HoltWintersForecaster,
    OnlineSeasonalDecomposition, RecursiveLeastSquaresAr, SeasonalType,
};
use stream_engine::analytics::graph_stream::{StreamEdge, StreamingGraphEngine, WindowedGraphView};
use stream_engine::analytics::matrix_profile::{SlidingDotProductTracker, StreamingMatrixProfile};
use stream_engine::analytics::online_regression::{
    AdwinDriftDetector, FtrlProximalModel, OnlineSgdModel, OnlineStandardScaler,
    PageHinkleyDriftDetector, PassiveAggressiveModel, PassiveAggressiveVariant,
    PrequentialEvaluator,
};
use stream_engine::analytics::session_funnel::{
    AttributionModel, FunnelEvent, SegmentedFunnelTracker, SessionFunnelAnalyzer,
};
use stream_engine::analytics::streaming_kmeans::{CluStreamFeatureVector, StreamingKMeans};

use stream_engine::security::audit_ledger::AuditLedger;
use stream_engine::security::data_quality::{
    DataQualityFirewall, ExtendedQualityRule, QualityCircuitBreaker, QualityRule,
    SanitizationPolicy, StreamColumnProfiler,
};
use stream_engine::security::envelope_crypto::{
    EnvelopeCryptoError, EnvelopeKeyManager, TenantContext,
};
use stream_engine::security::pii_masker::{
    evaluate_k_anonymity, generate_state_tombstones, purge_state_store, CryptoShreddingKeyStore,
    FormatPreservingMasker, LaplaceNoiseInjector, MaskingStrategy, PiiMasker, PiiPatternScanner,
    ShreddingError,
};
use stream_engine::security::quota_governor::{
    BurstPolicy, PenaltyBoxState, QuotaDecision, ScheduledPacket, TenantPriorityClass, TenantQuota,
    TenantQuotaGovernor,
};
use stream_engine::security::rbac_acl::{
    AbacCondition, AclRule, Action, ColumnMaskingGrant, DataClassification, Effect,
    MaskingStrategy as ClsMaskingStrategy, PolicyIssueKind, RbacAclEngine, RequestContext, Role,
    RowLevelSecurityPolicy, TimeWindowUtc,
};

// ============================================================================
// TEST 1: Online Regression Concept Drift Adaptation with ADWIN & Online SGD
// ============================================================================
#[test]
fn test_online_regression_concept_drift_adaptation() {
    let mut adwin = AdwinDriftDetector::with_limits(0.01, 5, 256);
    let mut model = OnlineSgdModel::new_linear(2, 0.08, 0.0001).with_drift_detector(0.01);
    let mut prequential = PrequentialEvaluator::new(0.98);

    // Regime 1: y = 2.0 * x0 + 1.0 * x1 + 0.5
    let mut drift_detected_regime1 = false;
    for i in 0..250 {
        let x0 = (i as f64 * 0.1).sin();
        let x1 = (i as f64 * 0.07).cos();
        let y_true = 2.0 * x0 + 1.0 * x1 + 0.5;

        let y_pred = model.predict(&[x0, x1]);
        prequential.update(y_pred, y_true);
        let _ = model.partial_fit(&[x0, x1], y_true);

        if i >= 100 {
            let steady_err = (y_true - model.predict(&[x0, x1])).abs();
            if adwin.add_element(steady_err) {
                drift_detected_regime1 = true;
            }
        }
    }

    assert!(
        !drift_detected_regime1,
        "Steady regime 1 residuals must not trigger false ADWIN drift alarms"
    );
    let weights_regime1 = model.weights().to_vec();
    assert_eq!(weights_regime1.len(), 2);
    assert!(
        (weights_regime1[0] - 2.0).abs() < 0.45,
        "Weight 0 should converge near 2.0 in Regime 1"
    );
    assert!(
        (model.bias() - 0.5).abs() < 0.25,
        "Bias should converge near 0.5 in Regime 1"
    );
    assert!(prequential.mae() < 0.5, "Prequential MAE should be low");

    // Regime 2: Abrupt concept drift! y = -3.0 * x0 + 2.5 * x1 - 1.0
    let mut drift_detected_regime2 = false;
    for i in 250..420 {
        let x0 = (i as f64 * 0.1).sin();
        let x1 = (i as f64 * 0.07).cos();
        let y_true = -3.0 * x0 + 2.5 * x1 - 1.0;

        let y_pred = model.predict(&[x0, x1]);
        let err = (y_true - y_pred).abs();
        let sgd_drift = model.partial_fit(&[x0, x1], y_true);

        if adwin.add_element(err) || sgd_drift {
            drift_detected_regime2 = true;
        }
    }

    assert!(
        drift_detected_regime2,
        "ADWIN must detect abrupt concept drift in Regime 2"
    );
    assert!(adwin.drift_count >= 1 || model.drift_detector.as_ref().unwrap().drift_count >= 1);

    // Reset ADWIN and allow SGD to finish adapting to Regime 2
    adwin.reset();
    assert!(adwin.is_empty());
    assert_eq!(adwin.len(), 0);

    for i in 420..850 {
        let x0 = (i as f64 * 0.1).sin();
        let x1 = (i as f64 * 0.07).cos();
        let y_true = -3.0 * x0 + 2.5 * x1 - 1.0;
        model.partial_fit(&[x0, x1], y_true);
    }

    let adapted_weights = model.weights();
    assert!(
        adapted_weights[0] < -1.0,
        "Weight 0 must flip to negative after adapting to Regime 2"
    );
    assert!(
        adapted_weights[1] > 1.2,
        "Weight 1 must scale upward after adapting to Regime 2"
    );
}

// ============================================================================
// TEST 2: FTRL-Proximal L1 Sparsity, Passive-Aggressive & Standard Scaler
// ============================================================================
#[test]
fn test_ftrl_proximal_passive_aggressive_and_standard_scaler() {
    // 1. OnlineStandardScaler Welford normalization and inverse restoration
    let mut scaler = OnlineStandardScaler::new(3);
    for i in 1..=100 {
        let row = [i as f64 * 2.0, (i as f64) * -5.0 + 10.0, 42.0];
        scaler.partial_fit(&row);
    }
    let sample = [120.0, -250.0, 42.0];
    let transformed = scaler.transform(&sample);
    let restored = scaler.inverse_transform(&transformed);
    assert!((restored[0] - sample[0]).abs() < 1e-4);
    assert!((restored[1] - sample[1]).abs() < 1e-4);

    // 2. FTRL-Proximal exact L1 sparsity induction on irrelevant features
    let mut ftrl = FtrlProximalModel::new(4, 0.1, 1.0, 4.5, 0.01, false);
    for i in 0..1000 {
        let x0 = (i % 7) as f64 / 3.0;
        let x1_noise = ((i * 11) % 5) as f64 * 0.005;
        let x2_noise = ((i * 13) % 5) as f64 * 0.005;
        let x3 = (i % 9) as f64 / 4.0;
        let y = 4.0 * x0 - 2.5 * x3;
        ftrl.partial_fit(&[x0, x1_noise, x2_noise, x3], y);
    }
    assert_eq!(
        ftrl.weights[1], 0.0,
        "Irrelevant feature 1 must be zeroed by L1"
    );
    assert_eq!(
        ftrl.weights[2], 0.0,
        "Irrelevant feature 2 must be zeroed by L1"
    );
    assert!(ftrl.sparsity() >= 0.5);

    // 3. Passive-Aggressive PA-II Classifier & Page-Hinkley Drift Detector
    let mut pa_clf = PassiveAggressiveModel::new_classifier(2, 1.0, PassiveAggressiveVariant::PA2);
    for i in 0..600 {
        let x0 = (i % 10) as f64 - 5.0;
        let x1 = ((i * 3) % 10) as f64 - 5.0;
        let label = if x0 + x1 > 0.0 { 1.0 } else { -1.0 };
        let tau = pa_clf.partial_fit(&[x0, x1], label);
        assert!(tau >= 0.0);
    }
    assert!(pa_clf.predict(&[4.0, 4.0]) > 0.0);
    assert!(pa_clf.predict(&[-4.0, -4.0]) < 0.0);

    let mut ph = PageHinkleyDriftDetector::new(15.0, 0.05);
    for _ in 0..45 {
        assert!(!ph.add_element(1.0));
    }
    let mut ph_triggered = false;
    for _ in 0..40 {
        if ph.add_element(50.0) {
            ph_triggered = true;
            break;
        }
    }
    assert!(
        ph_triggered,
        "Page-Hinkley must detect abrupt jump in stream mean"
    );
}

// ============================================================================
// TEST 3: Seasonal Forecasting with Holt-Winters, Conformal Intervals & RLS AR
// ============================================================================
#[test]
fn test_seasonal_anomaly_detection_with_holt_winters_and_conformal_bands() {
    let season_len = 7;
    let mut forecaster = HoltWintersForecaster::new(season_len, 0.3, 0.1, 0.3);
    let mut damped_hw =
        DampedTrendHoltWinters::new(season_len, 0.3, 0.1, 0.2, 0.85, SeasonalType::Additive);
    let mut conformal = ConformalPredictionInterval::new(60, 0.10);
    let mut ewma = EwmaDetector::new(0.15, 3.0).with_min_samples(10);

    let base_pattern = [10.0, 14.0, 22.0, 18.0, 25.0, 32.0, 15.0];

    // Warm-up over 8 complete 7-day seasonal cycles
    for cycle in 0..8 {
        for (day, &base) in base_pattern.iter().enumerate() {
            let trend = (cycle * 7 + day) as f64 * 0.15;
            let actual = base + trend;
            let pred = forecaster.observe(actual);
            let _ = damped_hw.observe(actual);
            if cycle >= 2 {
                conformal.observe(actual, pred);
            }
        }
    }

    assert!(forecaster.level() > 15.0);
    assert!(forecaster.trend() > 0.0);
    assert_eq!(forecaster.seasonal_components().len(), season_len);

    // Multi-step forecast horizon
    let horizon = forecaster.forecast(season_len);
    let damped_horizon = damped_hw.forecast(season_len);
    assert_eq!(horizon.len(), season_len);
    assert_eq!(damped_horizon.len(), season_len);
    assert!(
        horizon[5] > horizon[0],
        "Peak seasonal day must exceed baseline day"
    );

    // Conformal band verification
    let band = conformal.compute_band(horizon[2]);
    assert!(band.lower < band.point && band.upper > band.point);
    assert!((band.confidence_level - 0.90).abs() < 1e-6);

    // Feed 3 nominal cycles into EWMA residual detector
    for cycle in 8..11 {
        for (day, &base) in base_pattern.iter().enumerate() {
            let actual = base + (cycle * 7 + day) as f64 * 0.15;
            let pred = forecaster.observe(actual);
            let residual = (actual - pred).abs() + (day as f64 * 0.05);
            let res = ewma.observe(residual);
            assert!(
                !res.is_anomaly,
                "Nominal seasonal residual must not trigger anomaly"
            );
        }
    }

    // Inject severe seasonal spike on day 2 (expected ~26, inject 160.0)
    let anomalous_actual = 160.0;
    let expected_next = forecaster.forecast(1)[0];
    let anomaly_residual = (anomalous_actual - expected_next).abs();
    let anomaly_res = ewma.observe(anomaly_residual);
    assert!(
        anomaly_res.is_anomaly,
        "Severe seasonal residual spike must trigger EWMA alarm"
    );

    // Verify RLS AR(2) & OnlineSeasonalDecomposition
    let mut rls_ar = RecursiveLeastSquaresAr::new(2, 0.99, 500.0);
    let mut decomp = OnlineSeasonalDecomposition::new(4, 0.2, 0.3, SeasonalType::Additive);
    for t in 0..60 {
        let signal = 50.0 + (t % 4) as f64 * 3.0;
        rls_ar.observe(signal);
        let pt = decomp.step(signal);
        assert_eq!(pt.actual, signal);
    }
    assert_eq!(rls_ar.forecast(3).len(), 3);
}

// ============================================================================
// TEST 4: Streaming Graph Engine Components, Cliques, PageRank & Ego-Networks
// ============================================================================
#[test]
fn test_streaming_graph_multi_component_pagerank_and_cliques() {
    let mut graph = StreamingGraphEngine::new();

    // Component A: 3-clique (triangles: A1-A2-A3)
    graph.ingest_edge(StreamEdge::new("A1", "A2", 1.0, 100));
    graph.ingest_edge(StreamEdge::new("A2", "A3", 1.0, 101));
    graph.ingest_edge(StreamEdge::new("A3", "A1", 1.0, 102));

    // Component B: 4-clique (nodes: B1, B2, B3, B4 -> 4 triangles)
    let b_nodes = ["B1", "B2", "B3", "B4"];
    let mut ts = 200;
    for i in 0..b_nodes.len() {
        for j in (i + 1)..b_nodes.len() {
            graph.ingest_edge(StreamEdge::new(b_nodes[i], b_nodes[j], 2.5, ts));
            ts += 1;
        }
    }

    // Component C: Directed chain (C1 -> C2 -> C3)
    graph.ingest_edge(StreamEdge::unweighted("C1", "C2", 300));
    graph.ingest_edge(StreamEdge::unweighted("C2", "C3", 301));

    // Topological invariants
    assert_eq!(
        graph.vertex_count(),
        10,
        "Total vertices across 3 components must be 10"
    );
    assert_eq!(graph.edge_count(), 11, "3 (A) + 6 (B) + 2 (C) = 11 edges");
    assert_eq!(
        graph.num_connected_components(),
        3,
        "Must partition into 3 connected components"
    );
    assert!(graph.connected_same_component("B1", "B4"));
    assert!(!graph.connected_same_component("A1", "B1"));

    // Exact & TRIÈST sampled triangles: 1 (in 3-clique) + 4 (in 4-clique) = 5 triangles
    assert_eq!(
        graph.total_triangles(),
        5,
        "Exact triangle count must be 1 + 4 = 5"
    );
    assert!(graph.triest_sampler().global_estimate() >= 5.0);
    assert!(
        graph.local_clustering_coefficient("B1") > 0.99,
        "4-clique node must have LCC = 1.0"
    );

    // Shortest path hops & K-hop ego network
    assert_eq!(graph.shortest_path_hops("C1", "C3"), Some(2));
    assert_eq!(graph.shortest_path_hops("A1", "C3"), None);
    let (ego_nodes, ego_edges) = graph.k_hop_ego_network("B1", 1);
    assert_eq!(ego_nodes.len(), 4);
    assert_eq!(ego_edges.len(), 6);

    // PageRank & Label Propagation
    let ranks = graph.compute_pagerank(0.85, 50, 1e-6);
    assert_eq!(ranks.len(), 10);
    let rank_sum: f64 = ranks.values().sum();
    assert!(
        (rank_sum - 1.0).abs() < 1e-4,
        "PageRank distribution must sum to 1.0"
    );
    assert!(graph.label_propagation().community_count() >= 3);

    // Sliding-Window Graph View eviction
    let mut win_view = WindowedGraphView::new(100);
    win_view.ingest(StreamEdge::new("X", "Y", 1.0, 50));
    win_view.ingest(StreamEdge::new("Y", "Z", 1.0, 200));
    assert_eq!(
        win_view.active_edges(),
        1,
        "Edge at t=50 must be evicted when t=200 arrives"
    );
}

// ============================================================================
// TEST 5: Multi-Cohort Session Funnel, Multi-Touch Attribution & A/B Z-Tests
// ============================================================================
#[test]
fn test_multi_cohort_session_funnel_attribution_and_ab_testing() {
    let stages = vec![
        "landing".to_string(),
        "product_view".to_string(),
        "add_to_cart".to_string(),
        "checkout".to_string(),
        "purchase_completed".to_string(),
    ];
    let mut analyzer = SessionFunnelAnalyzer::new(stages.clone());
    analyzer.set_attribution_model(AttributionModel::UShapePositionBased);

    let mut ab_tracker = SegmentedFunnelTracker::new("device", stages.clone());

    // Cohort 1: Desktop Users (High Conversion) - 50 sessions
    for i in 0..50 {
        let sid = format!("desktop_{}", i);
        let ev1 = FunnelEvent::new(&sid, "landing", 1000 + i)
            .with_user(format!("usr_d_{}", i))
            .with_channel("google_search")
            .with_property("device", "desktop");
        let ev2 = FunnelEvent::new(&sid, "product_view", 1100 + i)
            .with_channel("retargeting_display")
            .with_property("device", "desktop");
        analyzer.process_event(ev1.clone());
        analyzer.process_event(ev2.clone());
        ab_tracker.process_event(&ev1);
        ab_tracker.process_event(&ev2);

        if i < 40 {
            let ev3 =
                FunnelEvent::new(&sid, "add_to_cart", 1200 + i).with_property("device", "desktop");
            analyzer.process_event(ev3.clone());
            ab_tracker.process_event(&ev3);
        }
        if i < 30 {
            let ev4 =
                FunnelEvent::new(&sid, "checkout", 1300 + i).with_property("device", "desktop");
            analyzer.process_event(ev4.clone());
            ab_tracker.process_event(&ev4);
        }
        if i < 25 {
            let ev5 = FunnelEvent::new(&sid, "purchase_completed", 1500 + i)
                .with_channel("email_coupon")
                .with_property("device", "desktop");
            analyzer.process_event(ev5.clone());
            ab_tracker.process_event(&ev5);
        }
    }

    // Cohort 2: Mobile Users (High Drop-off at Checkout) - 50 sessions
    for i in 0..50 {
        let sid = format!("mobile_{}", i);
        let ev1 = FunnelEvent::new(&sid, "landing", 50_000 + i)
            .with_channel("social_ads")
            .with_property("device", "mobile");
        let ev2 =
            FunnelEvent::new(&sid, "product_view", 50_200 + i).with_property("device", "mobile");
        analyzer.process_event(ev1.clone());
        analyzer.process_event(ev2.clone());
        ab_tracker.process_event(&ev1);
        ab_tracker.process_event(&ev2);

        if i < 35 {
            let ev3 =
                FunnelEvent::new(&sid, "add_to_cart", 50_400 + i).with_property("device", "mobile");
            analyzer.process_event(ev3.clone());
            ab_tracker.process_event(&ev3);
        }
        if i < 8 {
            let ev4 =
                FunnelEvent::new(&sid, "checkout", 50_600 + i).with_property("device", "mobile");
            analyzer.process_event(ev4.clone());
            ab_tracker.process_event(&ev4);
        }
        if i < 3 {
            let ev5 = FunnelEvent::new(&sid, "purchase_completed", 50_900 + i)
                .with_channel("social_ads")
                .with_property("device", "mobile");
            analyzer.process_event(ev5.clone());
            ab_tracker.process_event(&ev5);
        }
    }

    let report = analyzer.build_report();
    assert_eq!(report.total_sessions, 100);
    assert_eq!(report.step_counts, vec![100, 100, 75, 38, 28]);
    assert_eq!(report.completed_sessions, 28);
    assert!((report.overall_conversion_rate - 0.28).abs() < 1e-6);
    assert!((report.step_conversion_rates[2] - 0.75).abs() < 1e-6);

    // Multi-touch attribution across models
    let markov_attr = analyzer.calculate_attribution(&AttributionModel::MarkovChainTransition);
    assert!(!markov_attr.is_empty());
    let decay_attr = analyzer.calculate_attribution(&AttributionModel::TimeDecay {
        half_life_ms: 500.0,
    });
    assert!(decay_attr.get("email_coupon").copied().unwrap_or(0.0) > 0.0);

    // Two-proportion Z-test between desktop (25/50 = 50%) and mobile (3/50 = 6%)
    let ab_res = ab_tracker
        .compare_segments("desktop", "mobile")
        .expect("Both segments must exist");
    assert!(
        ab_res.is_significant_99,
        "50% vs 6% conversion difference must be significant at 99%"
    );
    assert!(ab_res.z_score > 4.0);

    // Cohort retention matrix
    let cohorts = analyzer.cohort_retention(10_000);
    assert_eq!(cohorts.len(), 2);
}

// ============================================================================
// TEST 6: Envelope Crypto ChaCha20, HKDF Tenant Isolation, Rewrap & Replay Guard
// ============================================================================
#[test]
fn test_envelope_crypto_key_rotation_rewrap_and_tenant_isolation() {
    let initial_kek = [0x42u8; 32];
    let mut key_mgr = EnvelopeKeyManager::new(initial_kek);
    assert_eq!(key_mgr.active_version(), 1);

    let payload_v1 = b"stream_transaction_id=TXN_998844;amount=42000.50;currency=USD";
    let env_v1 = key_mgr
        .encrypt(payload_v1)
        .expect("Payload encryption under initial master KEK must succeed");

    assert_eq!(env_v1.key_version, 1);
    assert_ne!(&env_v1.ciphertext[..], payload_v1);
    assert!(env_v1.total_size_bytes() > payload_v1.len());

    // Decrypt with anti-replay check (1st time succeeds, 2nd identical nonce rejected!)
    let decrypted_v1 = key_mgr
        .decrypt_with_replay_check(&env_v1)
        .expect("First decryption with replay guard must succeed");
    assert_eq!(&decrypted_v1[..], payload_v1);

    let replay_attempt = key_mgr.decrypt_with_replay_check(&env_v1);
    assert!(
        matches!(replay_attempt, Err(EnvelopeCryptoError::ReplayDetected(_))),
        "Replaying the exact same envelope nonce must be blocked by NonceReplayGuard"
    );

    // Rotate Master KEK to version 2
    let rotated_kek = [0x99u8; 32];
    let new_ver = key_mgr.rotate_kek(rotated_kek);
    assert_eq!(new_ver, 2);

    // Re-wrap v1 envelope to v2 WITHOUT decrypting or modifying ciphertext payload
    let original_ct = env_v1.ciphertext.clone();
    let rewrapped_env = key_mgr
        .rewrap_envelope_without_decrypting_payload(&env_v1, 2)
        .expect("Envelope-only DEK re-wrapping must succeed");
    assert_eq!(rewrapped_env.key_version, 2);
    assert_eq!(
        rewrapped_env.ciphertext, original_ct,
        "Ciphertext must remain untouched during rewrap"
    );

    let recovered_rewrapped = key_mgr
        .decrypt(&rewrapped_env)
        .expect("Re-wrapped v2 envelope must decrypt cleanly");
    assert_eq!(&recovered_rewrapped[..], payload_v1);

    // Tenant-bound HKDF context encryption & tamper detection
    let tenant_ctx = TenantContext::new("tenant_fin_eu", "op_settlement", 7);
    let mut env_tenant = key_mgr
        .encrypt_with_tenant(b"SEPA_INSTANT_TRANSFER=500000", &tenant_ctx)
        .expect("Tenant-isolated encryption must succeed");
    assert_eq!(
        &key_mgr.decrypt(&env_tenant).unwrap()[..],
        b"SEPA_INSTANT_TRANSFER=500000"
    );

    // Flip 1 bit in ciphertext -> SipHash-2-4 authentication tag must reject tampering
    env_tenant.ciphertext[0] ^= 0x01;
    assert_eq!(
        key_mgr.decrypt(&env_tenant),
        Err(EnvelopeCryptoError::AuthenticationFailed)
    );
}

// ============================================================================
// TEST 7: Cryptographic Audit Ledger Merkle Proofs, Epoch Seals & Escalation
// ============================================================================
#[test]
fn test_audit_ledger_merkle_proofs_epoch_seals_and_forensic_bundles() {
    let mut ledger = AuditLedger::new();
    let hmac_secret = b"audit-cluster-master-signing-key-2026";

    ledger.append(
        "alice@corp",
        "CREATE_STREAM",
        "stream:telemetry_core",
        "success",
        1000,
    );
    ledger.append(
        "bob@corp",
        "ATTACH_FIREWALL",
        "firewall:sensor_rules",
        "success",
        1010,
    );
    ledger.append(
        "charlie@corp",
        "ROTATE_KEY",
        "kms:us_east_primary",
        "success",
        1020,
    );
    ledger.append("david@corp", "ALTER_QUOTA", "tenant:alpha", "success", 1030);

    assert!(
        ledger.verify_chain(),
        "Hash chain must verify across initial entries"
    );
    let seal_0 = ledger
        .seal_epoch(0, hmac_secret)
        .expect("Sealing epoch 0 must succeed");
    assert!(seal_0.verify_mac(hmac_secret));
    assert_eq!(seal_0.start_seq, 0);
    assert_eq!(seal_0.end_seq, 3);

    // Simulate privilege escalation pattern: 4 consecutive denied attempts followed by success
    for attempt in 0..4 {
        ledger.append(
            "intruder@corp",
            "GRANT_ROLE",
            "cluster:admin_rbac",
            "denied",
            2000 + attempt * 50,
        );
    }
    ledger.append(
        "intruder@corp",
        "ELEVATE_SESSION",
        "cluster:admin_rbac",
        "success",
        2300,
    );

    let seal_1 = ledger
        .seal_epoch(1, hmac_secret)
        .expect("Sealing epoch 1 must succeed");
    assert!(
        AuditLedger::verify_epoch_continuity(&seal_0, &seal_1, hmac_secret)
            .expect("Epoch continuity check must not error"),
        "Epoch 0 and Epoch 1 must be cryptographically continuous"
    );

    // Verify O(log N) Merkle Inclusion Proof for every entry
    for seq in 0..(ledger.len() as u64) {
        let proof = ledger
            .generate_inclusion_proof(seq)
            .expect("Inclusion proof must be generated");
        assert!(
            proof.verify(),
            "Isolated Merkle inclusion proof must self-verify"
        );
        assert!(ledger.verify_inclusion_proof(&proof));
    }

    // Detect privilege escalation alert
    let alerts = ledger.detect_privilege_escalation_attempts(5_000, 3);
    assert_eq!(
        alerts.len(),
        1,
        "Must flag intruder's 4 rapid denials followed by success"
    );
    assert_eq!(alerts[0].actor, "intruder@corp");
    assert_eq!(alerts[0].failure_count, 4);

    // Export and verify Forensic Audit Bundle
    let bundle = ledger.export_forensic_bundle("auditor_sec_ops", hmac_secret, 3000);
    assert!(AuditLedger::verify_forensic_bundle(&bundle, hmac_secret));
    assert!(!AuditLedger::verify_forensic_bundle(
        &bundle,
        b"wrong-secret-key"
    ));
}

// ============================================================================
// TEST 8: Multi-Tenant Quota Governor HTB Borrowing, DRR & Noisy Neighbor
// ============================================================================
#[test]
fn test_noisy_neighbor_tenant_quota_governor_drr_and_billing() {
    let mut governor = TenantQuotaGovernor::with_cluster_limits(50_000, 0.80);

    // Tenant Gold: High capacity + BorrowIdleCluster + Gold priority
    let gold_quota = TenantQuota::new(1000, 10 * 1024 * 1024, 8, 2000)
        .with_burst_policy(BurstPolicy::BorrowIdleCluster)
        .with_priority_class(TenantPriorityClass::Gold);
    governor.set_tenant_quota("tenant_gold", gold_quota);

    // Tenant Bronze (Noisy Neighbor): Strict low capacity
    let bronze_quota = TenantQuota::new(10, 4096, 2, 10)
        .with_burst_policy(BurstPolicy::Strict)
        .with_priority_class(TenantPriorityClass::Bronze);
    governor.set_tenant_quota("tenant_bronze", bronze_quota);

    // Tenant Bronze launches a burst of 15 rapid requests at t=1000ms
    let mut bronze_allowed = 0;
    let mut bronze_throttled_or_rejected = 0;
    for _ in 0..15 {
        match governor.check_and_consume_at("tenant_bronze", 2, 1000) {
            QuotaDecision::Allowed => bronze_allowed += 1,
            QuotaDecision::Throttled { .. } | QuotaDecision::Rejected { .. } => {
                bronze_throttled_or_rejected += 1;
            }
        }
    }

    assert_eq!(
        bronze_allowed, 5,
        "Bronze can only consume 5 * 2 = 10 burst events"
    );
    assert_eq!(bronze_throttled_or_rejected, 10);

    // Verify Bronze escalated into Quarantine or Warning in NoisyNeighborDetector
    let penalty = governor
        .noisy_neighbor_detector()
        .get_penalty_state("tenant_bronze");
    assert!(
        matches!(
            penalty,
            PenaltyBoxState::Quarantined { .. } | PenaltyBoxState::Banned { .. }
        ),
        "Persistent violations must place noisy neighbor into quarantine or ban"
    );

    // Concurrent requests from Tenant Gold must succeed and even borrow idle cluster capacity
    governor.set_cluster_active_eps(1_000);
    assert!(
        governor
            .check_and_consume_at("tenant_gold", 2500, 1000)
            .is_allowed(),
        "Gold tenant must consume 2000 local burst + 500 borrowed from idle cluster"
    );

    // State memory & pipeline registration governance
    assert!(governor.allocate_state("tenant_bronze", 2048).is_allowed());
    assert!(governor.allocate_state("tenant_bronze", 4096).is_rejected());
    assert!(governor
        .register_pipeline("tenant_bronze", "p1")
        .is_allowed());
    assert!(governor
        .register_pipeline("tenant_bronze", "p2")
        .is_allowed());
    assert!(governor
        .register_pipeline("tenant_bronze", "p3")
        .is_rejected());

    // Deficit Round Robin Scheduler weighted fair queueing
    governor.scheduler().enqueue(ScheduledPacket {
        packet_id: "pkt_b1".to_string(),
        tenant_id: "tenant_bronze".to_string(),
        size_cost: 1000,
        enqueued_at_ms: 1000,
    });
    governor.scheduler().enqueue(ScheduledPacket {
        packet_id: "pkt_g1".to_string(),
        tenant_id: "tenant_gold".to_string(),
        size_cost: 3000,
        enqueued_at_ms: 1000,
    });
    assert!(governor.scheduler().schedule_next().is_some());
    assert!(governor.scheduler().schedule_next().is_some());

    // Financial billing chargeback meter
    governor
        .billing_meter()
        .record_cpu_usage("tenant_gold", 3_600_000);
    governor
        .billing_meter()
        .record_network_transfer("tenant_gold", 1_073_741_824);
    let invoice = governor
        .compute_invoice_units("tenant_gold")
        .expect("Gold invoice must be generated");
    assert!(invoice.vcpu_hours >= 1.0);
    assert!(invoice.total_cost_usd > 0.0);
}

// ============================================================================
// TEST 9: GDPR PII Masking, Free-Text Scanner, FPE, K-Anonymity & Shredding
// ============================================================================
#[test]
fn test_gdpr_pii_masking_fpe_scanner_and_crypto_shredding() {
    // 1. Field-level masking & detokenization vault
    let mut masker = PiiMasker::new(0x9988_7766_5544_3322);
    masker.set_field_policy("email", MaskingStrategy::EmailDomainKeep);
    masker.set_field_policy("national_id", MaskingStrategy::DeterministicToken);
    masker.set_field_policy("credit_card", MaskingStrategy::PartialKeepLast(4));
    masker.set_field_policy("secret_note", MaskingStrategy::Redact);

    assert_eq!(
        masker.mask_value("email", "john.doe@company.corp"),
        "***@company.corp"
    );
    assert_eq!(
        masker.mask_value("credit_card", "4532-1188-9922-3456"),
        "***************3456"
    );
    assert_eq!(
        masker.mask_value("secret_note", "private payload"),
        "[REDACTED]"
    );

    let tok1 = masker.mask_value("national_id", "529.982.247-25");
    let tok2 = masker.mask_value("national_id", "529.982.247-25");
    assert_eq!(tok1, tok2, "DeterministicToken must be repeatable");
    assert_eq!(masker.detokenize(&tok1), Some("529.982.247-25".to_string()));

    // GDPR erasure purges detokenization vault
    masker.register_gdpr_erasure("529.982.247-25");
    assert!(masker.is_erased("529.982.247-25"));
    assert_eq!(masker.detokenize(&tok1), None);
    assert_eq!(
        masker.mask_value("national_id", "529.982.247-25"),
        "[FORGOTTEN_GDPR]"
    );

    // 2. Free-text PII Scanner (CPF Mod-11, Luhn Credit Card, Email, IPv4)
    let scanner = PiiPatternScanner::new();
    let raw_log =
        "User alice@corp.io logged from 10.24.18.9 with CPF 529.982.247-25 and card 49927398716";
    let clean_log = scanner.scan_and_redact_free_text(raw_log);
    assert!(clean_log.contains("[REDACTED_EMAIL]"));
    assert!(clean_log.contains("[REDACTED_IPV4]"));
    assert!(clean_log.contains("[REDACTED_CPF]"));
    assert!(clean_log.contains("[REDACTED_CREDIT_CARD]"));

    // 3. Format-Preserving Encryption (FPE) over digits
    let fpe = FormatPreservingMasker::new(0x1357_2468_ace0, 6);
    let formatted_doc = "529.982.247-25";
    let fpe_masked = fpe.fpe_mask_digits(formatted_doc);
    assert_eq!(fpe_masked.len(), formatted_doc.len());
    assert_ne!(fpe_masked, formatted_doc);
    assert_eq!(fpe.fpe_unmask_digits(&fpe_masked), formatted_doc);

    // 4. K-Anonymity & Differential Privacy Laplace noise
    let qis = vec!["age_group".to_string(), "zipcode".to_string()];
    let mut records = Vec::new();
    for _ in 0..4 {
        let mut r = HashMap::new();
        r.insert("age_group".to_string(), "30-39".to_string());
        r.insert("zipcode".to_string(), "01310".to_string());
        records.push(r);
    }
    let k_rep = evaluate_k_anonymity(&records, &qis, 4);
    assert!(k_rep.is_k_anonymous);

    let mut dp = LaplaceNoiseInjector::new(1.0, 1.0, 42);
    let noisy_val = dp.add_noise(1000.0);
    assert!((noisy_val - 1000.0).abs() < 50.0);

    // 5. Crypto-Shredding & Tombstone state purge
    let mut shred_store = CryptoShreddingKeyStore::new(0x55aa55aa);
    let ct = shred_store
        .encrypt_user_field("usr_77", "medical_record_A")
        .unwrap();
    assert_eq!(
        shred_store.decrypt_user_field("usr_77", &ct).unwrap(),
        "medical_record_A"
    );
    shred_store.shred_user_key("usr_77");
    assert_eq!(
        shred_store.decrypt_user_field("usr_77", &ct),
        Err(ShreddingError::KeyShredded)
    );

    let batch = generate_state_tombstones("usr_77", &[0, 1], 5000);
    let mut state_map = HashMap::new();
    state_map.insert("profile:usr_77".to_string(), "data".to_string());
    assert_eq!(purge_state_store(&mut state_map, &batch), 1);
}

// ============================================================================
// TEST 10: Streaming K-Means CluStream Micro-Clusters, Split, Merge & Metrics
// ============================================================================
#[test]
fn test_streaming_kmeans_cluster_evolution_and_clustream_moments() {
    // 1. CluStream Feature Vector exact additivity
    let mut cf1 = CluStreamFeatureVector::from_point(0, &[2.0, 4.0], 10.0);
    cf1.insert(&[4.0, 6.0], 12.0);
    let cf2 = CluStreamFeatureVector::from_point(1, &[6.0, 8.0], 14.0);
    let merged_cf = cf1.merge(&cf2);
    assert!((merged_cf.n - 3.0).abs() < 1e-9);
    assert_eq!(merged_cf.centroid(), vec![4.0, 6.0]);
    assert!(merged_cf.radius() > 0.0);

    // 2. Streaming K-Means with K-Means++ initialization
    let mut kmeans = StreamingKMeans::new(3, 2, 0.01);
    let mut seed_pool = Vec::new();
    for i in 0..30 {
        let offset = (i % 3) as f64 * 20.0;
        seed_pool.push(vec![offset, offset]);
    }
    kmeans.seed_centroids_kmeans_plus_plus(&seed_pool, 42);

    let mut eval_points = Vec::new();
    for i in 0..180 {
        let jitter = ((i % 7) as f64 - 3.0) * 0.15;
        let pt = match i % 3 {
            0 => vec![0.0 + jitter, 0.0 - jitter],
            1 => vec![20.0 + jitter, 20.0 + jitter],
            _ => vec![40.0 - jitter, 40.0 + jitter],
        };
        kmeans.update(&pt);
        eval_points.push(pt);
    }

    assert_eq!(kmeans.centroids().len(), 3);
    assert_eq!(kmeans.micro_clusters().len(), 3);
    assert_eq!(kmeans.total_samples(), 180);

    let c0 = kmeans.predict_cluster_id(&[0.1, -0.1]).unwrap();
    let c1 = kmeans.predict_cluster_id(&[20.1, 19.9]).unwrap();
    let c2 = kmeans.predict_cluster_id(&[39.8, 40.2]).unwrap();
    assert_ne!(c0, c1);
    assert_ne!(c1, c2);
    assert_ne!(c0, c2);

    // Clustering quality evaluation: Silhouette & Davies-Bouldin Index
    let silhouette = kmeans.evaluate_silhouette(&eval_points);
    let db_index = kmeans.evaluate_davies_bouldin(&eval_points);
    assert!(
        silhouette > 0.85,
        "Well-separated clusters must achieve high Silhouette score"
    );
    assert!(
        db_index < 0.35,
        "Well-separated clusters must achieve low Davies-Bouldin index"
    );
}

// ============================================================================
// TEST 11: Bloom Semi-Join, Counting Bloom CDC, Cuckoo & Star-Schema Joiner
// ============================================================================
#[test]
fn test_bloom_filtered_stream_join_cuckoo_and_star_schema() {
    // 1. Standard BloomFilteredJoin
    let mut join: BloomFilteredJoin<String> = BloomFilteredJoin::new(2000, 0.01);
    for key in 1..=200u64 {
        join.load_dimension(key, format!("dim_payload_{}", key));
    }
    assert_eq!(join.dimension_size(), 200);

    let mut matched = 0;
    for key in 1..=200u64 {
        if let Some(val) = join.probe_fact(key) {
            assert!(val.starts_with("dim_payload_"));
            matched += 1;
        }
    }
    assert_eq!(matched, 200);

    for phantom_key in 10_000..11_000u64 {
        assert!(join.probe_fact(phantom_key).is_none());
    }
    assert!(join.pruning_efficiency() > 0.75);

    // 2. CountingBloomFilter for CDC insertions & deletions
    let mut cbf = CountingBloomFilter::new(1000, 0.01);
    cbf.insert(555);
    cbf.insert(555);
    assert!(cbf.might_contain(555));
    assert!(cbf.estimate_count(555) >= 2);
    assert!(cbf.delete(555));
    assert!(cbf.might_contain(555));
    assert!(cbf.delete(555));
    assert!(!cbf.might_contain(555));

    // 3. CuckooDimensionFilter with native deletion
    let mut cuckoo = CuckooDimensionFilter::new(256);
    for k in 100..180u64 {
        cuckoo.insert(k).expect("Cuckoo insertion must succeed");
        assert!(cuckoo.contains(k));
    }
    assert!(cuckoo.delete(125));
    assert!(!cuckoo.contains(125));

    // 4. StarSchemaBloomJoiner with Predicate Ordering Optimization
    let mut star: StarSchemaBloomJoiner<String> = StarSchemaBloomJoiner::new();
    star.add_dimension("broad_region", 500, 0.01);
    star.add_dimension("selective_vip_merchant", 500, 0.01);

    for k in 1..=100u64 {
        star.load_dimension_row("broad_region", k, format!("REG_{}", k));
    }
    star.load_dimension_row("selective_vip_merchant", 1, "VIP_1".to_string());

    for fk in 1..=50u64 {
        let _ = star.probe_fact_slice(&[("broad_region", fk), ("selective_vip_merchant", fk)]);
    }
    star.reorder_predicates_by_selectivity();
    assert_eq!(
        star.evaluation_order()[0],
        "selective_vip_merchant",
        "Most selective dimension must be moved to front of evaluation pipeline"
    );
    assert!(star.early_pruning_ratio() > 0.5);
}

// ============================================================================
// TEST 12: Streaming Matrix Profile Motif Discovery, Discords & FLUSS Regimes
// ============================================================================
#[test]
fn test_streaming_matrix_profile_motif_discord_and_fluss_regimes() {
    let window_size = 8;
    let mut mp = StreamingMatrixProfile::new(window_size, 250);

    // Repeating motif pattern
    let motif_pattern = [1.0, 2.5, 4.0, 5.5, 4.0, 2.5, 1.0, 0.0];
    for _ in 0..5 {
        for &val in &motif_pattern {
            mp.append(val);
        }
    }

    let (m_idx1, m_idx2, min_dist) = mp.top_motif().expect("Motif pair must be discovered");
    assert!(m_idx2 > m_idx1);
    assert!(
        min_dist < 1e-6,
        "Identical repeating pattern must have ~0 Z-normalized distance"
    );

    // Inject sharp discord anomaly
    let discord_pattern = [60.0, -55.0, 90.0, -110.0, 75.0, -80.0, 105.0, -95.0];
    for &val in &discord_pattern {
        mp.append(val);
    }

    // Resume periodic regime to allow FLUSS segmentation and directional profiles
    for _ in 0..4 {
        for &val in &motif_pattern {
            mp.append(val);
        }
    }

    let (_, max_discord_dist) = mp.top_discord().expect("Top discord must exist");
    assert!(
        max_discord_dist > 1.5,
        "Injected discord shock must produce large nearest-neighbor distance"
    );

    let top_motifs = mp.top_k_motifs(2, 2.0);
    assert!(!top_motifs.is_empty());
    let top_discords = mp.top_k_discords(2);
    assert!(!top_discords.is_empty());
    assert!(!mp.directional_profile().is_empty());
    let _ = mp.compute_fluss_regimes(0.85, 6);

    // Verify O(1) SlidingDotProductTracker recurrence
    let tracker = SlidingDotProductTracker::new(4);
    let seq_a = [1.0, 3.0, 2.0, 4.0, 6.0];
    let seq_b = [2.0, 1.0, 4.0, 3.0, 5.0];
    let qt_0 = tracker.dot_product(&seq_a[0..4], &seq_b[0..4]);
    let qt_1 = tracker.update_dot_product(qt_0, seq_a[0], seq_b[0], seq_a[4], seq_b[4]);
    let qt_1_exact = tracker.dot_product(&seq_a[1..5], &seq_b[1..5]);
    assert!((qt_1 - qt_1_exact).abs() < 1e-12);
}

// ============================================================================
// TEST 13: RBAC + ABAC Contextual Security, RLS/CLS & Policy Shadow Analyzer
// ============================================================================
#[test]
fn test_rbac_abac_rls_cls_and_policy_shadow_analysis() {
    let mut engine = RbacAclEngine::new();
    engine.assign_role("alice_admin", Role::Admin);
    engine.assign_role("bob_dev", Role::Developer);
    engine.assign_role("carol_reader", Role::Reader);

    // ABAC rule requiring business hours, internal subnet, MFA, and tenant match
    let abac_rule = AclRule::new(
        "rule_prod_deploy",
        "finance/prod/*",
        Action::Deploy,
        Effect::Allow,
    )
    .with_role(Role::Developer)
    .with_priority(20)
    .with_condition(AbacCondition::TimeWindowUtc(TimeWindowUtc::new(8, 18)))
    .with_condition(AbacCondition::AllowedIpPrefix("10.10.".to_string()))
    .with_condition(AbacCondition::MfaVerifiedRequired(true))
    .with_condition(AbacCondition::MaxDataClassification(
        DataClassification::Confidential,
    ))
    .with_condition(AbacCondition::RequireTenantMatch);
    engine.add_acl_rule(abac_rule);

    // Explicit Deny on restricted subpath overrides Allow
    let deny_rule = AclRule::new(
        "rule_deny_vault",
        "finance/prod/secret_vault",
        Action::Deploy,
        Effect::Deny,
    )
    .with_role(Role::Developer)
    .with_priority(100);
    engine.add_acl_rule(deny_rule);

    let valid_ctx = RequestContext::standard("tenant_fin")
        .with_hour_utc(14)
        .with_client_ip("10.10.5.22")
        .with_mfa(true)
        .with_data_classification(DataClassification::Confidential)
        .with_resource_tenant_id("tenant_fin")
        .with_timestamp_epoch_secs(1_700_000_000);

    // Bob succeeds on finance/prod/ledger with valid ABAC context
    assert!(
        engine
            .authorize_with_context(
                "bob_dev",
                "finance/prod/ledger",
                Action::Deploy,
                Some(&valid_ctx)
            )
            .allowed
    );

    // Bob is denied on finance/prod/secret_vault due to explicit Deny rule
    assert!(
        !engine
            .authorize_with_context(
                "bob_dev",
                "finance/prod/secret_vault",
                Action::Deploy,
                Some(&valid_ctx)
            )
            .allowed
    );

    // Bob is denied when MFA is false
    let no_mfa_ctx = valid_ctx.clone().with_mfa(false);
    assert!(
        !engine
            .authorize_with_context(
                "bob_dev",
                "finance/prod/ledger",
                Action::Deploy,
                Some(&no_mfa_ctx)
            )
            .allowed
    );

    // Row-Level Security (RLS) & Column-Level Security (CLS)
    engine.add_rls_policy(
        RowLevelSecurityPolicy::new("payments_stream", "tenant_id").with_bypass_role(Role::Admin),
    );
    engine.add_column_masking_grant(
        ColumnMaskingGrant::new("payments_stream", "card_number", ClsMaskingStrategy::Redact)
            .with_unmasked_role(Role::Admin),
    );

    assert_eq!(
        engine
            .generate_row_level_predicate("carol_reader", "payments_stream", "t_42", 1000)
            .unwrap(),
        "tenant_id = 't_42'"
    );
    assert_eq!(
        engine
            .generate_row_level_predicate("alice_admin", "payments_stream", "t_42", 1000)
            .unwrap(),
        "1=1"
    );

    let reader_cols = engine.filter_authorized_columns(
        "carol_reader",
        "payments_stream",
        &["amount", "card_number"],
        1000,
    );
    assert_eq!(reader_cols[1], "'***REDACTED***' AS card_number");

    // Policy Shadow Analyzer detects shadowed rule
    engine.add_acl_rule(
        AclRule::new(
            "shadowed_allow",
            "finance/prod/secret_vault",
            Action::Deploy,
            Effect::Allow,
        )
        .with_role(Role::Developer)
        .with_priority(10),
    );
    let issues = engine.analyze_policies();
    assert!(issues
        .iter()
        .any(|i| i.issue_kind == PolicyIssueKind::ShadowedByDeny));
}

// ============================================================================
// TEST 14: Data Quality Firewall, Extended Rules, Circuit Breaker & Profiler
// ============================================================================
#[test]
fn test_data_quality_firewall_extended_rules_and_deequ_profiler() {
    let mut dim_sensors = HashSet::new();
    dim_sensors.insert("SNS-001".to_string());
    dim_sensors.insert("SNS-002".to_string());

    let sanitization = SanitizationPolicy::new().with_trim_whitespace(true);
    let breaker = QualityCircuitBreaker::new(10, 0.50, 4);

    let mut firewall = DataQualityFirewall::new()
        .with_sanitization_policy(sanitization)
        .with_circuit_breaker(breaker);

    firewall.add_rule(QualityRule::NotEmpty {
        field: "event_id".to_string(),
    });
    firewall.add_rule(QualityRule::IntRange {
        field: "temperature_c".to_string(),
        min: -40,
        max: 125,
    });
    firewall.add_rule(QualityRule::PrefixMatch {
        field: "sensor_id".to_string(),
        prefix: "SNS-".to_string(),
    });
    firewall.add_extended_rule(ExtendedQualityRule::CrossColumnOrder {
        lesser_field: "min_temp".to_string(),
        greater_field: "max_temp".to_string(),
    });
    firewall.add_extended_rule(ExtendedQualityRule::SumEqualsTotal {
        part_fields: vec!["base_Load".to_string(), "peak_load".to_string()],
        total_field: "total_load".to_string(),
    });
    firewall.add_extended_rule(ExtendedQualityRule::ForeignKeyExists {
        field: "sensor_id".to_string(),
        dimension_set: dim_sensors,
    });
    firewall.add_extended_rule(ExtendedQualityRule::CustomChecksumMod10 {
        field: "device_imei".to_string(),
    });

    let mut valid_rec = HashMap::new();
    valid_rec.insert("event_id".to_string(), "  evt_1001  ".to_string());
    valid_rec.insert("temperature_c".to_string(), "45".to_string());
    valid_rec.insert("sensor_id".to_string(), "SNS-001".to_string());
    valid_rec.insert("min_temp".to_string(), "20".to_string());
    valid_rec.insert("max_temp".to_string(), "60".to_string());
    valid_rec.insert("base_Load".to_string(), "30".to_string());
    valid_rec.insert("peak_load".to_string(), "70".to_string());
    valid_rec.insert("total_load".to_string(), "100".to_string());
    valid_rec.insert("device_imei".to_string(), "49927398716".to_string());

    let (passed, cleaned) = firewall.sanitize_and_evaluate("rec_1", &valid_rec, 1000);
    assert!(
        passed,
        "Valid record must pass all standard and extended firewall rules"
    );
    assert_eq!(cleaned.get("event_id").unwrap(), "evt_1001");

    // StreamColumnProfiler automatic rule discovery
    let mut profiler = StreamColumnProfiler::new(5);
    for i in 0..6 {
        let mut sample = valid_rec.clone();
        sample.insert("event_id".to_string(), format!("evt_{:04}", i));
        profiler.observe(&sample);
    }
    assert!(profiler.is_warmup_complete());
    let suggested = profiler.suggest_quality_rules(0.95, 5);
    assert!(!suggested.is_empty());

    // Trip the circuit breaker with consecutive invalid records
    let bad_rec = HashMap::new();
    for i in 0..5 {
        assert!(!firewall.evaluate(&format!("bad_{}", i), &bad_rec, 2000 + i));
    }
    assert!(
        firewall.circuit_breaker_tripped(),
        "Circuit breaker must trip when error rate exceeds 50%"
    );
    assert!(firewall.compliance_ratio() < 0.5);
}

// ============================================================================
// TEST 15: Welford, HST, CUSUM, MAD, Seasonal, Multivariate & Ensemble Anomaly
// ============================================================================
#[test]
fn test_comprehensive_anomaly_detection_suite() {
    // 1. WelfordTracker
    let mut welford = WelfordTracker::new();
    for &v in &[10.0, 12.0, 8.0, 14.0, 16.0, 10.0, 12.0, 18.0, 10.0, 10.0] {
        welford.update(v);
    }
    assert_eq!(welford.count(), 10);
    assert!((welford.mean() - 12.0).abs() < 1e-6);
    assert!(welford.std_dev() > 2.0);
    assert!(welford.z_score(50.0) > 5.0);

    // 2. HalfSpaceTreeEnsemble
    let mut hst = HalfSpaceTreeEnsemble::new(15, 6, 30, 0.0, 500.0).with_threshold(0.60);
    for _ in 0..60 {
        hst.observe(50.0);
    }
    let hst_outlier = hst.observe(490.0);
    assert!(hst_outlier.score >= 0.0 && hst_outlier.score <= 1.0);

    // 3. CusumChangePointDetector & MedianAbsoluteDeviationDetector (MAD)
    let mut cusum = CusumChangePointDetector::new(20.0, 1.5, 0.5, 4.0);
    let mut mad = MedianAbsoluteDeviationDetector::new(20, 3.5);
    for _ in 0..20 {
        assert!(!cusum.observe(20.0).is_anomaly);
        assert!(!mad.observe(20.0).is_anomaly);
        mad.observe(20.2);
        mad.observe(19.8);
    }
    assert!(mad.observe(500.0).is_anomaly, "MAD must flag extreme spike");
    assert!(
        !mad.observe(20.0).is_anomaly,
        "MAD must remain immune to spike corruption"
    );

    let mut cusum_alarm = false;
    for _ in 0..15 {
        if cusum.observe(28.0).is_anomaly {
            cusum_alarm = true;
            break;
        }
    }
    assert!(cusum_alarm, "CUSUM must detect sustained mean shift");

    // 4. SeasonalResidualDetector & MultivariateAnomalyScorer
    let mut seasonal = SeasonalResidualDetector::new(4, 3.0);
    let mut mv_scorer = MultivariateAnomalyScorer::new(3, 3.0);
    for cycle in 0..10 {
        for phase in 0..4 {
            let val = [10.0, 30.0, 50.0, 20.0][phase];
            let s_res = seasonal.observe(val);
            if cycle >= 3 {
                assert!(!s_res.is_anomaly);
            }
            mv_scorer.observe(&[
                10.0 + (phase as f64) * 0.2,
                20.0 - (phase as f64) * 0.2,
                30.0 + (phase as f64) * 0.1,
            ]);
        }
    }
    assert!(seasonal.observe(300.0).is_anomaly);

    let mv_anom = mv_scorer.observe(&[10.0, 250.0, 30.0]);
    assert!(mv_anom.is_anomaly);
    assert_eq!(
        mv_anom.top_contributor, 1,
        "Dimension 1 must be attributed as root cause"
    );

    // 5. 5-Voter EnsembleAnomalyDetector
    let mut ensemble = EnsembleAnomalyDetector::new(3.0, 0.2, 3.0, 2);
    for _ in 0..35 {
        ensemble.observe(100.0);
        ensemble.observe(100.5);
        ensemble.observe(99.5);
    }
    assert!(!ensemble.observe(100.1).is_anomaly);
    let ens_spike = ensemble.observe(950.0);
    assert!(
        ens_spike.is_anomaly,
        "Consensus ensemble must flag 950.0 spike"
    );
}

// ============================================================================
// TEST 16: Full End-to-End Zero-Trust Security & Streaming Analytics Pipeline
// ============================================================================
#[test]
fn test_end_to_end_analytics_and_security_integration_pipeline() {
    // Stage 1: Security & Governance Setup
    let mut rbac = RbacAclEngine::new();
    rbac.assign_role("grid_ingestor", Role::Operator);
    rbac.add_acl_rule(
        AclRule::new(
            "allow_grid_write",
            "iot/stream/*",
            Action::Write,
            Effect::Allow,
        )
        .with_role(Role::Operator)
        .with_priority(10),
    );

    let mut quota_gov = TenantQuotaGovernor::new();
    quota_gov.set_tenant_quota(
        "tenant_energy_grid",
        TenantQuota::new(500, 1024 * 1024, 4, 500),
    );

    let mut firewall = DataQualityFirewall::new();
    firewall.add_rule(QualityRule::NotEmpty {
        field: "substation_id".to_string(),
    });
    firewall.add_rule(QualityRule::IntRange {
        field: "voltage_v".to_string(),
        min: 180,
        max: 260,
    });

    let mut pii_masker = PiiMasker::new(2026);
    pii_masker.set_field_policy("engineer_email", MaskingStrategy::EmailDomainKeep);

    let crypto_mgr = EnvelopeKeyManager::new([0x7au8; 32]);
    let tenant_ctx = TenantContext::new("tenant_energy_grid", "op_grid_telemetry", 1);
    let mut audit_ledger = AuditLedger::new();

    // Stage 2: Analytics Setup
    let mut forecaster = HoltWintersForecaster::new(4, 0.25, 0.05, 0.2);
    let mut ensemble_detector = EnsembleAnomalyDetector::new(3.0, 0.2, 3.0, 2);
    let mut bloom_join: BloomFilteredJoin<String> = BloomFilteredJoin::new(500, 0.01);
    bloom_join.load_dimension(42, "region=us_midwest;capacity_mw=1200".to_string());

    // Stage 3: Execute 40 streaming ticks through Zero-Trust + Analytics pipeline
    let base_voltages = [220i64, 222, 221, 219];
    for tick in 0..40u64 {
        // 1. RBAC authorization
        assert!(
            rbac.authorize("grid_ingestor", "iot/stream/power", Action::Write)
                .allowed
        );

        // 2. Multi-tenant quota check
        assert!(quota_gov
            .check_and_consume_at("tenant_energy_grid", 1, 1000 + tick * 10)
            .is_allowed());

        // 3. Construct telemetry record & validate through DataQualityFirewall
        let v_int = base_voltages[(tick as usize) % 4];
        let mut record = HashMap::new();
        record.insert("substation_id".to_string(), "42".to_string());
        record.insert("voltage_v".to_string(), v_int.to_string());
        record.insert(
            "engineer_email".to_string(),
            "ops.lead@energygrid.io".to_string(),
        );
        assert!(firewall.evaluate(&format!("evt_{}", tick), &record, 1000 + tick));

        // 4. PII Masking
        pii_masker.mask_record_fields(&mut record);
        assert_eq!(record.get("engineer_email").unwrap(), "***@energygrid.io");

        // 5. Envelope Encryption & Decryption with Replay Check
        let wire_payload = format!(
            "sub={};v={};eng={}",
            record["substation_id"], record["voltage_v"], record["engineer_email"]
        );
        let envelope = crypto_mgr
            .encrypt_with_tenant(wire_payload.as_bytes(), &tenant_ctx)
            .expect("Envelope encryption must succeed");
        let decrypted = crypto_mgr
            .decrypt_with_replay_check(&envelope)
            .expect("Decryption must pass anti-replay and MAC verification");
        assert_eq!(decrypted, wire_payload.as_bytes());

        // 6. Stream Join Enrichment + Forecasting + Anomaly Detection
        let enriched = bloom_join.probe_fact(42);
        assert!(enriched.is_some());

        let v_f64 = v_int as f64;
        forecaster.observe(v_f64);
        let anom = ensemble_detector.observe(v_f64);
        if tick >= 15 {
            assert!(
                !anom.is_anomaly,
                "Nominal grid voltage must not trigger anomaly"
            );
        }

        // 7. Append to Cryptographic Audit Ledger
        audit_ledger.append(
            "grid_ingestor",
            "INGEST_TELEMETRY",
            "iot/stream/power",
            "success",
            1000 + tick,
        );
    }

    // Stage 4: Inject critical grid surge and verify detection + ledger sealing
    let surge_res = ensemble_detector.observe(980.0);
    assert!(
        surge_res.is_anomaly,
        "980V grid surge must trigger ensemble anomaly"
    );
    assert!(audit_ledger.verify_chain());
    let seal = audit_ledger
        .seal_epoch(0, b"grid-audit-key")
        .expect("Epoch seal must succeed");
    assert!(seal.verify_mac(b"grid-audit-key"));
}
