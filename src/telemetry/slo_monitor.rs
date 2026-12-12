//! Industrial SLO / SLI Burn-Rate Monitoring and Error Budget Management Engine.
//!
//! Implements the Google SRE Workbook Chapter 5 multi-window multi-burn-rate alerting
//! pattern with fast-reset capabilities, streaming-specific SLI tracking (Availability,
//! Latency, Watermark Freshness, Completeness), error budget exhaustion forecasting,
//! automated release gate enforcement, and HDR latency percentiles.

use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap, VecDeque};

/// Alert severity classifications compliant with Google SRE incident escalation tiers.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum AlertSeverity {
    /// Service is operating cleanly within agreed error budget objectives.
    Healthy,
    /// Slow burn consuming budget over an extended window (e.g., automated ticket / slack warning).
    WarningSlowBurn,
    /// Fast burn threatening rapid budget depletion (e.g., immediate page to on-call engineers).
    PageFastBurn,
    /// Error budget has been completely exhausted (triggers automatic deployment freezes).
    BudgetExhausted,
}

/// Evaluation report for an individual SLO objective over an active observation window.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SloEvaluation {
    pub slo_name: String,
    pub target_objective: f64,
    pub current_sli: f64,
    pub error_budget_fraction: f64,
    pub error_budget_remaining: f64,
    pub burn_rate: f64,
    pub severity: AlertSeverity,
    pub total_events: u64,
    pub bad_events: u64,
    pub window_ms: u64,
}

impl SloEvaluation {
    /// Returns true if the service is currently meeting or exceeding its SLO objective.
    #[inline]
    pub fn is_healthy(&self) -> bool {
        self.severity == AlertSeverity::Healthy
    }

    /// Returns the fraction of error budget consumed (0.0 = 0% consumed, 1.0 = 100% consumed).
    #[inline]
    pub fn budget_consumed_fraction(&self) -> f64 {
        (1.0 - self.error_budget_remaining).clamp(0.0, 1.0)
    }
}

/// Single-window SLO burn-rate monitor tracking event success rates over a sliding temporal window.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SloBurnRateMonitor {
    pub slo_name: String,
    pub target_objective: f64,
    pub window_ms: u64,
    events: VecDeque<(u64, bool)>,
    total_count: u64,
    failure_count: u64,
}

impl SloBurnRateMonitor {
    /// Error fraction at or above which the error budget is considered fully exhausted (outage).
    const EXHAUSTION_ERROR_FRACTION: f64 = 0.5;

    /// Creates a new SLO burn-rate monitor for a given target objective (e.g., 0.999 for 99.9%)
    /// and evaluation window in milliseconds.
    pub fn new(slo_name: impl Into<String>, target_objective: f64, window_ms: u64) -> Self {
        Self {
            slo_name: slo_name.into(),
            target_objective: target_objective.clamp(0.0, 1.0),
            window_ms,
            events: VecDeque::new(),
            total_count: 0,
            failure_count: 0,
        }
    }

    /// Records an individual event (success or failure) at the given timestamp.
    pub fn record_event(&mut self, timestamp_ms: u64, is_success: bool) {
        self.events.push_back((timestamp_ms, is_success));
        self.total_count += 1;
        if !is_success {
            self.failure_count += 1;
        }
    }

    /// Evicts events older than `now_ms - window_ms`.
    pub fn prune(&mut self, now_ms: u64) {
        let cutoff = now_ms.saturating_sub(self.window_ms);
        while let Some(&(ts, success)) = self.events.front() {
            if ts < cutoff {
                self.events.pop_front();
                self.total_count = self.total_count.saturating_sub(1);
                if !success {
                    self.failure_count = self.failure_count.saturating_sub(1);
                }
            } else {
                break;
            }
        }
    }

    /// Evaluates the current SLI, burn rate, and alert severity.
    pub fn evaluate(&mut self, now_ms: u64) -> SloEvaluation {
        self.prune(now_ms);

        let allowable_error_fraction = (1.0 - self.target_objective).max(1e-9);
        let actual_error_fraction = if self.total_count == 0 {
            0.0
        } else {
            self.failure_count as f64 / self.total_count as f64
        };

        let current_sli = 1.0 - actual_error_fraction;
        let burn_rate = actual_error_fraction / allowable_error_fraction;
        let remaining_budget = (1.0 - (actual_error_fraction / allowable_error_fraction)).max(0.0);

        // The window budget (`remaining_budget`) reaches zero as soon as burn >= 1.0x, so it cannot by
        // itself distinguish slow/fast burn tiers (they would be unreachable). Total exhaustion is
        // therefore reserved for an outage-level error fraction (majority of events failing).
        let severity = if remaining_budget <= 0.0
            && self.total_count > 0
            && actual_error_fraction >= Self::EXHAUSTION_ERROR_FRACTION
        {
            AlertSeverity::BudgetExhausted
        } else if burn_rate >= 14.4 {
            AlertSeverity::PageFastBurn
        } else if burn_rate >= 3.0 {
            AlertSeverity::WarningSlowBurn
        } else {
            AlertSeverity::Healthy
        };

        SloEvaluation {
            slo_name: self.slo_name.clone(),
            target_objective: self.target_objective,
            current_sli,
            error_budget_fraction: allowable_error_fraction,
            error_budget_remaining: remaining_budget,
            burn_rate,
            severity,
            total_events: self.total_count,
            bad_events: self.failure_count,
            window_ms: self.window_ms,
        }
    }

    /// Clears all recorded events from memory.
    pub fn reset(&mut self) {
        self.events.clear();
        self.total_count = 0;
        self.failure_count = 0;
    }
}

// ---------------------------------------------------------------------------
// 1. Multi-Window Multi-Burn-Rate Alerting (Google SRE Workbook Chapter 5)
// ---------------------------------------------------------------------------

/// Configuration for a paired long-window and short-window burn rate alert.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct BurnWindowPair {
    pub name: String,
    pub long_window_ms: u64,
    pub short_window_ms: u64,
    pub burn_rate_threshold: f64,
    pub severity: AlertSeverity,
}

/// The status and evaluation verdict of a multi-window burn rate rule.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct MultiWindowAlertVerdict {
    pub pair_name: String,
    pub firing: bool,
    pub severity: AlertSeverity,
    pub long_window_burn_rate: f64,
    pub short_window_burn_rate: f64,
    pub burn_rate_threshold: f64,
    pub maintenance_suppressed: bool,
    pub message: String,
}

/// Multi-window multi-burn-rate alerting engine based on the Google SRE Workbook.
/// Requires both a long evaluation window and a short confirmation window to exceed
/// the burn rate threshold simultaneously. When an incident is mitigated, the short
/// window quickly drops below the threshold, enabling instant fast reset and eliminating
/// lingering false alarms.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MultiWindowBurnAlert {
    pub slo_name: String,
    pub target_objective: f64,
    pub pairs: Vec<BurnWindowPair>,
    pub maintenance_active: bool,
    events: VecDeque<(u64, bool)>,
    max_history_ms: u64,
}

impl MultiWindowBurnAlert {
    /// Creates a multi-window monitor using standard Google SRE Workbook presets:
    /// - 1h / 5m with burn rate 14.4x (2% budget consumed in 1h -> PageFastBurn)
    /// - 6h / 30m with burn rate 6.0x (5% budget consumed in 6h -> PageFastBurn)
    /// - 24h / 2h with burn rate 3.0x (10% budget consumed in 24h -> WarningSlowBurn)
    /// - 3d / 6h with burn rate 1.0x (10% budget consumed in 3d -> WarningSlowBurn)
    pub fn default_google_sre(slo_name: impl Into<String>, target_objective: f64) -> Self {
        let pairs = vec![
            BurnWindowPair {
                name: "1h_5m_page_fast_burn".to_string(),
                long_window_ms: 3_600_000,
                short_window_ms: 300_000,
                burn_rate_threshold: 14.4,
                severity: AlertSeverity::PageFastBurn,
            },
            BurnWindowPair {
                name: "6h_30m_page_fast_burn".to_string(),
                long_window_ms: 21_600_000,
                short_window_ms: 1_800_000,
                burn_rate_threshold: 6.0,
                severity: AlertSeverity::PageFastBurn,
            },
            BurnWindowPair {
                name: "24h_2h_ticket_slow_burn".to_string(),
                long_window_ms: 86_400_000,
                short_window_ms: 7_200_000,
                burn_rate_threshold: 3.0,
                severity: AlertSeverity::WarningSlowBurn,
            },
            BurnWindowPair {
                name: "3d_6h_ticket_slow_burn".to_string(),
                long_window_ms: 259_200_000,
                short_window_ms: 21_600_000,
                burn_rate_threshold: 1.0,
                severity: AlertSeverity::WarningSlowBurn,
            },
        ];
        Self::new(slo_name, target_objective, pairs)
    }

    /// Creates a multi-window monitor with customized window pairs.
    pub fn new(
        slo_name: impl Into<String>,
        target_objective: f64,
        pairs: Vec<BurnWindowPair>,
    ) -> Self {
        let max_history_ms = pairs
            .iter()
            .map(|p| p.long_window_ms)
            .max()
            .unwrap_or(3_600_000);

        Self {
            slo_name: slo_name.into(),
            target_objective: target_objective.clamp(0.0, 1.0),
            pairs,
            maintenance_active: false,
            events: VecDeque::new(),
            max_history_ms,
        }
    }

    /// Enables or disables maintenance window mode to silence automated paging.
    pub fn set_maintenance_active(&mut self, active: bool) {
        self.maintenance_active = active;
    }

    /// Records an event with timestamp and success status.
    pub fn record_event(&mut self, timestamp_ms: u64, is_success: bool) {
        self.events.push_back((timestamp_ms, is_success));
    }

    /// Evicts events older than the longest configured window.
    pub fn prune(&mut self, now_ms: u64) {
        let cutoff = now_ms.saturating_sub(self.max_history_ms);
        while let Some(&(ts, _)) = self.events.front() {
            if ts < cutoff {
                self.events.pop_front();
            } else {
                break;
            }
        }
    }

    /// Computes total events, failed events, and burn rate for a specific window duration.
    pub fn calculate_window_stats(&self, now_ms: u64, window_ms: u64) -> (u64, u64, f64) {
        let cutoff = now_ms.saturating_sub(window_ms);
        let mut total = 0u64;
        let mut failed = 0u64;

        for &(ts, success) in self.events.iter().rev() {
            if ts < cutoff {
                break;
            }
            total += 1;
            if !success {
                failed += 1;
            }
        }

        if total == 0 {
            return (0, 0, 0.0);
        }

        let allowable_error = (1.0 - self.target_objective).max(1e-9);
        let actual_error = failed as f64 / total as f64;
        let burn_rate = actual_error / allowable_error;

        (total, failed, burn_rate)
    }

    /// Evaluates all configured multi-window pairs.
    pub fn evaluate(&mut self, now_ms: u64) -> Vec<MultiWindowAlertVerdict> {
        self.prune(now_ms);

        let mut verdicts = Vec::with_capacity(self.pairs.len());

        for pair in &self.pairs {
            let (_, _, long_burn) = self.calculate_window_stats(now_ms, pair.long_window_ms);
            let (_, _, short_burn) = self.calculate_window_stats(now_ms, pair.short_window_ms);

            let criteria_met =
                long_burn >= pair.burn_rate_threshold && short_burn >= pair.burn_rate_threshold;

            let firing = criteria_met && !self.maintenance_active;

            let message = if self.maintenance_active && criteria_met {
                format!(
                    "Alert suppressed by maintenance window (long={:.2}x, short={:.2}x, threshold={:.2}x)",
                    long_burn, short_burn, pair.burn_rate_threshold
                )
            } else if firing {
                format!(
                    "CRITICAL: Both long window ({:.2}x) and short window ({:.2}x) exceed threshold {:.2}x",
                    long_burn, short_burn, pair.burn_rate_threshold
                )
            } else if long_burn >= pair.burn_rate_threshold && short_burn < pair.burn_rate_threshold
            {
                format!(
                    "FAST RESET: Long window still elevated ({:.2}x), but short window recovered ({:.2}x < {:.2}x)",
                    long_burn, short_burn, pair.burn_rate_threshold
                )
            } else {
                format!(
                    "Healthy: Burn rate within limits (long={:.2}x, short={:.2}x)",
                    long_burn, short_burn
                )
            };

            verdicts.push(MultiWindowAlertVerdict {
                pair_name: pair.name.clone(),
                firing,
                severity: if firing {
                    pair.severity
                } else {
                    AlertSeverity::Healthy
                },
                long_window_burn_rate: long_burn,
                short_window_burn_rate: short_burn,
                burn_rate_threshold: pair.burn_rate_threshold,
                maintenance_suppressed: self.maintenance_active && criteria_met,
                message,
            });
        }

        verdicts
    }

    /// Returns true if any configured alert rule is actively firing.
    pub fn is_any_firing(&mut self, now_ms: u64) -> bool {
        self.evaluate(now_ms).iter().any(|v| v.firing)
    }

    /// Returns the highest active alert severity across all window pairs.
    pub fn highest_active_severity(&mut self, now_ms: u64) -> AlertSeverity {
        let verdicts = self.evaluate(now_ms);
        if verdicts
            .iter()
            .any(|v| v.firing && v.severity == AlertSeverity::PageFastBurn)
        {
            AlertSeverity::PageFastBurn
        } else if verdicts
            .iter()
            .any(|v| v.firing && v.severity == AlertSeverity::WarningSlowBurn)
        {
            AlertSeverity::WarningSlowBurn
        } else {
            AlertSeverity::Healthy
        }
    }
}

// ---------------------------------------------------------------------------
// 2. Composite Streaming SLI Suite (Availability, Latency, Freshness, Completeness)
// ---------------------------------------------------------------------------

/// Individual streaming telemetry observation.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StreamingSample {
    pub timestamp_ms: u64,
    pub latency_ms: u64,
    pub watermark_ms: u64,
    pub is_success: bool,
    pub is_late_drop: bool,
}

/// Target thresholds for 4 simultaneous streaming SLIs.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct StreamingSliTargets {
    /// Fraction of successfully processed events without errors (e.g. 0.999).
    pub target_availability: f64,
    /// Fraction of events completed within max latency budget (e.g. 0.990).
    pub target_latency_fraction: f64,
    /// Maximum allowable latency in milliseconds (L_max, e.g. 150ms).
    pub max_latency_threshold_ms: u64,
    /// Fraction of events where watermark lag is within bounds (e.g. 0.995).
    pub target_freshness_fraction: f64,
    /// Maximum allowable watermark lag in milliseconds (F_max, e.g. 5000ms).
    pub max_watermark_lag_ms: u64,
    /// Fraction of events processed on-time without late drop (e.g. 0.9999).
    pub target_completeness: f64,
}

impl Default for StreamingSliTargets {
    fn default() -> Self {
        Self {
            target_availability: 0.999,
            target_latency_fraction: 0.99,
            max_latency_threshold_ms: 200,
            target_freshness_fraction: 0.995,
            max_watermark_lag_ms: 5000,
            target_completeness: 0.9999,
        }
    }
}

/// Evaluation report covering all 4 streaming SLI dimensions.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct StreamingSliReport {
    pub total_samples: u64,
    pub availability_ratio: f64,
    pub availability_compliant: bool,
    pub latency_ratio: f64,
    pub latency_compliant: bool,
    pub freshness_ratio: f64,
    pub freshness_compliant: bool,
    pub completeness_ratio: f64,
    pub completeness_compliant: bool,
    pub all_compliant: bool,
    pub window_ms: u64,
}

/// Composite tracker continuously evaluating Availability, Latency, Freshness, and Completeness.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StreamingSliSuite {
    pub targets: StreamingSliTargets,
    pub window_ms: u64,
    samples: VecDeque<StreamingSample>,
}

impl StreamingSliSuite {
    pub fn new(targets: StreamingSliTargets, window_ms: u64) -> Self {
        Self {
            targets,
            window_ms,
            samples: VecDeque::new(),
        }
    }

    /// Records a multi-dimensional event observation.
    pub fn record(
        &mut self,
        timestamp_ms: u64,
        latency_ms: u64,
        watermark_ms: u64,
        is_success: bool,
        is_late_drop: bool,
    ) {
        self.samples.push_back(StreamingSample {
            timestamp_ms,
            latency_ms,
            watermark_ms,
            is_success,
            is_late_drop,
        });
    }

    /// Evicts samples older than the sliding window.
    pub fn prune(&mut self, now_ms: u64) {
        let cutoff = now_ms.saturating_sub(self.window_ms);
        while let Some(s) = self.samples.front() {
            if s.timestamp_ms < cutoff {
                self.samples.pop_front();
            } else {
                break;
            }
        }
    }

    /// Evaluates the 4 streaming SLIs against target thresholds.
    pub fn evaluate(&mut self, now_ms: u64) -> StreamingSliReport {
        self.prune(now_ms);

        let total = self.samples.len() as u64;
        if total == 0 {
            return StreamingSliReport {
                total_samples: 0,
                availability_ratio: 1.0,
                availability_compliant: true,
                latency_ratio: 1.0,
                latency_compliant: true,
                freshness_ratio: 1.0,
                freshness_compliant: true,
                completeness_ratio: 1.0,
                completeness_compliant: true,
                all_compliant: true,
                window_ms: self.window_ms,
            };
        }

        let mut success_count = 0u64;
        let mut latency_ok_count = 0u64;
        let mut freshness_ok_count = 0u64;
        let mut on_time_count = 0u64;

        for s in &self.samples {
            if s.is_success {
                success_count += 1;
            }
            if s.latency_ms <= self.targets.max_latency_threshold_ms {
                latency_ok_count += 1;
            }
            let watermark_lag = s.timestamp_ms.saturating_sub(s.watermark_ms);
            if watermark_lag <= self.targets.max_watermark_lag_ms {
                freshness_ok_count += 1;
            }
            if !s.is_late_drop {
                on_time_count += 1;
            }
        }

        let availability_ratio = success_count as f64 / total as f64;
        let latency_ratio = latency_ok_count as f64 / total as f64;
        let freshness_ratio = freshness_ok_count as f64 / total as f64;
        let completeness_ratio = on_time_count as f64 / total as f64;

        let availability_compliant = availability_ratio >= self.targets.target_availability;
        let latency_compliant = latency_ratio >= self.targets.target_latency_fraction;
        let freshness_compliant = freshness_ratio >= self.targets.target_freshness_fraction;
        let completeness_compliant = completeness_ratio >= self.targets.target_completeness;

        let all_compliant = availability_compliant
            && latency_compliant
            && freshness_compliant
            && completeness_compliant;

        StreamingSliReport {
            total_samples: total,
            availability_ratio,
            availability_compliant,
            latency_ratio,
            latency_compliant,
            freshness_ratio,
            freshness_compliant,
            completeness_ratio,
            completeness_compliant,
            all_compliant,
            window_ms: self.window_ms,
        }
    }
}

// ---------------------------------------------------------------------------
// 3. Error Budget Exhaustion Forecast & Automated Release Gate Policy
// ---------------------------------------------------------------------------

/// Verdict returned by automated CI/CD deployment release gates.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum ReleaseGateVerdict {
    /// Safe to release new versions into production.
    Approved {
        remaining_budget_pct: u8,
        current_burn_rate_x10: u32,
    },
    /// Deployment halted to prevent further error budget depletion.
    FrozenByErrorBudget {
        reason: String,
        remaining_budget_pct: u8,
        current_burn_rate_x10: u32,
    },
}

impl ReleaseGateVerdict {
    #[inline]
    pub fn is_approved(&self) -> bool {
        matches!(self, ReleaseGateVerdict::Approved { .. })
    }

    #[inline]
    pub fn is_frozen(&self) -> bool {
        matches!(self, ReleaseGateVerdict::FrozenByErrorBudget { .. })
    }
}

/// Predicts milliseconds until total error budget exhaustion given current remaining budget fraction,
/// current burn rate, and the nominal budget cycle period (e.g. 30 days = 2,592,000,000 ms).
///
/// Returns:
/// - `Some(0)` if budget is already exhausted (<= 0.0).
/// - `None` if burn rate is <= 0.0 (no errors occurring, will never exhaust).
/// - `Some(ms)` predicted time to exhaustion.
pub fn time_to_exhaustion_ms(
    remaining_budget_fraction: f64,
    burn_rate: f64,
    budget_period_ms: u64,
) -> Option<u64> {
    if remaining_budget_fraction <= 0.0 {
        return Some(0);
    }
    if burn_rate <= 0.0 {
        return None;
    }
    let remaining_time_f64 = (remaining_budget_fraction * budget_period_ms as f64) / burn_rate;
    if remaining_time_f64 > u64::MAX as f64 {
        Some(u64::MAX)
    } else {
        Some(remaining_time_f64.round() as u64)
    }
}

/// Policy governing release approval or automated freezing based on error budget health.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ReleaseGatePolicy {
    pub min_budget_remaining_pct: f64,
    pub max_allowed_burn_rate: f64,
    pub require_all_sli_compliant: bool,
}

impl ReleaseGatePolicy {
    pub fn default_strict() -> Self {
        Self {
            min_budget_remaining_pct: 20.0,
            max_allowed_burn_rate: 2.0,
            require_all_sli_compliant: true,
        }
    }

    /// Evaluates whether a production release should be approved or frozen.
    pub fn evaluate(
        &self,
        remaining_budget_fraction: f64,
        burn_rate: f64,
        streaming_slis_ok: bool,
    ) -> ReleaseGateVerdict {
        let budget_pct = (remaining_budget_fraction * 100.0).clamp(0.0, 100.0);
        let burn_x10 = (burn_rate * 10.0).max(0.0).round() as u32;

        if budget_pct < self.min_budget_remaining_pct {
            return ReleaseGateVerdict::FrozenByErrorBudget {
                reason: format!(
                    "Remaining error budget {:.1}% is below safety threshold {:.1}%",
                    budget_pct, self.min_budget_remaining_pct
                ),
                remaining_budget_pct: budget_pct.round() as u8,
                current_burn_rate_x10: burn_x10,
            };
        }

        if burn_rate > self.max_allowed_burn_rate {
            return ReleaseGateVerdict::FrozenByErrorBudget {
                reason: format!(
                    "Active burn rate {:.2}x exceeds maximum tolerable rate {:.2}x",
                    burn_rate, self.max_allowed_burn_rate
                ),
                remaining_budget_pct: budget_pct.round() as u8,
                current_burn_rate_x10: burn_x10,
            };
        }

        if self.require_all_sli_compliant && !streaming_slis_ok {
            return ReleaseGateVerdict::FrozenByErrorBudget {
                reason: "Active streaming SLI degradation detected".to_string(),
                remaining_budget_pct: budget_pct.round() as u8,
                current_burn_rate_x10: burn_x10,
            };
        }

        ReleaseGateVerdict::Approved {
            remaining_budget_pct: budget_pct.round() as u8,
            current_burn_rate_x10: burn_x10,
        }
    }
}

// ---------------------------------------------------------------------------
// 4. Integrated High Dynamic Range (HDR) Latency Histogram (p50..p99.9)
// ---------------------------------------------------------------------------

/// Calculated percentile summary for latency distribution analysis.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct HdrPercentiles {
    pub p50: u64,
    pub p90: u64,
    pub p95: u64,
    pub p99: u64,
    pub p999: u64,
    pub min: u64,
    pub max: u64,
    pub mean: f64,
    pub count: u64,
}

/// High-resolution latency histogram computing exact percentiles without external dependencies.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct HdrLatencyHistogram {
    counts: BTreeMap<u64, u64>,
    total_count: u64,
    sum_ms: u128,
    min_ms: u64,
    max_ms: u64,
}

impl HdrLatencyHistogram {
    pub fn new() -> Self {
        Self {
            counts: BTreeMap::new(),
            total_count: 0,
            sum_ms: 0,
            min_ms: u64::MAX,
            max_ms: 0,
        }
    }

    /// Records a single latency sample in milliseconds.
    pub fn record(&mut self, latency_ms: u64) {
        self.record_n(latency_ms, 1);
    }

    /// Records multiple occurrences of a latency sample.
    pub fn record_n(&mut self, latency_ms: u64, count: u64) {
        if count == 0 {
            return;
        }
        *self.counts.entry(latency_ms).or_insert(0) += count;
        self.total_count += count;
        self.sum_ms += latency_ms as u128 * count as u128;
        if latency_ms < self.min_ms {
            self.min_ms = latency_ms;
        }
        if latency_ms > self.max_ms {
            self.max_ms = latency_ms;
        }
    }

    #[inline]
    pub fn count(&self) -> u64 {
        self.total_count
    }

    #[inline]
    pub fn min(&self) -> Option<u64> {
        if self.total_count == 0 {
            None
        } else {
            Some(self.min_ms)
        }
    }

    #[inline]
    pub fn max(&self) -> Option<u64> {
        if self.total_count == 0 {
            None
        } else {
            Some(self.max_ms)
        }
    }

    #[inline]
    pub fn mean(&self) -> f64 {
        if self.total_count == 0 {
            0.0
        } else {
            self.sum_ms as f64 / self.total_count as f64
        }
    }

    /// Computes the value at percentile `p` (in range [0.0, 100.0]).
    pub fn percentile(&self, p: f64) -> u64 {
        if self.total_count == 0 {
            return 0;
        }
        let p_clamped = p.clamp(0.0, 100.0);
        let rank = ((p_clamped / 100.0) * self.total_count as f64).ceil() as u64;
        let target_rank = rank.max(1);

        let mut accumulated = 0u64;
        for (&val, &count) in &self.counts {
            accumulated += count;
            if accumulated >= target_rank {
                return val;
            }
        }
        self.max_ms
    }

    #[inline]
    pub fn p50(&self) -> u64 {
        self.percentile(50.0)
    }

    #[inline]
    pub fn p90(&self) -> u64 {
        self.percentile(90.0)
    }

    #[inline]
    pub fn p95(&self) -> u64 {
        self.percentile(95.0)
    }

    #[inline]
    pub fn p99(&self) -> u64 {
        self.percentile(99.0)
    }

    #[inline]
    pub fn p999(&self) -> u64 {
        self.percentile(99.9)
    }

    /// Computes full percentile statistics summary.
    pub fn percentiles(&self) -> HdrPercentiles {
        HdrPercentiles {
            p50: self.p50(),
            p90: self.p90(),
            p95: self.p95(),
            p99: self.p99(),
            p999: self.p999(),
            min: self.min().unwrap_or(0),
            max: self.max().unwrap_or(0),
            mean: self.mean(),
            count: self.total_count,
        }
    }

    /// Resets all accumulated histogram buckets.
    pub fn clear(&mut self) {
        self.counts.clear();
        self.total_count = 0;
        self.sum_ms = 0;
        self.min_ms = u64::MAX;
        self.max_ms = 0;
    }
}

// ---------------------------------------------------------------------------
// 5. Centralized Multi-SLO Telemetry Registry
// ---------------------------------------------------------------------------

/// Central telemetry registry managing monitors, multi-window rules, streaming suites, and histograms.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct SloRegistry {
    pub monitors: HashMap<String, SloBurnRateMonitor>,
    pub multi_window_alerts: HashMap<String, MultiWindowBurnAlert>,
    pub streaming_suites: HashMap<String, StreamingSliSuite>,
    pub histograms: HashMap<String, HdrLatencyHistogram>,
}

impl SloRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn register_monitor(&mut self, monitor: SloBurnRateMonitor) {
        self.monitors.insert(monitor.slo_name.clone(), monitor);
    }

    pub fn register_multi_window(&mut self, alert: MultiWindowBurnAlert) {
        self.multi_window_alerts
            .insert(alert.slo_name.clone(), alert);
    }

    pub fn register_streaming_suite(&mut self, name: impl Into<String>, suite: StreamingSliSuite) {
        self.streaming_suites.insert(name.into(), suite);
    }

    pub fn register_histogram(&mut self, name: impl Into<String>, hist: HdrLatencyHistogram) {
        self.histograms.insert(name.into(), hist);
    }

    pub fn record_event(&mut self, slo_name: &str, timestamp_ms: u64, is_success: bool) {
        if let Some(m) = self.monitors.get_mut(slo_name) {
            m.record_event(timestamp_ms, is_success);
        }
        if let Some(m) = self.multi_window_alerts.get_mut(slo_name) {
            m.record_event(timestamp_ms, is_success);
        }
    }

    pub fn evaluate_all_monitors(&mut self, now_ms: u64) -> HashMap<String, SloEvaluation> {
        let mut results = HashMap::new();
        for (name, monitor) in &mut self.monitors {
            results.insert(name.clone(), monitor.evaluate(now_ms));
        }
        results
    }
}

// ---------------------------------------------------------------------------
// Unit Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_slo_burn_rate_monitor_healthy() {
        let mut monitor = SloBurnRateMonitor::new("ingestion_pipeline", 0.999, 60_000);
        for i in 0..1000 {
            monitor.record_event(1000 + i, true);
        }

        let eval = monitor.evaluate(2000);
        assert_eq!(eval.slo_name, "ingestion_pipeline");
        assert_eq!(eval.severity, AlertSeverity::Healthy);
        assert!(eval.is_healthy());
        assert!((eval.current_sli - 1.0).abs() < 1e-6);
        assert_eq!(eval.burn_rate, 0.0);
        assert_eq!(eval.total_events, 1000);
        assert_eq!(eval.bad_events, 0);
    }

    #[test]
    fn test_slo_burn_rate_monitor_warning_and_exhaustion() {
        let mut monitor = SloBurnRateMonitor::new("order_processing", 0.990, 60_000);
        // 96 successes, 4 failures -> error rate 4.0%
        // Allowable error is 1.0% -> burn rate is 4.0x -> WarningSlowBurn (>= 3.0x)
        for i in 0..96 {
            monitor.record_event(1000 + i, true);
        }
        for i in 0..4 {
            monitor.record_event(2000 + i, false);
        }

        let eval = monitor.evaluate(3000);
        assert_eq!(eval.severity, AlertSeverity::WarningSlowBurn);
        assert!((eval.burn_rate - 4.0).abs() < 1e-2);

        // Add 100 more failures -> error rate explodes, budget fully depleted
        for i in 0..100 {
            monitor.record_event(3000 + i, false);
        }
        let eval_exhausted = monitor.evaluate(4000);
        assert_eq!(eval_exhausted.severity, AlertSeverity::BudgetExhausted);
        assert_eq!(eval_exhausted.error_budget_remaining, 0.0);
    }

    #[test]
    fn test_multi_window_alert_firing() {
        let mut alert = MultiWindowBurnAlert::default_google_sre("stream_sink", 0.990);
        let now_ms = 300_000; // 5 minutes in

        // Inject 20 failures out of 100 events (20% error rate).
        // Target objective is 99.0% -> allowable error is 1.0%.
        // Burn rate = 20.0x, which exceeds 14.4x for the 1h/5m pair.
        for i in 0..80 {
            alert.record_event(now_ms - 200_000 + i, true);
        }
        for i in 0..20 {
            alert.record_event(now_ms - 100_000 + i, false);
        }

        let verdicts = alert.evaluate(now_ms);
        let fast_burn_verdict = verdicts
            .iter()
            .find(|v| v.pair_name == "1h_5m_page_fast_burn")
            .expect("pair must exist");

        assert!(fast_burn_verdict.firing);
        assert_eq!(fast_burn_verdict.severity, AlertSeverity::PageFastBurn);
        assert!(fast_burn_verdict.long_window_burn_rate >= 14.4);
        assert!(fast_burn_verdict.short_window_burn_rate >= 14.4);
        assert!(alert.is_any_firing(now_ms));
    }

    #[test]
    fn test_multi_window_fast_reset() {
        let mut alert = MultiWindowBurnAlert::default_google_sre("stream_sink", 0.990);

        // Step 1: Incident at T=300_000 (5m) -> 20% error rate causes firing
        // 80 failures out of 100 events. After step 2 the long window holds 80/400 = 20% errors
        // (20x >= 14.4x), so it stays elevated while the short window recovers. (The previous
        // 20/400 = 5x was below the threshold, so the long window was no longer "elevated".)
        for i in 0..20 {
            alert.record_event(100_000 + i, true);
        }
        for i in 0..80 {
            alert.record_event(200_000 + i, false);
        }
        assert!(alert.is_any_firing(300_000));

        // Step 2: Problem mitigated! T=600_000 (5 minutes later).
        // Inject 300 clean successful events in the last 5 minutes.
        for i in 0..300 {
            alert.record_event(350_000 + i * 500, true);
        }

        let verdicts = alert.evaluate(600_000);
        let fast_burn = verdicts
            .iter()
            .find(|v| v.pair_name == "1h_5m_page_fast_burn")
            .unwrap();

        // FAST RESET VERIFICATION:
        // Even though long window (1h) still contains the past 20 failures,
        // short window (last 5m) has 0% error rate (< 14.4x), so the alert MUST NOT fire!
        assert!(!fast_burn.firing);
        assert_eq!(fast_burn.short_window_burn_rate, 0.0);
        assert!(fast_burn.message.contains("FAST RESET"));
    }

    #[test]
    fn test_multi_window_maintenance_window_suppression() {
        let mut alert = MultiWindowBurnAlert::default_google_sre("stream_sink", 0.990);
        alert.set_maintenance_active(true);

        // High failure rate that would normally page
        for i in 0..50 {
            alert.record_event(100_000 + i, false);
        }

        let verdicts = alert.evaluate(300_000);
        for v in &verdicts {
            assert!(!v.firing);
            if v.long_window_burn_rate >= v.burn_rate_threshold {
                assert!(v.maintenance_suppressed);
            }
        }
        assert!(!alert.is_any_firing(300_000));
    }

    #[test]
    fn test_streaming_sli_availability() {
        let targets = StreamingSliTargets {
            target_availability: 0.990,
            ..Default::default()
        };
        let mut suite = StreamingSliSuite::new(targets, 60_000);

        // 995 success, 5 failures = 99.5% availability >= 99.0%
        for i in 0..995 {
            suite.record(1000 + i, 10, 1000 + i, true, false);
        }
        for i in 0..5 {
            suite.record(2000 + i, 10, 2000 + i, false, false);
        }

        let report = suite.evaluate(5000);
        assert_eq!(report.total_samples, 1000);
        assert!((report.availability_ratio - 0.995).abs() < 1e-6);
        assert!(report.availability_compliant);
    }

    #[test]
    fn test_streaming_sli_latency_threshold() {
        let targets = StreamingSliTargets {
            target_latency_fraction: 0.95,
            max_latency_threshold_ms: 100,
            ..Default::default()
        };
        let mut suite = StreamingSliSuite::new(targets, 60_000);

        // 96 events with 50ms (OK), 4 events with 150ms (exceeds) -> 96% OK >= 95%
        for i in 0..96 {
            suite.record(1000 + i, 50, 1000 + i, true, false);
        }
        for i in 0..4 {
            suite.record(2000 + i, 150, 2000 + i, true, false);
        }

        let report = suite.evaluate(5000);
        assert_eq!(report.latency_ratio, 0.96);
        assert!(report.latency_compliant);
    }

    #[test]
    fn test_streaming_sli_watermark_freshness() {
        let targets = StreamingSliTargets {
            target_freshness_fraction: 0.90,
            max_watermark_lag_ms: 2000,
            ..Default::default()
        };
        let mut suite = StreamingSliSuite::new(targets, 60_000);

        // 9 events with 1000ms lag (<= 2000ms), 1 event with 4000ms lag (> 2000ms)
        for i in 0..9 {
            suite.record(5000 + i, 20, 4000 + i, true, false);
        }
        suite.record(6000, 20, 2000, true, false);

        let report = suite.evaluate(7000);
        assert_eq!(report.freshness_ratio, 0.90);
        assert!(report.freshness_compliant);
    }

    #[test]
    fn test_streaming_sli_completeness() {
        let targets = StreamingSliTargets {
            target_completeness: 0.99,
            ..Default::default()
        };
        let mut suite = StreamingSliSuite::new(targets, 60_000);

        // 99 on-time events, 1 late drop = 99.0% completeness
        for i in 0..99 {
            suite.record(1000 + i, 20, 1000 + i, true, false);
        }
        suite.record(2000, 20, 1000, true, true);

        let report = suite.evaluate(5000);
        assert_eq!(report.completeness_ratio, 0.99);
        assert!(report.completeness_compliant);
    }

    #[test]
    fn test_streaming_sli_suite_composite_evaluation() {
        let targets = StreamingSliTargets::default();
        let mut suite = StreamingSliSuite::new(targets, 60_000);

        for i in 0..500 {
            suite.record(1000 + i, 50, 1000 + i, true, false);
        }

        let report_clean = suite.evaluate(2000);
        assert!(report_clean.all_compliant);

        // Introduce late drops violating completeness
        for i in 0..50 {
            suite.record(2000 + i, 50, 1000 + i, true, true);
        }

        let report_degraded = suite.evaluate(3000);
        assert!(!report_degraded.completeness_compliant);
        assert!(!report_degraded.all_compliant);
    }

    #[test]
    fn test_time_to_exhaustion_prediction() {
        let period_ms = 30 * 24 * 3600 * 1000; // 30 days in ms = 2,592,000,000

        // Remaining 100% budget at 1.0x burn rate -> exactly 30 days
        let t1 = time_to_exhaustion_ms(1.0, 1.0, period_ms);
        assert_eq!(t1, Some(period_ms));

        // Remaining 50% budget at 2.0x burn rate -> 25% of period = 648,000,000 ms
        let t2 = time_to_exhaustion_ms(0.5, 2.0, period_ms);
        assert_eq!(t2, Some(648_000_000));

        // Budget already exhausted -> Some(0)
        let t3 = time_to_exhaustion_ms(0.0, 5.0, period_ms);
        assert_eq!(t3, Some(0));

        // Zero burn rate (no errors) -> None (never exhausts)
        let t4 = time_to_exhaustion_ms(0.8, 0.0, period_ms);
        assert_eq!(t4, None);
    }

    #[test]
    fn test_release_gate_approved() {
        let policy = ReleaseGatePolicy::default_strict();
        // 75% budget remaining, 0.8x burn rate, streaming SLIs healthy
        let verdict = policy.evaluate(0.75, 0.8, true);

        assert!(verdict.is_approved());
        assert!(!verdict.is_frozen());
        assert_eq!(
            verdict,
            ReleaseGateVerdict::Approved {
                remaining_budget_pct: 75,
                current_burn_rate_x10: 8,
            }
        );
    }

    #[test]
    fn test_release_gate_frozen() {
        let policy = ReleaseGatePolicy::default_strict();

        // Case 1: Budget depleted below min_budget_remaining_pct (15% < 20%)
        let v1 = policy.evaluate(0.15, 1.0, true);
        assert!(v1.is_frozen());
        if let ReleaseGateVerdict::FrozenByErrorBudget { reason, .. } = v1 {
            assert!(reason.contains("below safety threshold"));
        } else {
            panic!("Expected FrozenByErrorBudget");
        }

        // Case 2: Burn rate exceeds max_allowed_burn_rate (3.5x > 2.0x)
        let v2 = policy.evaluate(0.80, 3.5, true);
        assert!(v2.is_frozen());
        if let ReleaseGateVerdict::FrozenByErrorBudget { reason, .. } = v2 {
            assert!(reason.contains("exceeds maximum tolerable rate"));
        } else {
            panic!("Expected FrozenByErrorBudget");
        }

        // Case 3: Streaming SLIs degraded
        let v3 = policy.evaluate(0.80, 1.0, false);
        assert!(v3.is_frozen());
        if let ReleaseGateVerdict::FrozenByErrorBudget { reason, .. } = v3 {
            assert!(reason.contains("streaming SLI degradation"));
        } else {
            panic!("Expected FrozenByErrorBudget");
        }
    }

    #[test]
    fn test_hdr_latency_histogram_percentiles() {
        let mut hist = HdrLatencyHistogram::new();
        // Distribution of 1000 measurements:
        // - 500 samples of 10ms
        // - 400 samples of 50ms
        // - 50 samples of 100ms
        // - 40 samples of 200ms
        // - 10 samples of 500ms
        hist.record_n(10, 500);
        hist.record_n(50, 400);
        hist.record_n(100, 50);
        hist.record_n(200, 40);
        hist.record_n(500, 10);

        assert_eq!(hist.count(), 1000);
        assert_eq!(hist.min(), Some(10));
        assert_eq!(hist.max(), Some(500));

        // p50 is within the first 500 items -> 10ms
        assert_eq!(hist.p50(), 10);
        // p90 (rank 900) is within the 400 items at 50ms -> 50ms
        assert_eq!(hist.p90(), 50);
        // p95 (rank 950) reaches the 100ms group -> 100ms
        assert_eq!(hist.p95(), 100);
        // p99 (rank 990) reaches the 200ms group -> 200ms
        assert_eq!(hist.p99(), 200);
        // p99.9 (rank 999) reaches the 500ms group -> 500ms
        assert_eq!(hist.p999(), 500);

        let p_summary = hist.percentiles();
        assert_eq!(p_summary.p99, 200);
        assert_eq!(p_summary.count, 1000);

        hist.clear();
        assert_eq!(hist.count(), 0);
        assert_eq!(hist.min(), None);
        assert_eq!(hist.max(), None);
    }
}
