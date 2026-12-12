//! Industrial-grade streaming time-series forecasting engine.
//!
//! Provides real-time adaptive forecasting algorithms for streaming metrics:
//! - Classic Holt-Winters Exponential Smoothing (Additive & Multiplicative)
//! - Damped-trend Holt-Winters ($\phi \in (0, 1]$) for long-horizon stability
//! - Online Distribution-Free Conformal Prediction Intervals
//! - Recursive Least Squares AR(p) with Kalman update & Sherman-Morrison-Woodbury
//! - Online Additive/Multiplicative Seasonal Decomposition
//! - Industrial Accuracy Evaluation Metrics (RMSE, MAPE, sMAPE, MASE, Theil's U)

use serde::{Deserialize, Serialize};
use std::collections::VecDeque;

/// Type of seasonal variation in Holt-Winters and decomposition models.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum SeasonalType {
    Additive,
    Multiplicative,
}

/// Comprehensive tracking metrics for time-series forecast accuracy.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ForecastMetrics {
    /// Root Mean Squared Error.
    pub rmse: f64,
    /// Mean Absolute Percentage Error (expressed in percentage: 0.0 - 100.0+).
    pub mape: f64,
    /// Symmetric Mean Absolute Percentage Error (bounded in [0.0, 200.0]%).
    pub smape: f64,
    /// Mean Absolute Scaled Error relative to in-sample naive 1-step random walk.
    pub mase: f64,
    /// Theil's U statistic (relative to naive persistent model; U < 1 indicates outperformance).
    pub theils_u: f64,
    /// Total number of evaluated observations.
    pub count: usize,

    sum_squared_error: f64,
    sum_abs_error: f64,
    sum_abs_pct_error: f64,
    sum_smape_terms: f64,
    sum_naive_abs_diff: f64,
    sum_squared_naive_error: f64,
    last_actual: Option<f64>,
}

impl Default for ForecastMetrics {
    fn default() -> Self {
        Self::new()
    }
}

impl ForecastMetrics {
    /// Initialize fresh metrics accumulators.
    #[must_use]
    pub fn new() -> Self {
        Self {
            rmse: 0.0,
            mape: 0.0,
            smape: 0.0,
            mase: 0.0,
            theils_u: 0.0,
            count: 0,
            sum_squared_error: 0.0,
            sum_abs_error: 0.0,
            sum_abs_pct_error: 0.0,
            sum_smape_terms: 0.0,
            sum_naive_abs_diff: 0.0,
            sum_squared_naive_error: 0.0,
            last_actual: None,
        }
    }

    /// Ingest a single (actual, predicted) observation pair and refresh metrics online.
    pub fn update(&mut self, actual: f64, predicted: f64) {
        let err = actual - predicted;
        let abs_err = err.abs();

        self.count += 1;
        self.sum_squared_error += err * err;
        self.sum_abs_error += abs_err;

        // MAPE with division by zero avoidance
        let denom_mape = actual.abs();
        if denom_mape > 1e-9 {
            self.sum_abs_pct_error += (abs_err / denom_mape) * 100.0;
        }

        // sMAPE term: 200 * |actual - predicted| / (|actual| + |predicted|)
        let denom_smape = actual.abs() + predicted.abs();
        if denom_smape > 1e-9 {
            self.sum_smape_terms += (2.0 * abs_err / denom_smape) * 100.0;
        }

        // Naive 1-step baseline comparison for MASE & Theil's U
        if let Some(prev) = self.last_actual {
            let naive_diff = (actual - prev).abs();
            self.sum_naive_abs_diff += naive_diff;
            let naive_sq = (actual - prev) * (actual - prev);
            self.sum_squared_naive_error += naive_sq;
        }
        self.last_actual = Some(actual);

        let n = self.count as f64;
        self.rmse = (self.sum_squared_error / n).sqrt();
        self.mape = self.sum_abs_pct_error / n;
        self.smape = self.sum_smape_terms / n;

        // MASE calculation
        if self.count > 1 && self.sum_naive_abs_diff > 1e-9 {
            let mae = self.sum_abs_error / n;
            let scale = self.sum_naive_abs_diff / (n - 1.0);
            self.mase = mae / scale;
        } else {
            self.mase = 0.0;
        }

        // Theil's U2 statistic
        if self.sum_squared_naive_error > 1e-9 {
            self.theils_u = (self.sum_squared_error / self.sum_squared_naive_error).sqrt();
        } else {
            self.theils_u = 0.0;
        }
    }

    /// Current Root Mean Squared Error.
    #[must_use]
    pub fn rmse(&self) -> f64 {
        self.rmse
    }

    /// Current Mean Absolute Percentage Error.
    #[must_use]
    pub fn mape(&self) -> f64 {
        self.mape
    }

    /// Current Symmetric Mean Absolute Percentage Error.
    #[must_use]
    pub fn smape(&self) -> f64 {
        self.smape
    }

    /// Current Mean Absolute Scaled Error.
    #[must_use]
    pub fn mase(&self) -> f64 {
        self.mase
    }

    /// Current Theil's U statistic.
    #[must_use]
    pub fn theils_u(&self) -> f64 {
        self.theils_u
    }

    /// Reset all metrics.
    pub fn reset(&mut self) {
        *self = Self::new();
    }
}

/// Standard triple-exponential smoothing (Holt-Winters) forecaster with additive seasonality.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HoltWintersForecaster {
    period: usize,
    alpha: f64,
    beta: f64,
    gamma: f64,
    level: f64,
    trend: f64,
    seasonals: Vec<f64>,
    pub metrics: ForecastMetrics,
    step: usize,
    warmup_buffer: Vec<f64>,
    initialized: bool,
}

impl HoltWintersForecaster {
    /// Creates a new Holt-Winters forecaster.
    ///
    /// # Arguments
    /// * `period` - Seasonal periodicity (e.g., 24 for hourly data with daily cycle).
    /// * `alpha` - Smoothing factor for level ($\alpha \in (0, 1]$).
    /// * `beta` - Smoothing factor for trend ($\beta \in [0, 1]$).
    /// * `gamma` - Smoothing factor for seasonality ($\gamma \in [0, 1]$).
    #[must_use]
    pub fn new(period: usize, alpha: f64, beta: f64, gamma: f64) -> Self {
        let safe_period = period.max(2);
        Self {
            period: safe_period,
            alpha: alpha.clamp(0.001, 1.0),
            beta: beta.clamp(0.0, 1.0),
            gamma: gamma.clamp(0.0, 1.0),
            level: 0.0,
            trend: 0.0,
            seasonals: vec![0.0; safe_period],
            metrics: ForecastMetrics::new(),
            step: 0,
            warmup_buffer: Vec::with_capacity(safe_period * 2),
            initialized: false,
        }
    }

    /// Ingest a new point observation into the streaming model.
    ///
    /// Computes the 1-step-ahead prediction, updates internal level, trend, and seasonal
    /// states, tracks validation metrics against actual value, and returns the prediction.
    pub fn observe(&mut self, value: f64) -> f64 {
        if !self.initialized {
            self.warmup_buffer.push(value);
            if self.warmup_buffer.len() >= self.period * 2 {
                self.initialize_components();
            }
            let pred = if self.warmup_buffer.is_empty() {
                value
            } else {
                self.warmup_buffer.iter().sum::<f64>() / (self.warmup_buffer.len() as f64)
            };
            self.metrics.update(value, pred);
            self.step += 1;
            return pred;
        }

        let season_idx = self.step % self.period;
        let last_season = self.seasonals[season_idx];
        let predicted = self.level + self.trend + last_season;

        self.metrics.update(value, predicted);

        let prev_level = self.level;
        self.level =
            self.alpha * (value - last_season) + (1.0 - self.alpha) * (self.level + self.trend);
        self.trend = self.beta * (self.level - prev_level) + (1.0 - self.beta) * self.trend;
        self.seasonals[season_idx] =
            self.gamma * (value - self.level) + (1.0 - self.gamma) * last_season;

        self.step += 1;
        predicted
    }

    /// Forecast $h$ steps ahead into the future.
    #[must_use]
    pub fn forecast(&self, horizon: usize) -> Vec<f64> {
        let mut predictions = Vec::with_capacity(horizon);
        for h in 1..=horizon {
            let season_idx = (self.step + h - 1) % self.period;
            let season = if self.initialized {
                self.seasonals[season_idx]
            } else {
                0.0
            };
            let pred = self.level + (h as f64) * self.trend + season;
            predictions.push(pred);
        }
        predictions
    }

    /// Current filtered level component.
    #[must_use]
    pub fn level(&self) -> f64 {
        self.level
    }

    /// Current filtered trend component.
    #[must_use]
    pub fn trend(&self) -> f64 {
        self.trend
    }

    /// Current seasonal components across the full cycle period.
    #[must_use]
    pub fn seasonal_components(&self) -> &[f64] {
        &self.seasonals
    }

    fn initialize_components(&mut self) {
        let p = self.period;
        let cycle1_sum: f64 = self.warmup_buffer[..p].iter().sum();
        let cycle2_sum: f64 = self.warmup_buffer[p..2 * p].iter().sum();
        let c1_avg = cycle1_sum / (p as f64);
        let c2_avg = cycle2_sum / (p as f64);

        self.level = c2_avg;
        self.trend = (c2_avg - c1_avg) / (p as f64);

        for i in 0..p {
            let s1 = self.warmup_buffer[i] - c1_avg;
            let s2 = self.warmup_buffer[p + i] - c2_avg;
            self.seasonals[i] = (s1 + s2) / 2.0;
        }

        // Normalize seasonal components so they sum to 0
        let s_sum: f64 = self.seasonals.iter().sum();
        let s_mean = s_sum / (p as f64);
        for s in &mut self.seasonals {
            *s -= s_mean;
        }

        self.initialized = true;
    }
}

/// Advanced Holt-Winters model supporting multiplicative seasonality and damped trend factor $\phi$.
///
/// Damping prevents runaway over-projection over long horizons ($h \gg 1$) by computing:
/// $$\hat{y}_{t+h} = l_t + \left(\sum_{i=1}^h \phi^i\right) b_t + s_{t+h-m(k+1)}$$
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DampedTrendHoltWinters {
    period: usize,
    alpha: f64,
    beta: f64,
    gamma: f64,
    phi: f64,
    seasonal_type: SeasonalType,
    level: f64,
    trend: f64,
    seasonals: Vec<f64>,
    pub metrics: ForecastMetrics,
    step: usize,
    warmup_buffer: Vec<f64>,
    initialized: bool,
}

impl DampedTrendHoltWinters {
    /// Creates a new damped-trend Holt-Winters forecaster.
    ///
    /// # Arguments
    /// * `period` - Seasonal periodicity
    /// * `alpha` - Level smoothing factor
    /// * `beta` - Trend smoothing factor
    /// * `gamma` - Seasonal smoothing factor
    /// * `phi` - Trend damping factor ($\phi \in (0, 1.0]$)
    /// * `seasonal_type` - Additive or Multiplicative seasonal behavior
    #[must_use]
    pub fn new(
        period: usize,
        alpha: f64,
        beta: f64,
        gamma: f64,
        phi: f64,
        seasonal_type: SeasonalType,
    ) -> Self {
        let safe_period = period.max(2);
        Self {
            period: safe_period,
            alpha: alpha.clamp(0.001, 1.0),
            beta: beta.clamp(0.0, 1.0),
            gamma: gamma.clamp(0.0, 1.0),
            phi: phi.clamp(0.01, 1.0),
            seasonal_type,
            level: 1.0,
            trend: 0.0,
            seasonals: match seasonal_type {
                SeasonalType::Additive => vec![0.0; safe_period],
                SeasonalType::Multiplicative => vec![1.0; safe_period],
            },
            metrics: ForecastMetrics::new(),
            step: 0,
            warmup_buffer: Vec::with_capacity(safe_period * 2),
            initialized: false,
        }
    }

    /// Feed an observation and return the updated 1-step-ahead forecast.
    pub fn observe(&mut self, value: f64) -> f64 {
        if !self.initialized {
            self.warmup_buffer.push(value);
            if self.warmup_buffer.len() >= self.period * 2 {
                self.initialize();
            }
            let fallback = if self.warmup_buffer.is_empty() {
                value
            } else {
                self.warmup_buffer.iter().sum::<f64>() / (self.warmup_buffer.len() as f64)
            };
            self.metrics.update(value, fallback);
            self.step += 1;
            return fallback;
        }

        let s_idx = self.step % self.period;
        let last_s = self.seasonals[s_idx];

        let pred = match self.seasonal_type {
            SeasonalType::Additive => self.level + self.phi * self.trend + last_s,
            SeasonalType::Multiplicative => (self.level + self.phi * self.trend) * last_s,
        };

        self.metrics.update(value, pred);

        let prev_level = self.level;
        match self.seasonal_type {
            SeasonalType::Additive => {
                self.level = self.alpha * (value - last_s)
                    + (1.0 - self.alpha) * (prev_level + self.phi * self.trend);
                self.trend = self.beta * (self.level - prev_level)
                    + (1.0 - self.beta) * self.phi * self.trend;
                self.seasonals[s_idx] =
                    self.gamma * (value - self.level) + (1.0 - self.gamma) * last_s;
            }
            SeasonalType::Multiplicative => {
                let safe_s = if last_s.abs() < 1e-6 { 1e-6 } else { last_s };
                let safe_lvl = if self.level.abs() < 1e-6 {
                    1e-6
                } else {
                    self.level
                };

                self.level = self.alpha * (value / safe_s)
                    + (1.0 - self.alpha) * (prev_level + self.phi * self.trend);
                self.trend = self.beta * (self.level - prev_level)
                    + (1.0 - self.beta) * self.phi * self.trend;
                self.seasonals[s_idx] =
                    self.gamma * (value / safe_lvl) + (1.0 - self.gamma) * safe_s;
            }
        }

        self.step += 1;
        pred
    }

    /// Calculate multi-horizon forecasts with exponential damping.
    #[must_use]
    pub fn forecast(&self, horizon: usize) -> Vec<f64> {
        let mut predictions = Vec::with_capacity(horizon);
        let mut cumulative_phi = 0.0;
        let mut phi_pow = 1.0;

        for h in 1..=horizon {
            phi_pow *= self.phi;
            cumulative_phi += phi_pow;

            let s_idx = (self.step + h - 1) % self.period;
            let s = if self.initialized {
                self.seasonals[s_idx]
            } else {
                match self.seasonal_type {
                    SeasonalType::Additive => 0.0,
                    SeasonalType::Multiplicative => 1.0,
                }
            };

            let damped_base = self.level + cumulative_phi * self.trend;
            let val = match self.seasonal_type {
                SeasonalType::Additive => damped_base + s,
                SeasonalType::Multiplicative => damped_base * s,
            };
            predictions.push(val);
        }
        predictions
    }

    /// Current level.
    #[must_use]
    pub fn level(&self) -> f64 {
        self.level
    }

    /// Current trend.
    #[must_use]
    pub fn trend(&self) -> f64 {
        self.trend
    }

    /// Damping parameter.
    #[must_use]
    pub fn phi(&self) -> f64 {
        self.phi
    }

    /// Seasonal component array.
    #[must_use]
    pub fn seasonal_components(&self) -> &[f64] {
        &self.seasonals
    }

    fn initialize(&mut self) {
        let p = self.period;
        let c1_sum: f64 = self.warmup_buffer[..p].iter().sum();
        let c2_sum: f64 = self.warmup_buffer[p..2 * p].iter().sum();
        let c1_avg = c1_sum / (p as f64);
        let c2_avg = c2_sum / (p as f64);

        self.level = c2_avg;
        self.trend = (c2_avg - c1_avg) / (p as f64);

        match self.seasonal_type {
            SeasonalType::Additive => {
                for i in 0..p {
                    let s1 = self.warmup_buffer[i] - c1_avg;
                    let s2 = self.warmup_buffer[p + i] - c2_avg;
                    self.seasonals[i] = (s1 + s2) / 2.0;
                }
                let avg_s = self.seasonals.iter().sum::<f64>() / (p as f64);
                for s in &mut self.seasonals {
                    *s -= avg_s;
                }
            }
            SeasonalType::Multiplicative => {
                let safe_c1 = if c1_avg.abs() < 1e-6 { 1.0 } else { c1_avg };
                let safe_c2 = if c2_avg.abs() < 1e-6 { 1.0 } else { c2_avg };
                for i in 0..p {
                    let s1 = self.warmup_buffer[i] / safe_c1;
                    let s2 = self.warmup_buffer[p + i] / safe_c2;
                    self.seasonals[i] = (s1 + s2) / 2.0;
                }
                let avg_s = self.seasonals.iter().sum::<f64>() / (p as f64);
                if avg_s > 1e-6 {
                    for s in &mut self.seasonals {
                        *s /= avg_s;
                    }
                }
            }
        }
        self.initialized = true;
    }
}

/// Point forecast accompanied by distribution-free conformal prediction bounds.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PredictionBand {
    /// Point prediction $\hat{y}$.
    pub point: f64,
    /// Conformal lower bound $\hat{y} - \hat{q}$.
    pub lower: f64,
    /// Conformal upper bound $\hat{y} + \hat{q}$.
    pub upper: f64,
    /// Margin / half-width $\hat{q}$.
    pub margin: f64,
    /// Nominal coverage confidence $(1 - \alpha)$.
    pub confidence_level: f64,
}

/// Distribution-Free Online Conformal Prediction Interval tracker.
///
/// Maintains empirical absolute residuals in a rolling window to deliver
/// non-parametric confidence bands guaranteed to meet the target coverage level.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ConformalPredictionInterval {
    window_size: usize,
    alpha: f64,
    residuals: VecDeque<f64>,
    total_evaluations: usize,
    covered_evaluations: usize,
}

impl ConformalPredictionInterval {
    /// Initialize with window size and significance level $\alpha$.
    ///
    /// For a 95% confidence interval, pass `alpha = 0.05`.
    #[must_use]
    pub fn new(window_size: usize, alpha: f64) -> Self {
        Self {
            window_size: window_size.max(20),
            alpha: alpha.clamp(0.001, 0.5),
            residuals: VecDeque::with_capacity(window_size.max(20)),
            total_evaluations: 0,
            covered_evaluations: 0,
        }
    }

    /// Record a realized residual $|actual - predicted|$ and update empirical coverage.
    pub fn observe(&mut self, actual: f64, predicted: f64) {
        let abs_res = (actual - predicted).abs();

        if !self.residuals.is_empty() {
            let margin = self.quantile_margin();
            self.total_evaluations += 1;
            if abs_res <= margin {
                self.covered_evaluations += 1;
            }
        }

        if self.residuals.len() >= self.window_size {
            self.residuals.pop_front();
        }
        self.residuals.push_back(abs_res);
    }

    /// Compute prediction bounds for an arbitrary point forecast.
    #[must_use]
    pub fn compute_band(&self, point: f64) -> PredictionBand {
        let margin = self.quantile_margin();
        PredictionBand {
            point,
            lower: point - margin,
            upper: point + margin,
            margin,
            confidence_level: 1.0 - self.alpha,
        }
    }

    /// Computes the $(1 - \alpha)$-th quantile margin using sample calibration.
    #[must_use]
    pub fn quantile_margin(&self) -> f64 {
        let n = self.residuals.len();
        if n == 0 {
            return 1.0;
        }

        let mut sorted: Vec<f64> = self.residuals.iter().copied().collect();
        sorted.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));

        // Finite-sample conformal correction index: ceil((n + 1) * (1 - alpha)) / n
        let rank = ((n as f64 + 1.0) * (1.0 - self.alpha)).ceil() as usize;
        let idx = (rank.saturating_sub(1)).min(n - 1);
        sorted[idx]
    }

    /// Empirical coverage achieved across streaming history: $\frac{\text{covered}}{\text{total}}$.
    #[must_use]
    pub fn empirical_coverage(&self) -> f64 {
        if self.total_evaluations == 0 {
            return 1.0 - self.alpha;
        }
        (self.covered_evaluations as f64) / (self.total_evaluations as f64)
    }

    /// Reset internal history.
    pub fn reset(&mut self) {
        self.residuals.clear();
        self.total_evaluations = 0;
        self.covered_evaluations = 0;
    }
}

/// Streaming Auto-Regressive AR(p) model with Recursive Least Squares (RLS).
///
/// Estimates parameters $\boldsymbol{\theta}_t \in \mathbb{R}^p$ recursively via the
/// Sherman-Morrison-Woodbury inverse covariance matrix formula:
/// $$\mathbf{k}_t = \frac{\mathbf{P}_{t-1} \mathbf{x}_t}{\lambda + \mathbf{x}_t^T \mathbf{P}_{t-1} \mathbf{x}_t}$$
/// $$\mathbf{P}_t = \frac{1}{\lambda} \left(\mathbf{P}_{t-1} - \mathbf{k}_t \mathbf{x}_t^T \mathbf{P}_{t-1}\right)$$
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RecursiveLeastSquaresAr {
    order: usize,
    lambda: f64,
    theta: Vec<f64>,
    p_matrix: Vec<f64>,
    history_buffer: VecDeque<f64>,
    pub metrics: ForecastMetrics,
    step: usize,
}

impl RecursiveLeastSquaresAr {
    /// Create an online AR(p) model.
    ///
    /// # Arguments
    /// * `order` - Model order $p$ (number of past lags to regress on).
    /// * `lambda` - Forgetting factor $\lambda \in (0, 1.0]$ (e.g. 0.99 for slow adaptation).
    /// * `delta` - Initial covariance regularization scale ($\mathbf{P}_0 = \delta \mathbf{I}$).
    #[must_use]
    pub fn new(order: usize, lambda: f64, delta: f64) -> Self {
        let p = order.max(1);
        let mut p_matrix = vec![0.0; p * p];
        let safe_delta = if delta <= 0.0 { 1000.0 } else { delta };
        for i in 0..p {
            p_matrix[i * p + i] = safe_delta;
        }

        Self {
            order: p,
            lambda: lambda.clamp(0.8, 1.0),
            theta: vec![0.0; p],
            p_matrix,
            history_buffer: VecDeque::with_capacity(p + 1),
            metrics: ForecastMetrics::new(),
            step: 0,
        }
    }

    /// Predict the next value using the current regressors $\mathbf{x}_t$.
    #[must_use]
    pub fn predict_next(&self) -> f64 {
        if self.history_buffer.len() < self.order {
            return self.history_buffer.back().copied().unwrap_or(0.0);
        }

        let mut pred = 0.0;
        for (i, lag_val) in self
            .history_buffer
            .iter()
            .rev()
            .take(self.order)
            .enumerate()
        {
            pred += self.theta[i] * lag_val;
        }
        pred
    }

    /// Ingest observation $y_t$, refresh Kalman gain and weights $\boldsymbol{\theta}_t$.
    #[allow(clippy::needless_range_loop)] // RLS matrix math indexes several buffers by (i, j)
    pub fn observe(&mut self, actual: f64) -> f64 {
        let predicted = self.predict_next();
        self.metrics.update(actual, predicted);

        if self.history_buffer.len() >= self.order {
            let p = self.order;
            // Build regressor vector x_t: [y_{t-1}, y_{t-2}, ..., y_{t-p}]
            let mut x = Vec::with_capacity(p);
            for lag_val in self.history_buffer.iter().rev().take(p) {
                x.push(*lag_val);
            }

            // Compute v = P_{t-1} * x
            let mut v = vec![0.0; p];
            for i in 0..p {
                let row_offset = i * p;
                let mut sum = 0.0;
                for j in 0..p {
                    sum += self.p_matrix[row_offset + j] * x[j];
                }
                v[i] = sum;
            }

            // Scalar denom: lambda + x^T * v
            let mut x_t_v = 0.0;
            for i in 0..p {
                x_t_v += x[i] * v[i];
            }
            let denom = self.lambda + x_t_v;
            let safe_denom = if denom.abs() < 1e-12 { 1e-12 } else { denom };

            // Kalman gain vector k = v / denom
            let mut k = vec![0.0; p];
            for i in 0..p {
                k[i] = v[i] / safe_denom;
            }

            // Prior error: e_t = y_t - predicted
            let err = actual - predicted;

            // Parameter update: theta = theta + k * err
            for i in 0..p {
                self.theta[i] += k[i] * err;
            }

            // Covariance update: P = (P - k * v^T) / lambda
            let inv_lambda = 1.0 / self.lambda;
            for i in 0..p {
                let row_offset = i * p;
                for j in 0..p {
                    let diff = self.p_matrix[row_offset + j] - k[i] * v[j];
                    self.p_matrix[row_offset + j] = diff * inv_lambda;
                }
            }

            // Numerical symmetrization: P = 0.5 * (P + P^T)
            for i in 0..p {
                for j in (i + 1)..p {
                    let avg = 0.5 * (self.p_matrix[i * p + j] + self.p_matrix[j * p + i]);
                    self.p_matrix[i * p + j] = avg;
                    self.p_matrix[j * p + i] = avg;
                }
            }
        }

        if self.history_buffer.len() >= self.order {
            self.history_buffer.pop_front();
        }
        self.history_buffer.push_back(actual);
        self.step += 1;

        predicted
    }

    /// Multi-step iterated forward projection over horizon $h$.
    #[must_use]
    pub fn forecast(&self, horizon: usize) -> Vec<f64> {
        let mut sim_buffer = self.history_buffer.clone();
        let mut predictions = Vec::with_capacity(horizon);

        for _ in 0..horizon {
            let mut pred = 0.0;
            if sim_buffer.len() < self.order {
                pred = sim_buffer.back().copied().unwrap_or(0.0);
            } else {
                for (i, lag_val) in sim_buffer.iter().rev().take(self.order).enumerate() {
                    pred += self.theta[i] * lag_val;
                }
            }
            predictions.push(pred);
            if sim_buffer.len() >= self.order {
                sim_buffer.pop_front();
            }
            sim_buffer.push_back(pred);
        }

        predictions
    }

    /// Slice of estimated AR regression coefficients $[\theta_1, \dots, \theta_p]$.
    #[must_use]
    pub fn coefficients(&self) -> &[f64] {
        &self.theta
    }

    /// Model order $p$.
    #[must_use]
    pub fn order(&self) -> usize {
        self.order
    }
}

/// Instantaneous component breakdown from online seasonal decomposition.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SeasonalDecompositionPoint {
    pub index: usize,
    pub actual: f64,
    pub trend: f64,
    pub seasonal: f64,
    pub residual: f64,
}

/// Streaming trend, seasonality, and residual decomposer without batch latency.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OnlineSeasonalDecomposition {
    period: usize,
    trend_alpha: f64,
    seasonal_gamma: f64,
    seasonal_type: SeasonalType,
    current_trend: f64,
    seasonals: Vec<f64>,
    step: usize,
}

impl OnlineSeasonalDecomposition {
    /// Create a new streaming seasonal decomposer.
    #[must_use]
    pub fn new(
        period: usize,
        trend_alpha: f64,
        seasonal_gamma: f64,
        seasonal_type: SeasonalType,
    ) -> Self {
        let safe_period = period.max(2);
        Self {
            period: safe_period,
            trend_alpha: trend_alpha.clamp(0.001, 1.0),
            seasonal_gamma: seasonal_gamma.clamp(0.0, 1.0),
            seasonal_type,
            current_trend: 0.0,
            seasonals: match seasonal_type {
                SeasonalType::Additive => vec![0.0; safe_period],
                SeasonalType::Multiplicative => vec![1.0; safe_period],
            },
            step: 0,
        }
    }

    /// Process next stream observation and decompose into $T_t$, $S_t$, and $R_t$.
    pub fn step(&mut self, actual: f64) -> SeasonalDecompositionPoint {
        let s_idx = self.step % self.period;

        if self.step == 0 {
            self.current_trend = actual;
        } else {
            self.current_trend =
                self.trend_alpha * actual + (1.0 - self.trend_alpha) * self.current_trend;
        }

        let pt = match self.seasonal_type {
            SeasonalType::Additive => {
                let detrended = actual - self.current_trend;
                let old_s = self.seasonals[s_idx];
                self.seasonals[s_idx] =
                    self.seasonal_gamma * detrended + (1.0 - self.seasonal_gamma) * old_s;
                let current_s = self.seasonals[s_idx];
                let residual = actual - (self.current_trend + current_s);
                SeasonalDecompositionPoint {
                    index: self.step,
                    actual,
                    trend: self.current_trend,
                    seasonal: current_s,
                    residual,
                }
            }
            SeasonalType::Multiplicative => {
                let safe_trend = if self.current_trend.abs() < 1e-6 {
                    1.0
                } else {
                    self.current_trend
                };
                let detrended = actual / safe_trend;
                let old_s = self.seasonals[s_idx];
                self.seasonals[s_idx] =
                    self.seasonal_gamma * detrended + (1.0 - self.seasonal_gamma) * old_s;
                let current_s = self.seasonals[s_idx];
                let residual = actual / (safe_trend * current_s.max(1e-6));
                SeasonalDecompositionPoint {
                    index: self.step,
                    actual,
                    trend: self.current_trend,
                    seasonal: current_s,
                    residual,
                }
            }
        };

        self.step += 1;
        pt
    }

    /// Current trend estimate.
    #[must_use]
    pub fn current_trend(&self) -> f64 {
        self.current_trend
    }

    /// Current seasonal indices.
    #[must_use]
    pub fn seasonal_factors(&self) -> &[f64] {
        &self.seasonals
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_holt_winters_additive_trend_and_seasonality() {
        let period = 4;
        let mut forecaster = HoltWintersForecaster::new(period, 0.4, 0.2, 0.3);
        let pattern = [10.0, 20.0, 15.0, 30.0];

        // Feed multiple cycles with positive upward trend
        for cycle in 0..10 {
            for (i, &base) in pattern.iter().enumerate() {
                let val = base + (cycle as f64) * 2.0 + (i as f64);
                let _ = forecaster.observe(val);
            }
        }

        assert!(forecaster.level() > 20.0);
        assert!(forecaster.trend() > 0.0);

        let f = forecaster.forecast(4);
        assert_eq!(f.len(), 4);
        assert!(f[3] > f[0]);
    }

    #[test]
    fn test_holt_winters_multiplicative_growth() {
        let period = 4;
        let mut model =
            DampedTrendHoltWinters::new(period, 0.5, 0.3, 0.2, 1.0, SeasonalType::Multiplicative);

        let seasonal_factors = [0.8, 1.2, 0.9, 1.1];
        for cycle in 0..12 {
            let base_level = 50.0 + (cycle as f64) * 5.0;
            for &s in &seasonal_factors {
                let _ = model.observe(base_level * s);
            }
        }

        let f = model.forecast(4);
        assert_eq!(f.len(), 4);
        assert!(model.level() > 80.0);
        assert!(model.metrics.rmse() < 25.0);
    }

    #[test]
    fn test_damped_trend_flattens_long_horizon() {
        let period = 4;
        let phi = 0.7;
        let mut damped =
            DampedTrendHoltWinters::new(period, 0.3, 0.3, 0.1, phi, SeasonalType::Additive);
        let mut undamped =
            DampedTrendHoltWinters::new(period, 0.3, 0.3, 0.1, 1.0, SeasonalType::Additive);

        for t in 0..20 {
            let val = 100.0 + (t as f64) * 10.0;
            damped.observe(val);
            undamped.observe(val);
        }

        let h = 20;
        let f_damped = damped.forecast(h);
        let f_undamped = undamped.forecast(h);

        // Over long horizon, damped forecast delta must taper off compared to linear extrapolation
        let damped_diff = f_damped[19] - f_damped[18];
        let undamped_diff = f_undamped[19] - f_undamped[18];
        assert!(damped_diff < undamped_diff);
        assert!(f_damped[19] < f_undamped[19]);
    }

    #[test]
    fn test_damped_trend_multiplicative_seasonality() {
        let mut model =
            DampedTrendHoltWinters::new(3, 0.4, 0.2, 0.2, 0.85, SeasonalType::Multiplicative);

        for cycle in 0..10 {
            let base = 20.0 + (cycle as f64);
            model.observe(base * 0.5);
            model.observe(base * 1.5);
            model.observe(base * 1.0);
        }

        assert_eq!(model.seasonal_components().len(), 3);
        assert!(model.phi() == 0.85);
        let f = model.forecast(3);
        assert!(f[1] > f[0]); // Peak season in index 1
    }

    #[test]
    fn test_conformal_interval_coverage_guarantee() {
        let alpha = 0.10; // 90% confidence target
        let mut cpi = ConformalPredictionInterval::new(100, alpha);

        // Feed zero-mean errors with pseudo noise
        for i in 1..=150 {
            let actual = 50.0 + ((i % 7) as f64 - 3.0);
            let pred = 50.0;
            cpi.observe(actual, pred);
        }

        let band = cpi.compute_band(50.0);
        assert!(band.lower < 50.0);
        assert!(band.upper > 50.0);
        assert!(band.margin > 0.0);
        assert_eq!(band.confidence_level, 0.90);
        assert!(cpi.empirical_coverage() >= 0.85);
    }

    #[test]
    fn test_conformal_interval_adapts_to_variance_shift() {
        let mut cpi = ConformalPredictionInterval::new(50, 0.05);

        // Low variance regime
        for _ in 0..60 {
            cpi.observe(10.0 + 0.1, 10.0);
        }
        let narrow_margin = cpi.quantile_margin();

        // High variance regime
        for _ in 0..60 {
            cpi.observe(10.0 + 5.0, 10.0);
        }
        let wide_margin = cpi.quantile_margin();

        assert!(wide_margin > narrow_margin * 10.0);
    }

    #[test]
    fn test_rls_ar_constant_signal() {
        let mut ar = RecursiveLeastSquaresAr::new(2, 0.99, 1000.0);

        for _ in 0..50 {
            let _ = ar.observe(42.0);
        }

        let pred = ar.predict_next();
        assert!((pred - 42.0).abs() < 1.0);
    }

    #[test]
    fn test_rls_ar_ar1_parameter_recovery() {
        // y_t = 0.8 * y_{t-1}
        let mut ar = RecursiveLeastSquaresAr::new(1, 0.995, 500.0);
        let mut y = 10.0;

        for _ in 0..100 {
            y *= 0.8;
            let _ = ar.observe(y);
        }

        // Recovered theta[0] should be near 0.8
        let theta1 = ar.coefficients()[0];
        assert!((theta1 - 0.8).abs() < 0.15);
    }

    #[test]
    fn test_rls_ar_ar2_harmonic_oscillation() {
        let mut ar = RecursiveLeastSquaresAr::new(2, 0.99, 1000.0);

        // Sine wave sequence: sin(0.5 * t)
        for t in 0..120 {
            let val = (0.5 * (t as f64)).sin() * 10.0;
            let _ = ar.observe(val);
        }

        let f = ar.forecast(5);
        assert_eq!(f.len(), 5);
        assert_eq!(ar.order(), 2);
    }

    #[test]
    fn test_forecast_metrics_smape_zero_handling() {
        let mut metrics = ForecastMetrics::new();
        metrics.update(0.0, 0.0);
        metrics.update(0.0, 0.0);

        assert_eq!(metrics.smape(), 0.0);
        assert_eq!(metrics.rmse(), 0.0);
        assert_eq!(metrics.count, 2);
    }

    #[test]
    fn test_forecast_metrics_mase_benchmark() {
        let mut metrics = ForecastMetrics::new();
        // Constant signal with small perfect predictions
        metrics.update(10.0, 10.0);
        metrics.update(12.0, 12.0);
        metrics.update(14.0, 14.0);

        assert_eq!(metrics.rmse(), 0.0);
        assert_eq!(metrics.mase(), 0.0);
    }

    #[test]
    fn test_forecast_metrics_theils_u_consistency() {
        let mut metrics = ForecastMetrics::new();
        // Model beats naive persistence
        metrics.update(10.0, 10.0);
        metrics.update(20.0, 19.9);
        metrics.update(15.0, 15.1);

        assert!(metrics.theils_u() < 1.0);
    }

    #[test]
    fn test_online_seasonal_decomposition_additive() {
        let mut decomp = OnlineSeasonalDecomposition::new(4, 0.2, 0.3, SeasonalType::Additive);
        let pattern = [5.0, 15.0, -5.0, 0.0];

        for cycle in 0..8 {
            for &s in pattern.iter() {
                let actual = 50.0 + (cycle as f64) * 2.0 + s;
                let pt = decomp.step(actual);
                assert_eq!(pt.actual, actual);
            }
        }

        assert!(decomp.current_trend() > 45.0);
        assert_eq!(decomp.seasonal_factors().len(), 4);
    }

    #[test]
    fn test_online_seasonal_decomposition_multiplicative() {
        let mut decomp =
            OnlineSeasonalDecomposition::new(3, 0.15, 0.25, SeasonalType::Multiplicative);
        let seasons = [0.7, 1.3, 1.0];

        for _ in 0..10 {
            for &s in &seasons {
                let actual = 100.0 * s;
                let pt = decomp.step(actual);
                assert!(pt.residual > 0.0);
            }
        }

        let factors = decomp.seasonal_factors();
        assert!(factors[1] > factors[0]);
    }
}
