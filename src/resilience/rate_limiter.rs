//! Adaptive Rate Limiting & Multi-Tenant Fair Throttling Engine.
//!
//! Provides deterministic token-bucket rate limiters with dynamic backpressure adjustment,
//! burst tolerance, and tenant-isolated keyed rate limiters preventing noisy-neighbor starvation.

use std::collections::HashMap;
use std::hash::Hash;

/// Deterministic, time-stepped token bucket rate limiter with dynamic rate adjustments.
#[derive(Debug, Clone, PartialEq)]
pub struct TokenBucketLimiter {
    rate_per_sec: f64,
    burst_capacity: f64,
    available_tokens: f64,
    last_refill_ts_ms: i64,
    acquired_total: u64,
    throttled_total: u64,
}

impl TokenBucketLimiter {
    /// Constructs a new `TokenBucketLimiter`.
    /// Initial capacity is saturated to `burst_capacity`.
    pub fn new(rate_per_sec: f64, burst_capacity: f64, initial_ts_ms: i64) -> Self {
        let valid_rate = rate_per_sec.max(0.0);
        let valid_burst = burst_capacity.max(0.0);
        Self {
            rate_per_sec: valid_rate,
            burst_capacity: valid_burst,
            available_tokens: valid_burst,
            last_refill_ts_ms: initial_ts_ms,
            acquired_total: 0,
            throttled_total: 0,
        }
    }

    /// Internal refill step according to elapsed wall/virtual time.
    #[inline]
    fn refill(&mut self, now_ms: i64) {
        if now_ms <= self.last_refill_ts_ms {
            return;
        }
        let elapsed_sec = (now_ms - self.last_refill_ts_ms) as f64 / 1000.0;
        let tokens_to_add = elapsed_sec * self.rate_per_sec;
        self.available_tokens = (self.available_tokens + tokens_to_add).min(self.burst_capacity);
        self.last_refill_ts_ms = now_ms;
    }

    /// Attempts to acquire `tokens` at `now_ms`. Returns `true` if acquired, `false` if throttled.
    pub fn try_acquire(&mut self, tokens: f64, now_ms: i64) -> bool {
        if tokens <= 0.0 {
            return true;
        }
        self.refill(now_ms);
        if self.available_tokens >= tokens {
            self.available_tokens -= tokens;
            self.acquired_total = self.acquired_total.saturating_add(1);
            true
        } else {
            self.throttled_total = self.throttled_total.saturating_add(1);
            false
        }
    }

    /// Calculates milliseconds required until `tokens` become available.
    /// Returns 0 if already available, or `i64::MAX` if tokens exceed burst capacity or rate is 0.
    pub fn time_until_available_ms(&mut self, tokens: f64, now_ms: i64) -> i64 {
        if tokens <= 0.0 {
            return 0;
        }
        self.refill(now_ms);
        if self.available_tokens >= tokens {
            return 0;
        }
        if tokens > self.burst_capacity || self.rate_per_sec <= 0.0 {
            return i64::MAX;
        }
        let needed = tokens - self.available_tokens;
        let sec = needed / self.rate_per_sec;
        let ms = (sec * 1000.0).ceil() as i64;
        ms.max(0)
    }

    /// Returns currently available tokens after refilling up to `now_ms`.
    pub fn available_tokens(&mut self, now_ms: i64) -> f64 {
        self.refill(now_ms);
        self.available_tokens
    }

    /// Dynamically adjusts the emission rate while preserving accumulated tokens.
    pub fn adjust_rate(&mut self, new_rate_per_sec: f64, now_ms: i64) {
        self.refill(now_ms);
        self.rate_per_sec = new_rate_per_sec.max(0.0);
    }

    /// Dynamically scales rate based on downstream queue saturation ratio [0.0, 1.0].
    /// At 0.0 utilization, rate is `max_rate`; at 1.0 utilization, rate drops to `min_rate`.
    pub fn apply_backpressure_ratio(
        &mut self,
        queue_utilization: f64,
        min_rate: f64,
        max_rate: f64,
        now_ms: i64,
    ) -> f64 {
        let clamped_u = queue_utilization.clamp(0.0, 1.0);
        let safe_min = min_rate.max(0.0);
        let safe_max = max_rate.max(safe_min);
        let target_rate = safe_max - clamped_u * (safe_max - safe_min);
        self.adjust_rate(target_rate, now_ms);
        target_rate
    }

    /// Current rate limit in tokens/sec.
    pub fn current_rate(&self) -> f64 {
        self.rate_per_sec
    }

    /// Burst capacity in tokens.
    pub fn burst_capacity(&self) -> f64 {
        self.burst_capacity
    }

    /// Total count of successful token acquisitions.
    pub fn acquired_total(&self) -> u64 {
        self.acquired_total
    }

    /// Total count of throttled token requests.
    pub fn throttled_total(&self) -> u64 {
        self.throttled_total
    }

    /// Timestamp in ms when last refill occurred.
    pub fn last_refill_ts_ms(&self) -> i64 {
        self.last_refill_ts_ms
    }
}

/// Tenant-isolated fair rate limiter preventing noisy-neighbor starvation.
#[derive(Debug, Clone)]
pub struct KeyedFairRateLimiter<K: Eq + Hash + Clone> {
    default_rate_per_sec: f64,
    default_burst_capacity: f64,
    tenants: HashMap<K, TokenBucketLimiter>,
    custom_limits: HashMap<K, (f64, f64)>,
    last_activity_ms: HashMap<K, i64>,
}

impl<K: Eq + Hash + Clone> KeyedFairRateLimiter<K> {
    /// Creates a new keyed fair rate limiter with default tenant limits.
    pub fn new(default_rate_per_sec: f64, default_burst_capacity: f64, initial_ts_ms: i64) -> Self {
        let _ = initial_ts_ms;
        Self {
            default_rate_per_sec: default_rate_per_sec.max(0.0),
            default_burst_capacity: default_burst_capacity.max(0.0),
            tenants: HashMap::new(),
            custom_limits: HashMap::new(),
            last_activity_ms: HashMap::new(),
        }
    }

    /// Configures custom rate and burst overrides for a specific tenant key.
    pub fn set_tenant_limit(&mut self, key: K, rate_per_sec: f64, burst_capacity: f64) {
        let r = rate_per_sec.max(0.0);
        let b = burst_capacity.max(0.0);
        self.custom_limits.insert(key.clone(), (r, b));
        if let Some(limiter) = self.tenants.get_mut(&key) {
            limiter.adjust_rate(r, limiter.last_refill_ts_ms());
            limiter.burst_capacity = b;
            limiter.available_tokens = limiter.available_tokens.min(b);
        }
    }

    /// Ensures a token bucket exists for `key`, returning a mutable reference.
    fn get_or_create(&mut self, key: &K, now_ms: i64) -> &mut TokenBucketLimiter {
        let (r, b) = self
            .custom_limits
            .get(key)
            .copied()
            .unwrap_or((self.default_rate_per_sec, self.default_burst_capacity));

        self.tenants
            .entry(key.clone())
            .or_insert_with(|| TokenBucketLimiter::new(r, b, now_ms))
    }

    /// Attempts to acquire tokens for a specific tenant.
    pub fn try_acquire(&mut self, key: &K, tokens: f64, now_ms: i64) -> bool {
        self.last_activity_ms.insert(key.clone(), now_ms);
        let limiter = self.get_or_create(key, now_ms);
        limiter.try_acquire(tokens, now_ms)
    }

    /// Computes wait time until tokens are available for the given tenant.
    pub fn time_until_available_ms(&mut self, key: &K, tokens: f64, now_ms: i64) -> i64 {
        let limiter = self.get_or_create(key, now_ms);
        limiter.time_until_available_ms(tokens, now_ms)
    }

    /// Current available tokens for a specific tenant.
    pub fn available_tokens(&mut self, key: &K, now_ms: i64) -> f64 {
        let limiter = self.get_or_create(key, now_ms);
        limiter.available_tokens(now_ms)
    }

    /// Adjusts the rate for an individual tenant.
    pub fn adjust_tenant_rate(&mut self, key: &K, new_rate_per_sec: f64, now_ms: i64) {
        let limiter = self.get_or_create(key, now_ms);
        limiter.adjust_rate(new_rate_per_sec, now_ms);
    }

    /// Evicts idle tenants that have had no activity for longer than `max_idle_ms`.
    pub fn cleanup_idle_tenants(&mut self, now_ms: i64, max_idle_ms: i64) -> usize {
        let mut to_remove = Vec::new();
        for (k, &last_ts) in &self.last_activity_ms {
            if now_ms.saturating_sub(last_ts) > max_idle_ms {
                to_remove.push(k.clone());
            }
        }
        let count = to_remove.len();
        for k in to_remove {
            self.tenants.remove(&k);
            self.last_activity_ms.remove(&k);
        }
        count
    }

    /// Count of currently tracked active tenants.
    pub fn active_tenants(&self) -> usize {
        self.tenants.len()
    }

    /// Aggregate count of all successful acquisitions across all tenants.
    pub fn total_acquired(&self) -> u64 {
        self.tenants.values().map(|t| t.acquired_total()).sum()
    }

    /// Aggregate count of all throttled requests across all tenants.
    pub fn total_throttled(&self) -> u64 {
        self.tenants.values().map(|t| t.throttled_total()).sum()
    }

    /// Reference to an individual tenant limiter if it exists.
    pub fn tenant_limiter(&self, key: &K) -> Option<&TokenBucketLimiter> {
        self.tenants.get(key)
    }

    /// Mutable reference to an individual tenant limiter if it exists.
    pub fn tenant_limiter_mut(&mut self, key: &K) -> Option<&mut TokenBucketLimiter> {
        self.tenants.get_mut(key)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_token_bucket_basic_acquire_and_capacity() {
        let mut limiter = TokenBucketLimiter::new(10.0, 5.0, 1000);
        assert!((limiter.available_tokens(1000) - 5.0).abs() < f64::EPSILON);
        assert!(limiter.try_acquire(3.0, 1000));
        assert!((limiter.available_tokens(1000) - 2.0).abs() < f64::EPSILON);
        assert!(limiter.try_acquire(2.0, 1000));
        assert!(!limiter.try_acquire(1.0, 1000));
    }

    #[test]
    fn test_token_bucket_refill_over_time() {
        let mut limiter = TokenBucketLimiter::new(10.0, 10.0, 0);
        assert!(limiter.try_acquire(10.0, 0));
        assert!(!limiter.try_acquire(1.0, 0));

        // Refill 500ms -> 5 tokens added
        assert!(limiter.try_acquire(5.0, 500));
        assert!(!limiter.try_acquire(1.0, 500));

        // Refill 1000ms -> 10 tokens added
        assert!(limiter.try_acquire(10.0, 1500));
    }

    #[test]
    fn test_token_bucket_burst_capacity_clamp() {
        let mut limiter = TokenBucketLimiter::new(100.0, 10.0, 0);
        assert!((limiter.available_tokens(0) - 10.0).abs() < f64::EPSILON);
        // Advance 10 seconds; available tokens should clamp to burst_capacity (10.0)
        assert!((limiter.available_tokens(10_000) - 10.0).abs() < f64::EPSILON);
    }

    #[test]
    fn test_token_bucket_time_until_available() {
        let mut limiter = TokenBucketLimiter::new(10.0, 10.0, 0);
        assert!(limiter.try_acquire(10.0, 0));
        // Need 5 tokens at 10 tokens/sec -> 500ms
        assert_eq!(limiter.time_until_available_ms(5.0, 0), 500);
        // Exceeds burst capacity -> unreachable
        assert_eq!(limiter.time_until_available_ms(15.0, 0), i64::MAX);
    }

    #[test]
    fn test_token_bucket_adjust_rate_preserves_tokens() {
        let mut limiter = TokenBucketLimiter::new(10.0, 10.0, 0);
        assert!(limiter.try_acquire(6.0, 0)); // 4 remaining
        limiter.adjust_rate(20.0, 0);
        assert!((limiter.available_tokens(0) - 4.0).abs() < f64::EPSILON);
        assert_eq!(limiter.current_rate(), 20.0);
    }

    #[test]
    fn test_token_bucket_backpressure_scaling() {
        let mut limiter = TokenBucketLimiter::new(100.0, 100.0, 0);
        let rate_full = limiter.apply_backpressure_ratio(1.0, 10.0, 100.0, 0);
        assert!((rate_full - 10.0).abs() < f64::EPSILON);

        let rate_half = limiter.apply_backpressure_ratio(0.5, 10.0, 100.0, 0);
        assert!((rate_half - 55.0).abs() < f64::EPSILON);

        let rate_zero = limiter.apply_backpressure_ratio(0.0, 10.0, 100.0, 0);
        assert!((rate_zero - 100.0).abs() < f64::EPSILON);
    }

    #[test]
    fn test_token_bucket_metrics_tracking() {
        let mut limiter = TokenBucketLimiter::new(10.0, 2.0, 0);
        assert!(limiter.try_acquire(1.0, 0));
        assert!(limiter.try_acquire(1.0, 0));
        assert!(!limiter.try_acquire(1.0, 0));
        assert!(!limiter.try_acquire(1.0, 0));
        assert_eq!(limiter.acquired_total(), 2);
        assert_eq!(limiter.throttled_total(), 2);
    }

    #[test]
    fn test_keyed_limiter_tenant_isolation_noisy_neighbor() {
        let mut fair_limiter = KeyedFairRateLimiter::new(10.0, 5.0, 0);
        // Tenant "attacker" drains its bucket
        assert!(fair_limiter.try_acquire(&"attacker", 5.0, 0));
        assert!(!fair_limiter.try_acquire(&"attacker", 1.0, 0));

        // Tenant "innocent" is unaffected
        assert!(fair_limiter.try_acquire(&"innocent", 5.0, 0));
        assert_eq!(fair_limiter.active_tenants(), 2);
    }

    #[test]
    fn test_keyed_limiter_custom_tenant_override() {
        let mut fair_limiter = KeyedFairRateLimiter::new(10.0, 5.0, 0);
        fair_limiter.set_tenant_limit("vip", 50.0, 25.0);

        assert!(fair_limiter.try_acquire(&"vip", 20.0, 0));
        assert!((fair_limiter.available_tokens(&"vip", 0) - 5.0).abs() < f64::EPSILON);
    }

    #[test]
    fn test_keyed_limiter_idle_cleanup_and_aggregation() {
        let mut fair_limiter = KeyedFairRateLimiter::new(10.0, 5.0, 0);
        assert!(fair_limiter.try_acquire(&"tenant_a", 1.0, 100));
        assert!(fair_limiter.try_acquire(&"tenant_b", 1.0, 500));
        assert_eq!(fair_limiter.total_acquired(), 2);
        assert_eq!(fair_limiter.active_tenants(), 2);

        // Cleanup at ts 1500 with max_idle 800ms -> tenant_a (idle 1400ms) evicted, tenant_b (idle 1000ms) evicted
        let evicted = fair_limiter.cleanup_idle_tenants(1500, 800);
        assert_eq!(evicted, 2);
        assert_eq!(fair_limiter.active_tenants(), 0);
    }
}
