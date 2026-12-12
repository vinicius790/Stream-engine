//! Dead-Letter Queue (DLQ) and Circuit Breaker Resilience Primitives.
//!
//! This module provides battle-tested resilience patterns for high-throughput stream
//! processing pipelines:
//! - [`CircuitBreaker`]: Finite state machine protecting downstream sinks from cascading
//!   failures with configurable failure thresholds, cooldown intervals, and half-open probes.
//! - Exponential and decorrelated jitter backoff calculators to prevent retry storms.
//! - [`DeadLetterQueue`]: Bounded ring-buffered queue preserving unprocessable records,
//!   tracking overflow drops, and offering indexed querying by failure classification.

use std::collections::{BTreeMap, VecDeque};
use std::fmt;

/// Operating state of a [`CircuitBreaker`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum BreakerState {
    /// Normal operation: requests are permitted, consecutive failures are tracked.
    Closed,
    /// Outage tripped: requests are rejected while waiting for cooldown expiry.
    Open,
    /// Recovery probe: a limited number of requests are tested to verify health.
    HalfOpen,
}

impl fmt::Display for BreakerState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            BreakerState::Closed => write!(f, "CLOSED"),
            BreakerState::Open => write!(f, "OPEN"),
            BreakerState::HalfOpen => write!(f, "HALF_OPEN"),
        }
    }
}

/// Dynamic circuit breaker guarding remote endpoints, storage sinks, and downstream brokers.
///
/// Implements the classic Michael Nygard circuit breaker pattern:
/// 1. Starts in `Closed` state.
/// 2. If consecutive failures reach `failure_threshold`, transitions to `Open` and starts cooldown.
/// 3. While `Open`, all calls to `allow_request` return `false` until `cooldown_ms` has elapsed.
/// 4. Once cooled down, transitions to `HalfOpen` to test endpoint recovery.
/// 5. In `HalfOpen`, if `half_open_success_threshold` consecutive successes occur, transitions
///    back to `Closed`. Any failure immediately trips back to `Open`.
#[derive(Debug, Clone)]
pub struct CircuitBreaker {
    failure_threshold: u32,
    cooldown_ms: i64,
    half_open_success_threshold: u32,
    state: BreakerState,
    consecutive_failures: u32,
    consecutive_successes: u32,
    opened_at_ms: i64,
    state_transitions: u64,
    total_allowed: u64,
    total_rejected: u64,
}

impl CircuitBreaker {
    /// Constructs a new [`CircuitBreaker`].
    ///
    /// # Arguments
    /// * `failure_threshold` - Number of consecutive failures before tripping to `Open`. Must be >= 1.
    /// * `cooldown_ms` - Cooldown window in milliseconds before probing in `HalfOpen`.
    /// * `half_open_success_threshold` - Number of consecutive probe successes required to close.
    pub fn new(failure_threshold: u32, cooldown_ms: i64, half_open_success_threshold: u32) -> Self {
        Self {
            failure_threshold: failure_threshold.max(1),
            cooldown_ms: cooldown_ms.max(0),
            half_open_success_threshold: half_open_success_threshold.max(1),
            state: BreakerState::Closed,
            consecutive_failures: 0,
            consecutive_successes: 0,
            opened_at_ms: 0,
            state_transitions: 0,
            total_allowed: 0,
            total_rejected: 0,
        }
    }

    /// Evaluates whether a request should be allowed through at time `now_ms`.
    ///
    /// Automatically manages the `Open -> HalfOpen` state transition if the cooldown
    /// window has elapsed.
    pub fn allow_request(&mut self, now_ms: i64) -> bool {
        match self.state {
            BreakerState::Closed => {
                self.total_allowed = self.total_allowed.saturating_add(1);
                true
            }
            BreakerState::Open => {
                if now_ms.saturating_sub(self.opened_at_ms) >= self.cooldown_ms {
                    self.transition_to(BreakerState::HalfOpen);
                    self.consecutive_successes = 0;
                    self.total_allowed = self.total_allowed.saturating_add(1);
                    true
                } else {
                    self.total_rejected = self.total_rejected.saturating_add(1);
                    false
                }
            }
            BreakerState::HalfOpen => {
                self.total_allowed = self.total_allowed.saturating_add(1);
                true
            }
        }
    }

    /// Records a successful execution.
    ///
    /// - In `Closed`: resets the consecutive failure counter.
    /// - In `HalfOpen`: increments probe successes; if threshold is met, restores to `Closed`.
    /// - In `Open`: ignored.
    pub fn record_success(&mut self) {
        match self.state {
            BreakerState::Closed => {
                self.consecutive_failures = 0;
            }
            BreakerState::HalfOpen => {
                self.consecutive_successes = self.consecutive_successes.saturating_add(1);
                if self.consecutive_successes >= self.half_open_success_threshold {
                    self.consecutive_failures = 0;
                    self.consecutive_successes = 0;
                    self.transition_to(BreakerState::Closed);
                }
            }
            BreakerState::Open => {}
        }
    }

    /// Records a failed execution at time `now_ms`.
    ///
    /// - In `Closed`: increments consecutive failures; trips to `Open` when reaching threshold.
    /// - In `HalfOpen`: immediately trips back to `Open` and resets cooldown timer.
    /// - In `Open`: updates the trip timestamp if newer.
    pub fn record_failure(&mut self, now_ms: i64) {
        match self.state {
            BreakerState::Closed => {
                self.consecutive_failures = self.consecutive_failures.saturating_add(1);
                if self.consecutive_failures >= self.failure_threshold {
                    self.opened_at_ms = now_ms;
                    self.transition_to(BreakerState::Open);
                }
            }
            BreakerState::HalfOpen => {
                self.opened_at_ms = now_ms;
                self.consecutive_successes = 0;
                self.transition_to(BreakerState::Open);
            }
            BreakerState::Open => {
                if now_ms > self.opened_at_ms {
                    self.opened_at_ms = now_ms;
                }
            }
        }
    }

    /// Returns the current state of the breaker without side-effects.
    #[inline]
    pub fn state(&self) -> BreakerState {
        self.state
    }

    /// Returns the remaining cooldown duration in milliseconds if currently open.
    ///
    /// Returns `0` if the breaker is `Closed`, `HalfOpen`, or the cooldown has expired.
    pub fn remaining_cooldown_ms(&self, now_ms: i64) -> i64 {
        if self.state == BreakerState::Open {
            let elapsed = now_ms.saturating_sub(self.opened_at_ms);
            (self.cooldown_ms - elapsed).max(0)
        } else {
            0
        }
    }

    /// Total count of state transitions observed since instantiation.
    #[inline]
    pub fn state_transitions(&self) -> u64 {
        self.state_transitions
    }

    /// Cumulative count of requests approved by the breaker.
    #[inline]
    pub fn total_allowed(&self) -> u64 {
        self.total_allowed
    }

    /// Cumulative count of requests rejected by the breaker while open.
    #[inline]
    pub fn total_rejected(&self) -> u64 {
        self.total_rejected
    }

    /// Resets the circuit breaker explicitly back to `Closed` initial health.
    pub fn reset(&mut self) {
        if self.state != BreakerState::Closed {
            self.transition_to(BreakerState::Closed);
        }
        self.consecutive_failures = 0;
        self.consecutive_successes = 0;
        self.opened_at_ms = 0;
    }

    fn transition_to(&mut self, new_state: BreakerState) {
        if self.state != new_state {
            self.state = new_state;
            self.state_transitions = self.state_transitions.saturating_add(1);
        }
    }
}

/// Computes capped exponential backoff for a given retry attempt.
///
/// Formula: `min(max_ms, base_ms * 2^(attempt - 1))` for attempt >= 1; 0 for attempt == 0.
/// Avoids arithmetic overflow using saturating operations.
pub fn compute_exponential_backoff_ms(attempt: u32, base_ms: u64, max_ms: u64) -> u64 {
    if attempt == 0 {
        return 0;
    }
    let shift = attempt.saturating_sub(1).min(62);
    let multiplier = 1u64.checked_shl(shift).unwrap_or(u64::MAX);
    base_ms.saturating_mul(multiplier).min(max_ms)
}

/// Computes decorrelated jitter backoff for streaming retry loops.
///
/// Implements the AWS Decorrelated Jitter algorithm:
/// `sleep = min(max_ms, uniform_rand(base_ms, prev_sleep_ms * 3))`
/// Uses a fast deterministic 64-bit mixer over `seed` and `attempt` to ensure no runtime
/// dependencies on heavy random number generators while preserving statistical dispersion.
pub fn compute_decorrelated_jitter_backoff_ms(
    attempt: u32,
    base_ms: u64,
    prev_sleep_ms: u64,
    max_ms: u64,
    seed: u64,
) -> u64 {
    if base_ms == 0 {
        return 0;
    }

    // SplitMix64 deterministic pseudo-random step
    let mut state = seed ^ ((attempt as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15));
    state ^= state >> 30;
    state = state.wrapping_mul(0xBF58_476D_1CE4_E5B9);
    state ^= state >> 27;
    state = state.wrapping_mul(0x94D0_49BB_1331_11EB);
    state ^= state >> 31;

    let ceiling = prev_sleep_ms.saturating_mul(3).max(base_ms);
    let span = ceiling.saturating_sub(base_ms);

    let sample = if span == 0 {
        base_ms
    } else {
        base_ms.saturating_add(state % span.saturating_add(1))
    };

    sample.min(max_ms)
}

/// Record representing a message or event that failed processing and was routed to the DLQ.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeadLetterRecord<T> {
    /// Original unprocessable payload.
    pub payload: T,
    /// Failure reason or error categorization tag.
    pub reason: String,
    /// Timestamp (epoch milliseconds) when the record was diverted to DLQ.
    pub timestamp_ms: i64,
    /// Total processing attempts before diverting.
    pub attempts: u32,
}

impl<T> DeadLetterRecord<T> {
    /// Constructs a new [`DeadLetterRecord`].
    pub fn new(payload: T, reason: impl Into<String>, timestamp_ms: i64, attempts: u32) -> Self {
        Self {
            payload,
            reason: reason.into(),
            timestamp_ms,
            attempts,
        }
    }
}

/// Bounded in-memory Dead-Letter Queue (DLQ) with FIFO overflow eviction.
///
/// Designed to retain failed records for inspection or replay while enforcing a strict
/// upper memory bound to prevent out-of-memory errors under sustained failures.
#[derive(Debug, Clone)]
pub struct DeadLetterQueue<T> {
    ring: VecDeque<DeadLetterRecord<T>>,
    capacity: usize,
    dropped_overflow: u64,
}

impl<T> DeadLetterQueue<T> {
    /// Creates a new bounded [`DeadLetterQueue`] with the specified maximum capacity.
    pub fn new(capacity: usize) -> Self {
        Self {
            ring: VecDeque::with_capacity(capacity),
            capacity,
            dropped_overflow: 0,
        }
    }

    /// Pushes a record into the queue.
    ///
    /// If capacity is exceeded, drops the oldest record (FIFO displacement) and
    /// increments the `dropped_overflow_count()` counter.
    pub fn push(&mut self, item: DeadLetterRecord<T>) {
        if self.capacity == 0 {
            self.dropped_overflow = self.dropped_overflow.saturating_add(1);
            return;
        }

        if self.ring.len() >= self.capacity {
            self.ring.pop_front();
            self.dropped_overflow = self.dropped_overflow.saturating_add(1);
        }
        self.ring.push_back(item);
    }

    /// Drains and returns all queued records in arrival order.
    pub fn drain(&mut self) -> Vec<DeadLetterRecord<T>> {
        self.ring.drain(..).collect()
    }

    /// Drains and returns all records matching a specific failure reason.
    ///
    /// Records not matching `reason` remain in the queue with their relative order preserved.
    pub fn drain_by_reason(&mut self, reason: &str) -> Vec<DeadLetterRecord<T>> {
        let mut matched = Vec::new();
        let mut retained = VecDeque::with_capacity(self.ring.len());

        while let Some(record) = self.ring.pop_front() {
            if record.reason == reason {
                matched.push(record);
            } else {
                retained.push_back(record);
            }
        }

        self.ring = retained;
        matched
    }

    /// Returns a histogram of pending dead-letter records grouped by reason string.
    pub fn reason_counts(&self) -> BTreeMap<String, usize> {
        let mut counts = BTreeMap::new();
        for item in &self.ring {
            *counts.entry(item.reason.clone()).or_insert(0) += 1;
        }
        counts
    }

    /// Current number of records residing in the queue.
    #[inline]
    pub fn len(&self) -> usize {
        self.ring.len()
    }

    /// Whether the queue contains no records.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.ring.is_empty()
    }

    /// Total number of records dropped due to buffer capacity overflow.
    #[inline]
    pub fn dropped_overflow_count(&self) -> u64 {
        self.dropped_overflow
    }

    /// Configured maximum capacity.
    #[inline]
    pub fn capacity(&self) -> usize {
        self.capacity
    }

    /// Clears all items currently in the queue without resetting the overflow count.
    pub fn clear(&mut self) {
        self.ring.clear();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_circuit_breaker_initial_state_closed() {
        let mut cb = CircuitBreaker::new(3, 1000, 2);
        assert_eq!(cb.state(), BreakerState::Closed);
        assert_eq!(cb.state_transitions(), 0);
        assert!(cb.allow_request(100));
        assert_eq!(cb.remaining_cooldown_ms(100), 0);
    }

    #[test]
    fn test_circuit_breaker_transitions_to_open_after_failure_threshold() {
        let mut cb = CircuitBreaker::new(2, 500, 2);
        cb.record_failure(100);
        assert_eq!(cb.state(), BreakerState::Closed);
        cb.record_failure(150);
        assert_eq!(cb.state(), BreakerState::Open);
        assert_eq!(cb.state_transitions(), 1);
        assert!(!cb.allow_request(200));
        assert_eq!(cb.remaining_cooldown_ms(200), 450);
    }

    #[test]
    fn test_circuit_breaker_cooldown_and_half_open_transition() {
        let mut cb = CircuitBreaker::new(2, 500, 2);
        cb.record_failure(100);
        cb.record_failure(150);
        assert_eq!(cb.state(), BreakerState::Open);

        // Before cooldown expires
        assert!(!cb.allow_request(600));

        // After cooldown expires -> transitions to HalfOpen
        assert!(cb.allow_request(650));
        assert_eq!(cb.state(), BreakerState::HalfOpen);
        assert_eq!(cb.state_transitions(), 2);
    }

    #[test]
    fn test_circuit_breaker_half_open_success_to_closed() {
        let mut cb = CircuitBreaker::new(1, 200, 2);
        cb.record_failure(10);
        assert_eq!(cb.state(), BreakerState::Open);

        // Advance past cooldown
        assert!(cb.allow_request(250));
        assert_eq!(cb.state(), BreakerState::HalfOpen);

        // 1st success: still half open
        cb.record_success();
        assert_eq!(cb.state(), BreakerState::HalfOpen);

        // 2nd success: closes breaker
        cb.record_success();
        assert_eq!(cb.state(), BreakerState::Closed);
        assert_eq!(cb.state_transitions(), 3);
    }

    #[test]
    fn test_circuit_breaker_half_open_failure_returns_to_open() {
        let mut cb = CircuitBreaker::new(1, 200, 2);
        cb.record_failure(50);
        assert_eq!(cb.state(), BreakerState::Open);

        assert!(cb.allow_request(300));
        assert_eq!(cb.state(), BreakerState::HalfOpen);

        cb.record_failure(310);
        assert_eq!(cb.state(), BreakerState::Open);
        assert_eq!(cb.remaining_cooldown_ms(350), 160);
    }

    #[test]
    fn test_circuit_breaker_reset() {
        let mut cb = CircuitBreaker::new(1, 500, 1);
        cb.record_failure(10);
        assert_eq!(cb.state(), BreakerState::Open);
        cb.reset();
        assert_eq!(cb.state(), BreakerState::Closed);
        assert!(cb.allow_request(20));
    }

    #[test]
    fn test_compute_exponential_backoff() {
        assert_eq!(compute_exponential_backoff_ms(0, 50, 1000), 0);
        assert_eq!(compute_exponential_backoff_ms(1, 50, 1000), 50);
        assert_eq!(compute_exponential_backoff_ms(2, 50, 1000), 100);
        assert_eq!(compute_exponential_backoff_ms(3, 50, 1000), 200);
        assert_eq!(compute_exponential_backoff_ms(4, 50, 1000), 400);
        assert_eq!(compute_exponential_backoff_ms(10, 50, 500), 500); // capped at max_ms
    }

    #[test]
    fn test_compute_decorrelated_jitter_backoff() {
        let base_ms = 100;
        let max_ms = 5000;
        let b1 = compute_decorrelated_jitter_backoff_ms(1, base_ms, 0, max_ms, 42);
        assert!(b1 >= base_ms && b1 <= max_ms);

        let b2 = compute_decorrelated_jitter_backoff_ms(2, base_ms, b1, max_ms, 42);
        assert!(b2 >= base_ms && b2 <= max_ms);

        // Jitter bounded by max_ms
        let b_capped = compute_decorrelated_jitter_backoff_ms(5, 1000, 4000, 2000, 999);
        assert!(b_capped <= 2000);
    }

    #[test]
    fn test_dead_letter_queue_push_and_drain() {
        let mut dlq = DeadLetterQueue::new(10);
        assert!(dlq.is_empty());

        dlq.push(DeadLetterRecord::new("msg-1", "schema_mismatch", 1000, 3));
        dlq.push(DeadLetterRecord::new("msg-2", "network_timeout", 1005, 5));

        assert_eq!(dlq.len(), 2);
        assert_eq!(dlq.dropped_overflow_count(), 0);

        let drained = dlq.drain();
        assert_eq!(drained.len(), 2);
        assert_eq!(drained[0].payload, "msg-1");
        assert_eq!(drained[1].payload, "msg-2");
        assert!(dlq.is_empty());
    }

    #[test]
    fn test_dead_letter_queue_bounded_overflow_drop() {
        let mut dlq = DeadLetterQueue::new(2);
        dlq.push(DeadLetterRecord::new(1, "err", 10, 1));
        dlq.push(DeadLetterRecord::new(2, "err", 20, 1));
        dlq.push(DeadLetterRecord::new(3, "err", 30, 1));

        assert_eq!(dlq.len(), 2);
        assert_eq!(dlq.dropped_overflow_count(), 1);

        let records = dlq.drain();
        assert_eq!(records[0].payload, 2);
        assert_eq!(records[1].payload, 3);
    }

    #[test]
    fn test_dead_letter_queue_drain_by_reason_and_counts() {
        let mut dlq = DeadLetterQueue::new(5);
        dlq.push(DeadLetterRecord::new("a", "deserialization", 1, 1));
        dlq.push(DeadLetterRecord::new("b", "auth_failed", 2, 2));
        dlq.push(DeadLetterRecord::new("c", "deserialization", 3, 1));

        let counts = dlq.reason_counts();
        assert_eq!(counts.get("deserialization"), Some(&2));
        assert_eq!(counts.get("auth_failed"), Some(&1));

        let auth_records = dlq.drain_by_reason("auth_failed");
        assert_eq!(auth_records.len(), 1);
        assert_eq!(auth_records[0].payload, "b");

        assert_eq!(dlq.len(), 2);
        assert_eq!(dlq.reason_counts().get("auth_failed"), None);
        assert_eq!(dlq.reason_counts().get("deserialization"), Some(&2));
    }
}
