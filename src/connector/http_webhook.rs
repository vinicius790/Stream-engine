//! Industrial-grade HTTP Webhook Connector and Delivery Pipeline.
//!
//! Provides enterprise resilience patterns for webhook delivery:
//! - Additive-Increase / Multiplicative-Decrease (AIMD) adaptive concurrency limiting.
//! - AWS decorrelated jitter exponential backoff with HTTP `Retry-After` header support.
//! - Active-passive multi-endpoint router with automatic health-checking and failover.
//! - Receiver-side cryptographic verification (HMAC-SHA256, anti-replay drift checks, idempotency keys).
//! - Complete dead-letter queue (DLQ) semantics and deterministic state polling.

#![allow(dead_code)]

use serde::{Deserialize, Serialize};
use std::collections::{HashMap, VecDeque};

// ============================================================================
// Cryptographic Primitives (Self-contained FIPS 180-4 SHA-256 and RFC 2104 HMAC)
// ============================================================================

/// Self-contained zero-dependency SHA-256 implementation conforming to FIPS 180-4.
#[derive(Debug, Clone)]
struct PureSha256 {
    state: [u32; 8],
    buffer: Vec<u8>,
    total_len: u64,
}

impl PureSha256 {
    const K: [u32; 64] = [
        0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5, 0x3956c25b, 0x59f111f1, 0x923f82a4,
        0xab1c5ed5, 0xd807aa98, 0x12835b01, 0x243185be, 0x550c7dc3, 0x72be5d74, 0x80deb1fe,
        0x9bdc06a7, 0xc19bf174, 0xe49b69c1, 0xefbe4786, 0x0fc19dc6, 0x240ca1cc, 0x2de92c6f,
        0x4a7484aa, 0x5cb0a9dc, 0x76f988da, 0x983e5152, 0xa831c66d, 0xb00327c8, 0xbf597fc7,
        0xc6e00bf3, 0xd5a79147, 0x06ca6351, 0x14292967, 0x27b70a85, 0x2e1b2138, 0x4d2c6dfc,
        0x53380d13, 0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85, 0xa2bfe8a1, 0xa81a664b,
        0xc24b8b70, 0xc76c51a3, 0xd192e819, 0xd6990624, 0xf40e3585, 0x106aa070, 0x19a4c116,
        0x1e376c08, 0x2748774c, 0x34b0bcb5, 0x391c0cb3, 0x4ed8aa4a, 0x5b9cca4f, 0x682e6ff3,
        0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208, 0x90befffa, 0xa4506ceb, 0xbef9a3f7,
        0xc67178f2,
    ];

    fn new() -> Self {
        Self {
            state: [
                0x6a09e667, 0xbb67ae85, 0x3c6ef372, 0xa54ff53a, 0x510e527f, 0x9b05688c, 0x1f83d9ab,
                0x5be0cd19,
            ],
            buffer: Vec::with_capacity(64),
            total_len: 0,
        }
    }

    fn update(&mut self, data: &[u8]) {
        self.buffer.extend_from_slice(data);
        self.total_len = self.total_len.saturating_add(data.len() as u64);
        while self.buffer.len() >= 64 {
            let mut chunk = [0u8; 64];
            chunk.copy_from_slice(&self.buffer[..64]);
            self.process_block(&chunk);
            self.buffer.drain(..64);
        }
    }

    fn process_block(&mut self, block: &[u8; 64]) {
        let mut w = [0u32; 64];
        for (i, wi) in w.iter_mut().enumerate().take(16) {
            let offset = i * 4;
            *wi = u32::from_be_bytes([
                block[offset],
                block[offset + 1],
                block[offset + 2],
                block[offset + 3],
            ]);
        }
        for i in 16..64 {
            let s0 = w[i - 15].rotate_right(7) ^ w[i - 15].rotate_right(18) ^ (w[i - 15] >> 3);
            let s1 = w[i - 2].rotate_right(17) ^ w[i - 2].rotate_right(19) ^ (w[i - 2] >> 10);
            w[i] = w[i - 16]
                .wrapping_add(s0)
                .wrapping_add(w[i - 7])
                .wrapping_add(s1);
        }

        let mut a = self.state[0];
        let mut b = self.state[1];
        let mut c = self.state[2];
        let mut d = self.state[3];
        let mut e = self.state[4];
        let mut f = self.state[5];
        let mut g = self.state[6];
        let mut h = self.state[7];

        for (i, &wi) in w.iter().enumerate() {
            let s1 = e.rotate_right(6) ^ e.rotate_right(11) ^ e.rotate_right(25);
            let ch = (e & f) ^ ((!e) & g);
            let temp1 = h
                .wrapping_add(s1)
                .wrapping_add(ch)
                .wrapping_add(Self::K[i])
                .wrapping_add(wi);
            let s0 = a.rotate_right(2) ^ a.rotate_right(13) ^ a.rotate_right(22);
            let maj = (a & b) ^ (a & c) ^ (b & c);
            let temp2 = s0.wrapping_add(maj);

            h = g;
            g = f;
            f = e;
            e = d.wrapping_add(temp1);
            d = c;
            c = b;
            b = a;
            a = temp1.wrapping_add(temp2);
        }

        self.state[0] = self.state[0].wrapping_add(a);
        self.state[1] = self.state[1].wrapping_add(b);
        self.state[2] = self.state[2].wrapping_add(c);
        self.state[3] = self.state[3].wrapping_add(d);
        self.state[4] = self.state[4].wrapping_add(e);
        self.state[5] = self.state[5].wrapping_add(f);
        self.state[6] = self.state[6].wrapping_add(g);
        self.state[7] = self.state[7].wrapping_add(h);
    }

    // `as_chunks` needs Rust 1.88 > MSRV 1.85.
    #[allow(clippy::chunks_exact_to_as_chunks)]
    fn finalize(mut self) -> [u8; 32] {
        let bit_len = self.total_len.saturating_mul(8);
        self.buffer.push(0x80);
        while (self.buffer.len() % 64) != 56 {
            self.buffer.push(0x00);
        }
        self.buffer.extend_from_slice(&bit_len.to_be_bytes());
        let buf = std::mem::take(&mut self.buffer);
        for chunk in buf.chunks_exact(64) {
            let mut block = [0u8; 64];
            block.copy_from_slice(chunk);
            self.process_block(&block);
        }
        let mut out = [0u8; 32];
        for (i, word) in self.state.iter().enumerate() {
            out[i * 4..(i + 1) * 4].copy_from_slice(&word.to_be_bytes());
        }
        out
    }

    fn digest(data: &[u8]) -> [u8; 32] {
        let mut hasher = Self::new();
        hasher.update(data);
        hasher.finalize()
    }

    fn hmac(key: &[u8], message: &[u8]) -> [u8; 32] {
        let mut k = [0u8; 64];
        if key.len() > 64 {
            let hashed_key = Self::digest(key);
            k[..32].copy_from_slice(&hashed_key);
        } else {
            k[..key.len()].copy_from_slice(key);
        }

        let mut o_key_pad = [0x5cu8; 64];
        let mut i_key_pad = [0x36u8; 64];
        for i in 0..64 {
            o_key_pad[i] ^= k[i];
            i_key_pad[i] ^= k[i];
        }

        let mut inner = Self::new();
        inner.update(&i_key_pad);
        inner.update(message);
        let inner_hash = inner.finalize();

        let mut outer = Self::new();
        outer.update(&o_key_pad);
        outer.update(&inner_hash);
        outer.finalize()
    }
}

/// Constant-time byte slice comparison to defeat side-channel timing attacks.
fn constant_time_compare(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (&x, &y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

/// Converts binary bytes to lowercase hexadecimal string representation.
fn bytes_to_hex(bytes: &[u8]) -> String {
    let mut s = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        use std::fmt::Write;
        let _ = write!(s, "{:02x}", b);
    }
    s
}

// ============================================================================
// Core Data Models and Outlier Outcomes
// ============================================================================

/// Categorical HTTP outcome received from downstream webhook receivers.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum HttpOutcome {
    /// 2xx Success: message accepted and acknowledged.
    Delivered2xx,
    /// 429 Too Many Requests: receiver or gateway rate limit triggered.
    RateLimited429,
    /// 5xx Server Error: downstream gateway or service transient failure.
    ServerError5xx,
    /// 4xx Client Error: non-retryable bad request, forbidden or unprocessable entity.
    ClientError4xx,
}

/// High-throughput payload container dispatched to webhook endpoints.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WebhookBatchRequest {
    /// Monotonically increasing batch tracking identifier.
    pub batch_id: u64,
    /// The target URI for the destination receiver.
    pub endpoint_url: String,
    /// Compatible alias for destination endpoint URL.
    pub url: String,
    /// Vector of raw event strings contained in this batch.
    pub records: Vec<String>,
    /// Serialized unified body payload.
    pub payload: String,
    /// Hex-encoded HMAC-SHA256 signature calculated across payload.
    pub signature: String,
    /// Number of delivery attempts made so far (0 for initial).
    pub attempt: usize,
    /// Duplicate alias for attempt counter.
    pub retry_count: usize,
    /// Timestamp (ms) at which this batch can next be polled for retry.
    pub next_retry_at_ms: u64,
    /// Unique idempotency key preventing duplicate side-effects.
    pub idempotency_key: String,
    /// Generation timestamp in epoch milliseconds.
    pub timestamp_ms: u64,
}

impl WebhookBatchRequest {
    /// Creates a newly initialized outbound batch request.
    pub fn new(
        batch_id: u64,
        endpoint_url: impl Into<String>,
        records: Vec<String>,
        signature: impl Into<String>,
        timestamp_ms: u64,
    ) -> Self {
        let ep = endpoint_url.into();
        let payload = records.join("\n");
        let sig = signature.into();
        let idempotency_key = format!("idemp-{}-{}", batch_id, timestamp_ms);
        Self {
            batch_id,
            url: ep.clone(),
            endpoint_url: ep,
            payload,
            records,
            signature: sig,
            attempt: 0,
            retry_count: 0,
            next_retry_at_ms: 0,
            idempotency_key,
            timestamp_ms,
        }
    }

    /// Accessor for endpoint URL.
    #[allow(clippy::misnamed_getters)] // field is named `endpoint_url`; accessor keeps the short public name
    pub fn url(&self) -> &str {
        &self.endpoint_url
    }

    /// Returns the number of individual records in this batch.
    pub fn len(&self) -> usize {
        self.records.len()
    }

    /// Returns true if the batch holds zero records.
    pub fn is_empty(&self) -> bool {
        self.records.is_empty()
    }
}

// ============================================================================
// AIMD Adaptive Concurrency Controller
// ============================================================================

/// Additive-Increase / Multiplicative-Decrease adaptive congestion controller.
///
/// Modulates in-flight request limits dynamically based on observed round-trip
/// time and rate-limiting responses, avoiding downstream saturation.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AimdConcurrencyLimiter {
    current_limit: usize,
    in_flight: usize,
    min_limit: usize,
    max_limit: usize,
    rtt_threshold_ms: u64,
    consecutive_successes: usize,
}

impl AimdConcurrencyLimiter {
    /// Constructs a new AIMD limiter within the specified operating bounds.
    pub fn new(
        initial_limit: usize,
        min_limit: usize,
        max_limit: usize,
        rtt_threshold_ms: u64,
    ) -> Self {
        let min_l = min_limit.max(1);
        let max_l = max_limit.max(min_l);
        let init_l = initial_limit.clamp(min_l, max_l);
        Self {
            current_limit: init_l,
            in_flight: 0,
            min_limit: min_l,
            max_limit: max_l,
            rtt_threshold_ms,
            consecutive_successes: 0,
        }
    }

    /// Returns true if an additional request can be dispatched under current congestion quota.
    pub fn can_dispatch(&self) -> bool {
        self.in_flight < self.current_limit
    }

    /// Attempts to allocate concurrency slot; returns true if granted.
    pub fn acquire(&mut self) -> bool {
        if self.can_dispatch() {
            self.in_flight += 1;
            true
        } else {
            false
        }
    }

    /// Records a successful delivery and increments limit if latency is within SLA.
    pub fn on_success(&mut self, latency_ms: u64) {
        if self.in_flight > 0 {
            self.in_flight -= 1;
        }
        if latency_ms <= self.rtt_threshold_ms {
            self.consecutive_successes += 1;
            if self.current_limit < self.max_limit {
                self.current_limit += 1;
            }
        }
    }

    /// Multiplicatively cuts available concurrency in half upon 429 or 503 throttling.
    pub fn on_congestion(&mut self) {
        if self.in_flight > 0 {
            self.in_flight -= 1;
        }
        self.consecutive_successes = 0;
        self.current_limit = (self.current_limit / 2).max(self.min_limit);
    }

    /// Current count of dispatched requests awaiting response.
    pub fn in_flight(&self) -> usize {
        self.in_flight
    }

    /// Current active maximum concurrency limit.
    pub fn current_limit(&self) -> usize {
        self.current_limit
    }

    /// Lower bound on allowed concurrency.
    pub fn min_limit(&self) -> usize {
        self.min_limit
    }

    /// Upper ceiling on allowed concurrency.
    pub fn max_limit(&self) -> usize {
        self.max_limit
    }
}

// ============================================================================
// AWS Decorrelated Jitter Backoff & Retry-After Parser
// ============================================================================

/// Backoff generator implementing the AWS Decorrelated Jitter algorithm.
#[derive(Debug, Clone)]
pub struct DecorrelatedJitterBackoff {
    base_ms: u64,
    max_ms: u64,
    state: u64,
}

impl DecorrelatedJitterBackoff {
    /// Creates a backoff generator with given base and cap durations.
    pub fn new(base_ms: u64, max_ms: u64) -> Self {
        Self {
            base_ms,
            max_ms,
            state: 0x9e37_79b9_7f4a_7c15,
        }
    }

    /// Deterministic fast 64-bit pseudo-random step (XorShift64*).
    fn next_u64(&mut self) -> u64 {
        let mut x = self.state;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.state = x;
        x.wrapping_mul(0x2545_f491_4f6c_dd1d)
    }

    /// Generates a pseudo-random integer uniformly bounded in `[low, high)`.
    fn gen_range(&mut self, low: u64, high: u64) -> u64 {
        if low >= high {
            return low;
        }
        let span = high - low;
        low + (self.next_u64() % span)
    }

    /// Computes sleep delay using AWS Decorrelated Jitter:
    /// `sleep = min(max_backoff, rand(base, prev_sleep * 3))`
    pub fn calculate_backoff(&mut self, attempt: usize, prev_backoff_ms: u64) -> u64 {
        if attempt == 0 {
            return self.base_ms;
        }
        let lower = self.base_ms;
        let upper = (prev_backoff_ms.max(self.base_ms).saturating_mul(3)).min(self.max_ms);
        let sample = self.gen_range(lower, upper.max(lower + 1));
        sample.clamp(self.base_ms, self.max_ms)
    }

    /// Extracts and parses the `Retry-After` header value in seconds or epoch time.
    pub fn parse_retry_after(header_value: &str, current_time_ms: u64) -> Option<u64> {
        let trimmed = header_value.trim();
        // Case 1: Simple relative seconds (e.g. "120")
        if let Ok(secs) = trimmed.parse::<u64>() {
            return Some(secs.saturating_mul(1000));
        }
        // Case 2: Numeric Unix timestamp in seconds
        if let Ok(epoch_sec) = trimmed.parse::<i64>() {
            let target_ms = (epoch_sec.max(0) as u64).saturating_mul(1000);
            if target_ms > current_time_ms {
                return Some(target_ms - current_time_ms);
            }
        }
        None
    }
}

// ============================================================================
// Multi-Endpoint Router with Active-Passive Failover
// ============================================================================

/// Health condition of an upstream destination endpoint.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum HealthStatus {
    /// Endpoint is fully operational and servicing traffic.
    Healthy,
    /// Endpoint is in half-open trial probing after outage.
    Degraded,
    /// Endpoint has exceeded consecutive error thresholds.
    Unhealthy,
}

/// State machine tracking the operational availability of an individual endpoint.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EndpointHealthState {
    pub url: String,
    pub status: HealthStatus,
    pub consecutive_failures: usize,
    pub consecutive_successes: usize,
    pub last_failure_ms: u64,
    pub failure_threshold: usize,
    pub recovery_timeout_ms: u64,
}

impl EndpointHealthState {
    /// Creates a monitored endpoint health tracker.
    pub fn new(url: impl Into<String>, failure_threshold: usize, recovery_timeout_ms: u64) -> Self {
        Self {
            url: url.into(),
            status: HealthStatus::Healthy,
            consecutive_failures: 0,
            consecutive_successes: 0,
            last_failure_ms: 0,
            failure_threshold: failure_threshold.max(1),
            recovery_timeout_ms,
        }
    }

    /// Registers a successful communication.
    pub fn record_success(&mut self) {
        self.consecutive_failures = 0;
        self.consecutive_successes += 1;
        if self.consecutive_successes >= 2 {
            self.status = HealthStatus::Healthy;
        }
    }

    /// Registers an error and trips to Unhealthy when reaching threshold.
    pub fn record_failure(&mut self, current_time_ms: u64) {
        self.consecutive_successes = 0;
        self.consecutive_failures += 1;
        self.last_failure_ms = current_time_ms;
        if self.consecutive_failures >= self.failure_threshold {
            self.status = HealthStatus::Unhealthy;
        }
    }

    /// Evaluates whether a probe can be initiated after recovery timeout.
    pub fn check_probe(&mut self, current_time_ms: u64) -> bool {
        if self.status == HealthStatus::Unhealthy
            && current_time_ms
                >= self
                    .last_failure_ms
                    .saturating_add(self.recovery_timeout_ms)
        {
            self.status = HealthStatus::Degraded;
            true
        } else {
            self.status != HealthStatus::Unhealthy
        }
    }
}

/// Active-Passive router managing primary and disaster-recovery webhook destinations.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MultiEndpointWebhookRouter {
    pub primary: EndpointHealthState,
    pub secondary: EndpointHealthState,
}

impl MultiEndpointWebhookRouter {
    /// Constructs an active-passive router.
    pub fn new(
        primary_url: impl Into<String>,
        secondary_url: impl Into<String>,
        failure_threshold: usize,
        recovery_timeout_ms: u64,
    ) -> Self {
        Self {
            primary: EndpointHealthState::new(primary_url, failure_threshold, recovery_timeout_ms),
            secondary: EndpointHealthState::new(
                secondary_url,
                failure_threshold,
                recovery_timeout_ms,
            ),
        }
    }

    /// Selects the current target destination URL depending on primary health.
    pub fn active_endpoint(&mut self, current_time_ms: u64) -> &str {
        if self.primary.check_probe(current_time_ms) {
            &self.primary.url
        } else {
            &self.secondary.url
        }
    }

    /// Feeds success feedback back into health tracking.
    pub fn record_success(&mut self, endpoint: &str) {
        if endpoint == self.primary.url {
            self.primary.record_success();
        } else if endpoint == self.secondary.url {
            self.secondary.record_success();
        }
    }

    /// Feeds failure feedback back into health tracking.
    pub fn record_failure(&mut self, endpoint: &str, current_time_ms: u64) {
        if endpoint == self.primary.url {
            self.primary.record_failure(current_time_ms);
        } else if endpoint == self.secondary.url {
            self.secondary.record_failure(current_time_ms);
        }
    }

    /// Indicates whether traffic is currently diverged to the DR secondary endpoint.
    pub fn is_using_secondary(&mut self, current_time_ms: u64) -> bool {
        !self.primary.check_probe(current_time_ms)
    }
}

// ============================================================================
// Receiver-Side Verification and Anti-Replay Guard
// ============================================================================

/// Outcome of inbound webhook payload security inspection.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WebhookVerificationResult {
    /// Cryptographic signature and freshness window verified successfully.
    Valid,
    /// Calculated HMAC signature does not match header.
    InvalidSignature,
    /// Event timestamp is outside permissible clock-skew window.
    ExpiredTimestamp { drift_ms: u64 },
    /// Duplicate idempotency key detected within deduplication window.
    DuplicateIdempotencyKey,
}

/// Inbound webhook authentication and deduplication validator.
#[derive(Debug, Clone)]
pub struct WebhookReceiverVerifier {
    secret_token: String,
    max_clock_skew_ms: u64,
    idempotency_ttl_ms: u64,
    seen_idempotency_keys: HashMap<String, u64>,
}

impl WebhookReceiverVerifier {
    /// Creates a receiver verifier configured with secret and TTL parameters.
    pub fn new(
        secret_token: impl Into<String>,
        max_clock_skew_ms: u64,
        idempotency_ttl_ms: u64,
    ) -> Self {
        Self {
            secret_token: secret_token.into(),
            max_clock_skew_ms,
            idempotency_ttl_ms,
            seen_idempotency_keys: HashMap::new(),
        }
    }

    /// Verifies authenticity, freshness and deduplication of an incoming webhook.
    pub fn verify_incoming_webhook(
        &mut self,
        raw_payload: &str,
        signature_header: &str,
        timestamp_header: u64,
        idempotency_key: &str,
        current_time_ms: u64,
    ) -> WebhookVerificationResult {
        // 1. Clock drift check (anti-replay window)
        let drift = current_time_ms.abs_diff(timestamp_header);
        if drift > self.max_clock_skew_ms {
            return WebhookVerificationResult::ExpiredTimestamp { drift_ms: drift };
        }

        // 2. Deduplication check
        self.cleanup_expired_keys(current_time_ms);
        if let Some(&seen_time) = self.seen_idempotency_keys.get(idempotency_key) {
            if current_time_ms <= seen_time.saturating_add(self.idempotency_ttl_ms) {
                return WebhookVerificationResult::DuplicateIdempotencyKey;
            }
        }

        // 3. Cryptographic signature check (constant-time)
        let expected_bytes = PureSha256::hmac(self.secret_token.as_bytes(), raw_payload.as_bytes());
        let expected_hex = bytes_to_hex(&expected_bytes);
        let provided_clean = signature_header
            .strip_prefix("sha256=")
            .unwrap_or(signature_header)
            .trim();

        if !constant_time_compare(expected_hex.as_bytes(), provided_clean.as_bytes()) {
            return WebhookVerificationResult::InvalidSignature;
        }

        // 4. Mark key as seen
        self.seen_idempotency_keys
            .insert(idempotency_key.to_string(), current_time_ms);

        WebhookVerificationResult::Valid
    }

    /// Purges expired keys from memory to bound heap consumption.
    pub fn cleanup_expired_keys(&mut self, current_time_ms: u64) {
        let ttl = self.idempotency_ttl_ms;
        self.seen_idempotency_keys
            .retain(|_, &mut seen_at| current_time_ms <= seen_at.saturating_add(ttl));
    }
}

// ============================================================================
// HttpWebhookSink Engine Implementation
// ============================================================================

/// Enterprise Webhook Sink orchestrating batching, signing, congestion control,
/// retries, failovers, and dead-letter queueing.
#[derive(Debug, Clone)]
pub struct HttpWebhookSink {
    endpoint_url: String,
    secret_token: String,
    max_retries: usize,
    batch_size: usize,
    next_batch_id: u64,
    pending_records: Vec<String>,
    in_flight_batches: HashMap<u64, WebhookBatchRequest>,
    retry_queue: VecDeque<WebhookBatchRequest>,
    dead_letter_queue: Vec<WebhookBatchRequest>,
    delivered_count: usize,
    concurrency_limiter: AimdConcurrencyLimiter,
    backoff: DecorrelatedJitterBackoff,
    prev_backoff_ms: u64,
    router: Option<MultiEndpointWebhookRouter>,
}

impl HttpWebhookSink {
    /// Creates a new webhook sink targeting a primary endpoint.
    pub fn new(
        endpoint_url: impl Into<String>,
        secret_token: impl Into<String>,
        max_retries: usize,
    ) -> Self {
        let ep = endpoint_url.into();
        Self {
            endpoint_url: ep,
            secret_token: secret_token.into(),
            max_retries,
            batch_size: 10,
            next_batch_id: 1,
            pending_records: Vec::new(),
            in_flight_batches: HashMap::new(),
            retry_queue: VecDeque::new(),
            dead_letter_queue: Vec::new(),
            delivered_count: 0,
            concurrency_limiter: AimdConcurrencyLimiter::new(4, 1, 32, 250),
            backoff: DecorrelatedJitterBackoff::new(100, 15_000),
            prev_backoff_ms: 100,
            router: None,
        }
    }

    /// Attaches an active-passive multi-endpoint router.
    pub fn with_router(mut self, router: MultiEndpointWebhookRouter) -> Self {
        self.router = Some(router);
        self
    }

    /// Overrides maximum record capacity per batch.
    pub fn with_batch_size(mut self, batch_size: usize) -> Self {
        self.batch_size = batch_size.max(1);
        self
    }

    /// Computes the HMAC-SHA256 signature for an arbitrary payload string.
    pub fn compute_signature(&self, payload: &str) -> String {
        let digest = PureSha256::hmac(self.secret_token.as_bytes(), payload.as_bytes());
        bytes_to_hex(&digest)
    }

    /// Enqueues an individual event record for batching.
    pub fn enqueue(&mut self, record: impl Into<String>) {
        self.pending_records.push(record.into());
    }

    /// Flushes accumulated pending events into a signed batch request if concurrency permits.
    pub fn flush(&mut self, current_time_ms: u64) -> Option<WebhookBatchRequest> {
        if self.pending_records.is_empty() {
            return None;
        }

        if !self.concurrency_limiter.can_dispatch() {
            return None;
        }

        let count = self.batch_size.min(self.pending_records.len());
        let records: Vec<String> = self.pending_records.drain(..count).collect();
        let payload = records.join("\n");
        let signature = self.compute_signature(&payload);
        let batch_id = self.next_batch_id;
        self.next_batch_id += 1;

        let active_url = if let Some(ref mut router) = self.router {
            router.active_endpoint(current_time_ms).to_string()
        } else {
            self.endpoint_url.clone()
        };

        let mut request =
            WebhookBatchRequest::new(batch_id, active_url, records, signature, current_time_ms);
        request.payload = payload;

        self.concurrency_limiter.acquire();
        self.in_flight_batches.insert(batch_id, request.clone());

        Some(request)
    }

    /// Handles HTTP responses without custom headers.
    pub fn handle_response(
        &mut self,
        batch_id: u64,
        outcome: HttpOutcome,
        current_time_ms: u64,
    ) -> bool {
        let empty_headers = HashMap::new();
        self.handle_response_with_headers(batch_id, outcome, &empty_headers, current_time_ms)
    }

    /// Handles an HTTP response with explicit header inspection (e.g. `Retry-After`).
    pub fn handle_response_with_headers(
        &mut self,
        batch_id: u64,
        outcome: HttpOutcome,
        headers: &HashMap<String, String>,
        current_time_ms: u64,
    ) -> bool {
        let request = match self.in_flight_batches.remove(&batch_id) {
            Some(req) => req,
            None => return false,
        };

        match outcome {
            HttpOutcome::Delivered2xx => {
                let latency_ms = current_time_ms.saturating_sub(request.timestamp_ms);
                self.concurrency_limiter.on_success(latency_ms);
                if let Some(ref mut router) = self.router {
                    router.record_success(&request.endpoint_url);
                }
                self.delivered_count += 1;
                true
            }
            HttpOutcome::RateLimited429 | HttpOutcome::ServerError5xx => {
                self.concurrency_limiter.on_congestion();
                if let Some(ref mut router) = self.router {
                    router.record_failure(&request.endpoint_url, current_time_ms);
                }

                // Respect Retry-After header when provided
                let retry_delay = headers
                    .iter()
                    .find(|(k, _)| k.eq_ignore_ascii_case("retry-after"))
                    .and_then(|(_, v)| {
                        DecorrelatedJitterBackoff::parse_retry_after(v, current_time_ms)
                    })
                    .unwrap_or_else(|| {
                        let delay = self
                            .backoff
                            .calculate_backoff(request.attempt + 1, self.prev_backoff_ms);
                        self.prev_backoff_ms = delay;
                        delay
                    });

                if request.attempt < self.max_retries {
                    let mut retried = request;
                    retried.attempt += 1;
                    retried.retry_count += 1;
                    retried.next_retry_at_ms = current_time_ms.saturating_add(retry_delay);
                    self.retry_queue.push_back(retried);
                } else {
                    self.dead_letter_queue.push(request);
                }
                false
            }
            HttpOutcome::ClientError4xx => {
                // Non-transient client failure, immediate dead-letter
                self.concurrency_limiter.on_congestion();
                self.dead_letter_queue.push(request);
                false
            }
        }
    }

    /// Polls batches ready for retry whose backoff deadline has elapsed.
    pub fn poll_due_retries(&mut self, current_time_ms: u64) -> Vec<WebhookBatchRequest> {
        let mut ready = Vec::new();
        let mut deferred = VecDeque::new();

        while let Some(mut req) = self.retry_queue.pop_front() {
            if req.next_retry_at_ms <= current_time_ms && self.concurrency_limiter.can_dispatch() {
                if let Some(ref mut router) = self.router {
                    let fresh_url = router.active_endpoint(current_time_ms).to_string();
                    req.endpoint_url = fresh_url.clone();
                    req.url = fresh_url;
                }
                self.concurrency_limiter.acquire();
                self.in_flight_batches.insert(req.batch_id, req.clone());
                ready.push(req);
            } else {
                deferred.push_back(req);
            }
        }
        self.retry_queue = deferred;
        ready
    }

    /// Total number of batches successfully delivered (2xx).
    pub fn delivered_count(&self) -> usize {
        self.delivered_count
    }

    /// Total number of batches dispatched to the Dead Letter Queue.
    pub fn failed_batches(&self) -> usize {
        self.dead_letter_queue.len()
    }

    /// Reference to the dead letter queue storage.
    pub fn dead_letter_queue(&self) -> &[WebhookBatchRequest] {
        &self.dead_letter_queue
    }

    /// Returns current in-flight batch count.
    pub fn in_flight_count(&self) -> usize {
        self.in_flight_batches.len()
    }

    /// Returns pending un-batched record count.
    pub fn pending_records_count(&self) -> usize {
        self.pending_records.len()
    }

    /// Returns active concurrency limiter reference.
    pub fn limiter(&self) -> &AimdConcurrencyLimiter {
        &self.concurrency_limiter
    }
}

// ============================================================================
// Exhaustive Unit Test Suite (14 Tests)
// ============================================================================

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_aimd_concurrency_additive_increase() {
        let mut limiter = AimdConcurrencyLimiter::new(2, 1, 5, 100);
        assert_eq!(limiter.current_limit(), 2);

        // Low latency requests trigger additive increase
        limiter.acquire();
        limiter.on_success(50);
        assert_eq!(limiter.current_limit(), 3);

        limiter.acquire();
        limiter.on_success(80);
        assert_eq!(limiter.current_limit(), 4);

        limiter.acquire();
        limiter.on_success(99);
        assert_eq!(limiter.current_limit(), 5);

        // Capped at max_limit
        limiter.acquire();
        limiter.on_success(40);
        assert_eq!(limiter.current_limit(), 5);
    }

    #[test]
    fn test_aimd_concurrency_multiplicative_decrease_on_429() {
        let mut limiter = AimdConcurrencyLimiter::new(8, 2, 16, 100);
        assert_eq!(limiter.current_limit(), 8);

        limiter.acquire();
        limiter.on_congestion();
        assert_eq!(limiter.current_limit(), 4);

        limiter.acquire();
        limiter.on_congestion();
        assert_eq!(limiter.current_limit(), 2);

        // Never falls below min_limit
        limiter.acquire();
        limiter.on_congestion();
        assert_eq!(limiter.current_limit(), 2);
    }

    #[test]
    fn test_aimd_concurrency_respects_max_and_min_limits() {
        let mut limiter = AimdConcurrencyLimiter::new(1, 1, 2, 50);
        assert!(limiter.can_dispatch());
        assert!(limiter.acquire());
        assert_eq!(limiter.in_flight(), 1);

        assert!(!limiter.can_dispatch());
        assert!(!limiter.acquire());

        // Successful completion frees in_flight slot
        limiter.on_success(20);
        assert_eq!(limiter.in_flight(), 0);
        assert_eq!(limiter.current_limit(), 2);
    }

    #[test]
    fn test_decorrelated_jitter_backoff_bounds() {
        let mut backoff = DecorrelatedJitterBackoff::new(100, 2_000);
        let mut prev = 100;
        for attempt in 1..=5 {
            let delay = backoff.calculate_backoff(attempt, prev);
            assert!(delay >= 100);
            assert!(delay <= 2_000);
            prev = delay;
        }
    }

    #[test]
    fn test_retry_after_header_parsing_and_priority() {
        assert_eq!(
            DecorrelatedJitterBackoff::parse_retry_after("15", 5_000),
            Some(15_000)
        );
        assert_eq!(
            DecorrelatedJitterBackoff::parse_retry_after("   60  ", 1_000),
            Some(60_000)
        );
        assert_eq!(
            DecorrelatedJitterBackoff::parse_retry_after("invalid", 1_000),
            None
        );
    }

    #[test]
    fn test_http_webhook_sink_enqueue_and_flush() {
        let mut sink = HttpWebhookSink::new("https://api.example.com/events", "secret-token", 3)
            .with_batch_size(2);

        sink.enqueue("record-1");
        sink.enqueue("record-2");
        sink.enqueue("record-3");

        let batch1 = sink.flush(1_000).expect("Should flush first batch");
        assert_eq!(batch1.batch_id, 1);
        assert_eq!(batch1.records.len(), 2);
        assert_eq!(batch1.payload, "record-1\nrecord-2");
        assert!(!batch1.signature.is_empty());
        assert_eq!(batch1.timestamp_ms, 1_000);

        let batch2 = sink.flush(1_010).expect("Should flush second batch");
        assert_eq!(batch2.batch_id, 2);
        assert_eq!(batch2.records.len(), 1);
    }

    #[test]
    fn test_http_webhook_sink_successful_delivery_2xx() {
        let mut sink = HttpWebhookSink::new("https://api.example.com/events", "secret-token", 3);
        sink.enqueue("item-1");

        let batch = sink.flush(1_000).unwrap();
        assert_eq!(sink.in_flight_count(), 1);

        let delivered = sink.handle_response(batch.batch_id, HttpOutcome::Delivered2xx, 1_050);
        assert!(delivered);
        assert_eq!(sink.delivered_count(), 1);
        assert_eq!(sink.in_flight_count(), 0);
    }

    #[test]
    fn test_http_webhook_sink_retry_flow_and_poll_due() {
        let mut sink = HttpWebhookSink::new("https://api.example.com/events", "secret-token", 2);
        sink.enqueue("event-retry");

        let batch = sink.flush(1_000).unwrap();
        let mut headers = HashMap::new();
        headers.insert("Retry-After".to_string(), "5".to_string()); // 5000 ms

        let handled = sink.handle_response_with_headers(
            batch.batch_id,
            HttpOutcome::RateLimited429,
            &headers,
            1_020,
        );
        assert!(!handled);

        // Before deadline at t=5_000
        let due_early = sink.poll_due_retries(4_000);
        assert!(due_early.is_empty());

        // At or after deadline at t=6_020
        let due_later = sink.poll_due_retries(6_100);
        assert_eq!(due_later.len(), 1);
        assert_eq!(due_later[0].batch_id, batch.batch_id);
        assert_eq!(due_later[0].attempt, 1);
    }

    #[test]
    fn test_http_webhook_sink_max_retries_dead_letter() {
        let mut sink = HttpWebhookSink::new("https://api.example.com/events", "secret-token", 1);
        sink.enqueue("fatal-event");

        let batch = sink.flush(1_000).unwrap();
        // First failure -> retried
        sink.handle_response(batch.batch_id, HttpOutcome::ServerError5xx, 1_050);
        let retries = sink.poll_due_retries(20_000);
        assert_eq!(retries.len(), 1);

        // Second failure -> exceeds max_retries (1) -> Dead Letter Queue
        sink.handle_response(retries[0].batch_id, HttpOutcome::ServerError5xx, 20_050);
        assert_eq!(sink.failed_batches(), 1);
        assert_eq!(sink.dead_letter_queue()[0].batch_id, batch.batch_id);
    }

    #[test]
    fn test_http_webhook_sink_client_error_4xx_no_retry() {
        let mut sink = HttpWebhookSink::new("https://api.example.com/events", "secret-token", 3);
        sink.enqueue("bad-client-request");

        let batch = sink.flush(1_000).unwrap();
        let delivered = sink.handle_response(batch.batch_id, HttpOutcome::ClientError4xx, 1_050);
        assert!(!delivered);
        // Immediately sent to dead letter queue without retry
        assert_eq!(sink.failed_batches(), 1);
        assert!(sink.poll_due_retries(100_000).is_empty());
    }

    #[test]
    fn test_multi_endpoint_router_failover_to_secondary() {
        let mut router = MultiEndpointWebhookRouter::new(
            "https://primary.endpoint.internal",
            "https://secondary.dr.internal",
            2,
            10_000,
        );

        assert_eq!(
            router.active_endpoint(1_000),
            "https://primary.endpoint.internal"
        );

        // First failure
        router.record_failure("https://primary.endpoint.internal", 1_000);
        assert_eq!(
            router.active_endpoint(1_000),
            "https://primary.endpoint.internal"
        );

        // Second failure reaches threshold -> triggers failover to secondary
        router.record_failure("https://primary.endpoint.internal", 1_100);
        assert!(router.is_using_secondary(1_100));
        assert_eq!(
            router.active_endpoint(1_100),
            "https://secondary.dr.internal"
        );
    }

    #[test]
    fn test_multi_endpoint_router_recovery_to_primary() {
        let mut router = MultiEndpointWebhookRouter::new(
            "https://primary.endpoint.internal",
            "https://secondary.dr.internal",
            1,
            5_000,
        );

        router.record_failure("https://primary.endpoint.internal", 1_000);
        assert_eq!(
            router.active_endpoint(2_000),
            "https://secondary.dr.internal"
        );

        // After recovery timeout (5000ms), primary enters Degraded/probe
        assert_eq!(
            router.active_endpoint(6_500),
            "https://primary.endpoint.internal"
        );

        // Two successful responses restore primary to Healthy
        router.record_success("https://primary.endpoint.internal");
        router.record_success("https://primary.endpoint.internal");
        assert_eq!(router.primary.status, HealthStatus::Healthy);
    }

    #[test]
    fn test_webhook_receiver_signature_and_replay_validation() {
        let secret = "receiver-secret-key-12345";
        let mut verifier = WebhookReceiverVerifier::new(secret, 60_000, 300_000);
        let payload = "{\"event\":\"order_placed\",\"amount\":99.50}";

        let expected_bytes = PureSha256::hmac(secret.as_bytes(), payload.as_bytes());
        let valid_signature = format!("sha256={}", bytes_to_hex(&expected_bytes));

        // 1. Valid webhook
        let res = verifier.verify_incoming_webhook(
            payload,
            &valid_signature,
            10_000,
            "idemp-001",
            10_500,
        );
        assert_eq!(res, WebhookVerificationResult::Valid);

        // 2. Tampered signature
        let tampered_sig =
            "sha256=0000000000000000000000000000000000000000000000000000000000000000";
        let res_tampered =
            verifier.verify_incoming_webhook(payload, tampered_sig, 10_000, "idemp-002", 10_500);
        assert_eq!(res_tampered, WebhookVerificationResult::InvalidSignature);

        // 3. Stale timestamp (replay attack)
        let res_stale = verifier.verify_incoming_webhook(
            payload,
            &valid_signature,
            10_000,
            "idemp-003",
            100_000,
        );
        assert!(matches!(
            res_stale,
            WebhookVerificationResult::ExpiredTimestamp { .. }
        ));
    }

    #[test]
    fn test_webhook_receiver_idempotency_deduplication() {
        let secret = "dedup-secret";
        let mut verifier = WebhookReceiverVerifier::new(secret, 60_000, 500_000);
        let payload = "payload-data";

        let signature = bytes_to_hex(&PureSha256::hmac(secret.as_bytes(), payload.as_bytes()));

        // Initial arrival
        let first =
            verifier.verify_incoming_webhook(payload, &signature, 5_000, "dup-key-99", 5_100);
        assert_eq!(first, WebhookVerificationResult::Valid);

        // Replay of same idempotency key
        let second =
            verifier.verify_incoming_webhook(payload, &signature, 5_000, "dup-key-99", 5_200);
        assert_eq!(second, WebhookVerificationResult::DuplicateIdempotencyKey);
    }
}
