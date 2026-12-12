//! Industrial-Grade Multi-Tier Dead Letter Queue (DLQ) Router
//!
//! Provides enterprise resilience for streaming connectors:
//! - Multi-tier retry routing (FastRetry -> SlowRetry -> PermanentArchive)
//! - Stacktrace / error message fingerprinting and clustering
//! - Memory budget management with FIFO/priority eviction
//! - Replay mutation and repair engine for dead-letter recovery
//! - Token-bucket rate limited replay drainer

#![allow(dead_code)]

use serde::{Deserialize, Serialize};
use std::collections::{HashMap, VecDeque};

// ============================================================================
// Core Enums & Data Structures
// ============================================================================

/// Categorization of message processing failures.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum ErrorCategory {
    /// Transient network glitches (e.g. timeout, connection reset). Suitable for fast retry.
    TransientNetwork,
    /// Upstream/downstream rate limiting. Backoff required; routes to slow retry.
    RateLimitExceeded,
    /// Schema validation or decoding mismatch. Non-retryable without payload mutation.
    SchemaMismatch,
    /// Corrupted payload bytes. Non-retryable without repair.
    CorruptedPayload,
    /// Unrecoverable business rule or data integrity violation.
    PoisonPill,
}

impl ErrorCategory {
    /// Returns true if the error category represents a temporary, retryable condition.
    pub fn is_retryable(&self) -> bool {
        matches!(self, Self::TransientNetwork | Self::RateLimitExceeded)
    }

    /// Default tier routing based on error nature.
    pub fn default_tier(&self) -> DlqTier {
        match self {
            Self::TransientNetwork => DlqTier::FastRetry,
            Self::RateLimitExceeded => DlqTier::SlowRetry,
            Self::SchemaMismatch | Self::CorruptedPayload | Self::PoisonPill => {
                DlqTier::PermanentArchive
            }
        }
    }

    /// Descriptive string slice for logging and telemetry.
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::TransientNetwork => "TransientNetwork",
            Self::RateLimitExceeded => "RateLimitExceeded",
            Self::SchemaMismatch => "SchemaMismatch",
            Self::CorruptedPayload => "CorruptedPayload",
            Self::PoisonPill => "PoisonPill",
        }
    }
}

/// Destination tier in the multi-tier DLQ architecture.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum DlqTier {
    /// Immediate, tight backoff queue for quick transient recovery.
    FastRetry,
    /// Exponential / long backoff queue for throttled or recovering services.
    SlowRetry,
    /// Dead archive for unrecoverable errors requiring human or automated repair.
    PermanentArchive,
}

impl DlqTier {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::FastRetry => "FastRetry",
            Self::SlowRetry => "SlowRetry",
            Self::PermanentArchive => "PermanentArchive",
        }
    }
}

/// Metadata envelope wrapping a failed message inside the DLQ system.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DlqEnvelope {
    pub message_id: String,
    pub payload: Vec<u8>,
    pub error_category: ErrorCategory,
    pub error_message: String,
    pub retry_count: u32,
    pub max_retries: u32,
    pub created_at_ms: u64,
    pub next_retry_at_ms: u64,
    pub headers: HashMap<String, String>,
    pub fingerprint: String,
}

impl DlqEnvelope {
    /// Creates a new DLQ envelope with initial default retry counters.
    pub fn new(
        message_id: impl Into<String>,
        payload: Vec<u8>,
        error_category: ErrorCategory,
        error_message: impl Into<String>,
        now_ms: u64,
    ) -> Self {
        let msg_id = message_id.into();
        let err_msg = error_message.into();
        Self {
            message_id: msg_id,
            payload,
            error_category,
            error_message: err_msg,
            retry_count: 0,
            max_retries: 5,
            created_at_ms: now_ms,
            next_retry_at_ms: now_ms,
            headers: HashMap::new(),
            fingerprint: String::new(),
        }
    }

    /// Convenient accessor for envelope ID.
    pub fn id(&self) -> &str {
        &self.message_id
    }

    /// Sets explicit retry limits.
    pub fn with_retries(mut self, retry_count: u32, max_retries: u32) -> Self {
        self.retry_count = retry_count;
        self.max_retries = max_retries;
        self
    }

    /// Appends or updates a metadata header.
    pub fn with_header(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.headers.insert(key.into(), value.into());
        self
    }

    /// Estimates total memory footprint in bytes for budget accounting.
    pub fn estimated_size(&self) -> usize {
        let headers_size: usize = self
            .headers
            .iter()
            .map(|(k, v)| k.len() + v.len() + 16)
            .sum();
        std::mem::size_of::<Self>()
            + self.message_id.len()
            + self.payload.len()
            + self.error_message.len()
            + self.fingerprint.len()
            + headers_size
    }
}

// ============================================================================
// Failure Fingerprinting & Clustering
// ============================================================================

/// Normalizes error strings and stacktraces into deterministic signatures.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FailureFingerprinter {
    pub mask_numbers: bool,
    pub mask_uuids: bool,
    pub mask_ips: bool,
    pub mask_hex: bool,
}

impl Default for FailureFingerprinter {
    fn default() -> Self {
        Self {
            mask_numbers: true,
            mask_uuids: true,
            mask_ips: true,
            mask_hex: true,
        }
    }
}

impl FailureFingerprinter {
    pub fn new() -> Self {
        Self::default()
    }

    /// Normalizes numbers, UUIDs, IPs, and hex IDs into replacement tokens.
    pub fn normalize(&self, raw: &str) -> String {
        let mut words = Vec::new();
        for token in raw.split_whitespace() {
            words.push(self.normalize_token(token));
        }
        words.join(" ")
    }

    /// Generates a persistent fingerprint string combining category and normalized hash.
    pub fn fingerprint(&self, category: ErrorCategory, raw: &str) -> String {
        let normalized = self.normalize(raw);
        let hash = fnv1a_hash(&format!("{}:{}", category.as_str(), normalized));
        format!("{}:{:016x}", category.as_str(), hash)
    }

    fn normalize_token(&self, token: &str) -> String {
        let trim_chars: &[char] = &['"', '\'', '(', ')', '[', ']', '{', '}', ',', ';'];
        let prefix_len = token.chars().take_while(|c| trim_chars.contains(c)).count();
        let suffix_len = token
            .chars()
            .rev()
            .take_while(|c| trim_chars.contains(c) || *c == ':' || *c == '.')
            .count();

        if prefix_len + suffix_len >= token.len() {
            return token.to_string();
        }

        let core = &token[prefix_len..token.len() - suffix_len];
        let prefix = &token[..prefix_len];
        let suffix = &token[token.len() - suffix_len..];

        let normalized_core = if self.mask_uuids && is_uuid_str(core) {
            "<UUID>".to_string()
        } else if self.mask_ips && is_ipv4_str(core) {
            "<IP>".to_string()
        } else if self.mask_hex && is_hex_str(core) {
            "<HEX>".to_string()
        } else if self.mask_numbers && core.chars().all(|c| c.is_ascii_digit()) {
            "<NUM>".to_string()
        } else {
            // Handle compound addresses like 192.168.1.1:8080 or shard_42
            if let Some(colon_idx) = core.rfind(':') {
                let host_part = &core[..colon_idx];
                let port_part = &core[colon_idx + 1..];
                if self.mask_ips
                    && is_ipv4_str(host_part)
                    && port_part.chars().all(|c| c.is_ascii_digit())
                {
                    "<IP>:<NUM>".to_string()
                } else if port_part.chars().all(|c| c.is_ascii_digit()) && self.mask_numbers {
                    format!("{}:<NUM>", host_part)
                } else {
                    self.mask_embedded_digits(core)
                }
            } else {
                self.mask_embedded_digits(core)
            }
        };

        format!("{}{}{}", prefix, normalized_core, suffix)
    }

    fn mask_embedded_digits(&self, s: &str) -> String {
        if !self.mask_numbers {
            return s.to_string();
        }
        let mut out = String::with_capacity(s.len());
        let mut in_digits = false;
        for c in s.chars() {
            if c.is_ascii_digit() {
                if !in_digits {
                    out.push_str("<NUM>");
                    in_digits = true;
                }
            } else {
                in_digits = false;
                out.push(c);
            }
        }
        out
    }
}

fn fnv1a_hash(data: &str) -> u64 {
    const FNV_OFFSET_BASIS: u64 = 0xcbf29ce484222325;
    const FNV_PRIME: u64 = 0x100000001b3;
    let mut hash = FNV_OFFSET_BASIS;
    for byte in data.as_bytes() {
        hash ^= *byte as u64;
        hash = hash.wrapping_mul(FNV_PRIME);
    }
    hash
}

fn is_ipv4_str(s: &str) -> bool {
    let parts: Vec<&str> = s.split('.').collect();
    if parts.len() != 4 {
        return false;
    }
    for part in parts {
        if part.is_empty() || part.len() > 3 || !part.chars().all(|c| c.is_ascii_digit()) {
            return false;
        }
        if let Ok(num) = part.parse::<u16>() {
            if num > 255 {
                return false;
            }
        } else {
            return false;
        }
    }
    true
}

fn is_uuid_str(s: &str) -> bool {
    if s.len() != 36 {
        return false;
    }
    let b = s.as_bytes();
    if b[8] != b'-' || b[13] != b'-' || b[18] != b'-' || b[23] != b'-' {
        return false;
    }
    for (i, &byte) in b.iter().enumerate() {
        if i == 8 || i == 13 || i == 18 || i == 23 {
            continue;
        }
        if !byte.is_ascii_hexdigit() {
            return false;
        }
    }
    true
}

fn is_hex_str(s: &str) -> bool {
    if (s.starts_with("0x") || s.starts_with("0X")) && s.len() > 2 {
        s[2..].chars().all(|c| c.is_ascii_hexdigit())
    } else {
        false
    }
}

/// Aggregated statistical summary for an error cluster.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ErrorClusterSummary {
    pub fingerprint: String,
    pub normalized_template: String,
    pub sample_message: String,
    pub category: ErrorCategory,
    pub failure_count: u64,
    pub first_seen_ms: u64,
    pub last_seen_ms: u64,
    pub affected_message_ids: Vec<String>,
}

impl ErrorClusterSummary {
    pub fn new(
        fingerprint: String,
        normalized_template: String,
        sample_message: String,
        category: ErrorCategory,
        now_ms: u64,
        message_id: String,
    ) -> Self {
        Self {
            fingerprint,
            normalized_template,
            sample_message,
            category,
            failure_count: 1,
            first_seen_ms: now_ms,
            last_seen_ms: now_ms,
            affected_message_ids: vec![message_id],
        }
    }

    pub fn record_occurrence(&mut self, now_ms: u64, message_id: String) {
        self.failure_count += 1;
        self.last_seen_ms = now_ms;
        if self.affected_message_ids.len() < 50 {
            self.affected_message_ids.push(message_id);
        }
    }
}

// ============================================================================
// Payload Mutation & Repair Engine
// ============================================================================

/// Function signature for payload transformation closures.
pub type PayloadTransform = std::sync::Arc<dyn Fn(&[u8]) -> Result<Vec<u8>, String> + Send + Sync>;

/// Remediation rule applied to archived payloads to enable safe re-injection.
#[derive(Clone)]
pub struct PayloadRepairRule {
    pub rule_id: String,
    pub description: String,
    pub target_category: Option<ErrorCategory>,
    pub target_fingerprint: Option<String>,
    pub transform: PayloadTransform,
}

impl PayloadRepairRule {
    /// Creates a generic repair rule with an arbitrary transform function.
    pub fn new<F>(rule_id: impl Into<String>, description: impl Into<String>, transform: F) -> Self
    where
        F: Fn(&[u8]) -> Result<Vec<u8>, String> + Send + Sync + 'static,
    {
        Self {
            rule_id: rule_id.into(),
            description: description.into(),
            target_category: None,
            target_fingerprint: None,
            transform: std::sync::Arc::new(transform),
        }
    }

    /// Targets only failures of a specific category.
    pub fn for_category<F>(
        rule_id: impl Into<String>,
        description: impl Into<String>,
        category: ErrorCategory,
        transform: F,
    ) -> Self
    where
        F: Fn(&[u8]) -> Result<Vec<u8>, String> + Send + Sync + 'static,
    {
        Self {
            rule_id: rule_id.into(),
            description: description.into(),
            target_category: Some(category),
            target_fingerprint: None,
            transform: std::sync::Arc::new(transform),
        }
    }

    /// Targets only failures belonging to a specific cluster fingerprint.
    pub fn for_fingerprint<F>(
        rule_id: impl Into<String>,
        description: impl Into<String>,
        fingerprint: impl Into<String>,
        transform: F,
    ) -> Self
    where
        F: Fn(&[u8]) -> Result<Vec<u8>, String> + Send + Sync + 'static,
    {
        Self {
            rule_id: rule_id.into(),
            description: description.into(),
            target_category: None,
            target_fingerprint: Some(fingerprint.into()),
            transform: std::sync::Arc::new(transform),
        }
    }

    /// Convenient byte-level search & replace repair rule.
    pub fn replace_bytes(
        rule_id: impl Into<String>,
        description: impl Into<String>,
        target: Vec<u8>,
        replacement: Vec<u8>,
    ) -> Self {
        Self::new(rule_id, description, move |payload| {
            if target.is_empty() {
                return Ok(payload.to_vec());
            }
            let mut out = Vec::new();
            let mut i = 0;
            while i < payload.len() {
                if i + target.len() <= payload.len()
                    && &payload[i..i + target.len()] == target.as_slice()
                {
                    out.extend_from_slice(&replacement);
                    i += target.len();
                } else {
                    out.push(payload[i]);
                    i += 1;
                }
            }
            Ok(out)
        })
    }
}

// ============================================================================
// Token-Bucket Rate Limiter for Replay
// ============================================================================

/// Token-bucket rate controller to prevent flooding downstream consumers during DLQ drainage.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReplayRateController {
    pub capacity: f64,
    pub refill_rate_per_sec: f64,
    pub current_tokens: f64,
    pub last_refill_ms: u64,
}

impl ReplayRateController {
    pub fn new(capacity: f64, refill_rate_per_sec: f64, initial_now_ms: u64) -> Self {
        Self {
            capacity: capacity.max(1.0),
            refill_rate_per_sec: refill_rate_per_sec.max(0.01),
            current_tokens: capacity.max(1.0),
            last_refill_ms: initial_now_ms,
        }
    }

    pub fn refill(&mut self, now_ms: u64) {
        if now_ms <= self.last_refill_ms {
            return;
        }
        let elapsed_ms = now_ms - self.last_refill_ms;
        let added_tokens = (elapsed_ms as f64 / 1000.0) * self.refill_rate_per_sec;
        self.current_tokens = (self.current_tokens + added_tokens).min(self.capacity);
        self.last_refill_ms = now_ms;
    }

    pub fn try_acquire(&mut self, tokens: f64, now_ms: u64) -> bool {
        self.refill(now_ms);
        if self.current_tokens >= tokens {
            self.current_tokens -= tokens;
            true
        } else {
            false
        }
    }

    pub fn available_tokens(&mut self, now_ms: u64) -> f64 {
        self.refill(now_ms);
        self.current_tokens
    }

    pub fn reset(&mut self, tokens: f64, now_ms: u64) {
        self.current_tokens = tokens.min(self.capacity);
        self.last_refill_ms = now_ms;
    }
}

// ============================================================================
// Telemetry & Configuration
// ============================================================================

/// Configuration settings for MultiTierDlqRouter.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DlqRouterConfig {
    pub max_fast_retries: u32,
    pub max_slow_retries: u32,
    pub fast_retry_delay_ms: u64,
    pub slow_retry_delay_ms: u64,
    pub max_memory_bytes: usize,
}

impl Default for DlqRouterConfig {
    fn default() -> Self {
        Self {
            max_fast_retries: 3,
            max_slow_retries: 5,
            fast_retry_delay_ms: 250,
            slow_retry_delay_ms: 2_000,
            max_memory_bytes: 64 * 1024 * 1024, // 64 MB default
        }
    }
}

/// Snapshot report of DLQ memory usage, throughput, and cluster counts.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DlqTelemetryReport {
    pub fast_retry_count: usize,
    pub slow_retry_count: usize,
    pub permanent_archive_count: usize,
    pub total_pending_retries: usize,
    pub total_memory_bytes: usize,
    pub max_memory_bytes: usize,
    pub memory_utilization_ratio: f64,
    pub evicted_envelopes_count: u64,
    pub evicted_bytes_total: u64,
    pub total_routed_failures: u64,
    pub total_replayed_count: u64,
    pub total_repaired_count: u64,
    pub counts_by_category: HashMap<ErrorCategory, u64>,
    pub clusters_count: usize,
}

// ============================================================================
// MultiTierDlqRouter Implementation
// ============================================================================

/// High-performance multi-tier DLQ router coordinating retries, archives, and mutations.
pub struct MultiTierDlqRouter {
    pub fast_retry_queue: VecDeque<DlqEnvelope>,
    pub slow_retry_queue: VecDeque<DlqEnvelope>,
    pub permanent_archive: VecDeque<DlqEnvelope>,
    pub max_fast_retries: u32,
    pub max_slow_retries: u32,
    pub fast_retry_delay_ms: u64,
    pub slow_retry_delay_ms: u64,
    pub max_memory_bytes: usize,
    pub current_memory_bytes: usize,
    pub evicted_envelopes_count: u64,
    pub evicted_bytes_total: u64,
    pub total_routed_failures: u64,
    pub total_replayed_count: u64,
    pub total_repaired_count: u64,
    pub counts_by_category: HashMap<ErrorCategory, u64>,
    pub fingerprinter: FailureFingerprinter,
    pub clusters: HashMap<String, ErrorClusterSummary>,
    pub repair_rules: HashMap<String, PayloadRepairRule>,
    pub replay_rate_controller: Option<ReplayRateController>,
}

impl Default for MultiTierDlqRouter {
    fn default() -> Self {
        Self::new()
    }
}

impl MultiTierDlqRouter {
    /// Constructs a router with default enterprise settings.
    pub fn new() -> Self {
        Self::with_config(DlqRouterConfig::default())
    }

    /// Constructs a router with explicit configuration.
    pub fn with_config(config: DlqRouterConfig) -> Self {
        Self {
            fast_retry_queue: VecDeque::new(),
            slow_retry_queue: VecDeque::new(),
            permanent_archive: VecDeque::new(),
            max_fast_retries: config.max_fast_retries,
            max_slow_retries: config.max_slow_retries,
            fast_retry_delay_ms: config.fast_retry_delay_ms,
            slow_retry_delay_ms: config.slow_retry_delay_ms,
            max_memory_bytes: config.max_memory_bytes,
            current_memory_bytes: 0,
            evicted_envelopes_count: 0,
            evicted_bytes_total: 0,
            total_routed_failures: 0,
            total_replayed_count: 0,
            total_repaired_count: 0,
            counts_by_category: HashMap::new(),
            fingerprinter: FailureFingerprinter::new(),
            clusters: HashMap::new(),
            repair_rules: HashMap::new(),
            replay_rate_controller: None,
        }
    }

    /// Custom constructor specifying retry ceilings and backoffs.
    pub fn with_limits(
        max_fast_retries: u32,
        max_slow_retries: u32,
        fast_retry_delay_ms: u64,
        slow_retry_delay_ms: u64,
    ) -> Self {
        let mut router = Self::new();
        router.max_fast_retries = max_fast_retries;
        router.max_slow_retries = max_slow_retries;
        router.fast_retry_delay_ms = fast_retry_delay_ms;
        router.slow_retry_delay_ms = slow_retry_delay_ms;
        router
    }

    /// Attaches or updates a token-bucket rate controller for replay throttling.
    pub fn set_replay_rate_controller(&mut self, controller: ReplayRateController) {
        self.replay_rate_controller = Some(controller);
    }

    /// Configures the maximum allowable memory budget in bytes before triggering eviction.
    pub fn set_memory_budget(&mut self, max_bytes: usize) {
        self.max_memory_bytes = max_bytes;
        self.enforce_memory_budget(0);
    }

    /// Routes a failed envelope to the appropriate tier based on retry counts and error category.
    pub fn route_failure(&mut self, mut envelope: DlqEnvelope, now_ms: u64) -> DlqTier {
        // 1. Calculate & record error cluster fingerprint
        let fp = self
            .fingerprinter
            .fingerprint(envelope.error_category, &envelope.error_message);
        envelope.fingerprint = fp.clone();

        let norm_template = self.fingerprinter.normalize(&envelope.error_message);
        self.clusters
            .entry(fp)
            .and_modify(|c| c.record_occurrence(now_ms, envelope.message_id.clone()))
            .or_insert_with(|| {
                ErrorClusterSummary::new(
                    envelope.fingerprint.clone(),
                    norm_template,
                    envelope.error_message.clone(),
                    envelope.error_category,
                    now_ms,
                    envelope.message_id.clone(),
                )
            });

        // 2. Track global metrics
        *self
            .counts_by_category
            .entry(envelope.error_category)
            .or_insert(0) += 1;
        self.total_routed_failures += 1;

        // 3. Make room in memory budget
        let required_bytes = envelope.estimated_size();
        self.enforce_memory_budget(required_bytes);

        // 4. Determine destination tier
        let destination_tier = match envelope.error_category {
            ErrorCategory::SchemaMismatch
            | ErrorCategory::CorruptedPayload
            | ErrorCategory::PoisonPill => DlqTier::PermanentArchive,

            ErrorCategory::TransientNetwork => {
                if envelope.retry_count < self.max_fast_retries {
                    DlqTier::FastRetry
                } else if envelope.retry_count < self.max_fast_retries + self.max_slow_retries {
                    DlqTier::SlowRetry
                } else {
                    DlqTier::PermanentArchive
                }
            }

            ErrorCategory::RateLimitExceeded => {
                if envelope.retry_count < self.max_slow_retries {
                    DlqTier::SlowRetry
                } else {
                    DlqTier::PermanentArchive
                }
            }
        };

        // 5. Enqueue into target tier
        match destination_tier {
            DlqTier::FastRetry => {
                envelope.retry_count += 1;
                envelope.next_retry_at_ms =
                    now_ms + (self.fast_retry_delay_ms * envelope.retry_count as u64);
                self.current_memory_bytes += envelope.estimated_size();
                self.fast_retry_queue.push_back(envelope);
            }
            DlqTier::SlowRetry => {
                envelope.retry_count += 1;
                let slow_multiplier =
                    (envelope.retry_count.saturating_sub(self.max_fast_retries)).max(1) as u64;
                envelope.next_retry_at_ms = now_ms + (self.slow_retry_delay_ms * slow_multiplier);
                self.current_memory_bytes += envelope.estimated_size();
                self.slow_retry_queue.push_back(envelope);
            }
            DlqTier::PermanentArchive => {
                envelope.next_retry_at_ms = u64::MAX;
                self.current_memory_bytes += envelope.estimated_size();
                self.permanent_archive.push_back(envelope);
            }
        }

        destination_tier
    }

    /// Drains all items eligible for replay at `now_ms` across fast and slow retry tiers.
    pub fn drain_ready_for_replay(&mut self, now_ms: u64) -> Vec<DlqEnvelope> {
        let mut ready = Vec::new();

        // 1. Drain from FastRetry queue
        let mut remaining_fast = VecDeque::new();
        while let Some(env) = self.fast_retry_queue.pop_front() {
            if env.next_retry_at_ms <= now_ms {
                self.current_memory_bytes = self
                    .current_memory_bytes
                    .saturating_sub(env.estimated_size());
                ready.push(env);
            } else {
                remaining_fast.push_back(env);
            }
        }
        self.fast_retry_queue = remaining_fast;

        // 2. Drain from SlowRetry queue
        let mut remaining_slow = VecDeque::new();
        while let Some(env) = self.slow_retry_queue.pop_front() {
            if env.next_retry_at_ms <= now_ms {
                self.current_memory_bytes = self
                    .current_memory_bytes
                    .saturating_sub(env.estimated_size());
                ready.push(env);
            } else {
                remaining_slow.push_back(env);
            }
        }
        self.slow_retry_queue = remaining_slow;

        self.total_replayed_count += ready.len() as u64;
        ready
    }

    /// Drains ready messages respecting the configured token-bucket replay rate limiter.
    pub fn drain_ready_rate_limited(
        &mut self,
        now_ms: u64,
        max_batch_size: usize,
    ) -> Vec<DlqEnvelope> {
        if self.replay_rate_controller.is_none() {
            let mut drained = self.drain_ready_for_replay(now_ms);
            if drained.len() > max_batch_size {
                let remainder = drained.split_off(max_batch_size);
                for env in remainder.into_iter().rev() {
                    self.current_memory_bytes += env.estimated_size();
                    self.fast_retry_queue.push_front(env);
                }
            }
            return drained;
        }

        let mut ready = Vec::new();

        // Fast retry items
        let mut remaining_fast = VecDeque::new();
        while let Some(env) = self.fast_retry_queue.pop_front() {
            if ready.len() >= max_batch_size {
                remaining_fast.push_back(env);
                continue;
            }
            if env.next_retry_at_ms <= now_ms {
                let has_token = self
                    .replay_rate_controller
                    .as_mut()
                    .map(|rc| rc.try_acquire(1.0, now_ms))
                    .unwrap_or(true);

                if has_token {
                    self.current_memory_bytes = self
                        .current_memory_bytes
                        .saturating_sub(env.estimated_size());
                    ready.push(env);
                } else {
                    remaining_fast.push_back(env);
                    break; // Token bucket exhausted
                }
            } else {
                remaining_fast.push_back(env);
            }
        }
        while let Some(env) = self.fast_retry_queue.pop_front() {
            remaining_fast.push_back(env);
        }
        self.fast_retry_queue = remaining_fast;

        // Slow retry items if quota remains
        if ready.len() < max_batch_size {
            let mut remaining_slow = VecDeque::new();
            while let Some(env) = self.slow_retry_queue.pop_front() {
                if ready.len() >= max_batch_size {
                    remaining_slow.push_back(env);
                    continue;
                }
                if env.next_retry_at_ms <= now_ms {
                    let has_token = self
                        .replay_rate_controller
                        .as_mut()
                        .map(|rc| rc.try_acquire(1.0, now_ms))
                        .unwrap_or(true);

                    if has_token {
                        self.current_memory_bytes = self
                            .current_memory_bytes
                            .saturating_sub(env.estimated_size());
                        ready.push(env);
                    } else {
                        remaining_slow.push_back(env);
                        break;
                    }
                } else {
                    remaining_slow.push_back(env);
                }
            }
            while let Some(env) = self.slow_retry_queue.pop_front() {
                remaining_slow.push_back(env);
            }
            self.slow_retry_queue = remaining_slow;
        }

        self.total_replayed_count += ready.len() as u64;
        ready
    }

    /// Read-only access to the permanent dead letter archive.
    pub fn permanent_archive(&self) -> &VecDeque<DlqEnvelope> {
        &self.permanent_archive
    }

    /// Mutable access to the permanent dead letter archive.
    pub fn permanent_archive_mut(&mut self) -> &mut VecDeque<DlqEnvelope> {
        &mut self.permanent_archive
    }

    /// Total count of messages currently queued for retry across Fast and Slow tiers.
    pub fn pending_retry_count(&self) -> usize {
        self.fast_retry_queue.len() + self.slow_retry_queue.len()
    }

    pub fn fast_retry_count(&self) -> usize {
        self.fast_retry_queue.len()
    }

    pub fn slow_retry_count(&self) -> usize {
        self.slow_retry_queue.len()
    }

    pub fn archived_count(&self) -> usize {
        self.permanent_archive.len()
    }

    /// Registers a payload repair rule.
    pub fn register_repair_rule(&mut self, rule: PayloadRepairRule) {
        self.repair_rules.insert(rule.rule_id.clone(), rule);
    }

    /// Applies a registered repair rule to qualifying messages in `PermanentArchive` and requeues them.
    pub fn repair_and_requeue_archived(
        &mut self,
        rule_id: &str,
        now_ms: u64,
    ) -> Result<usize, String> {
        let rule = self
            .repair_rules
            .get(rule_id)
            .cloned()
            .ok_or_else(|| format!("Repair rule '{}' not registered", rule_id))?;

        let mut repaired_count = 0;
        let mut retained_archive = VecDeque::new();

        while let Some(mut env) = self.permanent_archive.pop_front() {
            let matches_category = rule
                .target_category
                .map(|c| c == env.error_category)
                .unwrap_or(true);
            let matches_fingerprint = rule
                .target_fingerprint
                .as_deref()
                .map(|fp| fp == env.fingerprint)
                .unwrap_or(true);

            if matches_category && matches_fingerprint {
                match (rule.transform)(&env.payload) {
                    Ok(new_payload) => {
                        self.current_memory_bytes = self
                            .current_memory_bytes
                            .saturating_sub(env.estimated_size());
                        env.payload = new_payload;
                        env.retry_count = 0;
                        env.next_retry_at_ms = now_ms;
                        env.headers
                            .insert("x-repaired-by".to_string(), rule_id.to_string());
                        env.headers
                            .insert("x-repaired-at-ms".to_string(), now_ms.to_string());

                        self.current_memory_bytes += env.estimated_size();
                        self.fast_retry_queue.push_back(env);
                        repaired_count += 1;
                        self.total_repaired_count += 1;
                    }
                    Err(_) => {
                        retained_archive.push_back(env);
                    }
                }
            } else {
                retained_archive.push_back(env);
            }
        }

        self.permanent_archive = retained_archive;
        Ok(repaired_count)
    }

    /// Access to aggregated error clusters.
    pub fn error_clusters(&self) -> &HashMap<String, ErrorClusterSummary> {
        &self.clusters
    }

    /// Retrieves a single cluster by fingerprint.
    pub fn cluster_for_fingerprint(&self, fp: &str) -> Option<&ErrorClusterSummary> {
        self.clusters.get(fp)
    }

    /// Top error clusters ranked by occurrence count.
    pub fn top_clusters(&self, limit: usize) -> Vec<ErrorClusterSummary> {
        let mut list: Vec<ErrorClusterSummary> = self.clusters.values().cloned().collect();
        list.sort_by_key(|a| std::cmp::Reverse(a.failure_count));
        if list.len() > limit {
            list.truncate(limit);
        }
        list
    }

    /// Generates a comprehensive health and operational report.
    pub fn telemetry_report(&self) -> DlqTelemetryReport {
        let utilization = if self.max_memory_bytes > 0 {
            self.current_memory_bytes as f64 / self.max_memory_bytes as f64
        } else {
            0.0
        };

        DlqTelemetryReport {
            fast_retry_count: self.fast_retry_queue.len(),
            slow_retry_count: self.slow_retry_queue.len(),
            permanent_archive_count: self.permanent_archive.len(),
            total_pending_retries: self.pending_retry_count(),
            total_memory_bytes: self.current_memory_bytes,
            max_memory_bytes: self.max_memory_bytes,
            memory_utilization_ratio: utilization,
            evicted_envelopes_count: self.evicted_envelopes_count,
            evicted_bytes_total: self.evicted_bytes_total,
            total_routed_failures: self.total_routed_failures,
            total_replayed_count: self.total_replayed_count,
            total_repaired_count: self.total_repaired_count,
            counts_by_category: self.counts_by_category.clone(),
            clusters_count: self.clusters.len(),
        }
    }

    fn enforce_memory_budget(&mut self, incoming_bytes: usize) {
        if self.max_memory_bytes == 0 {
            return;
        }

        while self.current_memory_bytes + incoming_bytes > self.max_memory_bytes {
            // Priority 1: Evict oldest from permanent archive
            if let Some(evicted) = self.permanent_archive.pop_front() {
                let size = evicted.estimated_size();
                self.current_memory_bytes = self.current_memory_bytes.saturating_sub(size);
                self.evicted_envelopes_count += 1;
                self.evicted_bytes_total += size as u64;
                continue;
            }

            // Priority 2: Evict oldest from slow retry
            if let Some(evicted) = self.slow_retry_queue.pop_front() {
                let size = evicted.estimated_size();
                self.current_memory_bytes = self.current_memory_bytes.saturating_sub(size);
                self.evicted_envelopes_count += 1;
                self.evicted_bytes_total += size as u64;
                continue;
            }

            // Priority 3: Evict oldest from fast retry
            if let Some(evicted) = self.fast_retry_queue.pop_front() {
                let size = evicted.estimated_size();
                self.current_memory_bytes = self.current_memory_bytes.saturating_sub(size);
                self.evicted_envelopes_count += 1;
                self.evicted_bytes_total += size as u64;
                continue;
            }

            break;
        }
    }
}

// ============================================================================
// Unit Tests (14 Comprehensive Scenarios)
// ============================================================================

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_01_multi_tier_escalation_transient_to_permanent() {
        let mut router = MultiTierDlqRouter::with_limits(2, 2, 100, 1000);
        let env = DlqEnvelope::new(
            "msg-1",
            b"test-data".to_vec(),
            ErrorCategory::TransientNetwork,
            "timeout on node 1",
            1000,
        );

        // Retry 1: Fast retry
        let t1 = router.route_failure(env, 1000);
        assert_eq!(t1, DlqTier::FastRetry);
        assert_eq!(router.fast_retry_count(), 1);

        let mut drained = router.drain_ready_for_replay(1200);
        assert_eq!(drained.len(), 1);
        let env1 = drained.pop().unwrap();
        assert_eq!(env1.retry_count, 1);

        // Retry 2: Fast retry (reaches max_fast_retries = 2)
        let t2 = router.route_failure(env1, 1200);
        assert_eq!(t2, DlqTier::FastRetry);

        let mut drained2 = router.drain_ready_for_replay(1500);
        let env2 = drained2.pop().unwrap();
        assert_eq!(env2.retry_count, 2);

        // Retry 3: Escalate to Slow retry
        let t3 = router.route_failure(env2, 1500);
        assert_eq!(t3, DlqTier::SlowRetry);
        assert_eq!(router.slow_retry_count(), 1);

        let mut drained3 = router.drain_ready_for_replay(3000);
        let env3 = drained3.pop().unwrap();
        assert_eq!(env3.retry_count, 3);

        // Retry 4: Slow retry
        let t4 = router.route_failure(env3, 3000);
        assert_eq!(t4, DlqTier::SlowRetry);

        let mut drained4 = router.drain_ready_for_replay(6000);
        let env4 = drained4.pop().unwrap();

        // Retry 5: Escalate to Permanent Archive
        let t5 = router.route_failure(env4, 6000);
        assert_eq!(t5, DlqTier::PermanentArchive);
        assert_eq!(router.archived_count(), 1);
        assert_eq!(router.pending_retry_count(), 0);
    }

    #[test]
    fn test_02_rate_limit_exceeded_bypasses_fast_retry() {
        let mut router = MultiTierDlqRouter::with_limits(3, 2, 50, 500);
        let env = DlqEnvelope::new(
            "msg-rate-1",
            b"payload".to_vec(),
            ErrorCategory::RateLimitExceeded,
            "429 Too Many Requests from API endpoint",
            100,
        );

        let tier = router.route_failure(env, 100);
        assert_eq!(tier, DlqTier::SlowRetry);
        assert_eq!(router.fast_retry_count(), 0);
        assert_eq!(router.slow_retry_count(), 1);
    }

    #[test]
    fn test_03_poison_pill_immediate_archive() {
        let mut router = MultiTierDlqRouter::new();

        let e1 = DlqEnvelope::new(
            "p1",
            b"{}".to_vec(),
            ErrorCategory::PoisonPill,
            "fatal data integrity breach",
            10,
        );
        let e2 = DlqEnvelope::new(
            "p2",
            b"abc".to_vec(),
            ErrorCategory::SchemaMismatch,
            "missing required field 'timestamp'",
            10,
        );
        let e3 = DlqEnvelope::new(
            "p3",
            b"\xFF\xFE".to_vec(),
            ErrorCategory::CorruptedPayload,
            "invalid UTF-8 bytes",
            10,
        );

        assert_eq!(router.route_failure(e1, 10), DlqTier::PermanentArchive);
        assert_eq!(router.route_failure(e2, 10), DlqTier::PermanentArchive);
        assert_eq!(router.route_failure(e3, 10), DlqTier::PermanentArchive);

        assert_eq!(router.pending_retry_count(), 0);
        assert_eq!(router.permanent_archive().len(), 3);
    }

    #[test]
    fn test_04_drain_ready_for_replay_time_filtering() {
        let mut router = MultiTierDlqRouter::with_limits(3, 3, 500, 2000);

        let e1 = DlqEnvelope::new(
            "e1",
            b"1".to_vec(),
            ErrorCategory::TransientNetwork,
            "conn reset",
            1000,
        );
        router.route_failure(e1, 1000); // next_retry = 1500

        // At t=1200, nothing is ready
        let ready_1200 = router.drain_ready_for_replay(1200);
        assert!(ready_1200.is_empty());
        assert_eq!(router.pending_retry_count(), 1);

        // At t=1500, e1 is drained
        let ready_1500 = router.drain_ready_for_replay(1500);
        assert_eq!(ready_1500.len(), 1);
        assert_eq!(ready_1500[0].message_id, "e1");
        assert_eq!(router.pending_retry_count(), 0);
    }

    #[test]
    fn test_05_fingerprinter_normalizes_numeric_shards_and_ports() {
        let fp = FailureFingerprinter::new();

        let msg_a = "timeout on shard 42 after 350 ms";
        let msg_b = "timeout on shard 108 after 920 ms";

        let norm_a = fp.normalize(msg_a);
        let norm_b = fp.normalize(msg_b);

        assert_eq!(norm_a, "timeout on shard <NUM> after <NUM> ms");
        assert_eq!(norm_b, norm_a);

        let hash_a = fp.fingerprint(ErrorCategory::TransientNetwork, msg_a);
        let hash_b = fp.fingerprint(ErrorCategory::TransientNetwork, msg_b);
        assert_eq!(hash_a, hash_b);
    }

    #[test]
    fn test_06_fingerprinter_normalizes_uuids_ips_and_hex() {
        let fp = FailureFingerprinter::new();

        let msg1 = "host 192.168.1.50:8080 rejected request 550e8400-e29b-41d4-a716-446655440000 with ptr 0xdeadbeef";
        let msg2 = "host 10.0.0.12:9092 rejected request e4eaaaf2-d142-11e1-b3e4-080027620cdd with ptr 0x1234abcd";

        let norm1 = fp.normalize(msg1);
        let norm2 = fp.normalize(msg2);

        assert_eq!(
            norm1,
            "host <IP>:<NUM> rejected request <UUID> with ptr <HEX>"
        );
        assert_eq!(norm1, norm2);

        let sig1 = fp.fingerprint(ErrorCategory::TransientNetwork, msg1);
        let sig2 = fp.fingerprint(ErrorCategory::TransientNetwork, msg2);
        assert_eq!(sig1, sig2);
    }

    #[test]
    fn test_07_error_clustering_aggregates_occurrences() {
        let mut router = MultiTierDlqRouter::new();

        for i in 1..=5 {
            let msg = format!("timeout connecting to partition {}", i);
            let env = DlqEnvelope::new(
                format!("msg-{}", i),
                b"data".to_vec(),
                ErrorCategory::TransientNetwork,
                msg,
                1000 + i * 10,
            );
            router.route_failure(env, 1000 + i * 10);
        }

        assert_eq!(router.error_clusters().len(), 1);
        let cluster = router.error_clusters().values().next().unwrap();
        assert_eq!(cluster.failure_count, 5);
        assert_eq!(cluster.first_seen_ms, 1010);
        assert_eq!(cluster.last_seen_ms, 1050);
        assert_eq!(cluster.affected_message_ids.len(), 5);
    }

    #[test]
    fn test_08_top_error_clusters_ranking() {
        let mut router = MultiTierDlqRouter::new();

        // 3 occurrences of cluster A
        for i in 1..=3 {
            let env = DlqEnvelope::new(
                format!("a-{}", i),
                b"".to_vec(),
                ErrorCategory::TransientNetwork,
                format!("connection failed on socket {}", i),
                100,
            );
            router.route_failure(env, 100);
        }

        // 7 occurrences of cluster B
        for i in 1..=7 {
            let env = DlqEnvelope::new(
                format!("b-{}", i),
                b"".to_vec(),
                ErrorCategory::RateLimitExceeded,
                format!("rate limit exceeded for tenant {}", i),
                100,
            );
            router.route_failure(env, 100);
        }

        let top = router.top_clusters(5);
        assert_eq!(top.len(), 2);
        assert_eq!(top[0].category, ErrorCategory::RateLimitExceeded);
        assert_eq!(top[0].failure_count, 7);
        assert_eq!(top[1].category, ErrorCategory::TransientNetwork);
        assert_eq!(top[1].failure_count, 3);
    }

    #[test]
    fn test_09_register_and_apply_repair_rule() {
        let mut router = MultiTierDlqRouter::new();

        let bad_env = DlqEnvelope::new(
            "bad-schema-1",
            b"{\"v\": 1, \"field\": \"val\"}".to_vec(),
            ErrorCategory::SchemaMismatch,
            "schema version 1 deprecated",
            1000,
        );
        router.route_failure(bad_env, 1000);
        assert_eq!(router.archived_count(), 1);

        // Register repair rule upgrading version 1 to version 2
        let rule = PayloadRepairRule::replace_bytes(
            "upgrade-v2",
            "Upgrade v1 JSON schema to v2",
            b"\"v\": 1".to_vec(),
            b"\"v\": 2".to_vec(),
        );
        router.register_repair_rule(rule);

        let repaired = router
            .repair_and_requeue_archived("upgrade-v2", 2000)
            .unwrap();
        assert_eq!(repaired, 1);
        assert_eq!(router.archived_count(), 0);
        assert_eq!(router.fast_retry_count(), 1);

        let queued = router.fast_retry_queue.front().unwrap();
        assert_eq!(queued.payload, b"{\"v\": 2, \"field\": \"val\"}");
        assert_eq!(queued.headers.get("x-repaired-by").unwrap(), "upgrade-v2");
        assert_eq!(queued.retry_count, 0);
    }

    #[test]
    fn test_10_repair_rule_filtered_by_category() {
        let mut router = MultiTierDlqRouter::new();

        let e1 = DlqEnvelope::new(
            "s1",
            b"DATA_1".to_vec(),
            ErrorCategory::SchemaMismatch,
            "bad schema",
            100,
        );
        let e2 = DlqEnvelope::new(
            "p1",
            b"DATA_2".to_vec(),
            ErrorCategory::PoisonPill,
            "fatal integrity",
            100,
        );

        router.route_failure(e1, 100);
        router.route_failure(e2, 100);
        assert_eq!(router.archived_count(), 2);

        // Rule targets ONLY SchemaMismatch
        let rule = PayloadRepairRule::for_category(
            "fix-schema",
            "Repair only schema failures",
            ErrorCategory::SchemaMismatch,
            |p| {
                let mut v = p.to_vec();
                v.extend_from_slice(b"_FIXED");
                Ok(v)
            },
        );
        router.register_repair_rule(rule);

        let repaired = router
            .repair_and_requeue_archived("fix-schema", 200)
            .unwrap();
        assert_eq!(repaired, 1);
        assert_eq!(router.archived_count(), 1);
        assert_eq!(router.fast_retry_count(), 1);

        // The remaining archived message is the PoisonPill
        let remaining = router.permanent_archive.front().unwrap();
        assert_eq!(remaining.message_id, "p1");
    }

    #[test]
    fn test_11_token_bucket_replay_rate_controller() {
        let mut limiter = ReplayRateController::new(2.0, 1.0, 0); // 2 capacity, 1 token/sec

        // Consume burst
        assert!(limiter.try_acquire(1.0, 0));
        assert!(limiter.try_acquire(1.0, 0));
        assert!(!limiter.try_acquire(1.0, 0)); // Empty

        // Advance 500ms -> 0.5 tokens -> still cannot acquire 1.0
        assert!(!limiter.try_acquire(1.0, 500));

        // Advance to 1000ms -> total 1.0 token refilled
        assert!(limiter.try_acquire(1.0, 1000));
        assert!(!limiter.try_acquire(1.0, 1000));
    }

    #[test]
    fn test_12_drain_ready_rate_limited() {
        let mut router = MultiTierDlqRouter::with_limits(5, 5, 100, 1000);
        router.set_replay_rate_controller(ReplayRateController::new(2.0, 0.0, 1000));

        for i in 1..=5 {
            let env = DlqEnvelope::new(
                format!("m-{}", i),
                b"x".to_vec(),
                ErrorCategory::TransientNetwork,
                "timeout",
                1000,
            );
            router.route_failure(env, 1000);
        }

        // At t=1200 all are ready, but rate limiter allows only 2 tokens
        let drained = router.drain_ready_rate_limited(1200, 10);
        assert_eq!(drained.len(), 2);
        assert_eq!(router.fast_retry_count(), 3);
    }

    #[test]
    fn test_13_memory_budget_and_fifo_eviction() {
        let mut router = MultiTierDlqRouter::new();
        // Set very small budget to force eviction
        router.set_memory_budget(500);

        for i in 1..=10 {
            let env = DlqEnvelope::new(
                format!("msg-{}", i),
                vec![0u8; 100],
                ErrorCategory::PoisonPill,
                "corrupt",
                1000 + i,
            );
            router.route_failure(env, 1000 + i);
        }

        let telemetry = router.telemetry_report();
        assert!(telemetry.evicted_envelopes_count > 0);
        assert!(telemetry.total_memory_bytes <= 500);
    }

    #[test]
    fn test_14_telemetry_report_generation() {
        let mut router = MultiTierDlqRouter::with_limits(2, 2, 100, 500);

        let e1 = DlqEnvelope::new(
            "t1",
            b"a".to_vec(),
            ErrorCategory::TransientNetwork,
            "transient",
            100,
        );
        let e2 = DlqEnvelope::new(
            "t2",
            b"b".to_vec(),
            ErrorCategory::RateLimitExceeded,
            "rate",
            100,
        );
        let e3 = DlqEnvelope::new(
            "t3",
            b"c".to_vec(),
            ErrorCategory::SchemaMismatch,
            "schema",
            100,
        );

        router.route_failure(e1, 100);
        router.route_failure(e2, 100);
        router.route_failure(e3, 100);

        let rep = router.telemetry_report();
        assert_eq!(rep.total_routed_failures, 3);
        assert_eq!(rep.fast_retry_count, 1);
        assert_eq!(rep.slow_retry_count, 1);
        assert_eq!(rep.permanent_archive_count, 1);
        assert_eq!(rep.total_pending_retries, 2);
        assert_eq!(
            *rep.counts_by_category
                .get(&ErrorCategory::TransientNetwork)
                .unwrap(),
            1
        );
        assert_eq!(
            *rep.counts_by_category
                .get(&ErrorCategory::RateLimitExceeded)
                .unwrap(),
            1
        );
        assert_eq!(
            *rep.counts_by_category
                .get(&ErrorCategory::SchemaMismatch)
                .unwrap(),
            1
        );
        assert_eq!(rep.clusters_count, 3);
    }
}
