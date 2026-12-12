//! Industrial Multi-Tenant Quota Governor and Rate-Limiting Engine.
//!
//! Provides strict multi-tenant resource governance for streaming engines:
//! 1. **Hierarchical Token Bucket (HTB)** with work-conserving idle cluster borrowing.
//! 2. **Deficit Round Robin (DRR)** starvation-free weighted fair queueing scheduler.
//! 3. **Automated Noisy Neighbor Detection** with progressive quarantine and penalty boxing.
//! 4. **Financial Chargeback and Billing Accounting** (vCPU-hours, GB-hours, network transfer).

#![allow(dead_code)]

use serde::{Deserialize, Serialize};
use std::collections::{HashMap, VecDeque};

/// Decision outcome for quota admission and rate-limiting checks.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum QuotaDecision {
    /// Request conforms to tenant quota or valid borrowing headroom.
    Allowed,
    /// Request temporarily throttled due to rate-limit exhaustion or quarantine.
    Throttled { wait_ms: u64, reason: String },
    /// Request rejected due to hard quota limits (state memory, active pipelines, or ban).
    Rejected { reason: String },
}

impl QuotaDecision {
    /// Returns true if the decision is [`QuotaDecision::Allowed`].
    pub fn is_allowed(&self) -> bool {
        matches!(self, QuotaDecision::Allowed)
    }

    /// Returns true if the decision is [`QuotaDecision::Throttled`].
    pub fn is_throttled(&self) -> bool {
        matches!(self, QuotaDecision::Throttled { .. })
    }

    /// Returns true if the decision is [`QuotaDecision::Rejected`].
    pub fn is_rejected(&self) -> bool {
        matches!(self, QuotaDecision::Rejected { .. })
    }
}

/// Bursting policy for hierarchical token-bucket capacity allocation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
pub enum BurstPolicy {
    /// Strict enforcement: tenant cannot exceed its local quota + burst capacity.
    Strict,
    /// Work-conserving burst: borrow unused cluster capacity if global load is below soft limit.
    #[default]
    BorrowIdleCluster,
    /// Preemptible burst: borrow idle capacity, immediately evicted on cluster contention.
    Preemptible,
    /// Aggressive burst for mission-critical tenants: higher priority borrowing headroom.
    AggressiveWorkConserving,
}

/// Priority tier determining Deficit Round Robin scheduling weight and quantum.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, Default)]
pub enum TenantPriorityClass {
    /// Baseline priority (weight = 1, base quantum = 1,000 units).
    #[default]
    Bronze,
    /// Elevated priority (weight = 2, base quantum = 2,000 units).
    Silver,
    /// High-throughput priority (weight = 4, base quantum = 4,000 units).
    Gold,
    /// Mission-critical priority (weight = 8, base quantum = 8,000 units).
    Critical,
}

impl TenantPriorityClass {
    /// Returns the integer multiplier weight for Deficit Round Robin quantum calculation.
    pub fn weight(&self) -> u32 {
        match self {
            TenantPriorityClass::Bronze => 1,
            TenantPriorityClass::Silver => 2,
            TenantPriorityClass::Gold => 4,
            TenantPriorityClass::Critical => 8,
        }
    }

    /// Base quantum size in bytes or events allocated per scheduling round.
    pub fn base_quantum(&self) -> u64 {
        self.weight() as u64 * 1000
    }
}

/// Complete quota specification for an isolated tenant.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TenantQuota {
    /// Sustained guaranteed event ingestion rate (events/sec).
    pub max_events_per_sec: u64,
    /// Maximum allowed state store memory footprint in bytes.
    pub max_state_bytes: u64,
    /// Maximum number of concurrently registered streaming pipelines.
    pub max_active_pipelines: usize,
    /// Maximum instantaneous token-bucket burst capacity in events.
    pub burst_capacity: u64,
    /// Dynamic borrowing policy when tenant exceeds its sustained rate.
    #[serde(default)]
    pub burst_policy: BurstPolicy,
    /// Scheduling priority class for multi-tenant queue arbitration.
    #[serde(default)]
    pub priority_class: TenantPriorityClass,
}

impl TenantQuota {
    /// Constructs a standard tenant quota with default Bronze tier and BorrowIdleCluster policy.
    pub fn new(
        max_events_per_sec: u64,
        max_state_bytes: u64,
        max_active_pipelines: usize,
        burst_capacity: u64,
    ) -> Self {
        Self {
            max_events_per_sec,
            max_state_bytes,
            max_active_pipelines,
            burst_capacity,
            burst_policy: BurstPolicy::BorrowIdleCluster,
            priority_class: TenantPriorityClass::Bronze,
        }
    }

    /// Fluent builder to configure a custom burst policy.
    pub fn with_burst_policy(mut self, policy: BurstPolicy) -> Self {
        self.burst_policy = policy;
        self
    }

    /// Fluent builder to configure a custom tenant priority class.
    pub fn with_priority_class(mut self, priority: TenantPriorityClass) -> Self {
        self.priority_class = priority;
        self
    }
}

impl Default for TenantQuota {
    fn default() -> Self {
        Self {
            max_events_per_sec: 10_000,
            max_state_bytes: 64 * 1024 * 1024,
            max_active_pipelines: 4,
            burst_capacity: 20_000,
            burst_policy: BurstPolicy::Strict,
            priority_class: TenantPriorityClass::Bronze,
        }
    }
}

/// State machine tracking noisy neighbor violations and progressive throttling.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum PenaltyBoxState {
    /// Fully compliant tenant.
    Clear,
    /// Warning state with recorded violation occurrences.
    Warning {
        violation_count: u32,
        last_violation_ms: u64,
    },
    /// Quarantined tenant subjected to forced throttle delay and rate degradation.
    Quarantined {
        level: u32,
        throttled_until_ms: u64,
        penalty_factor: f64,
        reason: String,
    },
    /// Permanently banned tenant due to persistent abusive quota saturation.
    Banned { banned_at_ms: u64, reason: String },
}

/// Automated detector for identifying and isolating noisy neighbors in multi-tenant environments.
#[derive(Debug, Clone)]
pub struct NoisyNeighborDetector {
    penalty_states: HashMap<String, PenaltyBoxState>,
    violation_windows: HashMap<String, VecDeque<u64>>,
    window_duration_ms: u64,
    quarantine_base_duration_ms: u64,
}

impl NoisyNeighborDetector {
    /// Creates a detector with standard sliding violation window (10s) and quarantine base (5s).
    pub fn new() -> Self {
        Self {
            penalty_states: HashMap::new(),
            violation_windows: HashMap::new(),
            window_duration_ms: 10_000,
            quarantine_base_duration_ms: 5_000,
        }
    }

    /// Records a quota violation and transitions the tenant through warning, quarantine, or ban.
    pub fn record_violation(
        &mut self,
        tenant_id: &str,
        now_ms: u64,
        reason: &str,
    ) -> PenaltyBoxState {
        let window = self
            .violation_windows
            .entry(tenant_id.to_string())
            .or_default();

        // Purge timestamps older than the sliding window duration
        while let Some(&t) = window.front() {
            if now_ms.saturating_sub(t) > self.window_duration_ms {
                window.pop_front();
            } else {
                break;
            }
        }
        window.push_back(now_ms);
        let violations = window.len() as u32;

        let next_state = if violations >= 8 {
            PenaltyBoxState::Banned {
                banned_at_ms: now_ms,
                reason: format!(
                    "Excessive persistent quota abuse: {} violations in window ({})",
                    violations, reason
                ),
            }
        } else if violations >= 5 {
            PenaltyBoxState::Quarantined {
                level: 2,
                throttled_until_ms: now_ms + (self.quarantine_base_duration_ms * 3),
                penalty_factor: 0.25,
                reason: format!(
                    "Severe noisy neighbor saturation: {} violations ({})",
                    violations, reason
                ),
            }
        } else if violations >= 3 {
            PenaltyBoxState::Quarantined {
                level: 1,
                throttled_until_ms: now_ms + self.quarantine_base_duration_ms,
                penalty_factor: 0.50,
                reason: format!(
                    "Noisy neighbor threshold exceeded: {} violations ({})",
                    violations, reason
                ),
            }
        } else {
            PenaltyBoxState::Warning {
                violation_count: violations,
                last_violation_ms: now_ms,
            }
        };

        self.penalty_states
            .insert(tenant_id.to_string(), next_state.clone());
        next_state
    }

    /// Records compliant processing; clears expired penalties if cooldown has elapsed.
    pub fn record_compliance(&mut self, tenant_id: &str, now_ms: u64) {
        if let Some(state) = self.penalty_states.get(tenant_id) {
            match state {
                PenaltyBoxState::Quarantined {
                    throttled_until_ms, ..
                } => {
                    if now_ms > *throttled_until_ms + self.window_duration_ms {
                        self.penalty_states
                            .insert(tenant_id.to_string(), PenaltyBoxState::Clear);
                        self.violation_windows.remove(tenant_id);
                    }
                }
                PenaltyBoxState::Warning {
                    last_violation_ms, ..
                } if now_ms.saturating_sub(*last_violation_ms) > self.window_duration_ms => {
                    self.penalty_states
                        .insert(tenant_id.to_string(), PenaltyBoxState::Clear);
                    self.violation_windows.remove(tenant_id);
                }
                _ => {}
            }
        }
    }

    /// Returns the current penalty state for a tenant.
    pub fn get_penalty_state(&self, tenant_id: &str) -> PenaltyBoxState {
        self.penalty_states
            .get(tenant_id)
            .cloned()
            .unwrap_or(PenaltyBoxState::Clear)
    }

    /// Manually clears any active penalty box status for a tenant.
    pub fn pardon(&mut self, tenant_id: &str) {
        self.penalty_states.remove(tenant_id);
        self.violation_windows.remove(tenant_id);
    }
}

impl Default for NoisyNeighborDetector {
    fn default() -> Self {
        Self::new()
    }
}

/// Granular billing meter accounting for compute, memory, network, and event throughput.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TenantInvoiceUnits {
    pub tenant_id: String,
    pub vcpu_hours: f64,
    pub state_gb_hours: f64,
    pub network_transfer_gb: f64,
    pub total_events: u64,
    pub total_cost_usd: f64,
}

/// Meter for financial chargeback tracking resource usage per tenant.
#[derive(Debug, Clone)]
pub struct TenantBillingMeter {
    vcpu_millis: HashMap<String, u64>,
    state_byte_seconds: HashMap<String, u64>,
    network_bytes: HashMap<String, u64>,
    event_counts: HashMap<String, u64>,
    cost_per_vcpu_hour: f64,
    cost_per_gb_hour: f64,
    cost_per_network_gb: f64,
}

impl TenantBillingMeter {
    /// Creates a billing meter with standard cloud infrastructure rates.
    pub fn new() -> Self {
        Self {
            vcpu_millis: HashMap::new(),
            state_byte_seconds: HashMap::new(),
            network_bytes: HashMap::new(),
            event_counts: HashMap::new(),
            cost_per_vcpu_hour: 0.040,  // $0.04 per vCPU-hour
            cost_per_gb_hour: 0.00014,  // ~$0.10 per GB-month
            cost_per_network_gb: 0.080, // $0.08 per GB egress/ingress
        }
    }

    /// Records CPU computation time in milliseconds.
    pub fn record_cpu_usage(&mut self, tenant_id: &str, millis: u64) {
        *self.vcpu_millis.entry(tenant_id.to_string()).or_insert(0) += millis;
    }

    /// Records state memory duration (bytes * elapsed seconds).
    pub fn record_state_duration(&mut self, tenant_id: &str, bytes: u64, duration_secs: u64) {
        *self
            .state_byte_seconds
            .entry(tenant_id.to_string())
            .or_insert(0) += bytes.saturating_mul(duration_secs);
    }

    /// Records ingress and egress network volume in bytes.
    pub fn record_network_transfer(&mut self, tenant_id: &str, bytes: u64) {
        *self.network_bytes.entry(tenant_id.to_string()).or_insert(0) += bytes;
    }

    /// Records processed events count.
    pub fn record_events(&mut self, tenant_id: &str, count: u64) {
        *self.event_counts.entry(tenant_id.to_string()).or_insert(0) += count;
    }

    /// Computes consolidated financial chargeback units and total USD costs for a tenant.
    pub fn compute_invoice_units(&self, tenant_id: &str) -> Option<TenantInvoiceUnits> {
        let vcpu_ms = *self.vcpu_millis.get(tenant_id).unwrap_or(&0);
        let byte_secs = *self.state_byte_seconds.get(tenant_id).unwrap_or(&0);
        let net_bytes = *self.network_bytes.get(tenant_id).unwrap_or(&0);
        let events = *self.event_counts.get(tenant_id).unwrap_or(&0);

        if vcpu_ms == 0 && byte_secs == 0 && net_bytes == 0 && events == 0 {
            return None;
        }

        let vcpu_hours = (vcpu_ms as f64) / 3_600_000.0;
        let gb_hours = (byte_secs as f64) / (1_073_741_824.0 * 3600.0);
        let net_gb = (net_bytes as f64) / 1_073_741_824.0;

        let total_cost = (vcpu_hours * self.cost_per_vcpu_hour)
            + (gb_hours * self.cost_per_gb_hour)
            + (net_gb * self.cost_per_network_gb);

        Some(TenantInvoiceUnits {
            tenant_id: tenant_id.to_string(),
            vcpu_hours,
            state_gb_hours: gb_hours,
            network_transfer_gb: net_gb,
            total_events: events,
            total_cost_usd: total_cost,
        })
    }

    /// Resets usage metrics for a fresh billing cycle.
    pub fn reset_cycle(&mut self, tenant_id: &str) {
        self.vcpu_millis.remove(tenant_id);
        self.state_byte_seconds.remove(tenant_id);
        self.network_bytes.remove(tenant_id);
        self.event_counts.remove(tenant_id);
    }
}

impl Default for TenantBillingMeter {
    fn default() -> Self {
        Self::new()
    }
}

/// Enqueued packet payload scheduled via Deficit Round Robin.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScheduledPacket {
    pub packet_id: String,
    pub tenant_id: String,
    pub size_cost: u64,
    pub enqueued_at_ms: u64,
}

/// Starvation-free Deficit Round Robin (DRR) scheduler for multi-tenant streaming packets.
#[derive(Debug, Clone)]
pub struct DeficitRoundRobinScheduler {
    queues: HashMap<String, VecDeque<ScheduledPacket>>,
    active_tenants: VecDeque<String>,
    deficit_counters: HashMap<String, u64>,
    priorities: HashMap<String, TenantPriorityClass>,
    base_quantum: u64,
    /// Tenant whose turn is in progress (already credited its quantum for this round).
    current: Option<String>,
}

impl DeficitRoundRobinScheduler {
    /// Creates a DRR scheduler with default base quantum of 1,000 units.
    pub fn new() -> Self {
        Self {
            queues: HashMap::new(),
            active_tenants: VecDeque::new(),
            deficit_counters: HashMap::new(),
            priorities: HashMap::new(),
            base_quantum: 1_000,
            current: None,
        }
    }

    /// Registers or updates the priority class of a tenant.
    pub fn set_tenant_priority(&mut self, tenant_id: &str, priority: TenantPriorityClass) {
        self.priorities.insert(tenant_id.to_string(), priority);
    }

    /// Enqueues a packet for scheduling. Adds tenant to active rotation if not already active.
    pub fn enqueue(&mut self, packet: ScheduledPacket) {
        let tenant_id = packet.tenant_id.clone();
        let queue = self.queues.entry(tenant_id.clone()).or_default();

        let was_empty = queue.is_empty();
        queue.push_back(packet);

        if was_empty && !self.active_tenants.contains(&tenant_id) {
            self.active_tenants.push_back(tenant_id.clone());
            self.deficit_counters.entry(tenant_id).or_insert(0);
        }
    }

    /// Dequeues the next packet according to weighted fair queueing quantum rules.
    pub fn schedule_next(&mut self) -> Option<ScheduledPacket> {
        // Classic DRR: a tenant is credited its (weighted) quantum ONCE per round and keeps
        // the turn while its deficit covers the head packet, so heavier classes send more
        // packets per round. Each iteration either dispatches or advances the rotation;
        // deficits grow every round so any packet is eventually dispatched.
        loop {
            let tenant_id = match self.current.take() {
                Some(t) => t,
                None => {
                    let t = self.active_tenants.pop_front()?;
                    let priority = self
                        .priorities
                        .get(&t)
                        .copied()
                        .unwrap_or(TenantPriorityClass::Bronze);
                    let quantum = (priority.weight() as u64) * self.base_quantum;
                    *self.deficit_counters.entry(t.clone()).or_insert(0) += quantum;
                    t
                }
            };

            let deficit = self.deficit_counters.entry(tenant_id.clone()).or_insert(0);
            let Some(queue) = self.queues.get_mut(&tenant_id) else {
                continue;
            };

            let fits = queue.front().is_some_and(|h| *deficit >= h.size_cost);
            if !fits {
                // Turn over: keep the accumulated deficit and rotate to the back.
                if queue.is_empty() {
                    *deficit = 0;
                } else {
                    self.active_tenants.push_back(tenant_id);
                }
                continue;
            }

            let packet = queue.pop_front()?;
            *deficit -= packet.size_cost;
            if queue.is_empty() {
                // Reset deficit if queue drained to prevent hoarding across idle periods
                *deficit = 0;
            } else {
                self.current = Some(tenant_id);
            }
            return Some(packet);
        }
    }

    /// Returns the number of packets currently pending for a tenant.
    pub fn pending_count(&self, tenant_id: &str) -> usize {
        self.queues.get(tenant_id).map(|q| q.len()).unwrap_or(0)
    }

    /// Returns total number of pending packets across all tenants.
    pub fn total_pending(&self) -> usize {
        self.queues.values().map(|q| q.len()).sum()
    }
}

impl Default for DeficitRoundRobinScheduler {
    fn default() -> Self {
        Self::new()
    }
}

/// Token bucket tracking local token balance and timestamps for rate-limiting.
#[derive(Debug, Clone)]
struct TenantBucket {
    tokens: f64,
    last_refill_ms: u64,
    borrowed_tokens: u64,
}

/// Industrial multi-tenant quota governor implementing hierarchical token buckets,
/// fair round-robin scheduling, noisy neighbor isolation, and chargeback accounting.
#[derive(Debug)]
pub struct TenantQuotaGovernor {
    quotas: HashMap<String, TenantQuota>,
    buckets: HashMap<String, TenantBucket>,
    state_allocations: HashMap<String, u64>,
    active_pipelines: HashMap<String, Vec<String>>,
    cluster_capacity_eps: u64,
    cluster_soft_limit_ratio: f64,
    cluster_active_eps: u64,
    noisy_detector: NoisyNeighborDetector,
    billing_meter: TenantBillingMeter,
    scheduler: DeficitRoundRobinScheduler,
}

impl TenantQuotaGovernor {
    /// Constructs a governor with default cluster capacity (100,000 EPS) and 80% soft limit.
    pub fn new() -> Self {
        Self::with_cluster_limits(100_000, 0.80)
    }

    /// Constructs a governor with custom cluster-wide throughput capacity and soft limit ratio.
    pub fn with_cluster_limits(cluster_capacity_eps: u64, cluster_soft_limit_ratio: f64) -> Self {
        Self {
            quotas: HashMap::new(),
            buckets: HashMap::new(),
            state_allocations: HashMap::new(),
            active_pipelines: HashMap::new(),
            cluster_capacity_eps,
            cluster_soft_limit_ratio,
            cluster_active_eps: 0,
            noisy_detector: NoisyNeighborDetector::new(),
            billing_meter: TenantBillingMeter::new(),
            scheduler: DeficitRoundRobinScheduler::new(),
        }
    }

    /// Configures or updates the quota specification for a specific tenant.
    pub fn set_tenant_quota(&mut self, tenant_id: &str, quota: TenantQuota) {
        self.scheduler
            .set_tenant_priority(tenant_id, quota.priority_class);
        let burst = quota.burst_capacity as f64;
        self.buckets.insert(
            tenant_id.to_string(),
            TenantBucket {
                tokens: burst,
                last_refill_ms: 0,
                borrowed_tokens: 0,
            },
        );
        self.quotas.insert(tenant_id.to_string(), quota);
    }

    /// Retrieves the configured quota for a tenant if present.
    pub fn get_tenant_quota(&self, tenant_id: &str) -> Option<&TenantQuota> {
        self.quotas.get(tenant_id)
    }

    /// Manually sets the simulated active cluster load in events per second (for contention tests).
    pub fn set_cluster_active_eps(&mut self, eps: u64) {
        self.cluster_active_eps = eps;
    }

    /// Evaluates rate quota and consumes tokens for incoming events using system time.
    pub fn check_and_consume(&mut self, tenant_id: &str, events: u64) -> QuotaDecision {
        let now_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_millis() as u64)
            .unwrap_or(0);
        self.check_and_consume_at(tenant_id, events, now_ms)
    }

    /// Evaluates rate quota and consumes tokens at an explicit deterministic timestamp.
    pub fn check_and_consume_at(
        &mut self,
        tenant_id: &str,
        events: u64,
        now_ms: u64,
    ) -> QuotaDecision {
        let quota = match self.quotas.get(tenant_id) {
            Some(q) => q.clone(),
            None => {
                return QuotaDecision::Rejected {
                    reason: format!("Tenant '{}' has no active quota configured", tenant_id),
                };
            }
        };

        // 1. Check Noisy Neighbor Penalty Box
        let penalty = self.noisy_detector.get_penalty_state(tenant_id);
        let mut rate_scale = 1.0;

        match penalty {
            PenaltyBoxState::Banned { reason, .. } => {
                return QuotaDecision::Rejected {
                    reason: format!("Tenant '{}' is banned: {}", tenant_id, reason),
                };
            }
            PenaltyBoxState::Quarantined {
                throttled_until_ms,
                penalty_factor,
                ref reason,
                ..
            } => {
                if now_ms < throttled_until_ms {
                    return QuotaDecision::Throttled {
                        wait_ms: throttled_until_ms - now_ms,
                        reason: format!("Tenant '{}' quarantined: {}", tenant_id, reason),
                    };
                }
                rate_scale = penalty_factor;
            }
            _ => {}
        }

        // 2. Token Bucket Refill
        let bucket = self
            .buckets
            .entry(tenant_id.to_string())
            .or_insert(TenantBucket {
                tokens: quota.burst_capacity as f64,
                last_refill_ms: now_ms,
                borrowed_tokens: 0,
            });

        if bucket.last_refill_ms == 0 {
            bucket.last_refill_ms = now_ms;
        }

        let elapsed_secs = (now_ms.saturating_sub(bucket.last_refill_ms) as f64) / 1000.0;
        let refill_rate = (quota.max_events_per_sec as f64) * rate_scale;
        bucket.tokens =
            (bucket.tokens + elapsed_secs * refill_rate).min(quota.burst_capacity as f64);
        bucket.last_refill_ms = now_ms;

        let requested = events as f64;

        // 3. Satisfy locally if sufficient tokens exist
        if bucket.tokens >= requested {
            bucket.tokens -= requested;
            self.noisy_detector.record_compliance(tenant_id, now_ms);
            self.billing_meter.record_events(tenant_id, events);
            return QuotaDecision::Allowed;
        }

        // 4. Token Deficit: Evaluate Hierarchical Token Bucket Borrowing
        let deficit = requested - bucket.tokens;

        match quota.burst_policy {
            BurstPolicy::Strict => {
                let wait_sec = deficit / refill_rate.max(1.0);
                let wait_ms = ((wait_sec * 1000.0).ceil() as u64).max(1);
                self.noisy_detector.record_violation(
                    tenant_id,
                    now_ms,
                    "Strict rate limit exceeded",
                );
                QuotaDecision::Throttled {
                    wait_ms,
                    reason: format!(
                        "Tenant '{}' exhausted rate quota (strict policy, deficit: {:.0} events)",
                        tenant_id, deficit
                    ),
                }
            }
            BurstPolicy::BorrowIdleCluster
            | BurstPolicy::Preemptible
            | BurstPolicy::AggressiveWorkConserving => {
                let soft_limit =
                    (self.cluster_capacity_eps as f64 * self.cluster_soft_limit_ratio) as u64;
                let is_contended = self.cluster_active_eps >= soft_limit;

                if is_contended {
                    // Contention cuts borrowing immediately back to guaranteed quota
                    let wait_sec = deficit / refill_rate.max(1.0);
                    let wait_ms = ((wait_sec * 1000.0).ceil() as u64).max(1);
                    self.noisy_detector.record_violation(
                        tenant_id,
                        now_ms,
                        "Cluster under contention: idle borrowing revoked",
                    );
                    QuotaDecision::Throttled {
                        wait_ms,
                        reason: format!(
                            "Cluster contention (active {} >= soft limit {}): idle borrowing revoked for tenant '{}'",
                            self.cluster_active_eps, soft_limit, tenant_id
                        ),
                    }
                } else {
                    let available_headroom = soft_limit.saturating_sub(self.cluster_active_eps);
                    let deficit_u64 = deficit.ceil() as u64;

                    if deficit_u64 <= available_headroom {
                        // Work-conserving burst: borrow unused capacity
                        bucket.tokens = 0.0;
                        bucket.borrowed_tokens += deficit_u64;
                        self.cluster_active_eps += deficit_u64;
                        self.noisy_detector.record_compliance(tenant_id, now_ms);
                        self.billing_meter.record_events(tenant_id, events);
                        QuotaDecision::Allowed
                    } else {
                        let wait_sec = deficit / refill_rate.max(1.0);
                        let wait_ms = ((wait_sec * 1000.0).ceil() as u64).max(1);
                        QuotaDecision::Throttled {
                            wait_ms,
                            reason: format!(
                                "Tenant '{}' burst exceeds cluster idle headroom",
                                tenant_id
                            ),
                        }
                    }
                }
            }
        }
    }

    /// Allocates additional state memory for a tenant if within quota limit.
    pub fn allocate_state(&mut self, tenant_id: &str, bytes: u64) -> QuotaDecision {
        let quota = match self.quotas.get(tenant_id) {
            Some(q) => q,
            None => {
                return QuotaDecision::Rejected {
                    reason: format!("Tenant '{}' has no quota configured", tenant_id),
                };
            }
        };

        let current = self
            .state_allocations
            .entry(tenant_id.to_string())
            .or_insert(0);
        let new_total = current.saturating_add(bytes);

        if new_total > quota.max_state_bytes {
            QuotaDecision::Rejected {
                reason: format!(
                    "State store quota exceeded for tenant '{}': used {} + requested {} > limit {}",
                    tenant_id, current, bytes, quota.max_state_bytes
                ),
            }
        } else {
            *current = new_total;
            QuotaDecision::Allowed
        }
    }

    /// Releases previously allocated state memory for a tenant.
    pub fn release_state(&mut self, tenant_id: &str, bytes: u64) {
        if let Some(current) = self.state_allocations.get_mut(tenant_id) {
            *current = current.saturating_sub(bytes);
        }
    }

    /// Returns current state bytes used by a tenant.
    pub fn tenant_state_used(&self, tenant_id: &str) -> u64 {
        self.state_allocations.get(tenant_id).copied().unwrap_or(0)
    }

    /// Registers a new active streaming pipeline for a tenant if within max limits.
    pub fn register_pipeline(&mut self, tenant_id: &str, pipeline_id: &str) -> QuotaDecision {
        let quota = match self.quotas.get(tenant_id) {
            Some(q) => q,
            None => {
                return QuotaDecision::Rejected {
                    reason: format!("Tenant '{}' has no quota configured", tenant_id),
                };
            }
        };

        let pipelines = self
            .active_pipelines
            .entry(tenant_id.to_string())
            .or_default();

        if pipelines.iter().any(|id| id == pipeline_id) {
            return QuotaDecision::Allowed;
        }

        if pipelines.len() >= quota.max_active_pipelines {
            QuotaDecision::Rejected {
                reason: format!(
                    "Max active pipelines limit ({}) exceeded for tenant '{}'",
                    quota.max_active_pipelines, tenant_id
                ),
            }
        } else {
            pipelines.push(pipeline_id.to_string());
            QuotaDecision::Allowed
        }
    }

    /// Unregisters an active pipeline for a tenant.
    pub fn unregister_pipeline(&mut self, tenant_id: &str, pipeline_id: &str) {
        if let Some(pipelines) = self.active_pipelines.get_mut(tenant_id) {
            pipelines.retain(|id| id != pipeline_id);
        }
    }

    /// Returns the number of concurrently active pipelines for a tenant.
    pub fn active_pipeline_count(&self, tenant_id: &str) -> usize {
        self.active_pipelines
            .get(tenant_id)
            .map(|p| p.len())
            .unwrap_or(0)
    }

    /// Returns mutable access to the internal Deficit Round Robin scheduler.
    pub fn scheduler(&mut self) -> &mut DeficitRoundRobinScheduler {
        &mut self.scheduler
    }

    /// Returns mutable access to the noisy neighbor detector.
    pub fn noisy_neighbor_detector(&mut self) -> &mut NoisyNeighborDetector {
        &mut self.noisy_detector
    }

    /// Returns mutable access to the tenant billing meter.
    pub fn billing_meter(&mut self) -> &mut TenantBillingMeter {
        &mut self.billing_meter
    }

    /// Computes aggregated invoice chargeback units for a tenant.
    pub fn compute_invoice_units(&self, tenant_id: &str) -> Option<TenantInvoiceUnits> {
        self.billing_meter.compute_invoice_units(tenant_id)
    }
}

impl Default for TenantQuotaGovernor {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_basic_quota_consumption_and_refill() {
        let mut gov = TenantQuotaGovernor::new();
        let quota = TenantQuota::new(100, 1024, 2, 100).with_burst_policy(BurstPolicy::Strict);
        gov.set_tenant_quota("tenant_a", quota);

        // Consume available burst tokens
        assert_eq!(
            gov.check_and_consume_at("tenant_a", 60, 1000),
            QuotaDecision::Allowed
        );
        assert_eq!(
            gov.check_and_consume_at("tenant_a", 40, 1000),
            QuotaDecision::Allowed
        );

        // Instantaneous consumption when depleted results in throttling
        let dec = gov.check_and_consume_at("tenant_a", 10, 1000);
        assert!(dec.is_throttled());

        // Advance 500ms -> 50 tokens refilled (100 EPS * 0.5s)
        assert_eq!(
            gov.check_and_consume_at("tenant_a", 50, 1500),
            QuotaDecision::Allowed
        );
    }

    #[test]
    fn test_burst_within_capacity() {
        let mut gov = TenantQuotaGovernor::new();
        let quota = TenantQuota::new(100, 1024, 2, 300).with_burst_policy(BurstPolicy::Strict);
        gov.set_tenant_quota("tenant_burst", quota);

        // Burst full 300 events at t=0
        assert_eq!(
            gov.check_and_consume_at("tenant_burst", 300, 1000),
            QuotaDecision::Allowed
        );

        // Subsequent immediate request is throttled
        assert!(gov
            .check_and_consume_at("tenant_burst", 1, 1000)
            .is_throttled());
    }

    #[test]
    fn test_hierarchical_token_bucket_borrowing_idle_cluster() {
        let mut gov = TenantQuotaGovernor::with_cluster_limits(10_000, 0.80);
        let quota =
            TenantQuota::new(100, 1024, 2, 100).with_burst_policy(BurstPolicy::BorrowIdleCluster);
        gov.set_tenant_quota("tenant_borrow", quota);

        // Cluster is idle (0 load)
        gov.set_cluster_active_eps(0);

        // Exhaust local burst capacity
        assert_eq!(
            gov.check_and_consume_at("tenant_borrow", 100, 1000),
            QuotaDecision::Allowed
        );

        // Exceed local quota: borrows from idle cluster since load < soft limit (8,000)
        assert_eq!(
            gov.check_and_consume_at("tenant_borrow", 50, 1000),
            QuotaDecision::Allowed
        );
    }

    #[test]
    fn test_hierarchical_token_bucket_contention_revocation() {
        let mut gov = TenantQuotaGovernor::with_cluster_limits(10_000, 0.80);
        let quota =
            TenantQuota::new(100, 1024, 2, 100).with_burst_policy(BurstPolicy::BorrowIdleCluster);
        gov.set_tenant_quota("tenant_contentious", quota);

        // Deplete local tokens
        assert_eq!(
            gov.check_and_consume_at("tenant_contentious", 100, 1000),
            QuotaDecision::Allowed
        );

        // Set cluster under contention (8,500 >= 8,000 soft limit)
        gov.set_cluster_active_eps(8_500);

        // Borrowing must be immediately rejected / throttled due to contention
        let dec = gov.check_and_consume_at("tenant_contentious", 20, 1000);
        assert!(dec.is_throttled());
    }

    #[test]
    fn test_burst_policy_strict_rejection() {
        let mut gov = TenantQuotaGovernor::with_cluster_limits(100_000, 0.80);
        let quota = TenantQuota::new(50, 1024, 2, 50).with_burst_policy(BurstPolicy::Strict);
        gov.set_tenant_quota("tenant_strict", quota);

        gov.set_cluster_active_eps(0); // Cluster 100% idle

        assert_eq!(
            gov.check_and_consume_at("tenant_strict", 50, 1000),
            QuotaDecision::Allowed
        );

        // Strict policy never borrows even when cluster is 100% idle
        let dec = gov.check_and_consume_at("tenant_strict", 1, 1000);
        assert!(dec.is_throttled());
    }

    #[test]
    fn test_deficit_round_robin_fair_scheduling() {
        let mut scheduler = DeficitRoundRobinScheduler::new();
        scheduler.set_tenant_priority("t1", TenantPriorityClass::Bronze);
        scheduler.set_tenant_priority("t2", TenantPriorityClass::Bronze);

        // Enqueue 2 packets of 500 bytes each for T1 and T2
        scheduler.enqueue(ScheduledPacket {
            packet_id: "p1".into(),
            tenant_id: "t1".into(),
            size_cost: 500,
            enqueued_at_ms: 1000,
        });
        scheduler.enqueue(ScheduledPacket {
            packet_id: "p2".into(),
            tenant_id: "t2".into(),
            size_cost: 500,
            enqueued_at_ms: 1000,
        });

        // Round 1 schedules T1
        let p_first = scheduler
            .schedule_next()
            .expect("Packet should be scheduled");
        assert_eq!(p_first.tenant_id, "t1");

        // Next round schedules T2 fairly
        let p_second = scheduler
            .schedule_next()
            .expect("Packet should be scheduled");
        assert_eq!(p_second.tenant_id, "t2");
    }

    #[test]
    fn test_deficit_round_robin_priority_weighting() {
        let mut scheduler = DeficitRoundRobinScheduler::new();
        // Bronze = 1,000 quantum; Gold = 4,000 quantum
        scheduler.set_tenant_priority("bronze_user", TenantPriorityClass::Bronze);
        scheduler.set_tenant_priority("gold_user", TenantPriorityClass::Gold);

        for i in 0..4 {
            scheduler.enqueue(ScheduledPacket {
                packet_id: format!("b_{}", i),
                tenant_id: "bronze_user".into(),
                size_cost: 1000,
                enqueued_at_ms: 1000,
            });
            scheduler.enqueue(ScheduledPacket {
                packet_id: format!("g_{}", i),
                tenant_id: "gold_user".into(),
                size_cost: 1000,
                enqueued_at_ms: 1000,
            });
        }

        // Bronze consumes 1 packet (1,000 bytes)
        let b1 = scheduler.schedule_next().unwrap();
        assert_eq!(b1.tenant_id, "bronze_user");

        // Gold receives 4x quantum (4,000 bytes) -> can schedule 4 packets in its round
        let mut gold_count = 0;
        while let Some(pkt) = scheduler.schedule_next() {
            if pkt.tenant_id == "gold_user" {
                gold_count += 1;
            } else {
                break;
            }
        }
        assert_eq!(gold_count, 4);
    }

    #[test]
    fn test_deficit_round_robin_starvation_freedom() {
        let mut scheduler = DeficitRoundRobinScheduler::new();
        scheduler.set_tenant_priority("heavy", TenantPriorityClass::Gold);
        scheduler.set_tenant_priority("light", TenantPriorityClass::Bronze);

        // Heavy tenant floods queue with 20 packets
        for i in 0..20 {
            scheduler.enqueue(ScheduledPacket {
                packet_id: format!("heavy_{}", i),
                tenant_id: "heavy".into(),
                size_cost: 1000,
                enqueued_at_ms: 1000,
            });
        }

        // Light tenant submits 1 packet
        scheduler.enqueue(ScheduledPacket {
            packet_id: "light_1".into(),
            tenant_id: "light".into(),
            size_cost: 1000,
            enqueued_at_ms: 1000,
        });

        // Light tenant is guaranteed dispatch within bounded turns
        let mut light_scheduled = false;
        for _ in 0..10 {
            if let Some(pkt) = scheduler.schedule_next() {
                if pkt.tenant_id == "light" {
                    light_scheduled = true;
                    break;
                }
            }
        }
        assert!(
            light_scheduled,
            "Light tenant should not be starved by heavy tenant"
        );
    }

    #[test]
    fn test_noisy_neighbor_detection_and_quarantine() {
        let mut gov = TenantQuotaGovernor::new();
        let quota = TenantQuota::new(10, 1024, 2, 10).with_burst_policy(BurstPolicy::Strict);
        gov.set_tenant_quota("bad_actor", quota);

        // Exhaust quota
        gov.check_and_consume_at("bad_actor", 10, 1000);

        // Trigger multiple violations to activate quarantine
        for _ in 0..4 {
            gov.check_and_consume_at("bad_actor", 5, 1000);
        }

        let penalty = gov.noisy_neighbor_detector().get_penalty_state("bad_actor");
        match penalty {
            PenaltyBoxState::Quarantined { level, .. } => {
                assert!(level >= 1);
            }
            other => panic!("Expected quarantine, got {:?}", other),
        }
    }

    #[test]
    fn test_noisy_neighbor_progressive_penalty_escalation() {
        let mut detector = NoisyNeighborDetector::new();
        let now = 10_000;

        // 1st violation -> Warning
        let s1 = detector.record_violation("abuser", now, "limit 1");
        assert!(matches!(s1, PenaltyBoxState::Warning { .. }));

        // 3rd violation -> Quarantine Level 1
        detector.record_violation("abuser", now, "limit 2");
        let s3 = detector.record_violation("abuser", now, "limit 3");
        assert!(matches!(s3, PenaltyBoxState::Quarantined { level: 1, .. }));

        // 5th violation -> Quarantine Level 2
        detector.record_violation("abuser", now, "limit 4");
        let s5 = detector.record_violation("abuser", now, "limit 5");
        assert!(matches!(s5, PenaltyBoxState::Quarantined { level: 2, .. }));

        // 8th violation -> Permanent Ban
        for _ in 0..2 {
            detector.record_violation("abuser", now, "continuous");
        }
        let s8 = detector.record_violation("abuser", now, "fatal");
        assert!(matches!(s8, PenaltyBoxState::Banned { .. }));
    }

    #[test]
    fn test_noisy_neighbor_compliance_recovery() {
        let mut detector = NoisyNeighborDetector::new();
        detector.record_violation("reformed", 1000, "oops");
        assert!(matches!(
            detector.get_penalty_state("reformed"),
            PenaltyBoxState::Warning { .. }
        ));

        // Advance past window duration with compliant behavior -> clears penalty
        detector.record_compliance("reformed", 25_000);
        assert_eq!(
            detector.get_penalty_state("reformed"),
            PenaltyBoxState::Clear
        );
    }

    #[test]
    fn test_state_memory_allocation_and_limits() {
        let mut gov = TenantQuotaGovernor::new();
        let quota = TenantQuota::new(100, 10_000, 2, 100);
        gov.set_tenant_quota("storage_tenant", quota);

        // Allocate state within limit
        assert_eq!(
            gov.allocate_state("storage_tenant", 6_000),
            QuotaDecision::Allowed
        );
        assert_eq!(gov.tenant_state_used("storage_tenant"), 6_000);

        // Allocate beyond limit is rejected
        let dec = gov.allocate_state("storage_tenant", 5_000);
        assert!(dec.is_rejected());
        assert_eq!(gov.tenant_state_used("storage_tenant"), 6_000);

        // Release state and retry
        gov.release_state("storage_tenant", 3_000);
        assert_eq!(gov.tenant_state_used("storage_tenant"), 3_000);
        assert_eq!(
            gov.allocate_state("storage_tenant", 5_000),
            QuotaDecision::Allowed
        );
        assert_eq!(gov.tenant_state_used("storage_tenant"), 8_000);
    }

    #[test]
    fn test_pipeline_registration_limit() {
        let mut gov = TenantQuotaGovernor::new();
        let quota = TenantQuota::new(100, 1024, 2, 100);
        gov.set_tenant_quota("pipeline_tenant", quota);

        assert_eq!(
            gov.register_pipeline("pipeline_tenant", "pipe_1"),
            QuotaDecision::Allowed
        );
        assert_eq!(
            gov.register_pipeline("pipeline_tenant", "pipe_2"),
            QuotaDecision::Allowed
        );
        assert_eq!(gov.active_pipeline_count("pipeline_tenant"), 2);

        // Exceeding max 2 pipelines is rejected
        let dec = gov.register_pipeline("pipeline_tenant", "pipe_3");
        assert!(dec.is_rejected());

        // Idempotent registration of existing pipeline succeeds
        assert_eq!(
            gov.register_pipeline("pipeline_tenant", "pipe_1"),
            QuotaDecision::Allowed
        );

        // Unregister allows new pipeline
        gov.unregister_pipeline("pipeline_tenant", "pipe_1");
        assert_eq!(gov.active_pipeline_count("pipeline_tenant"), 1);
        assert_eq!(
            gov.register_pipeline("pipeline_tenant", "pipe_3"),
            QuotaDecision::Allowed
        );
    }

    #[test]
    fn test_billing_meter_and_invoice_units_computation() {
        let mut meter = TenantBillingMeter::new();
        // 2 hours of vCPU = 7,200,000 ms
        meter.record_cpu_usage("billable_corp", 7_200_000);
        // 10 GB for 1 hour = 10 * 1024^3 * 3600 byte-seconds
        let gb_bytes = 10 * 1024 * 1024 * 1024u64;
        meter.record_state_duration("billable_corp", gb_bytes, 3600);
        // 5 GB network transfer
        meter.record_network_transfer("billable_corp", 5 * 1024 * 1024 * 1024);
        meter.record_events("billable_corp", 500_000);

        let invoice = meter
            .compute_invoice_units("billable_corp")
            .expect("Invoice exists");
        assert_eq!(invoice.tenant_id, "billable_corp");
        assert!((invoice.vcpu_hours - 2.0).abs() < 1e-4);
        assert!((invoice.state_gb_hours - 10.0).abs() < 1e-4);
        assert!((invoice.network_transfer_gb - 5.0).abs() < 1e-4);
        assert_eq!(invoice.total_events, 500_000);
        assert!(invoice.total_cost_usd > 0.0);
    }
}
