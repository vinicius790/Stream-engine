//! Industrial-grade SWIM Gossip Membership Protocol with Lifeguard Extensions.
//!
//! Features:
//! - Hayashibara et al. $\varphi$-Accrual Failure Detector (Gaussian & Exponential CDFs).
//! - Lifeguard SWIM extension with Local Health Multiplier (LHM) and self-refutation.
//! - Indirect probing with deterministic pseudo-random mediator selection.
//! - Piggyback dissemination buffer bounded by $\lambda \log(N+1)$ transmissions.
//! - Distributed worker lease registry with monotonic fencing tokens.
//! - Multi-zone & rack-aware replica placement topology.

use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet, VecDeque};

/// Member lifecycle state in the SWIM cluster.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum MemberState {
    Alive,
    Suspect,
    Dead,
    Left,
}

/// Metadata and state for a cluster member.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MemberInfo {
    pub node_id: u32,
    pub addr: String,
    pub state: MemberState,
    pub incarnation: u64,
    pub last_heartbeat_ms: u64,
}

impl MemberInfo {
    pub fn new(
        node_id: u32,
        addr: String,
        state: MemberState,
        incarnation: u64,
        last_heartbeat_ms: u64,
    ) -> Self {
        Self {
            node_id,
            addr,
            state,
            incarnation,
            last_heartbeat_ms,
        }
    }
}

/// Approximation of the error function erf(x) via Abramowitz & Stegun formula 7.1.26.
/// Maximum approximation error is strictly less than 1.5e-7.
fn erf_approx(x: f64) -> f64 {
    if x < 0.0 {
        return -erf_approx(-x);
    }
    let p = 0.3275911;
    let t = 1.0 / (1.0 + p * x);
    let poly = t
        * (0.254829592
            + t * (-0.284496736 + t * (1.421413741 + t * (-1.453152027 + t * 1.061405429))));
    1.0 - poly * (-x * x).exp()
}

/// Phi-Accrual failure detector based on Hayashibara et al.
#[derive(Debug, Clone)]
pub struct PhiAccrualDetector {
    threshold: f64,
    min_std_dev_ms: f64,
    history_capacity: usize,
    intervals_ms: VecDeque<u64>,
    last_timestamp_ms: Option<u64>,
}

impl PhiAccrualDetector {
    pub fn new(threshold: f64) -> Self {
        Self::with_params(threshold, 100.0, 1000)
    }

    pub fn with_params(threshold: f64, min_std_dev_ms: f64, history_capacity: usize) -> Self {
        Self {
            threshold,
            min_std_dev_ms: min_std_dev_ms.max(1.0),
            history_capacity: history_capacity.max(16),
            intervals_ms: VecDeque::with_capacity(history_capacity),
            last_timestamp_ms: None,
        }
    }

    pub fn threshold(&self) -> f64 {
        self.threshold
    }

    /// True once at least one heartbeat interval has been observed.
    pub fn has_history(&self) -> bool {
        !self.intervals_ms.is_empty()
    }

    pub fn last_timestamp_ms(&self) -> Option<u64> {
        self.last_timestamp_ms
    }

    pub fn record_heartbeat(&mut self, timestamp_ms: u64) {
        if let Some(prev) = self.last_timestamp_ms {
            if timestamp_ms >= prev {
                let interval = timestamp_ms - prev;
                if self.intervals_ms.len() >= self.history_capacity {
                    self.intervals_ms.pop_front();
                }
                self.intervals_ms.push_back(interval);
            }
        }
        self.last_timestamp_ms = Some(timestamp_ms);
    }

    pub fn phi(&self, now_ms: u64) -> f64 {
        let last = match self.last_timestamp_ms {
            Some(t) => t,
            None => return 0.0,
        };
        if now_ms <= last {
            return 0.0;
        }
        let elapsed = (now_ms - last) as f64;
        if self.intervals_ms.is_empty() {
            return 0.0;
        }

        let count = self.intervals_ms.len() as f64;
        let sum: u64 = self.intervals_ms.iter().sum();
        let mean = (sum as f64) / count;

        let variance = self
            .intervals_ms
            .iter()
            .map(|&val| {
                let diff = (val as f64) - mean;
                diff * diff
            })
            .sum::<f64>()
            / count;

        let std_dev = variance.sqrt().max(self.min_std_dev_ms);
        let y = (elapsed - mean) / std_dev;
        let erf_val = erf_approx(y / std::f64::consts::SQRT_2);
        let p_later = 0.5 * (1.0 - erf_val);

        if p_later <= 1e-16 {
            16.0
        } else if p_later >= 1.0 {
            0.0
        } else {
            -p_later.log10()
        }
    }

    pub fn phi_exponential(&self, now_ms: u64) -> f64 {
        let last = match self.last_timestamp_ms {
            Some(t) => t,
            None => return 0.0,
        };
        if now_ms <= last {
            return 0.0;
        }
        let elapsed = (now_ms - last) as f64;
        if self.intervals_ms.is_empty() {
            return 0.0;
        }
        let count = self.intervals_ms.len() as f64;
        let sum: u64 = self.intervals_ms.iter().sum();
        let mean = ((sum as f64) / count).max(1.0);
        let exponent = elapsed / mean;
        exponent * std::f64::consts::LOG10_E
    }
}

/// Local Health Multiplier (LHM) from the Lifeguard extension to SWIM.
/// Dynamically scales suspicion and probe timeouts under local scheduling stress.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LocalHealthMultiplier {
    multiplier: u32,
    max_multiplier: u32,
}

impl LocalHealthMultiplier {
    pub fn new(max_multiplier: u32) -> Self {
        Self {
            multiplier: 0,
            max_multiplier: max_multiplier.max(1),
        }
    }

    pub fn current(&self) -> u32 {
        self.multiplier
    }

    pub fn max_multiplier(&self) -> u32 {
        self.max_multiplier
    }

    pub fn probe_timeout_factor(&self) -> f64 {
        1.0 + (self.multiplier as f64)
    }

    pub fn record_missed_probe(&mut self) {
        if self.multiplier < self.max_multiplier {
            self.multiplier += 1;
        }
    }

    pub fn record_successful_probe(&mut self) {
        if self.multiplier > 0 {
            self.multiplier -= 1;
        }
    }

    pub fn reset(&mut self) {
        self.multiplier = 0;
    }
}

/// Gossip events broadcast across the membership overlay.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum GossipEvent {
    Alive {
        node_id: u32,
        incarnation: u64,
    },
    Suspect {
        node_id: u32,
        incarnation: u64,
    },
    Dead {
        node_id: u32,
        incarnation: u64,
    },
    Left {
        node_id: u32,
        incarnation: u64,
    },
    Join {
        node_id: u32,
        addr: String,
        incarnation: u64,
    },
}

impl GossipEvent {
    pub fn node_id(&self) -> u32 {
        match self {
            Self::Alive { node_id, .. } => *node_id,
            Self::Suspect { node_id, .. } => *node_id,
            Self::Dead { node_id, .. } => *node_id,
            Self::Left { node_id, .. } => *node_id,
            Self::Join { node_id, .. } => *node_id,
        }
    }

    pub fn incarnation(&self) -> u64 {
        match self {
            Self::Alive { incarnation, .. } => *incarnation,
            Self::Suspect { incarnation, .. } => *incarnation,
            Self::Dead { incarnation, .. } => *incarnation,
            Self::Left { incarnation, .. } => *incarnation,
            Self::Join { incarnation, .. } => *incarnation,
        }
    }
}

/// Request sent to mediator nodes during indirect probing.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PingReq {
    pub seq_no: u64,
    pub requester_id: u32,
    pub target_id: u32,
    pub target_addr: String,
}

/// Response returned from mediator nodes during indirect probing.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PingAck {
    pub seq_no: u64,
    pub responder_id: u32,
    pub target_id: u32,
    pub success: bool,
    pub rtt_ms: u64,
}

/// Target undergoing an indirect health probe.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct IndirectProbeTarget {
    pub target_id: u32,
    pub target_addr: String,
    pub direct_probe_failed_ms: u64,
    pub pending_probers: Vec<u32>,
}

/// Deterministic 64-bit mixer hash.
fn splitmix64(mut x: u64) -> u64 {
    x = (x ^ (x >> 30)).wrapping_mul(0xbf58476d1ce4e5b9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94d049bb133111eb);
    x ^ (x >> 31)
}

/// Deterministically selects k mediator nodes for indirect probing.
pub fn select_k_random_probers(
    members: &[MemberInfo],
    target_id: u32,
    local_id: u32,
    k: usize,
    seed_salt: u64,
) -> Vec<u32> {
    if k == 0 {
        return Vec::new();
    }
    let mut candidates: Vec<(u64, u32)> = members
        .iter()
        .filter(|m| {
            m.node_id != target_id && m.node_id != local_id && m.state == MemberState::Alive
        })
        .map(|m| {
            let hash = splitmix64(seed_salt ^ (m.node_id as u64));
            (hash, m.node_id)
        })
        .collect();

    candidates.sort_by_key(|&(h, _)| h);
    candidates.into_iter().take(k).map(|(_, id)| id).collect()
}

/// An event tracked in the piggyback dissemination queue.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DisseminationEvent {
    pub event: GossipEvent,
    pub transmissions: u32,
    pub max_transmissions: u32,
    pub priority: u8,
    pub created_at_ms: u64,
}

/// Epidemic dissemination buffer with lambda * log(N+1) transmission bounding.
#[derive(Debug, Clone)]
pub struct DisseminationBuffer {
    events: VecDeque<DisseminationEvent>,
    max_capacity: usize,
    lambda: f64,
}

impl DisseminationBuffer {
    pub fn new(max_capacity: usize, lambda: f64) -> Self {
        Self {
            events: VecDeque::new(),
            max_capacity: max_capacity.max(16),
            lambda: lambda.max(1.0),
        }
    }

    pub fn compute_max_transmissions(&self, cluster_size: usize) -> u32 {
        let n = (cluster_size as f64).max(1.0);
        let bound = self.lambda * (n + 1.0).ln();
        bound.ceil().max(1.0) as u32
    }

    pub fn add_event(&mut self, event: GossipEvent, cluster_size: usize, now_ms: u64) {
        self.add_event_with_priority(event, cluster_size, 0, now_ms);
    }

    pub fn add_event_with_priority(
        &mut self,
        event: GossipEvent,
        cluster_size: usize,
        priority: u8,
        now_ms: u64,
    ) {
        let max_tx = self.compute_max_transmissions(cluster_size);
        let target_node = event.node_id();
        let target_inc = event.incarnation();

        if let Some(pos) = self
            .events
            .iter()
            .position(|e| e.event.node_id() == target_node)
        {
            if self.events[pos].event.incarnation() <= target_inc {
                self.events.remove(pos);
            } else {
                return;
            }
        }

        if self.events.len() >= self.max_capacity {
            self.events.pop_front();
        }

        self.events.push_back(DisseminationEvent {
            event,
            transmissions: 0,
            max_transmissions: max_tx,
            priority,
            created_at_ms: now_ms,
        });
    }

    pub fn get_piggyback_events(&mut self, max_events: usize) -> Vec<GossipEvent> {
        let mut results = Vec::new();
        let mut idx = 0;

        while idx < self.events.len() && results.len() < max_events {
            let item = &mut self.events[idx];
            item.transmissions += 1;
            results.push(item.event.clone());

            if item.transmissions >= item.max_transmissions {
                self.events.remove(idx);
            } else {
                idx += 1;
            }
        }
        results
    }

    pub fn len(&self) -> usize {
        self.events.len()
    }

    pub fn is_empty(&self) -> bool {
        self.events.is_empty()
    }

    pub fn purge_expired(&mut self, now_ms: u64, ttl_ms: u64) {
        self.events
            .retain(|e| now_ms.saturating_sub(e.created_at_ms) < ttl_ms);
    }
}

/// Core SWIM cluster membership protocol implementation.
pub struct SwimMembership {
    pub local_id: u32,
    pub local_addr: String,
    pub incarnation: u64,
    members: HashMap<u32, MemberInfo>,
    detectors: HashMap<u32, PhiAccrualDetector>,
    suspect_timestamps: HashMap<u32, u64>,
    phi_threshold: f64,
    base_suspicion_timeout_ms: u64,
    lhm: LocalHealthMultiplier,
    dissemination_buffer: DisseminationBuffer,
}

impl SwimMembership {
    pub fn new(local_id: u32, local_addr: String) -> Self {
        Self::with_config(local_id, local_addr, 8.0, 5000)
    }

    pub fn with_config(
        local_id: u32,
        local_addr: String,
        phi_threshold: f64,
        base_suspicion_timeout_ms: u64,
    ) -> Self {
        let mut members = HashMap::new();
        members.insert(
            local_id,
            MemberInfo::new(local_id, local_addr.clone(), MemberState::Alive, 0, 0),
        );

        Self {
            local_id,
            local_addr,
            incarnation: 0,
            members,
            detectors: HashMap::new(),
            suspect_timestamps: HashMap::new(),
            phi_threshold,
            base_suspicion_timeout_ms,
            lhm: LocalHealthMultiplier::new(8),
            dissemination_buffer: DisseminationBuffer::new(256, 3.0),
        }
    }

    pub fn join(&mut self, node_id: u32, addr: String) {
        if node_id == self.local_id {
            return;
        }
        self.members.insert(
            node_id,
            MemberInfo::new(node_id, addr.clone(), MemberState::Alive, 0, 0),
        );
        self.detectors
            .insert(node_id, PhiAccrualDetector::new(self.phi_threshold));
        self.suspect_timestamps.remove(&node_id);

        let cluster_size = self.members.len();
        self.dissemination_buffer.add_event(
            GossipEvent::Join {
                node_id,
                addr,
                incarnation: 0,
            },
            cluster_size,
            0,
        );
    }

    pub fn heartbeat(&mut self, node_id: u32, now_ms: u64) {
        if node_id == self.local_id {
            if let Some(local_info) = self.members.get_mut(&self.local_id) {
                local_info.last_heartbeat_ms = now_ms;
            }
            return;
        }

        if let Some(info) = self.members.get_mut(&node_id) {
            info.last_heartbeat_ms = now_ms;
            if info.state == MemberState::Suspect {
                info.state = MemberState::Alive;
            }
        }
        self.suspect_timestamps.remove(&node_id);

        if let Some(detector) = self.detectors.get_mut(&node_id) {
            detector.record_heartbeat(now_ms);
        } else {
            let mut det = PhiAccrualDetector::new(self.phi_threshold);
            det.record_heartbeat(now_ms);
            self.detectors.insert(node_id, det);
        }
    }

    pub fn apply_gossip(&mut self, event: GossipEvent) -> bool {
        self.apply_gossip_at(event, 0)
    }

    pub fn apply_gossip_at(&mut self, event: GossipEvent, now_ms: u64) -> bool {
        let event_node = event.node_id();
        let event_inc = event.incarnation();

        if event_node == self.local_id {
            match event {
                GossipEvent::Suspect { incarnation, .. }
                | GossipEvent::Dead { incarnation, .. }
                    if incarnation >= self.incarnation =>
                {
                    self.incarnation = incarnation + 1;
                    let refutation = GossipEvent::Alive {
                        node_id: self.local_id,
                        incarnation: self.incarnation,
                    };
                    let cluster_size = self.members.len();
                    self.dissemination_buffer.add_event_with_priority(
                        refutation,
                        cluster_size,
                        10,
                        now_ms,
                    );
                    if let Some(local_info) = self.members.get_mut(&self.local_id) {
                        local_info.state = MemberState::Alive;
                        local_info.incarnation = self.incarnation;
                    }
                    return true;
                }
                _ => {}
            }
            return false;
        }

        if let Some(info) = self.members.get_mut(&event_node) {
            if event_inc > info.incarnation {
                info.incarnation = event_inc;
                match event {
                    GossipEvent::Alive { .. } => {
                        info.state = MemberState::Alive;
                        self.suspect_timestamps.remove(&event_node);
                    }
                    GossipEvent::Suspect { .. } => {
                        info.state = MemberState::Suspect;
                        self.suspect_timestamps.insert(event_node, now_ms);
                    }
                    GossipEvent::Dead { .. } => {
                        info.state = MemberState::Dead;
                        self.suspect_timestamps.remove(&event_node);
                    }
                    GossipEvent::Left { .. } => {
                        info.state = MemberState::Left;
                        self.suspect_timestamps.remove(&event_node);
                    }
                    GossipEvent::Join { .. } => {
                        info.state = MemberState::Alive;
                        self.suspect_timestamps.remove(&event_node);
                    }
                }
                return true;
            } else if event_inc == info.incarnation {
                match (&info.state, &event) {
                    (MemberState::Alive, GossipEvent::Suspect { .. }) => {
                        info.state = MemberState::Suspect;
                        self.suspect_timestamps.insert(event_node, now_ms);
                        return true;
                    }
                    (MemberState::Alive, GossipEvent::Dead { .. })
                    | (MemberState::Suspect, GossipEvent::Dead { .. }) => {
                        info.state = MemberState::Dead;
                        self.suspect_timestamps.remove(&event_node);
                        return true;
                    }
                    _ => return false,
                }
            } else {
                return false;
            }
        } else if let GossipEvent::Join {
            node_id,
            addr,
            incarnation,
        } = event
        {
            self.members.insert(
                node_id,
                MemberInfo::new(node_id, addr, MemberState::Alive, incarnation, now_ms),
            );
            self.detectors
                .insert(node_id, PhiAccrualDetector::new(self.phi_threshold));
            return true;
        }
        false
    }

    pub fn evaluate_health(&mut self, now_ms: u64) -> Vec<GossipEvent> {
        let mut generated_events = Vec::new();
        let timeout_factor = self.lhm.probe_timeout_factor();
        let suspicion_timeout =
            ((self.base_suspicion_timeout_ms as f64) * timeout_factor).ceil() as u64;

        let node_ids: Vec<u32> = self
            .members
            .keys()
            .copied()
            .filter(|&id| id != self.local_id)
            .collect();

        for node_id in node_ids {
            let member = match self.members.get_mut(&node_id) {
                Some(m) => m,
                None => continue,
            };

            match member.state {
                MemberState::Alive => {
                    let detector = self.detectors.get(&node_id);
                    // Phi needs interval history; with fewer than two heartbeats fall back to the timeout.
                    let should_suspect = if let Some(det) = detector.filter(|d| d.has_history()) {
                        det.phi(now_ms) >= self.phi_threshold
                    } else {
                        now_ms.saturating_sub(member.last_heartbeat_ms) > suspicion_timeout
                    };

                    if should_suspect {
                        member.state = MemberState::Suspect;
                        self.suspect_timestamps.insert(node_id, now_ms);
                        let ev = GossipEvent::Suspect {
                            node_id,
                            incarnation: member.incarnation,
                        };
                        generated_events.push(ev);
                    }
                }
                MemberState::Suspect => {
                    let suspect_since = self
                        .suspect_timestamps
                        .get(&node_id)
                        .copied()
                        .unwrap_or(member.last_heartbeat_ms);

                    if now_ms.saturating_sub(suspect_since) >= suspicion_timeout {
                        member.state = MemberState::Dead;
                        self.suspect_timestamps.remove(&node_id);
                        let ev = GossipEvent::Dead {
                            node_id,
                            incarnation: member.incarnation,
                        };
                        generated_events.push(ev);
                    }
                }
                MemberState::Dead | MemberState::Left => {}
            }
        }

        let cluster_size = self.members.len();
        for ev in &generated_events {
            self.dissemination_buffer
                .add_event(ev.clone(), cluster_size, now_ms);
        }

        generated_events
    }

    pub fn alive_members(&self) -> Vec<MemberInfo> {
        self.members
            .values()
            .filter(|m| m.state == MemberState::Alive)
            .cloned()
            .collect()
    }

    pub fn get_member(&self, node_id: u32) -> Option<&MemberInfo> {
        self.members.get(&node_id)
    }

    pub fn lhm(&self) -> &LocalHealthMultiplier {
        &self.lhm
    }

    pub fn lhm_mut(&mut self) -> &mut LocalHealthMultiplier {
        &mut self.lhm
    }

    pub fn dissemination_buffer_mut(&mut self) -> &mut DisseminationBuffer {
        &mut self.dissemination_buffer
    }

    pub fn local_incarnation(&self) -> u64 {
        self.incarnation
    }
}

/// Errors returned by the distributed worker lease registry.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LeaseError {
    AlreadyHeldByOther {
        current_worker: u32,
        expires_at_ms: u64,
    },
    InvalidFenceToken {
        expected: u64,
        provided: u64,
    },
    NotFound,
    Expired,
}

/// A granted lease containing a monotonic fencing token to prevent split-brain.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LeaseGrant {
    pub lease_id: String,
    pub worker_id: u32,
    pub partition_id: u32,
    pub fence_token: u64,
    pub granted_at_ms: u64,
    pub expires_at_ms: u64,
}

/// Distributed worker lease registry with monotonic fencing token generation.
pub struct WorkerLeaseRegistry {
    leases: HashMap<u32, LeaseGrant>,
    monotonic_counter: u64,
    ttl_ms: u64,
}

impl WorkerLeaseRegistry {
    pub fn new(ttl_ms: u64) -> Self {
        Self {
            leases: HashMap::new(),
            monotonic_counter: 0,
            ttl_ms: ttl_ms.max(100),
        }
    }

    pub fn acquire_lease(
        &mut self,
        lease_id: String,
        worker_id: u32,
        partition_id: u32,
        now_ms: u64,
    ) -> Result<LeaseGrant, LeaseError> {
        if let Some(existing) = self.leases.get(&partition_id) {
            if existing.expires_at_ms > now_ms && existing.worker_id != worker_id {
                return Err(LeaseError::AlreadyHeldByOther {
                    current_worker: existing.worker_id,
                    expires_at_ms: existing.expires_at_ms,
                });
            }
        }

        self.monotonic_counter += 1;
        let fence_token = self.monotonic_counter;
        let grant = LeaseGrant {
            lease_id,
            worker_id,
            partition_id,
            fence_token,
            granted_at_ms: now_ms,
            expires_at_ms: now_ms + self.ttl_ms,
        };
        self.leases.insert(partition_id, grant.clone());
        Ok(grant)
    }

    pub fn renew_lease(
        &mut self,
        partition_id: u32,
        fence_token: u64,
        now_ms: u64,
    ) -> Result<LeaseGrant, LeaseError> {
        let lease = self
            .leases
            .get_mut(&partition_id)
            .ok_or(LeaseError::NotFound)?;

        if lease.fence_token != fence_token {
            return Err(LeaseError::InvalidFenceToken {
                expected: lease.fence_token,
                provided: fence_token,
            });
        }
        if lease.expires_at_ms < now_ms {
            return Err(LeaseError::Expired);
        }

        lease.expires_at_ms = now_ms + self.ttl_ms;
        Ok(lease.clone())
    }

    pub fn revoke_expired_leases(&mut self, now_ms: u64) -> Vec<LeaseGrant> {
        let mut expired = Vec::new();
        let mut active = HashMap::new();

        for (pid, grant) in self.leases.drain() {
            if grant.expires_at_ms < now_ms {
                expired.push(grant);
            } else {
                active.insert(pid, grant);
            }
        }
        self.leases = active;
        expired
    }

    pub fn fence_token(&self, partition_id: u32) -> Option<u64> {
        self.leases.get(&partition_id).map(|l| l.fence_token)
    }

    pub fn is_valid(&self, partition_id: u32, fence_token: u64, now_ms: u64) -> bool {
        match self.leases.get(&partition_id) {
            Some(l) => l.fence_token == fence_token && l.expires_at_ms >= now_ms,
            None => false,
        }
    }
}

/// Physical or logical failure domain specification for high-availability placement.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct FailureDomain {
    pub region: String,
    pub zone: String,
    pub rack: String,
}

impl FailureDomain {
    pub fn new(
        region: impl Into<String>,
        zone: impl Into<String>,
        rack: impl Into<String>,
    ) -> Self {
        Self {
            region: region.into(),
            zone: zone.into(),
            rack: rack.into(),
        }
    }
}

/// Topology manager for spreading replicas across failure zones and racks.
#[derive(Debug, Clone, Default)]
pub struct RackAwarePlacement {
    node_domains: HashMap<u32, FailureDomain>,
}

impl RackAwarePlacement {
    pub fn new() -> Self {
        Self {
            node_domains: HashMap::new(),
        }
    }

    pub fn register_node(&mut self, node_id: u32, domain: FailureDomain) {
        self.node_domains.insert(node_id, domain);
    }

    pub fn unregister_node(&mut self, node_id: u32) {
        self.node_domains.remove(&node_id);
    }

    pub fn get_domain(&self, node_id: u32) -> Option<&FailureDomain> {
        self.node_domains.get(&node_id)
    }

    pub fn select_replicas(&self, candidate_nodes: &[u32], replica_count: usize) -> Vec<u32> {
        if candidate_nodes.is_empty() || replica_count == 0 {
            return Vec::new();
        }

        let mut selected = Vec::with_capacity(replica_count);
        let mut used_zones = HashSet::new();
        let mut used_racks = HashSet::new();
        let mut remaining: Vec<u32> = candidate_nodes.to_vec();

        // Pass 1: Select nodes from completely unseen (zone, rack) combinations
        let mut idx = 0;
        while idx < remaining.len() && selected.len() < replica_count {
            let nid = remaining[idx];
            if let Some(domain) = self.node_domains.get(&nid) {
                if !used_zones.contains(&domain.zone) && !used_racks.contains(&domain.rack) {
                    selected.push(nid);
                    used_zones.insert(domain.zone.clone());
                    used_racks.insert(domain.rack.clone());
                    remaining.remove(idx);
                    continue;
                }
            }
            idx += 1;
        }

        // Pass 2: Select nodes from unseen zones
        idx = 0;
        while idx < remaining.len() && selected.len() < replica_count {
            let nid = remaining[idx];
            if let Some(domain) = self.node_domains.get(&nid) {
                if !used_zones.contains(&domain.zone) {
                    selected.push(nid);
                    used_zones.insert(domain.zone.clone());
                    used_racks.insert(domain.rack.clone());
                    remaining.remove(idx);
                    continue;
                }
            }
            idx += 1;
        }

        // Pass 3: Select nodes from unseen racks
        idx = 0;
        while idx < remaining.len() && selected.len() < replica_count {
            let nid = remaining[idx];
            if let Some(domain) = self.node_domains.get(&nid) {
                if !used_racks.contains(&domain.rack) {
                    selected.push(nid);
                    used_racks.insert(domain.rack.clone());
                    remaining.remove(idx);
                    continue;
                }
            }
            idx += 1;
        }

        // Pass 4: Fill remaining from whatever is left
        while !remaining.is_empty() && selected.len() < replica_count {
            selected.push(remaining.remove(0));
        }

        selected
    }

    pub fn calculate_diversity_score(&self, selected_nodes: &[u32]) -> f64 {
        if selected_nodes.is_empty() {
            return 1.0;
        }
        let mut distinct_zones = HashSet::new();
        for nid in selected_nodes {
            if let Some(dom) = self.node_domains.get(nid) {
                distinct_zones.insert(&dom.zone);
            }
        }
        (distinct_zones.len() as f64) / (selected_nodes.len() as f64)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_phi_accrual_normal_heartbeats() {
        let mut det = PhiAccrualDetector::new(8.0);
        for t in (0..=10000).step_by(1000) {
            det.record_heartbeat(t);
        }
        let phi = det.phi(10500);
        assert!(
            phi < 1.0,
            "Expected low phi under regular pings, got {}",
            phi
        );
    }

    #[test]
    fn test_phi_accrual_missed_heartbeats() {
        let mut det = PhiAccrualDetector::new(8.0);
        for t in (0..=10000).step_by(1000) {
            det.record_heartbeat(t);
        }
        let phi = det.phi(16000);
        assert!(
            phi > 8.0,
            "Expected phi > threshold for delayed ping, got {}",
            phi
        );
    }

    #[test]
    fn test_phi_accrual_exponential_cdf() {
        let mut det = PhiAccrualDetector::new(8.0);
        for t in (0..=5000).step_by(1000) {
            det.record_heartbeat(t);
        }
        let phi_short = det.phi_exponential(5500);
        let phi_long = det.phi_exponential(10000);
        assert!(phi_short < phi_long);
        assert!(phi_long > 1.0);
    }

    #[test]
    fn test_swim_membership_join_and_alive() {
        let mut swim = SwimMembership::new(1, "127.0.0.1:8001".to_string());
        swim.join(2, "127.0.0.1:8002".to_string());
        swim.join(3, "127.0.0.1:8003".to_string());

        let alive = swim.alive_members();
        assert_eq!(alive.len(), 3);
    }

    #[test]
    fn test_swim_membership_heartbeat_and_suspicion() {
        let mut swim = SwimMembership::with_config(1, "127.0.0.1:8001".to_string(), 8.0, 3000);
        swim.join(2, "127.0.0.1:8002".to_string());

        for t in (0..=5000).step_by(1000) {
            swim.heartbeat(2, t);
        }

        let events = swim.evaluate_health(15000);
        assert_eq!(events.len(), 1);
        match &events[0] {
            GossipEvent::Suspect { node_id, .. } => assert_eq!(*node_id, 2),
            other => panic!("Expected Suspect event, got {:?}", other),
        }

        let m2 = swim.get_member(2).unwrap();
        assert_eq!(m2.state, MemberState::Suspect);
    }

    #[test]
    fn test_swim_membership_dead_transition() {
        let mut swim = SwimMembership::with_config(1, "127.0.0.1:8001".to_string(), 8.0, 2000);
        swim.join(2, "127.0.0.1:8002".to_string());
        swim.heartbeat(2, 1000);

        let _ = swim.evaluate_health(10000);
        assert_eq!(swim.get_member(2).unwrap().state, MemberState::Suspect);

        let dead_events = swim.evaluate_health(15000);
        assert_eq!(dead_events.len(), 1);
        match &dead_events[0] {
            GossipEvent::Dead { node_id, .. } => assert_eq!(*node_id, 2),
            other => panic!("Expected Dead event, got {:?}", other),
        }
        assert_eq!(swim.get_member(2).unwrap().state, MemberState::Dead);
    }

    #[test]
    fn test_lifeguard_self_refutation() {
        let mut swim = SwimMembership::new(1, "127.0.0.1:8001".to_string());
        assert_eq!(swim.local_incarnation(), 0);

        let applied = swim.apply_gossip(GossipEvent::Suspect {
            node_id: 1,
            incarnation: 0,
        });
        assert!(applied);
        assert_eq!(swim.local_incarnation(), 1);

        let local_member = swim.get_member(1).unwrap();
        assert_eq!(local_member.state, MemberState::Alive);
        assert_eq!(local_member.incarnation, 1);
    }

    #[test]
    fn test_lifeguard_local_health_multiplier() {
        let mut lhm = LocalHealthMultiplier::new(8);
        assert_eq!(lhm.current(), 0);
        assert_eq!(lhm.probe_timeout_factor(), 1.0);

        lhm.record_missed_probe();
        lhm.record_missed_probe();
        assert_eq!(lhm.current(), 2);
        assert_eq!(lhm.probe_timeout_factor(), 3.0);

        lhm.record_successful_probe();
        assert_eq!(lhm.current(), 1);
        assert_eq!(lhm.probe_timeout_factor(), 2.0);
    }

    #[test]
    fn test_indirect_probe_k_mediators_selection() {
        let members = vec![
            MemberInfo::new(1, "addr1".into(), MemberState::Alive, 0, 100),
            MemberInfo::new(2, "addr2".into(), MemberState::Alive, 0, 100),
            MemberInfo::new(3, "addr3".into(), MemberState::Alive, 0, 100),
            MemberInfo::new(4, "addr4".into(), MemberState::Alive, 0, 100),
            MemberInfo::new(5, "addr5".into(), MemberState::Dead, 0, 100),
        ];

        let probers = select_k_random_probers(&members, 3, 1, 2, 42);
        assert_eq!(probers.len(), 2);
        assert!(!probers.contains(&1));
        assert!(!probers.contains(&3));
        assert!(!probers.contains(&5));
    }

    #[test]
    fn test_dissemination_buffer_piggyback_log_n() {
        let mut buf = DisseminationBuffer::new(64, 2.0);
        let ev = GossipEvent::Alive {
            node_id: 2,
            incarnation: 1,
        };
        buf.add_event(ev, 10, 1000);

        let pulled_1 = buf.get_piggyback_events(1);
        assert_eq!(pulled_1.len(), 1);

        let mut iterations = 0;
        while !buf.is_empty() && iterations < 20 {
            buf.get_piggyback_events(1);
            iterations += 1;
        }
        assert!(buf.is_empty());
    }

    #[test]
    fn test_lease_registry_acquire_and_renew() {
        let mut reg = WorkerLeaseRegistry::new(5000);
        let grant = reg
            .acquire_lease("lease-part-1".to_string(), 10, 1, 1000)
            .unwrap();

        assert_eq!(grant.worker_id, 10);
        assert_eq!(grant.partition_id, 1);
        assert_eq!(grant.fence_token, 1);
        assert_eq!(grant.expires_at_ms, 6000);

        let renewed = reg.renew_lease(1, 1, 4000).unwrap();
        assert_eq!(renewed.expires_at_ms, 9000);
    }

    #[test]
    fn test_lease_registry_fence_token_split_brain_prevention() {
        let mut reg = WorkerLeaseRegistry::new(2000);
        let grant1 = reg
            .acquire_lease("lease-part-1".to_string(), 10, 1, 1000)
            .unwrap();
        assert_eq!(grant1.fence_token, 1);

        let grant2 = reg
            .acquire_lease("lease-part-1".to_string(), 20, 1, 4000)
            .unwrap();
        assert_eq!(grant2.fence_token, 2);
        assert_eq!(grant2.worker_id, 20);

        let old_renew = reg.renew_lease(1, 1, 4500);
        assert_eq!(
            old_renew,
            Err(LeaseError::InvalidFenceToken {
                expected: 2,
                provided: 1
            })
        );
    }

    #[test]
    fn test_lease_registry_expiration_cleanup() {
        let mut reg = WorkerLeaseRegistry::new(2000);
        reg.acquire_lease("lease-p1".to_string(), 10, 1, 1000)
            .unwrap();
        reg.acquire_lease("lease-p2".to_string(), 11, 2, 5000)
            .unwrap();

        let expired = reg.revoke_expired_leases(4000);
        assert_eq!(expired.len(), 1);
        assert_eq!(expired[0].partition_id, 1);
        assert!(reg.is_valid(2, 2, 4000));
        assert!(!reg.is_valid(1, 1, 4000));
    }

    #[test]
    fn test_rack_aware_replica_placement_diversity() {
        let mut topo = RackAwarePlacement::new();
        topo.register_node(1, FailureDomain::new("us-east-1", "zone-a", "rack-1"));
        topo.register_node(2, FailureDomain::new("us-east-1", "zone-a", "rack-2"));
        topo.register_node(3, FailureDomain::new("us-east-1", "zone-b", "rack-1"));
        topo.register_node(4, FailureDomain::new("us-east-1", "zone-c", "rack-1"));

        let replicas = topo.select_replicas(&[1, 2, 3, 4], 3);
        assert_eq!(replicas.len(), 3);

        let score = topo.calculate_diversity_score(&replicas);
        assert_eq!(score, 1.0, "Expected full zone diversity");
    }
}
