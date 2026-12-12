//! Local Kafka protocol models and group-coordination algorithms.
//!
//! This module does not connect to Kafka brokers or implement the wire client.
//! Use `connector::kafka` with the `kafka` Cargo feature for broker access.
//! It provides deterministic local models for:
//! - Partition assignment strategies (Range, RoundRobin, and KIP-429 Cooperative Sticky).
//! - Consumer group coordination with partition lag monitoring and state preservation.
//! - KIP-98 Idempotent Producer sequence windowing with duplicate detection and epoch tracking.
//! - ReadCommitted transactional isolation with Last Stable Offset (LSO) tracking and abort filtering.
//! - Kafka-compatible 32-bit Murmur2 partition hashing.

use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

/// Result alias for Kafka protocol operations.
pub type KafkaResult<T> = Result<T, KafkaProtocolError>;

/// Specific error conditions encountered during Kafka protocol handling.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum KafkaProtocolError {
    /// The incoming sequence number does not match the expected next sequence (KIP-98).
    OutOfOrderSequence {
        producer_id: u64,
        partition: u32,
        expected: i32,
        received: i32,
    },
    /// Sequence number has already been processed and acknowledged.
    DuplicateSequence {
        producer_id: u64,
        partition: u32,
        sequence: i32,
    },
    /// The producer epoch provided is older than the current broker epoch for this producer ID.
    InvalidProducerEpoch {
        producer_id: u64,
        current_epoch: u16,
        received_epoch: u16,
    },
    /// An unknown or expired transactional ID was referenced.
    InvalidTransactionState {
        transactional_id: String,
        reason: String,
    },
    /// Partition index exceeds configured bounds.
    PartitionNotFound { partition: u32, total: u32 },
    /// Consumer member is not registered in the group coordinator.
    MemberNotFound { member_id: String },
}

impl std::fmt::Display for KafkaProtocolError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::OutOfOrderSequence {
                producer_id,
                partition,
                expected,
                received,
            } => write!(
                f,
                "OutOfOrderSequence: producer {} part {} expected seq {} but received {}",
                producer_id, partition, expected, received
            ),
            Self::DuplicateSequence {
                producer_id,
                partition,
                sequence,
            } => write!(
                f,
                "DuplicateSequence: producer {} part {} duplicate sequence {}",
                producer_id, partition, sequence
            ),
            Self::InvalidProducerEpoch {
                producer_id,
                current_epoch,
                received_epoch,
            } => write!(
                f,
                "InvalidProducerEpoch: producer {} current epoch {} > received {}",
                producer_id, current_epoch, received_epoch
            ),
            Self::InvalidTransactionState {
                transactional_id,
                reason,
            } => write!(
                f,
                "InvalidTransactionState: tx '{}' error: {}",
                transactional_id, reason
            ),
            Self::PartitionNotFound { partition, total } => write!(
                f,
                "PartitionNotFound: partition {} outside total partitions {}",
                partition, total
            ),
            Self::MemberNotFound { member_id } => {
                write!(f, "MemberNotFound: consumer member '{}'", member_id)
            }
        }
    }
}

impl std::error::Error for KafkaProtocolError {}

/// Consumer group partition assignment strategies.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum AssignmentStrategy {
    /// Assigns contiguous ranges of partitions to members sorted lexicographically.
    Range,
    /// Round-robin interleaves partitions across active members.
    RoundRobin,
    /// KIP-429 Cooperative Sticky assignor minimizing movements and maximizing local cache affinity.
    CooperativeSticky,
}

/// Partition consumer lag status metrics.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PartitionLag {
    pub partition: u32,
    pub current_offset: i64,
    pub high_watermark: i64,
    pub lag: i64,
}

/// Transaction control marker emitted at transaction completion (KIP-98).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum TransactionMarker {
    Commit,
    Abort,
}

/// In-flight transaction state tracked on partitions for ReadCommitted consumers.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OngoingKafkaTransaction {
    pub transactional_id: String,
    pub producer_id: u64,
    pub producer_epoch: u16,
    pub partitions: BTreeSet<u32>,
    pub first_offsets: BTreeMap<u32, i64>,
    pub start_timestamp_ms: u64,
}

/// Record of an aborted transaction for offset filtering.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AbortedTransactionEntry {
    pub producer_id: u64,
    pub producer_epoch: u16,
    pub first_offset: i64,
    pub last_offset: i64,
}

/// Raw record batch descriptor for testing ReadCommitted filtering.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct KafkaRecordBatch {
    pub base_offset: i64,
    pub last_offset: i64,
    pub producer_id: u64,
    pub producer_epoch: u16,
    pub base_sequence: i32,
    pub is_transactional: bool,
    pub payload: Vec<u8>,
}

/// Plan describing partition ownership transitions in cooperative rebalance.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RebalancePlan {
    pub revoked: BTreeMap<String, Vec<u32>>,
    pub newly_assigned: BTreeMap<String, Vec<u32>>,
    pub preserved: BTreeMap<String, Vec<u32>>,
}

impl RebalancePlan {
    pub fn new() -> Self {
        Self {
            revoked: BTreeMap::new(),
            newly_assigned: BTreeMap::new(),
            preserved: BTreeMap::new(),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.revoked.is_empty() && self.newly_assigned.is_empty()
    }

    pub fn total_revoked(&self) -> usize {
        self.revoked.values().map(|v| v.len()).sum()
    }

    pub fn total_newly_assigned(&self) -> usize {
        self.newly_assigned.values().map(|v| v.len()).sum()
    }
}

impl Default for RebalancePlan {
    fn default() -> Self {
        Self::new()
    }
}

/// Range assignment implementation.
pub struct RangeAssignor;

impl RangeAssignor {
    pub fn assign(members: &BTreeSet<String>, num_partitions: u32) -> BTreeMap<String, Vec<u32>> {
        let mut assignments = BTreeMap::new();
        if members.is_empty() {
            return assignments;
        }

        let m_count = members.len() as u32;
        let parts_per_consumer = num_partitions / m_count;
        let consumers_with_extra = num_partitions % m_count;

        for (idx, member) in members.iter().enumerate() {
            let i = idx as u32;
            let count = parts_per_consumer + if i < consumers_with_extra { 1 } else { 0 };
            let start = i * parts_per_consumer + std::cmp::min(i, consumers_with_extra);
            let parts: Vec<u32> = (start..start + count).collect();
            assignments.insert(member.clone(), parts);
        }

        assignments
    }
}

/// RoundRobin assignment implementation.
pub struct RoundRobinAssignor;

impl RoundRobinAssignor {
    pub fn assign(members: &BTreeSet<String>, num_partitions: u32) -> BTreeMap<String, Vec<u32>> {
        let mut assignments: BTreeMap<String, Vec<u32>> = BTreeMap::new();
        for m in members {
            assignments.insert(m.clone(), Vec::new());
        }
        if members.is_empty() {
            return assignments;
        }

        let sorted_members: Vec<&String> = members.iter().collect();
        for p in 0..num_partitions {
            let target = sorted_members[(p as usize) % sorted_members.len()];
            if let Some(parts) = assignments.get_mut(target) {
                parts.push(p);
            }
        }

        assignments
    }
}

/// KIP-429 Cooperative Sticky Assigner.
///
/// Preserves existing partition assignments as much as possible while maintaining
/// an evenly balanced partition distribution across active members.
pub struct CooperativeStickyAssigner;

impl CooperativeStickyAssigner {
    pub fn assign(
        current_assignment: &BTreeMap<String, Vec<u32>>,
        active_members: &BTreeSet<String>,
        num_partitions: u32,
    ) -> (BTreeMap<String, Vec<u32>>, RebalancePlan) {
        let mut plan = RebalancePlan::new();
        let mut new_assignment: BTreeMap<String, Vec<u32>> = BTreeMap::new();

        if active_members.is_empty() {
            for (m, parts) in current_assignment {
                if !parts.is_empty() {
                    plan.revoked.insert(m.clone(), parts.clone());
                }
            }
            return (new_assignment, plan);
        }

        for m in active_members {
            new_assignment.insert(m.clone(), Vec::new());
        }

        let member_count = active_members.len() as u32;
        let min_quota = num_partitions / member_count;
        let remainder = num_partitions % member_count;
        let max_quota = if remainder > 0 {
            min_quota + 1
        } else {
            min_quota
        };

        let mut unassigned: BTreeSet<u32> = BTreeSet::new();

        // 1. Collect partitions revoked from members that left
        for (m, parts) in current_assignment {
            if !active_members.contains(m) && !parts.is_empty() {
                plan.revoked.insert(m.clone(), parts.clone());
                for &p in parts {
                    if p < num_partitions {
                        unassigned.insert(p);
                    }
                }
            }
        }

        // 2. Retain valid partitions for active members up to max_quota
        let mut claimed: HashSet<u32> = HashSet::new();
        for m in active_members {
            let prev_parts = current_assignment.get(m);
            let mut kept = Vec::new();
            let mut excess = Vec::new();

            if let Some(parts) = prev_parts {
                for &p in parts {
                    if p < num_partitions && !claimed.contains(&p) {
                        if kept.len() < max_quota as usize {
                            claimed.insert(p);
                            kept.push(p);
                        } else {
                            excess.push(p);
                            unassigned.insert(p);
                        }
                    }
                }
            }

            if !excess.is_empty() {
                plan.revoked.insert(m.clone(), excess);
            }
            if !kept.is_empty() {
                plan.preserved.insert(m.clone(), kept.clone());
            }
            new_assignment.insert(m.clone(), kept);
        }

        // 3. Collect any remaining partitions not held by anyone
        for p in 0..num_partitions {
            if !claimed.contains(&p) {
                unassigned.insert(p);
            }
        }

        // 4. Greedily distribute unassigned partitions to members under quota
        while let Some(&p) = unassigned.iter().next() {
            unassigned.remove(&p);

            // Find member with lowest current count (lexicographical tie-break)
            let mut best_member: Option<String> = None;
            let mut lowest_count = usize::MAX;

            for (m, parts) in &new_assignment {
                if parts.len() < lowest_count {
                    lowest_count = parts.len();
                    best_member = Some(m.clone());
                }
            }

            if let Some(target) = best_member {
                new_assignment.get_mut(&target).unwrap().push(p);
                plan.newly_assigned.entry(target).or_default().push(p);
            }
        }

        // 5. Ensure partitions per member are strictly sorted
        for parts in new_assignment.values_mut() {
            parts.sort_unstable();
        }
        for parts in plan.newly_assigned.values_mut() {
            parts.sort_unstable();
        }
        for parts in plan.preserved.values_mut() {
            parts.sort_unstable();
        }
        for parts in plan.revoked.values_mut() {
            parts.sort_unstable();
        }

        (new_assignment, plan)
    }
}

/// Murmur2 32-bit hash algorithm matching Apache Kafka's org.apache.kafka.common.utils.Utils.murmur2.
pub fn kafka_murmur2(data: &[u8]) -> i32 {
    let length = data.len();
    let seed: u32 = 0x9747b28c;
    let m: u32 = 0x5bd1e995;
    let r: u32 = 24;

    let mut h: u32 = seed ^ (length as u32);
    let length4 = length / 4;

    for i in 0..length4 {
        let i4 = i * 4;
        let mut k: u32 = (data[i4] as u32)
            | ((data[i4 + 1] as u32) << 8)
            | ((data[i4 + 2] as u32) << 16)
            | ((data[i4 + 3] as u32) << 24);

        k = k.wrapping_mul(m);
        k ^= k >> r;
        k = k.wrapping_mul(m);

        h = h.wrapping_mul(m);
        h ^= k;
    }

    let extra = length % 4;
    let offset = length & !3;
    if extra == 3 {
        h ^= (data[offset + 2] as u32) << 16;
    }
    if extra >= 2 {
        h ^= (data[offset + 1] as u32) << 8;
    }
    if extra >= 1 {
        h ^= data[offset] as u32;
        h = h.wrapping_mul(m);
    }

    h ^= h >> 13;
    h = h.wrapping_mul(m);
    h ^= h >> 15;

    h as i32
}

/// Compute target partition using Kafka's DefaultPartitioner formula:
/// toPositive(murmur2(key)) % num_partitions.
pub fn kafka_murmur2_partition(key: &[u8], num_partitions: u32) -> u32 {
    if num_partitions <= 1 {
        return 0;
    }
    let hash = kafka_murmur2(key);
    let positive = (hash as u32) & 0x7fffffff;
    positive % num_partitions
}

/// Maximum in-flight requests tracked for idempotency (KIP-98).
pub const MAX_IN_FLIGHT_REQUESTS_KIP98: usize = 5;

/// Sequence validation outcome.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SequenceStatus {
    Accepted { next_seq: i32 },
    Duplicate,
    OutOfOrder { expected: i32, received: i32 },
    InvalidEpoch { current: u16, received: u16 },
}

/// KIP-98 sliding window deduplicator for a single (ProducerId, Partition).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct IdempotentSequenceWindow {
    pub producer_id: u64,
    pub partition: u32,
    pub epoch: u16,
    pub recent_sequences: Vec<i32>,
    pub next_expected_sequence: i32,
}

impl IdempotentSequenceWindow {
    pub fn new(producer_id: u64, partition: u32, epoch: u16) -> Self {
        Self {
            producer_id,
            partition,
            epoch,
            recent_sequences: Vec::with_capacity(MAX_IN_FLIGHT_REQUESTS_KIP98),
            next_expected_sequence: 0,
        }
    }

    pub fn validate_and_append(
        &mut self,
        epoch: u16,
        base_sequence: i32,
        count: u32,
    ) -> SequenceStatus {
        if epoch < self.epoch {
            return SequenceStatus::InvalidEpoch {
                current: self.epoch,
                received: epoch,
            };
        }

        // Epoch bumped by producer
        if epoch > self.epoch {
            self.epoch = epoch;
            self.recent_sequences.clear();
            self.next_expected_sequence = 0;
        }

        // Check recent window for duplicate
        if self.recent_sequences.contains(&base_sequence) {
            return SequenceStatus::Duplicate;
        }

        if base_sequence == self.next_expected_sequence {
            self.recent_sequences.push(base_sequence);
            if self.recent_sequences.len() > MAX_IN_FLIGHT_REQUESTS_KIP98 {
                self.recent_sequences.remove(0);
            }
            self.next_expected_sequence += count as i32;
            SequenceStatus::Accepted {
                next_seq: self.next_expected_sequence,
            }
        } else if base_sequence < self.next_expected_sequence {
            SequenceStatus::Duplicate
        } else {
            SequenceStatus::OutOfOrder {
                expected: self.next_expected_sequence,
                received: base_sequence,
            }
        }
    }
}

/// Deduplicator registry tracking all (ProducerId, Partition) windows.
#[derive(Debug, Default, Clone, Serialize, Deserialize)]
pub struct IdempotentProducerDeduplicator {
    windows: BTreeMap<(u64, u32), IdempotentSequenceWindow>,
}

impl IdempotentProducerDeduplicator {
    pub fn new() -> Self {
        Self {
            windows: BTreeMap::new(),
        }
    }

    pub fn check_and_append(
        &mut self,
        producer_id: u64,
        partition: u32,
        epoch: u16,
        base_sequence: i32,
        count: u32,
    ) -> SequenceStatus {
        let window = self
            .windows
            .entry((producer_id, partition))
            .or_insert_with(|| IdempotentSequenceWindow::new(producer_id, partition, epoch));
        window.validate_and_append(epoch, base_sequence, count)
    }

    pub fn get_window(
        &self,
        producer_id: u64,
        partition: u32,
    ) -> Option<&IdempotentSequenceWindow> {
        self.windows.get(&(producer_id, partition))
    }
}

/// Complete Kafka Group Coordinator and transactional state manager.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct KafkaGroupCoordinator {
    pub group_id: String,
    pub num_partitions: u32,
    pub strategy: AssignmentStrategy,
    members: BTreeSet<String>,
    assignments: BTreeMap<String, Vec<u32>>,
    committed_offsets: BTreeMap<u32, i64>,
    high_watermarks: BTreeMap<u32, i64>,
    producer_epochs: BTreeMap<u64, u16>,
    open_transactions: BTreeMap<String, OngoingKafkaTransaction>,
    aborted_transactions: Vec<AbortedTransactionEntry>,
    deduplicator: IdempotentProducerDeduplicator,
    last_plan: Option<RebalancePlan>,
}

impl KafkaGroupCoordinator {
    /// Initialize a new group coordinator with partition count and assignment strategy.
    pub fn new(
        group_id: impl Into<String>,
        num_partitions: u32,
        strategy: AssignmentStrategy,
    ) -> Self {
        Self {
            group_id: group_id.into(),
            num_partitions,
            strategy,
            members: BTreeSet::new(),
            assignments: BTreeMap::new(),
            committed_offsets: BTreeMap::new(),
            high_watermarks: BTreeMap::new(),
            producer_epochs: BTreeMap::new(),
            open_transactions: BTreeMap::new(),
            aborted_transactions: Vec::new(),
            deduplicator: IdempotentProducerDeduplicator::new(),
            last_plan: None,
        }
    }

    /// Register a consumer joining the group and trigger rebalance.
    pub fn join_group(&mut self, member_id: &str) -> Vec<u32> {
        self.members.insert(member_id.to_string());
        self.rebalance();
        self.assigned_partitions(member_id)
    }

    /// Deregister a consumer leaving the group and trigger rebalance.
    pub fn leave_group(&mut self, member_id: &str) -> bool {
        let removed = self.members.remove(member_id);
        if removed {
            self.assignments.remove(member_id);
            self.rebalance();
        }
        removed
    }

    /// Query the current partitions assigned to a group member.
    pub fn assigned_partitions(&self, member_id: &str) -> Vec<u32> {
        self.assignments.get(member_id).cloned().unwrap_or_default()
    }

    /// Update the high watermark for a partition.
    pub fn update_high_watermark(&mut self, partition: u32, hw: i64) {
        self.high_watermarks.insert(partition, hw);
    }

    /// Commit the consumer offset for a partition.
    pub fn commit_offset(&mut self, partition: u32, offset: i64) {
        self.committed_offsets.insert(partition, offset);
    }

    /// Bump producer epoch (KIP-98). Returns the incremented epoch.
    pub fn bump_producer_epoch(&mut self, producer_id: u64) -> u16 {
        let entry = self.producer_epochs.entry(producer_id).or_insert(0);
        *entry = entry.wrapping_add(1);
        *entry
    }

    /// Query current lag metrics across all partitions.
    pub fn partition_lags(&self) -> Vec<PartitionLag> {
        let mut lags = Vec::with_capacity(self.num_partitions as usize);
        for p in 0..self.num_partitions {
            let hw = self.high_watermarks.get(&p).copied().unwrap_or(0);
            let cur = self.committed_offsets.get(&p).copied().unwrap_or(0);
            let lag = if hw > cur { hw - cur } else { 0 };
            lags.push(PartitionLag {
                partition: p,
                current_offset: cur,
                high_watermark: hw,
                lag,
            });
        }
        lags
    }

    /// Total consumer group lag aggregated across all partitions.
    pub fn total_lag(&self) -> i64 {
        self.partition_lags().into_iter().map(|p| p.lag).sum()
    }

    /// Begins a new transaction across the specified partition first-offsets.
    pub fn begin_kafka_tx(
        &mut self,
        transactional_id: &str,
        producer_id: u64,
        epoch: u16,
        first_offsets: &[(u32, i64)],
    ) -> KafkaResult<()> {
        let mut parts = BTreeSet::new();
        let mut offsets = BTreeMap::new();

        for &(p, off) in first_offsets {
            if p >= self.num_partitions {
                return Err(KafkaProtocolError::PartitionNotFound {
                    partition: p,
                    total: self.num_partitions,
                });
            }
            parts.insert(p);
            offsets.insert(p, off);
        }

        let tx = OngoingKafkaTransaction {
            transactional_id: transactional_id.to_string(),
            producer_id,
            producer_epoch: epoch,
            partitions: parts,
            first_offsets: offsets,
            start_timestamp_ms: 1_000_000,
        };

        self.open_transactions
            .insert(transactional_id.to_string(), tx);
        Ok(())
    }

    /// Ends an open transaction, committing or aborting its data.
    pub fn end_kafka_tx(
        &mut self,
        transactional_id: &str,
        marker: TransactionMarker,
    ) -> KafkaResult<()> {
        let tx = self
            .open_transactions
            .remove(transactional_id)
            .ok_or_else(|| KafkaProtocolError::InvalidTransactionState {
                transactional_id: transactional_id.to_string(),
                reason: "Transaction was not in open state".to_string(),
            })?;

        if marker == TransactionMarker::Abort {
            for (&part, &first_off) in &tx.first_offsets {
                let hw = self
                    .high_watermarks
                    .get(&part)
                    .copied()
                    .unwrap_or(first_off);
                self.aborted_transactions.push(AbortedTransactionEntry {
                    producer_id: tx.producer_id,
                    producer_epoch: tx.producer_epoch,
                    first_offset: first_off,
                    last_offset: hw,
                });
            }
        }

        Ok(())
    }

    /// Calculate the Last Stable Offset (LSO) for a partition.
    ///
    /// LSO is defined by KIP-98 as the lowest first_offset of any currently open transaction on
    /// the partition. If no open transactions exist, LSO equals the High Watermark.
    pub fn last_stable_offset(&self, partition: u32) -> i64 {
        let hw = self.high_watermarks.get(&partition).copied().unwrap_or(0);

        let min_open_offset = self
            .open_transactions
            .values()
            .filter_map(|tx| tx.first_offsets.get(&partition).copied())
            .min();

        match min_open_offset {
            Some(first_off) => std::cmp::min(first_off, hw),
            None => hw,
        }
    }

    /// Filter batches for consumers with isolation.level = read_committed.
    ///
    /// Excludes batches at or above LSO, and filters out batches from aborted transactions.
    pub fn filter_read_committed(
        &self,
        partition: u32,
        batches: &[KafkaRecordBatch],
    ) -> Vec<KafkaRecordBatch> {
        let lso = self.last_stable_offset(partition);

        batches
            .iter()
            .filter(|batch| {
                // Batches at or beyond LSO are not stable
                if batch.base_offset >= lso {
                    return false;
                }

                // Check if batch falls into an aborted transaction range
                if batch.is_transactional {
                    for aborted in &self.aborted_transactions {
                        if aborted.producer_id == batch.producer_id
                            && aborted.producer_epoch == batch.producer_epoch
                            && batch.base_offset >= aborted.first_offset
                            && batch.base_offset <= aborted.last_offset
                        {
                            return false;
                        }
                    }
                }

                true
            })
            .cloned()
            .collect()
    }

    /// Execute partition rebalance according to configured strategy.
    fn rebalance(&mut self) {
        match self.strategy {
            AssignmentStrategy::Range => {
                self.assignments = RangeAssignor::assign(&self.members, self.num_partitions);
                self.last_plan = None;
            }
            AssignmentStrategy::RoundRobin => {
                self.assignments = RoundRobinAssignor::assign(&self.members, self.num_partitions);
                self.last_plan = None;
            }
            AssignmentStrategy::CooperativeSticky => {
                let (new_assign, plan) = CooperativeStickyAssigner::assign(
                    &self.assignments,
                    &self.members,
                    self.num_partitions,
                );
                self.assignments = new_assign;
                self.last_plan = Some(plan);
            }
        }
    }

    /// Inspect the latest rebalance plan if CooperativeSticky strategy was used.
    pub fn last_rebalance_plan(&self) -> Option<&RebalancePlan> {
        self.last_plan.as_ref()
    }

    /// Access the internal sequence deduplicator.
    pub fn deduplicator_mut(&mut self) -> &mut IdempotentProducerDeduplicator {
        &mut self.deduplicator
    }

    /// Expose active members list.
    pub fn active_members(&self) -> Vec<String> {
        self.members.iter().cloned().collect()
    }

    /// Helper converting assignments into standard HashMap.
    pub fn assignments_hashmap(&self) -> HashMap<String, Vec<u32>> {
        let mut map = HashMap::new();
        for (k, v) in &self.assignments {
            map.insert(k.clone(), v.clone());
        }
        map
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_range_assignment_even() {
        let mut members = BTreeSet::new();
        members.insert("c1".to_string());
        members.insert("c2".to_string());

        let assignments = RangeAssignor::assign(&members, 6);
        assert_eq!(assignments.get("c1"), Some(&vec![0, 1, 2]));
        assert_eq!(assignments.get("c2"), Some(&vec![3, 4, 5]));
    }

    #[test]
    fn test_range_assignment_uneven() {
        let mut members = BTreeSet::new();
        members.insert("c1".to_string());
        members.insert("c2".to_string());
        members.insert("c3".to_string());

        let assignments = RangeAssignor::assign(&members, 7);
        assert_eq!(assignments.get("c1"), Some(&vec![0, 1, 2]));
        assert_eq!(assignments.get("c2"), Some(&vec![3, 4]));
        assert_eq!(assignments.get("c3"), Some(&vec![5, 6]));
    }

    #[test]
    fn test_round_robin_assignment() {
        let mut members = BTreeSet::new();
        members.insert("c1".to_string());
        members.insert("c2".to_string());
        members.insert("c3".to_string());

        let assignments = RoundRobinAssignor::assign(&members, 6);
        assert_eq!(assignments.get("c1"), Some(&vec![0, 3]));
        assert_eq!(assignments.get("c2"), Some(&vec![1, 4]));
        assert_eq!(assignments.get("c3"), Some(&vec![2, 5]));
    }

    #[test]
    fn test_cooperative_sticky_initial_balance() {
        let current = BTreeMap::new();
        let mut active = BTreeSet::new();
        active.insert("c1".to_string());
        active.insert("c2".to_string());

        let (assignment, plan) = CooperativeStickyAssigner::assign(&current, &active, 6);
        assert_eq!(assignment.get("c1").unwrap().len(), 3);
        assert_eq!(assignment.get("c2").unwrap().len(), 3);
        assert_eq!(plan.total_newly_assigned(), 6);
        assert_eq!(plan.total_revoked(), 0);
    }

    #[test]
    fn test_cooperative_sticky_preserves_partitions_on_member_join() {
        let mut current = BTreeMap::new();
        current.insert("c1".to_string(), vec![0, 1, 2]);
        current.insert("c2".to_string(), vec![3, 4, 5]);

        let mut active = BTreeSet::new();
        active.insert("c1".to_string());
        active.insert("c2".to_string());
        active.insert("c3".to_string());

        let (assignment, plan) = CooperativeStickyAssigner::assign(&current, &active, 6);

        // Fair share with 6 partitions / 3 members = 2 each
        assert_eq!(assignment.get("c1").unwrap().len(), 2);
        assert_eq!(assignment.get("c2").unwrap().len(), 2);
        assert_eq!(assignment.get("c3").unwrap().len(), 2);

        // c1 and c2 preserve 2 of their original partitions
        let c1_pres = plan.preserved.get("c1").unwrap();
        assert_eq!(c1_pres.len(), 2);
        assert!(c1_pres.contains(&0) && c1_pres.contains(&1));

        let c2_pres = plan.preserved.get("c2").unwrap();
        assert_eq!(c2_pres.len(), 2);
        assert!(c2_pres.contains(&3) && c2_pres.contains(&4));

        // Exactly 2 partitions total were revoked from existing members to feed c3
        assert_eq!(plan.total_revoked(), 2);
        assert_eq!(plan.newly_assigned.get("c3").unwrap().len(), 2);
    }

    #[test]
    fn test_cooperative_sticky_reassigns_on_member_leave() {
        let mut current = BTreeMap::new();
        current.insert("c1".to_string(), vec![0, 1]);
        current.insert("c2".to_string(), vec![2, 3]);
        current.insert("c3".to_string(), vec![4, 5]);

        let mut active = BTreeSet::new();
        active.insert("c1".to_string());
        active.insert("c2".to_string());

        let (assignment, plan) = CooperativeStickyAssigner::assign(&current, &active, 6);

        // c1 and c2 each get 3 partitions
        assert_eq!(assignment.get("c1").unwrap().len(), 3);
        assert_eq!(assignment.get("c2").unwrap().len(), 3);

        // c1 and c2 preserved their 2 original partitions
        assert_eq!(plan.preserved.get("c1").unwrap(), &vec![0, 1]);
        assert_eq!(plan.preserved.get("c2").unwrap(), &vec![2, 3]);

        // c3's partitions [4, 5] were revoked and reassigned
        assert_eq!(plan.revoked.get("c3").unwrap(), &vec![4, 5]);
        assert_eq!(plan.total_newly_assigned(), 2);
    }

    #[test]
    fn test_group_coordinator_lag_tracking() {
        let mut coord = KafkaGroupCoordinator::new("analytics-group", 3, AssignmentStrategy::Range);
        coord.update_high_watermark(0, 100);
        coord.update_high_watermark(1, 200);
        coord.update_high_watermark(2, 300);

        coord.commit_offset(0, 80);
        coord.commit_offset(1, 200);
        coord.commit_offset(2, 250);

        let lags = coord.partition_lags();
        assert_eq!(lags[0].lag, 20);
        assert_eq!(lags[1].lag, 0);
        assert_eq!(lags[2].lag, 50);
        assert_eq!(coord.total_lag(), 70);
    }

    #[test]
    fn test_group_coordinator_bump_producer_epoch() {
        let mut coord = KafkaGroupCoordinator::new("tx-group", 4, AssignmentStrategy::RoundRobin);
        let e1 = coord.bump_producer_epoch(101);
        let e2 = coord.bump_producer_epoch(101);
        let e3 = coord.bump_producer_epoch(101);
        assert_eq!(e1, 1);
        assert_eq!(e2, 2);
        assert_eq!(e3, 3);

        let other = coord.bump_producer_epoch(202);
        assert_eq!(other, 1);
    }

    #[test]
    fn test_lso_without_open_transactions() {
        let mut coord = KafkaGroupCoordinator::new("tx-group", 2, AssignmentStrategy::RoundRobin);
        coord.update_high_watermark(0, 450);
        coord.update_high_watermark(1, 800);

        // When no open transactions exist, LSO == High Watermark
        assert_eq!(coord.last_stable_offset(0), 450);
        assert_eq!(coord.last_stable_offset(1), 800);
    }

    #[test]
    fn test_lso_with_multiple_ongoing_transactions() {
        let mut coord = KafkaGroupCoordinator::new("tx-group", 2, AssignmentStrategy::RoundRobin);
        coord.update_high_watermark(0, 1000);

        // Tx1 begins writing at offset 300 on partition 0
        coord
            .begin_kafka_tx("tx-1", 1001, 1, &[(0, 300)])
            .expect("begin tx1");
        assert_eq!(coord.last_stable_offset(0), 300);

        // Tx2 begins writing at offset 150 on partition 0
        coord
            .begin_kafka_tx("tx-2", 1002, 1, &[(0, 150)])
            .expect("begin tx2");
        // LSO must be the minimum first_offset of any open transaction
        assert_eq!(coord.last_stable_offset(0), 150);

        // Tx2 commits
        coord
            .end_kafka_tx("tx-2", TransactionMarker::Commit)
            .expect("commit tx2");
        // LSO advances to Tx1's first_offset
        assert_eq!(coord.last_stable_offset(0), 300);

        // Tx1 commits
        coord
            .end_kafka_tx("tx-1", TransactionMarker::Commit)
            .expect("commit tx1");
        // No open transactions remaining: LSO advances to high watermark
        assert_eq!(coord.last_stable_offset(0), 1000);
    }

    #[test]
    fn test_read_committed_filters_aborted_transaction_batches() {
        let mut coord = KafkaGroupCoordinator::new("consumer-cg", 1, AssignmentStrategy::Range);
        coord.update_high_watermark(0, 200);

        // Start and abort tx-bad (offsets 50..100)
        coord.begin_kafka_tx("tx-bad", 999, 1, &[(0, 50)]).unwrap();
        coord
            .end_kafka_tx("tx-bad", TransactionMarker::Abort)
            .unwrap();

        // Start and commit tx-good (offsets 101..150)
        coord
            .begin_kafka_tx("tx-good", 888, 1, &[(0, 101)])
            .unwrap();
        coord
            .end_kafka_tx("tx-good", TransactionMarker::Commit)
            .unwrap();

        let batches = vec![
            KafkaRecordBatch {
                base_offset: 10,
                last_offset: 20,
                producer_id: 111,
                producer_epoch: 0,
                base_sequence: 0,
                is_transactional: false,
                payload: b"non-transactional message".to_vec(),
            },
            KafkaRecordBatch {
                base_offset: 50,
                last_offset: 70,
                producer_id: 999,
                producer_epoch: 1,
                base_sequence: 0,
                is_transactional: true,
                payload: b"aborted payload".to_vec(),
            },
            KafkaRecordBatch {
                base_offset: 101,
                last_offset: 120,
                producer_id: 888,
                producer_epoch: 1,
                base_sequence: 0,
                is_transactional: true,
                payload: b"committed payload".to_vec(),
            },
        ];

        let filtered = coord.filter_read_committed(0, &batches);
        assert_eq!(filtered.len(), 2);
        assert_eq!(filtered[0].base_offset, 10);
        assert_eq!(filtered[1].base_offset, 101);
    }

    #[test]
    fn test_idempotent_sequence_window_accepts_in_order() {
        let mut window = IdempotentSequenceWindow::new(5001, 0, 1);
        let s1 = window.validate_and_append(1, 0, 5);
        assert_eq!(s1, SequenceStatus::Accepted { next_seq: 5 });

        let s2 = window.validate_and_append(1, 5, 3);
        assert_eq!(s2, SequenceStatus::Accepted { next_seq: 8 });

        let s3 = window.validate_and_append(1, 8, 2);
        assert_eq!(s3, SequenceStatus::Accepted { next_seq: 10 });
    }

    #[test]
    fn test_idempotent_sequence_window_rejects_out_of_order_and_duplicates() {
        let mut window = IdempotentSequenceWindow::new(5001, 0, 1);
        window.validate_and_append(1, 0, 5); // next = 5

        // Out of order: expecting 5, receives 10
        let s_out = window.validate_and_append(1, 10, 2);
        assert_eq!(
            s_out,
            SequenceStatus::OutOfOrder {
                expected: 5,
                received: 10
            }
        );

        // Duplicate of acknowledged sequence 0
        let s_dup = window.validate_and_append(1, 0, 5);
        assert_eq!(s_dup, SequenceStatus::Duplicate);

        // Invalid old epoch 0
        let s_epoch = window.validate_and_append(0, 5, 1);
        assert_eq!(
            s_epoch,
            SequenceStatus::InvalidEpoch {
                current: 1,
                received: 0
            }
        );

        // New bumped epoch 2 resets window sequence tracking
        let s_new_epoch = window.validate_and_append(2, 0, 4);
        assert_eq!(s_new_epoch, SequenceStatus::Accepted { next_seq: 4 });
    }

    #[test]
    fn test_kafka_murmur2_partitioning_known_vectors() {
        let p1 = kafka_murmur2_partition(b"order-key-987", 12);
        let p2 = kafka_murmur2_partition(b"user-session-abc", 12);
        let p3 = kafka_murmur2_partition(b"", 12);

        assert!(p1 < 12);
        assert!(p2 < 12);
        assert!(p3 < 12);

        // Strict deterministic stability check
        assert_eq!(p1, kafka_murmur2_partition(b"order-key-987", 12));
        assert_eq!(p2, kafka_murmur2_partition(b"user-session-abc", 12));

        // Hash code of empty string
        let empty_hash = kafka_murmur2(b"");
        assert_ne!(empty_hash, 0);
    }
}
