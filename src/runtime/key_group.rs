//! Key group partitioning, range assignments, rescaling plans, and consistent hashing.
//!
//! Inspired by Apache Flink's key-group architecture, key groups represent the atomic units
//! of partitioned state distribution. They enable stateful operators to rescale elastically
//! across changing parallelism without re-hashing individual keys.

use std::collections::BTreeSet;
use std::fmt;

use crate::error::StreamError;

/// An inclusive key group range `[start, end_inclusive]`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct KeyGroupRange {
    pub start: u32,
    pub end_inclusive: u32,
}

impl KeyGroupRange {
    /// Creates a new key group range.
    ///
    /// If `start > end_inclusive`, the range is considered empty.
    #[inline]
    pub const fn new(start: u32, end_inclusive: u32) -> Self {
        Self {
            start,
            end_inclusive,
        }
    }

    /// Creates an empty key group range.
    #[inline]
    pub const fn empty() -> Self {
        Self {
            start: 1,
            end_inclusive: 0,
        }
    }

    /// Returns `true` if the range is empty.
    #[inline]
    pub const fn is_empty(&self) -> bool {
        self.start > self.end_inclusive
    }

    /// Returns the number of key groups in this range.
    #[inline]
    pub const fn len(&self) -> usize {
        if self.is_empty() {
            0
        } else {
            (self.end_inclusive - self.start + 1) as usize
        }
    }

    /// Checks if this range contains the specified key group.
    #[inline]
    pub const fn contains(&self, key_group: u32) -> bool {
        !self.is_empty() && key_group >= self.start && key_group <= self.end_inclusive
    }

    /// Computes the intersection between two key group ranges.
    pub fn intersection(&self, other: &Self) -> Option<Self> {
        if self.is_empty() || other.is_empty() {
            return None;
        }
        let start = self.start.max(other.start);
        let end = self.end_inclusive.min(other.end_inclusive);
        if start <= end {
            Some(Self::new(start, end))
        } else {
            None
        }
    }

    /// Splits this range into two roughly equal halves.
    ///
    /// Returns `(left, Some(right))` if `len() > 1`, or `(*self, None)` if indivisible.
    pub fn split_even(&self) -> (Self, Option<Self>) {
        if self.len() <= 1 {
            return (*self, None);
        }
        let half = (self.len() / 2) as u32;
        let mid = self.start + half - 1;
        let left = Self::new(self.start, mid);
        let right = Self::new(mid + 1, self.end_inclusive);
        (left, Some(right))
    }

    /// Attempts to merge two contiguous or overlapping key group ranges.
    pub fn try_merge(&self, other: &Self) -> Option<Self> {
        if self.is_empty() {
            return Some(*other);
        }
        if other.is_empty() {
            return Some(*self);
        }

        let self_succ = self.end_inclusive.saturating_add(1);
        let other_succ = other.end_inclusive.saturating_add(1);

        if self_succ >= other.start && other_succ >= self.start {
            Some(Self::new(
                self.start.min(other.start),
                self.end_inclusive.max(other.end_inclusive),
            ))
        } else {
            None
        }
    }

    /// Returns an iterator over all key group IDs in this range.
    #[inline]
    #[allow(clippy::reversed_empty_ranges)] // `1..=0` is the intentional empty range
    pub fn iter(&self) -> impl Clone + DoubleEndedIterator<Item = u32> {
        if self.is_empty() {
            1..=0
        } else {
            self.start..=self.end_inclusive
        }
    }
}

impl fmt::Display for KeyGroupRange {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.is_empty() {
            write!(f, "KeyGroupRange(empty)")
        } else {
            write!(f, "KeyGroupRange[{}..={}]", self.start, self.end_inclusive)
        }
    }
}

impl Default for KeyGroupRange {
    fn default() -> Self {
        Self::empty()
    }
}

/// Represents a migration slice of key groups during an operator rescale operation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct KeyGroupMigration {
    pub from_subtask: u32,
    pub to_subtask: u32,
    pub range: KeyGroupRange,
}

impl KeyGroupMigration {
    pub const fn new(from_subtask: u32, to_subtask: u32, range: KeyGroupRange) -> Self {
        Self {
            from_subtask,
            to_subtask,
            range,
        }
    }
}

/// Assigns keys to key groups and maps key groups to operator subtasks.
#[derive(Debug, Clone)]
pub struct KeyGroupAssigner {
    max_parallelism: u32,
    parallelism: u32,
}

impl KeyGroupAssigner {
    /// Creates a new `KeyGroupAssigner`.
    ///
    /// # Errors
    /// Returns `StreamError::Execution` if `parallelism == 0`, `max_parallelism == 0`,
    /// or `parallelism > max_parallelism`.
    pub fn new(max_parallelism: u32, parallelism: u32) -> Result<Self, StreamError> {
        if max_parallelism == 0 {
            return Err(StreamError::Execution(
                "max_parallelism must be greater than 0".to_string(),
            ));
        }
        if parallelism == 0 {
            return Err(StreamError::Execution(
                "parallelism must be greater than 0".to_string(),
            ));
        }
        if parallelism > max_parallelism {
            return Err(StreamError::Execution(format!(
                "parallelism ({parallelism}) cannot exceed max_parallelism ({max_parallelism})"
            )));
        }

        Ok(Self {
            max_parallelism,
            parallelism,
        })
    }

    #[inline]
    pub const fn max_parallelism(&self) -> u32 {
        self.max_parallelism
    }

    #[inline]
    pub const fn parallelism(&self) -> u32 {
        self.parallelism
    }

    /// Assigns a key to a key group using MurmurHash3.
    #[inline]
    pub fn assign_key_group(&self, key_bytes: &[u8]) -> u32 {
        self.assign_key_group_murmur3(key_bytes)
    }

    /// Assigns a key to a key group using MurmurHash3 32-bit.
    #[inline]
    pub fn assign_key_group_murmur3(&self, key_bytes: &[u8]) -> u32 {
        let hash = murmur3_32(key_bytes, 0);
        hash % self.max_parallelism
    }

    /// Computes the key group range assigned to a specific subtask index.
    pub fn range_for_subtask(&self, subtask: u32) -> KeyGroupRange {
        if subtask >= self.parallelism {
            return KeyGroupRange::empty();
        }
        let start =
            ((subtask as u64 * self.max_parallelism as u64) / self.parallelism as u64) as u32;
        let end = ((((subtask as u64 + 1) * self.max_parallelism as u64) / self.parallelism as u64)
            - 1) as u32;
        KeyGroupRange::new(start, end)
    }

    /// Determines which subtask index owns the given key group.
    pub fn subtask_for_key_group(&self, kg: u32) -> u32 {
        if self.parallelism == 1 {
            return 0;
        }
        let kg = kg.min(self.max_parallelism.saturating_sub(1));

        // Fast O(1) guess based on ideal proportion
        let guess = ((kg as u64 * self.parallelism as u64) / self.max_parallelism as u64) as u32;
        if self.range_for_subtask(guess).contains(kg) {
            return guess;
        }
        if guess + 1 < self.parallelism && self.range_for_subtask(guess + 1).contains(kg) {
            return guess + 1;
        }
        if guess > 0 && self.range_for_subtask(guess - 1).contains(kg) {
            return guess - 1;
        }

        // Binary search fallback
        let mut low = 0;
        let mut high = self.parallelism - 1;
        while low <= high {
            let mid = (low + high) / 2;
            let range = self.range_for_subtask(mid);
            if kg < range.start {
                if mid == 0 {
                    break;
                }
                high = mid - 1;
            } else if kg > range.end_inclusive {
                low = mid + 1;
            } else {
                return mid;
            }
        }
        low.min(self.parallelism - 1)
    }

    /// Routes key bytes directly to its key group ID and owning subtask index.
    #[inline]
    pub fn route_key(&self, key_bytes: &[u8]) -> (u32, u32) {
        let kg = self.assign_key_group(key_bytes);
        let subtask = self.subtask_for_key_group(kg);
        (kg, subtask)
    }

    /// Computes the complete assignment plan for a target parallelism.
    pub fn rescale_plan(
        &self,
        new_parallelism: u32,
    ) -> Result<Vec<(u32, KeyGroupRange)>, StreamError> {
        if new_parallelism == 0 {
            return Err(StreamError::Execution(
                "new_parallelism must be greater than 0".to_string(),
            ));
        }
        if new_parallelism > self.max_parallelism {
            return Err(StreamError::Execution(format!(
                "new_parallelism ({new_parallelism}) exceeds max_parallelism ({})",
                self.max_parallelism
            )));
        }

        let mut plan = Vec::with_capacity(new_parallelism as usize);
        for s in 0..new_parallelism {
            let start = ((s as u64 * self.max_parallelism as u64) / new_parallelism as u64) as u32;
            let end = ((((s as u64 + 1) * self.max_parallelism as u64) / new_parallelism as u64)
                - 1) as u32;
            plan.push((s, KeyGroupRange::new(start, end)));
        }
        Ok(plan)
    }

    /// Computes the minimal migration operations needed to rescale to `new_parallelism`.
    pub fn compute_migration_diff(
        &self,
        new_parallelism: u32,
    ) -> Result<Vec<KeyGroupMigration>, StreamError> {
        let new_plan = self.rescale_plan(new_parallelism)?;
        let mut migrations = Vec::new();

        for old_subtask in 0..self.parallelism {
            let old_range = self.range_for_subtask(old_subtask);
            if old_range.is_empty() {
                continue;
            }

            for &(new_subtask, new_range) in &new_plan {
                if old_subtask != new_subtask {
                    if let Some(overlap) = old_range.intersection(&new_range) {
                        if !overlap.is_empty() {
                            migrations.push(KeyGroupMigration::new(
                                old_subtask,
                                new_subtask,
                                overlap,
                            ));
                        }
                    }
                }
            }
        }

        Ok(migrations)
    }
}

/// A consistent hash ring with virtual nodes for distributed load balancing.
#[derive(Debug, Clone)]
pub struct ConsistentHashRing {
    vnodes_per_node: usize,
    ring: Vec<(u32, u32)>, // (vnode_hash, node_id), kept sorted by vnode_hash
    nodes: BTreeSet<u32>,
}

impl ConsistentHashRing {
    /// Creates a new consistent hash ring with the given virtual node factor.
    pub fn new(vnodes_per_node: usize) -> Self {
        Self {
            vnodes_per_node: vnodes_per_node.max(1),
            ring: Vec::new(),
            nodes: BTreeSet::new(),
        }
    }

    /// Adds a physical node and populates its virtual node placements.
    pub fn add_node(&mut self, node_id: u32) {
        if !self.nodes.insert(node_id) {
            return;
        }

        for v in 0..self.vnodes_per_node {
            let mut buf = [0u8; 8];
            buf[..4].copy_from_slice(&node_id.to_le_bytes());
            buf[4..].copy_from_slice(&(v as u32).to_le_bytes());
            let vnode_hash = murmur3_32(&buf, 0x9747_b28c);
            self.ring.push((vnode_hash, node_id));
        }

        self.ring.sort_unstable_by_key(|&(h, _)| h);
    }

    /// Removes a physical node and all associated virtual nodes.
    pub fn remove_node(&mut self, node_id: u32) {
        if !self.nodes.remove(&node_id) {
            return;
        }
        self.ring.retain(|&(_, id)| id != node_id);
    }

    /// Routes key bytes to the primary node on the hash ring.
    pub fn route(&self, key_bytes: &[u8]) -> Option<u32> {
        if self.ring.is_empty() {
            return None;
        }

        let key_hash = murmur3_32(key_bytes, 0);
        let idx = match self.ring.binary_search_by_key(&key_hash, |&(h, _)| h) {
            Ok(i) => i,
            Err(i) => {
                if i >= self.ring.len() {
                    0
                } else {
                    i
                }
            }
        };

        Some(self.ring[idx].1)
    }

    /// Returns the number of physical nodes currently active on the ring.
    #[inline]
    pub fn node_count(&self) -> usize {
        self.nodes.len()
    }
}

/// Standalone 32-bit MurmurHash3 implementation.
#[inline]
pub fn murmur3_32(data: &[u8], seed: u32) -> u32 {
    const C1: u32 = 0xcc9e_2d51;
    const C2: u32 = 0x1b87_3593;

    let mut h1 = seed;
    let n_blocks = data.len() / 4;

    for i in 0..n_blocks {
        let offset = i * 4;
        let mut k1 = u32::from_le_bytes([
            data[offset],
            data[offset + 1],
            data[offset + 2],
            data[offset + 3],
        ]);
        k1 = k1.wrapping_mul(C1);
        k1 = k1.rotate_left(15);
        k1 = k1.wrapping_mul(C2);

        h1 ^= k1;
        h1 = h1.rotate_left(13);
        h1 = h1.wrapping_mul(5).wrapping_add(0xe654_6b64);
    }

    let tail = &data[n_blocks * 4..];
    let mut k1 = 0u32;
    match tail.len() {
        3 => {
            k1 ^= (tail[2] as u32) << 16;
            k1 ^= (tail[1] as u32) << 8;
            k1 ^= tail[0] as u32;
            k1 = k1.wrapping_mul(C1);
            k1 = k1.rotate_left(15);
            k1 = k1.wrapping_mul(C2);
            h1 ^= k1;
        }
        2 => {
            k1 ^= (tail[1] as u32) << 8;
            k1 ^= tail[0] as u32;
            k1 = k1.wrapping_mul(C1);
            k1 = k1.rotate_left(15);
            k1 = k1.wrapping_mul(C2);
            h1 ^= k1;
        }
        1 => {
            k1 ^= tail[0] as u32;
            k1 = k1.wrapping_mul(C1);
            k1 = k1.rotate_left(15);
            k1 = k1.wrapping_mul(C2);
            h1 ^= k1;
        }
        _ => {}
    }

    h1 ^= data.len() as u32;
    h1 ^= h1 >> 16;
    h1 = h1.wrapping_mul(0x85eb_ca6b);
    h1 ^= h1 >> 13;
    h1 = h1.wrapping_mul(0xc2b2_ae35);
    h1 ^= h1 >> 16;

    h1
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_key_group_range_basic() {
        let range = KeyGroupRange::new(10, 20);
        assert_eq!(range.start, 10);
        assert_eq!(range.end_inclusive, 20);
        assert_eq!(range.len(), 11);
        assert!(!range.is_empty());
        assert!(range.contains(10));
        assert!(range.contains(15));
        assert!(range.contains(20));
        assert!(!range.contains(9));
        assert!(!range.contains(21));

        let empty = KeyGroupRange::empty();
        assert!(empty.is_empty());
        assert_eq!(empty.len(), 0);
        assert!(!empty.contains(1));
    }

    #[test]
    fn test_key_group_range_iter() {
        let range = KeyGroupRange::new(5, 8);
        let items: Vec<u32> = range.iter().collect();
        assert_eq!(items, vec![5, 6, 7, 8]);

        let empty = KeyGroupRange::new(5, 4);
        assert_eq!(empty.iter().count(), 0);
    }

    #[test]
    fn test_key_group_range_intersection() {
        let r1 = KeyGroupRange::new(0, 10);
        let r2 = KeyGroupRange::new(5, 15);
        let inter = r1.intersection(&r2).unwrap();
        assert_eq!(inter, KeyGroupRange::new(5, 10));

        let disjoint = KeyGroupRange::new(20, 30);
        assert!(r1.intersection(&disjoint).is_none());

        let empty = KeyGroupRange::empty();
        assert!(r1.intersection(&empty).is_none());
    }

    #[test]
    fn test_key_group_range_split_even() {
        let r1 = KeyGroupRange::new(0, 9);
        let (left, right) = r1.split_even();
        assert_eq!(left, KeyGroupRange::new(0, 4));
        assert_eq!(right, Some(KeyGroupRange::new(5, 9)));

        let single = KeyGroupRange::new(7, 7);
        let (s_left, s_right) = single.split_even();
        assert_eq!(s_left, single);
        assert!(s_right.is_none());
    }

    #[test]
    fn test_key_group_range_try_merge() {
        let r1 = KeyGroupRange::new(0, 4);
        let r2 = KeyGroupRange::new(5, 9);
        let merged = r1.try_merge(&r2).unwrap();
        assert_eq!(merged, KeyGroupRange::new(0, 9));

        let overlap = KeyGroupRange::new(3, 7);
        let merged_overlap = r1.try_merge(&overlap).unwrap();
        assert_eq!(merged_overlap, KeyGroupRange::new(0, 7));

        let gap = KeyGroupRange::new(6, 10);
        assert!(r1.try_merge(&gap).is_none());
    }

    #[test]
    fn test_key_group_assigner_partitioning() {
        let max_p = 128;
        let p = 5;
        let assigner = KeyGroupAssigner::new(max_p, p).unwrap();

        let mut covered = 0;
        for s in 0..p {
            let range = assigner.range_for_subtask(s);
            assert_eq!(range.start, covered);
            covered = range.end_inclusive + 1;
        }
        assert_eq!(covered, max_p);
    }

    #[test]
    fn test_key_group_assigner_route_and_subtask() {
        let assigner = KeyGroupAssigner::new(64, 4).unwrap();
        let key = b"user_12345";
        let (kg, subtask) = assigner.route_key(key);

        assert!(kg < 64);
        assert!(subtask < 4);
        assert_eq!(assigner.subtask_for_key_group(kg), subtask);
        assert!(assigner.range_for_subtask(subtask).contains(kg));
    }

    #[test]
    fn test_key_group_assigner_invalid_params() {
        assert!(KeyGroupAssigner::new(0, 1).is_err());
        assert!(KeyGroupAssigner::new(10, 0).is_err());
        assert!(KeyGroupAssigner::new(5, 10).is_err());
    }

    #[test]
    fn test_key_group_rescale_plan() {
        let assigner = KeyGroupAssigner::new(10, 2).unwrap();
        let plan = assigner.rescale_plan(3).unwrap();
        assert_eq!(plan.len(), 3);
        assert_eq!(plan[0], (0, KeyGroupRange::new(0, 2)));
        assert_eq!(plan[1], (1, KeyGroupRange::new(3, 5)));
        assert_eq!(plan[2], (2, KeyGroupRange::new(6, 9)));
    }

    #[test]
    fn test_key_group_compute_migration_diff() {
        let assigner = KeyGroupAssigner::new(10, 2).unwrap();
        // old: s0: [0..=4], s1: [5..=9]
        // new (p=3): s0: [0..=2], s1: [3..=5], s2: [6..=9]
        let diff = assigner.compute_migration_diff(3).unwrap();

        assert_eq!(diff.len(), 2);
        assert_eq!(
            diff[0],
            KeyGroupMigration::new(0, 1, KeyGroupRange::new(3, 4))
        );
        assert_eq!(
            diff[1],
            KeyGroupMigration::new(1, 2, KeyGroupRange::new(6, 9))
        );
    }

    #[test]
    fn test_consistent_hash_ring_routing() {
        let mut ring = ConsistentHashRing::new(10);
        assert!(ring.route(b"key1").is_none());

        ring.add_node(1);
        assert_eq!(ring.route(b"key1"), Some(1));
        assert_eq!(ring.route(b"key2"), Some(1));

        ring.add_node(2);
        ring.add_node(3);
        assert_eq!(ring.node_count(), 3);

        let n1 = ring.route(b"key_a").unwrap();
        assert!(n1 == 1 || n1 == 2 || n1 == 3);

        ring.remove_node(n1);
        let n2 = ring.route(b"key_a").unwrap();
        assert_ne!(n2, n1);
    }

    #[test]
    fn test_murmur3_hash_distribution() {
        let h1 = murmur3_32(b"alpha", 42);
        let h2 = murmur3_32(b"beta", 42);
        let h3 = murmur3_32(b"alpha", 42);
        assert_eq!(h1, h3);
        assert_ne!(h1, h2);
    }
}
