//! Incremental Checkpoint Registry and SSTable Reference Management.
//!
//! Provides tracking for incremental checkpoint manifests, SSTable reference
//! counting, garbage collection of orphaned SSTables, deduplication savings calculation,
//! and reconstruction of restore plans with lineage chains.

use crate::error::StreamError;
use std::collections::{BTreeMap, BTreeSet, HashMap};

/// Manifest representing an incremental checkpoint snapshot.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IncrementalManifest {
    /// Unique monotonically increasing identifier of the checkpoint.
    pub checkpoint_id: u64,
    /// Wall-clock timestamp (milliseconds or microseconds) when the checkpoint was created.
    pub timestamp: i64,
    /// Complete set of active SSTable IDs that comprise this checkpoint state.
    pub sstable_ids: Vec<u64>,
    /// Subset of `sstable_ids` that were newly created/flushed during this checkpoint.
    pub new_sstable_ids: Vec<u64>,
}

impl IncrementalManifest {
    /// Create a new incremental manifest.
    pub fn new(
        checkpoint_id: u64,
        timestamp: i64,
        sstable_ids: Vec<u64>,
        new_sstable_ids: Vec<u64>,
    ) -> Self {
        Self {
            checkpoint_id,
            timestamp,
            sstable_ids,
            new_sstable_ids,
        }
    }

    /// Number of SSTables required to restore this checkpoint.
    #[inline]
    pub fn sstable_count(&self) -> usize {
        self.sstable_ids.len()
    }

    /// Number of newly uploaded/created SSTables in this checkpoint.
    #[inline]
    pub fn new_sstable_count(&self) -> usize {
        self.new_sstable_ids.len()
    }

    /// Check whether this checkpoint includes a specific SSTable.
    #[inline]
    pub fn contains_sstable(&self, sstable_id: u64) -> bool {
        self.sstable_ids.binary_search(&sstable_id).is_ok()
    }

    /// Check whether a specific SSTable was newly introduced in this checkpoint.
    #[inline]
    pub fn is_new_sstable(&self, sstable_id: u64) -> bool {
        self.new_sstable_ids.binary_search(&sstable_id).is_ok()
    }
}

/// Execution plan for restoring a checkpoint.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RestorePlan {
    /// The target checkpoint identifier to restore.
    pub checkpoint_id: u64,
    /// All SSTable IDs required to materialize the state for this checkpoint.
    pub required_sstables: Vec<u64>,
    /// Ordered list of checkpoint IDs that originally contributed SSTables to this checkpoint.
    pub lineage_chain: Vec<u64>,
}

impl RestorePlan {
    /// Create a new restore plan.
    pub fn new(checkpoint_id: u64, required_sstables: Vec<u64>, lineage_chain: Vec<u64>) -> Self {
        Self {
            checkpoint_id,
            required_sstables,
            lineage_chain,
        }
    }

    /// Total count of required SSTables.
    #[inline]
    pub fn required_count(&self) -> usize {
        self.required_sstables.len()
    }

    /// Depth/length of the lineage chain.
    #[inline]
    pub fn lineage_depth(&self) -> usize {
        self.lineage_chain.len()
    }
}

/// Registry managing incremental checkpoints, SSTable sharing, reference counting,
/// and safe garbage collection.
#[derive(Debug, Clone)]
pub struct IncrementalCheckpointRegistry {
    /// Maximum number of recent checkpoints to retain before pruning oldest.
    max_retained_checkpoints: usize,
    /// Retained manifests sorted by checkpoint ID.
    manifests: BTreeMap<u64, IncrementalManifest>,
    /// Global reference count per SSTable ID across all retained checkpoints.
    ref_counts: HashMap<u64, usize>,
    /// Origin checkpoint ID where each active SSTable was first registered.
    sstable_origins: HashMap<u64, u64>,
}

impl IncrementalCheckpointRegistry {
    /// Create a new incremental checkpoint registry with the given retention limit.
    ///
    /// If `max_retained_checkpoints == 0`, retention is unlimited.
    pub fn new(max_retained_checkpoints: usize) -> Self {
        Self {
            max_retained_checkpoints,
            manifests: BTreeMap::new(),
            ref_counts: HashMap::new(),
            sstable_origins: HashMap::new(),
        }
    }

    /// Register a new checkpoint snapshot.
    ///
    /// Computes which SSTables are new, increments ref counts, evicts checkpoints
    /// exceeding `max_retained_checkpoints`, and returns:
    /// - The newly created `IncrementalManifest`.
    /// - A list of orphaned SSTable IDs whose reference counts reached 0.
    pub fn register_checkpoint(
        &mut self,
        checkpoint_id: u64,
        timestamp: i64,
        active_sstables: Vec<u64>,
    ) -> (IncrementalManifest, Vec<u64>) {
        // Canonicalize active sstables (sorted and unique)
        let mut sstable_ids = active_sstables;
        sstable_ids.sort_unstable();
        sstable_ids.dedup();

        // If this checkpoint ID was already registered, release its prior references first
        if let Some(prior) = self.manifests.remove(&checkpoint_id) {
            for sst_id in prior.sstable_ids {
                if let Some(count) = self.ref_counts.get_mut(&sst_id) {
                    *count = count.saturating_sub(1);
                    if *count == 0 {
                        self.ref_counts.remove(&sst_id);
                        self.sstable_origins.remove(&sst_id);
                    }
                }
            }
        }

        // Identify new SSTables (ref count is 0 or unrecorded)
        let mut new_sstable_ids = Vec::new();
        for &sst_id in &sstable_ids {
            if self.ref_counts.get(&sst_id).copied().unwrap_or(0) == 0 {
                new_sstable_ids.push(sst_id);
                self.sstable_origins.entry(sst_id).or_insert(checkpoint_id);
            }
        }
        new_sstable_ids.sort_unstable();

        // Increment reference counts for all active SSTables
        for &sst_id in &sstable_ids {
            *self.ref_counts.entry(sst_id).or_insert(0) += 1;
        }

        let manifest = IncrementalManifest {
            checkpoint_id,
            timestamp,
            sstable_ids,
            new_sstable_ids,
        };

        self.manifests.insert(checkpoint_id, manifest.clone());

        // Evict oldest checkpoints if retention limit is exceeded
        let mut orphaned_sstables = Vec::new();
        if self.max_retained_checkpoints > 0 {
            while self.manifests.len() > self.max_retained_checkpoints {
                let oldest_id = *self.manifests.keys().next().expect("manifest exists");
                let oldest_manifest = self.manifests.remove(&oldest_id).expect("manifest exists");

                for sst_id in oldest_manifest.sstable_ids {
                    if let Some(count) = self.ref_counts.get_mut(&sst_id) {
                        *count = count.saturating_sub(1);
                        if *count == 0 {
                            self.ref_counts.remove(&sst_id);
                            self.sstable_origins.remove(&sst_id);
                            orphaned_sstables.push(sst_id);
                        }
                    }
                }
            }
        }

        orphaned_sstables.sort_unstable();
        orphaned_sstables.dedup();

        (manifest, orphaned_sstables)
    }

    /// Return the current reference count of an SSTable.
    #[inline]
    pub fn ref_count(&self, sstable_id: u64) -> usize {
        self.ref_counts.get(&sstable_id).copied().unwrap_or(0)
    }

    /// Return a reference to the latest checkpoint manifest, if any exists.
    #[inline]
    pub fn latest_manifest(&self) -> Option<&IncrementalManifest> {
        self.manifests.values().next_back()
    }

    /// Look up a checkpoint manifest by its checkpoint ID.
    #[inline]
    pub fn manifest(&self, checkpoint_id: u64) -> Option<&IncrementalManifest> {
        self.manifests.get(&checkpoint_id)
    }

    /// Construct a restore plan for the specified checkpoint.
    ///
    /// Resolves required SSTables and tracks the lineage of contributing checkpoints.
    pub fn build_restore_plan(
        &self,
        checkpoint_id: u64,
    ) -> Result<RestorePlan, crate::error::StreamError> {
        let manifest = self.manifests.get(&checkpoint_id).ok_or_else(|| {
            StreamError::State(format!(
                "Checkpoint {} not found in incremental checkpoint registry",
                checkpoint_id
            ))
        })?;

        let required_sstables = manifest.sstable_ids.clone();

        let mut lineage_set = BTreeSet::new();
        for &sst_id in &required_sstables {
            if let Some(&origin) = self.sstable_origins.get(&sst_id) {
                lineage_set.insert(origin);
            }
        }
        lineage_set.insert(checkpoint_id);
        let lineage_chain: Vec<u64> = lineage_set.into_iter().collect();

        Ok(RestorePlan {
            checkpoint_id,
            required_sstables,
            lineage_chain,
        })
    }

    /// Calculate the deduplication savings ratio across all currently retained checkpoints.
    ///
    /// Defined as `(total_references - unique_sstables) / total_references`.
    /// Returns `0.0` if no SSTables are referenced.
    pub fn dedup_savings_ratio(&self) -> f64 {
        let total_refs: usize = self.manifests.values().map(|m| m.sstable_ids.len()).sum();
        if total_refs == 0 {
            return 0.0;
        }
        let unique_count = self.ref_counts.len();
        let saved = total_refs.saturating_sub(unique_count);
        saved as f64 / total_refs as f64
    }

    /// Verify internal consistency invariants:
    /// 1. Manifest count does not exceed retention limit.
    /// 2. SSTable lists are sorted without duplicates.
    /// 3. `new_sstable_ids` is a subset of `sstable_ids`.
    /// 4. Global reference counts match actual references in manifests.
    /// 5. Every referenced SSTable has an origin checkpoint recorded.
    pub fn verify_invariants(&self) -> bool {
        if self.max_retained_checkpoints > 0 && self.manifests.len() > self.max_retained_checkpoints
        {
            return false;
        }

        let mut expected_counts = HashMap::new();
        for manifest in self.manifests.values() {
            for window in manifest.sstable_ids.windows(2) {
                if window[0] >= window[1] {
                    return false;
                }
            }

            for window in manifest.new_sstable_ids.windows(2) {
                if window[0] >= window[1] {
                    return false;
                }
            }

            for new_id in &manifest.new_sstable_ids {
                if manifest.sstable_ids.binary_search(new_id).is_err() {
                    return false;
                }
            }

            for &sst_id in &manifest.sstable_ids {
                *expected_counts.entry(sst_id).or_insert(0) += 1;
            }
        }

        if self.ref_counts.len() != expected_counts.len() {
            return false;
        }

        for (sst_id, &expected) in &expected_counts {
            match self.ref_counts.get(sst_id) {
                Some(&actual) if actual == expected && actual > 0 => {}
                _ => return false,
            }
        }

        for sst_id in self.ref_counts.keys() {
            if !self.sstable_origins.contains_key(sst_id) {
                return false;
            }
        }

        true
    }

    /// Number of checkpoints currently retained.
    #[inline]
    pub fn len(&self) -> usize {
        self.manifests.len()
    }

    /// Check whether the registry has no retained checkpoints.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.manifests.is_empty()
    }

    /// Maximum number of retained checkpoints configured.
    #[inline]
    pub fn max_retained_checkpoints(&self) -> usize {
        self.max_retained_checkpoints
    }

    /// Number of distinct SSTables currently tracked.
    #[inline]
    pub fn tracked_sstable_count(&self) -> usize {
        self.ref_counts.len()
    }

    /// List of all retained checkpoint IDs in ascending order.
    pub fn retained_checkpoint_ids(&self) -> Vec<u64> {
        self.manifests.keys().copied().collect()
    }

    /// Check if a checkpoint ID is currently retained in the registry.
    #[inline]
    pub fn contains_checkpoint(&self, checkpoint_id: u64) -> bool {
        self.manifests.contains_key(&checkpoint_id)
    }

    /// Total number of SSTable references across all retained manifests.
    pub fn total_referenced_sstables(&self) -> usize {
        self.manifests.values().map(|m| m.sstable_ids.len()).sum()
    }

    /// Clear all checkpoints and return all orphaned SSTable IDs.
    pub fn clear(&mut self) -> Vec<u64> {
        let mut orphans: Vec<u64> = self.ref_counts.keys().copied().collect();
        orphans.sort_unstable();
        self.manifests.clear();
        self.ref_counts.clear();
        self.sstable_origins.clear();
        orphans
    }
}

impl Default for IncrementalCheckpointRegistry {
    fn default() -> Self {
        Self::new(10)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_empty_registry() {
        let registry = IncrementalCheckpointRegistry::new(3);
        assert!(registry.is_empty());
        assert_eq!(registry.len(), 0);
        assert_eq!(registry.latest_manifest(), None);
        assert_eq!(registry.manifest(1), None);
        assert_eq!(registry.ref_count(10), 0);
        assert_eq!(registry.dedup_savings_ratio(), 0.0);
        assert_eq!(registry.tracked_sstable_count(), 0);
        assert!(registry.verify_invariants());
    }

    #[test]
    fn test_register_single_checkpoint() {
        let mut registry = IncrementalCheckpointRegistry::new(3);
        let (manifest, orphans) = registry.register_checkpoint(1, 1000, vec![1, 2, 3]);

        assert_eq!(manifest.checkpoint_id, 1);
        assert_eq!(manifest.timestamp, 1000);
        assert_eq!(manifest.sstable_ids, vec![1, 2, 3]);
        assert_eq!(manifest.new_sstable_ids, vec![1, 2, 3]);
        assert!(orphans.is_empty());

        assert_eq!(registry.len(), 1);
        assert_eq!(registry.ref_count(1), 1);
        assert_eq!(registry.ref_count(2), 1);
        assert_eq!(registry.ref_count(3), 1);
        assert_eq!(registry.ref_count(4), 0);
        assert_eq!(registry.dedup_savings_ratio(), 0.0);
        assert!(registry.verify_invariants());
    }

    #[test]
    fn test_incremental_checkpoint_sharing_and_dedup() {
        let mut registry = IncrementalCheckpointRegistry::new(5);
        let (m1, o1) = registry.register_checkpoint(1, 1000, vec![1, 2]);
        assert!(o1.is_empty());
        assert_eq!(m1.new_sstable_ids, vec![1, 2]);

        let (m2, o2) = registry.register_checkpoint(2, 2000, vec![1, 2, 3]);
        assert!(o2.is_empty());
        assert_eq!(m2.new_sstable_ids, vec![3]);

        assert_eq!(registry.ref_count(1), 2);
        assert_eq!(registry.ref_count(2), 2);
        assert_eq!(registry.ref_count(3), 1);

        // Total refs: 2 + 3 = 5. Unique: 3. Saved: 2. Ratio = 2 / 5 = 0.40
        let ratio = registry.dedup_savings_ratio();
        assert!((ratio - 0.40).abs() < 1e-6);
        assert!(registry.verify_invariants());
    }

    #[test]
    fn test_retention_and_orphaning_sstables() {
        let mut registry = IncrementalCheckpointRegistry::new(2);
        let (_, o1) = registry.register_checkpoint(1, 100, vec![10, 20]);
        assert!(o1.is_empty());

        let (_, o2) = registry.register_checkpoint(2, 200, vec![20, 30]);
        assert!(o2.is_empty());

        // Adding checkpoint 3 exceeds retention limit (2). Checkpoint 1 is pruned.
        // SSTable 10 was only in checkpoint 1, so its ref count becomes 0 -> orphaned!
        // SSTable 20 is still in checkpoint 2, so its ref count drops from 2 to 1.
        let (_, o3) = registry.register_checkpoint(3, 300, vec![30, 40]);
        assert_eq!(o3, vec![10]);

        assert_eq!(registry.len(), 2);
        assert_eq!(registry.manifest(1), None);
        assert_eq!(registry.ref_count(10), 0);
        assert_eq!(registry.ref_count(20), 1);
        assert_eq!(registry.ref_count(30), 2);
        assert_eq!(registry.ref_count(40), 1);
        assert!(registry.verify_invariants());
    }

    #[test]
    fn test_cascade_orphaning_multiple_sstables() {
        let mut registry = IncrementalCheckpointRegistry::new(1);
        let (_, o1) = registry.register_checkpoint(1, 100, vec![1, 2, 3]);
        assert!(o1.is_empty());

        // Checkpoint 2 has completely disjoint SSTables.
        // Pruning checkpoint 1 should orphan SSTables 1, 2, and 3.
        let (_, o2) = registry.register_checkpoint(2, 200, vec![4, 5]);
        assert_eq!(o2, vec![1, 2, 3]);
        assert_eq!(registry.ref_count(1), 0);
        assert_eq!(registry.ref_count(2), 0);
        assert_eq!(registry.ref_count(3), 0);
        assert_eq!(registry.ref_count(4), 1);
        assert_eq!(registry.ref_count(5), 1);
        assert!(registry.verify_invariants());
    }

    #[test]
    fn test_build_restore_plan_success() {
        let mut registry = IncrementalCheckpointRegistry::new(5);
        registry.register_checkpoint(1, 100, vec![1, 2]);
        registry.register_checkpoint(2, 200, vec![1, 2, 3]);
        registry.register_checkpoint(3, 300, vec![1, 3, 4]);

        let plan = registry
            .build_restore_plan(3)
            .expect("should build restore plan");
        assert_eq!(plan.checkpoint_id, 3);
        assert_eq!(plan.required_sstables, vec![1, 3, 4]);
        // 1 originated in cp 1, 3 in cp 2, 4 in cp 3 -> lineage is [1, 2, 3]
        assert_eq!(plan.lineage_chain, vec![1, 2, 3]);
        assert_eq!(plan.required_count(), 3);
        assert_eq!(plan.lineage_depth(), 3);
    }

    #[test]
    fn test_build_restore_plan_not_found() {
        let registry = IncrementalCheckpointRegistry::new(5);
        let err = registry.build_restore_plan(42).unwrap_err();
        match err {
            StreamError::State(msg) => {
                assert!(msg.contains("42"));
            }
            _ => panic!("Expected StreamError::State, got {:?}", err),
        }
    }

    #[test]
    fn test_duplicate_and_unsorted_sstable_input() {
        let mut registry = IncrementalCheckpointRegistry::new(5);
        let (manifest, _) = registry.register_checkpoint(1, 500, vec![5, 1, 5, 3, 1, 3]);

        assert_eq!(manifest.sstable_ids, vec![1, 3, 5]);
        assert_eq!(manifest.new_sstable_ids, vec![1, 3, 5]);
        assert_eq!(registry.ref_count(1), 1);
        assert_eq!(registry.ref_count(3), 1);
        assert_eq!(registry.ref_count(5), 1);
        assert!(registry.verify_invariants());
    }

    #[test]
    fn test_reregister_existing_checkpoint_id() {
        let mut registry = IncrementalCheckpointRegistry::new(5);
        registry.register_checkpoint(1, 100, vec![10, 20]);
        assert_eq!(registry.ref_count(10), 1);
        assert_eq!(registry.ref_count(20), 1);

        // Re-register checkpoint 1 with new active set
        let (manifest, _) = registry.register_checkpoint(1, 200, vec![20, 30]);
        assert_eq!(manifest.sstable_ids, vec![20, 30]);
        assert_eq!(registry.ref_count(10), 0);
        assert_eq!(registry.ref_count(20), 1);
        assert_eq!(registry.ref_count(30), 1);
        assert!(registry.verify_invariants());
    }

    #[test]
    fn test_clear_and_drain_orphans() {
        let mut registry = IncrementalCheckpointRegistry::new(5);
        registry.register_checkpoint(1, 100, vec![1, 2]);
        registry.register_checkpoint(2, 200, vec![2, 3]);

        let orphans = registry.clear();
        assert_eq!(orphans, vec![1, 2, 3]);
        assert!(registry.is_empty());
        assert_eq!(registry.tracked_sstable_count(), 0);
        assert_eq!(registry.ref_count(1), 0);
        assert_eq!(registry.ref_count(2), 0);
        assert_eq!(registry.ref_count(3), 0);
        assert!(registry.verify_invariants());
    }
}
