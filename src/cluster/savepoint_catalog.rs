//! Savepoint Catalog and State Lineage Management for Stream Engine.
//!
//! Provides enterprise-grade checkpoint cataloging, incremental state block
//! reference tracking (SharedStateRegistry pattern modeled after RocksDB/Apache Flink),
//! cross-cluster state portability manifests, point-in-time recovery indexing,
//! and structural diffing between savepoints.

use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};

/// Deterministic 64-bit FNV-1a hash algorithm for state integrity validation.
fn fnv1a_hash(data: &[u8]) -> u64 {
    let mut hash = 0xcbf29ce484222325u64;
    for &byte in data {
        hash ^= byte as u64;
        hash = hash.wrapping_mul(0x100000001b3u64);
    }
    hash
}

/// Category and operational purpose of a savepoint or checkpoint.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum SavepointKind {
    /// Periodic incremental or full state snapshot triggered by the scheduler.
    PeriodicCheckpoint,
    /// User-initiated point-in-time snapshot, retained until explicit deletion.
    ManualSavepoint,
    /// Coordinated topology/application upgrade snapshot before pipeline migration.
    UpgradeSavepoint,
}

/// Represents a reference-counted immutable state block (e.g., an SSTable file
/// in an incremental RocksDB state backend shared across checkpoint generations).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SharedStateHandle {
    /// Globally unique identifier for this physical block (e.g., content hash or UUID).
    pub block_id: String,
    /// Storage path or URI where the SSTable or blob is persisted.
    pub sstable_path: String,
    /// Total size in bytes of this state block.
    pub size_bytes: u64,
    /// Current count of active savepoints referencing this block.
    pub reference_count: usize,
    /// Creation timestamp in milliseconds since epoch.
    pub created_at_ms: u64,
}

impl SharedStateHandle {
    /// Creates a new unreferenced state block handle.
    pub fn new(
        block_id: String,
        sstable_path: String,
        size_bytes: u64,
        created_at_ms: u64,
    ) -> Self {
        Self {
            block_id,
            sstable_path,
            size_bytes,
            reference_count: 0,
            created_at_ms,
        }
    }
}

/// Registry managing physical shared state blocks across multiple incremental checkpoints.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct StateBlockRegistry {
    blocks: HashMap<String, SharedStateHandle>,
}

impl StateBlockRegistry {
    /// Initializes an empty state block registry.
    pub fn new() -> Self {
        Self {
            blocks: HashMap::new(),
        }
    }

    /// Registers a state block into the registry if not already present.
    pub fn register_block(
        &mut self,
        block_id: String,
        sstable_path: String,
        size_bytes: u64,
        timestamp_ms: u64,
    ) {
        self.blocks.entry(block_id.clone()).or_insert_with(|| {
            SharedStateHandle::new(block_id, sstable_path, size_bytes, timestamp_ms)
        });
    }

    /// Increments the reference count of a state block.
    pub fn inc_ref(&mut self, block_id: &str) -> Result<usize, String> {
        let handle = self
            .blocks
            .get_mut(block_id)
            .ok_or_else(|| format!("State block '{}' not found in registry", block_id))?;
        handle.reference_count = handle.reference_count.saturating_add(1);
        Ok(handle.reference_count)
    }

    /// Decrements the reference count of a state block.
    pub fn dec_ref(&mut self, block_id: &str) -> Result<usize, String> {
        let handle = self
            .blocks
            .get_mut(block_id)
            .ok_or_else(|| format!("State block '{}' not found in registry", block_id))?;
        if handle.reference_count == 0 {
            return Err(format!(
                "Reference count underflow for block '{}'",
                block_id
            ));
        }
        handle.reference_count -= 1;
        Ok(handle.reference_count)
    }

    /// Returns the current reference count of a given state block.
    pub fn get_ref_count(&self, block_id: &str) -> Option<usize> {
        self.blocks.get(block_id).map(|b| b.reference_count)
    }

    /// Returns a reference to a registered block handle.
    pub fn get_block(&self, block_id: &str) -> Option<&SharedStateHandle> {
        self.blocks.get(block_id)
    }

    /// Reclaims and extracts all blocks with a reference count of zero (orphan blocks).
    pub fn garbage_collect_orphan_blocks(&mut self) -> Vec<SharedStateHandle> {
        let mut orphans = Vec::new();
        let orphan_ids: Vec<String> = self
            .blocks
            .iter()
            .filter(|(_, handle)| handle.reference_count == 0)
            .map(|(id, _)| id.clone())
            .collect();

        for id in orphan_ids {
            if let Some(handle) = self.blocks.remove(&id) {
                orphans.push(handle);
            }
        }
        orphans
    }

    /// Computes the aggregate storage size of all tracked state blocks.
    pub fn total_shared_bytes(&self) -> u64 {
        self.blocks.values().map(|b| b.size_bytes).sum()
    }

    /// Returns the number of distinct physical blocks registered.
    pub fn block_count(&self) -> usize {
        self.blocks.len()
    }
}

/// Metadata and storage references describing a single savepoint or checkpoint.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SavepointEntry {
    /// Unique identifier of the savepoint.
    pub savepoint_id: u64,
    /// Job ID owning this savepoint.
    pub job_id: String,
    /// Checkpoint category.
    pub kind: SavepointKind,
    /// Epoch timestamp when the savepoint completed.
    pub timestamp_ms: u64,
    /// Identifier of the immediate predecessor checkpoint, forming the lineage tree.
    pub parent_savepoint_id: Option<u64>,
    /// Cryptographic or algorithmic checksum verifying entry integrity.
    pub state_checksum: u64,
    /// Root storage directory or object store path.
    pub storage_location: String,
    /// Map from operator identifier to state size in bytes.
    pub operator_state_sizes: HashMap<String, u64>,
    /// Map from operator identifier to total partitioned keys tracked.
    pub operator_key_counts: HashMap<String, u64>,
    /// Identifiers of incremental shared state blocks referenced by this savepoint.
    pub shared_block_ids: Vec<String>,
    /// Flag indicating whether the savepoint is pinned against retention purging.
    pub is_pinned: bool,
}

impl SavepointEntry {
    /// Computes total state size across all operators.
    pub fn total_size_bytes(&self) -> u64 {
        self.operator_state_sizes.values().sum()
    }

    /// Computes total key count across all operators.
    pub fn total_key_count(&self) -> u64 {
        self.operator_key_counts.values().sum()
    }

    /// Checks if a specific operator is present in the savepoint metadata.
    pub fn has_operator(&self, operator_id: &str) -> bool {
        self.operator_state_sizes.contains_key(operator_id)
    }
}

/// Policy governing automated savepoint retention and pruning.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RetentionPolicy {
    /// Maximum number of periodic checkpoints kept per job.
    pub max_periodic_checkpoints: usize,
    /// Whether manual and upgrade savepoints are exempt from automated purging.
    pub retain_manual_savepoints: bool,
    /// Maximum age in milliseconds before unpinned checkpoints are purged.
    pub max_age_ms: Option<u64>,
}

impl Default for RetentionPolicy {
    fn default() -> Self {
        Self {
            max_periodic_checkpoints: 5,
            retain_manual_savepoints: true,
            max_age_ms: None,
        }
    }
}

/// Portable state bundle for migrating execution state between heterogeneous clusters.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CrossClusterManifest {
    /// Identifier of the origin cluster that produced the savepoint.
    pub source_cluster_id: String,
    /// Engine semantic version string of the producer.
    pub engine_version: String,
    /// Unix timestamp when the manifest was exported.
    pub exported_at_ms: u64,
    /// Checkpoint metadata entry.
    pub savepoint: SavepointEntry,
    /// Complete set of shared state block handles needed to materialize this state.
    pub shared_blocks: Vec<SharedStateHandle>,
    /// Expected operator topology specifications (operator_id -> schema/type descriptor).
    pub operator_topologies: HashMap<String, String>,
}

/// Detailed structural delta between two savepoints in a lineage or across runs.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SavepointDiff {
    /// Base savepoint ID.
    pub source_savepoint_id: u64,
    /// Target savepoint ID being compared against base.
    pub target_savepoint_id: u64,
    /// Operator IDs present in target but absent in source.
    pub added_operators: HashSet<String>,
    /// Operator IDs present in source but absent in target.
    pub removed_operators: HashSet<String>,
    /// Operator IDs present in both where size or key counts differ.
    pub modified_operators: HashSet<String>,
    /// Net change in state bytes per operator (target - source).
    pub byte_growth_by_operator: HashMap<String, i64>,
    /// Net change in key counts per operator (target - source).
    pub key_delta_by_operator: HashMap<String, i64>,
    /// Number of shared state blocks present in both savepoints.
    pub shared_blocks_reused: usize,
    /// Number of shared state blocks newly introduced in the target savepoint.
    pub shared_blocks_added: usize,
    /// Number of shared state blocks present in source but dropped in target.
    pub shared_blocks_dropped: usize,
    /// Net total state byte difference across all operators (target - source).
    pub total_byte_delta: i64,
}

/// Catalog orchestrating savepoint lifecycle, retention, block deduplication,
/// lineage graph traversal, and cross-cluster mobility.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SavepointCatalog {
    savepoints: HashMap<u64, SavepointEntry>,
    job_savepoints: HashMap<String, Vec<u64>>,
    block_registry: StateBlockRegistry,
    retention_policy: RetentionPolicy,
}

impl SavepointCatalog {
    /// Initializes a new catalog with the specified retention policy.
    pub fn new(retention_policy: RetentionPolicy) -> Self {
        Self {
            savepoints: HashMap::new(),
            job_savepoints: HashMap::new(),
            block_registry: StateBlockRegistry::new(),
            retention_policy,
        }
    }

    /// Read-only reference to the internal shared state block registry.
    pub fn block_registry(&self) -> &StateBlockRegistry {
        &self.block_registry
    }

    /// Mutable reference to the internal shared state block registry.
    pub fn block_registry_mut(&mut self) -> &mut StateBlockRegistry {
        &mut self.block_registry
    }

    /// Read-only reference to active retention policy.
    pub fn retention_policy(&self) -> &RetentionPolicy {
        &self.retention_policy
    }

    /// Updates the retention policy for subsequent enforcement runs.
    pub fn set_retention_policy(&mut self, policy: RetentionPolicy) {
        self.retention_policy = policy;
    }

    /// Total count of registered savepoints across all jobs.
    pub fn total_savepoints_count(&self) -> usize {
        self.savepoints.len()
    }

    /// Lists distinct job IDs currently tracked in the catalog.
    pub fn list_jobs(&self) -> Vec<String> {
        let mut jobs: Vec<String> = self.job_savepoints.keys().cloned().collect();
        jobs.sort();
        jobs
    }

    /// Calculates deterministic FNV-1a state checksum for a savepoint entry.
    pub fn calculate_entry_checksum(entry: &SavepointEntry) -> u64 {
        let mut data = Vec::with_capacity(256);
        data.extend_from_slice(&entry.savepoint_id.to_le_bytes());
        data.extend_from_slice(entry.job_id.as_bytes());
        data.push(match entry.kind {
            SavepointKind::PeriodicCheckpoint => 1,
            SavepointKind::ManualSavepoint => 2,
            SavepointKind::UpgradeSavepoint => 3,
        });
        data.extend_from_slice(&entry.timestamp_ms.to_le_bytes());
        if let Some(parent) = entry.parent_savepoint_id {
            data.extend_from_slice(&parent.to_le_bytes());
        } else {
            data.extend_from_slice(&0u64.to_le_bytes());
        }
        data.extend_from_slice(entry.storage_location.as_bytes());

        let mut op_keys: Vec<&String> = entry.operator_state_sizes.keys().collect();
        op_keys.sort();
        for op in op_keys {
            data.extend_from_slice(op.as_bytes());
            let size = entry.operator_state_sizes.get(op).copied().unwrap_or(0);
            data.extend_from_slice(&size.to_le_bytes());
            let count = entry.operator_key_counts.get(op).copied().unwrap_or(0);
            data.extend_from_slice(&count.to_le_bytes());
        }
        for block in &entry.shared_block_ids {
            data.extend_from_slice(block.as_bytes());
        }
        fnv1a_hash(&data)
    }

    /// Registers a new savepoint into the catalog, automatically binding shared blocks.
    pub fn register(&mut self, mut entry: SavepointEntry) -> Result<u64, String> {
        if self.savepoints.contains_key(&entry.savepoint_id) {
            return Err(format!(
                "Savepoint with ID {} is already registered",
                entry.savepoint_id
            ));
        }

        if entry.state_checksum == 0 {
            entry.state_checksum = Self::calculate_entry_checksum(&entry);
        }

        for block_id in &entry.shared_block_ids {
            if self.block_registry.get_block(block_id).is_none() {
                let default_path = format!("{}/blocks/{}.sst", entry.storage_location, block_id);
                self.block_registry.register_block(
                    block_id.clone(),
                    default_path,
                    0,
                    entry.timestamp_ms,
                );
            }
            let _ = self.block_registry.inc_ref(block_id);
        }

        let id = entry.savepoint_id;
        let job_id = entry.job_id.clone();

        self.savepoints.insert(id, entry);
        self.job_savepoints.entry(job_id).or_default().push(id);

        Ok(id)
    }

    /// Pins a savepoint to prevent automated retention pruning.
    pub fn pin(&mut self, savepoint_id: u64) -> Result<(), String> {
        let entry = self
            .savepoints
            .get_mut(&savepoint_id)
            .ok_or_else(|| format!("Savepoint {} not found", savepoint_id))?;
        entry.is_pinned = true;
        Ok(())
    }

    /// Unpins a savepoint, restoring eligibility for retention policy pruning.
    pub fn unpin(&mut self, savepoint_id: u64) -> Result<(), String> {
        let entry = self
            .savepoints
            .get_mut(&savepoint_id)
            .ok_or_else(|| format!("Savepoint {} not found", savepoint_id))?;
        entry.is_pinned = false;
        Ok(())
    }

    /// Retrieves an immutable reference to a registered savepoint.
    pub fn get(&self, savepoint_id: u64) -> Option<&SavepointEntry> {
        self.savepoints.get(&savepoint_id)
    }

    /// Retrieves a mutable reference to a registered savepoint.
    pub fn get_mut(&mut self, savepoint_id: u64) -> Option<&mut SavepointEntry> {
        self.savepoints.get_mut(&savepoint_id)
    }

    /// Retrieves the most recent savepoint registered for a specific job.
    pub fn latest_for_job(&self, job_id: &str) -> Option<&SavepointEntry> {
        let ids = self.job_savepoints.get(job_id)?;
        ids.iter()
            .filter_map(|id| self.savepoints.get(id))
            .max_by_key(|sp| (sp.timestamp_ms, sp.savepoint_id))
    }

    /// Computes the expected checksum for a registered savepoint.
    pub fn compute_checksum(&self, savepoint_id: u64) -> Option<u64> {
        self.savepoints
            .get(&savepoint_id)
            .map(Self::calculate_entry_checksum)
    }

    /// Verifies the cryptographic/algorithmic integrity of a registered savepoint.
    pub fn verify_integrity(&self, savepoint_id: u64) -> Result<bool, String> {
        let entry = self
            .savepoints
            .get(&savepoint_id)
            .ok_or_else(|| format!("Savepoint {} not found", savepoint_id))?;
        let expected = Self::calculate_entry_checksum(entry);
        Ok(entry.state_checksum == expected)
    }

    /// Traverses the lineage path from a leaf savepoint backwards to the root ancestor.
    pub fn lineage(&self, savepoint_id: u64) -> Result<Vec<&SavepointEntry>, String> {
        let mut chain = Vec::new();
        let mut visited = HashSet::new();
        let mut current_id = Some(savepoint_id);

        while let Some(id) = current_id {
            if !visited.insert(id) {
                return Err(format!("Cycle detected in savepoint lineage at {}", id));
            }
            let entry = self
                .savepoints
                .get(&id)
                .ok_or_else(|| format!("Savepoint {} not found in catalog", id))?;
            chain.push(entry);
            current_id = entry.parent_savepoint_id;
        }

        Ok(chain)
    }

    /// Enforces the retention policy for a job, pruning expired and excess checkpoints.
    pub fn enforce_retention(&mut self, job_id: &str, current_time_ms: u64) -> Vec<u64> {
        let savepoint_ids = match self.job_savepoints.get(job_id) {
            Some(ids) => ids.clone(),
            None => return Vec::new(),
        };

        let mut to_prune = Vec::new();
        let mut periodic_unpinned = Vec::new();

        for &id in &savepoint_ids {
            if let Some(entry) = self.savepoints.get(&id) {
                if entry.is_pinned {
                    continue;
                }

                if let Some(max_age) = self.retention_policy.max_age_ms {
                    if current_time_ms.saturating_sub(entry.timestamp_ms) > max_age {
                        to_prune.push(id);
                        continue;
                    }
                }

                if entry.kind == SavepointKind::PeriodicCheckpoint {
                    periodic_unpinned.push((id, entry.timestamp_ms));
                } else if !self.retention_policy.retain_manual_savepoints {
                    to_prune.push(id);
                }
            }
        }

        if periodic_unpinned.len() > self.retention_policy.max_periodic_checkpoints {
            periodic_unpinned.sort_by_key(|&(_, ts)| ts);
            let excess_count =
                periodic_unpinned.len() - self.retention_policy.max_periodic_checkpoints;
            for (id, _) in periodic_unpinned.into_iter().take(excess_count) {
                if !to_prune.contains(&id) {
                    to_prune.push(id);
                }
            }
        }

        for &id in &to_prune {
            if let Some(removed_entry) = self.savepoints.remove(&id) {
                for block_id in &removed_entry.shared_block_ids {
                    let _ = self.block_registry.dec_ref(block_id);
                }
            }
        }

        if let Some(ids) = self.job_savepoints.get_mut(job_id) {
            ids.retain(|id| !to_prune.contains(id));
        }

        to_prune
    }

    /// Finds the closest savepoint for a job created at or prior to target_timestamp_ms.
    pub fn find_closest_before_timestamp(
        &self,
        job_id: &str,
        target_timestamp_ms: u64,
    ) -> Option<&SavepointEntry> {
        let ids = self.job_savepoints.get(job_id)?;
        ids.iter()
            .filter_map(|id| self.savepoints.get(id))
            .filter(|sp| sp.timestamp_ms <= target_timestamp_ms)
            .max_by_key(|sp| (sp.timestamp_ms, sp.savepoint_id))
    }

    /// Identifies the closest common ancestor between two savepoints in a lineage tree.
    pub fn find_common_ancestor(
        &self,
        savepoint_a_id: u64,
        savepoint_b_id: u64,
    ) -> Result<Option<&SavepointEntry>, String> {
        let lineage_a = self.lineage(savepoint_a_id)?;
        let lineage_b = self.lineage(savepoint_b_id)?;

        let a_ids: HashSet<u64> = lineage_a.iter().map(|e| e.savepoint_id).collect();
        for b_entry in lineage_b {
            if a_ids.contains(&b_entry.savepoint_id) {
                return Ok(Some(b_entry));
            }
        }
        Ok(None)
    }

    /// Computes structural and physical differences between two savepoints.
    pub fn diff_savepoints(&self, source_id: u64, target_id: u64) -> Result<SavepointDiff, String> {
        let source = self
            .get(source_id)
            .ok_or_else(|| format!("Source savepoint {} not found", source_id))?;
        let target = self
            .get(target_id)
            .ok_or_else(|| format!("Target savepoint {} not found", target_id))?;

        let src_ops: HashSet<String> = source.operator_state_sizes.keys().cloned().collect();
        let tgt_ops: HashSet<String> = target.operator_state_sizes.keys().cloned().collect();

        let added_operators: HashSet<String> = tgt_ops.difference(&src_ops).cloned().collect();
        let removed_operators: HashSet<String> = src_ops.difference(&tgt_ops).cloned().collect();
        let mut modified_operators = HashSet::new();
        let mut byte_growth = HashMap::new();
        let mut key_delta = HashMap::new();

        let all_ops: HashSet<String> = src_ops.union(&tgt_ops).cloned().collect();
        for op in all_ops {
            let src_size = source.operator_state_sizes.get(&op).copied().unwrap_or(0);
            let tgt_size = target.operator_state_sizes.get(&op).copied().unwrap_or(0);
            let diff_bytes = (tgt_size as i64) - (src_size as i64);
            byte_growth.insert(op.clone(), diff_bytes);

            let src_keys = source.operator_key_counts.get(&op).copied().unwrap_or(0);
            let tgt_keys = target.operator_key_counts.get(&op).copied().unwrap_or(0);
            let diff_keys = (tgt_keys as i64) - (src_keys as i64);
            key_delta.insert(op.clone(), diff_keys);

            if src_ops.contains(&op) && tgt_ops.contains(&op) && (diff_bytes != 0 || diff_keys != 0)
            {
                modified_operators.insert(op);
            }
        }

        let src_blocks: HashSet<&String> = source.shared_block_ids.iter().collect();
        let tgt_blocks: HashSet<&String> = target.shared_block_ids.iter().collect();

        let shared_blocks_reused = src_blocks.intersection(&tgt_blocks).count();
        let shared_blocks_added = tgt_blocks.difference(&src_blocks).count();
        let shared_blocks_dropped = src_blocks.difference(&tgt_blocks).count();
        let total_byte_delta =
            (target.total_size_bytes() as i64) - (source.total_size_bytes() as i64);

        Ok(SavepointDiff {
            source_savepoint_id: source_id,
            target_savepoint_id: target_id,
            added_operators,
            removed_operators,
            modified_operators,
            byte_growth_by_operator: byte_growth,
            key_delta_by_operator: key_delta,
            shared_blocks_reused,
            shared_blocks_added,
            shared_blocks_dropped,
            total_byte_delta,
        })
    }

    /// Exports a self-contained portable manifest for cross-cluster migration.
    pub fn export_manifest(
        &self,
        savepoint_id: u64,
        source_cluster_id: &str,
        engine_version: &str,
        operator_topologies: HashMap<String, String>,
    ) -> Result<CrossClusterManifest, String> {
        let savepoint = self
            .get(savepoint_id)
            .cloned()
            .ok_or_else(|| format!("Savepoint {} not found", savepoint_id))?;

        let mut shared_blocks = Vec::new();
        for block_id in &savepoint.shared_block_ids {
            if let Some(block) = self.block_registry.get_block(block_id) {
                shared_blocks.push(block.clone());
            }
        }

        Ok(CrossClusterManifest {
            source_cluster_id: source_cluster_id.to_string(),
            engine_version: engine_version.to_string(),
            exported_at_ms: savepoint.timestamp_ms,
            savepoint,
            shared_blocks,
            operator_topologies,
        })
    }

    /// Validates topology schema compatibility between exported manifest and target cluster.
    pub fn validate_topology_compatibility(
        manifest: &CrossClusterManifest,
        target_topologies: &HashMap<String, String>,
    ) -> Result<(), String> {
        for (op_id, expected_type) in &manifest.operator_topologies {
            match target_topologies.get(op_id) {
                Some(target_type) if target_type == expected_type => {}
                Some(mismatched_type) => {
                    return Err(format!(
                        "Topology mismatch for operator '{}': expected '{}', found '{}'",
                        op_id, expected_type, mismatched_type
                    ));
                }
                None => {
                    return Err(format!(
                        "Target cluster lacks required operator '{}' of type '{}'",
                        op_id, expected_type
                    ));
                }
            }
        }
        Ok(())
    }

    /// Imports a cross-cluster manifest into this catalog, binding shared blocks.
    pub fn import_manifest(
        &mut self,
        manifest: CrossClusterManifest,
        target_topologies: &HashMap<String, String>,
    ) -> Result<u64, String> {
        Self::validate_topology_compatibility(&manifest, target_topologies)?;

        for block in manifest.shared_blocks {
            self.block_registry.register_block(
                block.block_id,
                block.sstable_path,
                block.size_bytes,
                block.created_at_ms,
            );
        }

        self.register(manifest.savepoint)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn create_test_savepoint(
        id: u64,
        job_id: &str,
        kind: SavepointKind,
        ts: u64,
        parent: Option<u64>,
    ) -> SavepointEntry {
        let mut sizes = HashMap::new();
        sizes.insert("source_reader".to_string(), 1024);
        sizes.insert("window_agg".to_string(), 2048);

        let mut counts = HashMap::new();
        counts.insert("source_reader".to_string(), 100);
        counts.insert("window_agg".to_string(), 500);

        SavepointEntry {
            savepoint_id: id,
            job_id: job_id.to_string(),
            kind,
            timestamp_ms: ts,
            parent_savepoint_id: parent,
            state_checksum: 0,
            storage_location: "/var/data/checkpoints".to_string(),
            operator_state_sizes: sizes,
            operator_key_counts: counts,
            shared_block_ids: Vec::new(),
            is_pinned: false,
        }
    }

    #[test]
    fn test_savepoint_basic_registration_and_get() {
        let mut catalog = SavepointCatalog::new(RetentionPolicy::default());
        let sp = create_test_savepoint(
            101,
            "job_alpha",
            SavepointKind::PeriodicCheckpoint,
            1000,
            None,
        );

        let res = catalog.register(sp);
        assert!(res.is_ok());
        assert_eq!(catalog.total_savepoints_count(), 1);

        let retrieved = catalog.get(101).expect("Savepoint 101 should exist");
        assert_eq!(retrieved.job_id, "job_alpha");
        assert_eq!(retrieved.total_size_bytes(), 3072);
        assert_eq!(retrieved.total_key_count(), 600);
        assert!(retrieved.has_operator("window_agg"));
        assert!(!retrieved.has_operator("non_existent"));

        let duplicate = create_test_savepoint(
            101,
            "job_alpha",
            SavepointKind::PeriodicCheckpoint,
            1001,
            None,
        );
        assert!(catalog.register(duplicate).is_err());
    }

    #[test]
    fn test_savepoint_checksum_and_integrity_verification() {
        let mut catalog = SavepointCatalog::new(RetentionPolicy::default());
        let sp = create_test_savepoint(201, "job_beta", SavepointKind::ManualSavepoint, 5000, None);

        catalog.register(sp).unwrap();
        assert!(catalog.verify_integrity(201).unwrap());

        let sp_mut = catalog.get_mut(201).unwrap();
        sp_mut.state_checksum = 123456789; // Corrupt checksum
        assert!(!catalog.verify_integrity(201).unwrap());
    }

    #[test]
    fn test_shared_state_handle_inc_and_dec_ref() {
        let mut registry = StateBlockRegistry::new();
        registry.register_block(
            "sstable_001.sst".to_string(),
            "/data/sstable_001.sst".to_string(),
            4096,
            1000,
        );

        assert_eq!(registry.get_ref_count("sstable_001.sst"), Some(0));
        assert_eq!(registry.inc_ref("sstable_001.sst").unwrap(), 1);
        assert_eq!(registry.inc_ref("sstable_001.sst").unwrap(), 2);
        assert_eq!(registry.dec_ref("sstable_001.sst").unwrap(), 1);
        assert_eq!(registry.dec_ref("sstable_001.sst").unwrap(), 0);

        assert!(registry.dec_ref("sstable_001.sst").is_err());
        assert!(registry.inc_ref("unknown_block.sst").is_err());
    }

    #[test]
    fn test_state_block_registry_garbage_collect_orphans() {
        let mut registry = StateBlockRegistry::new();
        registry.register_block("b1".to_string(), "/b1".to_string(), 100, 10);
        registry.register_block("b2".to_string(), "/b2".to_string(), 200, 20);
        registry.register_block("b3".to_string(), "/b3".to_string(), 300, 30);

        registry.inc_ref("b1").unwrap();
        registry.inc_ref("b2").unwrap();
        registry.dec_ref("b1").unwrap(); // b1 now ref 0

        assert_eq!(registry.total_shared_bytes(), 600);
        let orphans = registry.garbage_collect_orphan_blocks();

        assert_eq!(orphans.len(), 2);
        let orphan_ids: HashSet<String> = orphans.into_iter().map(|o| o.block_id).collect();
        assert!(orphan_ids.contains("b1"));
        assert!(orphan_ids.contains("b3"));
        assert_eq!(registry.block_count(), 1);
        assert!(registry.get_block("b2").is_some());
    }

    #[test]
    fn test_savepoint_retention_periodic_enforcement() {
        let policy = RetentionPolicy {
            max_periodic_checkpoints: 2,
            retain_manual_savepoints: true,
            max_age_ms: None,
        };
        let mut catalog = SavepointCatalog::new(policy);

        let sp1 = create_test_savepoint(1, "job1", SavepointKind::PeriodicCheckpoint, 100, None);
        let sp2 = create_test_savepoint(2, "job1", SavepointKind::PeriodicCheckpoint, 200, Some(1));
        let sp3 = create_test_savepoint(3, "job1", SavepointKind::PeriodicCheckpoint, 300, Some(2));

        catalog.register(sp1).unwrap();
        catalog.register(sp2).unwrap();
        catalog.register(sp3).unwrap();

        let pruned = catalog.enforce_retention("job1", 400);
        assert_eq!(pruned, vec![1]);
        assert!(catalog.get(1).is_none());
        assert!(catalog.get(2).is_some());
        assert!(catalog.get(3).is_some());
    }

    #[test]
    fn test_savepoint_pin_prevents_retention_deletion() {
        let policy = RetentionPolicy {
            max_periodic_checkpoints: 1,
            retain_manual_savepoints: true,
            max_age_ms: None,
        };
        let mut catalog = SavepointCatalog::new(policy);

        let sp1 = create_test_savepoint(1, "job1", SavepointKind::PeriodicCheckpoint, 100, None);
        let sp2 = create_test_savepoint(2, "job1", SavepointKind::PeriodicCheckpoint, 200, Some(1));

        catalog.register(sp1).unwrap();
        catalog.register(sp2).unwrap();

        catalog.pin(1).unwrap();
        let pruned = catalog.enforce_retention("job1", 300);

        assert!(pruned.is_empty());
        assert!(catalog.get(1).is_some());
        assert!(catalog.get(2).is_some());

        catalog.unpin(1).unwrap();
        let pruned_after_unpin = catalog.enforce_retention("job1", 300);
        assert_eq!(pruned_after_unpin, vec![1]);
        assert!(catalog.get(1).is_none());
    }

    #[test]
    fn test_savepoint_lineage_resolution() {
        let mut catalog = SavepointCatalog::new(RetentionPolicy::default());

        let sp1 = create_test_savepoint(10, "job1", SavepointKind::PeriodicCheckpoint, 1000, None);
        let sp2 = create_test_savepoint(
            20,
            "job1",
            SavepointKind::PeriodicCheckpoint,
            2000,
            Some(10),
        );
        let sp3 = create_test_savepoint(
            30,
            "job1",
            SavepointKind::PeriodicCheckpoint,
            3000,
            Some(20),
        );

        catalog.register(sp1).unwrap();
        catalog.register(sp2).unwrap();
        catalog.register(sp3).unwrap();

        let chain = catalog.lineage(30).unwrap();
        let chain_ids: Vec<u64> = chain.iter().map(|s| s.savepoint_id).collect();
        assert_eq!(chain_ids, vec![30, 20, 10]);

        assert!(catalog.lineage(999).is_err());
    }

    #[test]
    fn test_find_closest_before_timestamp_point_in_time() {
        let mut catalog = SavepointCatalog::new(RetentionPolicy::default());

        let sp1 = create_test_savepoint(
            1,
            "stream_job",
            SavepointKind::PeriodicCheckpoint,
            1000,
            None,
        );
        let sp2 = create_test_savepoint(
            2,
            "stream_job",
            SavepointKind::PeriodicCheckpoint,
            2000,
            Some(1),
        );
        let sp3 = create_test_savepoint(
            3,
            "stream_job",
            SavepointKind::PeriodicCheckpoint,
            3000,
            Some(2),
        );

        catalog.register(sp1).unwrap();
        catalog.register(sp2).unwrap();
        catalog.register(sp3).unwrap();

        let target = catalog.find_closest_before_timestamp("stream_job", 2500);
        assert_eq!(target.map(|s| s.savepoint_id), Some(2));

        let exact = catalog.find_closest_before_timestamp("stream_job", 1000);
        assert_eq!(exact.map(|s| s.savepoint_id), Some(1));

        let too_early = catalog.find_closest_before_timestamp("stream_job", 500);
        assert!(too_early.is_none());
    }

    #[test]
    fn test_find_common_ancestor_in_branching_lineage() {
        let mut catalog = SavepointCatalog::new(RetentionPolicy::default());

        // Lineage tree:
        //       root (1)
        //          |
        //       fork (2)
        //       /      \
        // branch_a(3)  branch_b(4)
        let root = create_test_savepoint(1, "job", SavepointKind::ManualSavepoint, 100, None);
        let fork = create_test_savepoint(2, "job", SavepointKind::ManualSavepoint, 200, Some(1));
        let branch_a =
            create_test_savepoint(3, "job", SavepointKind::ManualSavepoint, 300, Some(2));
        let branch_b =
            create_test_savepoint(4, "job", SavepointKind::ManualSavepoint, 350, Some(2));

        catalog.register(root).unwrap();
        catalog.register(fork).unwrap();
        catalog.register(branch_a).unwrap();
        catalog.register(branch_b).unwrap();

        let ancestor = catalog.find_common_ancestor(3, 4).unwrap();
        assert_eq!(ancestor.map(|s| s.savepoint_id), Some(2));
    }

    #[test]
    fn test_find_common_ancestor_no_ancestor_different_jobs() {
        let mut catalog = SavepointCatalog::new(RetentionPolicy::default());

        let sp_job1 = create_test_savepoint(100, "job1", SavepointKind::ManualSavepoint, 100, None);
        let sp_job2 = create_test_savepoint(200, "job2", SavepointKind::ManualSavepoint, 200, None);

        catalog.register(sp_job1).unwrap();
        catalog.register(sp_job2).unwrap();

        let ancestor = catalog.find_common_ancestor(100, 200).unwrap();
        assert!(ancestor.is_none());
    }

    #[test]
    fn test_savepoint_diff_structural_changes() {
        let mut catalog = SavepointCatalog::new(RetentionPolicy::default());

        let mut sp1 = create_test_savepoint(1, "job", SavepointKind::PeriodicCheckpoint, 100, None);
        let mut sp2 =
            create_test_savepoint(2, "job", SavepointKind::PeriodicCheckpoint, 200, Some(1));

        sp1.operator_state_sizes.clear();
        sp1.operator_state_sizes
            .insert("filter_op".to_string(), 100);
        sp1.operator_state_sizes
            .insert("shared_op".to_string(), 200);

        sp2.operator_state_sizes.clear();
        sp2.operator_state_sizes
            .insert("shared_op".to_string(), 350);
        sp2.operator_state_sizes.insert("sink_op".to_string(), 500);

        catalog.register(sp1).unwrap();
        catalog.register(sp2).unwrap();

        let diff = catalog.diff_savepoints(1, 2).unwrap();

        assert!(diff.added_operators.contains("sink_op"));
        assert!(diff.removed_operators.contains("filter_op"));
        assert!(diff.modified_operators.contains("shared_op"));
        assert_eq!(diff.byte_growth_by_operator.get("shared_op"), Some(&150));
        assert_eq!(diff.byte_growth_by_operator.get("sink_op"), Some(&500));
        assert_eq!(diff.byte_growth_by_operator.get("filter_op"), Some(&-100));
        assert_eq!(diff.total_byte_delta, 550);
    }

    #[test]
    fn test_savepoint_diff_shared_blocks_and_bytes() {
        let mut catalog = SavepointCatalog::new(RetentionPolicy::default());

        let mut sp1 = create_test_savepoint(1, "job", SavepointKind::PeriodicCheckpoint, 100, None);
        let mut sp2 =
            create_test_savepoint(2, "job", SavepointKind::PeriodicCheckpoint, 200, Some(1));

        sp1.shared_block_ids = vec!["block_A".to_string(), "block_B".to_string()];
        sp2.shared_block_ids = vec!["block_B".to_string(), "block_C".to_string()];

        catalog.register(sp1).unwrap();
        catalog.register(sp2).unwrap();

        let diff = catalog.diff_savepoints(1, 2).unwrap();
        assert_eq!(diff.shared_blocks_reused, 1);
        assert_eq!(diff.shared_blocks_added, 1);
        assert_eq!(diff.shared_blocks_dropped, 1);
    }

    #[test]
    fn test_cross_cluster_manifest_export_and_import() {
        let mut catalog_a = SavepointCatalog::new(RetentionPolicy::default());
        catalog_a.block_registry_mut().register_block(
            "blk_101".to_string(),
            "/storage/blk_101.sst".to_string(),
            8192,
            500,
        );

        let mut sp = create_test_savepoint(
            1,
            "job_migration",
            SavepointKind::UpgradeSavepoint,
            1000,
            None,
        );
        sp.shared_block_ids.push("blk_101".to_string());
        catalog_a.register(sp).unwrap();

        let mut topologies = HashMap::new();
        topologies.insert(
            "source_reader".to_string(),
            "KafkaSourceReaderV2".to_string(),
        );
        topologies.insert("window_agg".to_string(), "TumblingWindowAggV1".to_string());

        let manifest = catalog_a
            .export_manifest(1, "cluster_us_east", "1.4.0", topologies.clone())
            .unwrap();

        assert_eq!(manifest.source_cluster_id, "cluster_us_east");
        assert_eq!(manifest.shared_blocks.len(), 1);

        let mut catalog_b = SavepointCatalog::new(RetentionPolicy::default());
        let imported_id = catalog_b.import_manifest(manifest, &topologies).unwrap();

        assert_eq!(imported_id, 1);
        let imported_sp = catalog_b.get(1).unwrap();
        assert_eq!(imported_sp.kind, SavepointKind::UpgradeSavepoint);
        assert_eq!(catalog_b.block_registry().get_ref_count("blk_101"), Some(1));
    }

    #[test]
    fn test_cross_cluster_topology_validation_mismatch() {
        let mut catalog = SavepointCatalog::new(RetentionPolicy::default());
        let sp = create_test_savepoint(1, "job", SavepointKind::UpgradeSavepoint, 100, None);
        catalog.register(sp).unwrap();

        let mut source_topologies = HashMap::new();
        source_topologies.insert("operator_x".to_string(), "TypeV1".to_string());

        let manifest = catalog
            .export_manifest(1, "cluster_a", "1.0", source_topologies)
            .unwrap();

        let mut target_mismatched = HashMap::new();
        target_mismatched.insert("operator_x".to_string(), "TypeV2".to_string());

        let mut catalog_target = SavepointCatalog::new(RetentionPolicy::default());
        let res = catalog_target.import_manifest(manifest, &target_mismatched);
        assert!(res.is_err());
        assert!(res.unwrap_err().contains("Topology mismatch"));
    }
}
