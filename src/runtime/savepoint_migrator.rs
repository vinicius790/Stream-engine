//! Production-grade savepoint migration engine for stateful streaming topology evolution.
//!
//! Provides deterministic key-group redistribution across arbitrary parallelism boundaries,
//! multi-hop shortest-path schema migration chains via directed graph BFS traversal,
//! topology evolution validation against operator UIDs, non-keyed operator state rebalancing
//! (EvenSplit and BroadcastReplica), and exhaustive post-migration invariant verification.

use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap, HashSet};

/// Error variants encountered during savepoint migration, validation, and redistribution.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum SavepointMigrationError {
    /// Parallelism configuration is invalid (must be >= 1).
    InvalidParallelism { parallelism: usize },
    /// Max parallelism configuration is invalid (must be >= 1).
    InvalidMaxParallelism { max_parallelism: usize },
    /// Desired parallelism exceeds configured max_parallelism.
    ParallelismExceedsMaxParallelism {
        parallelism: usize,
        max_parallelism: usize,
    },
    /// A key-group identifier in savepoint state exceeds max_parallelism.
    KeyGroupOutOfBounds {
        key_group_id: usize,
        max_parallelism: usize,
    },
    /// Duplicate key-group state blob detected across subtasks.
    DuplicateKeyGroup { key_group_id: usize },
    /// No viable transformation path found between schema versions in migration graph.
    NoMigrationPath { from: u32, to: u32 },
    /// Step upgrader transformation failure between schema versions.
    TransformationError { from: u32, to: u32, message: String },
    /// State blob schema version diverges from expected step input version.
    InconsistentBlobVersion {
        expected: u32,
        found: u32,
        blob_id: usize,
    },
    /// State exists in savepoint for operators not present in new execution graph.
    UnmappedOperatorState { unmapped: Vec<OperatorUid> },
    /// Required operator is absent in new topology definition.
    MissingRequiredOperator { uid: OperatorUid },
    /// Number of subtask slices does not match target parallelism.
    MismatchedSliceCount { expected: usize, found: usize },
    /// Subtask key group assignment range does not match computed deterministic boundaries.
    InvalidAssignedKeyGroupRange {
        subtask_index: usize,
        expected: (usize, usize),
        found: (usize, usize),
    },
    /// Key group state blob is assigned to a subtask outside its key-group range.
    KeyGroupAssignedToWrongSubtask {
        key_group_id: usize,
        subtask_index: usize,
        expected_range: (usize, usize),
    },
    /// Key groups present in previous savepoint are missing in restored topology.
    MissingKeyGroups { missing: Vec<usize> },
    /// Key groups appear in restored topology that were not present in savepoint.
    ExtraneousKeyGroups { extraneous: Vec<usize> },
    /// Total count of keys in state blobs violated conservation invariants.
    KeysConservationViolation { before: usize, after: usize },
}

impl std::fmt::Display for SavepointMigrationError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::InvalidParallelism { parallelism } => {
                write!(f, "Invalid parallelism: {parallelism}, must be > 0")
            }
            Self::InvalidMaxParallelism { max_parallelism } => {
                write!(f, "Invalid max_parallelism: {max_parallelism}, must be > 0")
            }
            Self::ParallelismExceedsMaxParallelism {
                parallelism,
                max_parallelism,
            } => {
                write!(
                    f,
                    "Parallelism {parallelism} exceeds max_parallelism {max_parallelism}"
                )
            }
            Self::KeyGroupOutOfBounds {
                key_group_id,
                max_parallelism,
            } => {
                write!(
                    f,
                    "Key group {key_group_id} exceeds max_parallelism bounds {max_parallelism}"
                )
            }
            Self::DuplicateKeyGroup { key_group_id } => {
                write!(f, "Duplicate key group {key_group_id} detected")
            }
            Self::NoMigrationPath { from, to } => {
                write!(f, "No schema migration path from version {from} to {to}")
            }
            Self::TransformationError { from, to, message } => {
                write!(
                    f,
                    "Schema migration failed from v{from} to v{to}: {message}"
                )
            }
            Self::InconsistentBlobVersion {
                expected,
                found,
                blob_id,
            } => {
                write!(
                    f,
                    "Blob {blob_id} schema version v{found} diverges from expected v{expected}"
                )
            }
            Self::UnmappedOperatorState { unmapped } => {
                write!(f, "Unmapped operator state in savepoint: {unmapped:?}")
            }
            Self::MissingRequiredOperator { uid } => {
                write!(f, "Required operator {uid} missing from new topology")
            }
            Self::MismatchedSliceCount { expected, found } => {
                write!(
                    f,
                    "Mismatched slice count: expected {expected}, found {found}"
                )
            }
            Self::InvalidAssignedKeyGroupRange {
                subtask_index,
                expected,
                found,
            } => {
                write!(
                    f,
                    "Subtask {subtask_index} range mismatch: expected {expected:?}, found {found:?}"
                )
            }
            Self::KeyGroupAssignedToWrongSubtask {
                key_group_id,
                subtask_index,
                expected_range,
            } => {
                write!(
                    f,
                    "Key group {key_group_id} mapped to subtask {subtask_index}, expected in {expected_range:?}"
                )
            }
            Self::MissingKeyGroups { missing } => {
                write!(f, "Missing key groups after migration: {missing:?}")
            }
            Self::ExtraneousKeyGroups { extraneous } => {
                write!(f, "Extraneous key groups after migration: {extraneous:?}")
            }
            Self::KeysConservationViolation { before, after } => {
                write!(
                    f,
                    "Key conservation invariant violated: {before} keys before vs {after} keys after"
                )
            }
        }
    }
}

impl std::error::Error for SavepointMigrationError {}

/// Unique stable identifier assigned to an operator in a streaming execution topology.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct OperatorUid(pub String);

impl OperatorUid {
    /// Creates a new operator identifier.
    pub fn new(uid: impl Into<String>) -> Self {
        Self(uid.into())
    }

    /// Accesses the underlying string reference.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl From<&str> for OperatorUid {
    fn from(s: &str) -> Self {
        Self(s.to_string())
    }
}

impl From<String> for OperatorUid {
    fn from(s: String) -> Self {
        Self(s)
    }
}

impl std::fmt::Display for OperatorUid {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0)
    }
}

/// A serialized state partition blob corresponding to a single key group.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct KeyGroupStateBlob {
    /// Unique index of the key group within `0..max_parallelism`.
    pub key_group_id: usize,
    /// Schema version integer of this binary payload.
    pub schema_version: u32,
    /// Raw serialized binary payload of the state.
    pub raw_payload: Vec<u8>,
    /// Number of distinct user keys embedded in this blob.
    pub key_count: usize,
}

impl KeyGroupStateBlob {
    /// Constructs a state blob with a default count of 1 key.
    pub fn new(key_group_id: usize, schema_version: u32, raw_payload: Vec<u8>) -> Self {
        Self {
            key_group_id,
            schema_version,
            raw_payload,
            key_count: 1,
        }
    }

    /// Constructs a state blob with an explicit key count for invariant verification.
    pub fn with_count(
        key_group_id: usize,
        schema_version: u32,
        raw_payload: Vec<u8>,
        key_count: usize,
    ) -> Self {
        Self {
            key_group_id,
            schema_version,
            raw_payload,
            key_count,
        }
    }

    /// Returns a slice of the raw payload bytes.
    pub fn payload(&self) -> &[u8] {
        &self.raw_payload
    }
}

/// A state slice belonging to one parallel subtask execution instance.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SubtaskSavepointSlice {
    /// 0-indexed subtask rank within `0..parallelism`.
    pub subtask_index: usize,
    /// Contiguous range of key groups assigned to this subtask.
    pub assigned_key_groups: Vec<usize>,
    /// State blobs populated for the assigned key groups.
    pub blobs: Vec<KeyGroupStateBlob>,
}

impl SubtaskSavepointSlice {
    /// Constructs a new subtask savepoint slice.
    pub fn new(
        subtask_index: usize,
        assigned_key_groups: Vec<usize>,
        blobs: Vec<KeyGroupStateBlob>,
    ) -> Self {
        Self {
            subtask_index,
            assigned_key_groups,
            blobs,
        }
    }

    /// Computes total number of user keys encapsulated in this subtask's state.
    pub fn total_keys(&self) -> usize {
        self.blobs.iter().map(|b| b.key_count).sum()
    }

    /// Computes number of non-empty key groups held by this subtask.
    pub fn key_group_count(&self) -> usize {
        self.blobs.len()
    }
}

/// Computes the deterministic half-open key group range `[start, end)` for a subtask.
pub fn compute_key_group_range(
    subtask_index: usize,
    parallelism: usize,
    max_parallelism: usize,
) -> (usize, usize) {
    let start = (subtask_index * max_parallelism) / parallelism;
    let end = ((subtask_index + 1) * max_parallelism) / parallelism;
    (start, end)
}

/// Computes which subtask owns a particular key group ID.
pub fn assign_key_group_to_subtask(
    key_group_id: usize,
    parallelism: usize,
    max_parallelism: usize,
) -> usize {
    (key_group_id * parallelism) / max_parallelism
}

/// Rebalances key-group state blobs across parallelism boundaries according to Flink's algorithm.
pub fn redistribute_key_groups(
    old_slices: &[SubtaskSavepointSlice],
    new_parallelism: usize,
    max_parallelism: usize,
) -> Result<Vec<SubtaskSavepointSlice>, SavepointMigrationError> {
    if new_parallelism == 0 {
        return Err(SavepointMigrationError::InvalidParallelism {
            parallelism: new_parallelism,
        });
    }
    if max_parallelism == 0 {
        return Err(SavepointMigrationError::InvalidMaxParallelism { max_parallelism });
    }
    if new_parallelism > max_parallelism {
        return Err(SavepointMigrationError::ParallelismExceedsMaxParallelism {
            parallelism: new_parallelism,
            max_parallelism,
        });
    }

    let mut blob_pool: BTreeMap<usize, KeyGroupStateBlob> = BTreeMap::new();

    for slice in old_slices {
        for blob in &slice.blobs {
            if blob.key_group_id >= max_parallelism {
                return Err(SavepointMigrationError::KeyGroupOutOfBounds {
                    key_group_id: blob.key_group_id,
                    max_parallelism,
                });
            }
            if blob_pool.contains_key(&blob.key_group_id) {
                return Err(SavepointMigrationError::DuplicateKeyGroup {
                    key_group_id: blob.key_group_id,
                });
            }
            blob_pool.insert(blob.key_group_id, blob.clone());
        }
    }

    let mut new_slices = Vec::with_capacity(new_parallelism);

    for p in 0..new_parallelism {
        let (start, end) = compute_key_group_range(p, new_parallelism, max_parallelism);
        let assigned_key_groups: Vec<usize> = (start..end).collect();

        let mut subtask_blobs = Vec::new();
        for &kg in &assigned_key_groups {
            if let Some(blob) = blob_pool.remove(&kg) {
                subtask_blobs.push(blob);
            }
        }

        new_slices.push(SubtaskSavepointSlice::new(
            p,
            assigned_key_groups,
            subtask_blobs,
        ));
    }

    Ok(new_slices)
}

/// Signature for single-hop schema migration transformation step.
pub type StepMigrationFn =
    Box<dyn Fn(&[u8]) -> Result<Vec<u8>, SavepointMigrationError> + Send + Sync>;

/// Directed graph of schema transitions enabling multi-hop automated state evolution.
pub struct SchemaMigrationGraph {
    step_upgraders: HashMap<u32, HashMap<u32, StepMigrationFn>>,
}

impl Default for SchemaMigrationGraph {
    fn default() -> Self {
        Self::new()
    }
}

impl SchemaMigrationGraph {
    /// Constructs an empty migration graph.
    pub fn new() -> Self {
        Self {
            step_upgraders: HashMap::new(),
        }
    }

    /// Registers a single-hop transformation step from `from_version` to `to_version`.
    pub fn register_step_upgrader<F>(&mut self, from_version: u32, to_version: u32, upgrader: F)
    where
        F: Fn(&[u8]) -> Result<Vec<u8>, SavepointMigrationError> + Send + Sync + 'static,
    {
        self.step_upgraders
            .entry(from_version)
            .or_default()
            .insert(to_version, Box::new(upgrader));
    }

    /// Discovers shortest transformation path from `from_version` to `to_version` using BFS.
    pub fn find_migration_path(
        &self,
        from_version: u32,
        to_version: u32,
    ) -> Result<Vec<u32>, SavepointMigrationError> {
        if from_version == to_version {
            return Ok(vec![from_version]);
        }

        let mut visited = HashSet::new();
        visited.insert(from_version);

        let mut queue: Vec<(u32, Vec<u32>)> = vec![(from_version, vec![from_version])];
        let mut head = 0;

        while head < queue.len() {
            let (current_ver, path) = queue[head].clone();
            head += 1;

            if current_ver == to_version {
                return Ok(path);
            }

            if let Some(next_map) = self.step_upgraders.get(&current_ver) {
                let mut sorted_targets: Vec<u32> = next_map.keys().copied().collect();
                sorted_targets.sort_unstable();

                for next_ver in sorted_targets {
                    if visited.insert(next_ver) {
                        let mut next_path = path.clone();
                        next_path.push(next_ver);
                        if next_ver == to_version {
                            return Ok(next_path);
                        }
                        queue.push((next_ver, next_path));
                    }
                }
            }
        }

        Err(SavepointMigrationError::NoMigrationPath {
            from: from_version,
            to: to_version,
        })
    }

    /// Executes multi-hop schema transformation across all state blobs in given slices.
    pub fn upgrade_multi_hop(
        &self,
        slices: &mut [SubtaskSavepointSlice],
        from_version: u32,
        target_version: u32,
    ) -> Result<usize, SavepointMigrationError> {
        let path = self.find_migration_path(from_version, target_version)?;
        if path.len() <= 1 {
            return Ok(0);
        }

        let mut total_transformations = 0;

        for window in path.windows(2) {
            let src_ver = window[0];
            let dst_ver = window[1];

            let step_fn = self
                .step_upgraders
                .get(&src_ver)
                .and_then(|m| m.get(&dst_ver))
                .ok_or(SavepointMigrationError::NoMigrationPath {
                    from: src_ver,
                    to: dst_ver,
                })?;

            for slice in slices.iter_mut() {
                for blob in slice.blobs.iter_mut() {
                    if blob.schema_version == src_ver {
                        let new_payload = step_fn(&blob.raw_payload)?;
                        blob.raw_payload = new_payload;
                        blob.schema_version = dst_ver;
                        total_transformations += 1;
                    }
                }
            }
        }

        Ok(total_transformations)
    }
}

/// Policy governing topology evolution and handling of unmapped or new operator state.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct OperatorMigrationPolicy {
    /// When true, allows operators in savepoint to be dropped if absent in new graph.
    pub allow_non_restored_state: bool,
    /// Operators that must unconditionally exist in the target execution graph.
    pub required_operator_uids: HashSet<OperatorUid>,
    /// Operators whose state is intentionally ignored and discarded during upgrade.
    pub ignored_operator_uids: HashSet<OperatorUid>,
}

impl OperatorMigrationPolicy {
    /// Creates a strict migration policy prohibiting dropped operator state.
    pub fn strict() -> Self {
        Self::default()
    }

    /// Creates a lenient migration policy permitting dropped operator state.
    pub fn lenient() -> Self {
        Self {
            allow_non_restored_state: true,
            required_operator_uids: HashSet::new(),
            ignored_operator_uids: HashSet::new(),
        }
    }

    /// Sets whether non-restored operator state is tolerated.
    pub fn with_allow_non_restored(mut self, allow: bool) -> Self {
        self.allow_non_restored_state = allow;
        self
    }

    /// Designates an operator as strictly required in new topology.
    pub fn with_required_uid(mut self, uid: impl Into<OperatorUid>) -> Self {
        self.required_operator_uids.insert(uid.into());
        self
    }

    /// Designates an operator state as ignored and safe to discard.
    pub fn with_ignored_uid(mut self, uid: impl Into<OperatorUid>) -> Self {
        self.ignored_operator_uids.insert(uid.into());
        self
    }
}

/// Audit report detailing matched, added, and unmapped operators during topology evolution.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TopologyEvolutionReport {
    /// Operators that matched between savepoint and target graph.
    pub matched_operators: Vec<OperatorUid>,
    /// Operators newly added in target graph requiring blank state initialization.
    pub added_operators: Vec<OperatorUid>,
    /// Operators present in savepoint that have no counterpart in target graph.
    pub unmapped_operators: Vec<OperatorUid>,
    /// Number of operators successfully restored.
    pub restored_count: usize,
    /// Number of newly initialized operators.
    pub initialized_empty_count: usize,
    /// Whether the topology evolution validated successfully under migration policy.
    pub is_valid: bool,
}

/// Validates topology evolution against savepoint state according to operator UIDs.
pub fn validate_topology_upgrade(
    savepoint_operators: &[OperatorUid],
    new_graph_operators: &[OperatorUid],
    policy: &OperatorMigrationPolicy,
) -> Result<TopologyEvolutionReport, SavepointMigrationError> {
    let old_set: HashSet<OperatorUid> = savepoint_operators
        .iter()
        .filter(|uid| !policy.ignored_operator_uids.contains(uid))
        .cloned()
        .collect();

    let new_set: HashSet<OperatorUid> = new_graph_operators.iter().cloned().collect();

    for req in &policy.required_operator_uids {
        if !new_set.contains(req) {
            return Err(SavepointMigrationError::MissingRequiredOperator { uid: req.clone() });
        }
    }

    let mut matched_operators: Vec<OperatorUid> = old_set.intersection(&new_set).cloned().collect();
    matched_operators.sort();

    let mut unmapped_operators: Vec<OperatorUid> = old_set.difference(&new_set).cloned().collect();
    unmapped_operators.sort();

    let mut added_operators: Vec<OperatorUid> = new_set.difference(&old_set).cloned().collect();
    added_operators.sort();

    if !unmapped_operators.is_empty() && !policy.allow_non_restored_state {
        return Err(SavepointMigrationError::UnmappedOperatorState {
            unmapped: unmapped_operators,
        });
    }

    let restored_count = matched_operators.len();
    let initialized_empty_count = added_operators.len();

    Ok(TopologyEvolutionReport {
        matched_operators,
        added_operators,
        unmapped_operators,
        restored_count,
        initialized_empty_count,
        is_valid: true,
    })
}

/// Initializes empty subtask slices with deterministic key-group ranges for newly added operators.
pub fn initialize_added_operators_state(
    report: &TopologyEvolutionReport,
    parallelism: usize,
    max_parallelism: usize,
) -> Result<HashMap<OperatorUid, Vec<SubtaskSavepointSlice>>, SavepointMigrationError> {
    if parallelism == 0 {
        return Err(SavepointMigrationError::InvalidParallelism { parallelism });
    }
    if max_parallelism == 0 {
        return Err(SavepointMigrationError::InvalidMaxParallelism { max_parallelism });
    }
    if parallelism > max_parallelism {
        return Err(SavepointMigrationError::ParallelismExceedsMaxParallelism {
            parallelism,
            max_parallelism,
        });
    }

    let mut state_map = HashMap::new();

    for uid in &report.added_operators {
        let mut slices = Vec::with_capacity(parallelism);
        for p in 0..parallelism {
            let (start, end) = compute_key_group_range(p, parallelism, max_parallelism);
            let assigned_key_groups: Vec<usize> = (start..end).collect();
            slices.push(SubtaskSavepointSlice::new(
                p,
                assigned_key_groups,
                Vec::new(),
            ));
        }
        state_map.insert(uid.clone(), slices);
    }

    Ok(state_map)
}

/// Distribution modes for non-keyed operator state.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum OperatorStateDistributionMode {
    /// Partitions state elements round-robin across new subtasks (e.g. partition offsets).
    EvenSplit,
    /// Duplicates identical state replicas to all parallel subtasks (e.g. broadcast patterns).
    BroadcastReplica,
    /// Delivers full union of all state elements to each new subtask.
    UnionList,
}

/// Redistributes non-keyed operator state across varying parallelism levels.
pub struct OperatorStateRedistributor;

impl OperatorStateRedistributor {
    /// Redistributes non-keyed state elements using EvenSplit (balanced round-robin).
    pub fn redistribute_even_split<T: Clone>(
        subtask_states: &[Vec<T>],
        new_parallelism: usize,
    ) -> Result<Vec<Vec<T>>, SavepointMigrationError> {
        if new_parallelism == 0 {
            return Err(SavepointMigrationError::InvalidParallelism {
                parallelism: new_parallelism,
            });
        }

        let total_items: Vec<T> = subtask_states.iter().flatten().cloned().collect();
        let mut redistributed = vec![Vec::new(); new_parallelism];

        for (idx, item) in total_items.into_iter().enumerate() {
            let target_subtask = idx % new_parallelism;
            redistributed[target_subtask].push(item);
        }

        Ok(redistributed)
    }

    /// Redistributes non-keyed broadcast state so every subtask gets an identical replica.
    pub fn redistribute_broadcast<T: Clone>(
        subtask_states: &[Vec<T>],
        new_parallelism: usize,
    ) -> Result<Vec<Vec<T>>, SavepointMigrationError> {
        if new_parallelism == 0 {
            return Err(SavepointMigrationError::InvalidParallelism {
                parallelism: new_parallelism,
            });
        }

        let canonical_replica = subtask_states
            .iter()
            .find(|slice| !slice.is_empty())
            .cloned()
            .unwrap_or_default();

        let redistributed = vec![canonical_replica; new_parallelism];
        Ok(redistributed)
    }

    /// Redistributes non-keyed union list state where each subtask receives all elements.
    pub fn redistribute_union_list<T: Clone>(
        subtask_states: &[Vec<T>],
        new_parallelism: usize,
    ) -> Result<Vec<Vec<T>>, SavepointMigrationError> {
        if new_parallelism == 0 {
            return Err(SavepointMigrationError::InvalidParallelism {
                parallelism: new_parallelism,
            });
        }

        let union_items: Vec<T> = subtask_states.iter().flatten().cloned().collect();
        let redistributed = vec![union_items; new_parallelism];
        Ok(redistributed)
    }
}

/// Audit report certifying structural and mathematical key-group conservation invariants.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct KeyGroupPartitioningReport {
    /// Sum of all keys across all blobs before migration.
    pub total_keys_before: usize,
    /// Sum of all keys across all blobs after migration.
    pub total_keys_after: usize,
    /// Count of distinct non-empty key groups before migration.
    pub key_groups_before_count: usize,
    /// Count of distinct non-empty key groups after migration.
    pub key_groups_after_count: usize,
    /// Assigned half-open key group ranges `[start, end)` for each subtask.
    pub subtask_ranges: Vec<(usize, usize)>,
    /// True if all structural, assignment, and conservation invariants hold.
    pub is_valid: bool,
}

/// Validates strict invariants on key groups post-migration.
pub fn verify_key_group_partitioning(
    old_slices: &[SubtaskSavepointSlice],
    new_slices: &[SubtaskSavepointSlice],
    new_parallelism: usize,
    max_parallelism: usize,
) -> Result<KeyGroupPartitioningReport, SavepointMigrationError> {
    if new_slices.len() != new_parallelism {
        return Err(SavepointMigrationError::MismatchedSliceCount {
            expected: new_parallelism,
            found: new_slices.len(),
        });
    }

    let mut subtask_ranges = Vec::with_capacity(new_parallelism);
    let mut seen_key_groups = HashSet::new();

    for slice in new_slices {
        let (exp_start, exp_end) =
            compute_key_group_range(slice.subtask_index, new_parallelism, max_parallelism);
        subtask_ranges.push((exp_start, exp_end));

        let expected_assigned: Vec<usize> = (exp_start..exp_end).collect();
        if slice.assigned_key_groups != expected_assigned {
            let found_range = (
                slice.assigned_key_groups.first().copied().unwrap_or(0),
                slice.assigned_key_groups.last().map(|x| x + 1).unwrap_or(0),
            );
            return Err(SavepointMigrationError::InvalidAssignedKeyGroupRange {
                subtask_index: slice.subtask_index,
                expected: (exp_start, exp_end),
                found: found_range,
            });
        }

        for blob in &slice.blobs {
            if blob.key_group_id < exp_start || blob.key_group_id >= exp_end {
                return Err(SavepointMigrationError::KeyGroupAssignedToWrongSubtask {
                    key_group_id: blob.key_group_id,
                    subtask_index: slice.subtask_index,
                    expected_range: (exp_start, exp_end),
                });
            }

            if !seen_key_groups.insert(blob.key_group_id) {
                return Err(SavepointMigrationError::DuplicateKeyGroup {
                    key_group_id: blob.key_group_id,
                });
            }
        }
    }

    let old_kg_set: HashSet<usize> = old_slices
        .iter()
        .flat_map(|s| s.blobs.iter().map(|b| b.key_group_id))
        .collect();

    let new_kg_set: HashSet<usize> = new_slices
        .iter()
        .flat_map(|s| s.blobs.iter().map(|b| b.key_group_id))
        .collect();

    if old_kg_set != new_kg_set {
        let mut missing: Vec<usize> = old_kg_set.difference(&new_kg_set).copied().collect();
        missing.sort();
        if !missing.is_empty() {
            return Err(SavepointMigrationError::MissingKeyGroups { missing });
        }

        let mut extraneous: Vec<usize> = new_kg_set.difference(&old_kg_set).copied().collect();
        extraneous.sort();
        if !extraneous.is_empty() {
            return Err(SavepointMigrationError::ExtraneousKeyGroups { extraneous });
        }
    }

    let total_keys_before = SavepointMigrator::total_keys(old_slices);
    let total_keys_after = SavepointMigrator::total_keys(new_slices);

    if total_keys_before != total_keys_after {
        return Err(SavepointMigrationError::KeysConservationViolation {
            before: total_keys_before,
            after: total_keys_after,
        });
    }

    Ok(KeyGroupPartitioningReport {
        total_keys_before,
        total_keys_after,
        key_groups_before_count: old_kg_set.len(),
        key_groups_after_count: new_kg_set.len(),
        subtask_ranges,
        is_valid: true,
    })
}

/// Primary coordinator facade for savepoint state redistribution and schema upgrading.
#[derive(Debug, Default, Clone, Copy)]
pub struct SavepointMigrator;

impl SavepointMigrator {
    /// Creates a new savepoint migrator coordinator.
    pub fn new() -> Self {
        Self
    }

    /// Rebalances savepoint subtask slices to match new parallelism target.
    pub fn redistribute_parallelism(
        slices: &[SubtaskSavepointSlice],
        new_parallelism: usize,
        max_parallelism: usize,
    ) -> Result<Vec<SubtaskSavepointSlice>, SavepointMigrationError> {
        redistribute_key_groups(slices, new_parallelism, max_parallelism)
    }

    /// Upgrades state blob payloads in-place to a target schema version using a supplied upgrader.
    pub fn upgrade_schema<F>(
        slices: &mut [SubtaskSavepointSlice],
        target_version: u32,
        mut upgrader: F,
    ) -> Result<(), SavepointMigrationError>
    where
        F: FnMut(&KeyGroupStateBlob) -> Result<Vec<u8>, SavepointMigrationError>,
    {
        for slice in slices.iter_mut() {
            for blob in slice.blobs.iter_mut() {
                if blob.schema_version != target_version {
                    let updated_payload = upgrader(blob)?;
                    blob.raw_payload = updated_payload;
                    blob.schema_version = target_version;
                }
            }
        }
        Ok(())
    }

    /// Upgrades state blob payloads in-place and counts modified blobs.
    pub fn upgrade_schema_counted<F>(
        slices: &mut [SubtaskSavepointSlice],
        target_version: u32,
        mut upgrader: F,
    ) -> Result<usize, SavepointMigrationError>
    where
        F: FnMut(&KeyGroupStateBlob) -> Result<Vec<u8>, SavepointMigrationError>,
    {
        let mut count = 0;
        for slice in slices.iter_mut() {
            for blob in slice.blobs.iter_mut() {
                if blob.schema_version != target_version {
                    let updated_payload = upgrader(blob)?;
                    blob.raw_payload = updated_payload;
                    blob.schema_version = target_version;
                    count += 1;
                }
            }
        }
        Ok(count)
    }

    /// Computes total user keys present across all slices and blobs.
    pub fn total_keys(slices: &[SubtaskSavepointSlice]) -> usize {
        slices
            .iter()
            .flat_map(|s| &s.blobs)
            .map(|b| b.key_count)
            .sum()
    }

    /// Validates key group partitioning invariants post-redistribution.
    pub fn verify_key_group_partitioning(
        old_slices: &[SubtaskSavepointSlice],
        new_slices: &[SubtaskSavepointSlice],
        new_parallelism: usize,
        max_parallelism: usize,
    ) -> Result<KeyGroupPartitioningReport, SavepointMigrationError> {
        verify_key_group_partitioning(old_slices, new_slices, new_parallelism, max_parallelism)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn make_test_slices(
        parallelism: usize,
        max_parallelism: usize,
        keys_per_blob: usize,
    ) -> Vec<SubtaskSavepointSlice> {
        let mut slices = Vec::with_capacity(parallelism);
        for p in 0..parallelism {
            let (start, end) = compute_key_group_range(p, parallelism, max_parallelism);
            let assigned_kgs: Vec<usize> = (start..end).collect();
            let mut blobs = Vec::new();
            for &kg in &assigned_kgs {
                blobs.push(KeyGroupStateBlob::with_count(
                    kg,
                    1,
                    format!("payload-kg-{kg}").into_bytes(),
                    keys_per_blob,
                ));
            }
            slices.push(SubtaskSavepointSlice::new(p, assigned_kgs, blobs));
        }
        slices
    }

    #[test]
    fn test_01_scale_up_parallelism() {
        let old_slices = make_test_slices(2, 10, 5);
        assert_eq!(SavepointMigrator::total_keys(&old_slices), 50);

        let new_slices = SavepointMigrator::redistribute_parallelism(&old_slices, 5, 10)
            .expect("scale up failed");
        assert_eq!(new_slices.len(), 5);
        assert_eq!(new_slices[0].assigned_key_groups, vec![0, 1]);
        assert_eq!(new_slices[1].assigned_key_groups, vec![2, 3]);
        assert_eq!(new_slices[2].assigned_key_groups, vec![4, 5]);
        assert_eq!(new_slices[3].assigned_key_groups, vec![6, 7]);
        assert_eq!(new_slices[4].assigned_key_groups, vec![8, 9]);

        let report = verify_key_group_partitioning(&old_slices, &new_slices, 5, 10)
            .expect("invariants failed");
        assert!(report.is_valid);
        assert_eq!(report.total_keys_before, 50);
        assert_eq!(report.total_keys_after, 50);
    }

    #[test]
    fn test_02_scale_down_parallelism() {
        let old_slices = make_test_slices(5, 10, 8);
        assert_eq!(SavepointMigrator::total_keys(&old_slices), 80);

        let new_slices = SavepointMigrator::redistribute_parallelism(&old_slices, 2, 10)
            .expect("scale down failed");
        assert_eq!(new_slices.len(), 2);
        assert_eq!(new_slices[0].assigned_key_groups, vec![0, 1, 2, 3, 4]);
        assert_eq!(new_slices[1].assigned_key_groups, vec![5, 6, 7, 8, 9]);
        assert_eq!(new_slices[0].blobs.len(), 5);
        assert_eq!(new_slices[1].blobs.len(), 5);

        let report = verify_key_group_partitioning(&old_slices, &new_slices, 2, 10)
            .expect("invariants failed");
        assert!(report.is_valid);
        assert_eq!(report.total_keys_after, 80);
    }

    #[test]
    fn test_03_scale_non_multiple_max_parallelism() {
        let old_slices = make_test_slices(3, 17, 3);
        assert_eq!(SavepointMigrator::total_keys(&old_slices), 51);

        let new_slices = SavepointMigrator::redistribute_parallelism(&old_slices, 5, 17)
            .expect("redistribute failed");
        assert_eq!(new_slices.len(), 5);

        let report = verify_key_group_partitioning(&old_slices, &new_slices, 5, 17)
            .expect("invariants failed");
        assert!(report.is_valid);
        assert_eq!(report.key_groups_before_count, 17);
        assert_eq!(report.key_groups_after_count, 17);
        assert_eq!(report.total_keys_after, 51);
    }

    #[test]
    fn test_04_multi_hop_schema_migration_chain() {
        let mut graph = SchemaMigrationGraph::new();

        graph.register_step_upgrader(1, 2, |payload| {
            let mut s = String::from_utf8(payload.to_vec()).map_err(|e| {
                SavepointMigrationError::TransformationError {
                    from: 1,
                    to: 2,
                    message: e.to_string(),
                }
            })?;
            s.push_str("_v2");
            Ok(s.into_bytes())
        });

        graph.register_step_upgrader(2, 3, |payload| {
            let mut s = String::from_utf8(payload.to_vec()).map_err(|e| {
                SavepointMigrationError::TransformationError {
                    from: 2,
                    to: 3,
                    message: e.to_string(),
                }
            })?;
            s.push_str("_v3");
            Ok(s.into_bytes())
        });

        graph.register_step_upgrader(3, 4, |payload| {
            let mut s = String::from_utf8(payload.to_vec()).map_err(|e| {
                SavepointMigrationError::TransformationError {
                    from: 3,
                    to: 4,
                    message: e.to_string(),
                }
            })?;
            s.push_str("_v4");
            Ok(s.into_bytes())
        });

        let mut slices = make_test_slices(2, 4, 1);
        let transformed = graph
            .upgrade_multi_hop(&mut slices, 1, 4)
            .expect("multi-hop upgrade failed");

        assert_eq!(transformed, 12); // 4 blobs * 3 hops = 12 transformations
        for slice in &slices {
            for blob in &slice.blobs {
                assert_eq!(blob.schema_version, 4);
                let payload_str = String::from_utf8(blob.raw_payload.clone()).unwrap();
                assert!(payload_str.ends_with("_v2_v3_v4"));
            }
        }
    }

    #[test]
    fn test_05_multi_hop_bfs_shortest_path() {
        let mut graph = SchemaMigrationGraph::new();

        graph.register_step_upgrader(1, 2, |p| Ok(p.to_vec()));
        graph.register_step_upgrader(2, 4, |p| Ok(p.to_vec()));

        graph.register_step_upgrader(1, 3, |p| Ok(p.to_vec()));
        graph.register_step_upgrader(3, 5, |p| Ok(p.to_vec()));
        graph.register_step_upgrader(5, 4, |p| Ok(p.to_vec()));

        let path = graph.find_migration_path(1, 4).expect("path should exist");
        assert_eq!(path, vec![1, 2, 4]); // shortest path has 2 hops instead of 3
    }

    #[test]
    fn test_06_multi_hop_no_path_error() {
        let mut graph = SchemaMigrationGraph::new();
        graph.register_step_upgrader(1, 2, |p| Ok(p.to_vec()));
        graph.register_step_upgrader(3, 4, |p| Ok(p.to_vec()));

        let err = graph.find_migration_path(1, 4).unwrap_err();
        assert_eq!(
            err,
            SavepointMigrationError::NoMigrationPath { from: 1, to: 4 }
        );
    }

    #[test]
    fn test_07_topology_upgrade_matching() {
        let old_ops = vec![
            OperatorUid::new("source-1"),
            OperatorUid::new("transform-1"),
            OperatorUid::new("sink-1"),
        ];
        let new_ops = old_ops.clone();
        let policy = OperatorMigrationPolicy::strict();

        let report =
            validate_topology_upgrade(&old_ops, &new_ops, &policy).expect("validation failed");
        assert!(report.is_valid);
        assert_eq!(report.matched_operators.len(), 3);
        assert!(report.unmapped_operators.is_empty());
        assert!(report.added_operators.is_empty());
        assert_eq!(report.restored_count, 3);
    }

    #[test]
    fn test_08_topology_upgrade_unmapped_operator_fails_under_strict() {
        let old_ops = vec![
            OperatorUid::new("source-1"),
            OperatorUid::new("deprecated-filter"),
            OperatorUid::new("sink-1"),
        ];
        let new_ops = vec![OperatorUid::new("source-1"), OperatorUid::new("sink-1")];
        let policy = OperatorMigrationPolicy::strict();

        let err = validate_topology_upgrade(&old_ops, &new_ops, &policy).unwrap_err();
        assert_eq!(
            err,
            SavepointMigrationError::UnmappedOperatorState {
                unmapped: vec![OperatorUid::new("deprecated-filter")]
            }
        );
    }

    #[test]
    fn test_09_topology_upgrade_unmapped_operator_allowed_under_lenient() {
        let old_ops = vec![
            OperatorUid::new("source-1"),
            OperatorUid::new("deprecated-filter"),
            OperatorUid::new("sink-1"),
        ];
        let new_ops = vec![OperatorUid::new("source-1"), OperatorUid::new("sink-1")];
        let policy = OperatorMigrationPolicy::lenient();

        let report =
            validate_topology_upgrade(&old_ops, &new_ops, &policy).expect("should pass lenient");
        assert!(report.is_valid);
        assert_eq!(
            report.unmapped_operators,
            vec![OperatorUid::new("deprecated-filter")]
        );
        assert_eq!(report.matched_operators.len(), 2);
    }

    #[test]
    fn test_10_topology_upgrade_added_operator_initializes_empty_state() {
        let old_ops = vec![OperatorUid::new("source-1"), OperatorUid::new("sink-1")];
        let new_ops = vec![
            OperatorUid::new("source-1"),
            OperatorUid::new("new-enrichment"),
            OperatorUid::new("sink-1"),
        ];
        let policy = OperatorMigrationPolicy::strict();

        let report =
            validate_topology_upgrade(&old_ops, &new_ops, &policy).expect("validation failed");
        assert_eq!(
            report.added_operators,
            vec![OperatorUid::new("new-enrichment")]
        );

        let initialized_map =
            initialize_added_operators_state(&report, 3, 12).expect("initialization failed");
        assert_eq!(initialized_map.len(), 1);
        let slices = initialized_map
            .get(&OperatorUid::new("new-enrichment"))
            .expect("operator slice missing");
        assert_eq!(slices.len(), 3);
        assert_eq!(slices[0].assigned_key_groups, vec![0, 1, 2, 3]);
        assert_eq!(slices[1].assigned_key_groups, vec![4, 5, 6, 7]);
        assert_eq!(slices[2].assigned_key_groups, vec![8, 9, 10, 11]);
        assert!(slices.iter().all(|s| s.blobs.is_empty()));
    }

    #[test]
    fn test_11_operator_state_even_split() {
        let subtask_states = vec![
            vec!["offset-0".to_string(), "offset-1".to_string()],
            vec![
                "offset-2".to_string(),
                "offset-3".to_string(),
                "offset-4".to_string(),
            ],
        ];

        let redistributed = OperatorStateRedistributor::redistribute_even_split(&subtask_states, 3)
            .expect("even split failed");

        assert_eq!(redistributed.len(), 3);
        assert_eq!(redistributed[0], vec!["offset-0", "offset-3"]);
        assert_eq!(redistributed[1], vec!["offset-1", "offset-4"]);
        assert_eq!(redistributed[2], vec!["offset-2"]);

        let total_items: usize = redistributed.iter().map(|v| v.len()).sum();
        assert_eq!(total_items, 5);
    }

    #[test]
    fn test_12_operator_state_broadcast_replica() {
        let subtask_states = vec![
            vec!["rule-alpha".to_string(), "rule-beta".to_string()],
            vec!["rule-alpha".to_string(), "rule-beta".to_string()],
        ];

        let redistributed = OperatorStateRedistributor::redistribute_broadcast(&subtask_states, 4)
            .expect("broadcast redistribution failed");

        assert_eq!(redistributed.len(), 4);
        for subtask_replica in redistributed {
            assert_eq!(subtask_replica, vec!["rule-alpha", "rule-beta"]);
        }
    }

    #[test]
    fn test_13_verify_invariants_detects_wrong_subtask_assignment() {
        let old_slices = make_test_slices(2, 10, 1);
        let mut corrupted_slices =
            SavepointMigrator::redistribute_parallelism(&old_slices, 2, 10).unwrap();

        // Deliberately move key group 8 (owned by subtask 1: 5..10) into subtask 0 (0..5)
        let foreign_blob = corrupted_slices[1].blobs.pop().unwrap();
        corrupted_slices[0].blobs.push(foreign_blob);

        let err = verify_key_group_partitioning(&old_slices, &corrupted_slices, 2, 10).unwrap_err();
        match err {
            SavepointMigrationError::KeyGroupAssignedToWrongSubtask {
                key_group_id,
                subtask_index,
                expected_range,
            } => {
                assert_eq!(key_group_id, 9);
                assert_eq!(subtask_index, 0);
                assert_eq!(expected_range, (0, 5));
            }
            other => panic!("Unexpected error: {other:?}"),
        }
    }

    #[test]
    fn test_14_verify_invariants_detects_key_loss_or_duplication() {
        let old_slices = make_test_slices(2, 10, 10);
        let mut corrupted_slices =
            SavepointMigrator::redistribute_parallelism(&old_slices, 2, 10).unwrap();

        // Drop one blob to simulate key loss
        corrupted_slices[0].blobs.pop();

        let err = verify_key_group_partitioning(&old_slices, &corrupted_slices, 2, 10).unwrap_err();
        match err {
            SavepointMigrationError::MissingKeyGroups { missing } => {
                assert!(!missing.is_empty());
            }
            SavepointMigrationError::KeysConservationViolation { before, after } => {
                assert_eq!(before, 100);
                assert_eq!(after, 90);
            }
            other => panic!("Unexpected error: {other:?}"),
        }
    }
}
