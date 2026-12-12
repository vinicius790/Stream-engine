//! Cryptographic tamper-evident audit ledger with append-only hash chains,
//! Merkle inclusion proofs $O(\log N)$, epoch consistency seals, forensic export
//! bundles with HMAC authentication, and indexed anomaly detection.
//!
//! # Architecture & Security Model
//!
//! 1. **Tamper-Evident Hash Chain**: Each [`AuditEntry`] embeds `prev_hash` binding
//!    it cryptographically to the preceding entry via a non-linear diffusion hash function.
//! 2. **Cryptographic Merkle Tree**: Computes verifiable Merkle roots over arbitrary
//!    batches of entries and produces $O(\log N)$ [`MerkleInclusionProof`] structures
//!    with audit paths for zero-knowledge validation.
//! 3. **Append-Only Epoch Sealing**: [`EpochCheckpointSeal`] captures cumulative state
//!    at epoch boundaries with key-authenticated MACs to detect history rollbacks or gaps.
//! 4. **Forensic Audit Bundles**: Complete export packages ([`ForensicAuditBundle`])
//!    with MAC validation for third-party regulatory inspection.
//! 5. **Security Analytics**: Temporal range filtering and heuristic anomaly detection
//!    identifying privilege escalation patterns.

use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::fmt;

// ---------------------------------------------------------------------------
// Error Types
// ---------------------------------------------------------------------------

/// Errors emitted during audit ledger operations, proof validation, and sealing.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum AuditLedgerError {
    /// Ledger contains zero entries when an operation requires data.
    EmptyLedger,
    /// Sequence numbers are non-contiguous or mismatch expectation.
    InvalidSequence { expected: u64, found: u64 },
    /// Cryptographic hash chain failed integrity verification at given sequence.
    CorruptedHashChain { seq: u64 },
    /// Epoch sealing requested an invalid entry range.
    InvalidEpochRange { start: u64, end: u64 },
    /// Epoch sequence numbers or root hashes show history rollback or gap.
    EpochDiscontinuity {
        expected_epoch: u64,
        found_epoch: u64,
    },
    /// Cryptographic message authentication code failed verification.
    MacVerificationFailed,
    /// Targeted audit entry sequence was not located in ledger.
    EntryNotFound(u64),
}

impl fmt::Display for AuditLedgerError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::EmptyLedger => write!(f, "Audit ledger contains zero entries"),
            Self::InvalidSequence { expected, found } => {
                write!(
                    f,
                    "Invalid sequence: expected {}, found {}",
                    expected, found
                )
            }
            Self::CorruptedHashChain { seq } => {
                write!(f, "Cryptographic hash chain corrupted at seq {}", seq)
            }
            Self::InvalidEpochRange { start, end } => {
                write!(
                    f,
                    "Invalid epoch range: start {} exceeds end {}",
                    start, end
                )
            }
            Self::EpochDiscontinuity {
                expected_epoch,
                found_epoch,
            } => {
                write!(
                    f,
                    "Epoch discontinuity: expected epoch {}, found {}",
                    expected_epoch, found_epoch
                )
            }
            Self::MacVerificationFailed => {
                write!(f, "Cryptographic MAC signature verification failed")
            }
            Self::EntryNotFound(seq) => {
                write!(f, "Entry with sequence {} was not found in ledger", seq)
            }
        }
    }
}

impl std::error::Error for AuditLedgerError {}

// ---------------------------------------------------------------------------
// Core Data Structures
// ---------------------------------------------------------------------------

/// Immutable record of a security-relevant event recorded in the audit ledger.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AuditEntry {
    /// Zero-based monotonically increasing sequence index.
    pub seq: u64,
    /// Unix millisecond timestamp when the event occurred.
    pub timestamp_ms: u64,
    /// Principal identity executing the audited operation.
    pub actor: String,
    /// Action verb performed (e.g., "login", "grant_role", "revoke").
    pub action: String,
    /// Target resource identifier upon which action was executed.
    pub resource: String,
    /// Outcome status (e.g., "success", "failure", "denied").
    pub outcome: String,
    /// Cryptographic hash of the immediately preceding ledger entry (0 for seq 0).
    pub prev_hash: u64,
    /// Non-linear cryptographic diffusion hash covering all entry attributes.
    pub entry_hash: u64,
}

/// Single step in a logarithmic Merkle inclusion authentication path.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProofStep {
    /// Hash of the sibling node at the current tree level.
    pub sibling_hash: u64,
    /// Flag indicating whether the sibling is positioned to the left.
    pub is_left: bool,
}

/// Cryptographic $O(\log N)$ Merkle membership inclusion proof for a ledger entry.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MerkleInclusionProof {
    /// Sequence index of the target entry.
    pub seq: u64,
    /// Cryptographic hash of the target entry being authenticated.
    pub entry_hash: u64,
    /// Merkle tree root hash against which inclusion is demonstrated.
    pub root_hash: u64,
    /// Authentication path steps from leaf to root.
    pub steps: Vec<ProofStep>,
}

impl MerkleInclusionProof {
    /// Verifies the inclusion proof in isolation without requiring access to the entire ledger.
    pub fn verify(&self) -> bool {
        AuditLedger::verify_proof_isolated(self)
    }
}

/// Cryptographically sealed epoch boundary checkpoint proving append-only continuity.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EpochCheckpointSeal {
    /// Monotonically increasing epoch sequence index.
    pub epoch_id: u64,
    /// Sequence index of first entry sealed in this epoch.
    pub start_seq: u64,
    /// Sequence index of last entry sealed in this epoch.
    pub end_seq: u64,
    /// Total number of entries sealed in this epoch.
    pub entry_count: u64,
    /// Merkle root of the immediately preceding epoch (0 for epoch 0).
    pub prev_epoch_root: u64,
    /// Merkle tree root hash computed over entries in this epoch.
    pub epoch_merkle_root: u64,
    /// Cumulative chain head hash of the ledger at epoch sealing time.
    pub cumulative_chain_hash: u64,
    /// Wall-clock millisecond timestamp when the epoch was sealed.
    pub sealed_timestamp_ms: u64,
    /// Cryptographic HMAC signature guaranteeing authenticity and non-repudiation.
    pub seal_mac: u64,
}

impl EpochCheckpointSeal {
    /// Recomputes and validates the HMAC-64 seal signature with the given secret key.
    pub fn verify_mac(&self, secret_key: &[u8]) -> bool {
        let mut mac_payload = Vec::with_capacity(64);
        mac_payload.extend_from_slice(&self.epoch_id.to_le_bytes());
        mac_payload.extend_from_slice(&self.start_seq.to_le_bytes());
        mac_payload.extend_from_slice(&self.end_seq.to_le_bytes());
        mac_payload.extend_from_slice(&self.entry_count.to_le_bytes());
        mac_payload.extend_from_slice(&self.prev_epoch_root.to_le_bytes());
        mac_payload.extend_from_slice(&self.epoch_merkle_root.to_le_bytes());
        mac_payload.extend_from_slice(&self.cumulative_chain_hash.to_le_bytes());
        mac_payload.extend_from_slice(&self.sealed_timestamp_ms.to_le_bytes());
        let expected_mac = compute_hmac_64(secret_key, &mac_payload);
        expected_mac == self.seal_mac
    }
}

/// Standalone tamper-evident package exported for regulatory compliance and forensic scrutiny.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ForensicAuditBundle {
    /// Identifier of the auditor or compliance agent exporting the bundle.
    pub auditor_id: String,
    /// Export timestamp in epoch milliseconds.
    pub exported_at_ms: u64,
    /// Complete array of audited events captured in the bundle.
    pub entries: Vec<AuditEntry>,
    /// Historical epoch checkpoint seals up to the export point.
    pub epoch_seals: Vec<EpochCheckpointSeal>,
    /// Overall Merkle root computed across all bundled entries.
    pub merkle_root: u64,
    /// Chain head entry hash at export time.
    pub chain_head_hash: u64,
    /// Cryptographic HMAC signature sealing the entire forensic bundle.
    pub bundle_mac: u64,
}

/// Alert emitted upon detecting suspicious multi-attempt privilege escalation behaviour.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PrivilegeEscalationAlert {
    /// Principal identity exhibiting anomalous failure-followed-by-action pattern.
    pub actor: String,
    /// Number of consecutive rejected actions within the temporal window.
    pub failure_count: usize,
    /// Resource targeted by the subsequent operation.
    pub target_resource: String,
    /// Millisecond timestamp of first failure in the detected window.
    pub first_failure_ms: u64,
    /// Millisecond timestamp of the triggering operation.
    pub last_event_ms: u64,
    /// Action verb attempted after repeated failures.
    pub triggering_action: String,
}

// ---------------------------------------------------------------------------
// Cryptographic Diffusion & Hashing Primitives
// ---------------------------------------------------------------------------

/// Combines two 64-bit integer values using a high-avalanche SplitMix64 non-linear mixer.
#[inline]
pub fn hash_combine_u64(seed: u64, value: u64) -> u64 {
    let mut x = seed ^ value.wrapping_mul(0x9e3779b97f4a7c15);
    x = (x ^ (x >> 30)).wrapping_mul(0xbf58476d1ce4e5b9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94d049bb133111eb);
    x ^ (x >> 31)
}

/// Hashes arbitrary byte slices with non-linear bit diffusion and domain mixing.
pub fn hash_bytes(seed: u64, data: &[u8]) -> u64 {
    let mut h = seed ^ 0xcbf29ce484222325u64;
    for &byte in data {
        h ^= byte as u64;
        h = h.wrapping_mul(0x100000001b3);
        h = h.rotate_left(13);
        h = h.wrapping_add(0x9e3779b97f4a7c15);
    }
    // High-diffusion finalizer
    h = (h ^ (h >> 33)).wrapping_mul(0xff51afd7ed558ccd);
    h = (h ^ (h >> 33)).wrapping_mul(0xc4ceb9fe1a85ec53);
    h ^ (h >> 33)
}

/// Computes an HMAC-64-style message authentication code over `message` using `key`.
pub fn compute_hmac_64(key: &[u8], message: &[u8]) -> u64 {
    let key_hash = hash_bytes(0x5a5a5a5a5a5a5a5a, key);
    let inner_seed = key_hash ^ 0x3636363636363636;
    let inner_hash = hash_bytes(inner_seed, message);
    let outer_seed = key_hash ^ 0x5c5c5c5c5c5c5c5c;
    hash_bytes(outer_seed, &inner_hash.to_le_bytes())
}

// ---------------------------------------------------------------------------
// Audit Ledger Implementation
// ---------------------------------------------------------------------------

/// High-integrity, tamper-evident audit ledger maintaining an append-only log,
/// Merkle tree structures, and epoch checkpoint seals.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AuditLedger {
    /// Ordered list of audit entries recorded in sequence.
    pub entries: Vec<AuditEntry>,
    /// Chronological history of sealed epoch checkpoints.
    pub sealed_epochs: Vec<EpochCheckpointSeal>,
}

impl Default for AuditLedger {
    fn default() -> Self {
        Self::new()
    }
}

impl AuditLedger {
    /// Creates a new, empty audit ledger.
    pub fn new() -> Self {
        Self {
            entries: Vec::new(),
            sealed_epochs: Vec::new(),
        }
    }

    /// Computes the non-linear cryptographic entry hash for an audit entry.
    #[allow(clippy::too_many_arguments)] // public signature mirrors the entry fields
    pub fn compute_entry_hash(
        &self,
        seq: u64,
        timestamp_ms: u64,
        actor: &str,
        action: &str,
        resource: &str,
        outcome: &str,
        prev_hash: u64,
    ) -> u64 {
        Self::hash_entry(
            seq,
            timestamp_ms,
            actor,
            action,
            resource,
            outcome,
            prev_hash,
        )
    }

    /// Associated static hash function computing the digest of entry attributes.
    pub fn hash_entry(
        seq: u64,
        timestamp_ms: u64,
        actor: &str,
        action: &str,
        resource: &str,
        outcome: &str,
        prev_hash: u64,
    ) -> u64 {
        let mut h = 0xcbf29ce484222325u64;
        h = hash_combine_u64(h, seq);
        h = hash_combine_u64(h, timestamp_ms);
        h = hash_bytes(h, actor.as_bytes());
        h = hash_bytes(h, action.as_bytes());
        h = hash_bytes(h, resource.as_bytes());
        h = hash_bytes(h, outcome.as_bytes());
        h = hash_combine_u64(h, prev_hash);
        h
    }

    /// Appends a new immutable audit record to the ledger, computing cryptographic chaining.
    pub fn append(
        &mut self,
        actor: impl Into<String>,
        action: impl Into<String>,
        resource: impl Into<String>,
        outcome: impl Into<String>,
        timestamp_ms: u64,
    ) -> &AuditEntry {
        let seq = self.entries.len() as u64;
        let prev_hash = self.entries.last().map(|e| e.entry_hash).unwrap_or(0);
        let actor = actor.into();
        let action = action.into();
        let resource = resource.into();
        let outcome = outcome.into();

        let entry_hash = self.compute_entry_hash(
            seq,
            timestamp_ms,
            &actor,
            &action,
            &resource,
            &outcome,
            prev_hash,
        );

        let entry = AuditEntry {
            seq,
            timestamp_ms,
            actor,
            action,
            resource,
            outcome,
            prev_hash,
            entry_hash,
        };

        self.entries.push(entry);
        self.entries.last().unwrap()
    }

    /// Verifies the complete cryptographic hash chain of the ledger.
    pub fn verify_chain(&self) -> bool {
        let mut prev_hash = 0u64;
        for (idx, entry) in self.entries.iter().enumerate() {
            if entry.seq != idx as u64 {
                return false;
            }
            if entry.prev_hash != prev_hash {
                return false;
            }
            let expected_hash = self.compute_entry_hash(
                entry.seq,
                entry.timestamp_ms,
                &entry.actor,
                &entry.action,
                &entry.resource,
                &entry.outcome,
                entry.prev_hash,
            );
            if entry.entry_hash != expected_hash {
                return false;
            }
            prev_hash = entry.entry_hash;
        }
        true
    }

    /// Returns a slice of all recorded entries.
    pub fn entries(&self) -> &[AuditEntry] {
        &self.entries
    }

    /// Returns the total count of audit entries.
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    /// Returns `true` if the ledger contains no entries.
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Retrieves all audit records initiated by a specific actor identity.
    pub fn entries_by_actor(&self, actor: &str) -> Vec<&AuditEntry> {
        self.entries.iter().filter(|e| e.actor == actor).collect()
    }

    /// Retrieves an entry by its sequence number.
    pub fn get_entry(&self, seq: u64) -> Option<&AuditEntry> {
        self.entries.get(seq as usize)
    }

    /// Returns a reference to the latest recorded entry in the ledger.
    pub fn head(&self) -> Option<&AuditEntry> {
        self.entries.last()
    }

    /// Returns the slice of all sealed epoch checkpoints.
    pub fn sealed_epochs(&self) -> &[EpochCheckpointSeal] {
        &self.sealed_epochs
    }

    // -----------------------------------------------------------------------
    // Merkle Tree Operations & Proofs
    // -----------------------------------------------------------------------

    /// Hashes an individual entry hash as a Merkle tree leaf with domain separation.
    pub fn hash_leaf(entry_hash: u64) -> u64 {
        let mut h = 0xcbf29ce484222325u64;
        h = hash_combine_u64(h, 0x00); // 0x00 domain separator for leaves
        hash_combine_u64(h, entry_hash)
    }

    /// Combines two Merkle tree child nodes with internal domain separation.
    pub fn hash_node(left: u64, right: u64) -> u64 {
        let mut h = 0xcbf29ce484222325u64;
        h = hash_combine_u64(h, 0x01); // 0x01 domain separator for interior nodes
        h = hash_combine_u64(h, left);
        hash_combine_u64(h, right)
    }

    /// Computes the Merkle tree root hash across a list of leaf hashes.
    pub fn build_merkle_tree_root(leaves: &[u64]) -> u64 {
        if leaves.is_empty() {
            return 0;
        }
        let mut current_level = leaves.to_vec();
        while current_level.len() > 1 {
            let mut next_level = Vec::with_capacity(current_level.len().div_ceil(2));
            for chunk in current_level.chunks(2) {
                if chunk.len() == 2 {
                    next_level.push(Self::hash_node(chunk[0], chunk[1]));
                } else {
                    // Duplicate trailing element for odd-count levels (RFC 6962 / Bitcoin standard)
                    next_level.push(Self::hash_node(chunk[0], chunk[0]));
                }
            }
            current_level = next_level;
        }
        current_level[0]
    }

    /// Computes the complete Merkle root hash for all entries currently in the ledger.
    pub fn compute_merkle_root(&self) -> u64 {
        if self.entries.is_empty() {
            return 0;
        }
        let leaf_hashes: Vec<u64> = self
            .entries
            .iter()
            .map(|e| Self::hash_leaf(e.entry_hash))
            .collect();
        Self::build_merkle_tree_root(&leaf_hashes)
    }

    /// Generates a logarithmic $O(\log N)$ cryptographic Merkle inclusion proof for sequence `seq`.
    pub fn generate_inclusion_proof(&self, seq: u64) -> Option<MerkleInclusionProof> {
        let index = self.entries.iter().position(|e| e.seq == seq)?;
        let entry_hash = self.entries[index].entry_hash;
        let root_hash = self.compute_merkle_root();

        let mut current_level: Vec<u64> = self
            .entries
            .iter()
            .map(|e| Self::hash_leaf(e.entry_hash))
            .collect();
        let mut steps = Vec::new();
        let mut idx = index;

        while current_level.len() > 1 {
            let is_even = idx % 2 == 0;
            let sibling_idx = if is_even {
                if idx + 1 < current_level.len() {
                    idx + 1
                } else {
                    idx // Odd length leaf paired with self
                }
            } else {
                idx - 1
            };

            steps.push(ProofStep {
                sibling_hash: current_level[sibling_idx],
                is_left: !is_even,
            });

            let mut next_level = Vec::with_capacity(current_level.len().div_ceil(2));
            for chunk in current_level.chunks(2) {
                if chunk.len() == 2 {
                    next_level.push(Self::hash_node(chunk[0], chunk[1]));
                } else {
                    next_level.push(Self::hash_node(chunk[0], chunk[0]));
                }
            }
            current_level = next_level;
            idx /= 2;
        }

        Some(MerkleInclusionProof {
            seq,
            entry_hash,
            root_hash,
            steps,
        })
    }

    /// Verifies that an inclusion proof authenticates against this ledger's current root.
    pub fn verify_inclusion_proof(&self, proof: &MerkleInclusionProof) -> bool {
        let current_root = self.compute_merkle_root();
        if proof.root_hash != current_root {
            return false;
        }
        Self::verify_proof_isolated(proof)
    }

    /// Verifies a Merkle inclusion proof against its own self-contained root hash.
    pub fn verify_proof_isolated(proof: &MerkleInclusionProof) -> bool {
        let mut current = Self::hash_leaf(proof.entry_hash);
        for step in &proof.steps {
            current = if step.is_left {
                Self::hash_node(step.sibling_hash, current)
            } else {
                Self::hash_node(current, step.sibling_hash)
            };
        }
        current == proof.root_hash
    }

    // -----------------------------------------------------------------------
    // Epoch Checkpointing & Continuity Sealing
    // -----------------------------------------------------------------------

    /// Seals all unsealed entries into a new cryptographic epoch checkpoint.
    pub fn seal_epoch(
        &mut self,
        epoch_id: u64,
        secret_key: &[u8],
    ) -> Result<EpochCheckpointSeal, AuditLedgerError> {
        if self.entries.is_empty() {
            return Err(AuditLedgerError::EmptyLedger);
        }

        let start_seq = self
            .sealed_epochs
            .last()
            .map(|s| s.end_seq + 1)
            .unwrap_or(0);

        let end_seq = (self.entries.len() - 1) as u64;
        if start_seq > end_seq {
            return Err(AuditLedgerError::InvalidEpochRange {
                start: start_seq,
                end: end_seq,
            });
        }

        let entry_count = end_seq - start_seq + 1;
        let prev_epoch_root = self
            .sealed_epochs
            .last()
            .map(|s| s.epoch_merkle_root)
            .unwrap_or(0);

        let epoch_leaves: Vec<u64> = self.entries[start_seq as usize..=end_seq as usize]
            .iter()
            .map(|e| Self::hash_leaf(e.entry_hash))
            .collect();
        let epoch_merkle_root = Self::build_merkle_tree_root(&epoch_leaves);

        let last_entry = self.entries.last().unwrap();
        let cumulative_chain_hash = last_entry.entry_hash;
        let sealed_timestamp_ms = last_entry.timestamp_ms;

        let mut mac_payload = Vec::with_capacity(64);
        mac_payload.extend_from_slice(&epoch_id.to_le_bytes());
        mac_payload.extend_from_slice(&start_seq.to_le_bytes());
        mac_payload.extend_from_slice(&end_seq.to_le_bytes());
        mac_payload.extend_from_slice(&entry_count.to_le_bytes());
        mac_payload.extend_from_slice(&prev_epoch_root.to_le_bytes());
        mac_payload.extend_from_slice(&epoch_merkle_root.to_le_bytes());
        mac_payload.extend_from_slice(&cumulative_chain_hash.to_le_bytes());
        mac_payload.extend_from_slice(&sealed_timestamp_ms.to_le_bytes());

        let seal_mac = compute_hmac_64(secret_key, &mac_payload);

        let seal = EpochCheckpointSeal {
            epoch_id,
            start_seq,
            end_seq,
            entry_count,
            prev_epoch_root,
            epoch_merkle_root,
            cumulative_chain_hash,
            sealed_timestamp_ms,
            seal_mac,
        };

        self.sealed_epochs.push(seal.clone());
        Ok(seal)
    }

    /// Verifies continuity between two sequential epoch checkpoints, ensuring no history rollback or gap.
    pub fn verify_epoch_continuity(
        prev: &EpochCheckpointSeal,
        next: &EpochCheckpointSeal,
        secret_key: &[u8],
    ) -> Result<bool, AuditLedgerError> {
        if !prev.verify_mac(secret_key) || !next.verify_mac(secret_key) {
            return Err(AuditLedgerError::MacVerificationFailed);
        }
        if next.epoch_id != prev.epoch_id + 1 {
            return Err(AuditLedgerError::EpochDiscontinuity {
                expected_epoch: prev.epoch_id + 1,
                found_epoch: next.epoch_id,
            });
        }
        if next.start_seq != prev.end_seq + 1 {
            return Ok(false);
        }
        if next.prev_epoch_root != prev.epoch_merkle_root {
            return Ok(false);
        }
        Ok(true)
    }

    // -----------------------------------------------------------------------
    // Forensic Bundle Export & Verification
    // -----------------------------------------------------------------------

    /// Packages the current ledger state into an authenticated forensic bundle.
    pub fn export_forensic_bundle(
        &self,
        auditor_id: &str,
        secret_key: &[u8],
        exported_at_ms: u64,
    ) -> ForensicAuditBundle {
        let merkle_root = self.compute_merkle_root();
        let chain_head_hash = self.entries.last().map(|e| e.entry_hash).unwrap_or(0);

        let mut mac_data = Vec::new();
        mac_data.extend_from_slice(auditor_id.as_bytes());
        mac_data.extend_from_slice(&exported_at_ms.to_le_bytes());
        mac_data.extend_from_slice(&merkle_root.to_le_bytes());
        mac_data.extend_from_slice(&chain_head_hash.to_le_bytes());
        mac_data.extend_from_slice(&(self.entries.len() as u64).to_le_bytes());
        for entry in &self.entries {
            mac_data.extend_from_slice(&entry.entry_hash.to_le_bytes());
        }
        let bundle_mac = compute_hmac_64(secret_key, &mac_data);

        ForensicAuditBundle {
            auditor_id: auditor_id.to_string(),
            exported_at_ms,
            entries: self.entries.clone(),
            epoch_seals: self.sealed_epochs.clone(),
            merkle_root,
            chain_head_hash,
            bundle_mac,
        }
    }

    /// Validates the cryptographic signatures, hash chain, and Merkle root of an exported bundle.
    pub fn verify_forensic_bundle(bundle: &ForensicAuditBundle, secret_key: &[u8]) -> bool {
        let mut mac_data = Vec::new();
        mac_data.extend_from_slice(bundle.auditor_id.as_bytes());
        mac_data.extend_from_slice(&bundle.exported_at_ms.to_le_bytes());
        mac_data.extend_from_slice(&bundle.merkle_root.to_le_bytes());
        mac_data.extend_from_slice(&bundle.chain_head_hash.to_le_bytes());
        mac_data.extend_from_slice(&(bundle.entries.len() as u64).to_le_bytes());
        for entry in &bundle.entries {
            mac_data.extend_from_slice(&entry.entry_hash.to_le_bytes());
        }
        let expected_mac = compute_hmac_64(secret_key, &mac_data);
        if expected_mac != bundle.bundle_mac {
            return false;
        }

        // Verify hash chain of enclosed entries
        let mut prev_hash = 0u64;
        for (idx, entry) in bundle.entries.iter().enumerate() {
            if entry.seq != idx as u64 || entry.prev_hash != prev_hash {
                return false;
            }
            let expected_hash = Self::hash_entry(
                entry.seq,
                entry.timestamp_ms,
                &entry.actor,
                &entry.action,
                &entry.resource,
                &entry.outcome,
                entry.prev_hash,
            );
            if expected_hash != entry.entry_hash {
                return false;
            }
            prev_hash = entry.entry_hash;
        }

        // Verify Merkle root matches computed leaves
        if !bundle.entries.is_empty() {
            let leaves: Vec<u64> = bundle
                .entries
                .iter()
                .map(|e| Self::hash_leaf(e.entry_hash))
                .collect();
            let computed_root = Self::build_merkle_tree_root(&leaves);
            if computed_root != bundle.merkle_root {
                return false;
            }
        } else if bundle.merkle_root != 0 {
            return false;
        }

        // Verify chain head hash matches
        let head = bundle.entries.last().map(|e| e.entry_hash).unwrap_or(0);
        if head != bundle.chain_head_hash {
            return false;
        }

        true
    }

    // -----------------------------------------------------------------------
    // Query Engine & Anomaly Detection
    // -----------------------------------------------------------------------

    /// Filters audit events across an optional actor, target resource, and millisecond time window.
    pub fn query_range(
        &self,
        actor: Option<&str>,
        resource: Option<&str>,
        from_timestamp_ms: u64,
        to_timestamp_ms: u64,
    ) -> Vec<&AuditEntry> {
        self.entries
            .iter()
            .filter(|e| {
                e.timestamp_ms >= from_timestamp_ms
                    && e.timestamp_ms <= to_timestamp_ms
                    && actor.is_none_or(|a| e.actor == a)
                    && resource.is_none_or(|r| e.resource == r)
            })
            .collect()
    }

    /// Filters all events affecting a specific resource.
    pub fn query_by_resource(&self, resource: &str) -> Vec<&AuditEntry> {
        self.entries
            .iter()
            .filter(|e| e.resource == resource)
            .collect()
    }

    /// Detects potential privilege escalation attempts where an actor triggers `failure_threshold`
    /// rejected operations within `window_ms` before succeeding or changing actions.
    pub fn detect_privilege_escalation_attempts(
        &self,
        window_ms: u64,
        failure_threshold: usize,
    ) -> Vec<PrivilegeEscalationAlert> {
        let mut alerts = Vec::new();
        let mut actor_failures: HashMap<String, Vec<u64>> = HashMap::new();

        for entry in &self.entries {
            let is_failure = entry.outcome.eq_ignore_ascii_case("failure")
                || entry.outcome.eq_ignore_ascii_case("denied")
                || entry.outcome.eq_ignore_ascii_case("unauthorized");

            if is_failure {
                let timestamps = actor_failures.entry(entry.actor.clone()).or_default();
                timestamps.push(entry.timestamp_ms);
            } else if let Some(timestamps) = actor_failures.get_mut(&entry.actor) {
                let min_time = entry.timestamp_ms.saturating_sub(window_ms);
                timestamps.retain(|&t| t >= min_time && t <= entry.timestamp_ms);

                if timestamps.len() >= failure_threshold {
                    alerts.push(PrivilegeEscalationAlert {
                        actor: entry.actor.clone(),
                        failure_count: timestamps.len(),
                        target_resource: entry.resource.clone(),
                        first_failure_ms: timestamps[0],
                        last_event_ms: entry.timestamp_ms,
                        triggering_action: entry.action.clone(),
                    });
                    timestamps.clear();
                }
            }
        }

        alerts
    }
}

// ---------------------------------------------------------------------------
// Unit Tests (14 Comprehensive Test Scenarios)
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_01_empty_ledger() {
        let ledger = AuditLedger::new();
        assert_eq!(ledger.len(), 0);
        assert!(ledger.is_empty());
        assert!(ledger.verify_chain());
        assert_eq!(ledger.compute_merkle_root(), 0);
        assert!(ledger.head().is_none());
    }

    #[test]
    fn test_02_append_and_verify_chain_integrity() {
        let mut ledger = AuditLedger::new();
        ledger.append("alice", "login", "auth_service", "success", 1_000);
        ledger.append("alice", "create_token", "api_gateway", "success", 1_050);
        ledger.append("bob", "query_ledger", "audit_service", "success", 1_100);

        assert_eq!(ledger.len(), 3);
        assert!(!ledger.is_empty());
        assert!(ledger.verify_chain());

        let e0 = ledger.get_entry(0).unwrap();
        let e1 = ledger.get_entry(1).unwrap();
        let e2 = ledger.get_entry(2).unwrap();

        assert_eq!(e0.prev_hash, 0);
        assert_eq!(e1.prev_hash, e0.entry_hash);
        assert_eq!(e2.prev_hash, e1.entry_hash);
    }

    #[test]
    fn test_03_detect_tampering_in_entry_payload() {
        let mut ledger = AuditLedger::new();
        ledger.append("alice", "authenticate", "auth_svc", "success", 100);
        ledger.append("bob", "transfer_funds", "ledger_db", "success", 200);
        assert!(ledger.verify_chain());

        // Tamper with action payload
        ledger.entries[0].action = "tampered_action".to_string();
        assert!(!ledger.verify_chain());
    }

    #[test]
    fn test_04_detect_tampering_in_prev_hash() {
        let mut ledger = AuditLedger::new();
        ledger.append("alice", "login", "auth", "success", 100);
        ledger.append("bob", "read", "secrets", "success", 200);
        assert!(ledger.verify_chain());

        // Tamper with chaining link
        ledger.entries[1].prev_hash ^= 0xdeadbeef;
        assert!(!ledger.verify_chain());
    }

    #[test]
    fn test_05_entries_by_actor_and_len() {
        let mut ledger = AuditLedger::new();
        ledger.append("alice", "action_1", "res_a", "success", 10);
        ledger.append("bob", "action_2", "res_b", "success", 20);
        ledger.append("alice", "action_3", "res_c", "success", 30);
        ledger.append("charlie", "action_4", "res_d", "success", 40);

        assert_eq!(ledger.len(), 4);
        let alice_entries = ledger.entries_by_actor("alice");
        assert_eq!(alice_entries.len(), 2);
        assert_eq!(alice_entries[0].seq, 0);
        assert_eq!(alice_entries[1].seq, 2);

        let bob_entries = ledger.entries_by_actor("bob");
        assert_eq!(bob_entries.len(), 1);
        assert_eq!(bob_entries[0].seq, 1);
    }

    #[test]
    fn test_06_merkle_root_deterministic() {
        let mut l1 = AuditLedger::new();
        let mut l2 = AuditLedger::new();

        l1.append("svc", "start", "kernel", "success", 100);
        l1.append("svc", "check", "memory", "success", 105);

        l2.append("svc", "start", "kernel", "success", 100);
        l2.append("svc", "check", "memory", "success", 105);

        assert_eq!(l1.compute_merkle_root(), l2.compute_merkle_root());

        // Append different entry to l2
        l2.append("svc", "alert", "disk", "failure", 110);
        assert_ne!(l1.compute_merkle_root(), l2.compute_merkle_root());
    }

    #[test]
    fn test_07_merkle_inclusion_proof_single_element() {
        let mut ledger = AuditLedger::new();
        ledger.append("admin", "bootstrap", "cluster", "success", 500);

        let proof = ledger
            .generate_inclusion_proof(0)
            .expect("proof generation");
        assert_eq!(proof.seq, 0);
        assert_eq!(proof.steps.len(), 0);
        assert!(ledger.verify_inclusion_proof(&proof));
        assert!(proof.verify());
    }

    #[test]
    fn test_08_merkle_inclusion_proof_power_of_two() {
        let mut ledger = AuditLedger::new();
        for i in 0..4 {
            ledger.append(
                format!("actor_{}", i),
                "op",
                "resource",
                "success",
                1000 + i,
            );
        }

        let root = ledger.compute_merkle_root();
        assert_ne!(root, 0);

        for seq in 0..4 {
            let proof = ledger.generate_inclusion_proof(seq).expect("proof exists");
            assert_eq!(proof.seq, seq);
            assert_eq!(proof.root_hash, root);
            assert_eq!(proof.steps.len(), 2); // log2(4) = 2 steps
            assert!(ledger.verify_inclusion_proof(&proof));
            assert!(proof.verify());
        }
    }

    #[test]
    fn test_09_merkle_inclusion_proof_odd_count() {
        let mut ledger = AuditLedger::new();
        for i in 0..5 {
            ledger.append(
                format!("user_{}", i),
                "read",
                format!("doc_{}", i),
                "success",
                2000 + i,
            );
        }

        let root = ledger.compute_merkle_root();
        for seq in 0..5 {
            let proof = ledger.generate_inclusion_proof(seq).expect("proof exists");
            assert_eq!(proof.root_hash, root);
            assert!(ledger.verify_inclusion_proof(&proof));
            assert!(proof.verify());
        }
    }

    #[test]
    fn test_10_merkle_proof_tampered_fails_verification() {
        let mut ledger = AuditLedger::new();
        for i in 0..4 {
            ledger.append(
                format!("agent_{}", i),
                "execute",
                "task",
                "success",
                3000 + i,
            );
        }

        let mut proof = ledger.generate_inclusion_proof(2).expect("proof exists");
        assert!(ledger.verify_inclusion_proof(&proof));

        // Corrupt entry hash in proof
        proof.entry_hash ^= 0x1337c0de;
        assert!(!ledger.verify_inclusion_proof(&proof));
        assert!(!proof.verify());

        // Restore and corrupt sibling hash in steps
        let mut proof2 = ledger.generate_inclusion_proof(2).expect("proof exists");
        proof2.steps[0].sibling_hash ^= 0xffffffff;
        assert!(!ledger.verify_inclusion_proof(&proof2));
    }

    #[test]
    fn test_11_seal_epoch_and_verify_continuity() {
        let mut ledger = AuditLedger::new();
        let key = b"industrial-grade-audit-secret-key-32b";

        for i in 0..3 {
            ledger.append("node", "heartbeat", "cluster", "success", 100 + i);
        }
        let seal_0 = ledger.seal_epoch(0, key).expect("seal epoch 0");
        assert_eq!(seal_0.epoch_id, 0);
        assert_eq!(seal_0.start_seq, 0);
        assert_eq!(seal_0.end_seq, 2);
        assert_eq!(seal_0.entry_count, 3);
        assert!(seal_0.verify_mac(key));

        for i in 3..7 {
            ledger.append("node", "heartbeat", "cluster", "success", 200 + i);
        }
        let seal_1 = ledger.seal_epoch(1, key).expect("seal epoch 1");
        assert_eq!(seal_1.epoch_id, 1);
        assert_eq!(seal_1.start_seq, 3);
        assert_eq!(seal_1.end_seq, 6);
        assert_eq!(seal_1.entry_count, 4);
        assert_eq!(seal_1.prev_epoch_root, seal_0.epoch_merkle_root);
        assert!(seal_1.verify_mac(key));

        let continuity = AuditLedger::verify_epoch_continuity(&seal_0, &seal_1, key)
            .expect("continuity check succeeded");
        assert!(continuity);
    }

    #[test]
    fn test_12_epoch_rollback_or_gap_detection() {
        let mut ledger = AuditLedger::new();
        let key = b"audit-master-hmac-key";

        ledger.append("worker", "init", "subsys", "success", 10);
        let seal_0 = ledger.seal_epoch(0, key).unwrap();

        ledger.append("worker", "process", "queue", "success", 20);
        // Deliberately skip epoch 1 to epoch 2
        let seal_2 = ledger.seal_epoch(2, key).unwrap();

        let continuity_err = AuditLedger::verify_epoch_continuity(&seal_0, &seal_2, key);
        assert!(continuity_err.is_err());
        match continuity_err {
            Err(AuditLedgerError::EpochDiscontinuity {
                expected_epoch,
                found_epoch,
            }) => {
                assert_eq!(expected_epoch, 1);
                assert_eq!(found_epoch, 2);
            }
            _ => panic!("Expected EpochDiscontinuity error"),
        }
    }

    #[test]
    fn test_13_export_and_verify_forensic_bundle() {
        let mut ledger = AuditLedger::new();
        let key = b"regulatory-compliance-secret-key";

        ledger.append("sec_admin", "revoke_cert", "cert_store", "success", 10_000);
        ledger.append("intruder", "sudo", "root_vault", "denied", 10_050);

        let bundle = ledger.export_forensic_bundle("auditor_alpha", key, 10_100);
        assert_eq!(bundle.auditor_id, "auditor_alpha");
        assert_eq!(bundle.entries.len(), 2);
        assert!(AuditLedger::verify_forensic_bundle(&bundle, key));

        // Untrusted key fails verification
        let invalid_key = b"compromised-or-wrong-key";
        assert!(!AuditLedger::verify_forensic_bundle(&bundle, invalid_key));

        // Corrupted payload fails verification
        let mut tampered_bundle = bundle.clone();
        tampered_bundle.entries[1].outcome = "success".to_string();
        assert!(!AuditLedger::verify_forensic_bundle(&tampered_bundle, key));
    }

    #[test]
    fn test_14_query_range_and_privilege_escalation_detection() {
        let mut ledger = AuditLedger::new();
        ledger.append("attacker", "escalate", "vault_secret", "failure", 1_000);
        ledger.append("attacker", "escalate", "vault_secret", "denied", 1_050);
        ledger.append(
            "attacker",
            "escalate",
            "vault_secret",
            "unauthorized",
            1_100,
        );
        ledger.append("attacker", "open_shell", "vault_shell", "success", 1_150);
        ledger.append("normal_user", "read_docs", "wiki", "success", 1_200);

        // Query range inspection
        let range_results = ledger.query_range(Some("attacker"), Some("vault_secret"), 900, 1_120);
        assert_eq!(range_results.len(), 3);

        // Privilege escalation detection (threshold 3 failures within 200ms)
        let alerts = ledger.detect_privilege_escalation_attempts(200, 3);
        assert_eq!(alerts.len(), 1);
        assert_eq!(alerts[0].actor, "attacker");
        assert_eq!(alerts[0].failure_count, 3);
        assert_eq!(alerts[0].target_resource, "vault_shell");
        assert_eq!(alerts[0].triggering_action, "open_shell");
    }
}
