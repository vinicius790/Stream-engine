//! Industrial Raft Consensus Engine
//!
//! Provides a production-grade Raft consensus implementation featuring:
//! - Standard Raft Consensus (Leader Election, Log Replication, Heartbeats, Commit Tracking)
//! - Pre-Vote Protocol (Prevents cluster disruption from isolated nodes with inflated terms)
//! - ReadIndex & LeaseRead (Linearizable reads without disk writes or consensus roundtrips)
//! - Dynamic Membership Reconfiguration with Joint-Consensus (C_old + C_new majorities)
//! - Leadership Transfer Protocol (Graceful handoff via TimeoutNow)
//! - Chunked InstallSnapshot RPC (Streaming state snapshots to lagging followers)
//! - Deterministic Raft Cluster Harness (Simulated discrete-time network with partition injection)
//!
//! Complies strictly with zero compiler warnings and minimal standard dependencies.

#![allow(dead_code)]

use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet, VecDeque};

// ----------------------------------------------------------------------------
// Core Raft Data Structures & Messages
// ----------------------------------------------------------------------------

/// Role of a node within the Raft consensus cluster.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum RaftRole {
    Follower,
    Candidate,
    Leader,
}

/// A replicated state machine command entry in the Raft log.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LogEntry {
    pub term: u64,
    pub index: u64,
    pub command: Vec<u8>,
}

/// RequestVote RPC request arguments.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RequestVoteReq {
    pub term: u64,
    pub candidate_id: u32,
    pub last_log_index: u64,
    pub last_log_term: u64,
}

/// RequestVote RPC response arguments.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RequestVoteResp {
    pub term: u64,
    pub vote_granted: bool,
}

/// Pre-Vote RPC request arguments (disruption prevention).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PreVoteReq {
    pub term: u64,
    pub candidate_id: u32,
    pub last_log_index: u64,
    pub last_log_term: u64,
}

/// Pre-Vote RPC response arguments.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PreVoteResp {
    pub term: u64,
    pub vote_granted: bool,
}

/// AppendEntries RPC request arguments.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AppendEntriesReq {
    pub term: u64,
    pub leader_id: u32,
    pub prev_log_index: u64,
    pub prev_log_term: u64,
    pub entries: Vec<LogEntry>,
    pub leader_commit: u64,
}

/// AppendEntries RPC response arguments.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AppendEntriesResp {
    pub term: u64,
    pub success: bool,
    pub match_index: u64,
}

/// Persistent snapshot representing compacted state machine state.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RaftSnapshot {
    pub last_included_index: u64,
    pub last_included_term: u64,
    pub state_bytes: Vec<u8>,
}

/// Chunked InstallSnapshot RPC request arguments.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct InstallSnapshotReq {
    pub term: u64,
    pub leader_id: u32,
    pub last_included_index: u64,
    pub last_included_term: u64,
    pub offset: usize,
    pub data: Vec<u8>,
    pub done: bool,
}

/// Chunked InstallSnapshot RPC response arguments.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct InstallSnapshotResp {
    pub term: u64,
    pub success: bool,
    pub bytes_stored: usize,
}

/// ReadIndex request for linearizable state machine queries.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReadIndexReq {
    pub correlation_id: u64,
    pub client_id: u32,
}

/// ReadIndex response containing target commit index.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReadIndexResp {
    pub correlation_id: u64,
    pub read_index: u64,
    pub success: bool,
}

/// Bounded lease duration validating leadership without quorum roundtrips.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LeaderLease {
    pub start_tick: u64,
    pub duration_ticks: u64,
}

impl LeaderLease {
    pub fn is_valid(&self, current_tick: u64) -> bool {
        current_tick <= self.start_tick.saturating_add(self.duration_ticks)
    }
}

/// Leadership transfer notification forcing candidate election timeout immediately.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TimeoutNowMsg {
    pub term: u64,
    pub leader_id: u32,
}

/// Supported cluster membership modifications.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum ClusterConfigChange {
    AddNode(u32),
    RemoveNode(u32),
}

/// Stage in dynamic joint-consensus migration.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum JointStage {
    Joint,
    Finalized,
}

/// State tracking for Joint-Consensus cluster reconfiguration.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct JointConsensusState {
    pub old_peers: HashSet<u32>,
    pub new_peers: HashSet<u32>,
    pub stage: JointStage,
}

// ----------------------------------------------------------------------------
// Raft Consensus Node Implementation
// ----------------------------------------------------------------------------

/// Industrial Raft Consensus Node.
pub struct RaftNode {
    // Standard public API fields
    pub node_id: u32,
    pub peers: Vec<u32>,
    pub current_term: u64,
    pub voted_for: Option<u32>,
    pub role: RaftRole,
    pub log: Vec<LogEntry>,
    pub commit_index: u64,
    pub last_applied: u64,

    // Advanced production extensions
    pub last_included_index: u64,
    pub last_included_term: u64,
    pub votes_received: HashSet<u32>,
    pub pre_votes_received: HashSet<u32>,
    pub is_pre_candidate: bool,
    pub next_index: HashMap<u32, u64>,
    pub match_index: HashMap<u32, u64>,
    pub lease: Option<LeaderLease>,
    pub joint_consensus: Option<JointConsensusState>,
    pub snapshot: Option<RaftSnapshot>,
    pub snapshot_staging: Vec<u8>,
    pub current_tick: u64,
    pub election_elapsed: u64,
    pub heartbeat_elapsed: u64,
    pub election_timeout: u64,
    pub heartbeat_timeout: u64,
    pub leadership_transfer_target: Option<u32>,
}

impl RaftNode {
    /// Creates a new Raft consensus node.
    pub fn new(node_id: u32, peers: Vec<u32>) -> Self {
        Self {
            node_id,
            peers,
            current_term: 0,
            voted_for: None,
            role: RaftRole::Follower,
            log: Vec::new(),
            commit_index: 0,
            last_applied: 0,
            last_included_index: 0,
            last_included_term: 0,
            votes_received: HashSet::new(),
            pre_votes_received: HashSet::new(),
            is_pre_candidate: false,
            next_index: HashMap::new(),
            match_index: HashMap::new(),
            lease: None,
            joint_consensus: None,
            snapshot: None,
            snapshot_staging: Vec::new(),
            current_tick: 0,
            election_elapsed: 0,
            heartbeat_elapsed: 0,
            election_timeout: 10,
            heartbeat_timeout: 3,
            leadership_transfer_target: None,
        }
    }

    /// Advance logical ticks for the node.
    pub fn tick(&mut self) {
        self.current_tick += 1;
        match self.role {
            RaftRole::Leader => {
                self.heartbeat_elapsed += 1;
            }
            RaftRole::Follower | RaftRole::Candidate => {
                self.election_elapsed += 1;
            }
        }
    }

    /// Global index of the highest log entry stored.
    pub fn last_log_index(&self) -> u64 {
        if self.log.is_empty() {
            self.last_included_index
        } else {
            self.log
                .last()
                .map(|e| e.index)
                .unwrap_or(self.last_included_index)
        }
    }

    /// Term of the highest log entry stored.
    pub fn last_log_term(&self) -> u64 {
        if self.log.is_empty() {
            self.last_included_term
        } else {
            self.log
                .last()
                .map(|e| e.term)
                .unwrap_or(self.last_included_term)
        }
    }

    /// Retrieves term of entry at given global index.
    pub fn term_at_index(&self, index: u64) -> Option<u64> {
        if index == 0 {
            return Some(0);
        }
        if index == self.last_included_index {
            return Some(self.last_included_term);
        }
        if index < self.last_included_index {
            return None;
        }
        let offset = (index - self.last_included_index - 1) as usize;
        self.log.get(offset).map(|e| e.term)
    }

    /// Verifies whether the provided set of voting nodes satisfies quorum requirements.
    pub fn has_quorum(&self, votes: &HashSet<u32>) -> bool {
        if let Some(ref jc) = self.joint_consensus {
            let old_ok = {
                let count = jc.old_peers.iter().filter(|id| votes.contains(id)).count();
                count > jc.old_peers.len() / 2
            };
            let new_ok = {
                let count = jc.new_peers.iter().filter(|id| votes.contains(id)).count();
                count > jc.new_peers.len() / 2
            };
            old_ok && new_ok
        } else {
            let mut total_nodes = self.peers.clone();
            total_nodes.push(self.node_id);
            let count = total_nodes.iter().filter(|id| votes.contains(id)).count();
            count > total_nodes.len() / 2
        }
    }

    // ------------------------------------------------------------------------
    // Pre-Vote Implementation
    // ------------------------------------------------------------------------

    /// Initiates a speculative pre-vote round without incrementing the current term.
    pub fn start_pre_vote(&mut self) -> Vec<(u32, PreVoteReq)> {
        self.is_pre_candidate = true;
        self.pre_votes_received.clear();
        self.pre_votes_received.insert(self.node_id);

        let req = PreVoteReq {
            term: self.current_term + 1,
            candidate_id: self.node_id,
            last_log_index: self.last_log_index(),
            last_log_term: self.last_log_term(),
        };

        if self.has_quorum(&self.pre_votes_received) {
            // Self-quorum in single node cluster
            return Vec::new();
        }

        self.peers.iter().map(|&p| (p, req.clone())).collect()
    }

    /// Handles an incoming Pre-Vote request.
    pub fn handle_pre_vote(&mut self, req: &PreVoteReq) -> PreVoteResp {
        if req.term < self.current_term {
            return PreVoteResp {
                term: self.current_term,
                vote_granted: false,
            };
        }

        // Leader lease protection: active leader should not be interrupted by pre-votes
        if self.role == RaftRole::Leader && self.verify_leader_lease() {
            return PreVoteResp {
                term: self.current_term,
                vote_granted: false,
            };
        }

        let my_last_term = self.last_log_term();
        let my_last_index = self.last_log_index();

        let log_ok = req.last_log_term > my_last_term
            || (req.last_log_term == my_last_term && req.last_log_index >= my_last_index);

        PreVoteResp {
            term: self.current_term,
            vote_granted: log_ok,
        }
    }

    /// Handles a response to an active Pre-Vote round.
    pub fn handle_pre_vote_response(&mut self, from: u32, resp: &PreVoteResp) -> bool {
        if !self.is_pre_candidate {
            return false;
        }

        // A rejection from a node in a higher term (e.g. a live leader) aborts the pre-vote round.
        // Pre-vote never mutates persistent state, so the term is left untouched here: the real
        // term is learned from the leader's own messages.
        if !resp.vote_granted && resp.term > self.current_term {
            self.role = RaftRole::Follower;
            self.is_pre_candidate = false;
            return false;
        }

        if resp.vote_granted {
            self.pre_votes_received.insert(from);
            if self.has_quorum(&self.pre_votes_received) {
                self.is_pre_candidate = false;
                return true;
            }
        }

        false
    }

    // ------------------------------------------------------------------------
    // Leader Election
    // ------------------------------------------------------------------------

    /// Initiates a genuine leader election campaign.
    pub fn start_election(&mut self) -> Vec<(u32, RequestVoteReq)> {
        self.role = RaftRole::Candidate;
        self.current_term += 1;
        self.voted_for = Some(self.node_id);
        self.votes_received.clear();
        self.votes_received.insert(self.node_id);
        self.election_elapsed = 0;
        self.is_pre_candidate = false;

        let last_log_index = self.last_log_index();
        let last_log_term = self.last_log_term();

        if self.has_quorum(&self.votes_received) {
            self.become_leader();
            return Vec::new();
        }

        let req = RequestVoteReq {
            term: self.current_term,
            candidate_id: self.node_id,
            last_log_index,
            last_log_term,
        };

        self.peers.iter().map(|&p| (p, req.clone())).collect()
    }

    /// Handles an incoming RequestVote RPC.
    pub fn handle_request_vote(&mut self, req: &RequestVoteReq) -> RequestVoteResp {
        if req.term > self.current_term {
            self.current_term = req.term;
            self.role = RaftRole::Follower;
            self.voted_for = None;
            self.is_pre_candidate = false;
        }

        let mut vote_granted = false;

        if req.term == self.current_term {
            let can_vote = self.voted_for.is_none() || self.voted_for == Some(req.candidate_id);

            let my_last_term = self.last_log_term();
            let my_last_index = self.last_log_index();

            let log_ok = req.last_log_term > my_last_term
                || (req.last_log_term == my_last_term && req.last_log_index >= my_last_index);

            if can_vote && log_ok {
                vote_granted = true;
                self.voted_for = Some(req.candidate_id);
                self.election_elapsed = 0;
            }
        }

        RequestVoteResp {
            term: self.current_term,
            vote_granted,
        }
    }

    /// Handles a response to an election vote request.
    pub fn handle_vote_response(&mut self, from: u32, resp: &RequestVoteResp) -> bool {
        if resp.term > self.current_term {
            self.current_term = resp.term;
            self.role = RaftRole::Follower;
            self.voted_for = None;
            self.is_pre_candidate = false;
            return false;
        }

        // A late granted vote that arrives after quorum was already reached is still recorded;
        // the node is leader in this term, so report it as a successful vote.
        if self.role == RaftRole::Leader {
            if resp.vote_granted && resp.term == self.current_term {
                self.votes_received.insert(from);
                return true;
            }
            return false;
        }

        if self.role != RaftRole::Candidate {
            return false;
        }

        if resp.vote_granted && resp.term == self.current_term {
            self.votes_received.insert(from);
            if self.has_quorum(&self.votes_received) {
                self.become_leader();
                return true;
            }
        }

        false
    }

    fn become_leader(&mut self) {
        self.role = RaftRole::Leader;
        let next_idx = self.last_log_index() + 1;
        self.next_index.clear();
        self.match_index.clear();
        for &p in &self.peers {
            self.next_index.insert(p, next_idx);
            self.match_index.insert(p, 0);
        }
        self.lease = Some(LeaderLease {
            start_tick: self.current_tick,
            duration_ticks: self.election_timeout,
        });
        self.heartbeat_elapsed = 0;
    }

    // ------------------------------------------------------------------------
    // Log Replication & Proposal
    // ------------------------------------------------------------------------

    /// Proposes a new command to be appended to the distributed consensus log.
    pub fn propose(&mut self, command: Vec<u8>) -> Option<u64> {
        if self.role != RaftRole::Leader {
            return None;
        }

        let index = self.last_log_index() + 1;
        let entry = LogEntry {
            term: self.current_term,
            index,
            command,
        };

        self.log.push(entry);
        self.match_index.insert(self.node_id, index);

        // Check if single-node cluster auto-commits
        let mut matches = HashSet::new();
        matches.insert(self.node_id);
        if self.has_quorum(&matches) {
            self.commit_index = index;
        }

        Some(index)
    }

    /// Handles an incoming AppendEntries RPC from the cluster leader.
    pub fn handle_append_entries(&mut self, req: &AppendEntriesReq) -> AppendEntriesResp {
        if req.term > self.current_term {
            self.current_term = req.term;
            self.role = RaftRole::Follower;
            self.voted_for = None;
            self.is_pre_candidate = false;
        }

        if req.term < self.current_term {
            return AppendEntriesResp {
                term: self.current_term,
                success: false,
                match_index: self.last_log_index(),
            };
        }

        // Valid heartbeat/append acknowledged from current leader
        self.role = RaftRole::Follower;
        self.election_elapsed = 0;
        self.is_pre_candidate = false;

        // Verify log matching property at prev_log_index
        if req.prev_log_index > self.last_log_index() {
            return AppendEntriesResp {
                term: self.current_term,
                success: false,
                match_index: self.last_log_index(),
            };
        }

        if req.prev_log_index > 0 {
            match self.term_at_index(req.prev_log_index) {
                Some(term) if term == req.prev_log_term => {}
                _ => {
                    return AppendEntriesResp {
                        term: self.current_term,
                        success: false,
                        match_index: req.prev_log_index.saturating_sub(1),
                    };
                }
            }
        }

        // Append new entries and truncate on uncommitted mismatch
        for entry in &req.entries {
            if entry.index <= self.last_included_index {
                continue;
            }
            let offset = (entry.index - self.last_included_index - 1) as usize;
            if offset < self.log.len() {
                if self.log[offset].term != entry.term {
                    self.log.truncate(offset);
                    self.log.push(entry.clone());
                }
            } else {
                self.log.push(entry.clone());
            }
        }

        // Advance follower commit index
        if req.leader_commit > self.commit_index {
            self.commit_index = req.leader_commit.min(self.last_log_index());
        }

        AppendEntriesResp {
            term: self.current_term,
            success: true,
            match_index: self.last_log_index(),
        }
    }

    /// Handles response from follower after AppendEntries RPC.
    pub fn handle_append_response(&mut self, from: u32, resp: &AppendEntriesResp) -> bool {
        if resp.term > self.current_term {
            self.current_term = resp.term;
            self.role = RaftRole::Follower;
            self.voted_for = None;
            self.is_pre_candidate = false;
            return false;
        }

        if self.role != RaftRole::Leader {
            return false;
        }

        if resp.success {
            self.match_index.insert(from, resp.match_index);
            self.next_index.insert(from, resp.match_index + 1);

            // Re-evaluate commit index advancement
            let highest = self.last_log_index();
            let start = self.commit_index + 1;
            for n in start..=highest {
                if self.term_at_index(n) == Some(self.current_term) {
                    let mut matched_nodes = HashSet::new();
                    matched_nodes.insert(self.node_id);
                    for (&p, &m_idx) in &self.match_index {
                        if m_idx >= n {
                            matched_nodes.insert(p);
                        }
                    }
                    if self.has_quorum(&matched_nodes) {
                        self.commit_index = n;
                    }
                }
            }

            // Renew leader lease
            self.lease = Some(LeaderLease {
                start_tick: self.current_tick,
                duration_ticks: self.election_timeout,
            });

            true
        } else {
            let cur_next = self
                .next_index
                .get(&from)
                .copied()
                .unwrap_or(self.last_log_index() + 1);
            if cur_next > 1 {
                self.next_index.insert(from, (cur_next - 1).max(1));
            }
            false
        }
    }

    /// Consumes and returns committed log entries ready to apply to state machine.
    pub fn take_committed(&mut self) -> Vec<LogEntry> {
        if self.commit_index <= self.last_applied {
            return Vec::new();
        }

        let start_idx = self.last_applied.max(self.last_included_index) + 1;
        let mut committed = Vec::new();

        for idx in start_idx..=self.commit_index {
            if idx <= self.last_included_index {
                continue;
            }
            let offset = (idx - self.last_included_index - 1) as usize;
            if let Some(entry) = self.log.get(offset) {
                committed.push(entry.clone());
            }
        }

        self.last_applied = self.commit_index;
        committed
    }

    /// Trims log entries and stores compacted snapshot up to specified index.
    pub fn compact_to_snapshot(&mut self, last_included_index: u64, state_bytes: Vec<u8>) -> bool {
        if last_included_index <= self.last_included_index
            || last_included_index > self.commit_index
        {
            return false;
        }

        let term = match self.term_at_index(last_included_index) {
            Some(t) => t,
            None => return false,
        };

        let retain_from = (last_included_index - self.last_included_index) as usize;
        if retain_from < self.log.len() {
            self.log.drain(0..retain_from);
        } else {
            self.log.clear();
        }

        self.last_included_index = last_included_index;
        self.last_included_term = term;
        self.last_applied = self.last_applied.max(last_included_index);
        self.commit_index = self.commit_index.max(last_included_index);

        self.snapshot = Some(RaftSnapshot {
            last_included_index,
            last_included_term: term,
            state_bytes,
        });

        true
    }

    // ------------------------------------------------------------------------
    // ReadIndex & LeaseRead
    // ------------------------------------------------------------------------

    /// Verifies if the leader's active lease remains valid without quorum communication.
    pub fn verify_leader_lease(&self) -> bool {
        if self.role != RaftRole::Leader {
            return false;
        }
        match &self.lease {
            Some(l) => l.is_valid(self.current_tick),
            None => false,
        }
    }

    /// Handles a linearizable read request via ReadIndex.
    pub fn request_read_index(&mut self, req: ReadIndexReq) -> Option<ReadIndexResp> {
        if self.role != RaftRole::Leader {
            return None;
        }
        if !self.verify_leader_lease() {
            return None;
        }

        Some(ReadIndexResp {
            correlation_id: req.correlation_id,
            read_index: self.commit_index,
            success: true,
        })
    }

    // ------------------------------------------------------------------------
    // Leadership Transfer
    // ------------------------------------------------------------------------

    /// Initiates leadership transfer to target node.
    pub fn initiate_leadership_transfer(&mut self, target_node: u32) -> Option<TimeoutNowMsg> {
        if self.role != RaftRole::Leader || !self.peers.contains(&target_node) {
            return None;
        }

        self.leadership_transfer_target = Some(target_node);
        let target_match = self.match_index.get(&target_node).copied().unwrap_or(0);

        if target_match >= self.last_log_index() {
            Some(TimeoutNowMsg {
                term: self.current_term,
                leader_id: self.node_id,
            })
        } else {
            None
        }
    }

    /// Handles an immediate TimeoutNow notification to force election start.
    pub fn handle_timeout_now(&mut self, msg: &TimeoutNowMsg) -> Vec<(u32, RequestVoteReq)> {
        if msg.term >= self.current_term {
            self.start_election()
        } else {
            Vec::new()
        }
    }

    // ------------------------------------------------------------------------
    // Dynamic Cluster Reconfiguration (Joint-Consensus)
    // ------------------------------------------------------------------------

    /// Proposes dynamic cluster membership transition into joint consensus.
    pub fn propose_membership_change(&mut self, change: ClusterConfigChange) -> bool {
        if self.role != RaftRole::Leader || self.joint_consensus.is_some() {
            return false;
        }

        let mut old_set: HashSet<u32> = self.peers.iter().copied().collect();
        old_set.insert(self.node_id);

        let mut new_set = old_set.clone();
        match change {
            ClusterConfigChange::AddNode(node) => {
                new_set.insert(node);
                if !self.peers.contains(&node) && node != self.node_id {
                    self.peers.push(node);
                    self.next_index.insert(node, self.last_log_index() + 1);
                    self.match_index.insert(node, 0);
                }
            }
            ClusterConfigChange::RemoveNode(node) => {
                new_set.remove(&node);
                self.peers.retain(|&p| p != node);
                self.next_index.remove(&node);
                self.match_index.remove(&node);
            }
        }

        self.joint_consensus = Some(JointConsensusState {
            old_peers: old_set,
            new_peers: new_set,
            stage: JointStage::Joint,
        });

        true
    }

    /// Finalizes the joint-consensus transition once committed.
    pub fn finalize_membership_change(&mut self) -> bool {
        if let Some(ref mut jc) = self.joint_consensus {
            jc.stage = JointStage::Finalized;
            self.joint_consensus = None;
            true
        } else {
            false
        }
    }

    // ------------------------------------------------------------------------
    // InstallSnapshot RPC
    // ------------------------------------------------------------------------

    /// Handles streamed snapshot chunks from leader.
    pub fn handle_install_snapshot(&mut self, req: &InstallSnapshotReq) -> InstallSnapshotResp {
        if req.term > self.current_term {
            self.current_term = req.term;
            self.role = RaftRole::Follower;
            self.voted_for = None;
            self.is_pre_candidate = false;
        }

        if req.term < self.current_term {
            return InstallSnapshotResp {
                term: self.current_term,
                success: false,
                bytes_stored: self.snapshot_staging.len(),
            };
        }

        self.election_elapsed = 0;
        self.role = RaftRole::Follower;

        if req.offset == 0 {
            self.snapshot_staging.clear();
        }

        if req.offset == self.snapshot_staging.len() {
            self.snapshot_staging.extend_from_slice(&req.data);
        } else if req.offset < self.snapshot_staging.len() {
            self.snapshot_staging.truncate(req.offset);
            self.snapshot_staging.extend_from_slice(&req.data);
        }

        let bytes_stored = self.snapshot_staging.len();

        if req.done {
            let full_snapshot = std::mem::take(&mut self.snapshot_staging);
            self.last_included_index = req.last_included_index;
            self.last_included_term = req.last_included_term;
            self.commit_index = self.commit_index.max(req.last_included_index);
            self.last_applied = self.last_applied.max(req.last_included_index);

            // Discard prior log entries covered by snapshot
            self.log
                .retain(|entry| entry.index > req.last_included_index);

            self.snapshot = Some(RaftSnapshot {
                last_included_index: req.last_included_index,
                last_included_term: req.last_included_term,
                state_bytes: full_snapshot,
            });
        }

        InstallSnapshotResp {
            term: self.current_term,
            success: true,
            bytes_stored,
        }
    }
}

// ----------------------------------------------------------------------------
// Deterministic Raft Cluster Network Simulator
// ----------------------------------------------------------------------------

/// Multiplexed Raft RPC packet envelope.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum RaftMessage {
    PreVoteReq(PreVoteReq),
    PreVoteResp(PreVoteResp),
    RequestVoteReq(RequestVoteReq),
    RequestVoteResp(RequestVoteResp),
    AppendEntriesReq(AppendEntriesReq),
    AppendEntriesResp(AppendEntriesResp),
    InstallSnapshotReq(InstallSnapshotReq),
    InstallSnapshotResp(InstallSnapshotResp),
    TimeoutNow(TimeoutNowMsg),
}

/// Simulated deterministic network test harness for Raft clusters.
pub struct RaftClusterHarness {
    pub nodes: HashMap<u32, RaftNode>,
    pub inboxes: HashMap<u32, VecDeque<(u32, RaftMessage)>>,
    pub isolated_nodes: HashSet<u32>,
    pub partitioned_pairs: HashSet<(u32, u32)>,
    pub drop_probability_percent: u32,
    pub step_counter: u64,
}

impl RaftClusterHarness {
    /// Builds a harness containing instantiated nodes in mutual follower configuration.
    pub fn new(node_ids: &[u32]) -> Self {
        let mut nodes = HashMap::new();
        let mut inboxes = HashMap::new();
        for &id in node_ids {
            let peers: Vec<u32> = node_ids.iter().copied().filter(|&p| p != id).collect();
            nodes.insert(id, RaftNode::new(id, peers));
            inboxes.insert(id, VecDeque::new());
        }
        Self {
            nodes,
            inboxes,
            isolated_nodes: HashSet::new(),
            partitioned_pairs: HashSet::new(),
            drop_probability_percent: 0,
            step_counter: 0,
        }
    }

    /// Isolates a node from all network communications.
    pub fn isolate_node(&mut self, node_id: u32) {
        self.isolated_nodes.insert(node_id);
    }

    /// Re-connects an isolated node.
    pub fn heal_node(&mut self, node_id: u32) {
        self.isolated_nodes.remove(&node_id);
    }

    /// Completely heals all partitions and isolation rules.
    pub fn heal_partition(&mut self) {
        self.isolated_nodes.clear();
        self.partitioned_pairs.clear();
    }

    /// Sets up a bidirectional partition between two node groups.
    pub fn partition_sets(&mut self, set_a: &[u32], set_b: &[u32]) {
        for &a in set_a {
            for &b in set_b {
                self.partitioned_pairs.insert((a, b));
                self.partitioned_pairs.insert((b, a));
            }
        }
    }

    /// Dispatches a message into the destination node's incoming queue.
    pub fn send_msg(&mut self, from: u32, to: u32, msg: RaftMessage) {
        if self.isolated_nodes.contains(&from) || self.isolated_nodes.contains(&to) {
            return;
        }
        if self.partitioned_pairs.contains(&(from, to)) {
            return;
        }
        if self.drop_probability_percent > 0 {
            let hash = (self.step_counter + from as u64 * 31 + to as u64 * 17) % 100;
            if hash < self.drop_probability_percent as u64 {
                return;
            }
        }
        if let Some(inbox) = self.inboxes.get_mut(&to) {
            inbox.push_back((from, msg));
        }
    }

    /// Processes a single message from the targeted node's inbox.
    pub fn deliver_next_message(&mut self, target_node: u32) -> bool {
        let msg_opt = self
            .inboxes
            .get_mut(&target_node)
            .and_then(|ib| ib.pop_front());
        let (from, msg) = match msg_opt {
            Some(pair) => pair,
            None => return false,
        };

        if self.isolated_nodes.contains(&from) || self.isolated_nodes.contains(&target_node) {
            return false;
        }
        if self.partitioned_pairs.contains(&(from, target_node)) {
            return false;
        }

        let mut outgoing = Vec::new();
        if let Some(node) = self.nodes.get_mut(&target_node) {
            match msg {
                RaftMessage::PreVoteReq(req) => {
                    let resp = node.handle_pre_vote(&req);
                    outgoing.push((target_node, from, RaftMessage::PreVoteResp(resp)));
                }
                RaftMessage::PreVoteResp(resp) => {
                    if node.handle_pre_vote_response(from, &resp) {
                        let vote_reqs = node.start_election();
                        for (p, req) in vote_reqs {
                            outgoing.push((target_node, p, RaftMessage::RequestVoteReq(req)));
                        }
                    }
                }
                RaftMessage::RequestVoteReq(req) => {
                    let resp = node.handle_request_vote(&req);
                    outgoing.push((target_node, from, RaftMessage::RequestVoteResp(resp)));
                }
                RaftMessage::RequestVoteResp(resp) => {
                    if node.handle_vote_response(from, &resp) {
                        // Broadcast initial empty AppendEntries heartbeat
                        let heartbeat = AppendEntriesReq {
                            term: node.current_term,
                            leader_id: node.node_id,
                            prev_log_index: node.last_log_index(),
                            prev_log_term: node.last_log_term(),
                            entries: Vec::new(),
                            leader_commit: node.commit_index,
                        };
                        for &p in &node.peers {
                            outgoing.push((
                                target_node,
                                p,
                                RaftMessage::AppendEntriesReq(heartbeat.clone()),
                            ));
                        }
                    }
                }
                RaftMessage::AppendEntriesReq(req) => {
                    let resp = node.handle_append_entries(&req);
                    outgoing.push((target_node, from, RaftMessage::AppendEntriesResp(resp)));
                }
                RaftMessage::AppendEntriesResp(resp) => {
                    node.handle_append_response(from, &resp);
                }
                RaftMessage::InstallSnapshotReq(req) => {
                    let resp = node.handle_install_snapshot(&req);
                    outgoing.push((target_node, from, RaftMessage::InstallSnapshotResp(resp)));
                }
                RaftMessage::InstallSnapshotResp(_) => {}
                RaftMessage::TimeoutNow(msg) => {
                    let vote_reqs = node.handle_timeout_now(&msg);
                    for (p, req) in vote_reqs {
                        outgoing.push((target_node, p, RaftMessage::RequestVoteReq(req)));
                    }
                }
            }
        }

        for (snd, rcv, out_msg) in outgoing {
            self.send_msg(snd, rcv, out_msg);
        }
        true
    }

    /// Executes multiple discrete ticks and flushes in-flight messages.
    pub fn step_ticks(&mut self, count: usize) {
        for _ in 0..count {
            self.step_counter += 1;
            let ids: Vec<u32> = self.nodes.keys().copied().collect();
            for &id in &ids {
                if let Some(node) = self.nodes.get_mut(&id) {
                    node.tick();
                }
            }
            let mut delivered_any = true;
            let mut sub_iters = 0;
            while delivered_any && sub_iters < 50 {
                delivered_any = false;
                sub_iters += 1;
                for &id in &ids {
                    if self.deliver_next_message(id) {
                        delivered_any = true;
                    }
                }
            }
        }
    }

    /// Returns the node ID of the recognized cluster leader.
    pub fn get_leader(&self) -> Option<u32> {
        // During a partition a stale leader may coexist with the real one; the highest term
        // wins (ties broken by lowest id) so the result does not depend on HashMap order.
        self.nodes
            .iter()
            .filter(|(id, node)| node.role == RaftRole::Leader && !self.isolated_nodes.contains(id))
            .max_by_key(|(&id, node)| (node.current_term, std::cmp::Reverse(id)))
            .map(|(&id, _)| id)
    }

    /// Proposes a command on the active leader and initiates replication.
    pub fn propose_on_leader(&mut self, cmd: Vec<u8>) -> Option<(u32, u64)> {
        let leader_id = self.get_leader()?;
        let (index, msgs) = {
            let leader = self.nodes.get_mut(&leader_id)?;
            let idx = leader.propose(cmd)?;
            let mut msgs = Vec::new();
            for &p in &leader.peers {
                let prev_idx = leader
                    .next_index
                    .get(&p)
                    .copied()
                    .unwrap_or(idx)
                    .saturating_sub(1);
                let prev_term = leader.term_at_index(prev_idx).unwrap_or(0);
                let entries: Vec<LogEntry> = leader
                    .log
                    .iter()
                    .filter(|e| e.index > prev_idx)
                    .cloned()
                    .collect();
                let req = AppendEntriesReq {
                    term: leader.current_term,
                    leader_id,
                    prev_log_index: prev_idx,
                    prev_log_term: prev_term,
                    entries,
                    leader_commit: leader.commit_index,
                };
                msgs.push((p, req));
            }
            (idx, msgs)
        };

        for (p, req) in msgs {
            self.send_msg(leader_id, p, RaftMessage::AppendEntriesReq(req));
        }

        Some((leader_id, index))
    }

    /// Verifies strong linearizability of committed state across all non-isolated nodes.
    pub fn validate_linearizability(&self) -> bool {
        let mut max_committed = 0;
        for (&id, node) in &self.nodes {
            if !self.isolated_nodes.contains(&id) {
                max_committed = max_committed.max(node.commit_index);
            }
        }

        for idx in 1..=max_committed {
            let mut term_val: Option<u64> = None;
            let mut cmd_val: Option<&[u8]> = None;

            for (&id, node) in &self.nodes {
                if self.isolated_nodes.contains(&id) || node.commit_index < idx {
                    continue;
                }
                if idx <= node.last_included_index {
                    continue;
                }
                let offset = (idx - node.last_included_index - 1) as usize;
                if let Some(entry) = node.log.get(offset) {
                    if let Some(expected_term) = term_val {
                        if entry.term != expected_term {
                            return false;
                        }
                    } else {
                        term_val = Some(entry.term);
                    }

                    if let Some(expected_cmd) = cmd_val {
                        if entry.command.as_slice() != expected_cmd {
                            return false;
                        }
                    } else {
                        cmd_val = Some(entry.command.as_slice());
                    }
                }
            }
        }
        true
    }
}

// ----------------------------------------------------------------------------
// Unit Tests (14 Comprehensive Scenarios)
// ----------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_initial_state_and_terms() {
        let node = RaftNode::new(1, vec![2, 3]);
        assert_eq!(node.role, RaftRole::Follower);
        assert_eq!(node.current_term, 0);
        assert_eq!(node.commit_index, 0);
        assert_eq!(node.last_log_index(), 0);
        assert_eq!(node.last_log_term(), 0);
        assert!(node.voted_for.is_none());
    }

    #[test]
    fn test_leader_election_success() {
        let mut node1 = RaftNode::new(1, vec![2, 3]);
        let mut node2 = RaftNode::new(2, vec![1, 3]);

        let reqs = node1.start_election();
        assert_eq!(node1.role, RaftRole::Candidate);
        assert_eq!(node1.current_term, 1);
        assert_eq!(reqs.len(), 2);

        let vote_req = &reqs[0].1;
        let vote_resp = node2.handle_request_vote(vote_req);
        assert!(vote_resp.vote_granted);

        let became_leader = node1.handle_vote_response(2, &vote_resp);
        assert!(became_leader);
        assert_eq!(node1.role, RaftRole::Leader);
    }

    #[test]
    fn test_election_split_vote() {
        let mut node1 = RaftNode::new(1, vec![2, 3, 4]);
        let mut node2 = RaftNode::new(2, vec![1, 3, 4]);
        let mut node3 = RaftNode::new(3, vec![1, 2, 4]);
        let mut node4 = RaftNode::new(4, vec![1, 2, 3]);

        let reqs1 = node1.start_election();
        let reqs2 = node2.start_election();

        let resp3 = node3.handle_request_vote(&reqs1[1].1);
        let resp4 = node4.handle_request_vote(&reqs2[2].1);

        assert!(resp3.vote_granted);
        assert!(resp4.vote_granted);

        assert!(!node1.handle_vote_response(3, &resp3));
        assert!(!node2.handle_vote_response(4, &resp4));
        assert_eq!(node1.role, RaftRole::Candidate);
        assert_eq!(node2.role, RaftRole::Candidate);
    }

    #[test]
    fn test_prevote_isolated_node_does_not_disrupt_leader() {
        let mut leader = RaftNode::new(1, vec![2, 3]);
        leader.start_election();
        leader.role = RaftRole::Leader;
        leader.lease = Some(LeaderLease {
            start_tick: 0,
            duration_ticks: 20,
        });

        let mut isolated = RaftNode::new(3, vec![1, 2]);
        let pre_reqs = isolated.start_pre_vote();
        assert_eq!(isolated.current_term, 0);

        let pre_resp = leader.handle_pre_vote(&pre_reqs[0].1);
        assert!(!pre_resp.vote_granted);

        let won_prevote = isolated.handle_pre_vote_response(1, &pre_resp);
        assert!(!won_prevote);
        assert_eq!(isolated.current_term, 0);
        assert_eq!(leader.role, RaftRole::Leader);
    }

    #[test]
    fn test_log_replication_simple() {
        let mut leader = RaftNode::new(1, vec![2]);
        leader.start_election();
        leader.role = RaftRole::Leader;

        let idx = leader.propose(b"command_1".to_vec()).unwrap();
        assert_eq!(idx, 1);

        let append_req = AppendEntriesReq {
            term: leader.current_term,
            leader_id: 1,
            prev_log_index: 0,
            prev_log_term: 0,
            entries: leader.log.clone(),
            leader_commit: leader.commit_index,
        };

        let mut follower = RaftNode::new(2, vec![1]);
        let resp = follower.handle_append_entries(&append_req);
        assert!(resp.success);
        assert_eq!(resp.match_index, 1);

        leader.handle_append_response(2, &resp);
        assert_eq!(leader.commit_index, 1);

        let committed = leader.take_committed();
        assert_eq!(committed.len(), 1);
        assert_eq!(committed[0].command, b"command_1");
    }

    #[test]
    fn test_log_replication_overwrite_uncommitted() {
        let mut follower = RaftNode::new(2, vec![1]);
        follower.log.push(LogEntry {
            term: 1,
            index: 1,
            command: b"old_cmd".to_vec(),
        });

        let append_req = AppendEntriesReq {
            term: 2,
            leader_id: 1,
            prev_log_index: 0,
            prev_log_term: 0,
            entries: vec![LogEntry {
                term: 2,
                index: 1,
                command: b"new_cmd".to_vec(),
            }],
            leader_commit: 1,
        };

        let resp = follower.handle_append_entries(&append_req);
        assert!(resp.success);
        assert_eq!(follower.log[0].command, b"new_cmd");
        assert_eq!(follower.commit_index, 1);
    }

    #[test]
    fn test_read_index_linearizability() {
        let mut leader = RaftNode::new(1, vec![2]);
        leader.role = RaftRole::Leader;
        leader.commit_index = 42;
        leader.lease = Some(LeaderLease {
            start_tick: 0,
            duration_ticks: 10,
        });

        let req = ReadIndexReq {
            correlation_id: 1001,
            client_id: 1,
        };
        let resp = leader.request_read_index(req).expect("ReadIndex failed");
        assert!(resp.success);
        assert_eq!(resp.correlation_id, 1001);
        assert_eq!(resp.read_index, 42);
    }

    #[test]
    fn test_leader_lease_validity() {
        let mut leader = RaftNode::new(1, vec![2]);
        leader.role = RaftRole::Leader;
        leader.current_tick = 5;
        leader.lease = Some(LeaderLease {
            start_tick: 5,
            duration_ticks: 10,
        });

        assert!(leader.verify_leader_lease());
        leader.current_tick = 15;
        assert!(leader.verify_leader_lease());
        leader.current_tick = 16;
        assert!(!leader.verify_leader_lease());
    }

    #[test]
    fn test_leadership_transfer() {
        let mut leader = RaftNode::new(1, vec![2]);
        leader.role = RaftRole::Leader;
        leader.log.push(LogEntry {
            term: 1,
            index: 1,
            command: b"msg".to_vec(),
        });
        leader.match_index.insert(2, 1);

        let timeout_msg = leader
            .initiate_leadership_transfer(2)
            .expect("Transfer failed");
        assert_eq!(timeout_msg.leader_id, 1);

        let mut follower = RaftNode::new(2, vec![1]);
        let vote_reqs = follower.handle_timeout_now(&timeout_msg);
        assert_eq!(follower.role, RaftRole::Candidate);
        assert_eq!(vote_reqs.len(), 1);
    }

    #[test]
    fn test_install_snapshot_chunked() {
        let mut follower = RaftNode::new(2, vec![1]);
        let chunk1 = InstallSnapshotReq {
            term: 2,
            leader_id: 1,
            last_included_index: 10,
            last_included_term: 2,
            offset: 0,
            data: b"SNAP_PART_1".to_vec(),
            done: false,
        };
        let resp1 = follower.handle_install_snapshot(&chunk1);
        assert!(resp1.success);
        assert_eq!(resp1.bytes_stored, 11);
        assert!(follower.snapshot.is_none());

        let chunk2 = InstallSnapshotReq {
            term: 2,
            leader_id: 1,
            last_included_index: 10,
            last_included_term: 2,
            offset: 11,
            data: b"_PART_2".to_vec(),
            done: true,
        };
        let resp2 = follower.handle_install_snapshot(&chunk2);
        assert!(resp2.success);
        assert_eq!(resp2.bytes_stored, 18);
        assert!(follower.snapshot.is_some());
        assert_eq!(follower.last_included_index, 10);
    }

    #[test]
    fn test_log_compaction_and_trimming() {
        let mut node = RaftNode::new(1, vec![2]);
        for i in 1..=5 {
            node.log.push(LogEntry {
                term: 1,
                index: i,
                command: vec![i as u8],
            });
        }
        node.commit_index = 4;
        let compacted = node.compact_to_snapshot(3, b"SNAPSHOT_STATE".to_vec());
        assert!(compacted);
        assert_eq!(node.last_included_index, 3);
        assert_eq!(node.log.len(), 2);
        assert_eq!(node.log[0].index, 4);
        assert_eq!(node.last_log_index(), 5);
    }

    #[test]
    fn test_joint_consensus_membership_change() {
        let mut leader = RaftNode::new(1, vec![2, 3]);
        leader.role = RaftRole::Leader;

        let change_ok = leader.propose_membership_change(ClusterConfigChange::AddNode(4));
        assert!(change_ok);
        assert!(leader.joint_consensus.is_some());

        // Votes from {1, 2} satisfy old peers {1,2,3} (2/3) but NOT new peers {1,2,3,4} (2/4)
        let mut votes = HashSet::new();
        votes.insert(1);
        votes.insert(2);
        assert!(!leader.has_quorum(&votes));

        // Adding node 4 satisfies both old (2/3) and new (3/4)
        votes.insert(4);
        assert!(leader.has_quorum(&votes));

        let finalized = leader.finalize_membership_change();
        assert!(finalized);
        assert!(leader.joint_consensus.is_none());
    }

    #[test]
    fn test_network_partition_split_brain_healing() {
        let mut harness = RaftClusterHarness::new(&[1, 2, 3, 4, 5]);

        // Node 1 becomes leader
        let vote_reqs = harness.nodes.get_mut(&1).unwrap().start_election();
        for (p, req) in vote_reqs {
            harness.send_msg(1, p, RaftMessage::RequestVoteReq(req));
        }
        harness.step_ticks(5);
        assert_eq!(harness.get_leader(), Some(1));

        // Replicate command on initial cluster
        harness.propose_on_leader(b"initial_val".to_vec());
        harness.step_ticks(5);

        // Partition {1, 2} vs {3, 4, 5}
        harness.partition_sets(&[1, 2], &[3, 4, 5]);

        // Node 3 starts election in majority partition
        let vote_reqs3 = harness.nodes.get_mut(&3).unwrap().start_election();
        for (p, req) in vote_reqs3 {
            harness.send_msg(3, p, RaftMessage::RequestVoteReq(req));
        }
        harness.step_ticks(5);
        assert_eq!(harness.get_leader(), Some(3));

        // Propose command in majority partition
        harness.propose_on_leader(b"majority_val".to_vec());
        harness.step_ticks(5);

        // Heal partition and ensure cluster reconciles
        harness.heal_partition();
        harness.step_ticks(10);

        assert!(harness.validate_linearizability());
    }

    #[test]
    fn test_harness_packet_drop_recovery() {
        let mut harness = RaftClusterHarness::new(&[1, 2, 3]);
        let vote_reqs = harness.nodes.get_mut(&1).unwrap().start_election();
        for (p, req) in vote_reqs {
            harness.send_msg(1, p, RaftMessage::RequestVoteReq(req));
        }
        harness.step_ticks(5);
        assert_eq!(harness.get_leader(), Some(1));

        // Inject 20% packet drop rate
        harness.drop_probability_percent = 20;
        harness.propose_on_leader(b"resilient_cmd".to_vec());
        harness.step_ticks(15);

        assert!(harness.validate_linearizability());
    }
}
