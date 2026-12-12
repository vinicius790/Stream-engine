#![allow(dead_code)]

//! High-Performance Industrial Job Manager for Distributed Stream Processing.
//!
//! Orchestrates job lifecycles, DAG compilation into pipelined failover regions,
//! dynamic slot sharing, co-location constraints, and sophisticated backoff strategies.

use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet, VecDeque};

/// Lifecycle state of a distributed streaming job.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum JobStatus {
    Created,
    Running,
    Failing,
    Restarting,
    Cancelling,
    Cancelled,
    Suspended,
    Reconciling,
    Finished,
}

impl JobStatus {
    /// Returns true if the status represents a final terminal state.
    pub fn is_terminal(&self) -> bool {
        matches!(self, JobStatus::Finished | JobStatus::Cancelled)
    }

    /// Returns true if the job is actively executing or attempting recovery.
    pub fn is_active(&self) -> bool {
        matches!(
            self,
            JobStatus::Running
                | JobStatus::Failing
                | JobStatus::Restarting
                | JobStatus::Reconciling
        )
    }
}

/// Lifecycle state of an individual execution vertex in the task graph.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum VertexState {
    Created,
    Scheduled,
    Deploying,
    Running,
    Finished,
    Cancelling,
    Cancelled,
    Failed,
}

impl VertexState {
    /// Returns true if the vertex is terminal.
    pub fn is_terminal(&self) -> bool {
        matches!(
            self,
            VertexState::Finished | VertexState::Cancelled | VertexState::Failed
        )
    }

    /// Returns true if the vertex is currently active.
    pub fn is_active(&self) -> bool {
        matches!(
            self,
            VertexState::Scheduled | VertexState::Deploying | VertexState::Running
        )
    }
}

/// An execution vertex representing an operator or stage in the distributed DAG.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExecutionVertex {
    pub vertex_id: String,
    pub parallelism: u32,
    pub state: VertexState,
    pub assigned_worker: Option<u32>,
    pub attempt: u32,
}

impl ExecutionVertex {
    /// Creates a new execution vertex in the initial `Created` state.
    pub fn new(vertex_id: impl Into<String>, parallelism: u32) -> Self {
        Self {
            vertex_id: vertex_id.into(),
            parallelism,
            state: VertexState::Created,
            assigned_worker: None,
            attempt: 0,
        }
    }

    /// Resets the vertex state and increments the attempt counter for failover restart.
    pub fn reset_for_restart(&mut self) {
        self.state = VertexState::Created;
        self.assigned_worker = None;
        self.attempt += 1;
    }
}

/// Blocking mode between vertices in the streaming execution DAG.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum EdgeBlockingMode {
    /// Direct streaming pipeline. Failure on either end requires restarting both.
    Pipelined,
    /// Batch/persisted barrier shuffle. Intermediate results are persisted.
    Blocking,
}

/// Directed edge between two execution vertices in the task graph.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct ExecutionEdge {
    pub source_vertex: String,
    pub target_vertex: String,
    pub mode: EdgeBlockingMode,
}

impl ExecutionEdge {
    /// Constructs a pipelined streaming edge.
    pub fn pipelined(source: impl Into<String>, target: impl Into<String>) -> Self {
        Self {
            source_vertex: source.into(),
            target_vertex: target.into(),
            mode: EdgeBlockingMode::Pipelined,
        }
    }

    /// Constructs a blocking shuffle edge.
    pub fn blocking(source: impl Into<String>, target: impl Into<String>) -> Self {
        Self {
            source_vertex: source.into(),
            target_vertex: target.into(),
            mode: EdgeBlockingMode::Blocking,
        }
    }
}

/// A connected sub-graph of vertices linked exclusively by `Pipelined` edges.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PipelinedRegion {
    pub region_id: String,
    pub vertex_ids: HashSet<String>,
}

impl PipelinedRegion {
    /// Creates a new pipelined failover region.
    pub fn new(region_id: impl Into<String>, vertex_ids: HashSet<String>) -> Self {
        Self {
            region_id: region_id.into(),
            vertex_ids,
        }
    }

    /// Checks if a vertex is part of this pipelined region.
    pub fn contains_vertex(&self, vertex_id: &str) -> bool {
        self.vertex_ids.contains(vertex_id)
    }
}

/// Computes all disjoint pipelined failover regions for a given graph.
///
/// Any two vertices connected directly or indirectly via undirected `Pipelined`
/// edges belong to the exact same `PipelinedRegion`.
pub fn compute_failover_regions(
    vertices: &[ExecutionVertex],
    edges: &[ExecutionEdge],
) -> Vec<PipelinedRegion> {
    let mut adjacency: HashMap<String, HashSet<String>> = HashMap::new();
    for v in vertices {
        adjacency.entry(v.vertex_id.clone()).or_default();
    }

    for edge in edges {
        if edge.mode == EdgeBlockingMode::Pipelined
            && adjacency.contains_key(&edge.source_vertex)
            && adjacency.contains_key(&edge.target_vertex)
        {
            adjacency
                .entry(edge.source_vertex.clone())
                .or_default()
                .insert(edge.target_vertex.clone());
            adjacency
                .entry(edge.target_vertex.clone())
                .or_default()
                .insert(edge.source_vertex.clone());
        }
    }

    let mut visited: HashSet<String> = HashSet::new();
    let mut regions: Vec<PipelinedRegion> = Vec::new();
    let mut region_index = 0usize;

    for v in vertices {
        if visited.contains(&v.vertex_id) {
            continue;
        }

        let mut component: HashSet<String> = HashSet::new();
        let mut queue: VecDeque<String> = VecDeque::new();

        visited.insert(v.vertex_id.clone());
        component.insert(v.vertex_id.clone());
        queue.push_back(v.vertex_id.clone());

        while let Some(current) = queue.pop_front() {
            if let Some(neighbors) = adjacency.get(&current) {
                for neighbor in neighbors {
                    if !visited.contains(neighbor) {
                        visited.insert(neighbor.clone());
                        component.insert(neighbor.clone());
                        queue.push_back(neighbor.clone());
                    }
                }
            }
        }

        let region_id = format!("region-{}", region_index);
        region_index += 1;
        regions.push(PipelinedRegion::new(region_id, component));
    }

    regions
}

/// Restart backoff strategies for handling failure recovery loops.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum RestartBackoffStrategy {
    /// Never restart on failure.
    NoRestart,
    /// Fixed delay between attempts up to a maximum attempt limit.
    FixedDelay { delay_ms: u64, max_attempts: u32 },
    /// Exponential backoff delay with ceiling and multiplier.
    ExponentialBackoff {
        initial_delay_ms: u64,
        max_delay_ms: u64,
        multiplier: f64,
        max_attempts: u32,
    },
    /// Failure rate bounded within a sliding time window.
    FailureRateWindow {
        max_failures_per_window: u32,
        window_duration_ms: u64,
        delay_ms: u64,
    },
}

impl Default for RestartBackoffStrategy {
    fn default() -> Self {
        RestartBackoffStrategy::FixedDelay {
            delay_ms: 1000,
            max_attempts: 3,
        }
    }
}

impl RestartBackoffStrategy {
    /// Determines whether another restart attempt is permitted.
    pub fn can_restart(
        &self,
        attempt_count: u32,
        failure_timestamps: &[u64],
        current_time_ms: u64,
    ) -> bool {
        match self {
            RestartBackoffStrategy::NoRestart => false,
            RestartBackoffStrategy::FixedDelay { max_attempts, .. } => {
                attempt_count < *max_attempts
            }
            RestartBackoffStrategy::ExponentialBackoff { max_attempts, .. } => {
                attempt_count < *max_attempts
            }
            RestartBackoffStrategy::FailureRateWindow {
                max_failures_per_window,
                window_duration_ms,
                ..
            } => {
                let window_start = current_time_ms.saturating_sub(*window_duration_ms);
                let recent_failures = failure_timestamps
                    .iter()
                    .filter(|&&ts| ts >= window_start && ts <= current_time_ms)
                    .count() as u32;
                recent_failures < *max_failures_per_window
            }
        }
    }

    /// Computes the backoff duration in milliseconds for the given attempt.
    pub fn calculate_delay_ms(&self, attempt_count: u32) -> u64 {
        match self {
            RestartBackoffStrategy::NoRestart => 0,
            RestartBackoffStrategy::FixedDelay { delay_ms, .. } => *delay_ms,
            RestartBackoffStrategy::ExponentialBackoff {
                initial_delay_ms,
                max_delay_ms,
                multiplier,
                ..
            } => {
                let factor = multiplier.powi(attempt_count as i32);
                let raw_delay = (*initial_delay_ms as f64 * factor) as u64;
                raw_delay.min(*max_delay_ms)
            }
            RestartBackoffStrategy::FailureRateWindow { delay_ms, .. } => *delay_ms,
        }
    }
}

/// Logical grouping allowing subtasks from different operators to share a single slot.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SlotSharingGroup {
    pub name: String,
    pub vertex_ids: HashSet<String>,
}

impl SlotSharingGroup {
    pub fn new(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            vertex_ids: HashSet::new(),
        }
    }

    pub fn with_vertex(mut self, vertex_id: impl Into<String>) -> Self {
        self.vertex_ids.insert(vertex_id.into());
        self
    }

    pub fn add_vertex(&mut self, vertex_id: impl Into<String>) {
        self.vertex_ids.insert(vertex_id.into());
    }
}

/// Hard co-location constraint forcing subtasks to execute on the same worker node.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CoLocationConstraint {
    pub constraint_id: String,
    pub group_name: String,
    pub vertex_ids: Vec<String>,
}

impl CoLocationConstraint {
    pub fn new(
        constraint_id: impl Into<String>,
        group_name: impl Into<String>,
        vertex_ids: Vec<String>,
    ) -> Self {
        Self {
            constraint_id: constraint_id.into(),
            group_name: group_name.into(),
            vertex_ids,
        }
    }
}

/// Historical audit record of an execution attempt of a vertex.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExecutionAttemptRecord {
    pub attempt_id: u32,
    pub vertex_id: String,
    pub worker_id: Option<u32>,
    pub start_time_ms: u64,
    pub end_time_ms: Option<u64>,
    pub final_state: VertexState,
    pub failure_reason: Option<String>,
}

/// Audit entry capturing state transitions across jobs and vertices.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StateTransitionAudit {
    pub timestamp_ms: u64,
    pub entity_type: String,
    pub entity_id: String,
    pub from_state: String,
    pub to_state: String,
    pub trigger: String,
}

/// Checkpoint metadata record.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CheckpointRecord {
    pub checkpoint_id: u64,
    pub timestamp_ms: u64,
    pub state_size_bytes: u64,
}

/// Comprehensive serializable snapshot of the JobManager state.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct JobManagerSnapshot {
    pub snapshot_id: u64,
    pub timestamp_ms: u64,
    pub jobs: Vec<JobDescriptor>,
    pub edges: HashMap<String, Vec<ExecutionEdge>>,
    pub restart_strategies: HashMap<String, RestartBackoffStrategy>,
    pub slot_sharing_groups: HashMap<String, Vec<SlotSharingGroup>>,
    pub colocation_constraints: HashMap<String, Vec<CoLocationConstraint>>,
    pub failure_history: HashMap<String, Vec<u64>>,
    pub attempt_history: HashMap<String, Vec<ExecutionAttemptRecord>>,
    pub state_transition_audits: Vec<StateTransitionAudit>,
    pub checkpoints: HashMap<String, Vec<CheckpointRecord>>,
    pub available_workers: Vec<u32>,
}

/// Blueprint descriptor defining a streaming job.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct JobDescriptor {
    pub job_id: String,
    pub name: String,
    pub status: JobStatus,
    pub vertices: Vec<ExecutionVertex>,
}

impl JobDescriptor {
    pub fn new(
        job_id: impl Into<String>,
        name: impl Into<String>,
        vertices: Vec<ExecutionVertex>,
    ) -> Self {
        Self {
            job_id: job_id.into(),
            name: name.into(),
            status: JobStatus::Created,
            vertices,
        }
    }

    pub fn find_vertex(&self, vertex_id: &str) -> Option<&ExecutionVertex> {
        self.vertices.iter().find(|v| v.vertex_id == vertex_id)
    }

    pub fn find_vertex_mut(&mut self, vertex_id: &str) -> Option<&mut ExecutionVertex> {
        self.vertices.iter_mut().find(|v| v.vertex_id == vertex_id)
    }
}

/// Central distributed JobManager coordinating DAG scheduling and resilient failover.
#[derive(Debug, Clone)]
pub struct JobManager {
    jobs: HashMap<String, JobDescriptor>,
    edges: HashMap<String, Vec<ExecutionEdge>>,
    pipelined_regions: HashMap<String, Vec<PipelinedRegion>>,
    restart_strategies: HashMap<String, RestartBackoffStrategy>,
    slot_sharing_groups: HashMap<String, Vec<SlotSharingGroup>>,
    colocation_constraints: HashMap<String, Vec<CoLocationConstraint>>,
    failure_history: HashMap<String, Vec<u64>>,
    attempt_history: HashMap<String, Vec<ExecutionAttemptRecord>>,
    state_transition_audits: Vec<StateTransitionAudit>,
    checkpoints: HashMap<String, Vec<CheckpointRecord>>,
    available_workers: Vec<u32>,
    current_time_ms: u64,
    next_snapshot_id: u64,
}

impl Default for JobManager {
    fn default() -> Self {
        Self::new()
    }
}

impl JobManager {
    /// Creates a new empty JobManager instance with logical clock initialized.
    pub fn new() -> Self {
        Self {
            jobs: HashMap::new(),
            edges: HashMap::new(),
            pipelined_regions: HashMap::new(),
            restart_strategies: HashMap::new(),
            slot_sharing_groups: HashMap::new(),
            colocation_constraints: HashMap::new(),
            failure_history: HashMap::new(),
            attempt_history: HashMap::new(),
            state_transition_audits: Vec::new(),
            checkpoints: HashMap::new(),
            available_workers: Vec::new(),
            current_time_ms: 1000,
            next_snapshot_id: 1,
        }
    }

    /// Sets the available worker pool.
    pub fn set_available_workers(&mut self, workers: Vec<u32>) {
        self.available_workers = workers;
    }

    /// Registers a single worker in the cluster pool.
    pub fn register_worker(&mut self, worker_id: u32) {
        if !self.available_workers.contains(&worker_id) {
            self.available_workers.push(worker_id);
        }
    }

    /// Submits a new job descriptor to the JobManager.
    pub fn submit_job(&mut self, descriptor: JobDescriptor) -> Result<(), String> {
        if descriptor.vertices.is_empty() {
            return Err("Cannot submit a job with no execution vertices".to_string());
        }

        let mut seen = HashSet::new();
        for v in &descriptor.vertices {
            if !seen.insert(&v.vertex_id) {
                return Err(format!("Duplicate vertex_id '{}' detected", v.vertex_id));
            }
            if v.parallelism == 0 {
                return Err(format!(
                    "Vertex '{}' has invalid parallelism of 0",
                    v.vertex_id
                ));
            }
        }

        let job_id = descriptor.job_id.clone();
        let initial_status = descriptor.status;

        // Compute initial regions (disjoint vertices until edges are registered)
        let edges = self.edges.entry(job_id.clone()).or_default().clone();
        let regions = compute_failover_regions(&descriptor.vertices, &edges);
        self.pipelined_regions.insert(job_id.clone(), regions);

        self.jobs.insert(job_id.clone(), descriptor);
        self.restart_strategies.entry(job_id.clone()).or_default();

        self.record_state_transition(
            "Job",
            &job_id,
            "None",
            &format!("{:?}", initial_status),
            "Job submission accepted",
        );

        Ok(())
    }

    /// Configures the restart strategy for a specific job.
    pub fn set_restart_strategy(
        &mut self,
        job_id: &str,
        strategy: RestartBackoffStrategy,
    ) -> Result<(), String> {
        if !self.jobs.contains_key(job_id) {
            return Err(format!("Job '{}' not found", job_id));
        }
        self.restart_strategies.insert(job_id.to_string(), strategy);
        Ok(())
    }

    /// Registers a dataflow edge between two vertices.
    pub fn register_edge(&mut self, job_id: &str, edge: ExecutionEdge) -> Result<(), String> {
        let job = self
            .jobs
            .get(job_id)
            .ok_or_else(|| format!("Job '{}' not found", job_id))?;

        if job.find_vertex(&edge.source_vertex).is_none() {
            return Err(format!(
                "Source vertex '{}' not found in job '{}'",
                edge.source_vertex, job_id
            ));
        }
        if job.find_vertex(&edge.target_vertex).is_none() {
            return Err(format!(
                "Target vertex '{}' not found in job '{}'",
                edge.target_vertex, job_id
            ));
        }

        let edges = self.edges.entry(job_id.to_string()).or_default();
        edges.push(edge);

        let vertices = self.jobs.get(job_id).unwrap().vertices.clone();
        let current_edges = self.edges.get(job_id).unwrap().clone();
        let regions = compute_failover_regions(&vertices, &current_edges);
        self.pipelined_regions.insert(job_id.to_string(), regions);

        Ok(())
    }

    /// Sets up a slot sharing group for an existing job.
    pub fn set_slot_sharing_group(
        &mut self,
        job_id: &str,
        group: SlotSharingGroup,
    ) -> Result<(), String> {
        if !self.jobs.contains_key(job_id) {
            return Err(format!("Job '{}' not found", job_id));
        }
        self.slot_sharing_groups
            .entry(job_id.to_string())
            .or_default()
            .push(group);
        Ok(())
    }

    /// Adds a co-location constraint ensuring matching task instances share worker slots.
    pub fn set_colocation_constraint(
        &mut self,
        job_id: &str,
        constraint: CoLocationConstraint,
    ) -> Result<(), String> {
        if !self.jobs.contains_key(job_id) {
            return Err(format!("Job '{}' not found", job_id));
        }
        self.colocation_constraints
            .entry(job_id.to_string())
            .or_default()
            .push(constraint);
        Ok(())
    }

    /// Schedules an existing job from `Created` or `Restarting` into `Running`.
    pub fn schedule_job(&mut self, job_id: &str) -> Result<(), String> {
        let job = self
            .jobs
            .get_mut(job_id)
            .ok_or_else(|| format!("Job '{}' not found", job_id))?;

        if job.status != JobStatus::Created && job.status != JobStatus::Restarting {
            return Err(format!(
                "Cannot schedule job '{}' in state {:?}",
                job_id, job.status
            ));
        }

        let mut available = self.available_workers.clone();
        if available.is_empty() {
            available = (0..8).collect();
        }

        let sharing_groups = self
            .slot_sharing_groups
            .get(job_id)
            .cloned()
            .unwrap_or_default();
        let constraints = self
            .colocation_constraints
            .get(job_id)
            .cloned()
            .unwrap_or_default();

        let mut group_worker_map: HashMap<String, u32> = HashMap::new();
        let mut colocation_worker_map: HashMap<String, u32> = HashMap::new();
        let mut next_worker_idx = 0usize;

        let previous_job_status = job.status;
        let current_time = self.current_time_ms;

        for vertex in &mut job.vertices {
            if vertex.state == VertexState::Created || vertex.state == VertexState::Scheduled {
                let mut assigned_worker: Option<u32> = None;

                // 1. Try co-location constraint
                for constraint in &constraints {
                    if constraint.vertex_ids.contains(&vertex.vertex_id) {
                        if let Some(&worker) = colocation_worker_map.get(&constraint.constraint_id)
                        {
                            assigned_worker = Some(worker);
                            break;
                        } else {
                            let worker = available[next_worker_idx % available.len()];
                            next_worker_idx += 1;
                            colocation_worker_map.insert(constraint.constraint_id.clone(), worker);
                            assigned_worker = Some(worker);
                            break;
                        }
                    }
                }

                // 2. Try slot sharing group
                if assigned_worker.is_none() {
                    for group in &sharing_groups {
                        if group.vertex_ids.contains(&vertex.vertex_id) {
                            if let Some(&worker) = group_worker_map.get(&group.name) {
                                assigned_worker = Some(worker);
                                break;
                            } else {
                                let worker = available[next_worker_idx % available.len()];
                                next_worker_idx += 1;
                                group_worker_map.insert(group.name.clone(), worker);
                                assigned_worker = Some(worker);
                                break;
                            }
                        }
                    }
                }

                // 3. Fallback worker allocation
                let final_worker = assigned_worker.unwrap_or_else(|| {
                    let worker = available[next_worker_idx % available.len()];
                    next_worker_idx += 1;
                    worker
                });

                vertex.assigned_worker = Some(final_worker);
                vertex.state = VertexState::Running;

                let attempt_rec = ExecutionAttemptRecord {
                    attempt_id: vertex.attempt,
                    vertex_id: vertex.vertex_id.clone(),
                    worker_id: Some(final_worker),
                    start_time_ms: current_time,
                    end_time_ms: None,
                    final_state: VertexState::Running,
                    failure_reason: None,
                };
                self.attempt_history
                    .entry(job_id.to_string())
                    .or_default()
                    .push(attempt_rec);
            }
        }

        job.status = JobStatus::Running;
        self.record_state_transition(
            "Job",
            job_id,
            &format!("{:?}", previous_job_status),
            "Running",
            "Job scheduled to cluster workers",
        );

        Ok(())
    }

    /// Reports a failure for a specific vertex and initiates localized region failover.
    pub fn report_vertex_failure(
        &mut self,
        job_id: &str,
        vertex_id: &str,
    ) -> Result<JobStatus, String> {
        self.report_vertex_failure_with_reason(job_id, vertex_id, "Operator failure")
    }

    /// Reports a failure with a custom failure message and initiates region failover.
    pub fn report_vertex_failure_with_reason(
        &mut self,
        job_id: &str,
        vertex_id: &str,
        reason: impl Into<String>,
    ) -> Result<JobStatus, String> {
        let reason_str = reason.into();
        let current_time = self.current_time_ms;

        let (prev_vertex_state, prev_job_status) = {
            let job = self
                .jobs
                .get_mut(job_id)
                .ok_or_else(|| format!("Job '{}' not found", job_id))?;

            let vertex = job
                .vertices
                .iter_mut()
                .find(|v| v.vertex_id == vertex_id)
                .ok_or_else(|| format!("Vertex '{}' not found in job '{}'", vertex_id, job_id))?;

            let prev_vertex_state = vertex.state;
            vertex.state = VertexState::Failed;
            let prev_job_status = job.status;
            job.status = JobStatus::Failing;
            (prev_vertex_state, prev_job_status)
        };

        self.record_state_transition(
            "Vertex",
            vertex_id,
            &format!("{:?}", prev_vertex_state),
            "Failed",
            &reason_str,
        );

        if let Some(attempts) = self.attempt_history.get_mut(job_id) {
            if let Some(attempt) = attempts
                .iter_mut()
                .rev()
                .find(|a| a.vertex_id == vertex_id && a.end_time_ms.is_none())
            {
                attempt.end_time_ms = Some(current_time);
                attempt.final_state = VertexState::Failed;
                attempt.failure_reason = Some(reason_str.clone());
            }
        }

        self.failure_history
            .entry(job_id.to_string())
            .or_default()
            .push(current_time);

        self.record_state_transition(
            "Job",
            job_id,
            &format!("{:?}", prev_job_status),
            "Failing",
            "Vertex failure triggered failover",
        );

        self.trigger_failover(job_id, vertex_id)
    }

    /// Executes failover isolation: restarts ONLY the affected pipelined region.
    pub fn trigger_failover(
        &mut self,
        job_id: &str,
        failed_vertex_id: &str,
    ) -> Result<JobStatus, String> {
        let regions = self
            .pipelined_regions
            .get(job_id)
            .ok_or_else(|| format!("No pipelined regions found for job '{}'", job_id))?;

        let target_region = regions
            .iter()
            .find(|r| r.contains_vertex(failed_vertex_id))
            .cloned()
            .ok_or_else(|| {
                format!(
                    "Vertex '{}' not associated with any region in job '{}'",
                    failed_vertex_id, job_id
                )
            })?;

        let strategy = self
            .restart_strategies
            .get(job_id)
            .cloned()
            .unwrap_or_default();
        let failures = self.failure_history.entry(job_id.to_string()).or_default();
        // The current failure is already recorded; attempts so far are the restarts already done.
        let attempt_count = failures.len().saturating_sub(1) as u32;

        if !strategy.can_restart(attempt_count, failures, self.current_time_ms) {
            self.record_state_transition(
                "Job",
                job_id,
                "Failing",
                "Cancelled",
                "Restart backoff strategy rejected restart",
            );
            if let Some(job) = self.jobs.get_mut(job_id) {
                job.status = JobStatus::Cancelled;
                for v in &mut job.vertices {
                    if !v.state.is_terminal() {
                        v.state = VertexState::Cancelled;
                    }
                }
            }
            return Ok(JobStatus::Cancelled);
        }

        let delay_ms = strategy.calculate_delay_ms(attempt_count);
        self.current_time_ms += delay_ms;

        self.record_state_transition(
            "Job",
            job_id,
            "Failing",
            "Restarting",
            &format!("Restarting pipelined region '{}'", target_region.region_id),
        );

        let mut vertex_transitions = Vec::new();
        if let Some(job) = self.jobs.get_mut(job_id) {
            job.status = JobStatus::Restarting;

            for v in &mut job.vertices {
                if target_region.contains_vertex(&v.vertex_id) && v.state != VertexState::Finished {
                    vertex_transitions.push((v.vertex_id.clone(), format!("{:?}", v.state)));
                    v.reset_for_restart();
                }
            }
        }
        for (vid, old_st) in vertex_transitions {
            self.record_state_transition(
                "Vertex",
                &vid,
                &old_st,
                "Created",
                "Reset for region restart",
            );
        }

        Ok(JobStatus::Restarting)
    }

    /// Records a checkpoint event.
    pub fn record_checkpoint(&mut self, job_id: &str, checkpoint_id: u64) -> Result<(), String> {
        self.record_checkpoint_with_size(job_id, checkpoint_id, 0)
    }

    /// Records a checkpoint with payload size.
    pub fn record_checkpoint_with_size(
        &mut self,
        job_id: &str,
        checkpoint_id: u64,
        state_size_bytes: u64,
    ) -> Result<(), String> {
        if !self.jobs.contains_key(job_id) {
            return Err(format!("Job '{}' not found", job_id));
        }

        let record = CheckpointRecord {
            checkpoint_id,
            timestamp_ms: self.current_time_ms,
            state_size_bytes,
        };
        self.checkpoints
            .entry(job_id.to_string())
            .or_default()
            .push(record);
        Ok(())
    }

    /// Retrieves the most recent checkpoint for a job.
    pub fn get_latest_checkpoint(&self, job_id: &str) -> Option<&CheckpointRecord> {
        self.checkpoints.get(job_id)?.last()
    }

    /// Cancels a running or restarting job.
    pub fn cancel_job(&mut self, job_id: &str) -> Result<(), String> {
        let current_time = self.current_time_ms;
        let (prev_status, cancelled_vertices) = {
            let job = self
                .jobs
                .get_mut(job_id)
                .ok_or_else(|| format!("Job '{}' not found", job_id))?;

            if job.status.is_terminal() {
                return Ok(());
            }

            let prev_status = job.status;
            job.status = JobStatus::Cancelled;
            let mut cancelled_vertices = Vec::new();
            for vertex in &mut job.vertices {
                if !vertex.state.is_terminal() {
                    cancelled_vertices
                        .push((vertex.vertex_id.clone(), format!("{:?}", vertex.state)));
                    vertex.state = VertexState::Cancelled;
                }
            }
            (prev_status, cancelled_vertices)
        };

        self.record_state_transition(
            "Job",
            job_id,
            &format!("{:?}", prev_status),
            "Cancelled",
            "User cancellation requested",
        );

        for (vid, old_st) in cancelled_vertices {
            self.record_state_transition("Vertex", &vid, &old_st, "Cancelled", "Job cancelled");
        }

        if let Some(attempts) = self.attempt_history.get_mut(job_id) {
            for attempt in attempts.iter_mut() {
                if attempt.end_time_ms.is_none() {
                    attempt.end_time_ms = Some(current_time);
                    attempt.final_state = VertexState::Cancelled;
                }
            }
        }

        Ok(())
    }

    /// Marks a vertex as successfully finished.
    pub fn mark_vertex_finished(&mut self, job_id: &str, vertex_id: &str) -> Result<bool, String> {
        let current_time = self.current_time_ms;
        let (prev_state, all_finished, prev_job_status) = {
            let job = self
                .jobs
                .get_mut(job_id)
                .ok_or_else(|| format!("Job '{}' not found", job_id))?;

            let vertex = job
                .vertices
                .iter_mut()
                .find(|v| v.vertex_id == vertex_id)
                .ok_or_else(|| format!("Vertex '{}' not found in job '{}'", vertex_id, job_id))?;

            let prev_state = vertex.state;
            vertex.state = VertexState::Finished;
            let all_finished = job
                .vertices
                .iter()
                .all(|v| v.state == VertexState::Finished);
            let prev_job_status = job.status;
            if all_finished {
                job.status = JobStatus::Finished;
            }
            (prev_state, all_finished, prev_job_status)
        };

        self.record_state_transition(
            "Vertex",
            vertex_id,
            &format!("{:?}", prev_state),
            "Finished",
            "Operator finished execution",
        );

        if let Some(attempts) = self.attempt_history.get_mut(job_id) {
            if let Some(attempt) = attempts
                .iter_mut()
                .rev()
                .find(|a| a.vertex_id == vertex_id && a.end_time_ms.is_none())
            {
                attempt.end_time_ms = Some(current_time);
                attempt.final_state = VertexState::Finished;
            }
        }

        if all_finished {
            self.record_state_transition(
                "Job",
                job_id,
                &format!("{:?}", prev_job_status),
                "Finished",
                "All vertices finished execution",
            );
        }

        Ok(all_finished)
    }

    /// Looks up a job by its unique identifier.
    pub fn get_job(&self, job_id: &str) -> Option<&JobDescriptor> {
        self.jobs.get(job_id)
    }

    /// Looks up a mutable reference to a job descriptor.
    pub fn get_job_mut(&mut self, job_id: &str) -> Option<&mut JobDescriptor> {
        self.jobs.get_mut(job_id)
    }

    /// Returns the pipelined regions for an existing job.
    pub fn get_pipelined_regions(&self, job_id: &str) -> Option<&Vec<PipelinedRegion>> {
        self.pipelined_regions.get(job_id)
    }

    /// Retrieves execution attempts for a given job.
    pub fn get_execution_attempts(&self, job_id: &str) -> &[ExecutionAttemptRecord] {
        self.attempt_history
            .get(job_id)
            .map(|v| v.as_slice())
            .unwrap_or(&[])
    }

    /// Retrieves the global state transition audits.
    pub fn get_transition_audits(&self) -> &[StateTransitionAudit] {
        &self.state_transition_audits
    }

    /// Advances the logical clock by a duration in milliseconds.
    pub fn advance_clock(&mut self, delta_ms: u64) {
        self.current_time_ms += delta_ms;
    }

    /// Manually sets the logical timestamp.
    pub fn set_clock(&mut self, time_ms: u64) {
        self.current_time_ms = time_ms;
    }

    /// Records an audit trail entry.
    fn record_state_transition(
        &mut self,
        entity_type: &str,
        entity_id: &str,
        from_state: &str,
        to_state: &str,
        trigger: &str,
    ) {
        self.state_transition_audits.push(StateTransitionAudit {
            timestamp_ms: self.current_time_ms,
            entity_type: entity_type.to_string(),
            entity_id: entity_id.to_string(),
            from_state: from_state.to_string(),
            to_state: to_state.to_string(),
            trigger: trigger.to_string(),
        });
    }

    /// Creates an immutable, serializable snapshot of the entire JobManager state.
    pub fn create_snapshot(&self) -> JobManagerSnapshot {
        JobManagerSnapshot {
            snapshot_id: self.next_snapshot_id,
            timestamp_ms: self.current_time_ms,
            jobs: self.jobs.values().cloned().collect(),
            edges: self.edges.clone(),
            restart_strategies: self.restart_strategies.clone(),
            slot_sharing_groups: self.slot_sharing_groups.clone(),
            colocation_constraints: self.colocation_constraints.clone(),
            failure_history: self.failure_history.clone(),
            attempt_history: self.attempt_history.clone(),
            state_transition_audits: self.state_transition_audits.clone(),
            checkpoints: self.checkpoints.clone(),
            available_workers: self.available_workers.clone(),
        }
    }

    /// Restores the JobManager from an exported snapshot.
    pub fn restore_snapshot(&mut self, snapshot: JobManagerSnapshot) -> Result<(), String> {
        self.jobs.clear();
        for job in snapshot.jobs {
            let job_id = job.job_id.clone();
            let vertices = job.vertices.clone();
            self.jobs.insert(job_id.clone(), job);
            let edges = snapshot.edges.get(&job_id).cloned().unwrap_or_default();
            let regions = compute_failover_regions(&vertices, &edges);
            self.pipelined_regions.insert(job_id, regions);
        }
        self.edges = snapshot.edges;
        self.restart_strategies = snapshot.restart_strategies;
        self.slot_sharing_groups = snapshot.slot_sharing_groups;
        self.colocation_constraints = snapshot.colocation_constraints;
        self.failure_history = snapshot.failure_history;
        self.attempt_history = snapshot.attempt_history;
        self.state_transition_audits = snapshot.state_transition_audits;
        self.checkpoints = snapshot.checkpoints;
        self.available_workers = snapshot.available_workers;
        self.current_time_ms = snapshot.timestamp_ms;
        self.next_snapshot_id = snapshot.snapshot_id + 1;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_1_job_lifecycle_state_machine() {
        let mut jm = JobManager::new();
        let v1 = ExecutionVertex::new("src", 1);
        let v2 = ExecutionVertex::new("snk", 1);
        let desc = JobDescriptor::new("job-1", "LifecycleJob", vec![v1, v2]);

        assert!(jm.submit_job(desc).is_ok());
        let job = jm.get_job("job-1").unwrap();
        assert_eq!(job.status, JobStatus::Created);

        assert!(jm.schedule_job("job-1").is_ok());
        let job = jm.get_job("job-1").unwrap();
        assert_eq!(job.status, JobStatus::Running);

        let finished_1 = jm.mark_vertex_finished("job-1", "src").unwrap();
        assert!(!finished_1);
        assert_eq!(jm.get_job("job-1").unwrap().status, JobStatus::Running);

        let finished_2 = jm.mark_vertex_finished("job-1", "snk").unwrap();
        assert!(finished_2);
        assert_eq!(jm.get_job("job-1").unwrap().status, JobStatus::Finished);
    }

    #[test]
    fn test_2_job_cancellation() {
        let mut jm = JobManager::new();
        let v1 = ExecutionVertex::new("op1", 1);
        let desc = JobDescriptor::new("job-cancel", "CancelJob", vec![v1]);

        jm.submit_job(desc).unwrap();
        jm.schedule_job("job-cancel").unwrap();
        assert_eq!(jm.get_job("job-cancel").unwrap().status, JobStatus::Running);

        jm.cancel_job("job-cancel").unwrap();
        let job = jm.get_job("job-cancel").unwrap();
        assert_eq!(job.status, JobStatus::Cancelled);
        assert_eq!(job.vertices[0].state, VertexState::Cancelled);
    }

    #[test]
    fn test_3_compute_failover_regions_isolated_vertices() {
        let v1 = ExecutionVertex::new("A", 1);
        let v2 = ExecutionVertex::new("B", 1);
        let v3 = ExecutionVertex::new("C", 1);
        let regions = compute_failover_regions(&[v1, v2, v3], &[]);

        assert_eq!(regions.len(), 3);
        assert!(regions
            .iter()
            .any(|r| r.contains_vertex("A") && r.vertex_ids.len() == 1));
        assert!(regions
            .iter()
            .any(|r| r.contains_vertex("B") && r.vertex_ids.len() == 1));
        assert!(regions
            .iter()
            .any(|r| r.contains_vertex("C") && r.vertex_ids.len() == 1));
    }

    #[test]
    fn test_4_compute_failover_regions_pipelined_chain() {
        let v1 = ExecutionVertex::new("A", 1);
        let v2 = ExecutionVertex::new("B", 1);
        let v3 = ExecutionVertex::new("C", 1);
        let edges = vec![
            ExecutionEdge::pipelined("A", "B"),
            ExecutionEdge::pipelined("B", "C"),
        ];

        let regions = compute_failover_regions(&[v1, v2, v3], &edges);
        assert_eq!(regions.len(), 1);
        assert_eq!(regions[0].vertex_ids.len(), 3);
        assert!(regions[0].contains_vertex("A"));
        assert!(regions[0].contains_vertex("B"));
        assert!(regions[0].contains_vertex("C"));
    }

    #[test]
    fn test_5_compute_failover_regions_mixed_edges() {
        let v1 = ExecutionVertex::new("A", 1);
        let v2 = ExecutionVertex::new("B", 1);
        let v3 = ExecutionVertex::new("C", 1);
        let v4 = ExecutionVertex::new("D", 1);

        let edges = vec![
            ExecutionEdge::pipelined("A", "B"),
            ExecutionEdge::blocking("B", "C"),
            ExecutionEdge::pipelined("C", "D"),
        ];

        let regions = compute_failover_regions(&[v1, v2, v3, v4], &edges);
        assert_eq!(regions.len(), 2);

        let r1 = regions.iter().find(|r| r.contains_vertex("A")).unwrap();
        assert!(r1.contains_vertex("B"));
        assert_eq!(r1.vertex_ids.len(), 2);

        let r2 = regions.iter().find(|r| r.contains_vertex("C")).unwrap();
        assert!(r2.contains_vertex("D"));
        assert_eq!(r2.vertex_ids.len(), 2);
    }

    #[test]
    fn test_6_compute_failover_regions_diamond_dag() {
        let v_src = ExecutionVertex::new("Source", 1);
        let v_b = ExecutionVertex::new("Branch1", 1);
        let v_c = ExecutionVertex::new("Branch2", 1);
        let v_snk = ExecutionVertex::new("Sink", 1);

        let edges = vec![
            ExecutionEdge::pipelined("Source", "Branch1"),
            ExecutionEdge::pipelined("Source", "Branch2"),
            ExecutionEdge::pipelined("Branch1", "Sink"),
            ExecutionEdge::pipelined("Branch2", "Sink"),
        ];

        let regions = compute_failover_regions(&[v_src, v_b, v_c, v_snk], &edges);
        assert_eq!(regions.len(), 1);
        assert_eq!(regions[0].vertex_ids.len(), 4);
    }

    #[test]
    fn test_7_partial_region_failover() {
        let mut jm = JobManager::new();
        let v_src = ExecutionVertex::new("Source", 1);
        let v_proc = ExecutionVertex::new("Processor", 1);
        let v_snk = ExecutionVertex::new("Sink", 1);

        let desc = JobDescriptor::new("part-job", "PartialFailoverJob", vec![v_src, v_proc, v_snk]);
        jm.submit_job(desc).unwrap();

        jm.register_edge("part-job", ExecutionEdge::pipelined("Source", "Processor"))
            .unwrap();
        jm.register_edge("part-job", ExecutionEdge::blocking("Processor", "Sink"))
            .unwrap();

        jm.schedule_job("part-job").unwrap();

        // Failure in Processor should only restart the pipelined region (Source + Processor)
        let status = jm.report_vertex_failure("part-job", "Processor").unwrap();
        assert_eq!(status, JobStatus::Restarting);

        let job = jm.get_job("part-job").unwrap();
        let src = job.find_vertex("Source").unwrap();
        let proc = job.find_vertex("Processor").unwrap();
        let snk = job.find_vertex("Sink").unwrap();

        // Affected region was reset for restart
        assert_eq!(src.state, VertexState::Created);
        assert_eq!(src.attempt, 1);
        assert_eq!(proc.state, VertexState::Created);
        assert_eq!(proc.attempt, 1);

        // Blocking downstream region remained Running!
        assert_eq!(snk.state, VertexState::Running);
    }

    #[test]
    fn test_8_restart_strategy_fixed_delay() {
        let mut jm = JobManager::new();
        let v = ExecutionVertex::new("task", 1);
        jm.submit_job(JobDescriptor::new("fixed-job", "Fixed", vec![v]))
            .unwrap();

        jm.set_restart_strategy(
            "fixed-job",
            RestartBackoffStrategy::FixedDelay {
                delay_ms: 50,
                max_attempts: 2,
            },
        )
        .unwrap();

        jm.schedule_job("fixed-job").unwrap();

        // Attempt 1
        let s1 = jm.report_vertex_failure("fixed-job", "task").unwrap();
        assert_eq!(s1, JobStatus::Restarting);
        jm.schedule_job("fixed-job").unwrap();

        // Attempt 2
        let s2 = jm.report_vertex_failure("fixed-job", "task").unwrap();
        assert_eq!(s2, JobStatus::Restarting);
        jm.schedule_job("fixed-job").unwrap();

        // Attempt 3 exceeds max_attempts (2) -> Cancelled
        let s3 = jm.report_vertex_failure("fixed-job", "task").unwrap();
        assert_eq!(s3, JobStatus::Cancelled);
    }

    #[test]
    fn test_9_restart_strategy_exponential_backoff() {
        let strategy = RestartBackoffStrategy::ExponentialBackoff {
            initial_delay_ms: 100,
            max_delay_ms: 1000,
            multiplier: 2.0,
            max_attempts: 4,
        };

        assert_eq!(strategy.calculate_delay_ms(0), 100);
        assert_eq!(strategy.calculate_delay_ms(1), 200);
        assert_eq!(strategy.calculate_delay_ms(2), 400);
        assert_eq!(strategy.calculate_delay_ms(3), 800);
        assert_eq!(strategy.calculate_delay_ms(4), 1000); // capped at max

        assert!(strategy.can_restart(0, &[], 0));
        assert!(strategy.can_restart(3, &[], 0));
        assert!(!strategy.can_restart(4, &[], 0));
    }

    #[test]
    fn test_10_restart_strategy_failure_rate_window() {
        let strategy = RestartBackoffStrategy::FailureRateWindow {
            max_failures_per_window: 2,
            window_duration_ms: 5000,
            delay_ms: 100,
        };

        let failures = vec![1000, 2000];
        // At t = 3000, failures at 1000 and 2000 are in [0, 3000], count is 2 -> allowed (< 2 is false)
        assert!(!strategy.can_restart(2, &failures, 3000));

        // At t = 7500, window is [2500, 7500]. Only failure at 2000 is outside! Count is 0 -> allowed!
        assert!(strategy.can_restart(2, &failures, 7500));
    }

    #[test]
    fn test_11_slot_sharing_group_assignment() {
        let mut jm = JobManager::new();
        jm.set_available_workers(vec![101, 102, 103]);

        let v1 = ExecutionVertex::new("mapper", 1);
        let v2 = ExecutionVertex::new("reducer", 1);
        jm.submit_job(JobDescriptor::new("slot-job", "SlotJob", vec![v1, v2]))
            .unwrap();

        let group = SlotSharingGroup::new("shared_group")
            .with_vertex("mapper")
            .with_vertex("reducer");
        jm.set_slot_sharing_group("slot-job", group).unwrap();

        jm.schedule_job("slot-job").unwrap();

        let job = jm.get_job("slot-job").unwrap();
        let w1 = job.find_vertex("mapper").unwrap().assigned_worker;
        let w2 = job.find_vertex("reducer").unwrap().assigned_worker;

        assert!(w1.is_some());
        assert_eq!(w1, w2);
    }

    #[test]
    fn test_12_colocation_constraint_enforcement() {
        let mut jm = JobManager::new();
        jm.set_available_workers(vec![42, 99]);

        let v1 = ExecutionVertex::new("head", 1);
        let v2 = ExecutionVertex::new("tail", 1);
        jm.submit_job(JobDescriptor::new("colo-job", "ColoJob", vec![v1, v2]))
            .unwrap();

        let constraint = CoLocationConstraint::new(
            "colo_1",
            "group_a",
            vec!["head".to_string(), "tail".to_string()],
        );
        jm.set_colocation_constraint("colo-job", constraint)
            .unwrap();

        jm.schedule_job("colo-job").unwrap();

        let job = jm.get_job("colo-job").unwrap();
        let head_worker = job.find_vertex("head").unwrap().assigned_worker;
        let tail_worker = job.find_vertex("tail").unwrap().assigned_worker;

        assert_eq!(head_worker, tail_worker);
    }

    #[test]
    fn test_13_checkpoint_recording_and_retrieval() {
        let mut jm = JobManager::new();
        let v = ExecutionVertex::new("op", 1);
        jm.submit_job(JobDescriptor::new("chk-job", "CheckpointJob", vec![v]))
            .unwrap();

        jm.record_checkpoint_with_size("chk-job", 1001, 4096)
            .unwrap();
        jm.record_checkpoint_with_size("chk-job", 1002, 8192)
            .unwrap();

        let latest = jm.get_latest_checkpoint("chk-job").unwrap();
        assert_eq!(latest.checkpoint_id, 1002);
        assert_eq!(latest.state_size_bytes, 8192);
    }

    #[test]
    fn test_14_snapshot_serialization_and_recovery() {
        let mut jm = JobManager::new();
        jm.set_available_workers(vec![1, 2, 3]);

        let v1 = ExecutionVertex::new("A", 1);
        let v2 = ExecutionVertex::new("B", 1);
        jm.submit_job(JobDescriptor::new("snap-job", "SnapJob", vec![v1, v2]))
            .unwrap();
        jm.register_edge("snap-job", ExecutionEdge::pipelined("A", "B"))
            .unwrap();
        jm.schedule_job("snap-job").unwrap();
        jm.record_checkpoint("snap-job", 55).unwrap();

        let snapshot = jm.create_snapshot();
        assert_eq!(snapshot.jobs.len(), 1);
        assert_eq!(snapshot.checkpoints.get("snap-job").unwrap().len(), 1);

        let mut recovered_jm = JobManager::new();
        recovered_jm.restore_snapshot(snapshot).unwrap();

        let recovered_job = recovered_jm.get_job("snap-job").unwrap();
        assert_eq!(recovered_job.status, JobStatus::Running);
        assert_eq!(recovered_job.vertices.len(), 2);

        let regions = recovered_jm.get_pipelined_regions("snap-job").unwrap();
        assert_eq!(regions.len(), 1);
        assert_eq!(regions[0].vertex_ids.len(), 2);

        let chk = recovered_jm.get_latest_checkpoint("snap-job").unwrap();
        assert_eq!(chk.checkpoint_id, 55);
    }
}
