//! Production-grade task scheduling and operator chaining runtime for stream-engine.
//!
//! Provides:
//! - Physical operator chaining (`build_operator_chains`) to fuse contiguous
//!   stream operators sharing partition affinity (`ShipStrategy::Forward`) and parallelism
//!   into unified pipeline stages, eliminating thread-hop serialization overhead.
//! - Multi-worker work-stealing task scheduler (`WorkStealingScheduler`) with
//!   dedicated global high-priority channels for punctuation barriers (watermarks,
//!   checkpoint barriers) and automatic load balancing across worker execution slots.

use std::collections::VecDeque;

/// Strategy defining how records or stream tasks are shipped between downstream operators.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ShipStrategy {
    /// In-memory direct forwarding within the same task thread / memory partition.
    Forward,
    /// Partitioning by record key hash across downstream parallel channels.
    Hash,
    /// Round-robin uniform rebalancing across all downstream channels.
    Rebalance,
    /// Broadcasting every record to every downstream parallel channel.
    Broadcast,
    /// Local round-robin rescaling across downstream instances without cluster-wide shuffle.
    Rescale,
}

impl ShipStrategy {
    /// Returns `true` if this shipping strategy allows operator fusion (chaining) in the same thread.
    #[inline]
    pub fn is_forward(&self) -> bool {
        matches!(self, Self::Forward)
    }

    /// Returns `true` if this shipping strategy preserves key-based record partitioning.
    #[inline]
    pub fn preserves_partitioning(&self) -> bool {
        matches!(self, Self::Forward | Self::Hash)
    }

    /// Returns `true` if this shipping strategy requires cross-worker network / IPC transport.
    #[inline]
    pub fn requires_network(&self) -> bool {
        !matches!(self, Self::Forward)
    }
}

/// Specification of a stream operator node within the logical DAG.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OperatorSpec {
    /// Unique operator identifier.
    pub id: String,
    /// Configured parallelism degree for this operator.
    pub parallelism: u32,
    /// Data shipping strategy to the subsequent downstream operator, or `None` if terminal sink.
    pub ship_to_next: Option<ShipStrategy>,
}

impl OperatorSpec {
    /// Creates a new operator specification.
    pub fn new(
        id: impl Into<String>,
        parallelism: u32,
        ship_to_next: Option<ShipStrategy>,
    ) -> Self {
        Self {
            id: id.into(),
            parallelism,
            ship_to_next,
        }
    }

    /// Helper to create an operator forwarding to downstream with identical parallelism.
    pub fn forward(id: impl Into<String>, parallelism: u32) -> Self {
        Self::new(id, parallelism, Some(ShipStrategy::Forward))
    }

    /// Helper to create an operator hashing to downstream.
    pub fn hash(id: impl Into<String>, parallelism: u32) -> Self {
        Self::new(id, parallelism, Some(ShipStrategy::Hash))
    }

    /// Helper to create an operator rebalancing to downstream.
    pub fn rebalance(id: impl Into<String>, parallelism: u32) -> Self {
        Self::new(id, parallelism, Some(ShipStrategy::Rebalance))
    }

    /// Helper to create an operator broadcasting to downstream.
    pub fn broadcast(id: impl Into<String>, parallelism: u32) -> Self {
        Self::new(id, parallelism, Some(ShipStrategy::Broadcast))
    }

    /// Helper to create a terminal sink operator with no downstream connection.
    pub fn sink(id: impl Into<String>, parallelism: u32) -> Self {
        Self::new(id, parallelism, None)
    }

    /// Determines if this operator can be chained with the immediately subsequent downstream operator.
    pub fn can_chain_with(&self, downstream: &OperatorSpec) -> bool {
        self.ship_to_next == Some(ShipStrategy::Forward)
            && self.parallelism == downstream.parallelism
    }
}

/// Physical execution stage containing one or more fused/chained operators.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChainedTaskStage {
    /// Zero-based physical stage identifier in topological order.
    pub stage_id: usize,
    /// Ordered list of operator identifiers executed sequentially within this single task stage.
    pub operator_ids: Vec<String>,
    /// Number of concurrent physical task instances running this stage.
    pub parallelism: u32,
}

impl ChainedTaskStage {
    /// Creates a new chained task stage.
    pub fn new(stage_id: usize, parallelism: u32) -> Self {
        Self {
            stage_id,
            operator_ids: Vec::new(),
            parallelism,
        }
    }

    /// Appends an operator to this stage.
    pub fn add_operator(&mut self, operator_id: impl Into<String>) {
        self.operator_ids.push(operator_id.into());
    }

    /// Returns the number of operators fused into this stage.
    #[inline]
    pub fn operator_count(&self) -> usize {
        self.operator_ids.len()
    }

    /// Checks if a given operator ID is present in this stage.
    pub fn contains_operator(&self, id: &str) -> bool {
        self.operator_ids.iter().any(|op_id| op_id == id)
    }
}

/// Compiles a linear sequence of operator specifications into fused physical execution stages.
///
/// Operators are chained together when:
/// 1. Upstream operator connects with [`ShipStrategy::Forward`].
/// 2. Downstream operator has identical degree of parallelism.
pub fn build_operator_chains(specs: &[OperatorSpec]) -> Vec<ChainedTaskStage> {
    if specs.is_empty() {
        return Vec::new();
    }

    let mut stages = Vec::new();
    let mut current_stage_id = 0;
    let mut current_operators = Vec::new();

    for (i, spec) in specs.iter().enumerate() {
        current_operators.push(spec.id.clone());
        let current_parallelism = spec.parallelism;

        let can_chain = if let Some(next_spec) = specs.get(i + 1) {
            spec.can_chain_with(next_spec)
        } else {
            false
        };

        if !can_chain {
            stages.push(ChainedTaskStage {
                stage_id: current_stage_id,
                operator_ids: std::mem::take(&mut current_operators),
                parallelism: current_parallelism,
            });
            current_stage_id += 1;
        }
    }

    stages
}

/// Real-time metrics counters tracking work-stealing scheduler throughput and steal efficiency.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SchedulerMetrics {
    /// Cumulative count of tasks submitted across all queues.
    pub submitted_total: u64,
    /// Cumulative count of tasks successfully polled and executed.
    pub executed_total: u64,
    /// Number of successful work-stealing operations between workers.
    pub steals_succeeded: u64,
    /// Number of failed work-stealing attempts when candidate victims had no spare work.
    pub steals_failed: u64,
    /// Number of high-priority control tasks executed with precedence.
    pub priority_executed: u64,
}

impl SchedulerMetrics {
    /// Resets all counters to zero.
    pub fn reset(&mut self) {
        *self = Self::default();
    }
}

/// Work-stealing task scheduler designed for high-throughput streaming runtimes.
///
/// Features:
/// - Partitioned per-worker local task deques minimizing lock/cache contention.
/// - Global prioritized control queue for checkpoint barriers and watermark punctuation.
/// - Dynamic batch work-stealing where idle workers balance load by taking up to half
///   of the busiest peer's pending backlog.
#[derive(Debug)]
pub struct WorkStealingScheduler<T> {
    num_workers: usize,
    worker_queues: Vec<VecDeque<T>>,
    priority_queue: VecDeque<T>,
    metrics: SchedulerMetrics,
}

impl<T> WorkStealingScheduler<T> {
    /// Initializes a new work-stealing scheduler with `num_workers` dedicated execution slots.
    pub fn new(num_workers: usize) -> Self {
        let workers = num_workers.max(1);
        let mut queues = Vec::with_capacity(workers);
        for _ in 0..workers {
            queues.push(VecDeque::new());
        }

        Self {
            num_workers: workers,
            worker_queues: queues,
            priority_queue: VecDeque::new(),
            metrics: SchedulerMetrics::default(),
        }
    }

    /// Submits a task to a designated worker's local execution queue.
    ///
    /// If `worker >= num_workers`, the task is routed round-robin via `worker % num_workers`.
    pub fn submit(&mut self, worker: usize, task: T) {
        let target = worker % self.num_workers;
        self.worker_queues[target].push_back(task);
        self.metrics.submitted_total += 1;
    }

    /// Submits a high-priority task (e.g. checkpoint barrier or watermark alignment)
    /// to the global priority queue.
    ///
    /// Any worker will process high-priority tasks before servicing its own local backlog.
    pub fn submit_priority(&mut self, task: T) {
        self.priority_queue.push_back(task);
        self.metrics.submitted_total += 1;
    }

    /// Polls for the next task to execute by `worker`.
    ///
    /// Polling precedence:
    /// 1. Global high-priority control queue.
    /// 2. Worker's local task queue.
    /// 3. Batch work-stealing from the busiest peer worker.
    pub fn poll(&mut self, worker: usize) -> Option<T> {
        let worker_idx = worker % self.num_workers;

        // 1. Check global high-priority queue first
        if let Some(task) = self.priority_queue.pop_front() {
            self.metrics.executed_total += 1;
            self.metrics.priority_executed += 1;
            return Some(task);
        }

        // 2. Check local queue
        if let Some(task) = self.worker_queues[worker_idx].pop_front() {
            self.metrics.executed_total += 1;
            return Some(task);
        }

        // 3. Attempt work-stealing from busiest peer
        let stolen = self.steal_batch(worker_idx);
        if stolen > 0 {
            if let Some(task) = self.worker_queues[worker_idx].pop_front() {
                self.metrics.executed_total += 1;
                return Some(task);
            }
        }

        None
    }

    /// Steals up to half of the pending tasks from the busiest victim worker into `thief_worker`.
    ///
    /// Returns the number of tasks successfully stolen and transferred.
    pub fn steal_batch(&mut self, thief_worker: usize) -> usize {
        let thief = thief_worker % self.num_workers;

        // Identify victim worker with greatest backlog excluding thief
        let mut busiest_worker = None;
        let mut max_len = 0;

        for (idx, q) in self.worker_queues.iter().enumerate() {
            if idx != thief && q.len() > max_len {
                max_len = q.len();
                busiest_worker = Some(idx);
            }
        }

        match busiest_worker {
            Some(victim) if max_len > 0 => {
                // Steal up to half of the victim's tasks (at least 1 if victim has work)
                let to_steal = (max_len / 2).max(1);
                for _ in 0..to_steal {
                    if let Some(task) = self.worker_queues[victim].pop_back() {
                        self.worker_queues[thief].push_back(task);
                    }
                }
                self.metrics.steals_succeeded += 1;
                to_steal
            }
            _ => {
                self.metrics.steals_failed += 1;
                0
            }
        }
    }

    /// Returns the total count of pending tasks across all worker queues and the priority queue.
    #[inline]
    pub fn pending_tasks(&self) -> usize {
        let workers_sum: usize = self.worker_queues.iter().map(|q| q.len()).sum();
        workers_sum + self.priority_queue.len()
    }

    /// Returns the current pending task backlog for a specific worker.
    #[inline]
    pub fn worker_load(&self, worker: usize) -> usize {
        let worker_idx = worker % self.num_workers;
        self.worker_queues[worker_idx].len()
    }

    /// Returns a reference to scheduler performance metrics.
    #[inline]
    pub fn metrics(&self) -> &SchedulerMetrics {
        &self.metrics
    }

    /// Returns the configured number of execution workers.
    #[inline]
    pub fn num_workers(&self) -> usize {
        self.num_workers
    }

    /// Returns `true` if there are no pending tasks anywhere in the scheduler.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.pending_tasks() == 0
    }

    /// Clears all pending tasks and resets scheduler queues.
    pub fn clear(&mut self) {
        for q in &mut self.worker_queues {
            q.clear();
        }
        self.priority_queue.clear();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_ship_strategy_properties() {
        assert!(ShipStrategy::Forward.is_forward());
        assert!(!ShipStrategy::Hash.is_forward());
        assert!(!ShipStrategy::Rebalance.is_forward());

        assert!(ShipStrategy::Forward.preserves_partitioning());
        assert!(ShipStrategy::Hash.preserves_partitioning());
        assert!(!ShipStrategy::Rebalance.preserves_partitioning());
        assert!(!ShipStrategy::Broadcast.preserves_partitioning());

        assert!(!ShipStrategy::Forward.requires_network());
        assert!(ShipStrategy::Hash.requires_network());
        assert!(ShipStrategy::Broadcast.requires_network());
        assert!(ShipStrategy::Rescale.requires_network());
    }

    #[test]
    fn test_operator_spec_constructors_and_chaining() {
        let op1 = OperatorSpec::forward("source", 4);
        let op2 = OperatorSpec::forward("map", 4);
        let op3 = OperatorSpec::hash("reduce", 4);
        let op4 = OperatorSpec::sink("sink", 4);

        assert!(op1.can_chain_with(&op2));
        // `ship_to_next` describes the edge to the next operator: map ships Forward into reduce
        // (same parallelism, chainable), while reduce ships by Hash and so breaks the chain.
        assert!(op2.can_chain_with(&op3));
        assert!(!op3.can_chain_with(&op4));
    }

    #[test]
    fn test_build_operator_chains_empty() {
        let empty_specs: Vec<OperatorSpec> = vec![];
        let stages = build_operator_chains(&empty_specs);
        assert!(stages.is_empty());
    }

    #[test]
    fn test_build_operator_chains_single_operator() {
        let specs = vec![OperatorSpec::sink("source_only", 2)];
        let stages = build_operator_chains(&specs);
        assert_eq!(stages.len(), 1);
        assert_eq!(stages[0].stage_id, 0);
        assert_eq!(stages[0].operator_ids, vec!["source_only"]);
        assert_eq!(stages[0].parallelism, 2);
    }

    #[test]
    fn test_build_operator_chains_fusion_pipeline() {
        let specs = vec![
            OperatorSpec::forward("source", 4),
            OperatorSpec::forward("filter", 4),
            OperatorSpec::forward("map", 4),
            OperatorSpec::sink("sink", 4),
        ];

        let stages = build_operator_chains(&specs);
        assert_eq!(stages.len(), 1);
        assert_eq!(stages[0].stage_id, 0);
        assert_eq!(
            stages[0].operator_ids,
            vec!["source", "filter", "map", "sink"]
        );
        assert_eq!(stages[0].parallelism, 4);
        assert_eq!(stages[0].operator_count(), 4);
        assert!(stages[0].contains_operator("filter"));
    }

    #[test]
    fn test_build_operator_chains_parallelism_mismatch_breaks_chain() {
        let specs = vec![
            OperatorSpec::forward("source", 4),
            OperatorSpec::forward("filter", 8), // Different parallelism!
            OperatorSpec::sink("sink", 8),
        ];

        let stages = build_operator_chains(&specs);
        assert_eq!(stages.len(), 2);
        assert_eq!(stages[0].operator_ids, vec!["source"]);
        assert_eq!(stages[0].parallelism, 4);
        assert_eq!(stages[1].operator_ids, vec!["filter", "sink"]);
        assert_eq!(stages[1].parallelism, 8);
    }

    #[test]
    fn test_build_operator_chains_strategy_breaks_chain() {
        let specs = vec![
            OperatorSpec::forward("source", 4),
            OperatorSpec::hash("key_by", 4), // Hash shuffle breaks chain
            OperatorSpec::forward("aggregate", 4),
            OperatorSpec::rebalance("rebalance", 4), // Rebalance breaks chain
            OperatorSpec::sink("sink", 4),
        ];

        let stages = build_operator_chains(&specs);
        assert_eq!(stages.len(), 3);
        assert_eq!(stages[0].operator_ids, vec!["source", "key_by"]);
        assert_eq!(stages[1].operator_ids, vec!["aggregate", "rebalance"]);
        assert_eq!(stages[2].operator_ids, vec!["sink"]);
    }

    #[test]
    fn test_scheduler_initialization_and_empty() {
        let scheduler: WorkStealingScheduler<u32> = WorkStealingScheduler::new(4);
        assert_eq!(scheduler.num_workers(), 4);
        assert_eq!(scheduler.pending_tasks(), 0);
        assert!(scheduler.is_empty());
        assert_eq!(scheduler.metrics().submitted_total, 0);
    }

    #[test]
    fn test_scheduler_submit_and_poll_fifo() {
        let mut scheduler = WorkStealingScheduler::new(2);
        scheduler.submit(0, "task1");
        scheduler.submit(0, "task2");

        assert_eq!(scheduler.pending_tasks(), 2);
        assert_eq!(scheduler.worker_load(0), 2);
        assert_eq!(scheduler.worker_load(1), 0);

        assert_eq!(scheduler.poll(0), Some("task1"));
        assert_eq!(scheduler.poll(0), Some("task2"));
        assert_eq!(scheduler.poll(0), None);
        assert_eq!(scheduler.metrics().executed_total, 2);
    }

    #[test]
    fn test_scheduler_priority_queue_precedence() {
        let mut scheduler = WorkStealingScheduler::new(2);
        scheduler.submit(0, "regular_task");
        scheduler.submit_priority("checkpoint_barrier");

        // Worker 0 should receive high-priority task first despite local queue having work
        assert_eq!(scheduler.poll(0), Some("checkpoint_barrier"));
        assert_eq!(scheduler.metrics().priority_executed, 1);

        assert_eq!(scheduler.poll(0), Some("regular_task"));
        assert_eq!(scheduler.metrics().executed_total, 2);
    }

    #[test]
    fn test_scheduler_work_stealing_batch() {
        let mut scheduler = WorkStealingScheduler::new(2);
        // Worker 0 receives 4 tasks; Worker 1 has none
        scheduler.submit(0, 10);
        scheduler.submit(0, 20);
        scheduler.submit(0, 30);
        scheduler.submit(0, 40);

        assert_eq!(scheduler.worker_load(0), 4);
        assert_eq!(scheduler.worker_load(1), 0);

        // Worker 1 polls, triggers work stealing: steals half (2 tasks) from Worker 0
        let polled = scheduler.poll(1);
        assert!(polled.is_some());
        assert_eq!(scheduler.metrics().steals_succeeded, 1);

        // Both workers should now share the remaining backlog
        assert_eq!(scheduler.pending_tasks(), 3);
    }

    #[test]
    fn test_scheduler_steal_failed_when_empty() {
        let mut scheduler: WorkStealingScheduler<i32> = WorkStealingScheduler::new(3);
        assert_eq!(scheduler.poll(0), None);
        assert_eq!(scheduler.metrics().steals_failed, 1);
        assert_eq!(scheduler.metrics().steals_succeeded, 0);
    }

    #[test]
    fn test_scheduler_metrics_tracking() {
        let mut scheduler = WorkStealingScheduler::new(2);
        scheduler.submit(0, "A");
        scheduler.submit(1, "B");
        scheduler.submit_priority("P");

        assert_eq!(scheduler.metrics().submitted_total, 3);
        assert_eq!(scheduler.metrics().executed_total, 0);

        let _ = scheduler.poll(1); // Polls priority "P"
        let _ = scheduler.poll(1); // Polls local "B"
        let _ = scheduler.poll(1); // Steals "A" from worker 0 and polls it

        assert_eq!(scheduler.metrics().executed_total, 3);
        assert_eq!(scheduler.metrics().priority_executed, 1);
        assert_eq!(scheduler.metrics().steals_succeeded, 1);

        let mut metrics = scheduler.metrics().clone();
        metrics.reset();
        assert_eq!(metrics.submitted_total, 0);
    }

    #[test]
    fn test_scheduler_out_of_bounds_worker_wraps() {
        let mut scheduler = WorkStealingScheduler::new(2);
        scheduler.submit(5, "wrapped_task"); // 5 % 2 == 1
        assert_eq!(scheduler.worker_load(1), 1);
        assert_eq!(scheduler.poll(3), Some("wrapped_task")); // 3 % 2 == 1
    }
}
