//! TaskManager implementation for distributed worker execution.
//!
//! Provides enterprise-grade task execution capabilities inspired by Apache Flink:
//! - Slot management with granular state transitions.
//! - Fixed-page (32 KiB) memory segment pools for network buffers and managed state.
//! - Local shuffle partitions and subpartition buffers for zero-copy intra-node data exchange.
//! - Garbage collection and memory pressure estimation with adaptive backpressure signaling.
//! - Subtask execution lifecycle supervision, cancelation interrupts, and local checkpoint barriers.

use serde::{Deserialize, Serialize};
use std::collections::{HashMap, VecDeque};

/// Standard Apache Flink style memory page size (32 KiB).
pub const PAGE_SIZE_BYTES: usize = 32 * 1024;

/// State of a physical or logical task execution slot.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum SlotState {
    /// Slot is unassigned and ready for allocation.
    Free,
    /// Slot is reserved for a specific job, waiting for deployment.
    Allocated,
    /// Slot is currently executing an active subtask.
    Active,
    /// Slot is stopping its subtask and releasing associated resources.
    Releasing,
}

/// Description of an individual execution slot inside a TaskManager.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskSlot {
    /// Zero-based slot index within the TaskManager.
    pub slot_index: usize,
    /// ID of the job assigned to this slot, if any.
    pub job_id: Option<String>,
    /// Current lifecycle state of the slot.
    pub state: SlotState,
    /// Amount of dedicated heap/managed memory reserved for this slot in bytes.
    pub allocated_memory_bytes: u64,
}

impl TaskSlot {
    /// Creates a new free TaskSlot with zero reserved bytes.
    pub fn new(slot_index: usize) -> Self {
        Self {
            slot_index,
            job_id: None,
            state: SlotState::Free,
            allocated_memory_bytes: 0,
        }
    }

    /// Checks if the slot is free.
    pub fn is_free(&self) -> bool {
        self.state == SlotState::Free
    }

    /// Checks if the slot is active.
    pub fn is_active(&self) -> bool {
        self.state == SlotState::Active
    }
}

/// Category of managed or off-heap memory segmentation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum MemoryType {
    /// On-heap execution memory for user operators and UDF state.
    HeapExecution,
    /// Off-heap direct memory for network shuffle and I/O buffers.
    OffHeapNetwork,
    /// Native off-heap memory for state backends (e.g., RocksDB block cache).
    ManagedRocksDb,
}

/// A fixed-size physical memory slice managed by the TaskManager.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MemorySegment {
    /// Unique identifier for this allocated segment.
    pub segment_id: u64,
    /// Type classification of this memory slice.
    pub memory_type: MemoryType,
    /// Page size in bytes (normally 32 KiB).
    pub page_size: usize,
    /// Underlying memory buffer.
    pub buffer: Vec<u8>,
}

impl MemorySegment {
    /// Allocates a new blank memory segment initialized with zeros.
    pub fn allocate(segment_id: u64, memory_type: MemoryType, page_size: usize) -> Self {
        Self {
            segment_id,
            memory_type,
            page_size,
            buffer: vec![0u8; page_size],
        }
    }
}

/// Fixed-size page pool managing network buffers and off-heap state memory.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MemorySegmentPool {
    /// Kind of memory managed by this pool.
    pub memory_type: MemoryType,
    /// Size of each page in bytes.
    pub page_size: usize,
    /// Total number of pages provisioned.
    pub total_pages: usize,
    /// Available segment IDs for fast recycling.
    free_page_ids: VecDeque<u64>,
    /// Total count of currently leased pages.
    allocated_count: usize,
    /// Monotonic counter for issuing segment IDs.
    next_segment_id: u64,
}

impl MemorySegmentPool {
    /// Creates a new pool with the given capacity.
    pub fn new(memory_type: MemoryType, total_pages: usize) -> Self {
        let mut free_page_ids = VecDeque::with_capacity(total_pages);
        for id in 1..=(total_pages as u64) {
            free_page_ids.push_back(id);
        }
        Self {
            memory_type,
            page_size: PAGE_SIZE_BYTES,
            total_pages,
            free_page_ids,
            allocated_count: 0,
            next_segment_id: (total_pages as u64) + 1,
        }
    }

    /// Next segment ID that would be issued by the monotonic counter.
    pub fn next_segment_id(&self) -> u64 {
        self.next_segment_id
    }

    /// Requests a segment from the pool. Returns Err if pool is exhausted.
    pub fn allocate_segment(&mut self) -> Result<MemorySegment, String> {
        if let Some(id) = self.free_page_ids.pop_front() {
            self.allocated_count += 1;
            Ok(MemorySegment::allocate(
                id,
                self.memory_type,
                self.page_size,
            ))
        } else {
            Err(format!(
                "MemorySegmentPool ({:?}) exhausted: {}/{} pages currently in use",
                self.memory_type, self.allocated_count, self.total_pages
            ))
        }
    }

    /// Returns a segment back to the free pool.
    pub fn release_segment(&mut self, segment: MemorySegment) -> Result<(), String> {
        if segment.memory_type != self.memory_type {
            return Err(format!(
                "Mismatched memory type: expected {:?}, got {:?}",
                self.memory_type, segment.memory_type
            ));
        }
        if self.allocated_count == 0 {
            return Err("Cannot release segment: pool has 0 allocated segments".to_string());
        }
        self.allocated_count -= 1;
        self.free_page_ids.push_back(segment.segment_id);
        Ok(())
    }

    /// Returns the number of currently free pages.
    pub fn free_pages_count(&self) -> usize {
        self.free_page_ids.len()
    }

    /// Returns the number of currently leased pages.
    pub fn allocated_pages_count(&self) -> usize {
        self.allocated_count
    }

    /// Total capacity in bytes.
    pub fn total_bytes(&self) -> usize {
        self.total_pages * self.page_size
    }

    /// Currently used memory in bytes.
    pub fn used_bytes(&self) -> usize {
        self.allocated_count * self.page_size
    }

    /// Pool utilization fraction between 0.0 and 1.0.
    pub fn utilization_ratio(&self) -> f64 {
        if self.total_pages == 0 {
            0.0
        } else {
            self.allocated_count as f64 / self.total_pages as f64
        }
    }
}

/// Buffer packet stored inside a local shuffle subpartition.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SubpartitionBuffer {
    /// Monotonic sequence ID within the subpartition stream.
    pub buffer_id: u64,
    /// Sequence counter for ordering verification.
    pub sequence_number: u64,
    /// Serialized record bytes or watermark payload.
    pub payload: Vec<u8>,
    /// Flag indicating this is an EndOfPartitionMarker.
    pub is_end_of_partition: bool,
}

/// Dedicated subpartition holding queue of buffers destined for a single downstream channel.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ResultSubpartition {
    /// Subpartition index corresponding to the consumer channel.
    pub subpartition_index: usize,
    /// In-memory queue of pending data buffers.
    pub buffers: VecDeque<SubpartitionBuffer>,
    /// Accumulated bytes currently queued in memory.
    pub total_bytes: usize,
    /// Total bytes spilled to simulated secondary storage.
    pub spilled_bytes: usize,
    /// Whether this subpartition has received an EndOfPartition buffer.
    pub is_finished: bool,
    /// Next sequence counter.
    next_sequence: u64,
}

impl ResultSubpartition {
    /// Creates a new empty subpartition.
    pub fn new(subpartition_index: usize) -> Self {
        Self {
            subpartition_index,
            buffers: VecDeque::new(),
            total_bytes: 0,
            spilled_bytes: 0,
            is_finished: false,
            next_sequence: 0,
        }
    }

    /// Pushes a new data buffer into the subpartition.
    pub fn add_buffer(&mut self, buffer_id: u64, payload: Vec<u8>, is_eop: bool) {
        let size = payload.len();
        let seq = self.next_sequence;
        self.next_sequence += 1;
        if is_eop {
            self.is_finished = true;
        }
        self.total_bytes += size;
        self.buffers.push_back(SubpartitionBuffer {
            buffer_id,
            sequence_number: seq,
            payload,
            is_end_of_partition: is_eop,
        });
    }

    /// Pops the next ready buffer from the queue.
    pub fn poll_buffer(&mut self) -> Option<SubpartitionBuffer> {
        if let Some(buf) = self.buffers.pop_front() {
            self.total_bytes = self.total_bytes.saturating_sub(buf.payload.len());
            Some(buf)
        } else {
            None
        }
    }

    /// Simulates spilling in-memory buffers to disk if total bytes exceed the limit.
    pub fn spill_excess(&mut self, max_in_memory: usize) -> usize {
        let mut spilled = 0;
        while self.total_bytes > max_in_memory && !self.buffers.is_empty() {
            if let Some(buf) = self.buffers.pop_front() {
                let len = buf.payload.len();
                self.total_bytes = self.total_bytes.saturating_sub(len);
                self.spilled_bytes += len;
                spilled += len;
            }
        }
        spilled
    }
}

/// A ResultPartition produces intermediate records partitioned into multiple subpartitions.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ResultPartition {
    /// Unique identifier for this partition.
    pub partition_id: String,
    /// Associated job ID.
    pub job_id: String,
    /// Subpartitions indexed by consumer channel.
    pub subpartitions: Vec<ResultSubpartition>,
    /// In-memory limit threshold before spilling is triggered.
    pub max_in_memory_bytes: usize,
    /// Monotonic buffer ID counter.
    next_buffer_id: u64,
}

impl ResultPartition {
    /// Creates a new ResultPartition with given number of subpartitions.
    pub fn new(
        partition_id: impl Into<String>,
        job_id: impl Into<String>,
        num_subpartitions: usize,
        max_in_memory_bytes: usize,
    ) -> Self {
        let mut subpartitions = Vec::with_capacity(num_subpartitions);
        for idx in 0..num_subpartitions {
            subpartitions.push(ResultSubpartition::new(idx));
        }
        Self {
            partition_id: partition_id.into(),
            job_id: job_id.into(),
            subpartitions,
            max_in_memory_bytes,
            next_buffer_id: 1,
        }
    }

    /// Emits data into a target subpartition.
    pub fn emit(
        &mut self,
        subpartition_idx: usize,
        payload: Vec<u8>,
        is_eop: bool,
    ) -> Result<u64, String> {
        if subpartition_idx >= self.subpartitions.len() {
            return Err(format!(
                "Subpartition index {} out of range (max: {})",
                subpartition_idx,
                self.subpartitions.len()
            ));
        }
        let buf_id = self.next_buffer_id;
        self.next_buffer_id += 1;
        self.subpartitions[subpartition_idx].add_buffer(buf_id, payload, is_eop);
        Ok(buf_id)
    }

    /// Polls data from a target subpartition.
    pub fn poll(&mut self, subpartition_idx: usize) -> Result<Option<SubpartitionBuffer>, String> {
        if subpartition_idx >= self.subpartitions.len() {
            return Err(format!(
                "Subpartition index {} out of range (max: {})",
                subpartition_idx,
                self.subpartitions.len()
            ));
        }
        Ok(self.subpartitions[subpartition_idx].poll_buffer())
    }

    /// Returns aggregate in-memory buffered bytes across all subpartitions.
    pub fn total_in_memory_bytes(&self) -> usize {
        self.subpartitions.iter().map(|s| s.total_bytes).sum()
    }
}

/// Manages registration and lifecycle of local shuffle partitions on this TaskManager.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ResultPartitionManager {
    /// Active partitions keyed by partition ID.
    partitions: HashMap<String, ResultPartition>,
}

impl ResultPartitionManager {
    /// Creates an empty partition manager.
    pub fn new() -> Self {
        Self {
            partitions: HashMap::new(),
        }
    }

    /// Registers a new result partition.
    pub fn register_partition(
        &mut self,
        partition_id: impl Into<String>,
        job_id: impl Into<String>,
        num_subpartitions: usize,
        max_in_memory_bytes: usize,
    ) -> Result<(), String> {
        let pid = partition_id.into();
        if self.partitions.contains_key(&pid) {
            return Err(format!("Partition '{}' already registered", pid));
        }
        self.partitions.insert(
            pid.clone(),
            ResultPartition::new(pid, job_id, num_subpartitions, max_in_memory_bytes),
        );
        Ok(())
    }

    /// Produces data into a specific subpartition.
    pub fn produce_subpartition_data(
        &mut self,
        partition_id: &str,
        subpartition_idx: usize,
        data: Vec<u8>,
        is_eop: bool,
    ) -> Result<u64, String> {
        match self.partitions.get_mut(partition_id) {
            Some(part) => part.emit(subpartition_idx, data, is_eop),
            None => Err(format!("ResultPartition '{}' not found", partition_id)),
        }
    }

    /// Consumes the next available buffer from a specific subpartition.
    pub fn consume_subpartition_data(
        &mut self,
        partition_id: &str,
        subpartition_idx: usize,
    ) -> Result<Option<SubpartitionBuffer>, String> {
        match self.partitions.get_mut(partition_id) {
            Some(part) => part.poll(subpartition_idx),
            None => Err(format!("ResultPartition '{}' not found", partition_id)),
        }
    }

    /// Spills subpartition excess if it exceeds memory threshold.
    pub fn spill_subpartition_if_needed(
        &mut self,
        partition_id: &str,
        subpartition_idx: usize,
        memory_limit: usize,
    ) -> Result<usize, String> {
        let part = self
            .partitions
            .get_mut(partition_id)
            .ok_or_else(|| format!("ResultPartition '{}' not found", partition_id))?;
        if subpartition_idx >= part.subpartitions.len() {
            return Err(format!(
                "Subpartition index {} out of range",
                subpartition_idx
            ));
        }
        Ok(part.subpartitions[subpartition_idx].spill_excess(memory_limit))
    }

    /// Releases all result partitions associated with a finished or failed job.
    pub fn release_job_partitions(&mut self, job_id: &str) -> usize {
        let before = self.partitions.len();
        self.partitions.retain(|_, p| p.job_id != job_id);
        before - self.partitions.len()
    }

    /// Total buffered bytes held across all partitions.
    pub fn total_buffered_bytes(&self) -> usize {
        self.partitions
            .values()
            .map(|p| p.total_in_memory_bytes())
            .sum()
    }

    /// Returns the number of active partitions.
    pub fn partition_count(&self) -> usize {
        self.partitions.len()
    }
}

/// Resource requirements and cgroup constraints for an assigned subtask.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TaskResourceProfile {
    /// Number of logical CPU cores allocated.
    pub cpu_cores: f64,
    /// Heap execution memory in bytes.
    pub heap_bytes: u64,
    /// Off-heap network buffer memory in bytes.
    pub off_heap_network_bytes: u64,
    /// Managed state memory (RocksDB) in bytes.
    pub managed_state_bytes: u64,
}

impl TaskResourceProfile {
    /// Default standard resource profile (1.0 core, 512MB heap, 128MB net, 256MB state).
    pub fn standard() -> Self {
        Self {
            cpu_cores: 1.0,
            heap_bytes: 512 * 1024 * 1024,
            off_heap_network_bytes: 128 * 1024 * 1024,
            managed_state_bytes: 256 * 1024 * 1024,
        }
    }
}

/// Level of host memory saturation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum MemoryPressureLevel {
    /// Memory usage under 75%; healthy operation.
    Normal,
    /// Memory usage between 75% and 90%; GC activity increasing.
    Moderate,
    /// Memory usage over 90%; immediate risk of OOM and spilling required.
    Critical,
}

/// Adaptive backpressure signal communicated to upstream operators.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum BackpressureSignal {
    /// Input and output buffers are flowing smoothly.
    None,
    /// Buffer pool utilization between 60% and 80%.
    Low,
    /// Buffer pool utilization between 80% and 95%.
    High,
    /// Output buffer completely saturated; task must suspend consumption.
    Severe,
}

/// Telemetry and resource pressure monitor for a TaskManager instance.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TaskManagerResourceMetrics {
    /// Current CPU utilization percentage (0.0 to 100.0).
    pub cpu_usage_pct: f64,
    /// Heap memory currently occupied in bytes.
    pub heap_used_bytes: u64,
    /// Maximum heap memory capacity in bytes.
    pub heap_max_bytes: u64,
    /// Currently used network buffer pages.
    pub network_buffer_used_pages: usize,
    /// Total network buffer pages configured.
    pub network_buffer_total_pages: usize,
    /// Accumulated GC pause duration in milliseconds.
    pub gc_pause_millis_total: u64,
}

impl TaskManagerResourceMetrics {
    /// Evaluates current memory pressure level based on heap and total memory.
    pub fn evaluate_memory_pressure(
        &self,
        reserved_bytes: u64,
        total_bytes: u64,
    ) -> MemoryPressureLevel {
        if total_bytes == 0 {
            return MemoryPressureLevel::Normal;
        }
        let ratio = reserved_bytes as f64 / total_bytes as f64;
        if ratio >= 0.90 {
            MemoryPressureLevel::Critical
        } else if ratio >= 0.75 {
            MemoryPressureLevel::Moderate
        } else {
            MemoryPressureLevel::Normal
        }
    }

    /// Evaluates upstream backpressure signal based on network buffer pool saturation.
    pub fn evaluate_backpressure(&self) -> BackpressureSignal {
        if self.network_buffer_total_pages == 0 {
            return BackpressureSignal::None;
        }
        let ratio = self.network_buffer_used_pages as f64 / self.network_buffer_total_pages as f64;
        if ratio >= 0.95 {
            BackpressureSignal::Severe
        } else if ratio >= 0.80 {
            BackpressureSignal::High
        } else if ratio >= 0.60 {
            BackpressureSignal::Low
        } else {
            BackpressureSignal::None
        }
    }
}

/// Lifecycle execution state of an individual subtask.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ExecutionState {
    /// Subtask created and defined in the execution graph.
    Created,
    /// Subtask being deployed to the assigned TaskSlot.
    Deploying,
    /// Subtask actively processing stream records.
    Running,
    /// Cancelation signal sent, awaiting worker thread termination.
    Canceling,
    /// Subtask has terminated due to cancelation.
    Canceled,
    /// Subtask encountered an unhandled exception or fatal error.
    Failed,
    /// Subtask successfully processed all records to completion.
    Finished,
}

/// Context managing thread execution, checkpoints, and interruption of a subtask.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SubtaskExecutionContext {
    /// Unique identifier of the subtask (e.g., "job1_vertex2_subtask0").
    pub subtask_id: String,
    /// Job ID this subtask belongs to.
    pub job_id: String,
    /// Slot index hosting this subtask.
    pub slot_index: usize,
    /// Current execution state.
    pub execution_state: ExecutionState,
    /// ID of pending checkpoint barrier being processed, if any.
    pub checkpoint_barrier_id: Option<u64>,
    /// List of successfully acknowledged checkpoint IDs.
    pub acknowledged_checkpoints: Vec<u64>,
    /// Interrupt flag set during cancelation.
    pub interrupted: bool,
    /// Assigned resource profile.
    pub resource_profile: TaskResourceProfile,
}

impl SubtaskExecutionContext {
    /// Creates a new SubtaskExecutionContext in Created state.
    pub fn new(
        subtask_id: impl Into<String>,
        job_id: impl Into<String>,
        slot_index: usize,
        resource_profile: TaskResourceProfile,
    ) -> Self {
        Self {
            subtask_id: subtask_id.into(),
            job_id: job_id.into(),
            slot_index,
            execution_state: ExecutionState::Created,
            checkpoint_barrier_id: None,
            acknowledged_checkpoints: Vec::new(),
            interrupted: false,
            resource_profile,
        }
    }

    /// Transitions subtask to Deploying and then Running.
    pub fn start(&mut self) -> Result<(), String> {
        if self.execution_state != ExecutionState::Created {
            return Err(format!(
                "Cannot start subtask {} from state {:?}",
                self.subtask_id, self.execution_state
            ));
        }
        self.execution_state = ExecutionState::Running;
        Ok(())
    }

    /// Sends interrupt signal and marks subtask as Canceled.
    pub fn cancel_subtask_with_interrupt(&mut self) -> Result<(), String> {
        match self.execution_state {
            ExecutionState::Finished | ExecutionState::Failed | ExecutionState::Canceled => {
                Err(format!(
                    "Subtask {} is already terminated ({:?})",
                    self.subtask_id, self.execution_state
                ))
            }
            _ => {
                self.interrupted = true;
                self.execution_state = ExecutionState::Canceled;
                Ok(())
            }
        }
    }

    /// Injects a local checkpoint barrier.
    pub fn trigger_local_checkpoint(&mut self, checkpoint_id: u64) -> Result<(), String> {
        if self.execution_state != ExecutionState::Running {
            return Err(format!(
                "Cannot trigger checkpoint on subtask {} in state {:?}",
                self.subtask_id, self.execution_state
            ));
        }
        self.checkpoint_barrier_id = Some(checkpoint_id);
        Ok(())
    }

    /// Confirms completion of local state persistence for a checkpoint.
    pub fn acknowledge_checkpoint(&mut self, checkpoint_id: u64) -> Result<(), String> {
        if self.checkpoint_barrier_id != Some(checkpoint_id) {
            return Err(format!(
                "Checkpoint mismatch for subtask {}: expected {:?}, got {}",
                self.subtask_id, self.checkpoint_barrier_id, checkpoint_id
            ));
        }
        self.checkpoint_barrier_id = None;
        self.acknowledged_checkpoints.push(checkpoint_id);
        Ok(())
    }

    /// Returns whether the subtask thread has received an interrupt.
    pub fn is_interrupted(&self) -> bool {
        self.interrupted
    }
}

/// Periodic heartbeat payload emitted by TaskManager to the JobManager / ClusterLeader.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TaskManagerHeartbeat {
    /// Identifier of the reporting TaskManager.
    pub tm_id: String,
    /// Total number of slots configured.
    pub total_slots: usize,
    /// Number of unallocated slots available.
    pub free_slots: usize,
    /// Number of actively computing slots.
    pub active_slots: usize,
    /// Total memory currently reserved/used in bytes.
    pub memory_used_bytes: u64,
    /// Total available physical memory in bytes.
    pub memory_total_bytes: u64,
    /// Host memory pressure level.
    pub pressure_level: MemoryPressureLevel,
    /// Upstream backpressure signal.
    pub backpressure_signal: BackpressureSignal,
}

/// Distributed worker engine responsible for running tasks, managing memory pools, and local shuffle.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TaskManager {
    /// Unique TaskManager identifier (e.g., "tm_192.168.1.10_8081").
    pub tm_id: String,
    /// Array of execution slots.
    pub slots: Vec<TaskSlot>,
    /// Total memory budget in bytes.
    pub total_memory_bytes: u64,
    /// Currently reserved memory in bytes across all slots.
    pub reserved_memory_bytes: u64,
    /// Fixed-page pool for network shuffle buffers.
    pub network_pool: MemorySegmentPool,
    /// Fixed-page pool for managed RocksDB state memory.
    pub rocksdb_pool: MemorySegmentPool,
    /// Local partition manager for zero-copy shuffle exchange.
    pub partition_manager: ResultPartitionManager,
    /// Registered subtask execution contexts.
    pub subtasks: HashMap<String, SubtaskExecutionContext>,
    /// Resource metrics and GC pressure telemetry.
    pub metrics: TaskManagerResourceMetrics,
}

impl TaskManager {
    /// Creates and boots a new TaskManager with configured slots and memory limit.
    pub fn new(tm_id: impl Into<String>, num_slots: usize, total_memory_bytes: u64) -> Self {
        let mut slots = Vec::with_capacity(num_slots);
        for i in 0..num_slots {
            slots.push(TaskSlot::new(i));
        }

        // Allocate 1024 pages (32MB) for network shuffle, 2048 pages (64MB) for RocksDB
        let network_pool = MemorySegmentPool::new(MemoryType::OffHeapNetwork, 1024);
        let rocksdb_pool = MemorySegmentPool::new(MemoryType::ManagedRocksDb, 2048);

        let metrics = TaskManagerResourceMetrics {
            cpu_usage_pct: 0.0,
            heap_used_bytes: 0,
            heap_max_bytes: total_memory_bytes,
            network_buffer_used_pages: 0,
            network_buffer_total_pages: 1024,
            gc_pause_millis_total: 0,
        };

        Self {
            tm_id: tm_id.into(),
            slots,
            total_memory_bytes,
            reserved_memory_bytes: 0,
            network_pool,
            rocksdb_pool,
            partition_manager: ResultPartitionManager::new(),
            subtasks: HashMap::new(),
            metrics,
        }
    }

    /// Reserves a free slot for a specific job.
    pub fn allocate_slot(
        &mut self,
        slot_index: usize,
        job_id: impl Into<String>,
    ) -> Result<(), String> {
        if slot_index >= self.slots.len() {
            return Err(format!(
                "Slot index {} out of bounds (total slots: {})",
                slot_index,
                self.slots.len()
            ));
        }
        if self.slots[slot_index].state != SlotState::Free {
            return Err(format!(
                "Slot {} is not free (state: {:?})",
                slot_index, self.slots[slot_index].state
            ));
        }
        self.slots[slot_index].state = SlotState::Allocated;
        self.slots[slot_index].job_id = Some(job_id.into());
        Ok(())
    }

    /// Transitions an allocated slot into the Active running state.
    pub fn activate_slot(&mut self, slot_index: usize) -> Result<(), String> {
        if slot_index >= self.slots.len() {
            return Err(format!("Slot index {} out of bounds", slot_index));
        }
        if self.slots[slot_index].state != SlotState::Allocated {
            return Err(format!(
                "Slot {} must be Allocated before activation (currently {:?})",
                slot_index, self.slots[slot_index].state
            ));
        }
        self.slots[slot_index].state = SlotState::Active;
        Ok(())
    }

    /// Reserves an amount of memory from the general pool.
    pub fn reserve_memory(&mut self, bytes: u64) -> Result<(), String> {
        if self.reserved_memory_bytes + bytes > self.total_memory_bytes {
            return Err(format!(
                "Cannot reserve {} bytes: {}/{} bytes already reserved",
                bytes, self.reserved_memory_bytes, self.total_memory_bytes
            ));
        }
        self.reserved_memory_bytes += bytes;
        Ok(())
    }

    /// Releases previously reserved memory back to the general pool.
    pub fn release_memory(&mut self, bytes: u64) {
        self.reserved_memory_bytes = self.reserved_memory_bytes.saturating_sub(bytes);
    }

    /// Frees an individual slot and resets its allocation.
    pub fn free_slot(&mut self, slot_index: usize) -> Result<(), String> {
        if slot_index >= self.slots.len() {
            return Err(format!("Slot index {} out of bounds", slot_index));
        }
        let slot = &mut self.slots[slot_index];
        if slot.state == SlotState::Free {
            return Ok(());
        }
        slot.state = SlotState::Free;
        slot.job_id = None;
        slot.allocated_memory_bytes = 0;
        Ok(())
    }

    /// Frees all slots assigned to a specific job ID. Returns count of freed slots.
    pub fn free_job_slots(&mut self, job_id: &str) -> usize {
        let mut freed = 0;
        for slot in &mut self.slots {
            if slot.job_id.as_deref() == Some(job_id) {
                slot.state = SlotState::Free;
                slot.job_id = None;
                slot.allocated_memory_bytes = 0;
                freed += 1;
            }
        }
        self.partition_manager.release_job_partitions(job_id);
        self.subtasks.retain(|_, ctx| ctx.job_id != job_id);
        freed
    }

    /// Builds a heartbeat snapshot of this TaskManager.
    pub fn build_heartbeat(&self) -> TaskManagerHeartbeat {
        let free_slots = self
            .slots
            .iter()
            .filter(|s| s.state == SlotState::Free)
            .count();
        let active_slots = self
            .slots
            .iter()
            .filter(|s| s.state == SlotState::Active)
            .count();
        let pressure_level = self
            .metrics
            .evaluate_memory_pressure(self.reserved_memory_bytes, self.total_memory_bytes);
        let backpressure_signal = self.metrics.evaluate_backpressure();

        TaskManagerHeartbeat {
            tm_id: self.tm_id.clone(),
            total_slots: self.slots.len(),
            free_slots,
            active_slots,
            memory_used_bytes: self.reserved_memory_bytes,
            memory_total_bytes: self.total_memory_bytes,
            pressure_level,
            backpressure_signal,
        }
    }

    /// Returns an immutable reference to a slot by index.
    pub fn slot(&self, slot_index: usize) -> Option<&TaskSlot> {
        self.slots.get(slot_index)
    }

    /// Returns a mutable reference to a slot by index.
    pub fn slot_mut(&mut self, slot_index: usize) -> Option<&mut TaskSlot> {
        self.slots.get_mut(slot_index)
    }

    /// Deploys and registers a subtask execution context into an allocated slot.
    pub fn deploy_subtask(&mut self, mut subtask: SubtaskExecutionContext) -> Result<(), String> {
        let slot_idx = subtask.slot_index;
        if slot_idx >= self.slots.len() {
            return Err(format!("Slot index {} invalid", slot_idx));
        }
        if self.slots[slot_idx].state != SlotState::Allocated {
            return Err(format!(
                "Slot {} must be Allocated to deploy subtask (state: {:?})",
                slot_idx, self.slots[slot_idx].state
            ));
        }
        subtask.start()?;
        self.activate_slot(slot_idx)?;
        self.subtasks.insert(subtask.subtask_id.clone(), subtask);
        Ok(())
    }

    /// Cancels a running subtask, sets its interrupt flag, and frees the slot.
    pub fn cancel_subtask_with_interrupt(&mut self, subtask_id: &str) -> Result<(), String> {
        let subtask = self
            .subtasks
            .get_mut(subtask_id)
            .ok_or_else(|| format!("Subtask '{}' not found", subtask_id))?;
        subtask.cancel_subtask_with_interrupt()?;
        let slot_idx = subtask.slot_index;
        self.free_slot(slot_idx)?;
        Ok(())
    }

    /// Triggers a checkpoint barrier on a running subtask.
    pub fn trigger_local_checkpoint(
        &mut self,
        subtask_id: &str,
        checkpoint_id: u64,
    ) -> Result<(), String> {
        let subtask = self
            .subtasks
            .get_mut(subtask_id)
            .ok_or_else(|| format!("Subtask '{}' not found", subtask_id))?;
        subtask.trigger_local_checkpoint(checkpoint_id)
    }

    /// Accessor for subtask context.
    pub fn subtask(&self, subtask_id: &str) -> Option<&SubtaskExecutionContext> {
        self.subtasks.get(subtask_id)
    }

    /// Mutable accessor for subtask context.
    pub fn subtask_mut(&mut self, subtask_id: &str) -> Option<&mut SubtaskExecutionContext> {
        self.subtasks.get_mut(subtask_id)
    }

    /// Produces shuffle data into the local result partition manager.
    pub fn produce_subpartition_data(
        &mut self,
        partition_id: &str,
        subpartition_idx: usize,
        data: Vec<u8>,
        is_eop: bool,
    ) -> Result<u64, String> {
        self.partition_manager.produce_subpartition_data(
            partition_id,
            subpartition_idx,
            data,
            is_eop,
        )
    }

    /// Consumes shuffle data from the local result partition manager.
    pub fn consume_subpartition_data(
        &mut self,
        partition_id: &str,
        subpartition_idx: usize,
    ) -> Result<Option<SubpartitionBuffer>, String> {
        self.partition_manager
            .consume_subpartition_data(partition_id, subpartition_idx)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_task_manager_initialization() {
        let tm = TaskManager::new("tm-node-1", 4, 1024 * 1024 * 1024);
        assert_eq!(tm.tm_id, "tm-node-1");
        assert_eq!(tm.slots.len(), 4);
        assert_eq!(tm.total_memory_bytes, 1024 * 1024 * 1024);
        assert_eq!(tm.reserved_memory_bytes, 0);

        for s in &tm.slots {
            assert_eq!(s.state, SlotState::Free);
            assert!(s.is_free());
            assert!(!s.is_active());
            assert!(s.job_id.is_none());
        }
    }

    #[test]
    fn test_allocate_and_activate_slot() {
        let mut tm = TaskManager::new("tm-1", 2, 500_000);
        assert!(tm.allocate_slot(0, "job-alpha").is_ok());

        let slot = tm.slot(0).unwrap();
        assert_eq!(slot.state, SlotState::Allocated);
        assert_eq!(slot.job_id.as_deref(), Some("job-alpha"));

        assert!(tm.activate_slot(0).is_ok());
        assert_eq!(tm.slot(0).unwrap().state, SlotState::Active);
        assert!(tm.slot(0).unwrap().is_active());
    }

    #[test]
    fn test_allocate_invalid_slot_or_already_allocated() {
        let mut tm = TaskManager::new("tm-1", 2, 500_000);
        assert!(tm.allocate_slot(5, "job-alpha").is_err());

        assert!(tm.allocate_slot(1, "job-alpha").is_ok());
        // Double allocation must fail
        assert!(tm.allocate_slot(1, "job-beta").is_err());
        // Cannot activate without allocating
        assert!(tm.activate_slot(0).is_err());
    }

    #[test]
    fn test_free_slot_and_free_job_slots() {
        let mut tm = TaskManager::new("tm-1", 4, 1_000_000);
        tm.allocate_slot(0, "job-1").unwrap();
        tm.allocate_slot(1, "job-1").unwrap();
        tm.allocate_slot(2, "job-2").unwrap();

        assert_eq!(tm.free_job_slots("job-1"), 2);
        assert!(tm.slot(0).unwrap().is_free());
        assert!(tm.slot(1).unwrap().is_free());
        assert_eq!(tm.slot(2).unwrap().job_id.as_deref(), Some("job-2"));

        assert!(tm.free_slot(2).is_ok());
        assert!(tm.slot(2).unwrap().is_free());
    }

    #[test]
    fn test_reserve_and_release_memory() {
        let mut tm = TaskManager::new("tm-1", 2, 1000);
        assert!(tm.reserve_memory(600).is_ok());
        assert_eq!(tm.reserved_memory_bytes, 600);

        // Exceeding memory limit fails
        assert!(tm.reserve_memory(500).is_err());
        assert_eq!(tm.reserved_memory_bytes, 600);

        tm.release_memory(200);
        assert_eq!(tm.reserved_memory_bytes, 400);

        // Saturating sub does not underflow
        tm.release_memory(1000);
        assert_eq!(tm.reserved_memory_bytes, 0);
    }

    #[test]
    fn test_heartbeat_generation() {
        let mut tm = TaskManager::new("tm-worker-42", 4, 1_000_000);
        tm.allocate_slot(0, "job-xyz").unwrap();
        tm.activate_slot(0).unwrap();
        tm.reserve_memory(800_000).unwrap();

        let hb = tm.build_heartbeat();
        assert_eq!(hb.tm_id, "tm-worker-42");
        assert_eq!(hb.total_slots, 4);
        assert_eq!(hb.free_slots, 3);
        assert_eq!(hb.active_slots, 1);
        assert_eq!(hb.memory_used_bytes, 800_000);
        assert_eq!(hb.memory_total_bytes, 1_000_000);
        assert_eq!(hb.pressure_level, MemoryPressureLevel::Moderate);
        assert_eq!(hb.backpressure_signal, BackpressureSignal::None);
    }

    #[test]
    fn test_memory_segment_pool_allocation_and_release() {
        let mut pool = MemorySegmentPool::new(MemoryType::OffHeapNetwork, 8);
        assert_eq!(pool.free_pages_count(), 8);
        assert_eq!(pool.allocated_pages_count(), 0);
        assert_eq!(pool.total_bytes(), 8 * PAGE_SIZE_BYTES);

        let seg1 = pool.allocate_segment().unwrap();
        assert_eq!(seg1.memory_type, MemoryType::OffHeapNetwork);
        assert_eq!(seg1.page_size, PAGE_SIZE_BYTES);
        assert_eq!(seg1.buffer.len(), PAGE_SIZE_BYTES);
        assert_eq!(pool.free_pages_count(), 7);
        assert_eq!(pool.allocated_pages_count(), 1);

        assert!(pool.release_segment(seg1).is_ok());
        assert_eq!(pool.free_pages_count(), 8);
        assert_eq!(pool.allocated_pages_count(), 0);
    }

    #[test]
    fn test_memory_segment_pool_exhaustion() {
        let mut pool = MemorySegmentPool::new(MemoryType::ManagedRocksDb, 2);
        let s1 = pool.allocate_segment().unwrap();
        let s2 = pool.allocate_segment().unwrap();
        assert!(pool.allocate_segment().is_err());

        assert_eq!(pool.utilization_ratio(), 1.0);
        assert!(pool.release_segment(s1).is_ok());
        assert_eq!(pool.free_pages_count(), 1);
        assert!(pool.release_segment(s2).is_ok());
        assert_eq!(pool.free_pages_count(), 2);
    }

    #[test]
    fn test_result_partition_produce_and_consume() {
        let mut rpm = ResultPartitionManager::new();
        rpm.register_partition("part-1", "job-1", 2, 64 * 1024)
            .unwrap();

        let data1 = vec![1, 2, 3, 4];
        let data2 = vec![5, 6, 7, 8];

        let buf_id1 = rpm
            .produce_subpartition_data("part-1", 0, data1.clone(), false)
            .unwrap();
        let buf_id2 = rpm
            .produce_subpartition_data("part-1", 0, data2.clone(), true)
            .unwrap();

        assert_eq!(buf_id1, 1);
        assert_eq!(buf_id2, 2);
        assert_eq!(rpm.total_buffered_bytes(), 8);

        let pulled1 = rpm.consume_subpartition_data("part-1", 0).unwrap().unwrap();
        assert_eq!(pulled1.payload, data1);
        assert!(!pulled1.is_end_of_partition);

        let pulled2 = rpm.consume_subpartition_data("part-1", 0).unwrap().unwrap();
        assert_eq!(pulled2.payload, data2);
        assert!(pulled2.is_end_of_partition);

        let pulled3 = rpm.consume_subpartition_data("part-1", 0).unwrap();
        assert!(pulled3.is_none());
    }

    #[test]
    fn test_result_partition_spill_logic() {
        let mut rpm = ResultPartitionManager::new();
        rpm.register_partition("part-spill", "job-1", 1, 100)
            .unwrap();

        let chunk = vec![0xAA; 60];
        rpm.produce_subpartition_data("part-spill", 0, chunk.clone(), false)
            .unwrap();
        rpm.produce_subpartition_data("part-spill", 0, chunk.clone(), false)
            .unwrap();

        // 120 bytes queued; spilling continues until the in-memory total fits the 50-byte limit.
        // One 60-byte buffer would still leave 60 > 50 in memory, so both buffers must spill.
        let spilled = rpm
            .spill_subpartition_if_needed("part-spill", 0, 50)
            .unwrap();
        assert_eq!(spilled, 120);
        assert_eq!(rpm.total_buffered_bytes(), 0);
    }

    #[test]
    fn test_memory_pressure_and_backpressure_evaluation() {
        let metrics = TaskManagerResourceMetrics {
            cpu_usage_pct: 45.0,
            heap_used_bytes: 700,
            heap_max_bytes: 1000,
            network_buffer_used_pages: 900,
            network_buffer_total_pages: 1000,
            gc_pause_millis_total: 120,
        };

        assert_eq!(
            metrics.evaluate_memory_pressure(500, 1000),
            MemoryPressureLevel::Normal
        );
        assert_eq!(
            metrics.evaluate_memory_pressure(800, 1000),
            MemoryPressureLevel::Moderate
        );
        assert_eq!(
            metrics.evaluate_memory_pressure(950, 1000),
            MemoryPressureLevel::Critical
        );

        assert_eq!(metrics.evaluate_backpressure(), BackpressureSignal::High);
    }

    #[test]
    fn test_subtask_lifecycle_and_interrupt() {
        let profile = TaskResourceProfile::standard();
        let mut ctx = SubtaskExecutionContext::new("subtask-1", "job-1", 0, profile);
        assert_eq!(ctx.execution_state, ExecutionState::Created);
        assert!(!ctx.is_interrupted());

        ctx.start().unwrap();
        assert_eq!(ctx.execution_state, ExecutionState::Running);

        ctx.cancel_subtask_with_interrupt().unwrap();
        assert_eq!(ctx.execution_state, ExecutionState::Canceled);
        assert!(ctx.is_interrupted());

        // Second cancel returns error
        assert!(ctx.cancel_subtask_with_interrupt().is_err());
    }

    #[test]
    fn test_subtask_checkpoint_trigger_and_ack() {
        let profile = TaskResourceProfile::standard();
        let mut ctx = SubtaskExecutionContext::new("subtask-cp", "job-1", 1, profile);
        ctx.start().unwrap();

        ctx.trigger_local_checkpoint(101).unwrap();
        assert_eq!(ctx.checkpoint_barrier_id, Some(101));

        // Wrong checkpoint ID fails
        assert!(ctx.acknowledge_checkpoint(999).is_err());

        // Proper ACK completes
        assert!(ctx.acknowledge_checkpoint(101).is_ok());
        assert_eq!(ctx.checkpoint_barrier_id, None);
        assert_eq!(ctx.acknowledged_checkpoints, vec![101]);
    }

    #[test]
    fn test_task_manager_integration_full_pipeline() {
        let mut tm = TaskManager::new("tm-cluster-node-01", 4, 2_000_000_000);
        let job_id = "job-stream-etl";

        // 1. Allocate slot
        tm.allocate_slot(0, job_id).unwrap();

        // 2. Deploy subtask into allocated slot
        let profile = TaskResourceProfile::standard();
        let subtask = SubtaskExecutionContext::new("etl-map-subtask-0", job_id, 0, profile);
        tm.deploy_subtask(subtask).unwrap();
        assert!(tm.slot(0).unwrap().is_active());

        // 3. Register shuffle partition and exchange data
        tm.partition_manager
            .register_partition("map-output", job_id, 2, 1024 * 1024)
            .unwrap();

        let record = b"timestamp=2026-11-08,event=click,user=42".to_vec();
        tm.produce_subpartition_data("map-output", 0, record.clone(), false)
            .unwrap();
        tm.produce_subpartition_data("map-output", 0, vec![], true)
            .unwrap();

        let received = tm
            .consume_subpartition_data("map-output", 0)
            .unwrap()
            .unwrap();
        assert_eq!(received.payload, record);

        let eop = tm
            .consume_subpartition_data("map-output", 0)
            .unwrap()
            .unwrap();
        assert!(eop.is_end_of_partition);

        // 4. Trigger and acknowledge checkpoint
        tm.trigger_local_checkpoint("etl-map-subtask-0", 42)
            .unwrap();
        tm.subtask_mut("etl-map-subtask-0")
            .unwrap()
            .acknowledge_checkpoint(42)
            .unwrap();

        // 5. Build heartbeat
        let hb = tm.build_heartbeat();
        assert_eq!(hb.active_slots, 1);
        assert_eq!(hb.free_slots, 3);

        // 6. Complete job and clean up
        let freed_count = tm.free_job_slots(job_id);
        assert_eq!(freed_count, 1);
        assert!(tm.slot(0).unwrap().is_free());
        assert_eq!(tm.partition_manager.partition_count(), 0);
        assert!(tm.subtask("etl-map-subtask-0").is_none());
    }
}
