//! Industrial columnar memory arena with binary buddy allocation, cooperative spill
//! arbitration, zero-copy bump sub-allocation, and RAII leak tracking.
//!
//! # Architecture Overview
//! - [`MemoryArena`]: Global coordinating allocator for stream query processing.
//! - [`BuddyAllocator`]: Binary power-of-two page allocator that eliminates external fragmentation
//!   through automatic recursive split and coalescing.
//! - [`CooperativeSpillArbiter`]: Dynamic memory eviction policy engine selecting victim consumers
//!   by priority and memory footprint when the global pool faces pressure.
//! - [`BumpByteArena`]: O(1) monotonic sub-allocator for contiguous string and byte payloads without
//!   global allocator overhead.
//! - [`LeakReport`]: Diagnostic operator audit detecting unfreed allocation handles and quota leaks.

use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap};

/// Handle representing an active memory allocation granted by the arena.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct AllocationHandle {
    /// Identifier of the consumer operator owning this allocation.
    pub consumer_id: u32,
    /// Starting physical/logical page index allocated in the underlying buddy pool.
    pub page_id: u64,
    /// Requested payload bytes tracked for quota accounting.
    pub bytes: usize,
}

impl AllocationHandle {
    /// Creates a new allocation handle.
    #[inline]
    #[allow(dead_code)]
    pub const fn new(consumer_id: u32, page_id: u64, bytes: usize) -> Self {
        Self {
            consumer_id,
            page_id,
            bytes,
        }
    }
}

/// Operational statistics tracked per registered consumer.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConsumerStats {
    /// Unique identifier for this consumer.
    pub consumer_id: u32,
    /// Current active memory in bytes allocated to this consumer.
    pub allocated_bytes: usize,
    /// Number of live allocation handles currently held.
    pub active_allocations: usize,
    /// Total number of spill operations recorded for this consumer.
    pub spill_count: usize,
    /// Cumulative volume of bytes spilled to disk or downstream storage.
    pub spilled_bytes: usize,
    /// Peak memory footprint observed for this consumer during query lifetime.
    pub peak_allocated_bytes: usize,
}

impl ConsumerStats {
    /// Initializes zeroed statistics for a new consumer.
    #[inline]
    pub fn new(consumer_id: u32) -> Self {
        Self {
            consumer_id,
            allocated_bytes: 0,
            active_allocations: 0,
            spill_count: 0,
            spilled_bytes: 0,
            peak_allocated_bytes: 0,
        }
    }
}

/// Internal bookkeeping entry linking a granted handle to its buddy block order.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct InternalAllocation {
    handle: AllocationHandle,
    order: usize,
    #[allow(dead_code)] // bookkeeping only; kept for diagnostics/serialization
    allocated_pages: usize,
}

/// Binary buddy allocator organizing memory into power-of-two page clusters ($2^k$ pages).
///
/// Eliminates external fragmentation by recursively splitting larger contiguous blocks upon
/// allocation and coalescing adjacent buddy blocks upon deallocation.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BuddyAllocator {
    /// Size of a single base page in bytes.
    page_size: usize,
    /// Total capacity managed in base pages.
    total_pages: usize,
    /// Maximum binary order supported ($2^{\text{max\_order}}$ pages).
    max_order: usize,
    /// Free lists indexed by power-of-two order.
    free_lists: BTreeMap<usize, Vec<u64>>,
    /// Active allocated blocks mapped to their power-of-two order.
    block_orders: HashMap<u64, usize>,
    /// Number of free pages currently available.
    free_pages: usize,
}

impl BuddyAllocator {
    /// Constructs a new `BuddyAllocator` over a contiguous span of `total_pages`.
    pub fn new(total_pages: usize, page_size: usize) -> Self {
        let page_size = if page_size == 0 { 4096 } else { page_size };
        let total_pages = total_pages.max(1);

        // Calculate max order fitting into total_pages
        let mut max_order = 0;
        while (1usize << (max_order + 1)) <= total_pages {
            max_order += 1;
        }

        let mut allocator = Self {
            page_size,
            total_pages,
            max_order,
            free_lists: BTreeMap::new(),
            block_orders: HashMap::new(),
            free_pages: 0,
        };

        // Populate free lists using greedy largest power-of-two alignment
        let mut offset = 0u64;
        let mut remaining = total_pages;
        while remaining > 0 {
            let mut order = 0;
            while (1usize << (order + 1)) <= remaining
                && (offset & ((1u64 << (order + 1)) - 1) == 0)
                && (order < max_order)
            {
                order += 1;
            }
            allocator.free_lists.entry(order).or_default().push(offset);
            let block_size = 1usize << order;
            offset += block_size as u64;
            remaining -= block_size;
            allocator.free_pages += block_size;
        }

        allocator
    }

    /// Computes the binary order required to accommodate `pages_needed`.
    #[inline]
    pub fn order_for_pages(&self, pages_needed: usize) -> usize {
        let pages_needed = pages_needed.max(1);
        let mut order = 0;
        while (1usize << order) < pages_needed {
            order += 1;
        }
        order
    }

    /// Allocates a contiguous block of at least `pages_needed` pages.
    ///
    /// Returns `Some((starting_page_id, allocated_order))` or `None` on OOM.
    pub fn allocate_pages(&mut self, pages_needed: usize) -> Option<(u64, usize)> {
        let target_order = self.order_for_pages(pages_needed);
        if target_order > self.max_order {
            return None;
        }

        // Search for the smallest available order >= target_order
        let mut found_order = None;
        for j in target_order..=self.max_order {
            if let Some(list) = self.free_lists.get_mut(&j) {
                if !list.is_empty() {
                    found_order = Some(j);
                    break;
                }
            }
        }

        let available_order = found_order?;
        let block = self.free_lists.get_mut(&available_order)?.pop()?;

        // Split larger blocks down to target_order
        for j in (target_order..available_order).rev() {
            let right_buddy = block + (1u64 << j);
            self.free_lists.entry(j).or_default().push(right_buddy);
        }

        let allocated_pages = 1usize << target_order;
        self.free_pages = self.free_pages.saturating_sub(allocated_pages);
        self.block_orders.insert(block, target_order);

        Some((block, target_order))
    }

    /// Frees a block previously allocated at `page_id` with `order`.
    ///
    /// Performs buddy coalescing up to `max_order`.
    pub fn free_pages(&mut self, page_id: u64, order: usize) -> bool {
        if self.block_orders.remove(&page_id) != Some(order) {
            return false;
        }

        let allocated_pages = 1usize << order;
        self.free_pages += allocated_pages;

        let mut curr = page_id;
        let mut curr_order = order;

        // Recursive buddy coalescing
        while curr_order < self.max_order {
            let buddy = curr ^ (1u64 << curr_order);
            let block_size = 1u64 << curr_order;

            // Ensure buddy falls within total pages
            if buddy + block_size > self.total_pages as u64 {
                break;
            }

            // Ensure merged block aligns to parent order
            let merged = curr.min(buddy);
            if merged & ((1u64 << (curr_order + 1)) - 1) != 0 {
                break;
            }

            // Try removing buddy from free list of curr_order
            let mut removed = false;
            if let Some(list) = self.free_lists.get_mut(&curr_order) {
                if let Some(pos) = list.iter().position(|&p| p == buddy) {
                    list.swap_remove(pos);
                    removed = true;
                }
            }

            if removed {
                curr = merged;
                curr_order += 1;
            } else {
                break;
            }
        }

        self.free_lists.entry(curr_order).or_default().push(curr);
        true
    }

    /// Total number of unallocated pages in the pool.
    #[inline]
    pub fn free_pages_count(&self) -> usize {
        self.free_pages
    }

    /// Total capacity of the buddy pool in pages.
    #[inline]
    pub fn total_pages(&self) -> usize {
        self.total_pages
    }

    /// Page size in bytes.
    #[inline]
    pub fn page_size(&self) -> usize {
        self.page_size
    }

    /// Returns the largest order currently present in free lists.
    pub fn largest_available_order(&self) -> Option<usize> {
        self.free_lists
            .iter()
            .rev()
            .find(|(_, list)| !list.is_empty())
            .map(|(&order, _)| order)
    }

    /// Computes the external fragmentation ratio bounded in `[0.0, 1.0]`.
    ///
    /// Formula: $1.0 - (\text{largest\_free\_block\_pages} / \text{total\_free\_pages})$.
    pub fn external_fragmentation(&self) -> f64 {
        if self.free_pages == 0 {
            return 0.0;
        }

        let largest_free_pages = match self.largest_available_order() {
            Some(order) => 1usize << order,
            None => 0,
        };

        if largest_free_pages >= self.free_pages {
            0.0
        } else {
            let ratio = 1.0 - (largest_free_pages as f64 / self.free_pages as f64);
            ratio.clamp(0.0, 1.0)
        }
    }
}

/// Priority tier assigned to an execution operator consumer.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub enum ConsumerPriority {
    /// Background, speculative, or cache operations.
    Low = 0,
    /// Standard scan, projection, or filter pipeline operations.
    Medium = 1,
    /// State-intensive operators such as hash joins or window aggregates.
    High = 2,
    /// Critical output sinks or un-spillable checkpoint handlers.
    Critical = 3,
}

/// Eviction recommendation indicating an operator chosen to shed memory.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SpillCandidate {
    /// ID of the victim consumer selected to spill.
    pub consumer_id: u32,
    /// Active memory currently allocated to the victim.
    pub reclaimable_bytes: usize,
    /// Numerical priority level of the victim (lower spills first).
    pub priority: u32,
}

/// Arbitration engine selecting victim consumers under global memory pressure.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CooperativeSpillArbiter {
    consumer_priorities: HashMap<u32, u32>,
    default_priority: u32,
}

impl CooperativeSpillArbiter {
    /// Creates an arbiter with default priority level `ConsumerPriority::Medium`.
    pub fn new() -> Self {
        Self {
            consumer_priorities: HashMap::new(),
            default_priority: ConsumerPriority::Medium as u32,
        }
    }

    /// Sets the operational priority tier for a specific consumer.
    pub fn set_priority(&mut self, consumer_id: u32, priority: u32) {
        self.consumer_priorities.insert(consumer_id, priority);
    }

    /// Retrieves the assigned priority tier for a consumer.
    pub fn get_priority(&self, consumer_id: u32) -> u32 {
        self.consumer_priorities
            .get(&consumer_id)
            .copied()
            .unwrap_or(self.default_priority)
    }

    /// Evaluates all active consumers and chooses victim candidates to satisfy `required_bytes`.
    ///
    /// Victims are prioritized:
    /// 1. Lowest priority first (e.g. `Low` before `High`).
    /// 2. Largest active footprint first (to minimize spill metadata overhead).
    ///
    /// The requesting consumer is excluded from self-victimization.
    pub fn select_spill_candidates(
        &self,
        required_bytes: usize,
        requester_id: u32,
        consumer_stats: &HashMap<u32, ConsumerStats>,
    ) -> Vec<SpillCandidate> {
        let mut candidates: Vec<SpillCandidate> = consumer_stats
            .iter()
            .filter(|(&cid, stats)| cid != requester_id && stats.allocated_bytes > 0)
            .map(|(&cid, stats)| SpillCandidate {
                consumer_id: cid,
                reclaimable_bytes: stats.allocated_bytes,
                priority: self.get_priority(cid),
            })
            .collect();

        // Sort: lowest priority first (ASC), then largest memory footprint first (DESC)
        candidates.sort_by(|a, b| {
            a.priority
                .cmp(&b.priority)
                .then_with(|| b.reclaimable_bytes.cmp(&a.reclaimable_bytes))
        });

        let mut selected = Vec::new();
        let mut accumulated = 0usize;

        for cand in candidates {
            accumulated += cand.reclaimable_bytes;
            selected.push(cand);
            if accumulated >= required_bytes {
                break;
            }
        }

        selected
    }
}

impl Default for CooperativeSpillArbiter {
    fn default() -> Self {
        Self::new()
    }
}

/// Contiguous bump-pointer sub-allocator for variable-length payloads and string columns.
///
/// Provides O(1) append allocation and instant O(1) bulk reset without individual heap frees.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BumpByteArena {
    buffer: Vec<u8>,
    offset: usize,
    capacity: usize,
    allocation_count: usize,
}

impl BumpByteArena {
    /// Allocates an internal backing byte buffer of `capacity` bytes.
    pub fn new(capacity: usize) -> Self {
        Self {
            buffer: vec![0u8; capacity],
            offset: 0,
            capacity,
            allocation_count: 0,
        }
    }

    /// Appends `data` into the arena, returning its relative byte offset.
    pub fn alloc_slice(&mut self, data: &[u8]) -> Option<usize> {
        let len = data.len();
        if self.offset + len > self.capacity {
            return None;
        }

        let start = self.offset;
        self.buffer[start..start + len].copy_from_slice(data);
        self.offset += len;
        self.allocation_count += 1;
        Some(start)
    }

    /// Appends a UTF-8 string slice into the arena, returning its byte offset.
    #[inline]
    pub fn alloc_str(&mut self, s: &str) -> Option<usize> {
        self.alloc_slice(s.as_bytes())
    }

    /// Reads back a borrowed byte slice from a recorded offset and length.
    pub fn read_slice(&self, offset: usize, len: usize) -> Option<&[u8]> {
        if offset + len > self.offset {
            None
        } else {
            Some(&self.buffer[offset..offset + len])
        }
    }

    /// Reads back a borrowed string slice from a recorded offset and length.
    pub fn read_str(&self, offset: usize, len: usize) -> Option<&str> {
        let bytes = self.read_slice(offset, len)?;
        std::str::from_utf8(bytes).ok()
    }

    /// Resets the bump pointer to 0, recycling the entire backing buffer in O(1).
    #[inline]
    pub fn reset(&mut self) {
        self.offset = 0;
        self.allocation_count = 0;
    }

    /// Total bytes currently allocated within this bump arena.
    #[inline]
    pub fn allocated_bytes(&self) -> usize {
        self.offset
    }

    /// Available headroom in bytes before buffer saturation.
    #[inline]
    pub fn remaining_bytes(&self) -> usize {
        self.capacity.saturating_sub(self.offset)
    }

    /// Capacity of the underlying backing buffer in bytes.
    #[inline]
    pub fn capacity(&self) -> usize {
        self.capacity
    }

    /// Number of individual slice allocations performed since last reset.
    #[inline]
    pub fn allocation_count(&self) -> usize {
        self.allocation_count
    }
}

/// Audit report detailing unfreed memory handles and per-consumer leak metrics.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LeakReport {
    /// Sum of all bytes retained across unfreed handles.
    pub total_leaked_bytes: usize,
    /// Total count of active handles not deallocated.
    pub leaked_allocations_count: usize,
    /// Mapping from consumer ID to their respective leaked byte count.
    pub leaks_by_consumer: HashMap<u32, usize>,
    /// Snapshot of the exact allocation handles that were leaked.
    pub unfreed_handles: Vec<AllocationHandle>,
}

impl LeakReport {
    /// Returns `true` if no leaks were detected.
    #[inline]
    pub fn is_clean(&self) -> bool {
        self.leaked_allocations_count == 0 && self.total_leaked_bytes == 0
    }
}

/// Central columnar memory arena coordinating page allocation, spill arbitration, and audits.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MemoryArena {
    capacity_bytes: usize,
    page_size: usize,
    total_pages: usize,
    buddy_allocator: BuddyAllocator,
    consumers: HashMap<u32, ConsumerStats>,
    active_allocations: HashMap<u64, InternalAllocation>,
    spill_arbiter: CooperativeSpillArbiter,
    bump_arena: BumpByteArena,
    spill_watermark_ratio: f64,
}

impl MemoryArena {
    /// Constructs a new `MemoryArena` with specified capacity and page granularity.
    pub fn new(capacity_bytes: usize, page_size: usize) -> Self {
        let page_size = if page_size == 0 { 4096 } else { page_size };
        let total_pages = (capacity_bytes / page_size).max(1);
        let actual_capacity = total_pages * page_size;

        Self {
            capacity_bytes: actual_capacity,
            page_size,
            total_pages,
            buddy_allocator: BuddyAllocator::new(total_pages, page_size),
            consumers: HashMap::new(),
            active_allocations: HashMap::new(),
            spill_arbiter: CooperativeSpillArbiter::new(),
            bump_arena: BumpByteArena::new(page_size * 4),
            spill_watermark_ratio: 0.80,
        }
    }

    /// Registers a consumer for quota tracking and spill arbitration.
    pub fn register_consumer(&mut self, consumer_id: u32) {
        self.consumers
            .entry(consumer_id)
            .or_insert_with(|| ConsumerStats::new(consumer_id));
    }

    /// Registers a consumer with an explicit priority tier.
    pub fn register_consumer_with_priority(&mut self, consumer_id: u32, priority: u32) {
        self.register_consumer(consumer_id);
        self.spill_arbiter.set_priority(consumer_id, priority);
    }

    /// Allocates memory for a registered consumer, splitting buddy blocks as necessary.
    pub fn allocate(&mut self, consumer_id: u32, bytes: usize) -> Option<AllocationHandle> {
        self.register_consumer(consumer_id);

        let pages_needed = bytes.div_ceil(self.page_size);
        let pages_needed = pages_needed.max(1);

        let (page_id, order) = self.buddy_allocator.allocate_pages(pages_needed)?;
        let handle = AllocationHandle {
            consumer_id,
            page_id,
            bytes,
        };

        self.active_allocations.insert(
            page_id,
            InternalAllocation {
                handle,
                order,
                allocated_pages: 1usize << order,
            },
        );

        if let Some(stats) = self.consumers.get_mut(&consumer_id) {
            stats.allocated_bytes += bytes;
            stats.active_allocations += 1;
            if stats.allocated_bytes > stats.peak_allocated_bytes {
                stats.peak_allocated_bytes = stats.allocated_bytes;
            }
        }

        Some(handle)
    }

    /// Deallocates memory identified by `handle`, triggering buddy block coalescing.
    pub fn free(&mut self, handle: &AllocationHandle) -> bool {
        let internal = match self.active_allocations.get(&handle.page_id) {
            Some(alloc) if alloc.handle.consumer_id == handle.consumer_id => alloc.clone(),
            _ => return false,
        };

        self.active_allocations.remove(&handle.page_id);
        let freed = self
            .buddy_allocator
            .free_pages(handle.page_id, internal.order);

        if freed {
            if let Some(stats) = self.consumers.get_mut(&handle.consumer_id) {
                stats.allocated_bytes = stats.allocated_bytes.saturating_sub(handle.bytes);
                stats.active_allocations = stats.active_allocations.saturating_sub(1);
            }
        }

        freed
    }

    /// Determines whether memory pressure warrants spilling for `consumer_id`.
    pub fn should_spill(&self, consumer_id: u32) -> bool {
        let global_used = self.total_used_bytes() as f64;
        let global_ratio = global_used / (self.capacity_bytes as f64);
        if global_ratio >= self.spill_watermark_ratio {
            return true;
        }

        if let Some(stats) = self.consumers.get(&consumer_id) {
            let consumer_ratio = stats.allocated_bytes as f64 / (self.capacity_bytes as f64);
            if consumer_ratio >= 0.50 {
                return true;
            }
        }

        false
    }

    /// Records that `consumer_id` has spilled `bytes` to backing storage.
    pub fn record_spill(&mut self, consumer_id: u32, bytes: usize) {
        self.register_consumer(consumer_id);
        if let Some(stats) = self.consumers.get_mut(&consumer_id) {
            stats.spill_count += 1;
            stats.spilled_bytes += bytes;
        }
    }

    /// Current external fragmentation ratio of the buddy allocator in `[0.0, 1.0]`.
    #[inline]
    pub fn fragmentation_ratio(&self) -> f64 {
        self.buddy_allocator.external_fragmentation()
    }

    /// Retrieves a copy of the current statistics for `consumer_id`.
    #[inline]
    pub fn consumer_stats(&self, consumer_id: u32) -> Option<ConsumerStats> {
        self.consumers.get(&consumer_id).cloned()
    }

    /// Total payload bytes currently held across all active allocations.
    pub fn total_used_bytes(&self) -> usize {
        self.active_allocations
            .values()
            .map(|a| a.handle.bytes)
            .sum()
    }

    /// Total free bytes available in the buddy allocator pool.
    #[inline]
    pub fn available_bytes(&self) -> usize {
        self.buddy_allocator.free_pages_count() * self.page_size
    }

    /// Configures the global watermark ratio trigger for spilling.
    pub fn set_spill_watermark_ratio(&mut self, ratio: f64) {
        self.spill_watermark_ratio = ratio.clamp(0.01, 1.0);
    }

    /// Evaluates cooperative spill victims when `requester_id` requires `required_bytes`.
    pub fn cooperative_spill_arbitrate(
        &mut self,
        requester_id: u32,
        required_bytes: usize,
    ) -> Vec<SpillCandidate> {
        self.spill_arbiter
            .select_spill_candidates(required_bytes, requester_id, &self.consumers)
    }

    /// Accesses the underlying bump sub-allocator mutably.
    #[inline]
    pub fn bump_arena_mut(&mut self) -> &mut BumpByteArena {
        &mut self.bump_arena
    }

    /// Accesses the underlying bump sub-allocator immutably.
    #[inline]
    pub fn bump_arena(&self) -> &BumpByteArena {
        &self.bump_arena
    }

    /// Audits all active handles, generating a comprehensive leak diagnostic report.
    pub fn audit_unfreed_handles(&self) -> LeakReport {
        let mut total_leaked_bytes = 0usize;
        let mut leaks_by_consumer = HashMap::new();
        let mut unfreed_handles = Vec::with_capacity(self.active_allocations.len());

        for alloc in self.active_allocations.values() {
            total_leaked_bytes += alloc.handle.bytes;
            *leaks_by_consumer
                .entry(alloc.handle.consumer_id)
                .or_insert(0usize) += alloc.handle.bytes;
            unfreed_handles.push(alloc.handle);
        }

        LeakReport {
            total_leaked_bytes,
            leaked_allocations_count: unfreed_handles.len(),
            leaks_by_consumer,
            unfreed_handles,
        }
    }

    /// Audits unfreed bytes for a single consumer.
    pub fn audit_consumer_leaks(&self, consumer_id: u32) -> Option<usize> {
        if !self.consumers.contains_key(&consumer_id) {
            None
        } else {
            let bytes = self
                .active_allocations
                .values()
                .filter(|a| a.handle.consumer_id == consumer_id)
                .map(|a| a.handle.bytes)
                .sum();
            Some(bytes)
        }
    }

    /// Configured page size in bytes.
    #[inline]
    pub fn page_size(&self) -> usize {
        self.page_size
    }

    /// Total configured arena capacity in bytes.
    #[inline]
    pub fn capacity_bytes(&self) -> usize {
        self.capacity_bytes
    }

    /// Total number of pages managed in the buddy pool.
    #[inline]
    pub fn total_pages(&self) -> usize {
        self.total_pages
    }
}

/// RAII reservation guard that automatically deallocates memory when dropped.
pub struct ArenaReservationGuard<'a> {
    arena: &'a mut MemoryArena,
    handle: Option<AllocationHandle>,
}

impl<'a> ArenaReservationGuard<'a> {
    /// Creates a new guard wrapping an active allocation handle.
    pub fn new(arena: &'a mut MemoryArena, handle: AllocationHandle) -> Self {
        Self {
            arena,
            handle: Some(handle),
        }
    }

    /// Returns a reference to the wrapped handle if still active.
    #[inline]
    pub fn handle(&self) -> Option<&AllocationHandle> {
        self.handle.as_ref()
    }

    /// Disarms the guard, transferring ownership of the handle to the caller without freeing.
    pub fn disarm(mut self) -> AllocationHandle {
        self.handle
            .take()
            .expect("reservation guard already freed or disarmed")
    }
}

impl<'a> Drop for ArenaReservationGuard<'a> {
    fn drop(&mut self) {
        if let Some(handle) = self.handle.take() {
            self.arena.free(&handle);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_arena_basic_allocation_and_free() {
        let mut arena = MemoryArena::new(64 * 1024, 4096);
        arena.register_consumer(1);

        let initial_available = arena.available_bytes();
        let handle = arena.allocate(1, 8000).expect("allocation should succeed");
        assert_eq!(handle.consumer_id, 1);
        assert_eq!(handle.bytes, 8000);
        assert_eq!(arena.total_used_bytes(), 8000);

        let stats = arena.consumer_stats(1).unwrap();
        assert_eq!(stats.allocated_bytes, 8000);
        assert_eq!(stats.active_allocations, 1);

        assert!(arena.free(&handle));
        assert_eq!(arena.total_used_bytes(), 0);
        assert_eq!(arena.available_bytes(), initial_available);

        let stats_after = arena.consumer_stats(1).unwrap();
        assert_eq!(stats_after.allocated_bytes, 0);
        assert_eq!(stats_after.active_allocations, 0);
    }

    #[test]
    fn test_consumer_registration_and_stats() {
        let mut arena = MemoryArena::new(32 * 1024, 4096);
        arena.register_consumer(10);
        arena.register_consumer(20);

        let h1 = arena.allocate(10, 4000).unwrap();
        let h2 = arena.allocate(20, 8000).unwrap();

        arena.record_spill(10, 16000);

        let s10 = arena.consumer_stats(10).unwrap();
        assert_eq!(s10.allocated_bytes, 4000);
        assert_eq!(s10.spill_count, 1);
        assert_eq!(s10.spilled_bytes, 16000);

        let s20 = arena.consumer_stats(20).unwrap();
        assert_eq!(s20.allocated_bytes, 8000);
        assert_eq!(s20.spill_count, 0);

        arena.free(&h1);
        arena.free(&h2);
    }

    #[test]
    fn test_buddy_allocator_power_of_two_split() {
        let mut buddy = BuddyAllocator::new(16, 4096);
        assert_eq!(buddy.free_pages_count(), 16);

        // Allocate 1 page (order 0)
        let (page_id, order) = buddy.allocate_pages(1).expect("split allocate");
        assert_eq!(order, 0);
        assert_eq!(page_id, 0);
        assert_eq!(buddy.free_pages_count(), 15);

        // Allocate 2 pages (order 1)
        let (page_id2, order2) = buddy.allocate_pages(2).expect("split allocate order 1");
        assert_eq!(order2, 1);
        assert_eq!(page_id2, 2);
        assert_eq!(buddy.free_pages_count(), 13);

        buddy.free_pages(page_id, order);
        buddy.free_pages(page_id2, order2);
        assert_eq!(buddy.free_pages_count(), 16);
    }

    #[test]
    fn test_buddy_allocator_coalescing() {
        let mut buddy = BuddyAllocator::new(8, 4096);
        let (p1, o1) = buddy.allocate_pages(1).unwrap();
        let (p2, o2) = buddy.allocate_pages(1).unwrap();
        assert_eq!(p1, 0);
        assert_eq!(p2, 1);
        assert_eq!(buddy.free_pages_count(), 6);

        assert!(buddy.free_pages(p1, o1));
        assert!(buddy.free_pages(p2, o2));
        assert_eq!(buddy.free_pages_count(), 8);

        // Should coalesce back into a single block of 8 pages (order 3)
        assert_eq!(buddy.largest_available_order(), Some(3));
        assert_eq!(buddy.external_fragmentation(), 0.0);
    }

    #[test]
    fn test_buddy_allocator_out_of_memory() {
        let mut buddy = BuddyAllocator::new(4, 4096);
        let (p, o) = buddy.allocate_pages(4).expect("should allocate all");
        assert_eq!(buddy.free_pages_count(), 0);

        assert!(buddy.allocate_pages(1).is_none());

        buddy.free_pages(p, o);
        assert_eq!(buddy.free_pages_count(), 4);
    }

    #[test]
    fn test_buddy_allocator_non_power_of_two_pages() {
        // 10 pages decomposes into blocks of 8 and 2 pages
        let mut buddy = BuddyAllocator::new(10, 4096);
        assert_eq!(buddy.total_pages(), 10);
        assert_eq!(buddy.free_pages_count(), 10);

        let (p1, o1) = buddy.allocate_pages(8).unwrap();
        assert_eq!(o1, 3);
        assert_eq!(p1, 0);

        let (p2, o2) = buddy.allocate_pages(2).unwrap();
        assert_eq!(o2, 1);
        assert_eq!(p2, 8);

        assert!(buddy.allocate_pages(1).is_none());

        buddy.free_pages(p1, o1);
        buddy.free_pages(p2, o2);
        assert_eq!(buddy.free_pages_count(), 10);
    }

    #[test]
    fn test_cooperative_spill_priority_arbitration() {
        let mut arbiter = CooperativeSpillArbiter::new();
        arbiter.set_priority(1, ConsumerPriority::Low as u32);
        arbiter.set_priority(2, ConsumerPriority::High as u32);

        let mut stats = HashMap::new();
        let mut s1 = ConsumerStats::new(1);
        s1.allocated_bytes = 10_000;
        stats.insert(1, s1);

        let mut s2 = ConsumerStats::new(2);
        s2.allocated_bytes = 50_000;
        stats.insert(2, s2);

        // Requester is 3, requires 5000 bytes
        let victims = arbiter.select_spill_candidates(5000, 3, &stats);
        assert_eq!(victims.len(), 1);
        assert_eq!(victims[0].consumer_id, 1); // Low priority chosen first
    }

    #[test]
    fn test_cooperative_spill_same_priority_largest_first() {
        let arbiter = CooperativeSpillArbiter::new();
        let mut stats = HashMap::new();

        let mut s1 = ConsumerStats::new(1);
        s1.allocated_bytes = 10_000;
        stats.insert(1, s1);

        let mut s2 = ConsumerStats::new(2);
        s2.allocated_bytes = 40_000;
        stats.insert(2, s2);

        let victims = arbiter.select_spill_candidates(15_000, 3, &stats);
        assert_eq!(victims.len(), 1);
        assert_eq!(victims[0].consumer_id, 2); // Consumer 2 has higher footprint
    }

    #[test]
    fn test_cooperative_spill_skip_requester() {
        let arbiter = CooperativeSpillArbiter::new();
        let mut stats = HashMap::new();

        let mut s1 = ConsumerStats::new(1);
        s1.allocated_bytes = 100_000;
        stats.insert(1, s1);

        let victims = arbiter.select_spill_candidates(10_000, 1, &stats);
        assert!(victims.is_empty(), "requester cannot spill itself");
    }

    #[test]
    fn test_bump_byte_arena_alloc_and_read() {
        let mut bump = BumpByteArena::new(1024);
        let off1 = bump.alloc_str("alpha").expect("alloc alpha");
        let off2 = bump.alloc_str("beta").expect("alloc beta");

        assert_eq!(bump.read_str(off1, 5), Some("alpha"));
        assert_eq!(bump.read_str(off2, 4), Some("beta"));
        assert_eq!(bump.allocated_bytes(), 9);
        assert_eq!(bump.allocation_count(), 2);
    }

    #[test]
    fn test_bump_byte_arena_reset_and_reuse() {
        let mut bump = BumpByteArena::new(64);
        let off = bump.alloc_slice(b"temporary").unwrap();
        assert_eq!(bump.read_slice(off, 9), Some(&b"temporary"[..]));

        bump.reset();
        assert_eq!(bump.allocated_bytes(), 0);
        assert_eq!(bump.remaining_bytes(), 64);

        let off2 = bump.alloc_slice(b"reused").unwrap();
        assert_eq!(off2, 0);
        assert_eq!(bump.read_slice(off2, 6), Some(&b"reused"[..]));
    }

    #[test]
    fn test_bump_byte_arena_capacity_overflow() {
        let mut bump = BumpByteArena::new(10);
        assert!(bump.alloc_slice(b"12345678").is_some());
        assert!(bump.alloc_slice(b"123").is_none());
    }

    #[test]
    fn test_leak_audit_clean() {
        let mut arena = MemoryArena::new(32 * 1024, 4096);
        let h = arena.allocate(1, 4000).unwrap();
        arena.free(&h);

        let report = arena.audit_unfreed_handles();
        assert!(report.is_clean());
        assert_eq!(report.total_leaked_bytes, 0);
        assert_eq!(report.leaked_allocations_count, 0);
    }

    #[test]
    fn test_leak_audit_detects_unfreed_handles() {
        let mut arena = MemoryArena::new(64 * 1024, 4096);
        let h1 = arena.allocate(1, 2000).unwrap();
        let _h2 = arena.allocate(1, 3000).unwrap();
        let _h3 = arena.allocate(2, 5000).unwrap();

        arena.free(&h1);

        let report = arena.audit_unfreed_handles();
        assert!(!report.is_clean());
        assert_eq!(report.leaked_allocations_count, 2);
        assert_eq!(report.total_leaked_bytes, 8000);
        assert_eq!(report.leaks_by_consumer.get(&1), Some(&3000));
        assert_eq!(report.leaks_by_consumer.get(&2), Some(&5000));

        assert_eq!(arena.audit_consumer_leaks(1), Some(3000));
        assert_eq!(arena.audit_consumer_leaks(2), Some(5000));
        assert_eq!(arena.audit_consumer_leaks(99), None);
    }
}
