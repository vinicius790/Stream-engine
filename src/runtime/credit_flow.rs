//! Credit-based flow control and network buffer pool management.
//!
//! This module implements a high-throughput, low-latency credit-based flow control
//! mechanism modeled after Apache Flink's network stack. In distributed stream
//! processing engines, credit-based flow control guarantees:
//!
//! 1. **Bounded Memory Footprint**: Upstream operators can only transmit data
//!    buffers when downstream consumers have advertised credits.
//! 2. **Fine-Grained Backpressure**: Rather than relying solely on TCP window
//!    throttling (which blocks entire multiplexed sockets), credit flow isolates
//!    congestion to specific channels.
//! 3. **Priority Barrier Overtaking**: Checkpoint barriers, watermarks, and control
//!    signals bypass the regular data backlog so state snapshots complete promptly
//!    even under heavy data backpressure.
//! 4. **Tiered Buffer Allocation**: Combines dedicated per-channel exclusive buffers
//!    (guaranteeing progress) with a global pool of shared floating buffers (handling
//!    transient data skews).

use crate::error::StreamError;
use std::collections::VecDeque;

/// Real-time metrics and accounting for a credit-managed channel.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct CreditStats {
    /// Number of credits currently available for transmission.
    pub available_credits: usize,
    /// Pending items waiting in transmission queues (priority + normal).
    pub backlog: usize,
    /// Cumulative count of successfully dispatched buffers.
    pub sent_buffers: u64,
    /// Cumulative count of transmission attempts blocked by credit exhaustion.
    pub backpressure_hits: u64,
}

/// A bidirectional credit-based transmission channel supporting priority overtaking.
///
/// Each channel manages:
/// - A dedicated priority queue for control signals (barriers, watermarks).
/// - A normal FIFO queue for application payload records/buffers.
/// - Credit counters that dictate when sends are permitted without buffer overflow.
#[derive(Debug, Clone)]
pub struct CreditChannel<T> {
    exclusive_credits: usize,
    floating_credits: usize,
    available_credits: usize,
    priority_queue: VecDeque<T>,
    normal_queue: VecDeque<T>,
    sent_buffers: u64,
    backpressure_hits: u64,
}

impl<T> CreditChannel<T> {
    /// Creates a new credit channel with the specified exclusive and floating credits.
    ///
    /// The initial `available_credits` is the sum of `exclusive_credits` and `floating_credits`.
    pub fn new(exclusive_credits: usize, floating_credits: usize) -> Self {
        let initial_credits = exclusive_credits.saturating_add(floating_credits);
        Self {
            exclusive_credits,
            floating_credits,
            available_credits: initial_credits,
            priority_queue: VecDeque::new(),
            normal_queue: VecDeque::new(),
            sent_buffers: 0,
            backpressure_hits: 0,
        }
    }

    /// Announces newly available credits advertised by the downstream receiver.
    #[inline]
    pub fn announce_credit(&mut self, add: usize) {
        self.available_credits = self.available_credits.saturating_add(add);
    }

    /// Enqueues a standard producer payload item to the back of the normal queue.
    #[inline]
    pub fn enqueue_producer(&mut self, item: T) {
        self.normal_queue.push_back(item);
    }

    /// Enqueues a high-priority barrier (e.g. checkpoint barrier or watermark).
    ///
    /// Priority barriers bypass the normal queue head and are dispatched before
    /// any regular backlog items, guaranteeing deterministic snapshot propagation.
    #[inline]
    pub fn enqueue_priority_barrier(&mut self, item: T) {
        self.priority_queue.push_back(item);
    }

    /// Attempts to poll and send a single item from the channel.
    ///
    /// Priority barriers are dispatched first. If items are present but no credits
    /// are available, `backpressure_hits` is incremented and `None` is returned.
    pub fn poll_send(&mut self) -> Option<T> {
        let total_backlog = self.backlog();
        if total_backlog == 0 {
            return None;
        }

        if self.available_credits == 0 {
            self.backpressure_hits = self.backpressure_hits.saturating_add(1);
            return None;
        }

        self.available_credits -= 1;
        self.sent_buffers = self.sent_buffers.saturating_add(1);

        if let Some(priority_item) = self.priority_queue.pop_front() {
            Some(priority_item)
        } else {
            self.normal_queue.pop_front()
        }
    }

    /// Attempts to poll and send up to `max_batch` items from the channel.
    ///
    /// Consumes one credit per dispatched item. If remaining backlog cannot be
    /// fully sent due to zero available credits, `backpressure_hits` is incremented.
    pub fn poll_send_batch(&mut self, max_batch: usize) -> Vec<T> {
        if max_batch == 0 {
            return Vec::new();
        }

        let total_backlog = self.backlog();
        if total_backlog == 0 {
            return Vec::new();
        }

        if self.available_credits == 0 {
            self.backpressure_hits = self.backpressure_hits.saturating_add(1);
            return Vec::new();
        }

        let to_send = max_batch.min(self.available_credits).min(total_backlog);
        let mut batch = Vec::with_capacity(to_send);

        for _ in 0..to_send {
            if let Some(priority_item) = self.priority_queue.pop_front() {
                batch.push(priority_item);
            } else if let Some(normal_item) = self.normal_queue.pop_front() {
                batch.push(normal_item);
            } else {
                break;
            }
        }

        let sent = batch.len();
        self.available_credits = self.available_credits.saturating_sub(sent);
        self.sent_buffers = self.sent_buffers.saturating_add(sent as u64);

        if self.available_credits == 0 && self.backlog() > 0 && sent < max_batch {
            self.backpressure_hits = self.backpressure_hits.saturating_add(1);
        }

        batch
    }

    /// Recycles a returned buffer, restoring one available transmission credit.
    #[inline]
    pub fn recycle_buffer(&mut self) {
        self.available_credits = self.available_credits.saturating_add(1);
    }

    /// Returns a snapshot of channel statistics.
    pub fn stats(&self) -> CreditStats {
        CreditStats {
            available_credits: self.available_credits,
            backlog: self.backlog(),
            sent_buffers: self.sent_buffers,
            backpressure_hits: self.backpressure_hits,
        }
    }

    /// Total pending backlog across priority and normal queues.
    #[inline]
    pub fn backlog(&self) -> usize {
        self.priority_queue
            .len()
            .saturating_add(self.normal_queue.len())
    }

    /// Number of high-priority barriers awaiting dispatch.
    #[inline]
    pub fn priority_backlog(&self) -> usize {
        self.priority_queue.len()
    }

    /// Number of regular payload records awaiting dispatch.
    #[inline]
    pub fn normal_backlog(&self) -> usize {
        self.normal_queue.len()
    }

    /// Number of credits currently available for transmission.
    #[inline]
    pub fn available_credits(&self) -> usize {
        self.available_credits
    }

    /// Dedicated exclusive credits configured for this channel.
    #[inline]
    pub fn exclusive_credits(&self) -> usize {
        self.exclusive_credits
    }

    /// Floating credits allocated to this channel.
    #[inline]
    pub fn floating_credits(&self) -> usize {
        self.floating_credits
    }

    /// Returns true if the channel has pending records but zero credits.
    #[inline]
    pub fn is_backpressured(&self) -> bool {
        self.available_credits == 0 && self.backlog() > 0
    }
}

/// Buffer allocation tracking for a registered channel.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ChannelAllocation {
    /// Unique identifier for the channel.
    pub channel_id: usize,
    /// Number of exclusive buffers reserved for this channel.
    pub exclusive_buffers: usize,
    /// Number of shared floating buffers currently allocated to this channel.
    pub floating_buffers: usize,
}

/// Global network buffer pool managing dedicated exclusive and shared floating buffers.
///
/// Total pool memory is split between:
/// - **Exclusive buffers**: Statically partitioned among registered channels
///   (`channels.len() * exclusive_per_channel`).
/// - **Floating buffers**: Shared dynamic pool allocated on-demand to heavily loaded
///   channels to absorb bursty traffic without unbounded memory growth.
#[derive(Debug, Clone)]
pub struct NetworkBufferPool {
    total_buffers: usize,
    exclusive_per_channel: usize,
    channels: Vec<ChannelAllocation>,
    total_allocated_floating: usize,
}

impl NetworkBufferPool {
    /// Creates a new network buffer pool with global buffer capacity and per-channel quota.
    pub fn new(total_buffers: usize, exclusive_per_channel: usize) -> Self {
        Self {
            total_buffers,
            exclusive_per_channel,
            channels: Vec::new(),
            total_allocated_floating: 0,
        }
    }

    /// Registers a new communication channel, reserving its exclusive buffers.
    ///
    /// Returns the unique channel ID on success, or `StreamError::Backpressure`
    /// if the pool cannot satisfy the required exclusive allocation.
    pub fn register_channel(&mut self) -> Result<usize, StreamError> {
        let channel_id = self.channels.len();
        let new_total_exclusive = (channel_id + 1).saturating_mul(self.exclusive_per_channel);

        if new_total_exclusive > self.total_buffers {
            return Err(StreamError::Backpressure(format!(
                "Cannot register channel {}: required exclusive buffers ({}) exceed total buffer pool capacity ({})",
                channel_id, new_total_exclusive, self.total_buffers
            )));
        }

        if new_total_exclusive.saturating_add(self.total_allocated_floating) > self.total_buffers {
            return Err(StreamError::Backpressure(format!(
                "Cannot register channel {}: required exclusive buffers ({}) plus active floating buffers ({}) exceed total capacity ({})",
                channel_id, new_total_exclusive, self.total_allocated_floating, self.total_buffers
            )));
        }

        self.channels.push(ChannelAllocation {
            channel_id,
            exclusive_buffers: self.exclusive_per_channel,
            floating_buffers: 0,
        });

        Ok(channel_id)
    }

    /// Requests floating buffers from the shared pool for a specific channel.
    ///
    /// Grants up to `requested` buffers depending on current floating availability.
    /// Returns the number of buffers actually granted.
    pub fn request_floating(&mut self, channel: usize, requested: usize) -> usize {
        if channel >= self.channels.len() || requested == 0 {
            return 0;
        }

        let available = self.available_floating();
        let grant = requested.min(available);

        if grant > 0 {
            self.channels[channel].floating_buffers = self.channels[channel]
                .floating_buffers
                .saturating_add(grant);
            self.total_allocated_floating = self.total_allocated_floating.saturating_add(grant);
        }

        grant
    }

    /// Releases previously granted floating buffers back to the shared pool.
    pub fn release_floating(&mut self, channel: usize, count: usize) {
        if channel >= self.channels.len() || count == 0 {
            return;
        }

        let current_allocated = self.channels[channel].floating_buffers;
        let actual_release = count.min(current_allocated);

        if actual_release > 0 {
            self.channels[channel].floating_buffers -= actual_release;
            self.total_allocated_floating =
                self.total_allocated_floating.saturating_sub(actual_release);
        }
    }

    /// Calculates currently unallocated floating buffers available in the shared pool.
    pub fn available_floating(&self) -> usize {
        let total_exclusive = self
            .channels
            .len()
            .saturating_mul(self.exclusive_per_channel);
        let max_floating = self.total_buffers.saturating_sub(total_exclusive);
        max_floating.saturating_sub(self.total_allocated_floating)
    }

    /// Total buffers configured for the global network pool.
    #[inline]
    pub fn total_buffers(&self) -> usize {
        self.total_buffers
    }

    /// Dedicated exclusive buffer quota per channel.
    #[inline]
    pub fn exclusive_per_channel(&self) -> usize {
        self.exclusive_per_channel
    }

    /// Number of channels currently registered with the pool.
    #[inline]
    pub fn channel_count(&self) -> usize {
        self.channels.len()
    }

    /// Total exclusive buffers reserved across all registered channels.
    #[inline]
    pub fn total_exclusive_reserved(&self) -> usize {
        self.channels
            .len()
            .saturating_mul(self.exclusive_per_channel)
    }

    /// Total floating buffers currently allocated across all channels.
    #[inline]
    pub fn total_allocated_floating(&self) -> usize {
        self.total_allocated_floating
    }

    /// Allocation details for a specific registered channel.
    pub fn channel_allocation(&self, channel: usize) -> Option<ChannelAllocation> {
        self.channels.get(channel).copied()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_credit_channel_initialization_and_stats() {
        let channel = CreditChannel::<String>::new(2, 8);
        let stats = channel.stats();

        assert_eq!(stats.available_credits, 10);
        assert_eq!(stats.backlog, 0);
        assert_eq!(stats.sent_buffers, 0);
        assert_eq!(stats.backpressure_hits, 0);
        assert_eq!(channel.exclusive_credits(), 2);
        assert_eq!(channel.floating_credits(), 8);
        assert!(!channel.is_backpressured());
    }

    #[test]
    fn test_producer_enqueue_and_poll_with_credits() {
        let mut channel = CreditChannel::<&str>::new(2, 0);
        channel.enqueue_producer("record-1");
        channel.enqueue_producer("record-2");
        channel.enqueue_producer("record-3");

        assert_eq!(channel.backlog(), 3);
        assert_eq!(channel.available_credits(), 2);

        assert_eq!(channel.poll_send(), Some("record-1"));
        assert_eq!(channel.available_credits(), 1);
        assert_eq!(channel.backlog(), 2);

        assert_eq!(channel.poll_send(), Some("record-2"));
        assert_eq!(channel.available_credits(), 0);
        assert_eq!(channel.backlog(), 1);
        assert!(channel.is_backpressured());

        assert_eq!(channel.poll_send(), None);
        let stats = channel.stats();
        assert_eq!(stats.sent_buffers, 2);
        assert_eq!(stats.backpressure_hits, 1);
    }

    #[test]
    fn test_backpressure_when_credits_exhausted() {
        let mut channel = CreditChannel::<i32>::new(1, 0);
        channel.enqueue_producer(100);

        assert_eq!(channel.poll_send(), Some(100));
        assert_eq!(channel.available_credits(), 0);

        channel.enqueue_producer(200);
        channel.enqueue_producer(300);

        assert_eq!(channel.poll_send(), None);
        assert_eq!(channel.poll_send(), None);
        assert_eq!(channel.stats().backpressure_hits, 2);

        channel.announce_credit(1);
        assert_eq!(channel.available_credits(), 1);
        assert_eq!(channel.poll_send(), Some(200));
        assert_eq!(channel.available_credits(), 0);
        assert_eq!(channel.stats().backpressure_hits, 2);
    }

    #[test]
    fn test_credit_announcement_and_buffer_recycling() {
        let mut channel = CreditChannel::<u32>::new(0, 0);
        assert_eq!(channel.available_credits(), 0);

        channel.announce_credit(4);
        assert_eq!(channel.available_credits(), 4);

        channel.recycle_buffer();
        assert_eq!(channel.available_credits(), 5);

        channel.enqueue_producer(42);
        assert_eq!(channel.poll_send(), Some(42));
        assert_eq!(channel.available_credits(), 4);

        channel.recycle_buffer();
        channel.recycle_buffer();
        assert_eq!(channel.available_credits(), 6);
    }

    #[test]
    fn test_priority_barrier_overtaking_normal_backlog() {
        let mut channel = CreditChannel::<&str>::new(10, 0);

        channel.enqueue_producer("data-1");
        channel.enqueue_producer("data-2");
        channel.enqueue_producer("data-3");

        channel.enqueue_priority_barrier("BARRIER-CHECKPOINT-1");

        channel.enqueue_producer("data-4");
        channel.enqueue_priority_barrier("BARRIER-CHECKPOINT-2");

        assert_eq!(channel.priority_backlog(), 2);
        assert_eq!(channel.normal_backlog(), 4);
        assert_eq!(channel.backlog(), 6);

        assert_eq!(channel.poll_send(), Some("BARRIER-CHECKPOINT-1"));
        assert_eq!(channel.poll_send(), Some("BARRIER-CHECKPOINT-2"));

        assert_eq!(channel.poll_send(), Some("data-1"));
        assert_eq!(channel.poll_send(), Some("data-2"));
        assert_eq!(channel.poll_send(), Some("data-3"));
        assert_eq!(channel.poll_send(), Some("data-4"));
        assert_eq!(channel.poll_send(), None);

        let stats = channel.stats();
        assert_eq!(stats.sent_buffers, 6);
        assert_eq!(stats.backpressure_hits, 0);
    }

    #[test]
    fn test_poll_send_batch_credit_accounting() {
        let mut channel = CreditChannel::<usize>::new(10, 0);
        for i in 0..8 {
            channel.enqueue_producer(i);
        }

        let batch1 = channel.poll_send_batch(5);
        assert_eq!(batch1, vec![0, 1, 2, 3, 4]);
        assert_eq!(channel.available_credits(), 5);
        assert_eq!(channel.backlog(), 3);
        assert_eq!(channel.stats().sent_buffers, 5);

        let batch2 = channel.poll_send_batch(5);
        assert_eq!(batch2, vec![5, 6, 7]);
        assert_eq!(channel.available_credits(), 2);
        assert_eq!(channel.backlog(), 0);
        assert_eq!(channel.stats().sent_buffers, 8);

        let batch3 = channel.poll_send_batch(5);
        assert!(batch3.is_empty());
    }

    #[test]
    fn test_poll_send_batch_partial_and_backpressure() {
        let mut channel = CreditChannel::<usize>::new(2, 0);
        for i in 0..5 {
            channel.enqueue_producer(i);
        }

        let batch = channel.poll_send_batch(4);
        assert_eq!(batch, vec![0, 1]);
        assert_eq!(channel.available_credits(), 0);
        assert_eq!(channel.backlog(), 3);

        let stats = channel.stats();
        assert_eq!(stats.sent_buffers, 2);
        assert_eq!(stats.backpressure_hits, 1);
    }

    #[test]
    fn test_network_buffer_pool_registration_and_limit() {
        let mut pool = NetworkBufferPool::new(10, 4);

        let ch0 = pool.register_channel().expect("register ch0");
        assert_eq!(ch0, 0);
        assert_eq!(pool.available_floating(), 6);

        let ch1 = pool.register_channel().expect("register ch1");
        assert_eq!(ch1, 1);
        assert_eq!(pool.available_floating(), 2);

        let ch2_res = pool.register_channel();
        assert!(ch2_res.is_err());
        assert_eq!(pool.channel_count(), 2);
    }

    #[test]
    fn test_network_buffer_pool_floating_allocation_and_release() {
        let mut pool = NetworkBufferPool::new(100, 10);
        let ch0 = pool.register_channel().expect("register ch0");
        let ch1 = pool.register_channel().expect("register ch1");

        assert_eq!(pool.available_floating(), 80);

        let granted0 = pool.request_floating(ch0, 50);
        assert_eq!(granted0, 50);
        assert_eq!(pool.available_floating(), 30);

        let granted1 = pool.request_floating(ch1, 50);
        assert_eq!(granted1, 30);
        assert_eq!(pool.available_floating(), 0);

        pool.release_floating(ch0, 20);
        assert_eq!(pool.available_floating(), 20);

        let granted1_more = pool.request_floating(ch1, 20);
        assert_eq!(granted1_more, 20);
        assert_eq!(pool.available_floating(), 0);

        pool.release_floating(ch0, 100);
        assert_eq!(pool.channel_allocation(ch0).unwrap().floating_buffers, 0);
        assert_eq!(pool.available_floating(), 30);
    }

    #[test]
    fn test_network_buffer_pool_multi_channel_contention() {
        let mut pool = NetworkBufferPool::new(30, 5);
        let ch0 = pool.register_channel().unwrap();
        let ch1 = pool.register_channel().unwrap();
        let ch2 = pool.register_channel().unwrap();

        assert_eq!(pool.available_floating(), 15);

        assert_eq!(pool.request_floating(ch0, 10), 10);
        assert_eq!(pool.available_floating(), 5);

        assert_eq!(pool.request_floating(ch1, 10), 5);
        assert_eq!(pool.available_floating(), 0);

        assert_eq!(pool.request_floating(ch2, 10), 0);

        pool.release_floating(ch0, 5);
        assert_eq!(pool.available_floating(), 5);

        assert_eq!(pool.request_floating(ch2, 5), 5);
        assert_eq!(pool.available_floating(), 0);
        assert_eq!(pool.total_allocated_floating(), 15);
    }
}
