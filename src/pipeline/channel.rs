//! Bounded channel wrapper with atomic metrics and backpressure tracking (Master Plan Part XIV).

use crate::error::StreamEngineError;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::{sync_channel, Receiver, RecvTimeoutError, SyncSender, TrySendError};
use std::sync::Arc;
use std::time::Duration;

/// Atomic metrics for bounded channel activity and backpressure.
#[derive(Debug, Default)]
pub struct ChannelMetrics {
    sent_count: AtomicU64,
    received_count: AtomicU64,
    backpressure_events: AtomicU64,
}

impl ChannelMetrics {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn sent_count(&self) -> u64 {
        self.sent_count.load(Ordering::Relaxed)
    }

    pub fn received_count(&self) -> u64 {
        self.received_count.load(Ordering::Relaxed)
    }

    pub fn backpressure_events(&self) -> u64 {
        self.backpressure_events.load(Ordering::Relaxed)
    }
}

/// Bounded channel wrapper combining sender, receiver, and metrics.
#[allow(dead_code)] // marker/wrapper type: handles are returned by `new`, fields kept for layout
pub struct BoundedChannel<T> {
    sender: BoundedSender<T>,
    receiver: BoundedReceiver<T>,
}

impl<T> BoundedChannel<T> {
    /// Create a new bounded channel with the given capacity.
    #[allow(clippy::new_ret_no_self)] // intentionally returns the (sender, receiver) pair
    pub fn new(bound: usize) -> (BoundedSender<T>, BoundedReceiver<T>) {
        let (tx, rx) = sync_channel(bound);
        let metrics = Arc::new(ChannelMetrics::new());
        let sender = BoundedSender {
            tx,
            metrics: metrics.clone(),
        };
        let receiver = BoundedReceiver { rx, metrics };
        (sender, receiver)
    }
}

/// Sender handle for BoundedChannel.
#[derive(Clone)]
pub struct BoundedSender<T> {
    tx: SyncSender<T>,
    metrics: Arc<ChannelMetrics>,
}

impl<T> BoundedSender<T> {
    /// Send an element, recording backpressure if the channel is full before blocking.
    pub fn send(&self, t: T) -> Result<(), StreamEngineError> {
        match self.tx.try_send(t) {
            Ok(()) => {
                self.metrics.sent_count.fetch_add(1, Ordering::Relaxed);
                Ok(())
            }
            Err(TrySendError::Full(val)) => {
                self.metrics
                    .backpressure_events
                    .fetch_add(1, Ordering::Relaxed);
                self.tx
                    .send(val)
                    .map_err(|_| StreamEngineError::Pipeline("Channel closed".to_string()))?;
                self.metrics.sent_count.fetch_add(1, Ordering::Relaxed);
                Ok(())
            }
            Err(TrySendError::Disconnected(_)) => {
                Err(StreamEngineError::Pipeline("Channel closed".to_string()))
            }
        }
    }

    /// Try send without blocking. Records backpressure if full.
    pub fn try_send(&self, t: T) -> Result<(), TrySendError<T>> {
        match self.tx.try_send(t) {
            Ok(()) => {
                self.metrics.sent_count.fetch_add(1, Ordering::Relaxed);
                Ok(())
            }
            Err(e) => {
                if let TrySendError::Full(_) = &e {
                    self.metrics
                        .backpressure_events
                        .fetch_add(1, Ordering::Relaxed);
                }
                Err(e)
            }
        }
    }

    /// Access channel metrics.
    pub fn metrics(&self) -> &Arc<ChannelMetrics> {
        &self.metrics
    }
}

/// Receiver handle for BoundedChannel.
pub struct BoundedReceiver<T> {
    rx: Receiver<T>,
    metrics: Arc<ChannelMetrics>,
}

impl<T> BoundedReceiver<T> {
    /// Receive an element, incrementing received count.
    pub fn recv(&self) -> Result<T, StreamEngineError> {
        let val = self
            .rx
            .recv()
            .map_err(|_| StreamEngineError::Pipeline("Channel closed".to_string()))?;
        self.metrics.received_count.fetch_add(1, Ordering::Relaxed);
        Ok(val)
    }

    /// Receive with timeout.
    pub fn recv_timeout(&self, timeout: Duration) -> Result<T, RecvTimeoutError> {
        match self.rx.recv_timeout(timeout) {
            Ok(val) => {
                self.metrics.received_count.fetch_add(1, Ordering::Relaxed);
                Ok(val)
            }
            Err(e) => Err(e),
        }
    }

    /// Access channel metrics.
    pub fn metrics(&self) -> &Arc<ChannelMetrics> {
        &self.metrics
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::thread;

    #[test]
    fn test_bounded_channel_basic() {
        let (tx, rx) = BoundedChannel::new(2);
        tx.send(10).unwrap();
        tx.send(20).unwrap();

        assert_eq!(rx.recv().unwrap(), 10);
        assert_eq!(rx.recv().unwrap(), 20);

        assert_eq!(tx.metrics().sent_count(), 2);
        assert_eq!(rx.metrics().received_count(), 2);
    }

    #[test]
    fn test_backpressure_counting() {
        let (tx, rx) = BoundedChannel::new(1);
        tx.send(1).unwrap(); // fills capacity 1

        // Next send should trigger backpressure event before blocking
        let handle = thread::spawn(move || {
            tx.send(2).unwrap();
            tx.send(3).unwrap();
        });

        thread::sleep(Duration::from_millis(50));
        assert_eq!(rx.recv().unwrap(), 1);
        assert_eq!(rx.recv().unwrap(), 2);
        assert_eq!(rx.recv().unwrap(), 3);

        handle.join().unwrap();
    }
}
