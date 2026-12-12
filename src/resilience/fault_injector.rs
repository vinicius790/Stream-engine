//! Deterministic Fault Injector for Distributed Stream Engine Resilience Testing.
//!
//! Provides deterministic chaos injection, payload bit corruption simulation,
//! network partitions, and audit trail logging for distributed streaming components.
//! Reproducibility is guaranteed via a SplitMix64 pseudo-random generator driven by a seed.

use std::collections::VecDeque;
use std::fmt;

/// Represents the discrete types of faults that can be deterministically injected.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum InjectedFault {
    /// No fault injected; execution proceeds normally.
    None,
    /// Simulates an I/O failure (e.g., disk full, broken pipe, connection reset).
    IoError,
    /// Flips a bit at the designated byte offset within the payload.
    BitFlip(usize),
    /// Introduces artificial latency in milliseconds.
    NetworkDelayMs(u64),
    /// Simulates an unrecoverable process crash or abort signal.
    CrashAbort,
}

impl fmt::Display for InjectedFault {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::None => write!(f, "None"),
            Self::IoError => write!(f, "IoError"),
            Self::BitFlip(offset) => write!(f, "BitFlip(offset={})", offset),
            Self::NetworkDelayMs(ms) => write!(f, "NetworkDelayMs({}ms)", ms),
            Self::CrashAbort => write!(f, "CrashAbort"),
        }
    }
}

/// An audit record capturing when and which fault was injected into the system.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FaultAuditEntry {
    /// Logical sequence step or operation index when the fault occurred.
    pub step: u64,
    /// The specific fault variant that was injected.
    pub fault: InjectedFault,
}

impl fmt::Display for FaultAuditEntry {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "[step={}] {}", self.step, self.fault)
    }
}

/// Deterministic, reproducible chaos and fault injector for streaming workloads.
///
/// Driven by a 64-bit SplitMix PRNG, this struct allows testing failover mechanisms,
/// corrupted stream recovery, packet loss, delays, and network partitions with 100%
/// reproducibility across identical seeds.
#[derive(Debug, Clone)]
pub struct DeterministicFaultInjector {
    seed: u64,
    rng_state: u64,
    fault_probability_ppm: u32,
    current_step: u64,
    injected_count: u64,
    audit_log: Vec<FaultAuditEntry>,
    pending_faults: VecDeque<InjectedFault>,
    partition_ranges: Vec<(u64, u64)>,
}

impl DeterministicFaultInjector {
    /// Creates a new fault injector initialized with a specific seed and failure rate.
    ///
    /// # Arguments
    /// * `seed` - The initial state for the deterministic SplitMix64 PRNG.
    /// * `fault_probability_ppm` - Fault probability in parts-per-million (0 to 1,000,000).
    pub fn new(seed: u64, fault_probability_ppm: u32) -> Self {
        let normalized_ppm = fault_probability_ppm.min(1_000_000);
        Self {
            seed,
            rng_state: if seed == 0 { 0x9e3779b97f4a7c15 } else { seed },
            fault_probability_ppm: normalized_ppm,
            current_step: 0,
            injected_count: 0,
            audit_log: Vec::new(),
            pending_faults: VecDeque::new(),
            partition_ranges: Vec::new(),
        }
    }

    /// Advances the internal PRNG and yields the next pseudo-random `u64`.
    #[inline]
    pub fn next_u64(&mut self) -> u64 {
        self.rng_state = self.rng_state.wrapping_add(0x9e3779b97f4a7c15);
        let mut z = self.rng_state;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58476d1ce4e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d049bb133111eb);
        z ^ (z >> 31)
    }

    /// Evaluates whether a fault should be triggered on the current step.
    ///
    /// Checks explicit scheduled faults first, then active network partition windows,
    /// and finally probabilistically rolls against `fault_probability_ppm`.
    pub fn poll_fault(&mut self, payload_len: usize) -> InjectedFault {
        self.current_step = self.current_step.wrapping_add(1);
        let step = self.current_step;

        // 1. Check explicitly queued faults
        if let Some(fault) = self.pending_faults.pop_front() {
            if fault != InjectedFault::None {
                self.injected_count += 1;
                self.audit_log.push(FaultAuditEntry {
                    step,
                    fault: fault.clone(),
                });
            }
            return fault;
        }

        // 2. Check active network partition windows
        if self.is_partitioned() {
            let fault = InjectedFault::IoError;
            self.injected_count += 1;
            self.audit_log.push(FaultAuditEntry {
                step,
                fault: fault.clone(),
            });
            return fault;
        }

        // 3. Probabilistic evaluation
        if self.fault_probability_ppm == 0 {
            return InjectedFault::None;
        }

        let roll = self.next_u64() % 1_000_000;
        if roll < self.fault_probability_ppm as u64 {
            let fault = if payload_len > 0 && (self.next_u64() & 3 == 0) {
                let offset = (self.next_u64() as usize) % payload_len;
                InjectedFault::BitFlip(offset)
            } else {
                match self.next_u64() % 3 {
                    0 => InjectedFault::IoError,
                    1 => {
                        let delay = 10 + (self.next_u64() % 490);
                        InjectedFault::NetworkDelayMs(delay)
                    }
                    _ => InjectedFault::CrashAbort,
                }
            };

            self.injected_count += 1;
            self.audit_log.push(FaultAuditEntry {
                step,
                fault: fault.clone(),
            });
            fault
        } else {
            InjectedFault::None
        }
    }

    /// Corrupts a byte inside `buf` if a bit-flip is scheduled or triggered.
    ///
    /// Returns `true` if corruption was applied, or `false` otherwise.
    pub fn corrupt_bytes_if_scheduled(&mut self, buf: &mut [u8]) -> bool {
        if buf.is_empty() {
            return false;
        }

        // Check if an explicit BitFlip is queued in pending faults
        if let Some(pos) = self
            .pending_faults
            .iter()
            .position(|f| matches!(f, InjectedFault::BitFlip(_)))
        {
            let fault = self.pending_faults.remove(pos).unwrap();
            self.current_step = self.current_step.wrapping_add(1);
            let step = self.current_step;
            if let InjectedFault::BitFlip(offset) = fault {
                let target_idx = offset % buf.len();
                let bit = (self.next_u64() % 8) as u8;
                buf[target_idx] ^= 1 << bit;
                self.injected_count += 1;
                self.audit_log.push(FaultAuditEntry {
                    step,
                    fault: InjectedFault::BitFlip(target_idx),
                });
                return true;
            }
        }

        // Otherwise poll with the buffer length
        match self.poll_fault(buf.len()) {
            InjectedFault::BitFlip(offset) => {
                let target_idx = offset % buf.len();
                let bit = (self.next_u64() % 8) as u8;
                buf[target_idx] ^= 1 << bit;
                true
            }
            _ => false,
        }
    }

    /// Schedules a network partition between logical step boundaries [start_step, end_step].
    pub fn schedule_network_partition(&mut self, start_step: u64, end_step: u64) {
        let range = (start_step.min(end_step), start_step.max(end_step));
        self.partition_ranges.push(range);
    }

    /// Checks whether the injector is currently within any active partition window.
    pub fn is_partitioned(&self) -> bool {
        self.partition_ranges
            .iter()
            .any(|&(start, end)| self.current_step >= start && self.current_step <= end)
    }

    /// Returns the total number of non-None faults injected so far.
    #[inline]
    pub fn injected_count(&self) -> u64 {
        self.injected_count
    }

    /// Returns the complete immutable audit trail of all injected faults.
    #[inline]
    pub fn audit_log(&self) -> &[FaultAuditEntry] {
        &self.audit_log
    }

    /// Enqueues a specific fault to be injected deterministically on subsequent polls.
    pub fn schedule_fault(&mut self, fault: InjectedFault) {
        self.pending_faults.push_back(fault);
    }

    /// Returns the current logical step counter.
    #[inline]
    pub fn current_step(&self) -> u64 {
        self.current_step
    }

    /// Manually sets the logical step counter.
    pub fn set_step(&mut self, step: u64) {
        self.current_step = step;
    }

    /// Returns the initial seed.
    #[inline]
    pub fn seed(&self) -> u64 {
        self.seed
    }

    /// Returns the configured fault probability in parts-per-million.
    #[inline]
    pub fn fault_probability_ppm(&self) -> u32 {
        self.fault_probability_ppm
    }

    /// Dynamically reconfigures the fault probability in parts-per-million.
    pub fn set_fault_probability_ppm(&mut self, ppm: u32) {
        self.fault_probability_ppm = ppm.min(1_000_000);
    }

    /// Clears all recorded entries in the audit trail.
    pub fn clear_audit_log(&mut self) {
        self.audit_log.clear();
    }

    /// Clears all registered partition windows.
    pub fn clear_partitions(&mut self) {
        self.partition_ranges.clear();
    }

    /// Resets the internal PRNG and execution state to a new seed.
    pub fn reset_seed(&mut self, seed: u64) {
        self.seed = seed;
        self.rng_state = if seed == 0 { 0x9e3779b97f4a7c15 } else { seed };
        self.current_step = 0;
        self.injected_count = 0;
        self.audit_log.clear();
        self.pending_faults.clear();
        self.partition_ranges.clear();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_deterministic_prng_reproducibility() {
        let mut injector1 = DeterministicFaultInjector::new(1337, 500_000);
        let mut injector2 = DeterministicFaultInjector::new(1337, 500_000);

        let sequence1: Vec<u64> = (0..100).map(|_| injector1.next_u64()).collect();
        let sequence2: Vec<u64> = (0..100).map(|_| injector2.next_u64()).collect();

        assert_eq!(sequence1, sequence2);
        assert_ne!(sequence1[0], sequence1[1]);
    }

    #[test]
    fn test_zero_probability_injects_no_faults() {
        let mut injector = DeterministicFaultInjector::new(42, 0);

        for _ in 0..100 {
            let fault = injector.poll_fault(64);
            assert_eq!(fault, InjectedFault::None);
        }

        assert_eq!(injector.injected_count(), 0);
        assert!(injector.audit_log().is_empty());
    }

    #[test]
    fn test_one_hundred_percent_probability() {
        let mut injector = DeterministicFaultInjector::new(42, 1_000_000);

        for _ in 0..50 {
            let fault = injector.poll_fault(128);
            assert_ne!(fault, InjectedFault::None);
        }

        assert_eq!(injector.injected_count(), 50);
        assert_eq!(injector.audit_log().len(), 50);
    }

    #[test]
    fn test_explicit_scheduled_faults() {
        let mut injector = DeterministicFaultInjector::new(99, 0);
        injector.schedule_fault(InjectedFault::NetworkDelayMs(250));
        injector.schedule_fault(InjectedFault::CrashAbort);

        let f1 = injector.poll_fault(0);
        let f2 = injector.poll_fault(0);
        let f3 = injector.poll_fault(0);

        assert_eq!(f1, InjectedFault::NetworkDelayMs(250));
        assert_eq!(f2, InjectedFault::CrashAbort);
        assert_eq!(f3, InjectedFault::None);
        assert_eq!(injector.injected_count(), 2);
    }

    #[test]
    fn test_network_partition_scheduling_and_active_range() {
        let mut injector = DeterministicFaultInjector::new(100, 0);
        injector.schedule_network_partition(2, 4);

        assert!(!injector.is_partitioned());

        let f1 = injector.poll_fault(0);
        assert_eq!(f1, InjectedFault::None);
        assert!(!injector.is_partitioned());

        let f2 = injector.poll_fault(0);
        assert_eq!(f2, InjectedFault::IoError);
        assert!(injector.is_partitioned());

        let f3 = injector.poll_fault(0);
        assert_eq!(f3, InjectedFault::IoError);
        assert!(injector.is_partitioned());

        let f4 = injector.poll_fault(0);
        assert_eq!(f4, InjectedFault::IoError);
        assert!(injector.is_partitioned());

        let f5 = injector.poll_fault(0);
        assert_eq!(f5, InjectedFault::None);
        assert!(!injector.is_partitioned());
    }

    #[test]
    fn test_corrupt_bytes_if_scheduled_bit_flip() {
        let mut injector = DeterministicFaultInjector::new(777, 0);
        let mut data = vec![0xAA, 0xBB, 0xCC, 0xDD];
        let original = data.clone();

        injector.schedule_fault(InjectedFault::BitFlip(1));
        let corrupted = injector.corrupt_bytes_if_scheduled(&mut data);

        assert!(corrupted);
        assert_ne!(data, original);
        assert_eq!(data[0], original[0]);
        assert_ne!(data[1], original[1]);
        assert_eq!(data[2], original[2]);
        assert_eq!(data[3], original[3]);
        assert_eq!(injector.injected_count(), 1);
    }

    #[test]
    fn test_corrupt_bytes_empty_buffer() {
        let mut injector = DeterministicFaultInjector::new(123, 1_000_000);
        let mut empty: [u8; 0] = [];
        let corrupted = injector.corrupt_bytes_if_scheduled(&mut empty);

        assert!(!corrupted);
        assert_eq!(injector.injected_count(), 0);
    }

    #[test]
    fn test_audit_log_tracking() {
        let mut injector = DeterministicFaultInjector::new(55, 0);
        injector.schedule_fault(InjectedFault::IoError);
        injector.schedule_fault(InjectedFault::BitFlip(7));

        let _ = injector.poll_fault(10);
        let _ = injector.poll_fault(10);

        let log = injector.audit_log();
        assert_eq!(log.len(), 2);
        assert_eq!(log[0].step, 1);
        assert_eq!(log[0].fault, InjectedFault::IoError);
        assert_eq!(log[1].step, 2);
        assert_eq!(log[1].fault, InjectedFault::BitFlip(7));
    }

    #[test]
    fn test_clear_audit_log_and_reset() {
        let mut injector = DeterministicFaultInjector::new(888, 1_000_000);
        let _ = injector.poll_fault(16);
        assert!(!injector.audit_log().is_empty());

        injector.clear_audit_log();
        assert!(injector.audit_log().is_empty());

        injector.reset_seed(999);
        assert_eq!(injector.seed(), 999);
        assert_eq!(injector.current_step(), 0);
        assert_eq!(injector.injected_count(), 0);
        assert!(injector.audit_log().is_empty());
    }

    #[test]
    fn test_bit_flip_out_of_bounds_handling() {
        let mut injector = DeterministicFaultInjector::new(4321, 0);
        let mut buffer = vec![0x00, 0x00];
        injector.schedule_fault(InjectedFault::BitFlip(10));
        let corrupted = injector.corrupt_bytes_if_scheduled(&mut buffer);

        assert!(corrupted);
        assert!(buffer[0] != 0 || buffer[1] != 0);
        assert_eq!(injector.injected_count(), 1);
    }
}
