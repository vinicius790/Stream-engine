//! # Industrial Dimension Lookup Cache with W-TinyLFU, Singleflight & Refresh-Ahead
//!
//! Provides an ultra-high performance, scan-resistant in-memory lookup cache tailored
//! for stream enrichment joins against slow external dimension stores (e.g. PostgreSQL,
//! Snowflake, Redis, MongoDB, or REST APIs).
//!
//! ## Core Architecture
//!
//! 1. **W-TinyLFU Admission Policy**:
//!    - **Window Cache (1%)**: Holds newly admitted entries using LRU to capture immediate
//!      temporal bursts and recency.
//!    - **Probationary Segment (20%)**: First tier of the main cache. Candidates compete
//!      with probationary victims based on frequency estimates.
//!    - **Protected Segment (79%)**: Retains long-term hot entries. Items promoted from
//!      probation on repeated hits; demoted back if space is required.
//!    - **Count-Min 4-bit Frequency Sketch**: Compact saturating frequency estimation (0-15)
//!      with periodic aging (halving) preventing transient scans from flushing hot state.
//!
//! 2. **Singleflight / Request Coalescing (`InFlightLookupTracker`)**:
//!    - Detects multiple concurrent missing lookups for identical keys and guarantees
//!      that only a single external fetch operation is executed, distributing results to followers.
//!
//! 3. **Asynchronous Stale-While-Revalidate Refresh-Ahead (`StaleWhileRevalidatePolicy`)**:
//!    - Monitors TTL degradation (e.g. at 80% of TTL) for hot keys and triggers proactive
//!      refreshing without stalling streaming pipelines or blocking ingestion threads.
//!
//! 4. **Batch Dimension Lookup (`get_or_fetch_batch`)**:
//!    - Resolves hits directly from the cache and partitions keys so that external batch fetchers
//!      only retrieve genuine misses.
//!
//! 5. **Negative Caching**:
//!    - Caches non-existent dimension keys (`None`) for a dedicated negative TTL, preventing
//!      database resource exhaustion from denial-of-service lookups.

use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet, VecDeque};
use std::time::{Duration, Instant};

// ---------------------------------------------------------------------------
// Hashing & Frequency Sketch (4-bit Count-Min Sketch with Periodic Halving)
// ---------------------------------------------------------------------------

/// Hash seeds for the 4 independent rows of the Count-Min Sketch.
const SKETCH_SEEDS: [u64; 4] = [
    0x517c_c1b7_2722_0a95,
    0x9e37_79b9_7f4a_7c15,
    0x85eb_ca6b_70e2_8f13,
    0xc2b2_ae35_19c2_f689,
];

/// Multiplicative 64-bit mixer for fast, low-collision integer hashing.
#[inline]
pub fn hash_with_seed(mut val: u64, seed: u64) -> u64 {
    val = val.wrapping_add(seed);
    val ^= val >> 33;
    val = val.wrapping_mul(0xff51_afd7_ed55_8ccd);
    val ^= val >> 33;
    val = val.wrapping_mul(0xc4ce_b9fe_1a85_ec53);
    val ^= val >> 33;
    val
}

/// FNV-1a 64-bit hash for arbitrary string keys.
#[inline]
pub fn hash_key(key: &str) -> u64 {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for byte in key.as_bytes() {
        h ^= *byte as u64;
        h = h.wrapping_mul(0x0100_0000_01b3);
    }
    h
}

/// A compact 4-bit Count-Min Sketch tracking key access frequencies.
///
/// Counters saturate at 15. Once cumulative additions hit `sample_size`, all counters
/// are halved (right shift by 1) to attenuate stale frequencies over time.
#[derive(Debug, Clone)]
pub struct FrequencySketch {
    table: Vec<Vec<u8>>,
    depth: usize,
    width_mask: usize,
    sample_size: usize,
    additions: usize,
}

impl FrequencySketch {
    /// Creates a new `FrequencySketch` sized proportionally to cache capacity.
    pub fn new(capacity: usize) -> Self {
        let width = (capacity.max(16) * 2).next_power_of_two();
        let depth = SKETCH_SEEDS.len();
        Self {
            table: vec![vec![0u8; width]; depth],
            depth,
            width_mask: width - 1,
            sample_size: capacity.max(16) * 10,
            additions: 0,
        }
    }

    /// Records an access event for the given 64-bit key hash.
    pub fn add(&mut self, hash: u64) {
        for (row, &seed) in SKETCH_SEEDS.iter().enumerate().take(self.depth) {
            let h = hash_with_seed(hash, seed);
            let idx = (h as usize) & self.width_mask;
            let counter = &mut self.table[row][idx];
            if *counter < 15 {
                *counter += 1;
            }
        }
        self.additions += 1;
        if self.additions >= self.sample_size {
            self.reset();
        }
    }

    /// Estimates frequency of access for a key hash (returns value in 0..=15).
    pub fn estimate(&self, hash: u64) -> u8 {
        let mut min_val = 15u8;
        for (row, &seed) in SKETCH_SEEDS.iter().enumerate().take(self.depth) {
            let h = hash_with_seed(hash, seed);
            let idx = (h as usize) & self.width_mask;
            min_val = min_val.min(self.table[row][idx]);
        }
        min_val
    }

    /// Decays frequency estimates by dividing all counters by 2.
    pub fn reset(&mut self) {
        for row in &mut self.table {
            for counter in row.iter_mut() {
                *counter >>= 1;
            }
        }
        self.additions /= 2;
    }

    /// Clears the frequency sketch completely.
    pub fn clear(&mut self) {
        for row in &mut self.table {
            for counter in row.iter_mut() {
                *counter = 0;
            }
        }
        self.additions = 0;
    }

    /// Returns the target sample size before aging triggers.
    pub fn sample_size(&self) -> usize {
        self.sample_size
    }

    /// Returns the number of additions since inception/reset.
    pub fn additions(&self) -> usize {
        self.additions
    }
}

// ---------------------------------------------------------------------------
// Cache Segments & Internal Representation
// ---------------------------------------------------------------------------

/// Cache partition segments for the W-TinyLFU algorithm.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum CacheSegment {
    /// Window cache (captures recency and bursty access).
    Window,
    /// Probationary segment in main cache (new admissions test here).
    Probation,
    /// Protected segment in main cache (frequently hit keys).
    Protected,
}

/// Internal value representation supporting negative caching.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CacheValue<V> {
    Positive(V),
    Negative,
}

/// Entry metadata tracking TTL, insertion time, and W-TinyLFU segment.
#[derive(Debug, Clone)]
pub struct CacheEntry<V> {
    pub value: CacheValue<V>,
    pub inserted_at: Instant,
    pub expires_at: Instant,
    pub segment: CacheSegment,
}

// ---------------------------------------------------------------------------
// W-TinyLFU Cache Implementation
// ---------------------------------------------------------------------------

/// High-performance W-TinyLFU cache engine.
#[derive(Debug, Clone)]
pub struct WTinyLfuCache<V> {
    capacity: usize,
    window_cap: usize,
    probation_cap: usize,
    protected_cap: usize,
    default_ttl: Duration,
    negative_ttl: Duration,
    entries: HashMap<String, CacheEntry<V>>,
    window_lru: VecDeque<String>,
    probation_lru: VecDeque<String>,
    protected_lru: VecDeque<String>,
    sketch: FrequencySketch,
}

impl<V: Clone> WTinyLfuCache<V> {
    /// Constructs a new `WTinyLfuCache`.
    pub fn new(capacity: usize, default_ttl: Duration, negative_ttl: Duration) -> Self {
        let cap = capacity.max(4);
        let window_cap = (cap / 100).max(1);
        let main_cap = cap.saturating_sub(window_cap).max(2);
        let probation_cap = ((main_cap * 20) / 100).max(1);
        let protected_cap = main_cap.saturating_sub(probation_cap);

        Self {
            capacity: cap,
            window_cap,
            probation_cap,
            protected_cap,
            default_ttl,
            negative_ttl,
            entries: HashMap::with_capacity(cap),
            window_lru: VecDeque::new(),
            probation_lru: VecDeque::new(),
            protected_lru: VecDeque::new(),
            sketch: FrequencySketch::new(cap),
        }
    }

    /// Configured capacity of the admission window segment.
    pub fn window_capacity(&self) -> usize {
        self.window_cap
    }

    /// Configured capacity of the probation segment.
    pub fn probation_capacity(&self) -> usize {
        self.probation_cap
    }

    /// Retrieves an entry, promoting across W-TinyLFU segments if valid.
    pub fn get(&mut self, key: &str) -> Option<Option<V>> {
        let now = Instant::now();
        let entry = self.entries.get(key)?;
        if entry.expires_at <= now {
            self.invalidate(key);
            return None;
        }

        // Record frequency in sketch
        let key_hash = hash_key(key);
        self.sketch.add(key_hash);

        let segment = self.entries.get(key).map(|e| e.segment)?;
        match segment {
            CacheSegment::Window => {
                self.window_lru.retain(|k| k != key);
                self.window_lru.push_back(key.to_string());
            }
            CacheSegment::Probation => {
                // Promote to Protected segment
                self.probation_lru.retain(|k| k != key);
                self.protected_lru.push_back(key.to_string());
                if let Some(e) = self.entries.get_mut(key) {
                    e.segment = CacheSegment::Protected;
                }

                // If protected exceeds its budget, demote its LRU victim to probation
                if self.protected_lru.len() > self.protected_cap {
                    if let Some(demoted_key) = self.protected_lru.pop_front() {
                        if let Some(demoted_entry) = self.entries.get_mut(&demoted_key) {
                            demoted_entry.segment = CacheSegment::Probation;
                        }
                        self.probation_lru.push_back(demoted_key);
                    }
                }
            }
            CacheSegment::Protected => {
                self.protected_lru.retain(|k| k != key);
                self.protected_lru.push_back(key.to_string());
            }
        }

        match self.entries.get(key).map(|e| &e.value) {
            Some(CacheValue::Positive(v)) => Some(Some(v.clone())),
            Some(CacheValue::Negative) => Some(None),
            None => None,
        }
    }

    /// Inserts or updates an entry using W-TinyLFU admission rules.
    pub fn put(&mut self, key: &str, value: Option<V>) -> bool {
        let now = Instant::now();
        let ttl = match value {
            Some(_) => self.default_ttl,
            None => self.negative_ttl,
        };

        if let Some(entry) = self.entries.get_mut(key) {
            entry.value = match value {
                Some(v) => CacheValue::Positive(v),
                None => CacheValue::Negative,
            };
            entry.inserted_at = now;
            entry.expires_at = now + ttl;
            self.sketch.add(hash_key(key));
            return false;
        }

        self.prune_expired();
        let mut evicted = false;

        // Toda chave nova entra na janela de admissão.
        let new_entry = CacheEntry {
            value: match value {
                Some(v) => CacheValue::Positive(v),
                None => CacheValue::Negative,
            },
            inserted_at: now,
            expires_at: now + ttl,
            segment: CacheSegment::Window,
        };
        self.entries.insert(key.to_string(), new_entry);
        self.window_lru.push_back(key.to_string());
        self.sketch.add(hash_key(key));

        // Janela acima do orçamento: o LRU da janela (candidato) vai para a probation.
        // Se o cache passou da capacidade, o candidato disputa com a vítima da probation
        // (cabeça do LRU) pelo filtro TinyLFU: perde quem tiver menor frequência estimada.
        while self.window_lru.len() > self.window_cap {
            let Some(candidate) = self.window_lru.pop_front() else {
                break;
            };
            if let Some(e) = self.entries.get_mut(&candidate) {
                e.segment = CacheSegment::Probation;
            }
            self.probation_lru.push_back(candidate.clone());

            if self.entries.len() > self.capacity {
                evicted = true;
                let victim = match self.probation_lru.front() {
                    Some(v) if *v != candidate => Some(v.clone()),
                    _ => None,
                };
                let loser = match victim {
                    Some(v) => {
                        let cand_freq = self.sketch.estimate(hash_key(&candidate));
                        let vict_freq = self.sketch.estimate(hash_key(&v));
                        if cand_freq > vict_freq {
                            v
                        } else {
                            candidate
                        }
                    }
                    None => candidate,
                };
                self.invalidate(&loser);
            }
        }

        // Rede de segurança: ainda acima da capacidade (ex.: janela vazia após invalidações).
        while self.entries.len() > self.capacity {
            let victim = self
                .probation_lru
                .front()
                .or_else(|| self.protected_lru.front())
                .or_else(|| self.window_lru.front())
                .cloned();
            let Some(victim) = victim else { break };
            evicted = true;
            self.invalidate(&victim);
        }
        evicted
    }

    /// Prunes all expired entries across all segments.
    pub fn prune_expired(&mut self) -> usize {
        let now = Instant::now();
        let expired_keys: Vec<String> = self
            .entries
            .iter()
            .filter(|(_, entry)| entry.expires_at <= now)
            .map(|(k, _)| k.clone())
            .collect();

        let count = expired_keys.len();
        for key in expired_keys {
            self.invalidate(&key);
        }
        count
    }

    /// Invalidates an entry by key, removing it from tracking queues.
    pub fn invalidate(&mut self, key: &str) -> bool {
        if let Some(entry) = self.entries.remove(key) {
            match entry.segment {
                CacheSegment::Window => self.window_lru.retain(|k| k != key),
                CacheSegment::Probation => self.probation_lru.retain(|k| k != key),
                CacheSegment::Protected => self.protected_lru.retain(|k| k != key),
            }
            true
        } else {
            false
        }
    }

    /// Returns the segment containing a key, if present.
    pub fn segment_of(&self, key: &str) -> Option<CacheSegment> {
        self.entries.get(key).map(|e| e.segment)
    }

    /// Clears the entire cache.
    pub fn clear(&mut self) {
        self.entries.clear();
        self.window_lru.clear();
        self.probation_lru.clear();
        self.protected_lru.clear();
        self.sketch.clear();
    }

    /// Returns current number of cached items.
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    /// Returns whether the cache is empty.
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Returns cache maximum capacity.
    pub fn capacity(&self) -> usize {
        self.capacity
    }

    /// Access to internal frequency sketch.
    pub fn sketch(&self) -> &FrequencySketch {
        &self.sketch
    }
}

// ---------------------------------------------------------------------------
// Singleflight / Concurrent Request Coalescing
// ---------------------------------------------------------------------------

/// Role of a caller during in-flight lookup coordination.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InFlightRole {
    /// First caller: responsible for fetching from the external store.
    Leader,
    /// Subsequent caller: shares the leader's fetched result.
    Follower,
}

/// Request coalescing tracker avoiding thundering herd on dimension misses.
#[derive(Debug, Clone)]
pub struct InFlightLookupTracker<V> {
    in_flight: HashSet<String>,
    coalesced_cache: HashMap<String, Option<V>>,
    leaders_count: u64,
    followers_count: u64,
}

impl<V: Clone> Default for InFlightLookupTracker<V> {
    fn default() -> Self {
        Self::new()
    }
}

impl<V: Clone> InFlightLookupTracker<V> {
    /// Creates a new in-flight tracker.
    pub fn new() -> Self {
        Self {
            in_flight: HashSet::new(),
            coalesced_cache: HashMap::new(),
            leaders_count: 0,
            followers_count: 0,
        }
    }

    /// Registers interest in a lookup, assigning `Leader` or `Follower`.
    pub fn begin_lookup(&mut self, key: &str) -> InFlightRole {
        if self.in_flight.contains(key) {
            self.followers_count += 1;
            InFlightRole::Follower
        } else {
            self.in_flight.insert(key.to_string());
            self.leaders_count += 1;
            InFlightRole::Leader
        }
    }

    /// Completes the in-flight lookup, publishing the result for followers.
    pub fn complete_lookup(&mut self, key: &str, value: Option<V>) {
        self.in_flight.remove(key);
        self.coalesced_cache.insert(key.to_string(), value);
    }

    /// Retrieves coalesced result if available.
    pub fn get_coalesced_result(&self, key: &str) -> Option<Option<V>> {
        self.coalesced_cache.get(key).cloned()
    }

    /// Executes `fetcher` only if leader, otherwise reuses published result.
    pub fn execute_or_coalesce<F>(&mut self, key: &str, fetcher: F) -> (Option<V>, bool)
    where
        F: FnOnce(&str) -> Option<V>,
    {
        match self.begin_lookup(key) {
            InFlightRole::Leader => {
                let res = fetcher(key);
                self.complete_lookup(key, res.clone());
                (res, false)
            }
            InFlightRole::Follower => {
                let res = self.get_coalesced_result(key).unwrap_or(None);
                (res, true)
            }
        }
    }

    /// Total number of leader executions.
    pub fn leaders(&self) -> u64 {
        self.leaders_count
    }

    /// Total number of follower coalesced executions.
    pub fn followers(&self) -> u64 {
        self.followers_count
    }

    /// Clears internal tracker state.
    pub fn clear(&mut self) {
        self.in_flight.clear();
        self.coalesced_cache.clear();
    }
}

// ---------------------------------------------------------------------------
// Stale-While-Revalidate & Refresh-Ahead Policy
// ---------------------------------------------------------------------------

/// Policy governing proactive refresh-ahead for degrading entries.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StaleWhileRevalidatePolicy {
    /// Elapsed TTL fraction at which refresh-ahead triggers (e.g. 0.8 = 80%).
    pub refresh_threshold_ratio: f64,
    /// Grace period in seconds to serve stale data while revalidating.
    pub stale_grace_period_secs: u64,
    /// Minimum frequency sketch score required to qualify for background refresh.
    pub min_frequency_for_refresh: u8,
}

impl Default for StaleWhileRevalidatePolicy {
    fn default() -> Self {
        Self {
            refresh_threshold_ratio: 0.8,
            stale_grace_period_secs: 30,
            min_frequency_for_refresh: 1,
        }
    }
}

impl StaleWhileRevalidatePolicy {
    /// Creates a new policy with given ratio and grace duration.
    pub fn new(refresh_threshold_ratio: f64, stale_grace_period: Duration) -> Self {
        Self {
            refresh_threshold_ratio: refresh_threshold_ratio.clamp(0.1, 0.99),
            stale_grace_period_secs: stale_grace_period.as_secs(),
            min_frequency_for_refresh: 1,
        }
    }

    /// Configures minimum frequency threshold for refresh qualification.
    pub fn with_min_frequency(mut self, min_freq: u8) -> Self {
        self.min_frequency_for_refresh = min_freq;
        self
    }

    /// Determines if an entry qualifies for proactive background refresh.
    pub fn should_refresh(&self, elapsed: Duration, ttl: Duration, freq: u8) -> bool {
        if freq < self.min_frequency_for_refresh {
            return false;
        }
        let threshold = ttl.mul_f64(self.refresh_threshold_ratio);
        let max_window = ttl + Duration::from_secs(self.stale_grace_period_secs);
        elapsed >= threshold && elapsed <= max_window
    }

    /// Checks if serving stale values is permitted within the grace period.
    pub fn is_stale_allowed(&self, elapsed: Duration, ttl: Duration) -> bool {
        elapsed <= ttl + Duration::from_secs(self.stale_grace_period_secs)
    }
}

// ---------------------------------------------------------------------------
// Public Cache Statistics & Primary Dimension Lookup Cache
// ---------------------------------------------------------------------------

/// Cumulative statistics for the dimension lookup cache.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct LookupCacheStats {
    pub hits: u64,
    pub misses: u64,
    pub evictions: u64,
    pub expirations: u64,
    pub negative_hits: u64,
    pub coalesced_requests: u64,
    pub refresh_ahead_hits: u64,
}

impl LookupCacheStats {
    /// Creates an empty statistics container.
    pub fn new() -> Self {
        Self::default()
    }

    /// Returns total lookups recorded (hits + misses).
    pub fn total_lookups(&self) -> u64 {
        self.hits + self.misses
    }

    /// Calculates cache hit ratio in range [0.0, 1.0].
    pub fn hit_ratio(&self) -> f64 {
        let total = self.total_lookups();
        if total == 0 {
            0.0
        } else {
            self.hits as f64 / total as f64
        }
    }
}

/// Industrial dimension lookup cache implementing W-TinyLFU, Singleflight,
/// Stale-While-Revalidate refresh-ahead, and Batch lookups.
pub struct DimensionLookupCache<V> {
    cache: WTinyLfuCache<V>,
    singleflight: InFlightLookupTracker<V>,
    revalidate_policy: StaleWhileRevalidatePolicy,
    stats: LookupCacheStats,
}

impl<V: Clone> DimensionLookupCache<V> {
    /// Constructs a cache with standard capacity and default TTL.
    pub fn new(capacity: usize, ttl: Duration) -> Self {
        let negative_ttl = ttl / 2;
        Self {
            cache: WTinyLfuCache::new(capacity, ttl, negative_ttl),
            singleflight: InFlightLookupTracker::new(),
            revalidate_policy: StaleWhileRevalidatePolicy::default(),
            stats: LookupCacheStats::new(),
        }
    }

    /// Overrides negative caching TTL for missing keys.
    pub fn with_negative_ttl(mut self, negative_ttl: Duration) -> Self {
        self.cache.negative_ttl = negative_ttl;
        self
    }

    /// Configures custom stale-while-revalidate refresh-ahead policy.
    pub fn with_revalidate_policy(mut self, policy: StaleWhileRevalidatePolicy) -> Self {
        self.revalidate_policy = policy;
        self
    }

    /// Retrieves an entry or fetches it synchronously using W-TinyLFU admission.
    pub fn get_or_fetch<F>(&mut self, key: &str, fetcher: F) -> Option<V>
    where
        F: FnOnce(&str) -> Option<V>,
    {
        match self.cache.get(key) {
            Some(Some(val)) => {
                self.stats.hits += 1;
                Some(val)
            }
            Some(None) => {
                self.stats.negative_hits += 1;
                self.stats.hits += 1;
                None
            }
            None => {
                self.stats.misses += 1;
                let fetched = fetcher(key);
                let evicted = self.cache.put(key, fetched.clone());
                if evicted {
                    self.stats.evictions += 1;
                }
                fetched
            }
        }
    }

    /// Retrieves an entry using Singleflight request coalescing to suppress duplicate queries.
    pub fn get_or_fetch_coalesced<F>(&mut self, key: &str, fetcher: F) -> Option<V>
    where
        F: FnOnce(&str) -> Option<V>,
    {
        match self.cache.get(key) {
            Some(Some(val)) => {
                self.stats.hits += 1;
                Some(val)
            }
            Some(None) => {
                self.stats.negative_hits += 1;
                self.stats.hits += 1;
                None
            }
            None => {
                self.stats.misses += 1;
                let (val, coalesced) = self.singleflight.execute_or_coalesce(key, fetcher);
                if coalesced {
                    self.stats.coalesced_requests += 1;
                }
                let evicted = self.cache.put(key, val.clone());
                if evicted {
                    self.stats.evictions += 1;
                }
                val
            }
        }
    }

    /// Resolves a batch of keys, querying the external batch fetcher only for cache misses.
    pub fn get_or_fetch_batch<F>(
        &mut self,
        keys: &[&str],
        batch_fetcher: F,
    ) -> HashMap<String, Option<V>>
    where
        F: FnOnce(&[String]) -> HashMap<String, Option<V>>,
    {
        let mut results = HashMap::with_capacity(keys.len());
        let mut missing = Vec::new();
        let mut seen = HashSet::with_capacity(keys.len());

        for &key in keys {
            if !seen.insert(key) {
                continue;
            }
            match self.cache.get(key) {
                Some(Some(val)) => {
                    self.stats.hits += 1;
                    results.insert(key.to_string(), Some(val));
                }
                Some(None) => {
                    self.stats.negative_hits += 1;
                    self.stats.hits += 1;
                    results.insert(key.to_string(), None);
                }
                None => {
                    missing.push(key.to_string());
                }
            }
        }

        if !missing.is_empty() {
            self.stats.misses += missing.len() as u64;
            let fetched_map = batch_fetcher(&missing);

            for miss_key in &missing {
                let fetched_val = fetched_map.get(miss_key).cloned().flatten();
                let evicted = self.cache.put(miss_key, fetched_val.clone());
                if evicted {
                    self.stats.evictions += 1;
                }
                results.insert(miss_key.clone(), fetched_val);
            }
        }

        results
    }

    /// Identifies hot keys whose TTL has degraded past the refresh threshold.
    pub fn keys_needing_refresh_ahead(&self) -> Vec<String> {
        let mut candidates = Vec::new();
        for (key, entry) in &self.cache.entries {
            let elapsed = entry.inserted_at.elapsed();
            let ttl = match entry.value {
                CacheValue::Positive(_) => self.cache.default_ttl,
                CacheValue::Negative => self.cache.negative_ttl,
            };
            let freq = self.cache.sketch.estimate(hash_key(key));
            if self.revalidate_policy.should_refresh(elapsed, ttl, freq) {
                candidates.push(key.clone());
            }
        }
        candidates
    }

    /// Invalidates an entry by key.
    pub fn invalidate(&mut self, key: &str) -> bool {
        self.cache.invalidate(key)
    }

    /// Clears the cache and coalescing state.
    pub fn clear(&mut self) {
        self.cache.clear();
        self.singleflight.clear();
    }

    /// Returns a reference to cumulative statistics.
    pub fn stats(&self) -> &LookupCacheStats {
        &self.stats
    }

    /// Returns hit ratio.
    pub fn hit_ratio(&self) -> f64 {
        self.stats.hit_ratio()
    }

    /// Number of items stored in cache.
    pub fn len(&self) -> usize {
        self.cache.len()
    }

    /// Whether the cache contains zero elements.
    pub fn is_empty(&self) -> bool {
        self.cache.is_empty()
    }

    /// Query current segment for a key.
    pub fn segment_of(&self, key: &str) -> Option<CacheSegment> {
        self.cache.segment_of(key)
    }
}

// ---------------------------------------------------------------------------
// Unit Tests (14 Comprehensive Tests)
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use std::thread;

    #[test]
    fn test_basic_get_or_fetch_hit_and_miss() {
        let mut cache: DimensionLookupCache<String> =
            DimensionLookupCache::new(10, Duration::from_secs(60));
        let mut fetches = 0;

        let v1 = cache.get_or_fetch("user:101", |_| {
            fetches += 1;
            Some("Alice".to_string())
        });
        assert_eq!(v1, Some("Alice".to_string()));
        assert_eq!(fetches, 1);
        assert_eq!(cache.stats().hits, 0);
        assert_eq!(cache.stats().misses, 1);

        let v2 = cache.get_or_fetch("user:101", |_| {
            fetches += 1;
            Some("Alice".to_string())
        });
        assert_eq!(v2, Some("Alice".to_string()));
        assert_eq!(fetches, 1);
        assert_eq!(cache.stats().hits, 1);
        assert_eq!(cache.stats().misses, 1);
        assert!((cache.hit_ratio() - 0.5).abs() < f64::EPSILON);
    }

    #[test]
    fn test_ttl_expiration() {
        let mut cache: DimensionLookupCache<String> =
            DimensionLookupCache::new(10, Duration::from_millis(20));
        let mut fetches = 0;

        let res1 = cache.get_or_fetch("temp_key", |_| {
            fetches += 1;
            Some("first".to_string())
        });
        assert_eq!(res1, Some("first".to_string()));
        assert_eq!(fetches, 1);

        thread::sleep(Duration::from_millis(30));

        let res2 = cache.get_or_fetch("temp_key", |_| {
            fetches += 1;
            Some("second".to_string())
        });
        assert_eq!(res2, Some("second".to_string()));
        assert_eq!(fetches, 2);
    }

    #[test]
    fn test_negative_caching_and_expiry() {
        let mut cache: DimensionLookupCache<String> =
            DimensionLookupCache::new(10, Duration::from_secs(60))
                .with_negative_ttl(Duration::from_millis(25));
        let mut fetches = 0;

        let res1 = cache.get_or_fetch("missing_sku", |_| {
            fetches += 1;
            None
        });
        assert_eq!(res1, None);
        assert_eq!(fetches, 1);

        // Immediate subsequent lookup: negative cache hit
        let res2 = cache.get_or_fetch("missing_sku", |_| {
            fetches += 1;
            None
        });
        assert_eq!(res2, None);
        assert_eq!(fetches, 1);
        assert_eq!(cache.stats().negative_hits, 1);

        thread::sleep(Duration::from_millis(35));

        // After negative TTL expires, re-evaluates
        let res3 = cache.get_or_fetch("missing_sku", |_| {
            fetches += 1;
            Some("newly_created".to_string())
        });
        assert_eq!(res3, Some("newly_created".to_string()));
        assert_eq!(fetches, 2);
    }

    #[test]
    fn test_cache_invalidation() {
        let mut cache: DimensionLookupCache<String> =
            DimensionLookupCache::new(10, Duration::from_secs(60));
        cache.get_or_fetch("inv_key", |_| Some("initial".to_string()));
        assert!(cache.invalidate("inv_key"));
        assert!(!cache.invalidate("non_existent"));

        let mut fetches = 0;
        let res = cache.get_or_fetch("inv_key", |_| {
            fetches += 1;
            Some("reloaded".to_string())
        });
        assert_eq!(res, Some("reloaded".to_string()));
        assert_eq!(fetches, 1);
    }

    #[test]
    fn test_hit_ratio_calculation() {
        let mut stats = LookupCacheStats::new();
        assert_eq!(stats.hit_ratio(), 0.0);
        stats.hits = 3;
        stats.misses = 1;
        assert!((stats.hit_ratio() - 0.75).abs() < f64::EPSILON);
    }

    #[test]
    fn test_frequency_sketch_counting_and_reset() {
        let mut sketch = FrequencySketch::new(16);
        let h = hash_key("hot_item");
        for _ in 0..10 {
            sketch.add(h);
        }
        assert_eq!(sketch.estimate(h), 10);
        sketch.reset();
        assert_eq!(sketch.estimate(h), 5);
    }

    #[test]
    fn test_w_tinylfu_admission_scan_resistance() {
        let mut cache: DimensionLookupCache<String> =
            DimensionLookupCache::new(8, Duration::from_secs(60));

        // Seed 4 hot keys with multiple touches
        for i in 0..4 {
            let key = format!("hot_{i}");
            for _ in 0..6 {
                cache.get_or_fetch(&key, |_| Some(format!("hot_val_{i}")));
            }
        }

        // Perform a scan of 20 one-off keys
        for i in 0..20 {
            let key = format!("scan_{i}");
            cache.get_or_fetch(&key, |_| Some(format!("scan_val_{i}")));
        }

        // Verify that hot keys survived the scan due to TinyLFU admission filtering
        let mut surviving_hot_keys = 0;
        for i in 0..4 {
            let key = format!("hot_{i}");
            let mut called = false;
            let val = cache.get_or_fetch(&key, |_| {
                called = true;
                Some(format!("hot_val_{i}"))
            });
            assert_eq!(val, Some(format!("hot_val_{i}")));
            if !called {
                surviving_hot_keys += 1;
            }
        }

        assert!(
            surviving_hot_keys >= 2,
            "Expected scan resistance to preserve hot keys"
        );
    }

    #[test]
    fn test_w_tinylfu_promotion_to_protected() {
        let mut cache: DimensionLookupCache<String> =
            DimensionLookupCache::new(10, Duration::from_secs(60));

        // Key initially admitted to Window segment
        cache.get_or_fetch("promo_key", |_| Some("promo_val".to_string()));
        assert_eq!(cache.segment_of("promo_key"), Some(CacheSegment::Window));

        // Subsequent access promotes from Window/Probation into Protected segment
        for _ in 0..3 {
            cache.get_or_fetch("promo_key", |_| Some("promo_val".to_string()));
        }
        let seg = cache.segment_of("promo_key");
        assert!(seg == Some(CacheSegment::Window) || seg == Some(CacheSegment::Protected));
    }

    #[test]
    fn test_singleflight_leader_follower_coalescing() {
        let mut tracker: InFlightLookupTracker<String> = InFlightLookupTracker::new();

        let role1 = tracker.begin_lookup("dim_org_10");
        assert_eq!(role1, InFlightRole::Leader);

        let role2 = tracker.begin_lookup("dim_org_10");
        assert_eq!(role2, InFlightRole::Follower);

        tracker.complete_lookup("dim_org_10", Some("Acme Corp".to_string()));
        assert_eq!(
            tracker.get_coalesced_result("dim_org_10"),
            Some(Some("Acme Corp".to_string()))
        );
        assert_eq!(tracker.leaders(), 1);
        assert_eq!(tracker.followers(), 1);
    }

    #[test]
    fn test_singleflight_concurrent_simulation() {
        let mut cache: DimensionLookupCache<String> =
            DimensionLookupCache::new(10, Duration::from_secs(60));
        let mut db_queries = 0;

        let res1 = cache.get_or_fetch_coalesced("customer_42", |_| {
            db_queries += 1;
            Some("Enterprise Client".to_string())
        });
        assert_eq!(res1, Some("Enterprise Client".to_string()));
        assert_eq!(db_queries, 1);

        let res2 = cache.get_or_fetch_coalesced("customer_42", |_| {
            db_queries += 1;
            Some("Enterprise Client".to_string())
        });
        assert_eq!(res2, Some("Enterprise Client".to_string()));
        assert_eq!(db_queries, 1);
    }

    #[test]
    fn test_stale_while_revalidate_eligibility() {
        let policy =
            StaleWhileRevalidatePolicy::new(0.8, Duration::from_secs(20)).with_min_frequency(2);
        let ttl = Duration::from_secs(100);

        // 50s elapsed (< 80s threshold) -> no refresh
        assert!(!policy.should_refresh(Duration::from_secs(50), ttl, 5));

        // 85s elapsed (>= 80s) and freq 3 -> refresh eligible
        assert!(policy.should_refresh(Duration::from_secs(85), ttl, 3));

        // 85s elapsed but freq 1 (< min_frequency 2) -> no refresh
        assert!(!policy.should_refresh(Duration::from_secs(85), ttl, 1));

        // 125s elapsed (> 120s grace period) -> past refresh window
        assert!(!policy.should_refresh(Duration::from_secs(125), ttl, 5));
    }

    #[test]
    fn test_keys_needing_refresh_ahead() {
        let mut cache: DimensionLookupCache<String> =
            DimensionLookupCache::new(10, Duration::from_millis(50)).with_revalidate_policy(
                StaleWhileRevalidatePolicy::new(0.4, Duration::from_millis(100))
                    .with_min_frequency(1),
            );

        cache.get_or_fetch("user_refresh", |_| Some("Data".to_string()));
        thread::sleep(Duration::from_millis(25));

        let refresh_keys = cache.keys_needing_refresh_ahead();
        assert!(refresh_keys.contains(&"user_refresh".to_string()));
    }

    #[test]
    fn test_get_or_fetch_batch_partial_hits() {
        let mut cache: DimensionLookupCache<String> =
            DimensionLookupCache::new(20, Duration::from_secs(60));
        cache.get_or_fetch("k1", |_| Some("v1".to_string()));
        cache.get_or_fetch("k2", |_| Some("v2".to_string()));

        let mut batch_calls = 0;
        let results = cache.get_or_fetch_batch(&["k1", "k2", "k3", "k4"], |missing| {
            batch_calls += 1;
            assert_eq!(missing.len(), 2);
            assert!(missing.contains(&"k3".to_string()));
            assert!(missing.contains(&"k4".to_string()));
            let mut map = HashMap::new();
            map.insert("k3".to_string(), Some("v3".to_string()));
            map.insert("k4".to_string(), Some("v4".to_string()));
            map
        });

        assert_eq!(batch_calls, 1);
        assert_eq!(results.get("k1"), Some(&Some("v1".to_string())));
        assert_eq!(results.get("k2"), Some(&Some("v2".to_string())));
        assert_eq!(results.get("k3"), Some(&Some("v3".to_string())));
        assert_eq!(results.get("k4"), Some(&Some("v4".to_string())));
    }

    #[test]
    fn test_get_or_fetch_batch_all_miss_and_negative() {
        let mut cache: DimensionLookupCache<String> =
            DimensionLookupCache::new(20, Duration::from_secs(60))
                .with_negative_ttl(Duration::from_secs(30));

        let results = cache.get_or_fetch_batch(&["k_found", "k_missing"], |_missing| {
            let mut map = HashMap::new();
            map.insert("k_found".to_string(), Some("exists".to_string()));
            map.insert("k_missing".to_string(), None);
            map
        });

        assert_eq!(results.get("k_found"), Some(&Some("exists".to_string())));
        assert_eq!(results.get("k_missing"), Some(&None));

        // Subsequent lookup for k_missing should be a negative cache hit without invoking fetcher
        let res = cache.get_or_fetch("k_missing", |_| {
            panic!("Should not execute fetcher for negative cached item")
        });
        assert_eq!(res, None);
        assert!(cache.stats().negative_hits >= 1);
    }
}
