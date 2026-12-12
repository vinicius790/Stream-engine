//! Bloom filter and LRU block cache implementations for state storage.
//!
//! Provides memory-efficient probabilistic set membership testing via [`BloomFilter`]
//! and high-performance block-level caching with pinning semantics via [`LruBlockCache`].

use std::collections::HashMap;
use std::hash::Hash;

/// Precomputed CRC32 lookup table (IEEE 802.3 polynomial: 0xEDB88320).
const fn make_crc32_table() -> [u32; 256] {
    let mut table = [0u32; 256];
    let mut i = 0usize;
    while i < 256 {
        let mut crc = i as u32;
        let mut j = 0;
        while j < 8 {
            if crc & 1 != 0 {
                crc = (crc >> 1) ^ 0xEDB8_8320;
            } else {
                crc >>= 1;
            }
            j += 1;
        }
        table[i] = crc;
        i += 1;
    }
    table
}

static CRC32_TABLE: [u32; 256] = make_crc32_table();

/// Computes the IEEE 802.3 CRC32 checksum of a byte slice.
pub fn compute_crc32(data: &[u8]) -> u32 {
    let mut crc = 0xFFFF_FFFFu32;
    for &byte in data {
        let idx = ((crc ^ (byte as u32)) & 0xFF) as usize;
        crc = (crc >> 8) ^ CRC32_TABLE[idx];
    }
    !crc
}

/// Helper to create a storage/state error from an I/O error pattern.
fn err_invalid_data(msg: impl Into<String>) -> crate::error::StreamError {
    std::io::Error::new(std::io::ErrorKind::InvalidData, msg.into()).into()
}

fn err_invalid_input(msg: impl Into<String>) -> crate::error::StreamError {
    std::io::Error::new(std::io::ErrorKind::InvalidInput, msg.into()).into()
}

/// 64-bit mixer hash function with seed for Kirsch-Mitzenmacher hashing.
fn hash_with_seed(data: &[u8], seed: u64) -> u64 {
    let mut h = seed ^ (data.len() as u64).wrapping_mul(0x517c_c1b7_2722_0a95);
    for chunk in data.chunks(8) {
        let mut buf = [0u8; 8];
        buf[..chunk.len()].copy_from_slice(chunk);
        let k = u64::from_le_bytes(buf);
        let k = k.wrapping_mul(0x9e37_79b9_7f4a_7c15);
        let k = (k ^ (k >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        h = (h ^ k)
            .rotate_left(27)
            .wrapping_mul(0x94d0_49bb_1331_11eb)
            .wrapping_add(0x9638_806d_5f25_f69b);
    }
    h ^= h >> 33;
    h = h.wrapping_mul(0xff51_afd7_ed55_8ccd);
    h ^= h >> 33;
    h = h.wrapping_mul(0xc4ce_b9fe_1a85_ec53);
    h ^= h >> 33;
    h
}

/// Space-efficient probabilistic data structure for set membership queries.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BloomFilter {
    bitmap: Vec<u8>,
    bit_len: usize,
    num_hashes: usize,
    item_count: usize,
}

impl BloomFilter {
    /// Creates a new BloomFilter sized for `expected_items` with `bits_per_key` bits per item.
    pub fn new(expected_items: usize, bits_per_key: usize) -> Self {
        let bits_per_key = bits_per_key.max(1);
        let raw_bits = expected_items.saturating_mul(bits_per_key).max(64);
        let bit_len = raw_bits.div_ceil(64) * 64;
        let byte_len = bit_len / 8;
        let bitmap = vec![0u8; byte_len];

        // Optimal k = ln(2) * (m / n) ≈ 0.693147 * bits_per_key
        let num_hashes = ((bits_per_key as f64) * std::f64::consts::LN_2)
            .round()
            .clamp(1.0, 30.0) as usize;

        Self {
            bitmap,
            bit_len,
            num_hashes,
            item_count: 0,
        }
    }

    /// Inserts a key into the Bloom filter.
    pub fn insert(&mut self, key: &[u8]) {
        if self.bit_len == 0 {
            return;
        }
        let h1 = hash_with_seed(key, 0x9747_b28c_u64);
        let h2 = hash_with_seed(key, 0x1b87_3593_u64);

        for i in 0..self.num_hashes {
            let combined = h1.wrapping_add((i as u64).wrapping_mul(h2));
            let bit_idx = (combined as usize) % self.bit_len;
            self.bitmap[bit_idx / 8] |= 1 << (bit_idx % 8);
        }
        self.item_count += 1;
    }

    /// Checks if a key may be in the set. Returns false if definitely not present.
    pub fn may_contain(&self, key: &[u8]) -> bool {
        if self.bit_len == 0 {
            return false;
        }
        let h1 = hash_with_seed(key, 0x9747_b28c_u64);
        let h2 = hash_with_seed(key, 0x1b87_3593_u64);

        for i in 0..self.num_hashes {
            let combined = h1.wrapping_add((i as u64).wrapping_mul(h2));
            let bit_idx = (combined as usize) % self.bit_len;
            if (self.bitmap[bit_idx / 8] & (1 << (bit_idx % 8))) == 0 {
                return false;
            }
        }
        true
    }

    /// Total capacity in bits of the filter bitmap.
    pub fn bit_len(&self) -> usize {
        self.bit_len
    }

    /// Estimated false positive probability based on current fill ratio.
    pub fn estimated_fpr(&self) -> f64 {
        if self.bit_len == 0 {
            return 0.0;
        }
        let set_bits: usize = self.bitmap.iter().map(|b| b.count_ones() as usize).sum();
        let p = set_bits as f64 / self.bit_len as f64;
        p.powi(self.num_hashes as i32)
    }

    /// Merges another BloomFilter into this one in-place (bitwise OR).
    pub fn union_in_place(&mut self, other: &Self) -> Result<(), crate::error::StreamError> {
        if self.bit_len != other.bit_len || self.num_hashes != other.num_hashes {
            return Err(err_invalid_input(format!(
                "Incompatible BloomFilter parameters: (bits: {}, hashes: {}) vs (bits: {}, hashes: {})",
                self.bit_len, self.num_hashes, other.bit_len, other.num_hashes
            )));
        }

        for (dst, src) in self.bitmap.iter_mut().zip(other.bitmap.iter()) {
            *dst |= *src;
        }
        self.item_count = self.item_count.max(other.item_count);
        Ok(())
    }

    /// Serializes the BloomFilter into binary with a 32-byte header and 4-byte CRC32 trailer.
    pub fn to_bytes(&self) -> Vec<u8> {
        let mut buf = Vec::with_capacity(36 + self.bitmap.len());
        buf.extend_from_slice(b"SBF1");
        buf.extend_from_slice(&(self.num_hashes as u32).to_le_bytes());
        buf.extend_from_slice(&(self.bit_len as u64).to_le_bytes());
        buf.extend_from_slice(&(self.item_count as u64).to_le_bytes());
        buf.extend_from_slice(&(self.bitmap.len() as u64).to_le_bytes());
        buf.extend_from_slice(&self.bitmap);
        let crc = compute_crc32(&buf);
        buf.extend_from_slice(&crc.to_le_bytes());
        buf
    }

    /// Deserializes a BloomFilter from bytes, verifying CRC32 checksum and format integrity.
    pub fn from_bytes(bytes: &[u8]) -> Result<Self, crate::error::StreamError> {
        if bytes.len() < 36 {
            return Err(err_invalid_data(
                "Payload too small: minimum BloomFilter serialized size is 36 bytes",
            ));
        }

        let payload_len = bytes.len() - 4;
        let expected_crc = u32::from_le_bytes(
            bytes[payload_len..]
                .try_into()
                .map_err(|e| err_invalid_data(format!("Invalid CRC32 trailer: {e}")))?,
        );
        let actual_crc = compute_crc32(&bytes[..payload_len]);
        if expected_crc != actual_crc {
            return Err(err_invalid_data(format!(
                "BloomFilter CRC32 mismatch: actual 0x{:08X} != expected 0x{:08X}",
                actual_crc, expected_crc
            )));
        }

        if &bytes[0..4] != b"SBF1" {
            return Err(err_invalid_data("Invalid BloomFilter magic header"));
        }

        let num_hashes = u32::from_le_bytes(bytes[4..8].try_into().unwrap()) as usize;
        let bit_len = u64::from_le_bytes(bytes[8..16].try_into().unwrap()) as usize;
        let item_count = u64::from_le_bytes(bytes[16..24].try_into().unwrap()) as usize;
        let bitmap_len = u64::from_le_bytes(bytes[24..32].try_into().unwrap()) as usize;

        if 32 + bitmap_len != payload_len {
            return Err(err_invalid_data(format!(
                "Corrupted BloomFilter layout: declared bitmap len {} != payload remaining {}",
                bitmap_len,
                payload_len.saturating_sub(32)
            )));
        }

        let expected_bytes = bit_len.div_ceil(8);
        if bitmap_len != expected_bytes {
            return Err(err_invalid_data(format!(
                "Bit length {} requires {} bytes, but found {}",
                bit_len, expected_bytes, bitmap_len
            )));
        }

        let bitmap = bytes[32..32 + bitmap_len].to_vec();

        Ok(Self {
            bitmap,
            bit_len,
            num_hashes,
            item_count,
        })
    }
}

/// Cumulative cache performance counters.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct CacheMetrics {
    pub hits: u64,
    pub misses: u64,
    pub evictions: u64,
}

#[derive(Debug)]
struct CacheEntry<K, V> {
    key: K,
    value: V,
    pin_count: usize,
    prev: Option<usize>,
    next: Option<usize>,
}

/// High-performance LRU block cache supporting block pinning and hit/miss metrics.
#[derive(Debug)]
pub struct LruBlockCache<K, V> {
    capacity: usize,
    entries: Vec<Option<CacheEntry<K, V>>>,
    free_slots: Vec<usize>,
    map: HashMap<K, usize>,
    head: Option<usize>,
    tail: Option<usize>,
    metrics: CacheMetrics,
}

impl<K: Hash + Eq + Clone, V> LruBlockCache<K, V> {
    /// Creates a new cache with the specified capacity limit.
    pub fn new(capacity: usize) -> Self {
        Self {
            capacity: capacity.max(1),
            entries: Vec::new(),
            free_slots: Vec::new(),
            map: HashMap::new(),
            head: None,
            tail: None,
            metrics: CacheMetrics::default(),
        }
    }

    fn detach(&mut self, idx: usize) {
        let entry = self.entries[idx].as_mut().expect("Entry must exist");
        let prev = entry.prev;
        let next = entry.next;
        entry.prev = None;
        entry.next = None;

        if let Some(p) = prev {
            self.entries[p].as_mut().expect("Prev must exist").next = next;
        } else {
            self.head = next;
        }

        if let Some(n) = next {
            self.entries[n].as_mut().expect("Next must exist").prev = prev;
        } else {
            self.tail = prev;
        }
    }

    fn attach_head(&mut self, idx: usize) {
        let old_head = self.head;
        let entry = self.entries[idx].as_mut().expect("Entry must exist");
        entry.prev = None;
        entry.next = old_head;

        if let Some(h) = old_head {
            self.entries[h].as_mut().expect("Old head must exist").prev = Some(idx);
        } else {
            self.tail = Some(idx);
        }
        self.head = Some(idx);
    }

    fn move_to_head(&mut self, idx: usize) {
        if self.head == Some(idx) {
            return;
        }
        self.detach(idx);
        self.attach_head(idx);
    }

    /// Inserts or updates a key-value pair, evicting the least recently used unpinned item if full.
    pub fn put(&mut self, key: K, value: V) {
        if let Some(&slot) = self.map.get(&key) {
            if let Some(entry) = self.entries[slot].as_mut() {
                entry.value = value;
            }
            self.move_to_head(slot);
            return;
        }

        if self.map.len() >= self.capacity {
            let mut evict_idx = None;
            let mut curr = self.tail;
            while let Some(idx) = curr {
                let entry = self.entries[idx].as_ref().expect("Tail chain intact");
                if entry.pin_count == 0 {
                    evict_idx = Some(idx);
                    break;
                }
                curr = entry.prev;
            }

            if let Some(idx) = evict_idx {
                self.detach(idx);
                let entry = self.entries[idx].take().expect("Evicted slot must exist");
                self.map.remove(&entry.key);
                self.free_slots.push(idx);
                self.metrics.evictions += 1;
            }
        }

        let slot = if let Some(free_idx) = self.free_slots.pop() {
            free_idx
        } else {
            let idx = self.entries.len();
            self.entries.push(None);
            idx
        };

        self.entries[slot] = Some(CacheEntry {
            key: key.clone(),
            value,
            pin_count: 0,
            prev: None,
            next: None,
        });
        self.attach_head(slot);
        self.map.insert(key, slot);
    }

    /// Retrieves a reference to the value for `key`, marking it most recently used.
    pub fn get(&mut self, key: &K) -> Option<&V> {
        if let Some(&slot) = self.map.get(key) {
            self.metrics.hits += 1;
            self.move_to_head(slot);
            self.entries[slot].as_ref().map(|e| &e.value)
        } else {
            self.metrics.misses += 1;
            None
        }
    }

    /// Inspects the value for `key` without updating LRU order or hit/miss metrics.
    pub fn peek(&self, key: &K) -> Option<&V> {
        let &slot = self.map.get(key)?;
        self.entries.get(slot)?.as_ref().map(|e| &e.value)
    }

    /// Increments the pin count for `key`, preventing eviction until unpinned.
    pub fn pin(&mut self, key: &K) -> bool {
        if let Some(&slot) = self.map.get(key) {
            if let Some(entry) = self.entries[slot].as_mut() {
                entry.pin_count += 1;
                return true;
            }
        }
        false
    }

    /// Decrements the pin count for `key`.
    pub fn unpin(&mut self, key: &K) -> bool {
        if let Some(&slot) = self.map.get(key) {
            if let Some(entry) = self.entries[slot].as_mut() {
                if entry.pin_count > 0 {
                    entry.pin_count -= 1;
                    return true;
                }
            }
        }
        false
    }

    /// Removes a key from the cache, returning its value if present.
    pub fn remove(&mut self, key: &K) -> Option<V> {
        let slot = self.map.remove(key)?;
        self.detach(slot);
        let entry = self.entries[slot].take()?;
        self.free_slots.push(slot);
        Some(entry.value)
    }

    /// Current count of items stored in the cache.
    pub fn len(&self) -> usize {
        self.map.len()
    }

    /// Returns true if the cache contains no items.
    pub fn is_empty(&self) -> bool {
        self.map.is_empty()
    }

    /// Returns current cache metrics.
    pub fn metrics(&self) -> CacheMetrics {
        self.metrics
    }

    /// Calculates the cache hit ratio (hits / (hits + misses)).
    pub fn hit_ratio(&self) -> f64 {
        let total = self.metrics.hits + self.metrics.misses;
        if total == 0 {
            0.0
        } else {
            self.metrics.hits as f64 / total as f64
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_bloom_basic_insert_and_contain() {
        let mut bf = BloomFilter::new(100, 10);
        assert!(bf.bit_len() >= 64);

        let k1 = b"stream_user_1";
        let k2 = b"stream_user_2";
        let k3 = b"stream_user_unknown";

        bf.insert(k1);
        bf.insert(k2);

        assert!(bf.may_contain(k1));
        assert!(bf.may_contain(k2));
        assert!(!bf.may_contain(k3));
    }

    #[test]
    fn test_bloom_estimated_fpr() {
        let mut bf = BloomFilter::new(500, 10);
        assert_eq!(bf.estimated_fpr(), 0.0);

        for i in 0..100 {
            let key = format!("entity_key_{i}");
            bf.insert(key.as_bytes());
        }

        let fpr = bf.estimated_fpr();
        assert!(fpr > 0.0 && fpr < 0.2);
    }

    #[test]
    fn test_bloom_union_in_place_success() {
        let mut bf1 = BloomFilter::new(50, 10);
        let mut bf2 = BloomFilter::new(50, 10);

        bf1.insert(b"alpha");
        bf2.insert(b"beta");

        assert!(bf1.union_in_place(&bf2).is_ok());
        assert!(bf1.may_contain(b"alpha"));
        assert!(bf1.may_contain(b"beta"));
        assert!(!bf1.may_contain(b"gamma"));
    }

    #[test]
    fn test_bloom_union_in_place_mismatch() {
        let mut bf1 = BloomFilter::new(50, 10);
        let bf2 = BloomFilter::new(100, 10);

        assert!(bf1.union_in_place(&bf2).is_err());
    }

    #[test]
    fn test_bloom_serialization_crc32_roundtrip() {
        let mut bf = BloomFilter::new(80, 12);
        bf.insert(b"block_42");
        bf.insert(b"block_43");

        let bytes = bf.to_bytes();
        let decoded = BloomFilter::from_bytes(&bytes).expect("Deserialization must succeed");

        assert_eq!(bf.bit_len(), decoded.bit_len());
        assert_eq!(bf.num_hashes, decoded.num_hashes);
        assert!(decoded.may_contain(b"block_42"));
        assert!(decoded.may_contain(b"block_43"));
        assert!(!decoded.may_contain(b"block_99"));
    }

    #[test]
    fn test_bloom_serialization_crc32_corruption() {
        let mut bf = BloomFilter::new(50, 10);
        bf.insert(b"persistent_event");
        let mut bytes = bf.to_bytes();

        let mid = bytes.len() / 2;
        bytes[mid] ^= 0xFF;

        let res = BloomFilter::from_bytes(&bytes);
        assert!(res.is_err());
    }

    #[test]
    fn test_lru_basic_put_get_peek() {
        let mut cache = LruBlockCache::new(3);
        cache.put("a", 100);
        cache.put("b", 200);

        assert_eq!(cache.peek(&"a"), Some(&100));
        assert_eq!(cache.metrics().hits, 0);

        assert_eq!(cache.get(&"a"), Some(&100));
        assert_eq!(cache.metrics().hits, 1);
        assert_eq!(cache.get(&"missing"), None);
        assert_eq!(cache.metrics().misses, 1);
    }

    #[test]
    fn test_lru_eviction_order() {
        let mut cache = LruBlockCache::new(2);
        cache.put("k1", 1);
        cache.put("k2", 2);

        // Access k1 to make k2 the least recently used
        assert_eq!(cache.get(&"k1"), Some(&1));

        cache.put("k3", 3);
        assert_eq!(cache.len(), 2);
        assert_eq!(cache.peek(&"k2"), None);
        assert_eq!(cache.peek(&"k1"), Some(&1));
        assert_eq!(cache.peek(&"k3"), Some(&3));
        assert_eq!(cache.metrics().evictions, 1);
    }

    #[test]
    fn test_lru_pinned_entry_not_evicted() {
        let mut cache = LruBlockCache::new(2);
        cache.put("pinned", 10);
        cache.put("unpinned", 20);

        assert!(cache.pin(&"pinned"));

        // Inserting third item must evict 'unpinned' even though 'pinned' was inserted first
        cache.put("fresh", 30);
        assert_eq!(cache.peek(&"pinned"), Some(&10));
        assert_eq!(cache.peek(&"fresh"), Some(&30));
        assert_eq!(cache.peek(&"unpinned"), None);
        assert_eq!(cache.metrics().evictions, 1);
    }

    #[test]
    fn test_lru_unpin_and_metrics() {
        let mut cache = LruBlockCache::new(2);
        cache.put("item1", 1);
        cache.put("item2", 2);

        assert!(cache.pin(&"item1"));
        assert!(cache.unpin(&"item1"));

        cache.put("item3", 3);
        assert_eq!(cache.peek(&"item1"), None);
        assert_eq!(cache.metrics().evictions, 1);

        assert_eq!(cache.remove(&"item2"), Some(2));
        assert_eq!(cache.len(), 1);

        cache.get(&"item3"); // hit
        cache.get(&"none"); // miss
        assert_eq!(cache.hit_ratio(), 0.5);
    }
}
