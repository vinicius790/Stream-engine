//! Industrial-Grade Envelope Encryption Engine (`envelope_crypto.rs`)
//!
//! Provides defense-in-depth cryptographic primitives for streaming telemetry pipelines:
//! 1. **ChaCha20 Stream Cipher (RFC 8439)**: 20-round ARX (Add-Rotate-Xor) permutation over a 4x4 matrix
//!    of `u32` words, generating high-performance cryptographically secure keystreams.
//! 2. **Context-Bound Hierarchical Key Derivation (HKDF-Style)**: Derives isolated Data Encryption Keys (DEKs)
//!    bound to `(tenant_id, operator_id, epoch)` to guarantee multi-tenant cryptographic separation.
//! 3. **Envelope-Only Key Re-wrapping**: Rotates Master Key Encryption Keys (KEKs) by re-encrypting only
//!    the wrapped DEK without decrypting or re-streaming multi-megabyte ciphertext payloads.
//! 4. **Sliding-Window Nonce Replay Guard**: 1024-packet bitmap replay protection preventing duplicated or
//!    severely delayed messages from being injected into the pipeline.
//! 5. **SipHash-2-4 Authenticated Tagging**: Computes 64-bit cryptographic tags across envelope metadata,
//!    wrapped DEK, and ciphertext to protect against tampering and bit-flipping attacks.

use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::fmt;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Mutex;

// ============================================================================
// CONSTANTS & CONFIGURATION
// ============================================================================

/// ChaCha20 constant "expand 32-byte k" represented as 4 little-endian u32 words.
pub const CHACHA20_CONSTANTS: [u32; 4] = [
    0x6170_7865, // "expa"
    0x3320_646e, // "nd 3"
    0x7962_2d32, // "2-by"
    0x6b20_6574, // "te k"
];

/// ChaCha20 block size in bytes (64 bytes = 16 x 32-bit words).
pub const CHACHA20_BLOCK_BYTES: usize = 64;

/// Standard DEK size in bytes (256-bit symmetric key).
pub const DEK_BYTES: usize = 32;

/// Standard KEK size in bytes (256-bit master key).
pub const KEK_BYTES: usize = 32;

/// Default sliding window size for anti-replay protection (1024 nonces = 16 u64 words).
pub const DEFAULT_REPLAY_WINDOW_SIZE: usize = 1024;

// ============================================================================
// ERROR DEFINITIONS
// ============================================================================

/// Errors emitted by the Envelope Crypto engine.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum EnvelopeCryptoError {
    /// Requested key version was not found in the key store.
    KeyNotFound(u32),
    /// Message authentication tag or DEK unwrap integrity verification failed.
    AuthenticationFailed,
    /// Nonce replay detected by the sliding window guard.
    ReplayDetected(String),
    /// Envelope payload or wrapped DEK structure is malformed.
    CorruptedEnvelope(String),
    /// Key derivation failed due to invalid context or parameters.
    KeyDerivationFailed(String),
    /// Invalid nonce value provided.
    InvalidNonce(u64),
}

impl fmt::Display for EnvelopeCryptoError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::KeyNotFound(v) => {
                write!(f, "Master KEK version {} not found in key repository", v)
            }
            Self::AuthenticationFailed => write!(
                f,
                "Cryptographic authentication tag mismatch (tampering detected)"
            ),
            Self::ReplayDetected(msg) => write!(f, "Replay guard rejected envelope: {}", msg),
            Self::CorruptedEnvelope(msg) => write!(f, "Corrupted encrypted envelope: {}", msg),
            Self::KeyDerivationFailed(msg) => write!(f, "HKDF key derivation failure: {}", msg),
            Self::InvalidNonce(n) => write!(f, "Invalid cryptographic nonce: {}", n),
        }
    }
}

impl std::error::Error for EnvelopeCryptoError {}

/// Errors specifically relating to anti-replay sliding-window verification.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum ReplayProtectionError {
    /// Nonce has already been observed within the current sliding window.
    AlreadySeen { nonce: u64 },
    /// Nonce is older than the oldest edge of the sliding window.
    TooOld { nonce: u64, threshold: u64 },
    /// Nonce is zero while zero is disallowed.
    ZeroNonceDisallowed,
}

impl fmt::Display for ReplayProtectionError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::AlreadySeen { nonce } => {
                write!(f, "Duplicate nonce {} already recorded in window", nonce)
            }
            Self::TooOld { nonce, threshold } => {
                write!(
                    f,
                    "Nonce {} is too old (window cutoff: {})",
                    nonce, threshold
                )
            }
            Self::ZeroNonceDisallowed => write!(f, "Nonce value 0 is reserved and disallowed"),
        }
    }
}

impl std::error::Error for ReplayProtectionError {}

// ============================================================================
// CHACHA20 ARX STREAM CIPHER IMPLEMENTATION (RFC 8439)
// ============================================================================

/// In-place Quarter-Round permutation operating on 4 state words:
///   a += b; d ^= a; d <<<= 16;
///   c += d; b ^= c; b <<<= 12;
///   a += b; d ^= a; d <<<= 8;
///   c += d; b ^= c; b <<<= 7;
#[inline(always)]
pub fn quarter_round(state: &mut [u32; 16], a: usize, b: usize, c: usize, d: usize) {
    state[a] = state[a].wrapping_add(state[b]);
    state[d] ^= state[a];
    state[d] = state[d].rotate_left(16);

    state[c] = state[c].wrapping_add(state[d]);
    state[b] ^= state[c];
    state[b] = state[b].rotate_left(12);

    state[a] = state[a].wrapping_add(state[b]);
    state[d] ^= state[a];
    state[d] = state[d].rotate_left(8);

    state[c] = state[c].wrapping_add(state[d]);
    state[b] ^= state[c];
    state[b] = state[b].rotate_left(7);
}

/// Standalone Quarter-Round function operating directly on 4 separate values.
#[inline(always)]
pub fn quarter_round_values(
    mut a: u32,
    mut b: u32,
    mut c: u32,
    mut d: u32,
) -> (u32, u32, u32, u32) {
    a = a.wrapping_add(b);
    d ^= a;
    d = d.rotate_left(16);
    c = c.wrapping_add(d);
    b ^= c;
    b = b.rotate_left(12);
    a = a.wrapping_add(b);
    d ^= a;
    d = d.rotate_left(8);
    c = c.wrapping_add(d);
    b ^= c;
    b = b.rotate_left(7);
    (a, b, c, d)
}

/// ChaCha20 20-round stream cipher state generator.
#[derive(Debug, Clone)]
pub struct ChaCha20Stream {
    key: [u8; 32],
    nonce: [u8; 12],
    counter: u32,
}

impl ChaCha20Stream {
    /// Constructs a new ChaCha20 stream generator with a 256-bit key and 96-bit nonce.
    pub fn new(key: [u8; 32], nonce: [u8; 12]) -> Self {
        Self {
            key,
            nonce,
            counter: 0,
        }
    }

    /// Constructs a ChaCha20 stream from a 64-bit integer nonce (encoded little-endian + 4 zero bytes).
    pub fn from_u64_nonce(key: [u8; 32], nonce_u64: u64) -> Self {
        let mut nonce = [0u8; 12];
        nonce[..8].copy_from_slice(&nonce_u64.to_le_bytes());
        Self::new(key, nonce)
    }

    /// Sets the 32-bit block counter directly.
    pub fn set_counter(&mut self, counter: u32) {
        self.counter = counter;
    }

    /// Returns the current block counter.
    pub fn current_counter(&self) -> u32 {
        self.counter
    }

    /// Generates a single 64-byte keystream block using 20 rounds (10 column + 10 diagonal).
    pub fn generate_block(&mut self) -> [u8; 64] {
        let mut state = [0u32; 16];

        // 1. Setup constants ("expand 32-byte k")
        state[0] = CHACHA20_CONSTANTS[0];
        state[1] = CHACHA20_CONSTANTS[1];
        state[2] = CHACHA20_CONSTANTS[2];
        state[3] = CHACHA20_CONSTANTS[3];

        // 2. Setup 256-bit key (8 x u32 words)
        for i in 0..8 {
            let offset = i * 4;
            state[4 + i] = u32::from_le_bytes([
                self.key[offset],
                self.key[offset + 1],
                self.key[offset + 2],
                self.key[offset + 3],
            ]);
        }

        // 3. Setup block counter
        state[12] = self.counter;

        // 4. Setup 96-bit nonce (3 x u32 words)
        for i in 0..3 {
            let offset = i * 4;
            state[13 + i] = u32::from_le_bytes([
                self.nonce[offset],
                self.nonce[offset + 1],
                self.nonce[offset + 2],
                self.nonce[offset + 3],
            ]);
        }

        let initial_state = state;

        // 5. 20 rounds: 10 double rounds (column round + diagonal round)
        for _ in 0..10 {
            // Column round
            quarter_round(&mut state, 0, 4, 8, 12);
            quarter_round(&mut state, 1, 5, 9, 13);
            quarter_round(&mut state, 2, 6, 10, 14);
            quarter_round(&mut state, 3, 7, 11, 15);

            // Diagonal round
            quarter_round(&mut state, 0, 5, 10, 15);
            quarter_round(&mut state, 1, 6, 11, 12);
            quarter_round(&mut state, 2, 7, 8, 13);
            quarter_round(&mut state, 3, 4, 9, 14);
        }

        // 6. Add initial state back into working state
        let mut output = [0u8; 64];
        for i in 0..16 {
            let val = state[i].wrapping_add(initial_state[i]);
            let offset = i * 4;
            output[offset..offset + 4].copy_from_slice(&val.to_le_bytes());
        }

        // 7. Advance block counter
        self.counter = self.counter.wrapping_add(1);

        output
    }

    /// In-place encryption or decryption by XORing with consecutive 64-byte keystream blocks.
    pub fn apply_keystream(&mut self, data: &mut [u8]) {
        let mut offset = 0;
        while offset < data.len() {
            let block = self.generate_block();
            let remaining = data.len() - offset;
            let to_xor = remaining.min(64);
            for i in 0..to_xor {
                data[offset + i] ^= block[i];
            }
            offset += to_xor;
        }
    }

    /// Convenience functional helper to encrypt or decrypt data with a given key and nonce.
    pub fn process(key: &[u8; 32], nonce_u64: u64, initial_counter: u32, data: &[u8]) -> Vec<u8> {
        let mut stream = Self::from_u64_nonce(*key, nonce_u64);
        stream.set_counter(initial_counter);
        let mut buffer = data.to_vec();
        stream.apply_keystream(&mut buffer);
        buffer
    }
}

// ============================================================================
// SIPHASH-2-4 AUTHENTICATION TAG ENGINE (64-BIT MAC)
// ============================================================================

/// SipHash-2-4 implementation for 64-bit authenticators and PRF mixing.
#[derive(Debug, Clone)]
pub struct SipHash24 {
    v0: u64,
    v1: u64,
    v2: u64,
    v3: u64,
    total_len: usize,
    buffer: [u8; 8],
    buf_len: usize,
}

impl SipHash24 {
    /// Initializes SipHash-2-4 state with two 64-bit key halves.
    pub fn new(k0: u64, k1: u64) -> Self {
        Self {
            v0: k0 ^ 0x736f_6d65_7073_6575,
            v1: k1 ^ 0x646f_7261_6e64_6f6d,
            v2: k0 ^ 0x6c79_6765_6e65_7261,
            v3: k1 ^ 0x7465_6462_7974_6573,
            total_len: 0,
            buffer: [0u8; 8],
            buf_len: 0,
        }
    }

    /// Initializes SipHash-2-4 from a 256-bit key by XOR-folding words.
    pub fn from_key(key: &[u8; 32]) -> Self {
        let k0 = u64::from_le_bytes([
            key[0], key[1], key[2], key[3], key[4], key[5], key[6], key[7],
        ]) ^ u64::from_le_bytes([
            key[16], key[17], key[18], key[19], key[20], key[21], key[22], key[23],
        ]);
        let k1 = u64::from_le_bytes([
            key[8], key[9], key[10], key[11], key[12], key[13], key[14], key[15],
        ]) ^ u64::from_le_bytes([
            key[24], key[25], key[26], key[27], key[28], key[29], key[30], key[31],
        ]);
        Self::new(k0, k1)
    }

    #[inline(always)]
    fn sipround(&mut self) {
        self.v0 = self.v0.wrapping_add(self.v1);
        self.v1 = self.v1.rotate_left(13);
        self.v1 ^= self.v0;
        self.v0 = self.v0.rotate_left(32);

        self.v2 = self.v2.wrapping_add(self.v3);
        self.v3 = self.v3.rotate_left(16);
        self.v3 ^= self.v2;

        self.v0 = self.v0.wrapping_add(self.v3);
        self.v3 = self.v3.rotate_left(21);
        self.v3 ^= self.v0;

        self.v2 = self.v2.wrapping_add(self.v1);
        self.v1 = self.v1.rotate_left(17);
        self.v1 ^= self.v2;
        self.v2 = self.v2.rotate_left(32);
    }

    /// Feeds input bytes into the SipHash state.
    pub fn update(&mut self, mut data: &[u8]) {
        self.total_len += data.len();

        if self.buf_len > 0 {
            let needed = 8 - self.buf_len;
            if data.len() < needed {
                self.buffer[self.buf_len..self.buf_len + data.len()].copy_from_slice(data);
                self.buf_len += data.len();
                return;
            }
            self.buffer[self.buf_len..8].copy_from_slice(&data[..needed]);
            let m = u64::from_le_bytes(self.buffer);
            self.v3 ^= m;
            self.sipround();
            self.sipround();
            self.v0 ^= m;
            self.buf_len = 0;
            data = &data[needed..];
        }

        while data.len() >= 8 {
            let m = u64::from_le_bytes([
                data[0], data[1], data[2], data[3], data[4], data[5], data[6], data[7],
            ]);
            self.v3 ^= m;
            self.sipround();
            self.sipround();
            self.v0 ^= m;
            data = &data[8..];
        }

        if !data.is_empty() {
            self.buffer[..data.len()].copy_from_slice(data);
            self.buf_len = data.len();
        }
    }

    /// Finalizes the SipHash-2-4 calculation, returning a 64-bit authentication tag.
    pub fn finalize(mut self) -> u64 {
        let mut last_word = [0u8; 8];
        last_word[..self.buf_len].copy_from_slice(&self.buffer[..self.buf_len]);
        last_word[7] = (self.total_len & 0xff) as u8;

        let m = u64::from_le_bytes(last_word);
        self.v3 ^= m;
        self.sipround();
        self.sipround();
        self.v0 ^= m;

        self.v2 ^= 0xff;
        self.sipround();
        self.sipround();
        self.sipround();
        self.sipround();

        self.v0 ^ self.v1 ^ self.v2 ^ self.v3
    }

    /// One-shot MAC over a series of byte slices.
    pub fn mac(key: &[u8; 32], slices: &[&[u8]]) -> u64 {
        let mut hasher = Self::from_key(key);
        for s in slices {
            hasher.update(s);
        }
        hasher.finalize()
    }
}

// ============================================================================
// CONTEXT-BOUND HIERARCHICAL KEY DERIVATION (HKDF-LIKE)
// ============================================================================

/// Context structure binding key material to a specific multi-tenant tenancy boundary.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct TenantContext {
    pub tenant_id: String,
    pub operator_id: String,
    pub epoch: u64,
}

impl TenantContext {
    /// Creates a new tenant context.
    pub fn new(tenant_id: impl Into<String>, operator_id: impl Into<String>, epoch: u64) -> Self {
        Self {
            tenant_id: tenant_id.into(),
            operator_id: operator_id.into(),
            epoch,
        }
    }

    /// Serializes the context into a canonical byte representation for cryptographic binding.
    pub fn canonical_bytes(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(self.tenant_id.len() + self.operator_id.len() + 32);
        out.extend_from_slice(b"stream-engine:context:v1:");
        out.extend_from_slice(self.tenant_id.as_bytes());
        out.push(0x1f); // ASCII Unit Separator
        out.extend_from_slice(self.operator_id.as_bytes());
        out.push(0x1f);
        out.extend_from_slice(&self.epoch.to_le_bytes());
        out
    }
}

/// HKDF-style key deriver using ChaCha20 PRF and SipHash mixing.
#[derive(Debug, Clone, Default)]
pub struct HkdfLikeDeriver;

impl HkdfLikeDeriver {
    /// Creates a new key deriver instance.
    pub fn new() -> Self {
        Self
    }

    /// HKDF-Extract stage: compresses input key material (`ikm`) and `salt` into a 256-bit PRK.
    pub fn extract(salt: &[u8], ikm: &[u8]) -> [u8; 32] {
        let mut prk = [0u8; 32];
        let mut key = [0u8; 32];
        let copy_len = salt.len().min(32);
        key[..copy_len].copy_from_slice(&salt[..copy_len]);

        let mut stream = ChaCha20Stream::new(key, [0x5au8; 12]);
        let mut buffer = ikm.to_vec();
        stream.apply_keystream(&mut buffer);

        // Fold buffer into 32-byte PRK
        for (i, byte) in buffer.iter().enumerate() {
            prk[i % 32] ^= byte;
        }
        prk
    }

    /// HKDF-Expand stage: expands PRK and info into an OKM (Output Key Material).
    pub fn expand(prk: &[u8; 32], info: &[u8]) -> [u8; 32] {
        let mut nonce = [0u8; 12];
        let tag = SipHash24::mac(prk, &[info]);
        nonce[..8].copy_from_slice(&tag.to_le_bytes());
        nonce[8..12].copy_from_slice(&0xdead_beef_u32.to_le_bytes());

        let mut stream = ChaCha20Stream::new(*prk, nonce);
        let mut okm = [0u8; 32];
        stream.apply_keystream(&mut okm);
        okm
    }

    /// Derives a fully isolated DEK bound to a specific `(tenant_id, operator_id, epoch)`.
    pub fn derive_tenant_dek(&self, base_kek: &[u8; 32], ctx: &TenantContext) -> [u8; 32] {
        let salt = b"stream-engine:tenant-isolation:salt:v1";
        let prk = Self::extract(salt, base_kek);
        let info = ctx.canonical_bytes();
        Self::expand(&prk, &info)
    }
}

// ============================================================================
// SLIDING-WINDOW NONCE REPLAY GUARD
// ============================================================================

/// 1024-packet sliding window anti-replay guard based on RFC 4303 (IPsec) / WireGuard bitmap logic.
#[derive(Debug, Clone)]
pub struct NonceReplayGuard {
    window_size: u64,
    max_seen: u64,
    bitmap: Vec<u64>,
    initialized: bool,
}

impl NonceReplayGuard {
    /// Creates a new replay guard with the specified window capacity (rounded up to 64-bit boundaries).
    pub fn new(window_size: usize) -> Self {
        let words = window_size.div_ceil(64);
        Self {
            window_size: (words * 64) as u64,
            max_seen: 0,
            bitmap: vec![0u64; words],
            initialized: false,
        }
    }

    /// Returns the highest nonce seen so far.
    pub fn highest_seen_nonce(&self) -> u64 {
        self.max_seen
    }

    /// Checks if a nonce has already been seen or is too old, without updating state.
    pub fn is_replayed(&self, nonce: u64) -> bool {
        if nonce == 0 {
            return true;
        }
        if !self.initialized {
            return false;
        }
        if nonce > self.max_seen {
            return false;
        }
        let diff = self.max_seen - nonce;
        if diff >= self.window_size {
            return true; // Too old
        }
        let word_idx = (diff / 64) as usize;
        let bit_idx = (diff % 64) as usize;
        (self.bitmap[word_idx] & (1u64 << bit_idx)) != 0
    }

    /// Verifies the nonce against the sliding window and marks it as observed.
    pub fn check_and_update(&mut self, nonce: u64) -> Result<(), ReplayProtectionError> {
        if nonce == 0 {
            return Err(ReplayProtectionError::ZeroNonceDisallowed);
        }

        if !self.initialized {
            self.max_seen = nonce;
            self.bitmap[0] = 1u64;
            self.initialized = true;
            return Ok(());
        }

        if nonce > self.max_seen {
            let diff = nonce - self.max_seen;
            if diff >= self.window_size {
                // Completely new window, reset bitmap
                self.bitmap.fill(0);
                self.bitmap[0] = 1u64;
            } else {
                // Shift bitmap right by `diff` bits
                let shift_words = (diff / 64) as usize;
                let shift_bits = (diff % 64) as usize;

                if shift_words > 0 {
                    for i in (shift_words..self.bitmap.len()).rev() {
                        self.bitmap[i] = self.bitmap[i - shift_words];
                    }
                    for i in 0..shift_words.min(self.bitmap.len()) {
                        self.bitmap[i] = 0;
                    }
                }

                if shift_bits > 0 {
                    let mut carry = 0u64;
                    for i in 0..self.bitmap.len() {
                        let next_carry = self.bitmap[i] >> (64 - shift_bits);
                        self.bitmap[i] = (self.bitmap[i] << shift_bits) | carry;
                        carry = next_carry;
                    }
                }

                self.bitmap[0] |= 1u64;
            }
            self.max_seen = nonce;
            Ok(())
        } else {
            let diff = self.max_seen - nonce;
            if diff >= self.window_size {
                return Err(ReplayProtectionError::TooOld {
                    nonce,
                    threshold: self.max_seen - self.window_size,
                });
            }

            let word_idx = (diff / 64) as usize;
            let bit_idx = (diff % 64) as usize;
            let mask = 1u64 << bit_idx;

            if (self.bitmap[word_idx] & mask) != 0 {
                return Err(ReplayProtectionError::AlreadySeen { nonce });
            }

            self.bitmap[word_idx] |= mask;
            Ok(())
        }
    }

    /// Clears all recorded nonces and resets window state.
    pub fn reset(&mut self) {
        self.max_seen = 0;
        self.bitmap.fill(0);
        self.initialized = false;
    }
}

// ============================================================================
// ENCRYPTED ENVELOPE STRUCT (PUBLIC API CONTRACT)
// ============================================================================

/// Fully encapsulated encrypted streaming envelope containing ciphertext,
/// wrapped DEK, key version, nonce, and authentication tag.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EncryptedEnvelope {
    /// Version identifier of the Master KEK used to wrap the inner DEK.
    pub key_version: u32,
    /// Unique 64-bit monotonic or randomized nonce for payload cipher streaming.
    pub nonce: u64,
    /// Inner DEK encrypted with Master KEK (32-byte payload + 8-byte SipHash MAC).
    pub wrapped_dek: Vec<u8>,
    /// Symmetrically encrypted telemetry payload bytes.
    pub ciphertext: Vec<u8>,
    /// 64-bit SipHash-2-4 authentication tag covering envelope metadata and payload.
    pub auth_tag: u64,
}

impl EncryptedEnvelope {
    /// Computes total wire size in bytes.
    pub fn total_size_bytes(&self) -> usize {
        4 + 8 + 4 + self.wrapped_dek.len() + 4 + self.ciphertext.len() + 8
    }

    /// Returns human-readable summary of the envelope.
    pub fn summary(&self) -> String {
        format!(
            "Envelope[v{}, nonce={}, dek_len={}, ct_len={}, tag=0x{:016x}]",
            self.key_version,
            self.nonce,
            self.wrapped_dek.len(),
            self.ciphertext.len(),
            self.auth_tag
        )
    }
}

// ============================================================================
// DEK WRAPPING & UNWRAPPING PRIMITIVES
// ============================================================================

/// Wraps a 256-bit DEK under a Master KEK using ChaCha20 encryption + SipHash-2-4 MAC.
pub fn wrap_dek(kek: &[u8; 32], dek: &[u8; 32], key_version: u32) -> Vec<u8> {
    let mut nonce = [0u8; 12];
    nonce[..4].copy_from_slice(&key_version.to_le_bytes());
    nonce[4..12].copy_from_slice(b"DEK_WRAP");

    let mut stream = ChaCha20Stream::new(*kek, nonce);
    let mut encrypted_dek = *dek;
    stream.apply_keystream(&mut encrypted_dek);

    let mac = SipHash24::mac(kek, &[&key_version.to_le_bytes(), &encrypted_dek]);

    let mut out = Vec::with_capacity(DEK_BYTES + 8);
    out.extend_from_slice(&encrypted_dek);
    out.extend_from_slice(&mac.to_le_bytes());
    out
}

/// Unwraps and validates an encrypted DEK using the specified Master KEK.
pub fn unwrap_dek(
    kek: &[u8; 32],
    wrapped: &[u8],
    key_version: u32,
) -> Result<[u8; 32], EnvelopeCryptoError> {
    if wrapped.len() != DEK_BYTES + 8 {
        return Err(EnvelopeCryptoError::CorruptedEnvelope(format!(
            "Wrapped DEK length mismatch: expected {}, got {}",
            DEK_BYTES + 8,
            wrapped.len()
        )));
    }

    let encrypted_dek = &wrapped[..DEK_BYTES];
    let expected_mac = u64::from_le_bytes([
        wrapped[DEK_BYTES],
        wrapped[DEK_BYTES + 1],
        wrapped[DEK_BYTES + 2],
        wrapped[DEK_BYTES + 3],
        wrapped[DEK_BYTES + 4],
        wrapped[DEK_BYTES + 5],
        wrapped[DEK_BYTES + 6],
        wrapped[DEK_BYTES + 7],
    ]);

    let calculated_mac = SipHash24::mac(kek, &[&key_version.to_le_bytes(), encrypted_dek]);
    if calculated_mac != expected_mac {
        return Err(EnvelopeCryptoError::AuthenticationFailed);
    }

    let mut nonce = [0u8; 12];
    nonce[..4].copy_from_slice(&key_version.to_le_bytes());
    nonce[4..12].copy_from_slice(b"DEK_WRAP");

    let mut stream = ChaCha20Stream::new(*kek, nonce);
    let mut dek = [0u8; 32];
    dek.copy_from_slice(encrypted_dek);
    stream.apply_keystream(&mut dek);

    Ok(dek)
}

/// Computes the envelope authentication tag over metadata, wrapped DEK, and ciphertext.
pub fn compute_envelope_tag(
    dek: &[u8; 32],
    key_version: u32,
    nonce: u64,
    wrapped_dek: &[u8],
    ciphertext: &[u8],
) -> u64 {
    SipHash24::mac(
        dek,
        &[
            &key_version.to_le_bytes(),
            &nonce.to_le_bytes(),
            wrapped_dek,
            ciphertext,
        ],
    )
}

// ============================================================================
// CONVERSION TRAIT FOR ERGONOMIC MASTER KEK INPUTS
// ============================================================================

/// Trait permitting `[u8; 32]`, `&[u8; 32]`, `&[u8]`, or `Vec<u8>` to be passed as Master KEK.
pub trait IntoMasterKek {
    fn into_master_kek(self) -> [u8; 32];
}

impl IntoMasterKek for [u8; 32] {
    fn into_master_kek(self) -> [u8; 32] {
        self
    }
}

impl IntoMasterKek for &[u8; 32] {
    fn into_master_kek(self) -> [u8; 32] {
        *self
    }
}

impl IntoMasterKek for &[u8] {
    fn into_master_kek(self) -> [u8; 32] {
        let mut key = [0u8; 32];
        let copy_len = self.len().min(32);
        key[..copy_len].copy_from_slice(&self[..copy_len]);
        key
    }
}

impl IntoMasterKek for Vec<u8> {
    fn into_master_kek(self) -> [u8; 32] {
        self.as_slice().into_master_kek()
    }
}

// ============================================================================
// ENVELOPE KEY MANAGER (PUBLIC API CONTRACT)
// ============================================================================

/// Production key manager handling DEK lifecycle, KEK rotations, envelope wrapping,
/// anti-replay tracking, and tenant isolation.
#[derive(Debug)]
pub struct EnvelopeKeyManager {
    master_keks: HashMap<u32, [u8; 32]>,
    active_version: u32,
    active_dek: [u8; 32],
    deriver: HkdfLikeDeriver,
    replay_guard: Mutex<NonceReplayGuard>,
    next_nonce: AtomicU64,
}

impl Default for EnvelopeKeyManager {
    fn default() -> Self {
        Self::new([0x42u8; 32])
    }
}

impl EnvelopeKeyManager {
    /// Creates a new key manager with an initial Master KEK (assigned version 1).
    pub fn new<K: IntoMasterKek>(master_kek: K) -> Self {
        let kek = master_kek.into_master_kek();
        let mut keks = HashMap::new();
        keks.insert(1, kek);

        // Derive initial active DEK from KEK
        let deriver = HkdfLikeDeriver::new();
        let initial_dek = HkdfLikeDeriver::expand(&kek, b"stream-engine:initial-active-dek:v1");

        Self {
            master_keks: keks,
            active_version: 1,
            active_dek: initial_dek,
            deriver,
            replay_guard: Mutex::new(NonceReplayGuard::new(DEFAULT_REPLAY_WINDOW_SIZE)),
            next_nonce: AtomicU64::new(1),
        }
    }

    /// Returns the currently active Master KEK version.
    pub fn active_version(&self) -> u32 {
        self.active_version
    }

    /// Returns a reference to the currently active DEK.
    pub fn active_dek(&self) -> &[u8; 32] {
        &self.active_dek
    }

    /// Rotates the internal DEK under the current Master KEK version.
    pub fn rotate_dek(&mut self) -> u32 {
        let current_kek = self
            .master_keks
            .get(&self.active_version)
            .expect("Active KEK must exist");
        let nonce_tag = self.next_nonce.fetch_add(1, Ordering::Relaxed);
        let info = format!(
            "stream-engine:dek-rotation:v{}:nonce{}",
            self.active_version, nonce_tag
        );
        self.active_dek = HkdfLikeDeriver::expand(current_kek, info.as_bytes());
        self.active_version
    }

    /// Rotates to a new Master KEK, incrementing the key version and deriving a fresh DEK.
    pub fn rotate_kek(&mut self, new_kek: [u8; 32]) -> u32 {
        self.active_version += 1;
        self.master_keks.insert(self.active_version, new_kek);
        self.rotate_dek();
        self.active_version
    }

    /// Registers a past or future Master KEK version explicitly into the repository.
    pub fn register_kek_version(&mut self, version: u32, kek: [u8; 32]) {
        self.master_keks.insert(version, kek);
    }

    /// Encrypts plaintext into a self-contained `EncryptedEnvelope` using the active DEK and KEK.
    pub fn encrypt(&self, plaintext: &[u8]) -> Result<EncryptedEnvelope, EnvelopeCryptoError> {
        let kek = self
            .master_keks
            .get(&self.active_version)
            .ok_or(EnvelopeCryptoError::KeyNotFound(self.active_version))?;

        let nonce = self.next_nonce.fetch_add(1, Ordering::Relaxed);
        let ciphertext = ChaCha20Stream::process(&self.active_dek, nonce, 0, plaintext);
        let wrapped_dek = wrap_dek(kek, &self.active_dek, self.active_version);
        let auth_tag = compute_envelope_tag(
            &self.active_dek,
            self.active_version,
            nonce,
            &wrapped_dek,
            &ciphertext,
        );

        Ok(EncryptedEnvelope {
            key_version: self.active_version,
            nonce,
            wrapped_dek,
            ciphertext,
            auth_tag,
        })
    }

    /// Encrypts plaintext under a tenant-specific isolated DEK.
    pub fn encrypt_with_tenant(
        &self,
        plaintext: &[u8],
        ctx: &TenantContext,
    ) -> Result<EncryptedEnvelope, EnvelopeCryptoError> {
        let kek = self
            .master_keks
            .get(&self.active_version)
            .ok_or(EnvelopeCryptoError::KeyNotFound(self.active_version))?;

        let tenant_dek = self.deriver.derive_tenant_dek(kek, ctx);
        let nonce = self.next_nonce.fetch_add(1, Ordering::Relaxed);
        let ciphertext = ChaCha20Stream::process(&tenant_dek, nonce, 0, plaintext);
        let wrapped_dek = wrap_dek(kek, &tenant_dek, self.active_version);
        let auth_tag = compute_envelope_tag(
            &tenant_dek,
            self.active_version,
            nonce,
            &wrapped_dek,
            &ciphertext,
        );

        Ok(EncryptedEnvelope {
            key_version: self.active_version,
            nonce,
            wrapped_dek,
            ciphertext,
            auth_tag,
        })
    }

    /// Decrypts an envelope, verifying unwrap integrity, envelope tag, and plaintext recovery.
    pub fn decrypt(&self, envelope: &EncryptedEnvelope) -> Result<Vec<u8>, EnvelopeCryptoError> {
        let kek = self
            .master_keks
            .get(&envelope.key_version)
            .ok_or(EnvelopeCryptoError::KeyNotFound(envelope.key_version))?;

        let dek = unwrap_dek(kek, &envelope.wrapped_dek, envelope.key_version)?;
        let expected_tag = compute_envelope_tag(
            &dek,
            envelope.key_version,
            envelope.nonce,
            &envelope.wrapped_dek,
            &envelope.ciphertext,
        );

        if expected_tag != envelope.auth_tag {
            return Err(EnvelopeCryptoError::AuthenticationFailed);
        }

        let plaintext = ChaCha20Stream::process(&dek, envelope.nonce, 0, &envelope.ciphertext);
        Ok(plaintext)
    }

    /// Decrypts an envelope with strict sliding-window anti-replay enforcement.
    pub fn decrypt_with_replay_check(
        &self,
        envelope: &EncryptedEnvelope,
    ) -> Result<Vec<u8>, EnvelopeCryptoError> {
        {
            // Lock envenenado (panic em outra thread) não deve derrubar a verificação de replay:
            // o estado da janela continua utilizável, então recuperamos o guard.
            let mut guard = self
                .replay_guard
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if let Err(err) = guard.check_and_update(envelope.nonce) {
                return Err(EnvelopeCryptoError::ReplayDetected(err.to_string()));
            }
        }
        self.decrypt(envelope)
    }

    /// Re-wraps an envelope's DEK under a new Master KEK version without decrypting or touching the ciphertext payload!
    pub fn rewrap_envelope_without_decrypting_payload(
        &self,
        envelope: &EncryptedEnvelope,
        target_version: u32,
    ) -> Result<EncryptedEnvelope, EnvelopeCryptoError> {
        let source_kek = self
            .master_keks
            .get(&envelope.key_version)
            .ok_or(EnvelopeCryptoError::KeyNotFound(envelope.key_version))?;

        let target_kek = self
            .master_keks
            .get(&target_version)
            .ok_or(EnvelopeCryptoError::KeyNotFound(target_version))?;

        // 1. Unwrap DEK using source KEK
        let dek = unwrap_dek(source_kek, &envelope.wrapped_dek, envelope.key_version)?;

        // 2. Verify incoming envelope authenticity
        let incoming_tag = compute_envelope_tag(
            &dek,
            envelope.key_version,
            envelope.nonce,
            &envelope.wrapped_dek,
            &envelope.ciphertext,
        );
        if incoming_tag != envelope.auth_tag {
            return Err(EnvelopeCryptoError::AuthenticationFailed);
        }

        // 3. Re-wrap DEK under target KEK
        let new_wrapped_dek = wrap_dek(target_kek, &dek, target_version);

        // 4. Compute new authentication tag over the new envelope header + existing ciphertext
        let new_auth_tag = compute_envelope_tag(
            &dek,
            target_version,
            envelope.nonce,
            &new_wrapped_dek,
            &envelope.ciphertext,
        );

        // 5. Construct and return new envelope, ciphertext is unmodified
        Ok(EncryptedEnvelope {
            key_version: target_version,
            nonce: envelope.nonce,
            wrapped_dek: new_wrapped_dek,
            ciphertext: envelope.ciphertext.clone(),
            auth_tag: new_auth_tag,
        })
    }

    /// Standalone functional re-wrapper operating directly with old and new KEK buffers.
    pub fn rewrap_with_keks(
        envelope: &EncryptedEnvelope,
        old_kek: &[u8; 32],
        new_kek: &[u8; 32],
        new_version: u32,
    ) -> Result<EncryptedEnvelope, EnvelopeCryptoError> {
        let dek = unwrap_dek(old_kek, &envelope.wrapped_dek, envelope.key_version)?;
        let expected_tag = compute_envelope_tag(
            &dek,
            envelope.key_version,
            envelope.nonce,
            &envelope.wrapped_dek,
            &envelope.ciphertext,
        );
        if expected_tag != envelope.auth_tag {
            return Err(EnvelopeCryptoError::AuthenticationFailed);
        }

        let new_wrapped_dek = wrap_dek(new_kek, &dek, new_version);
        let new_auth_tag = compute_envelope_tag(
            &dek,
            new_version,
            envelope.nonce,
            &new_wrapped_dek,
            &envelope.ciphertext,
        );

        Ok(EncryptedEnvelope {
            key_version: new_version,
            nonce: envelope.nonce,
            wrapped_dek: new_wrapped_dek,
            ciphertext: envelope.ciphertext.clone(),
            auth_tag: new_auth_tag,
        })
    }
}

// ============================================================================
// UNIT TESTS (14 THOROUGH INDUSTRIAL TEST SUITES)
// ============================================================================

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_chacha20_quarter_round_known_vector() {
        // RFC 8439 Section 2.1.1 known test vector
        let a = 0x1111_1111;
        let b = 0x0102_0304;
        let c = 0x9b8d_6f43;
        let d = 0x0123_4567;

        let (res_a, res_b, res_c, res_d) = quarter_round_values(a, b, c, d);

        assert_eq!(res_a, 0xea2a_92f4);
        // Official RFC 8439 section 2.1.1 output (the previous constants were wrong).
        assert_eq!(res_b, 0xcb1c_f8ce);
        assert_eq!(res_c, 0x4581_472e);
        assert_eq!(res_d, 0x5881_c4bb);
    }

    #[test]
    fn test_chacha20_block_generation_and_symmetry() {
        let key = [0x42u8; 32];
        let nonce = 123456789u64;
        let plaintext = b"Industrial streaming engine telemetry payload block 0";

        let ciphertext = ChaCha20Stream::process(&key, nonce, 0, plaintext);
        assert_ne!(&ciphertext[..], &plaintext[..]);
        assert_eq!(ciphertext.len(), plaintext.len());

        let decrypted = ChaCha20Stream::process(&key, nonce, 0, &ciphertext);
        assert_eq!(&decrypted[..], &plaintext[..]);
    }

    #[test]
    fn test_chacha20_keystream_xor_roundtrip() {
        let key = [0x37u8; 32];
        let nonce = [0x99u8; 12];
        let mut stream = ChaCha20Stream::new(key, nonce);

        let mut large_buffer = vec![0xabu8; 512]; // 8 full 64-byte blocks
        let original = large_buffer.clone();

        stream.apply_keystream(&mut large_buffer);
        assert_ne!(large_buffer, original);

        let mut stream_decrypt = ChaCha20Stream::new(key, nonce);
        stream_decrypt.apply_keystream(&mut large_buffer);
        assert_eq!(large_buffer, original);
    }

    #[test]
    fn test_chacha20_counter_advancement() {
        let key = [0x12u8; 32];
        let nonce = [0x34u8; 12];

        let mut s1 = ChaCha20Stream::new(key, nonce);
        let block0 = s1.generate_block();
        let block1 = s1.generate_block();
        assert_ne!(block0, block1);

        let mut s2 = ChaCha20Stream::new(key, nonce);
        s2.set_counter(1);
        let direct_block1 = s2.generate_block();
        assert_eq!(block1, direct_block1);
    }

    #[test]
    fn test_hkdf_deriver_deterministic() {
        let deriver = HkdfLikeDeriver::new();
        let base_kek = [0x88u8; 32];
        let ctx = TenantContext::new("tenant-alpha", "operator-main", 42);

        let dek1 = deriver.derive_tenant_dek(&base_kek, &ctx);
        let dek2 = deriver.derive_tenant_dek(&base_kek, &ctx);
        assert_eq!(dek1, dek2);
    }

    #[test]
    fn test_hkdf_tenant_isolation_different_tenants() {
        let deriver = HkdfLikeDeriver::new();
        let base_kek = [0x55u8; 32];
        let ctx_a = TenantContext::new("tenant-A", "operator-1", 100);
        let ctx_b = TenantContext::new("tenant-B", "operator-1", 100);

        let dek_a = deriver.derive_tenant_dek(&base_kek, &ctx_a);
        let dek_b = deriver.derive_tenant_dek(&base_kek, &ctx_b);
        assert_ne!(dek_a, dek_b);
    }

    #[test]
    fn test_hkdf_operator_and_epoch_isolation() {
        let deriver = HkdfLikeDeriver::new();
        let base_kek = [0x77u8; 32];
        let ctx_epoch1 = TenantContext::new("tenant-X", "operator-1", 1);
        let ctx_epoch2 = TenantContext::new("tenant-X", "operator-1", 2);
        let ctx_op2 = TenantContext::new("tenant-X", "operator-2", 1);

        let dek_e1 = deriver.derive_tenant_dek(&base_kek, &ctx_epoch1);
        let dek_e2 = deriver.derive_tenant_dek(&base_kek, &ctx_epoch2);
        let dek_op2 = deriver.derive_tenant_dek(&base_kek, &ctx_op2);

        assert_ne!(dek_e1, dek_e2);
        assert_ne!(dek_e1, dek_op2);
        assert_ne!(dek_e2, dek_op2);
    }

    #[test]
    fn test_envelope_encrypt_decrypt_roundtrip() {
        let kek = [0x66u8; 32];
        let manager = EnvelopeKeyManager::new(kek);
        let payload = b"Sensitive streaming metrics: {cpu_percent: 88.4, mem_mb: 4096}";

        let envelope = manager.encrypt(payload).expect("Encryption failed");
        assert_eq!(envelope.key_version, 1);
        assert_ne!(&envelope.ciphertext[..], payload);

        let recovered = manager.decrypt(&envelope).expect("Decryption failed");
        assert_eq!(&recovered[..], payload);
    }

    #[test]
    fn test_envelope_rewrap_without_touching_ciphertext() {
        let mut manager = EnvelopeKeyManager::new([0x11u8; 32]);
        let payload = b"High-frequency telemetry stream message that must not be re-encrypted";

        let env_v1 = manager.encrypt(payload).expect("Initial encryption");
        let original_ciphertext = env_v1.ciphertext.clone();

        // Rotate Master KEK to version 2
        let new_kek = [0x22u8; 32];
        let new_version = manager.rotate_kek(new_kek);
        assert_eq!(new_version, 2);

        // Re-wrap envelope v1 to v2 without decrypting ciphertext
        let env_v2 = manager
            .rewrap_envelope_without_decrypting_payload(&env_v1, 2)
            .expect("Re-wrapping must succeed");

        assert_eq!(env_v2.key_version, 2);
        assert_eq!(env_v2.nonce, env_v1.nonce);
        assert_eq!(env_v2.ciphertext, original_ciphertext); // Ciphertext untouched!
        assert_ne!(env_v2.wrapped_dek, env_v1.wrapped_dek); // Wrapped DEK updated
        assert_ne!(env_v2.auth_tag, env_v1.auth_tag); // Tag updated

        // Verify v2 envelope decrypts correctly
        let recovered = manager
            .decrypt(&env_v2)
            .expect("Decryption of re-wrapped envelope");
        assert_eq!(&recovered[..], payload);
    }

    #[test]
    fn test_envelope_tampered_ciphertext_detection() {
        let manager = EnvelopeKeyManager::new([0x33u8; 32]);
        let payload = b"Critical financial streaming audit event";

        let mut envelope = manager.encrypt(payload).expect("Encryption");
        envelope.ciphertext[4] ^= 0xff; // Tamper with 1 byte

        let result = manager.decrypt(&envelope);
        assert_eq!(result, Err(EnvelopeCryptoError::AuthenticationFailed));
    }

    #[test]
    fn test_envelope_tampered_wrapped_dek_detection() {
        let manager = EnvelopeKeyManager::new([0x44u8; 32]);
        let payload = b"Sensor temperature metrics telemetry";

        let mut envelope = manager.encrypt(payload).expect("Encryption");
        envelope.wrapped_dek[2] ^= 0xaa; // Tamper with wrapped DEK byte

        let result = manager.decrypt(&envelope);
        assert_eq!(result, Err(EnvelopeCryptoError::AuthenticationFailed));
    }

    #[test]
    fn test_nonce_replay_guard_sequential_and_in_order() {
        let mut guard = NonceReplayGuard::new(1024);

        for n in 1..=50u64 {
            assert!(
                guard.check_and_update(n).is_ok(),
                "Nonce {} should be accepted",
                n
            );
            assert_eq!(guard.highest_seen_nonce(), n);
        }
    }

    #[test]
    fn test_nonce_replay_guard_out_of_order_within_window() {
        let mut guard = NonceReplayGuard::new(1024);

        assert!(guard.check_and_update(100).is_ok());
        assert!(guard.check_and_update(95).is_ok());
        assert!(guard.check_and_update(98).is_ok());
        assert!(guard.check_and_update(105).is_ok());
        assert!(guard.check_and_update(102).is_ok());
        assert!(guard.check_and_update(90).is_ok());

        assert_eq!(guard.highest_seen_nonce(), 105);
    }

    #[test]
    fn test_nonce_replay_guard_duplicate_and_too_old_rejection() {
        let mut guard = NonceReplayGuard::new(128); // 128 nonces window

        assert!(guard.check_and_update(50).is_ok());
        // Duplicate rejection
        assert_eq!(
            guard.check_and_update(50),
            Err(ReplayProtectionError::AlreadySeen { nonce: 50 })
        );

        // Advance window to 250
        assert!(guard.check_and_update(250).is_ok());

        // Nonce 50 is now too old (250 - 128 = cutoff 122)
        assert!(matches!(
            guard.check_and_update(50),
            Err(ReplayProtectionError::TooOld { .. })
        ));

        // Zero nonce rejection
        assert_eq!(
            guard.check_and_update(0),
            Err(ReplayProtectionError::ZeroNonceDisallowed)
        );
    }
}
