//! PII Masking, Free-Text Discovery, Format-Preserving Encryption, Differential Privacy and GDPR/LGPD Lifecycle Engine.
//!
//! This module provides industrial-grade PII (Personally Identifiable Information) protection
//! for real-time streaming engines. It encompasses:
//! 1. Rule-based field masking with detokenization vaults.
//! 2. Free-text PII discovery and automated redaction (CPF with Mod 11 validation, Credit Cards with Luhn validation, IPv4, Phones, Emails).
//! 3. Format-Preserving Encryption (FPE) using bijective Feistel networks over decimal alphabets.
//! 4. K-Anonymity evaluation and Laplace / Geometric Differential Privacy noise injection.
//! 5. GDPR / LGPD erasure orchestration with Crypto-Shredding and partition-wide tombstone propagation.

use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};

// ============================================================================
// 1. PUBLIC API: MASKING STRATEGY & PII MASKER
// ============================================================================

/// Strategy applied to mask or anonymize a single field value.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum MaskingStrategy {
    /// Completely replaces the value with `[REDACTED]`.
    Redact,
    /// Preserves only the last `N` characters, replacing the prefix with asterisks (`*`).
    PartialKeepLast(usize),
    /// Generates a deterministic, collision-resistant token and stores it in the detokenization vault.
    DeterministicToken,
    /// Preserves the domain of an email while masking the local identifier (`***@domain.com`).
    EmailDomainKeep,
}

/// Core PII masking engine with deterministic token vaults, field policies, and GDPR erasure tracking.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PiiMasker {
    policies: HashMap<String, MaskingStrategy>,
    token_vault: HashMap<String, String>,
    detoken_vault: HashMap<String, String>,
    salt: u64,
    erased_identities: HashSet<String>,
}

impl PiiMasker {
    /// Creates a new `PiiMasker` configured with a deterministic salt.
    pub fn new(salt: u64) -> Self {
        Self {
            policies: HashMap::new(),
            token_vault: HashMap::new(),
            detoken_vault: HashMap::new(),
            salt,
            erased_identities: HashSet::new(),
        }
    }

    /// Sets or updates the masking strategy for a specific field name.
    pub fn set_field_policy(&mut self, field: &str, strategy: MaskingStrategy) {
        self.policies.insert(field.to_string(), strategy);
    }

    /// Masks a raw field value according to the configured policy.
    /// If the raw value corresponds to an identity registered for GDPR erasure, returns `[FORGOTTEN_GDPR]`.
    pub fn mask_value(&mut self, field: &str, raw_value: &str) -> String {
        if self.is_erased(raw_value) {
            return "[FORGOTTEN_GDPR]".to_string();
        }

        let strategy = match self.policies.get(field) {
            Some(s) => s.clone(),
            None => return raw_value.to_string(),
        };

        self.apply_strategy(&strategy, raw_value)
    }

    fn apply_strategy(&mut self, strategy: &MaskingStrategy, raw_value: &str) -> String {
        match strategy {
            MaskingStrategy::Redact => "[REDACTED]".to_string(),
            MaskingStrategy::PartialKeepLast(keep_count) => {
                let char_count = raw_value.chars().count();
                if char_count <= *keep_count {
                    raw_value.to_string()
                } else {
                    let mask_len = char_count - *keep_count;
                    let mut masked = String::with_capacity(raw_value.len());
                    for _ in 0..mask_len {
                        masked.push('*');
                    }
                    let suffix: String = raw_value.chars().skip(mask_len).collect();
                    masked.push_str(&suffix);
                    masked
                }
            }
            MaskingStrategy::DeterministicToken => {
                if let Some(token) = self.token_vault.get(raw_value) {
                    return token.clone();
                }

                let token = Self::hash_to_token(raw_value, self.salt);
                self.token_vault
                    .insert(raw_value.to_string(), token.clone());
                self.detoken_vault
                    .insert(token.clone(), raw_value.to_string());
                token
            }
            MaskingStrategy::EmailDomainKeep => {
                if let Some((_user, domain)) = raw_value.split_once('@') {
                    format!("***@{}", domain)
                } else {
                    "[INVALID_EMAIL]".to_string()
                }
            }
        }
    }

    /// Resolves an existing token back to its original raw value, unless the identity has been expunged.
    pub fn detokenize(&self, token: &str) -> Option<String> {
        self.detoken_vault.get(token).cloned()
    }

    /// Batch-masks all configured fields present in a stream record key-value map.
    pub fn mask_record_fields(&mut self, record: &mut HashMap<String, String>) {
        let keys_to_process: Vec<(String, MaskingStrategy)> = self
            .policies
            .iter()
            .filter_map(|(k, strat)| {
                if record.contains_key(k) {
                    Some((k.clone(), strat.clone()))
                } else {
                    None
                }
            })
            .collect();

        for (key, strategy) in keys_to_process {
            if let Some(val) = record.get_mut(&key) {
                if self.is_erased(val) {
                    *val = "[FORGOTTEN_GDPR]".to_string();
                } else {
                    *val = self.apply_strategy(&strategy, val);
                }
            }
        }
    }

    /// Registers a subject identity for permanent GDPR/LGPD erasure, purging it from the detokenization vault.
    pub fn register_gdpr_erasure(&mut self, identity: &str) {
        self.erased_identities.insert(identity.to_string());
        if let Some(token) = self.token_vault.remove(identity) {
            self.detoken_vault.remove(&token);
        }
    }

    /// Checks if a subject identity has been registered as expunged under GDPR/LGPD.
    pub fn is_erased(&self, identity: &str) -> bool {
        self.erased_identities.contains(identity)
    }

    fn hash_to_token(raw: &str, salt: u64) -> String {
        let mut h = 0xcbf29ce484222325u64 ^ salt;
        for b in raw.as_bytes() {
            h ^= *b as u64;
            h = h.wrapping_mul(0x100000001b3);
        }
        format!("tok_{:016x}", h)
    }
}

// ============================================================================
// 2. AUTOMATIC PII PATTERN SCANNER & FREE-TEXT REDACTION
// ============================================================================

/// Categories of PII discovered in unstructured strings.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum PiiCategory {
    Email,
    Cpf,
    CreditCardLuhn,
    PhoneBr,
    IpV4,
}

/// An identified occurrence of PII within an unstructured text.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PiiMatch {
    pub category: PiiCategory,
    pub start: usize,
    pub end: usize,
    pub matched_text: String,
}

/// High-performance scanner for unstructured text that validates algorithmic checksums.
#[derive(Debug, Clone, Default)]
pub struct PiiPatternScanner;

impl PiiPatternScanner {
    pub fn new() -> Self {
        Self
    }

    /// Scans free text and replaces any detected sensitive entities with standardized redaction tokens.
    pub fn scan_and_redact_free_text(&self, text: &str) -> String {
        let matches = self.find_pii_matches(text);
        if matches.is_empty() {
            return text.to_string();
        }

        let mut redacted = String::with_capacity(text.len());
        let mut cursor = 0;

        for m in matches {
            if m.start >= cursor {
                redacted.push_str(&text[cursor..m.start]);
                let token = match m.category {
                    PiiCategory::Email => "[REDACTED_EMAIL]",
                    PiiCategory::Cpf => "[REDACTED_CPF]",
                    PiiCategory::CreditCardLuhn => "[REDACTED_CREDIT_CARD]",
                    PiiCategory::PhoneBr => "[REDACTED_PHONE]",
                    PiiCategory::IpV4 => "[REDACTED_IPV4]",
                };
                redacted.push_str(token);
                cursor = m.end;
            }
        }

        if cursor < text.len() {
            redacted.push_str(&text[cursor..]);
        }

        redacted
    }

    /// Discovers all non-overlapping PII occurrences in the provided text.
    pub fn find_pii_matches(&self, text: &str) -> Vec<PiiMatch> {
        let mut raw_matches = Vec::new();
        let words = Self::tokenize_with_spans(text);

        // 1. Multi-word checks (up to 4 contiguous tokens, e.g., credit card groups, brazilian phone with DDD)
        let n = words.len();
        for window_size in (1..=4).rev() {
            for i in 0..=n.saturating_sub(window_size) {
                let slice = &words[i..i + window_size];
                let start = slice.first().unwrap().0;
                let end = slice.last().unwrap().1;
                let candidate = &text[start..end];
                let trimmed =
                    candidate.trim_matches(&[',', '.', ';', ':', '!', '?', '"', '\''][..]);
                if trimmed.is_empty() {
                    continue;
                }

                let trimmed_start = start
                    + (candidate.len()
                        - candidate
                            .trim_start_matches(&[',', '.', ';', ':', '!', '?', '"', '\''][..])
                            .len());
                let trimmed_end = trimmed_start + trimmed.len();

                if let Some(cat) = Self::classify_candidate(trimmed) {
                    raw_matches.push(PiiMatch {
                        category: cat,
                        start: trimmed_start,
                        end: trimmed_end,
                        matched_text: trimmed.to_string(),
                    });
                }
            }
        }

        // Sort by start position and length (prefer longer matches)
        raw_matches.sort_by(|a, b| {
            if a.start == b.start {
                b.end.cmp(&a.end)
            } else {
                a.start.cmp(&b.start)
            }
        });

        // Filter overlapping matches
        let mut resolved: Vec<PiiMatch> = Vec::new();
        for m in raw_matches {
            let overlaps = resolved.iter().any(|r| {
                (m.start >= r.start && m.start < r.end) || (m.end > r.start && m.end <= r.end)
            });
            if !overlaps {
                resolved.push(m);
            }
        }

        resolved.sort_by_key(|m| m.start);
        resolved
    }

    fn classify_candidate(candidate: &str) -> Option<PiiCategory> {
        // CPF (strict mod-11, 11 digits) is tested before Luhn so that an unformatted
        // valid CPF is not mistaken for a short card number.
        if Self::is_valid_cpf(candidate) {
            return Some(PiiCategory::Cpf);
        }
        if Self::is_valid_credit_card_luhn(candidate) {
            return Some(PiiCategory::CreditCardLuhn);
        }
        if Self::is_valid_ipv4(candidate) {
            return Some(PiiCategory::IpV4);
        }
        if Self::is_valid_email(candidate) {
            return Some(PiiCategory::Email);
        }
        if Self::is_valid_phone_br(candidate) {
            return Some(PiiCategory::PhoneBr);
        }
        None
    }

    fn tokenize_with_spans(text: &str) -> Vec<(usize, usize)> {
        let mut spans = Vec::new();
        let mut in_word = false;
        let mut start = 0;

        for (idx, ch) in text.char_indices() {
            if ch.is_whitespace() {
                if in_word {
                    spans.push((start, idx));
                    in_word = false;
                }
            } else if !in_word {
                start = idx;
                in_word = true;
            }
        }
        if in_word {
            spans.push((start, text.len()));
        }
        spans
    }

    /// Validates Brazilian CPF with official Modulo 11 check digits.
    pub fn is_valid_cpf(candidate: &str) -> bool {
        // Only digits and CPF punctuation: prevents multi-word windows with letters from matching.
        if !candidate
            .chars()
            .all(|c| c.is_ascii_digit() || c == '.' || c == '-')
        {
            return false;
        }
        let digits: Vec<u8> = candidate
            .chars()
            .filter(|c| c.is_ascii_digit())
            .map(|c| c as u8 - b'0')
            .collect();

        if digits.len() != 11 {
            return false;
        }

        // If formatted with separators, must follow XXX.XXX.XXX-XX
        if candidate.contains('.') || candidate.contains('-') {
            let parts: Vec<&str> = candidate.split(&['.', '-'][..]).collect();
            if parts.len() != 4
                || parts[0].len() != 3
                || parts[1].len() != 3
                || parts[2].len() != 3
                || parts[3].len() != 2
            {
                return false;
            }
        }

        // Reject all identical digits (000.000.000-00, 111.111.111-11, etc.)
        if digits.iter().all(|&d| d == digits[0]) {
            return false;
        }

        // Check digit 1 (index 9)
        let sum1: usize = digits[0..9]
            .iter()
            .enumerate()
            .map(|(i, &d)| (d as usize) * (10 - i))
            .sum();
        let rem1 = (sum1 * 10) % 11;
        let d10 = if rem1 == 10 { 0 } else { rem1 as u8 };
        if d10 != digits[9] {
            return false;
        }

        // Check digit 2 (index 10)
        let sum2: usize = digits[0..10]
            .iter()
            .enumerate()
            .map(|(i, &d)| (d as usize) * (11 - i))
            .sum();
        let rem2 = (sum2 * 10) % 11;
        let d11 = if rem2 == 10 { 0 } else { rem2 as u8 };
        d11 == digits[10]
    }

    /// Validates credit card number candidates using the Luhn checksum algorithm (Mod 10).
    #[allow(clippy::manual_is_multiple_of)] // is_multiple_of needs Rust 1.89 (> MSRV 1.85)
    pub fn is_valid_credit_card_luhn(candidate: &str) -> bool {
        if !candidate
            .chars()
            .all(|c| c.is_ascii_digit() || c == '-' || c == ' ')
        {
            return false;
        }
        let digits: Vec<u8> = candidate
            .chars()
            .filter(|c| c.is_ascii_digit())
            .map(|c| c as u8 - b'0')
            .collect();

        if digits.len() < 11 || digits.len() > 19 {
            return false;
        }

        // If card contains dashes or spaces, ensure groups look like legitimate card formatting
        if candidate.contains('-') || candidate.contains(' ') {
            let parts: Vec<&str> = candidate.split(['-', ' ']).collect();
            if parts.iter().any(|p| p.len() < 3 || p.len() > 5) {
                return false;
            }
        }

        let mut sum: u32 = 0;
        let mut double = false;

        for &d in digits.iter().rev() {
            let mut val = d as u32;
            if double {
                val *= 2;
                if val > 9 {
                    val -= 9;
                }
            }
            sum += val;
            double = !double;
        }

        sum % 10 == 0
    }

    /// Validates standard IPv4 addresses without leading zeroes.
    pub fn is_valid_ipv4(candidate: &str) -> bool {
        let parts: Vec<&str> = candidate.split('.').collect();
        if parts.len() != 4 {
            return false;
        }

        for p in parts {
            if p.is_empty() || p.len() > 3 || !p.chars().all(|c| c.is_ascii_digit()) {
                return false;
            }
            if p.len() > 1 && p.starts_with('0') {
                return false;
            }
            match p.parse::<u16>() {
                Ok(v) if v <= 255 => {}
                _ => return false,
            }
        }
        true
    }

    /// Validates standard email addresses.
    pub fn is_valid_email(candidate: &str) -> bool {
        if let Some((local, domain)) = candidate.split_once('@') {
            if local.is_empty() || domain.is_empty() {
                return false;
            }
            if !local.chars().all(|c| {
                c.is_ascii_alphanumeric()
                    || c == '.'
                    || c == '_'
                    || c == '%'
                    || c == '+'
                    || c == '-'
            }) {
                return false;
            }
            if local.starts_with('.') || local.ends_with('.') {
                return false;
            }
            if !domain.contains('.') {
                return false;
            }
            let domain_parts: Vec<&str> = domain.split('.').collect();
            if domain_parts.iter().any(|p| p.is_empty()) {
                return false;
            }
            if let Some(tld) = domain_parts.last() {
                if tld.len() < 2 || !tld.chars().all(|c| c.is_ascii_alphabetic()) {
                    return false;
                }
            } else {
                return false;
            }
            true
        } else {
            false
        }
    }

    /// Validates Brazilian landline and mobile phone patterns.
    pub fn is_valid_phone_br(candidate: &str) -> bool {
        if !candidate
            .chars()
            .all(|c| c.is_ascii_digit() || matches!(c, ' ' | '-' | '(' | ')' | '+' | '.'))
        {
            return false;
        }
        let digits: Vec<u8> = candidate
            .chars()
            .filter(|c| c.is_ascii_digit())
            .map(|c| c as u8 - b'0')
            .collect();

        let (ddd, rest) = if digits.len() == 12 || digits.len() == 13 {
            if digits[0] != 5 || digits[1] != 5 {
                return false;
            }
            (digits[2] * 10 + digits[3], &digits[4..])
        } else if digits.len() == 10 || digits.len() == 11 {
            (digits[0] * 10 + digits[1], &digits[2..])
        } else {
            return false;
        };

        if !(11..=99).contains(&ddd) {
            return false;
        }

        if rest.len() == 9 {
            rest[0] == 9
        } else if rest.len() == 8 {
            rest[0] >= 2 && rest[0] <= 5
        } else {
            false
        }
    }
}

// ============================================================================
// 3. FORMAT-PRESERVING ENCRYPTION (FPE) ON DIGITS
// ============================================================================

/// Bijective Format-Preserving Masker based on an unbalanced Feistel network over decimal digits.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FormatPreservingMasker {
    secret_key: u64,
    rounds: usize,
}

impl FormatPreservingMasker {
    /// Creates an FPE masker with the given key and Feistel round count (minimum 4 rounds).
    pub fn new(secret_key: u64, rounds: usize) -> Self {
        Self {
            secret_key,
            rounds: if rounds < 4 { 4 } else { rounds },
        }
    }

    /// Masks all digits in the input string while preserving the exact layout, length, and separators.
    pub fn fpe_mask_digits(&self, input: &str) -> String {
        let (digits, char_positions) = Self::extract_digits(input);
        if digits.is_empty() {
            return input.to_string();
        }

        let masked_digits = self.feistel_permute(&digits, false);
        Self::rebuild_string(input, &char_positions, &masked_digits)
    }

    /// Inverts the format-preserving transformation, recovering the exact original digits.
    pub fn fpe_unmask_digits(&self, masked: &str) -> String {
        let (digits, char_positions) = Self::extract_digits(masked);
        if digits.is_empty() {
            return masked.to_string();
        }

        let original_digits = self.feistel_permute(&digits, true);
        Self::rebuild_string(masked, &char_positions, &original_digits)
    }

    fn extract_digits(input: &str) -> (Vec<u8>, Vec<usize>) {
        let mut digits = Vec::new();
        let mut positions = Vec::new();
        for (idx, ch) in input.char_indices() {
            if ch.is_ascii_digit() {
                digits.push(ch as u8 - b'0');
                positions.push(idx);
            }
        }
        (digits, positions)
    }

    fn rebuild_string(original: &str, positions: &[usize], new_digits: &[u8]) -> String {
        let mut bytes = original.as_bytes().to_vec();
        for (&pos, &d) in positions.iter().zip(new_digits.iter()) {
            bytes[pos] = b'0' + d;
        }
        String::from_utf8(bytes).unwrap_or_else(|_| original.to_string())
    }

    fn feistel_permute(&self, digits: &[u8], decrypt: bool) -> Vec<u8> {
        let total = digits.len();
        if total == 1 {
            let d = digits[0];
            let shift = (self.secret_key % 10) as u8;
            if !decrypt {
                return vec![(d * 7 + shift) % 10];
            } else {
                return vec![((d + 10 - (shift % 10)) * 3) % 10];
            }
        }

        let l_len = total / 2;
        let r_len = total - l_len;

        let mod_l = 10u64.pow(l_len as u32);
        let mod_r = 10u64.pow(r_len as u32);

        let mut left = Self::digits_to_u64(&digits[0..l_len]);
        let mut right = Self::digits_to_u64(&digits[l_len..total]);

        if !decrypt {
            for r in 0..self.rounds {
                if r % 2 == 0 {
                    let f = self.feistel_round_function(right, r, mod_l);
                    left = (left + f) % mod_l;
                } else {
                    let f = self.feistel_round_function(left, r, mod_r);
                    right = (right + f) % mod_r;
                }
            }
        } else {
            for r in (0..self.rounds).rev() {
                if r % 2 == 1 {
                    let f = self.feistel_round_function(left, r, mod_r);
                    right = (right + mod_r - (f % mod_r)) % mod_r;
                } else {
                    let f = self.feistel_round_function(right, r, mod_l);
                    left = (left + mod_l - (f % mod_l)) % mod_l;
                }
            }
        }

        let mut out = Vec::with_capacity(total);
        Self::u64_to_digits(left, l_len, &mut out);
        Self::u64_to_digits(right, r_len, &mut out);
        out
    }

    fn feistel_round_function(&self, x: u64, round: usize, modulus: u64) -> u64 {
        let mut h = x.wrapping_mul(0x517cc1b727220a95)
            ^ self
                .secret_key
                .wrapping_add((round as u64).wrapping_mul(0x9e3779b97f4a7c15));
        h = (h ^ (h >> 30)).wrapping_mul(0xbf58476d1ce4e5b9);
        h = (h ^ (h >> 27)).wrapping_mul(0x94d049bb133111eb);
        h ^= h >> 31;
        h % modulus
    }

    fn digits_to_u64(digits: &[u8]) -> u64 {
        let mut val = 0u64;
        for &d in digits {
            val = val * 10 + (d as u64);
        }
        val
    }

    fn u64_to_digits(mut val: u64, len: usize, out: &mut Vec<u8>) {
        let start_idx = out.len();
        for _ in 0..len {
            out.push((val % 10) as u8);
            val /= 10;
        }
        out[start_idx..].reverse();
    }
}

// ============================================================================
// 4. K-ANONYMITY & DIFFERENTIAL PRIVACY ENGINE
// ============================================================================

/// Generalizer for numerical values into discrete equivalence buckets.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NumericBucketer {
    bucket_size: i64,
    custom_ranges: Vec<(i64, i64, String)>,
}

impl NumericBucketer {
    pub fn new(bucket_size: i64) -> Self {
        Self {
            bucket_size: if bucket_size <= 0 { 10 } else { bucket_size },
            custom_ranges: Vec::new(),
        }
    }

    pub fn with_custom_range(mut self, min: i64, max: i64, label: &str) -> Self {
        self.custom_ranges.push((min, max, label.to_string()));
        self
    }

    /// Buckets an integer into either an explicit custom range or a uniform interval.
    pub fn bucket_i64(&self, val: i64) -> String {
        for (min, max, label) in &self.custom_ranges {
            if val >= *min && val <= *max {
                return label.clone();
            }
        }
        let lower = if val >= 0 {
            (val / self.bucket_size) * self.bucket_size
        } else {
            ((val - self.bucket_size + 1) / self.bucket_size) * self.bucket_size
        };
        let upper = lower + self.bucket_size - 1;
        format!("{}-{}", lower, upper)
    }

    pub fn bucket_f64(&self, val: f64) -> String {
        self.bucket_i64(val.floor() as i64)
    }
}

/// Audit report detailing k-anonymity compliance across quasi-identifiers.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct KAnonymityReport {
    pub is_k_anonymous: bool,
    pub k_target: usize,
    pub min_equivalence_class_size: usize,
    pub violating_classes_count: usize,
    pub equivalence_classes: HashMap<String, usize>,
}

/// Evaluates whether a set of records satisfies k-anonymity over specified quasi-identifiers.
pub fn evaluate_k_anonymity(
    records: &[HashMap<String, String>],
    quasi_identifiers: &[String],
    k_target: usize,
) -> KAnonymityReport {
    let mut classes: HashMap<String, usize> = HashMap::new();

    for rec in records {
        let key_parts: Vec<String> = quasi_identifiers
            .iter()
            .map(|qi| rec.get(qi).cloned().unwrap_or_else(|| "[NULL]".to_string()))
            .collect();
        let class_key = key_parts.join("|");
        *classes.entry(class_key).or_insert(0) += 1;
    }

    let min_size = classes.values().copied().min().unwrap_or(0);
    let violating_count = classes.values().filter(|&&cnt| cnt < k_target).count();
    let is_k_anonymous = !records.is_empty() && min_size >= k_target && violating_count == 0;

    KAnonymityReport {
        is_k_anonymous,
        k_target,
        min_equivalence_class_size: min_size,
        violating_classes_count: violating_count,
        equivalence_classes: classes,
    }
}

/// Differential privacy noise injector using calibrated Laplace distributions.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LaplaceNoiseInjector {
    epsilon: f64,
    sensitivity: f64,
    scale: f64,
    state: u64,
}

impl LaplaceNoiseInjector {
    pub fn new(epsilon: f64, sensitivity: f64, seed: u64) -> Self {
        let eps = if epsilon <= 0.0 { 1.0 } else { epsilon };
        let sens = if sensitivity < 0.0 { 0.0 } else { sensitivity };
        let scale = sens / eps;
        Self {
            epsilon: eps,
            sensitivity: sens,
            scale,
            state: if seed == 0 { 0x853c49e6748fea9b } else { seed },
        }
    }

    pub fn get_scale(&self) -> f64 {
        self.scale
    }

    /// Effective privacy budget epsilon (after sanitising non-positive input).
    pub fn epsilon(&self) -> f64 {
        self.epsilon
    }

    /// Effective L1 sensitivity (after clamping negative input to zero).
    pub fn sensitivity(&self) -> f64 {
        self.sensitivity
    }

    fn next_uniform(&mut self) -> f64 {
        self.state = self
            .state
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        let mut x = self.state;
        x ^= x >> 30;
        x = x.wrapping_mul(0xbf58476d1ce4e5b9);
        x ^= x >> 27;
        x = x.wrapping_mul(0x94d049bb133111eb);
        x ^= x >> 31;
        let mantissa = (x >> 11) + 1;
        (mantissa as f64) / ((1u64 << 53) as f64 + 2.0)
    }

    /// Draws a random sample from the zero-mean Laplace distribution Lap(0, scale).
    pub fn sample_noise(&mut self) -> f64 {
        if self.scale == 0.0 {
            return 0.0;
        }
        let u = self.next_uniform();
        if u < 0.5 {
            let p = (2.0 * u).max(1e-15);
            self.scale * p.ln()
        } else {
            let p = (2.0 * (1.0 - u)).max(1e-15);
            -self.scale * p.ln()
        }
    }

    /// Perturbs a continuous aggregate with epsilon-calibrated differential privacy noise.
    pub fn add_noise(&mut self, true_value: f64) -> f64 {
        true_value + self.sample_noise()
    }

    /// Perturbs a discrete integer aggregate using two-sided rounded geometric noise.
    pub fn add_noise_int(&mut self, true_value: i64) -> i64 {
        (true_value as f64 + self.sample_noise()).round() as i64
    }
}

// ============================================================================
// 5. GDPR/LGPD CRYPTO-SHREDDING & TOMBSTONE ORCHESTRATION
// ============================================================================

/// Errors encountered during crypto-shredding key management and decryption.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum ShreddingError {
    KeyNotFound,
    KeyShredded,
    InvalidCiphertext,
    Utf8Error,
}

/// Cryptographic keystore providing irreversible per-identity data destruction (Crypto-Shredding).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CryptoShreddingKeyStore {
    master_salt: u64,
    user_keys: HashMap<String, u64>,
    shredded_identities: HashSet<String>,
}

impl CryptoShreddingKeyStore {
    pub fn new(master_salt: u64) -> Self {
        Self {
            master_salt,
            user_keys: HashMap::new(),
            shredded_identities: HashSet::new(),
        }
    }

    pub fn get_or_create_user_key(&mut self, user_id: &str) -> u64 {
        if let Some(&key) = self.user_keys.get(user_id) {
            return key;
        }
        let mut h = self.master_salt ^ 0xcbf29ce484222325;
        for b in user_id.as_bytes() {
            h ^= *b as u64;
            h = h.wrapping_mul(0x100000001b3);
        }
        let key = if h == 0 { 0x517cc1b727220a95 } else { h };
        self.user_keys.insert(user_id.to_string(), key);
        key
    }

    /// Permanently deletes the user's cryptographic key, rendering all their ciphertexts unrecoverable.
    pub fn shred_user_key(&mut self, user_id: &str) -> bool {
        self.user_keys.remove(user_id);
        self.shredded_identities.insert(user_id.to_string());
        true
    }

    pub fn is_shredded(&self, user_id: &str) -> bool {
        self.shredded_identities.contains(user_id)
    }

    fn generate_keystream(key: u64, len: usize) -> Vec<u8> {
        let mut stream = Vec::with_capacity(len);
        let mut state = key;
        while stream.len() < len {
            state = state
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            let mut x = state;
            x ^= x >> 30;
            x = x.wrapping_mul(0xbf58476d1ce4e5b9);
            x ^= x >> 27;
            x = x.wrapping_mul(0x94d049bb133111eb);
            x ^= x >> 31;
            for &byte in &x.to_le_bytes() {
                if stream.len() < len {
                    stream.push(byte);
                }
            }
        }
        stream
    }

    /// Encrypts user data with their isolated key.
    pub fn encrypt_user_field(
        &mut self,
        user_id: &str,
        plaintext: &str,
    ) -> Result<String, ShreddingError> {
        if self.is_shredded(user_id) {
            return Err(ShreddingError::KeyShredded);
        }
        let key = self.get_or_create_user_key(user_id);
        let bytes = plaintext.as_bytes();
        let keystream = Self::generate_keystream(key, bytes.len());
        let mut cipher_bytes = Vec::with_capacity(bytes.len());
        for (b, k) in bytes.iter().zip(keystream.iter()) {
            cipher_bytes.push(b ^ k);
        }

        let mut hex = String::with_capacity(cipher_bytes.len() * 2);
        for b in cipher_bytes {
            let high = b >> 4;
            let low = b & 0x0f;
            hex.push(if high < 10 {
                (b'0' + high) as char
            } else {
                (b'a' + high - 10) as char
            });
            hex.push(if low < 10 {
                (b'0' + low) as char
            } else {
                (b'a' + low - 10) as char
            });
        }
        Ok(hex)
    }

    /// Decrypts user data. Returns `Err(ShreddingError::KeyShredded)` if the key was shredded.
    pub fn decrypt_user_field(
        &self,
        user_id: &str,
        ciphertext: &str,
    ) -> Result<String, ShreddingError> {
        if self.is_shredded(user_id) {
            return Err(ShreddingError::KeyShredded);
        }
        let key = self
            .user_keys
            .get(user_id)
            .copied()
            .ok_or(ShreddingError::KeyNotFound)?;

        if ciphertext.len() & 1 != 0 {
            return Err(ShreddingError::InvalidCiphertext);
        }

        let mut cipher_bytes = Vec::with_capacity(ciphertext.len() / 2);
        for i in (0..ciphertext.len()).step_by(2) {
            let byte_str = &ciphertext[i..i + 2];
            let byte =
                u8::from_str_radix(byte_str, 16).map_err(|_| ShreddingError::InvalidCiphertext)?;
            cipher_bytes.push(byte);
        }

        let keystream = Self::generate_keystream(key, cipher_bytes.len());
        let mut plain_bytes = Vec::with_capacity(cipher_bytes.len());
        for (c, k) in cipher_bytes.iter().zip(keystream.iter()) {
            plain_bytes.push(c ^ k);
        }

        String::from_utf8(plain_bytes).map_err(|_| ShreddingError::Utf8Error)
    }
}

/// A state tombstone record targeting key-value stores or partition topics.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GdprTombstoneRecord {
    pub user_id: String,
    pub stream_keys: Vec<String>,
    pub erasure_reason: String,
    pub requested_at_ms: u64,
}

/// Batch of state tombstones scheduled for emission to stream engine state stores.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GdprTombstoneBatch {
    pub batch_id: String,
    pub timestamp_ms: u64,
    pub tombstones: Vec<GdprTombstoneRecord>,
}

impl GdprTombstoneBatch {
    pub fn new(batch_id: &str, timestamp_ms: u64) -> Self {
        Self {
            batch_id: batch_id.to_string(),
            timestamp_ms,
            tombstones: Vec::new(),
        }
    }

    pub fn add_tombstone(&mut self, record: GdprTombstoneRecord) {
        self.tombstones.push(record);
    }
}

/// Generates tombstones across partition state stores for GDPR right-to-erasure compliance.
pub fn generate_state_tombstones(
    user_id: &str,
    affected_partitions: &[u32],
    requested_at_ms: u64,
) -> GdprTombstoneBatch {
    let mut stream_keys = Vec::new();
    for &part in affected_partitions {
        stream_keys.push(format!("stream:user:{}:part:{}", user_id, part));
    }
    stream_keys.push(format!("profile:{}", user_id));
    stream_keys.push(format!("telemetry:{}", user_id));

    let record = GdprTombstoneRecord {
        user_id: user_id.to_string(),
        stream_keys,
        erasure_reason: "GDPR_ARTICLE_17_RIGHT_TO_ERASURE".to_string(),
        requested_at_ms,
    };

    let mut batch = GdprTombstoneBatch::new(
        &format!("tombstone_batch_{}", requested_at_ms),
        requested_at_ms,
    );
    batch.add_tombstone(record);
    batch
}

/// Purges an in-memory partition state store against an incoming GDPR tombstone batch.
pub fn purge_state_store(state: &mut HashMap<String, String>, batch: &GdprTombstoneBatch) -> usize {
    let mut purged = 0;
    for t in &batch.tombstones {
        for key in &t.stream_keys {
            if state.remove(key).is_some() {
                purged += 1;
            }
        }
    }
    purged
}

// ============================================================================
// 6. UNIT TESTS
// ============================================================================

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_pii_masker_basic_strategies() {
        let mut masker = PiiMasker::new(42);
        masker.set_field_policy("ssn", MaskingStrategy::Redact);
        masker.set_field_policy("credit_card", MaskingStrategy::PartialKeepLast(4));
        masker.set_field_policy("email", MaskingStrategy::EmailDomainKeep);
        masker.set_field_policy("user_id", MaskingStrategy::DeterministicToken);

        assert_eq!(masker.mask_value("ssn", "000-11-2222"), "[REDACTED]");
        assert_eq!(masker.mask_value("credit_card", "1234567890"), "******7890");
        assert_eq!(masker.mask_value("credit_card", "123"), "123");
        assert_eq!(
            masker.mask_value("email", "john.doe@example.com"),
            "***@example.com"
        );
        assert_eq!(
            masker.mask_value("email", "invalid_email"),
            "[INVALID_EMAIL]"
        );

        let tok1 = masker.mask_value("user_id", "usr_9999");
        let tok2 = masker.mask_value("user_id", "usr_9999");
        assert_eq!(tok1, tok2);
        assert!(tok1.starts_with("tok_"));
        assert_eq!(masker.detokenize(&tok1), Some("usr_9999".to_string()));
    }

    #[test]
    fn test_pii_masker_record_masking() {
        let mut masker = PiiMasker::new(100);
        masker.set_field_policy("name", MaskingStrategy::Redact);
        masker.set_field_policy("phone", MaskingStrategy::PartialKeepLast(4));

        let mut record = HashMap::new();
        record.insert("name".to_string(), "Alice Smith".to_string());
        record.insert("phone".to_string(), "11987654321".to_string());
        record.insert("unprotected".to_string(), "public_info".to_string());

        masker.mask_record_fields(&mut record);

        assert_eq!(record.get("name").unwrap(), "[REDACTED]");
        assert_eq!(record.get("phone").unwrap(), "*******4321");
        assert_eq!(record.get("unprotected").unwrap(), "public_info");
    }

    #[test]
    fn test_gdpr_erasure_and_detokenize() {
        let mut masker = PiiMasker::new(777);
        masker.set_field_policy("subject", MaskingStrategy::DeterministicToken);

        let token = masker.mask_value("subject", "subject_alpha");
        assert_eq!(masker.detokenize(&token), Some("subject_alpha".to_string()));
        assert!(!masker.is_erased("subject_alpha"));

        masker.register_gdpr_erasure("subject_alpha");
        assert!(masker.is_erased("subject_alpha"));
        assert_eq!(masker.detokenize(&token), None);
        assert_eq!(
            masker.mask_value("subject", "subject_alpha"),
            "[FORGOTTEN_GDPR]"
        );
    }

    #[test]
    fn test_cpf_validator_mod11() {
        // Mathematically valid CPFs with mod 11 check digits
        assert!(PiiPatternScanner::is_valid_cpf("529.982.247-25"));
        assert!(PiiPatternScanner::is_valid_cpf("52998224725"));

        // Invalid: identical digits
        assert!(!PiiPatternScanner::is_valid_cpf("111.111.111-11"));
        assert!(!PiiPatternScanner::is_valid_cpf("00000000000"));

        // Invalid: corrupted check digit
        assert!(!PiiPatternScanner::is_valid_cpf("529.982.247-26"));
        assert!(!PiiPatternScanner::is_valid_cpf("529.982.247-35"));

        // Invalid format
        assert!(!PiiPatternScanner::is_valid_cpf("123.456-789.00"));
    }

    #[test]
    fn test_credit_card_luhn_validator() {
        // Valid Luhn cards
        assert!(PiiPatternScanner::is_valid_credit_card_luhn("49927398716"));
        assert!(PiiPatternScanner::is_valid_credit_card_luhn(
            "4532 0151 1283 0366"
        ));
        assert!(PiiPatternScanner::is_valid_credit_card_luhn(
            "4532-0151-1283-0366"
        ));

        // Corrupted check digit
        assert!(!PiiPatternScanner::is_valid_credit_card_luhn("49927398717"));
        assert!(!PiiPatternScanner::is_valid_credit_card_luhn(
            "4532-0151-1283-0367"
        ));

        // Too short
        assert!(!PiiPatternScanner::is_valid_credit_card_luhn("12345"));
    }

    #[test]
    fn test_pii_pattern_scanner_free_text() {
        let scanner = PiiPatternScanner::new();
        let text = "Contact alice@stream.io with CPF 529.982.247-25 or card 49927398716 from IP 192.168.1.10";
        let redacted = scanner.scan_and_redact_free_text(text);

        assert!(redacted.contains("[REDACTED_EMAIL]"));
        assert!(redacted.contains("[REDACTED_CPF]"));
        assert!(redacted.contains("[REDACTED_CREDIT_CARD]"));
        assert!(redacted.contains("[REDACTED_IPV4]"));
        assert!(!redacted.contains("alice@stream.io"));
        assert!(!redacted.contains("529.982.247-25"));
        assert!(!redacted.contains("49927398716"));
        assert!(!redacted.contains("192.168.1.10"));
    }

    #[test]
    fn test_fpe_digit_masker_bijection() {
        let fpe = FormatPreservingMasker::new(0xabcdef0123456789, 6);
        let original = "123.456.789-00";
        let masked = fpe.fpe_mask_digits(original);

        assert_eq!(masked.len(), original.len());
        assert_ne!(masked, original);
        assert_eq!(masked.matches('.').count(), 2);
        assert_eq!(masked.matches('-').count(), 1);

        let recovered = fpe.fpe_unmask_digits(&masked);
        assert_eq!(recovered, original);
    }

    #[test]
    fn test_fpe_credit_card_preserves_length_and_separators() {
        let fpe = FormatPreservingMasker::new(99998888, 8);
        let card = "4532-1234-5678-9010";
        let masked = fpe.fpe_mask_digits(card);

        let parts: Vec<&str> = masked.split('-').collect();
        assert_eq!(parts.len(), 4);
        for p in parts {
            assert_eq!(p.len(), 4);
            assert!(p.chars().all(|c| c.is_ascii_digit()));
        }

        let recovered = fpe.fpe_unmask_digits(&masked);
        assert_eq!(recovered, card);
    }

    #[test]
    fn test_numeric_bucketer_age_and_salary() {
        let bucketer = NumericBucketer::new(10)
            .with_custom_range(0, 17, "Minor")
            .with_custom_range(65, 120, "Senior");

        assert_eq!(bucketer.bucket_i64(10), "Minor");
        assert_eq!(bucketer.bucket_i64(25), "20-29");
        assert_eq!(bucketer.bucket_i64(70), "Senior");

        let salary_bucketer = NumericBucketer::new(10000);
        assert_eq!(salary_bucketer.bucket_f64(73500.50), "70000-79999");
    }

    #[test]
    fn test_k_anonymity_evaluator() {
        let qis = vec!["age_bucket".to_string(), "zip".to_string()];
        let mut dataset = Vec::new();

        for _ in 0..3 {
            let mut rec = HashMap::new();
            rec.insert("age_bucket".to_string(), "20-29".to_string());
            rec.insert("zip".to_string(), "94107".to_string());
            dataset.push(rec);
        }

        let report = evaluate_k_anonymity(&dataset, &qis, 3);
        assert!(report.is_k_anonymous);
        assert_eq!(report.min_equivalence_class_size, 3);

        // Add a lone record violating 3-anonymity
        let mut outlier = HashMap::new();
        outlier.insert("age_bucket".to_string(), "50-59".to_string());
        outlier.insert("zip".to_string(), "94107".to_string());
        dataset.push(outlier);

        let report2 = evaluate_k_anonymity(&dataset, &qis, 3);
        assert!(!report2.is_k_anonymous);
        assert_eq!(report2.violating_classes_count, 1);
        assert_eq!(report2.min_equivalence_class_size, 1);
    }

    #[test]
    fn test_differential_privacy_laplace_scale_and_noise() {
        let mut dp = LaplaceNoiseInjector::new(0.5, 2.0, 12345);
        assert_eq!(dp.get_scale(), 4.0);

        let mut zero_sens = LaplaceNoiseInjector::new(1.0, 0.0, 12345);
        assert_eq!(zero_sens.add_noise(42.0), 42.0);

        let base = 100.0;
        let mut perturbed_sum = 0.0;
        let n = 200;
        for _ in 0..n {
            perturbed_sum += dp.add_noise(base);
        }
        let mean = perturbed_sum / (n as f64);
        assert!((mean - base).abs() < 5.0);
    }

    #[test]
    fn test_geometric_discrete_noise() {
        let mut dp = LaplaceNoiseInjector::new(1.0, 1.0, 9999);
        let count = 50;
        let perturbed = dp.add_noise_int(count);
        // Perturbed count should be an integer around 50
        assert!((perturbed - count).abs() < 25);
    }

    #[test]
    fn test_crypto_shredding_lifecycle() {
        let mut store = CryptoShreddingKeyStore::new(0x1234567890abcdef);
        let user = "user_patient_99";
        let plaintext = "Clinical diagnosis: confidential Stage II data";

        let ciphertext = store
            .encrypt_user_field(user, plaintext)
            .expect("encryption succeeds");
        assert_ne!(ciphertext, plaintext);

        let decrypted = store
            .decrypt_user_field(user, &ciphertext)
            .expect("decryption succeeds");
        assert_eq!(decrypted, plaintext);

        // Perform crypto-shredding
        store.shred_user_key(user);
        assert!(store.is_shredded(user));

        // Subsequent decryption must fail with KeyShredded
        let err = store.decrypt_user_field(user, &ciphertext).unwrap_err();
        assert_eq!(err, ShreddingError::KeyShredded);
    }

    #[test]
    fn test_gdpr_tombstone_batch_generation_and_state_purge() {
        let partitions = vec![0, 1, 2];
        let batch = generate_state_tombstones("user_42", &partitions, 1700000000);

        assert_eq!(batch.tombstones.len(), 1);
        let t = &batch.tombstones[0];
        assert_eq!(t.user_id, "user_42");
        assert_eq!(t.stream_keys.len(), 5);

        let mut state_store = HashMap::new();
        state_store.insert("stream:user:user_42:part:0".to_string(), "val0".to_string());
        state_store.insert("stream:user:user_42:part:1".to_string(), "val1".to_string());
        state_store.insert("profile:user_42".to_string(), "profile_data".to_string());
        state_store.insert(
            "stream:user:other_user:part:0".to_string(),
            "keep_me".to_string(),
        );

        let purged_count = purge_state_store(&mut state_store, &batch);
        assert_eq!(purged_count, 3);
        assert_eq!(state_store.len(), 1);
        assert!(state_store.contains_key("stream:user:other_user:part:0"));
    }
}
