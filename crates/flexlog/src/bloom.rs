//! Bloom filter for per-shard message token membership.
//!
//! Generates a compact probabilistic data structure during batch building
//! that enables `CONTAINS` queries to skip entire shards that definitely
//! don't contain the search term — a lightweight alternative to full
//! inverted indexes.
//!
//! ## Algorithm
//!
//! - Tokenize messages: split on whitespace/punctuation, lowercase, min 3 chars
//! - Hash each token with k independent hash functions (double-hashing scheme)
//! - Set bits in a bit array of size m
//! - False positive rate ≈ (1 - e^(-kn/m))^k

use std::collections::hash_map::DefaultHasher;
use std::hash::{Hash, Hasher};

/// A Bloom filter for log message tokens.
#[derive(Debug, Clone)]
pub struct BloomFilter {
    /// Bit array.
    bits: Vec<u8>,
    /// Number of bits in the filter.
    num_bits: usize,
    /// Number of hash functions.
    num_hashes: u32,
    /// Number of inserted items.
    item_count: usize,
}

impl BloomFilter {
    /// Create a new Bloom filter sized for the expected number of items
    /// at the given false positive rate.
    ///
    /// # Arguments
    /// - `expected_items` — estimated number of unique tokens
    /// - `fp_rate` — desired false positive rate (e.g., 0.01 for 1%)
    pub fn new(expected_items: usize, fp_rate: f64) -> Self {
        let expected_items = expected_items.max(1);
        let fp_rate = fp_rate.max(1e-10).min(0.5);

        // Optimal number of bits: m = -n * ln(p) / (ln(2)^2)
        let num_bits = (-(expected_items as f64) * fp_rate.ln() / (2.0_f64.ln().powi(2)))
            .ceil() as usize;
        let num_bits = num_bits.max(64); // Minimum 64 bits

        // Optimal number of hash functions: k = (m/n) * ln(2)
        let num_hashes =
            ((num_bits as f64 / expected_items as f64) * 2.0_f64.ln()).ceil() as u32;
        let num_hashes = num_hashes.max(1).min(20);

        let byte_count = (num_bits + 7) / 8;

        Self {
            bits: vec![0u8; byte_count],
            num_bits,
            num_hashes,
            item_count: 0,
        }
    }

    /// Insert a token into the filter.
    pub fn insert(&mut self, token: &str) {
        let (h1, h2) = double_hash(token);
        for i in 0..self.num_hashes {
            let bit_idx = combined_hash(h1, h2, i, self.num_bits);
            self.set_bit(bit_idx);
        }
        self.item_count += 1;
    }

    /// Check if a token might be in the filter.
    ///
    /// Returns `true` if the token *might* be present (with false positive rate ≤ fp_rate).
    /// Returns `false` if the token is *definitely* not present.
    pub fn might_contain(&self, token: &str) -> bool {
        let (h1, h2) = double_hash(token);
        for i in 0..self.num_hashes {
            let bit_idx = combined_hash(h1, h2, i, self.num_bits);
            if !self.get_bit(bit_idx) {
                return false;
            }
        }
        true
    }

    /// Number of items inserted.
    pub fn item_count(&self) -> usize {
        self.item_count
    }

    /// Serialize the Bloom filter to bytes.
    ///
    /// Layout: [num_bits: u32 LE] [num_hashes: u32 LE] [item_count: u32 LE] [bit_array...]
    pub fn to_bytes(&self) -> Vec<u8> {
        let mut buf = Vec::with_capacity(12 + self.bits.len());
        buf.extend_from_slice(&(self.num_bits as u32).to_le_bytes());
        buf.extend_from_slice(&self.num_hashes.to_le_bytes());
        buf.extend_from_slice(&(self.item_count as u32).to_le_bytes());
        buf.extend_from_slice(&self.bits);
        buf
    }

    /// Deserialize a Bloom filter from bytes.
    pub fn from_bytes(data: &[u8]) -> Option<Self> {
        if data.len() < 12 {
            return None;
        }

        let num_bits = u32::from_le_bytes([data[0], data[1], data[2], data[3]]) as usize;
        let num_hashes = u32::from_le_bytes([data[4], data[5], data[6], data[7]]);
        let item_count = u32::from_le_bytes([data[8], data[9], data[10], data[11]]) as usize;

        let byte_count = (num_bits + 7) / 8;
        if data.len() < 12 + byte_count {
            return None;
        }

        let bits = data[12..12 + byte_count].to_vec();

        Some(Self {
            bits,
            num_bits,
            num_hashes,
            item_count,
        })
    }

    fn set_bit(&mut self, idx: usize) {
        let byte_idx = idx / 8;
        let bit_offset = idx % 8;
        if byte_idx < self.bits.len() {
            self.bits[byte_idx] |= 1 << bit_offset;
        }
    }

    fn get_bit(&self, idx: usize) -> bool {
        let byte_idx = idx / 8;
        let bit_offset = idx % 8;
        if byte_idx < self.bits.len() {
            (self.bits[byte_idx] >> bit_offset) & 1 == 1
        } else {
            false
        }
    }
}

/// Tokenize a log message into searchable terms.
///
/// Splits on whitespace and punctuation, lowercases, filters < 3 chars.
pub fn tokenize(message: &str) -> Vec<String> {
    message
        .split(|c: char| c.is_whitespace() || c.is_ascii_punctuation())
        .filter(|t| t.len() >= 3)
        .map(|t| t.to_lowercase())
        .collect()
}

/// Builder for constructing a Bloom filter from log messages.
pub struct BloomFilterBuilder {
    fp_rate: f64,
    tokens: std::collections::HashSet<String>,
}

impl BloomFilterBuilder {
    /// Create a new builder with the given false positive rate.
    pub fn new(fp_rate: f64) -> Self {
        Self {
            fp_rate,
            tokens: std::collections::HashSet::new(),
        }
    }

    /// Add all tokens from a message.
    pub fn add_message(&mut self, message: &str) {
        for token in tokenize(message) {
            self.tokens.insert(token);
        }
    }

    /// Number of unique tokens seen.
    pub fn unique_token_count(&self) -> usize {
        self.tokens.len()
    }

    /// Build the final Bloom filter.
    pub fn build(&self) -> BloomFilter {
        let mut filter = BloomFilter::new(self.tokens.len(), self.fp_rate);
        for token in &self.tokens {
            filter.insert(token);
        }
        filter
    }

    /// Reset for the next batch.
    pub fn reset(&mut self) {
        self.tokens.clear();
    }
}

/// Double hashing scheme for Bloom filter.
fn double_hash(item: &str) -> (u64, u64) {
    let mut h1 = DefaultHasher::new();
    item.hash(&mut h1);
    let hash1 = h1.finish();

    // Second hash: seed with a different value
    let mut h2 = DefaultHasher::new();
    hash1.hash(&mut h2);
    42u64.hash(&mut h2);
    let hash2 = h2.finish();

    (hash1, hash2)
}

/// Combined hash using double-hashing: h(i) = h1 + i * h2
fn combined_hash(h1: u64, h2: u64, i: u32, m: usize) -> usize {
    (h1.wrapping_add((i as u64).wrapping_mul(h2)) % m as u64) as usize
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_bloom_contains_known_token() {
        let mut filter = BloomFilter::new(100, 0.01);
        filter.insert("authentication");
        filter.insert("failed");
        filter.insert("connection");

        assert!(filter.might_contain("authentication"));
        assert!(filter.might_contain("failed"));
        assert!(filter.might_contain("connection"));
    }

    #[test]
    fn test_bloom_rejects_unknown_token() {
        let mut filter = BloomFilter::new(100, 0.01);

        // Insert 50 known tokens
        for i in 0..50 {
            filter.insert(&format!("token_{}", i));
        }

        // Test 1000 unknown tokens — count false positives
        let mut false_positives = 0;
        for i in 1000..2000 {
            if filter.might_contain(&format!("unknown_{}", i)) {
                false_positives += 1;
            }
        }

        // With 0.01 FP rate and 1000 tests, we expect ~10 false positives
        // Allow generous margin (up to 50) due to randomness
        assert!(
            false_positives < 50,
            "Too many false positives: {}/1000 (expected ~10 at 1% FP rate)",
            false_positives
        );
    }

    #[test]
    fn test_bloom_serialization_roundtrip() {
        let mut filter = BloomFilter::new(100, 0.01);
        filter.insert("hello");
        filter.insert("world");
        filter.insert("authentication");

        let bytes = filter.to_bytes();
        let restored = BloomFilter::from_bytes(&bytes).unwrap();

        assert!(restored.might_contain("hello"));
        assert!(restored.might_contain("world"));
        assert!(restored.might_contain("authentication"));
        assert_eq!(restored.item_count(), 3);
        assert_eq!(restored.num_bits, filter.num_bits);
        assert_eq!(restored.num_hashes, filter.num_hashes);
    }

    #[test]
    fn test_bloom_from_bytes_invalid() {
        assert!(BloomFilter::from_bytes(&[]).is_none());
        assert!(BloomFilter::from_bytes(&[0; 8]).is_none());
    }

    #[test]
    fn test_tokenize() {
        let tokens = tokenize("ERROR: authentication failed for user admin@example.com port 443");
        assert!(tokens.contains(&"error".to_string()));
        assert!(tokens.contains(&"authentication".to_string()));
        assert!(tokens.contains(&"failed".to_string()));
        assert!(tokens.contains(&"admin".to_string()));
        assert!(tokens.contains(&"example".to_string()));
        assert!(tokens.contains(&"port".to_string()));
        assert!(tokens.contains(&"443".to_string()));

        // "for" is only 3 chars — should be included
        assert!(tokens.contains(&"for".to_string()));
    }

    #[test]
    fn test_tokenize_filters_short() {
        let tokens = tokenize("a ab abc abcd");
        assert!(!tokens.contains(&"a".to_string()));
        assert!(!tokens.contains(&"ab".to_string()));
        assert!(tokens.contains(&"abc".to_string()));
        assert!(tokens.contains(&"abcd".to_string()));
    }

    #[test]
    fn test_bloom_builder() {
        let mut builder = BloomFilterBuilder::new(0.01);

        builder.add_message("ERROR: authentication failed for user admin");
        builder.add_message("ERROR: authentication failed for user bob");
        builder.add_message("INFO: connection established to 10.0.0.1");

        // "authentication" appears in 2 messages but is 1 unique token
        assert!(builder.unique_token_count() > 0);

        let filter = builder.build();
        assert!(filter.might_contain("authentication"));
        assert!(filter.might_contain("connection"));
        assert!(filter.might_contain("established"));
    }

    #[test]
    fn test_bloom_builder_reset() {
        let mut builder = BloomFilterBuilder::new(0.01);
        builder.add_message("hello world test");
        assert!(builder.unique_token_count() > 0);

        builder.reset();
        assert_eq!(builder.unique_token_count(), 0);
    }

    #[test]
    fn test_bloom_empty_filter() {
        let filter = BloomFilter::new(0, 0.01);
        assert!(!filter.might_contain("anything"));
        assert_eq!(filter.item_count(), 0);
    }
}
