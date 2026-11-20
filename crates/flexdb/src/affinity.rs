//! Shard Affinity Routing & Consistent Hashing for Kubernetes Scale.
//!
//! When deploying FlexDB across multiple pods in Kubernetes, routing queries with
//! cache affinity ensures hot shards and indices stay concentrated in specific pod caches,
//! achieving >90% cache hit rates rather than scattering requests randomly across nodes.

use std::collections::{BTreeMap, BTreeSet};

/// Extract an affinity key from an incoming SQL query.
///
/// Looks for the target table name in `FROM <table_name>` and any `epoch` or date predicate.
/// Returns a string in the canonical format:
/// - `"{table}:{epoch_start}-{epoch_end}"` if an epoch BETWEEN/range clause is detected.
/// - `"{table}:{epoch_val}"` if an exact equality or `>=` clause is detected.
/// - `"{table}:all"` if no epoch predicate is found.
/// - `"default:all"` if no table can be parsed.
pub fn extract_affinity_key(sql: &str) -> String {
    // ASCII folding, deliberately — NOT `to_lowercase()`.
    //
    // Every byte offset found in this copy is used to slice `sql` itself, so
    // the two must stay byte-for-byte aligned. `to_lowercase()` is Unicode-aware
    // and does not preserve length: `İ` (U+0130, 2 bytes) folds to `i̇`
    // (U+0069 U+0307, 3 bytes), and `ẞ` folds the other way. One such character
    // before the FROM drifts the offset, and the slice below then either runs
    // past the end of `sql` or lands mid-character — both panic, on a string
    // that came straight from a user's query.
    //
    // `to_ascii_lowercase()` only maps A-Z and leaves every other byte alone, so
    // offsets stay valid. The keywords being matched are all ASCII, so this is
    // also the correct matching rule, not merely the safe one.
    let lower = sql.to_ascii_lowercase();

    // 1. Extract table name after "from "
    let table = if let Some(from_idx) = lower.find("from ") {
        let after_from = &sql[from_idx + 5..].trim_start();
        let end_idx = after_from.find(|c: char| c.is_whitespace() || c == ',' || c == ';' || c == '(' || c == ')')
            .unwrap_or(after_from.len());
        let raw_table = &after_from[..end_idx].trim().trim_matches(|c| c == '`' || c == '"');
        if raw_table.is_empty() {
            "default"
        } else {
            raw_table
        }
    } else {
        "default"
    };

    // 2. Look for epoch / time predicates in WHERE clause
    // Case A: "epoch between X and Y"
    if let Some(between_idx) = lower.find("epoch between ") {
        let after_between = &lower[between_idx + 14..].trim_start();
        if let Some(and_idx) = after_between.find(" and ") {
            let start_str = after_between[..and_idx].trim();
            let after_and = &after_between[and_idx + 5..].trim_start();
            let end_str_len = after_and.find(|c: char| !c.is_ascii_digit()).unwrap_or(after_and.len());
            let end_str = &after_and[..end_str_len].trim();

            if !start_str.is_empty() && !end_str.is_empty() {
                return format!("{}:{}-{}", table, start_str, end_str);
            }
        }
    }

    // Case B: "epoch >= X" or "epoch = X"
    if let Some(ge_idx) = lower.find("epoch >=") {
        let after_ge = &lower[ge_idx + 8..].trim_start();
        let end_len = after_ge.find(|c: char| !c.is_ascii_digit()).unwrap_or(after_ge.len());
        let val = &after_ge[..end_len].trim();
        if !val.is_empty() {
            return format!("{}:{}", table, val);
        }
    }

    if let Some(eq_idx) = lower.find("epoch =") {
        let after_eq = &lower[eq_idx + 7..].trim_start();
        let end_len = after_eq.find(|c: char| !c.is_ascii_digit()).unwrap_or(after_eq.len());
        let val = &after_eq[..end_len].trim();
        if !val.is_empty() {
            return format!("{}:{}", table, val);
        }
    }

    // Default: table level affinity
    format!("{}:all", table)
}

/// 64-bit FNV-1a hash.
fn fnv1a_hash_64(bytes: &[u8]) -> u64 {
    let mut hash = 0xcbf29ce484222325u64;
    for &byte in bytes {
        hash ^= byte as u64;
        hash = hash.wrapping_mul(0x100000001b3);
    }
    hash
}

/// A Consistent Hash Ring supporting virtual nodes for balanced distribution
/// and minimal shard churn when scaling pods up or down.
#[derive(Debug, Clone)]
pub struct ConsistentHashRing {
    vnodes_per_node: usize,
    ring: BTreeMap<u64, String>,
    nodes: BTreeSet<String>,
}

impl ConsistentHashRing {
    /// Create a new ring with a specified number of virtual nodes (replicas) per physical node.
    /// Recommended: 100-256 for smooth distribution.
    pub fn new(vnodes_per_node: usize) -> Self {
        Self {
            vnodes_per_node: vnodes_per_node.max(1),
            ring: BTreeMap::new(),
            nodes: BTreeSet::new(),
        }
    }

    /// Add a node to the ring (e.g., `"flexdb-pod-0"`).
    pub fn add_node(&mut self, node: &str) {
        if self.nodes.insert(node.to_string()) {
            for v in 0..self.vnodes_per_node {
                let vnode_key = format!("{}:{}", node, v);
                let hash = fnv1a_hash_64(vnode_key.as_bytes());
                self.ring.insert(hash, node.to_string());
            }
        }
    }

    /// Remove a node from the ring.
    pub fn remove_node(&mut self, node: &str) {
        if self.nodes.remove(node) {
            self.ring.retain(|_, v| v != node);
        }
    }

    /// Map a key (e.g. affinity key or shard path) to the responsible node.
    pub fn get_node(&self, key: &str) -> Option<&str> {
        if self.ring.is_empty() {
            return None;
        }
        let hash = fnv1a_hash_64(key.as_bytes());

        // Find the first vnode with hash >= key_hash (wrap around to start if none)
        let entry = self.ring.range(hash..).next().or_else(|| self.ring.iter().next());
        entry.map(|(_, node)| node.as_str())
    }

    /// Return all active physical nodes in the ring.
    pub fn nodes(&self) -> &BTreeSet<String> {
        &self.nodes
    }
}
