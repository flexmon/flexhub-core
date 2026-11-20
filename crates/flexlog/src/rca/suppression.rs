//! Semantic Suppression Manager — Noise filtering with leaky bucket rate limiting.
//!
//! Rust port of `autonomous_rca.py::SuppressionManager`.
//!
//! Loads suppression vectors from a GCS-hosted JSON config, performs
//! vectorized cosine similarity against incoming anomaly embeddings,
//! and applies per-rule leaky bucket rate limiting.

use ahash::AHashMap as HashMap;
use std::sync::{Mutex, RwLock};
use object_store::ObjectStore;
use object_store::path::Path as ObjPath;
use tracing::{debug, info, warn, error};


/// Result of suppression evaluation.
#[derive(Debug, Clone, PartialEq)]
pub enum SuppressionResult {
    /// Not suppressed — process normally
    NotSuppressed,
    /// Suppressed by a matching rule
    Suppressed { rule_id: String, similarity: f32, reason: String },
    /// Suppression rule exceeded its rate limit — force-dispatch
    Breach { rule_id: String, reason: String },
}

/// A single suppression rule loaded from GCS JSON config.
#[derive(Debug, Clone)]
#[allow(dead_code)]
struct SuppressionRule {
    id: String,
    vector: Vec<f32>,
    normalized_vector: Vec<f32>,
    similarity_limit: f32,
    max_frequency_per_hr: usize,
}

/// Leaky bucket entry for frequency tracking.
#[derive(Debug)]
struct BucketEntry {
    timestamps: Vec<f64>, // unix seconds
}

/// Semantic suppression manager with GCS hot-reload.
///
/// Thread-safe: all mutable state is protected by interior locks.
/// - `rules` + `last_etag` use `RwLock` (written rarely by `sync()`, read by `evaluate()`)
/// - `buckets` uses `Mutex` (written per-spark in `evaluate()`)
#[allow(dead_code)]
pub struct SuppressionManager {
    bucket: String,
    config_path: String,
    rules: RwLock<Vec<SuppressionRule>>,
    buckets: Mutex<HashMap<String, BucketEntry>>,
    last_etag: Mutex<Option<String>>,
}

impl SuppressionManager {
    /// Create a new suppression manager.
    pub fn new(bucket: &str, config_prefix: &str) -> Self {
        Self {
            bucket: bucket.into(),
            config_path: config_prefix.into(),
            rules: RwLock::new(vec![]),
            buckets: Mutex::new(HashMap::new()),
            last_etag: Mutex::new(None),
        }
    }

    /// Sync suppression config from GCS (ETag-based hot-reload).
    ///
    /// Only re-downloads if the ETag has changed.
    /// Takes `&self` for thread-safe access through `Arc`.
    pub async fn sync(&self, store: &dyn ObjectStore) {
        let path = ObjPath::from(self.config_path.clone());

        // Check ETag via HEAD
        let meta = match store.head(&path).await {
            Ok(m) => m,
            Err(e) => {
                let msg = format!("{}", e);
                if msg.contains("404") || msg.contains("NotFound") {
                    // No suppression config — that's fine
                    debug!("No suppression config at {}", self.config_path);
                } else {
                    warn!("Failed to check suppression config: {}", e);
                }
                return;
            }
        };

        let etag = meta.e_tag.clone();
        {
            let current_etag = self.last_etag.lock().unwrap();
            if etag == *current_etag {
                debug!("Suppression config unchanged (ETag match)");
                return;
            }
        }

        // Download and parse
        match store.get(&path).await {
            Ok(result) => {
                match result.bytes().await {
                    Ok(bytes) => {
                        if let Err(e) = self.parse_config(&bytes) {
                            error!("Failed to parse suppression config: {}", e);
                        } else {
                            let mut current_etag = self.last_etag.lock().unwrap();
                            *current_etag = etag;
                        }
                    }
                    Err(e) => warn!("Failed to read suppression config bytes: {}", e),
                }
            }
            Err(e) => warn!("Failed to download suppression config: {}", e),
        }
    }

    /// Parse JSON suppression config.
    fn parse_config(&self, data: &[u8]) -> anyhow::Result<()> {
        let parsed: serde_json::Value = serde_json::from_slice(data)?;
        let suppression_arr = parsed
            .get("suppressions")
            .and_then(|s| s.as_array())
            .cloned()
            .unwrap_or_default();

        let mut rules = Vec::with_capacity(suppression_arr.len());

        for (i, entry) in suppression_arr.iter().enumerate() {
            let id = entry
                .get("id")
                .and_then(|v| v.as_str())
                .map(String::from)
                .unwrap_or_else(|| format!("sup_{}", i));

            let vector: Vec<f32> = entry
                .get("vector")
                .and_then(|v| v.as_array())
                .map(|arr| arr.iter().filter_map(|v| v.as_f64().map(|f| f as f32)).collect())
                .unwrap_or_default();

            if vector.is_empty() {
                continue;
            }

            // Normalize
            let norm: f32 = vector.iter().map(|x| x * x).sum::<f32>().sqrt();
            let normalized = if norm > f32::EPSILON {
                vector.iter().map(|x| x / norm).collect()
            } else {
                vector.clone()
            };

            let sim_limit = entry
                .get("similarity_limit")
                .and_then(|v| v.as_f64())
                .unwrap_or(0.95) as f32;

            let max_freq = entry
                .get("max_frequency_per_hr")
                .and_then(|v| v.as_u64())
                .unwrap_or(1000) as usize;

            rules.push(SuppressionRule {
                id,
                vector,
                normalized_vector: normalized,
                similarity_limit: sim_limit,
                max_frequency_per_hr: max_freq,
            });
        }

        info!("Loaded {} suppression vectors from GCS", rules.len());
        let mut current_rules = self.rules.write().unwrap();
        *current_rules = rules;
        Ok(())
    }

    /// Evaluate an anomaly embedding against suppression rules.
    ///
    /// Returns SuppressionResult indicating whether the anomaly should be
    /// suppressed, dispatched normally, or force-dispatched (breach).
    ///
    /// Thread-safe: acquires read lock on rules (non-blocking with concurrent
    /// evaluations) and mutex on leaky buckets (brief, per-spark).
    pub fn evaluate(&self, embedding: &[f32], now_secs: f64) -> SuppressionResult {
        let rules = self.rules.read().unwrap();

        if rules.is_empty() || embedding.is_empty() {
            return SuppressionResult::NotSuppressed;
        }

        // Normalize the input embedding
        let norm: f32 = embedding.iter().map(|x| x * x).sum::<f32>().sqrt();
        if norm < f32::EPSILON {
            return SuppressionResult::NotSuppressed;
        }
        let normalized: Vec<f32> = embedding.iter().map(|x| x / norm).collect();

        // Compute similarities against all rules
        let mut best_idx: Option<usize> = None;
        let mut best_sim: f32 = -1.0;

        for (i, rule) in rules.iter().enumerate() {
            let sim = dot_product(&normalized, &rule.normalized_vector);
            if sim > rule.similarity_limit && sim > best_sim {
                best_sim = sim;
                best_idx = Some(i);
            }
        }

        let idx = match best_idx {
            Some(i) => i,
            None => return SuppressionResult::NotSuppressed,
        };

        let rule = &rules[idx];
        let rule_id = rule.id.clone();
        let max_freq = rule.max_frequency_per_hr;
        drop(rules); // Release read lock before acquiring bucket mutex

        // Leaky bucket: count events in the last hour
        let mut buckets = self.buckets.lock().unwrap();
        let bucket = buckets
            .entry(rule_id.clone())
            .or_insert_with(|| BucketEntry {
                timestamps: Vec::new(),
            });

        // Prune old entries (> 1 hour)
        let cutoff = now_secs - 3600.0;
        bucket.timestamps.retain(|&t| t > cutoff);

        // Record this event
        bucket.timestamps.push(now_secs);
        let freq = bucket.timestamps.len();

        if freq >= max_freq {
            SuppressionResult::Breach {
                rule_id: rule_id.clone(),
                reason: format!(
                    "Suppression {} exceeded {}/hr limit!",
                    rule_id, max_freq
                ),
            }
        } else {
            SuppressionResult::Suppressed {
                rule_id: rule_id.clone(),
                similarity: best_sim,
                reason: format!(
                    "Silenced by suppression {} (sim: {:.3}, freq: {}/{})",
                    rule_id, best_sim, freq, max_freq
                ),
            }
        }
    }
}

/// Fast dot product (for normalized vectors, this IS cosine similarity).
fn dot_product(a: &[f32], b: &[f32]) -> f32 {
    a.iter().zip(b.iter()).map(|(x, y)| x * y).sum()
}

// ═══════════════════════════════════════════════════════════
// Tests — TDD
// ═══════════════════════════════════════════════════════════

#[cfg(test)]
mod tests {
    use super::*;

    fn make_manager_with_rules() -> SuppressionManager {
        let mgr = SuppressionManager::new("test-bucket", "config/suppressions.json");

        let config = serde_json::json!({
            "suppressions": [
                {
                    "id": "noisy-healthcheck",
                    "vector": [1.0, 0.0, 0.0],
                    "similarity_limit": 0.90,
                    "max_frequency_per_hr": 3
                },
                {
                    "id": "known-flap",
                    "vector": [0.0, 1.0, 0.0],
                    "similarity_limit": 0.95,
                    "max_frequency_per_hr": 5
                }
            ]
        });

        mgr.parse_config(config.to_string().as_bytes()).unwrap();
        mgr
    }

    #[test]
    fn test_matching_vector_suppressed() {
        let mgr = make_manager_with_rules();
        // Vector nearly identical to rule 0 (noisy-healthcheck)
        let embedding = vec![0.98, 0.01, 0.01];
        let result = mgr.evaluate(&embedding, 1000.0);
        assert!(
            matches!(result, SuppressionResult::Suppressed { .. }),
            "Should be suppressed by noisy-healthcheck rule"
        );
    }

    #[test]
    fn test_unrelated_vector_not_suppressed() {
        let mgr = make_manager_with_rules();
        // Orthogonal to both rules
        let embedding = vec![0.0, 0.0, 1.0];
        let result = mgr.evaluate(&embedding, 1000.0);
        assert_eq!(result, SuppressionResult::NotSuppressed);
    }

    #[test]
    fn test_leaky_bucket_within_limit() {
        let mgr = make_manager_with_rules();
        let embedding = vec![0.98, 0.01, 0.01];

        // First 2 events within limit (max_frequency_per_hr=3)
        let r1 = mgr.evaluate(&embedding, 1000.0);
        assert!(matches!(r1, SuppressionResult::Suppressed { .. }));

        let r2 = mgr.evaluate(&embedding, 1100.0);
        assert!(matches!(r2, SuppressionResult::Suppressed { .. }));
    }

    #[test]
    fn test_leaky_bucket_breach() {
        let mgr = make_manager_with_rules();
        let embedding = vec![0.98, 0.01, 0.01];

        // Hit the limit (max_frequency_per_hr=3)
        mgr.evaluate(&embedding, 1000.0);
        mgr.evaluate(&embedding, 1100.0);
        let r3 = mgr.evaluate(&embedding, 1200.0);
        assert!(
            matches!(r3, SuppressionResult::Breach { .. }),
            "Third event should breach the 3/hr limit"
        );
    }

    #[test]
    fn test_leaky_bucket_old_entries_pruned() {
        let mgr = make_manager_with_rules();
        let embedding = vec![0.98, 0.01, 0.01];

        // Two events at t=0
        mgr.evaluate(&embedding, 0.0);
        mgr.evaluate(&embedding, 100.0);

        // Event 1 hour later — the old entries should be pruned
        let r = mgr.evaluate(&embedding, 3700.0);
        assert!(
            matches!(r, SuppressionResult::Suppressed { .. }),
            "Old entries should be pruned, so this is within limit"
        );
    }

    #[test]
    fn test_empty_rules_not_suppressed() {
        let mgr = SuppressionManager::new("b", "c");
        let result = mgr.evaluate(&[1.0, 0.0, 0.0], 1000.0);
        assert_eq!(result, SuppressionResult::NotSuppressed);
    }

    #[test]
    fn test_empty_embedding_not_suppressed() {
        let mgr = make_manager_with_rules();
        let result = mgr.evaluate(&[], 1000.0);
        assert_eq!(result, SuppressionResult::NotSuppressed);
    }

    #[test]
    fn test_config_parse_valid() {
        let mgr = SuppressionManager::new("b", "c");
        let config = serde_json::json!({
            "suppressions": [{
                "id": "test",
                "vector": [1.0, 0.0, 0.0],
                "similarity_limit": 0.9,
                "max_frequency_per_hr": 10
            }]
        });
        mgr.parse_config(config.to_string().as_bytes()).unwrap();
        let rules = mgr.rules.read().unwrap();
        assert_eq!(rules.len(), 1);
        assert_eq!(rules[0].id, "test");
    }

    #[test]
    fn test_config_missing_suppressions_key() {
        let mgr = SuppressionManager::new("b", "c");
        mgr.parse_config(b"{}").unwrap();
        let rules = mgr.rules.read().unwrap();
        assert_eq!(rules.len(), 0, "Missing key → empty rules, no crash");
    }
}
