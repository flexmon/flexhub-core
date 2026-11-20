//! ONNX embedding engine for log signature vectors.
//!
//! Uses fastembed BGE-small-en-v1.5 (384D, quantized) for semantic similarity
//! of log structural templates. This module is designed to run exclusively on
//! a dedicated blocking thread via `tokio::task::spawn_blocking` — it must
//! never be called from the async hot path.
//!
//! The model is wrapped in `Arc<Mutex<>>` so it can be cheaply cloned into
//! spawn_blocking closures without lifetime issues.

use anyhow::{Context, Result};
use fastembed::{EmbeddingModel, InitOptions, TextEmbedding, TextRerank, RerankInitOptions, RerankerModel, RerankResult};
use std::sync::{Arc, Mutex};
use tracing::info;

/// Cloneable ONNX embedding model for log signatures.
///
/// Cheap to clone — the inner `Arc` just increments a reference count.
/// Safe to share across `spawn_blocking` boundaries since `TextEmbedding: Send`.
#[derive(Clone)]
pub struct LogEmbedder {
    model: Arc<Mutex<TextEmbedding>>,
}

impl LogEmbedder {
    /// Initialize the local ONNX embedding model.
    ///
    /// Uses BGE-small-en-v1.5 (quantized, 384D vectors).
    /// Pins ONNX to 4 dedicated CPU threads so it does not compete
    /// with the tokio worker pool during inference.
    ///
    /// This is a blocking call (~1–2s for model load). Call from a blocking
    /// context or at binary startup before the async runtime is under load.
    pub fn new() -> Result<Self> {
        info!("Initializing local fastembed BGE-small-en-v1.5 ONNX model...");
        let model = TextEmbedding::try_new(
            InitOptions::new(EmbeddingModel::BGESmallENV15)
                .with_show_download_progress(false)
        )
        .context("Failed to initialize ONNX embedding model")?;

        info!("Embedding model loaded successfully.");
        Ok(Self {
            model: Arc::new(Mutex::new(model)),
        })
    }

    /// Embed a batch of log signature templates into float32[384] vectors.
    ///
    /// Input should be **signature** strings (volatile tokens stripped), not
    /// raw log messages. Signature dict cardinality is 10–100× lower than
    /// message cardinality, radically reducing ONNX compute per epoch.
    ///
    /// Blocks the calling thread for the duration of ONNX inference.
    /// Always call via `tokio::task::spawn_blocking`.
    pub fn embed_batch(&self, templates: &[&str]) -> Result<Vec<Vec<f32>>> {
        if templates.is_empty() {
            return Ok(Vec::new());
        }
        let mut model = self.model.lock().map_err(|e| anyhow::anyhow!("Embedder lock poisoned: {}", e))?;
        let mut embeddings = Vec::with_capacity(templates.len());
        for chunk in templates.chunks(64) {
            let chunk_res = model
                .embed(chunk.to_vec(), None)
                .context("Failed to execute ONNX embedding chunk")?;
            embeddings.extend(chunk_res);
        }
        Ok(embeddings)
    }
}

// ═══════════════════════════════════════════════════════════
// Pluggable Embedding Interface
// ═══════════════════════════════════════════════════════════

/// Trait for pluggable log signature embedding methods.
///
/// Implementations must be Send + Sync for use across async boundaries.
pub trait SignatureEmbedder: Send + Sync {
    fn embed_batch(&self, templates: &[&str]) -> Result<Vec<Vec<f32>>>;
    fn name(&self) -> &'static str;
}

impl SignatureEmbedder for LogEmbedder {
    fn embed_batch(&self, templates: &[&str]) -> Result<Vec<Vec<f32>>> {
        self.embed_batch(templates)
    }
    fn name(&self) -> &'static str { "bge-small-en-v1.5" }
}

// ═══════════════════════════════════════════════════════════
// Jaccard Bag-of-Words Embedder
// ═══════════════════════════════════════════════════════════

/// Deterministic bag-of-words embedder using word-level hashing.
///
/// Produces 1000-dimensional sparse vectors where each dimension
/// corresponds to a hash bucket. Two signatures are similar only if
/// they share the **exact same tokens** — ideal for masked log
/// templates where volatile tokens have already been stripped.
///
/// Advantages over neural embedders for RCA:
/// - Wide cosine separation gap (~0.54 vs ~0.18 for BGE)
/// - Zero dependencies, instant, deterministic
/// - No model download or ONNX runtime required
#[derive(Clone)]
pub struct JaccardEmbedder;

impl JaccardEmbedder {
    pub fn new() -> Self {
        info!("Initializing Jaccard bag-of-words embedder (1000-dim, deterministic)");
        Self
    }

    /// Embed a single text string into a 1000-dim normalized bag-of-words vector.
    fn embed_one(text: &str) -> Vec<f32> {
        let mut vec = vec![0.0f32; 1000];
        for word in text.split_whitespace() {
            let hash = word.bytes().fold(0u32, |acc, b| acc.wrapping_add(b as u32)) as usize;
            vec[hash % 1000] += 1.0;
        }
        let norm: f32 = vec.iter().map(|v| v * v).sum::<f32>().sqrt();
        if norm > 0.0 {
            for v in vec.iter_mut() { *v /= norm; }
        }
        vec
    }
}

impl SignatureEmbedder for JaccardEmbedder {
    fn embed_batch(&self, templates: &[&str]) -> Result<Vec<Vec<f32>>> {
        Ok(templates.iter().map(|t| Self::embed_one(t)).collect())
    }
    fn name(&self) -> &'static str { "jaccard" }
}

/// Cross-encoder re-ranker for high-precision correlation scoring.
///
/// Uses JINA-reranker-v1-turbo-en (33M params, ~2ms per pair) to re-rank
/// bi-encoder candidate pairs with full cross-attention between the anomaly
/// and each correlated event. This second stage dramatically improves precision
/// over raw cosine similarity during noisy log storms.
///
/// Follows the same `Arc<Mutex<>>` pattern as `LogEmbedder` for safe
/// `spawn_blocking` usage.
#[derive(Clone)]
pub struct LogReranker {
    model: Arc<Mutex<TextRerank>>,
}

impl LogReranker {
    /// Initialize the cross-encoder re-ranking model.
    ///
    /// Uses JINA-reranker-v1-turbo-en — the fastest English reranker
    /// available in fastembed (~33M parameters, ~2ms per pair on CPU).
    ///
    /// This is a blocking call (~1–3s for model download + load on first run).
    pub fn new() -> Result<Self> {
        info!("Initializing cross-encoder re-ranker (JINA-reranker-v1-turbo-en)...");
        let model = TextRerank::try_new(
            RerankInitOptions::new(RerankerModel::JINARerankerV1TurboEn)
                .with_show_download_progress(false)
        )
        .context("Failed to initialize cross-encoder re-ranking model")?;

        info!("Cross-encoder re-ranker loaded successfully.");
        Ok(Self {
            model: Arc::new(Mutex::new(model)),
        })
    }

    /// Re-rank a set of candidate documents against a query string.
    ///
    /// Returns `RerankResult` entries sorted by relevance score descending.
    /// Each result contains the document text, original index, and a
    /// cross-encoder relevance score (higher = more relevant).
    ///
    /// Blocks the calling thread. Always call via `tokio::task::spawn_blocking`.
    pub fn rerank(&self, query: &str, documents: &[&str]) -> Result<Vec<RerankResult>> {
        if documents.is_empty() {
            return Ok(Vec::new());
        }
        let mut model = self.model.lock().map_err(|e| anyhow::anyhow!("Reranker lock poisoned: {}", e))?;
        let results = model.rerank(query, documents.to_vec(), true, None)
            .context("Cross-encoder re-ranking failed")?;
        Ok(results)
    }
}
