//! RCA Vector Engine — In-process cosine similarity for FlexLog embeddings.
//!
//! Rust port of `rca-agent/app/rca_vector_engine.py`.
//!
//! Key design:
//! - Dictionary-level optimization: compute similarity once per unique template,
//!   then map back to N rows via index lookups
//! - SIMD-friendly vectorized math via iterator chains
//! - Dynamic ONNX embedding generation replacing the removed pre-computed embedding column

use arrow::array::*;
use arrow::array::types::{UInt8Type, UInt16Type, UInt32Type, UInt64Type};
use arrow::record_batch::RecordBatch;
use ahash::AHashMap;
use tracing::{debug, warn};

/// Compute cosine similarity between two vectors.
pub fn cosine_similarity(a: &[f32], b: &[f32]) -> f32 {
    debug_assert_eq!(a.len(), b.len(), "Dimension mismatch");
    if a.is_empty() {
        return 0.0;
    }

    let mut dot: f32 = 0.0;
    let mut norm_a: f32 = 0.0;
    let mut norm_b: f32 = 0.0;

    for i in 0..a.len() {
        dot += a[i] * b[i];
        norm_a += a[i] * a[i];
        norm_b += b[i] * b[i];
    }

    let denom = norm_a.sqrt() * norm_b.sqrt();
    if denom < f32::EPSILON {
        return 0.0;
    }
    dot / denom
}

/// Compute cosine similarity between a matrix of embeddings and a target vector.
pub fn cosine_similarity_matrix(embeddings: &[Vec<f32>], target: &[f32]) -> Vec<f32> {
    embeddings
        .iter()
        .map(|emb| cosine_similarity(emb, target))
        .collect()
}

/// Extract unique message templates and their dynamically generated embedding vectors from a batch.
pub fn extract_unique_embeddings(
    batch: &RecordBatch,
    embedder: &dyn crate::embed::SignatureEmbedder,
) -> (Vec<String>, Vec<Vec<f32>>) {
    let schema = batch.schema();

    let msg_idx = match schema.index_of("message") {
        Ok(i) => i,
        Err(_) => {
            warn!("No 'message' column in batch");
            return (vec![], vec![]);
        }
    };
    // Fetch signature column, defaulting to mapping over message if missing
    let sig_idx = schema.index_of("signature").ok();
    let sev_idx = schema.index_of("severity").expect("Missing severity column in RecordBatch");

    let msg_col = batch.column(msg_idx);
    let sig_col = sig_idx.map(|i| batch.column(i));
    let sev_col = batch.column(sev_idx).as_any().downcast_ref::<UInt8Array>().expect("Severity column is not UInt8");

    let msg_ext = StringExtractor::new(msg_col.as_ref());
    let sig_ext = sig_col.as_ref().map(|c| StringExtractor::new(c.as_ref())).unwrap_or(StringExtractor::None);

    let mut seen_msgs: AHashMap<String, String> = AHashMap::new();

    for row in 0..batch.num_rows() {
        let severity = sev_col.value(row);
        if severity > 3 {
            continue;
        }

        let msg = msg_ext.extract(row);
        let msg = match msg {
            Some(m) => std::borrow::Cow::Owned(super::profiler::clean_json_envelope(m)),
            None => continue,
        };

        if super::anomaly::is_self_event(&msg) {
            continue;
        }

        if seen_msgs.contains_key(msg.as_ref()) {
            continue;
        }

        // Strip syslog envelope + extract semantic body (e.g. FortiGate payload)
        // BEFORE embedding, so device-specific tokens (devname, devid) are removed.
        // This ensures hosts with identical errors but different device IDs
        // produce identical embeddings and cosine scores.
        let sig_raw = sig_ext.extract(row).unwrap_or_else(|| msg.as_ref());
        let cleaned = super::profiler::clean_json_envelope(sig_raw);
        let stripped = super::profiler::strip_and_extract(&cleaned);
        seen_msgs.insert(msg.into_owned(), stripped);
    }

    if seen_msgs.is_empty() {
        return (vec![], vec![]);
    }

    let mut unique_sigs = std::collections::HashSet::new();
    for sig in seen_msgs.values() {
        if !sig.is_empty() {
            unique_sigs.insert(sig.clone());
        }
    }

    let sig_list: Vec<String> = unique_sigs.into_iter().collect();
    let sig_refs: Vec<&str> = sig_list.iter().map(|s| s.as_str()).collect();

    let emb_vectors = if sig_refs.is_empty() {
        Vec::new()
    } else {
        embedder.embed_batch(&sig_refs).unwrap_or_default()
    };

    // R-4 Performance Fix: Build lookup map by consuming sig_list and
    // emb_vectors directly (into_iter = move, no clone). Then consume
    // the map when building output to avoid a second clone.
    let mut sig_to_emb: AHashMap<String, Vec<f32>> = AHashMap::with_capacity(sig_list.len());
    for (sig, emb) in sig_list.into_iter().zip(emb_vectors.into_iter()) {
        sig_to_emb.insert(sig, emb);
    }

    let mut messages = Vec::with_capacity(seen_msgs.len());
    let mut embeddings = Vec::with_capacity(seen_msgs.len());

    for (_, sig) in seen_msgs {
        let embedding = sig_to_emb.get(&sig).cloned().unwrap_or_else(|| vec![0.0; 384]);
        messages.push(sig);
        embeddings.push(embedding);
    }

    (messages, embeddings)
}

/// Find log events semantically correlated with a target anomaly embedding.
pub fn find_correlated_events(
    batch: &RecordBatch,
    target_embedding: &[f32],
    threshold: f32,
    limit: usize,
    unique_messages: &[String],
    unique_embeddings: &[Vec<f32>],
    topology_map: &AHashMap<String, crate::rca::topology::TopologyNode>,
    allowed_domain: Option<&crate::rca::topology::DomainType>,
    spark_host: Option<&str>,
    max_hops: Option<usize>,
) -> RecordBatch {
    if unique_messages.is_empty() {
        debug!("No embeddings found in batch — returning empty result");
        return empty_correlated_batch();
    }

    debug!(
        "Vector engine: {} rows → {} unique templates",
        batch.num_rows(),
        unique_messages.len()
    );

    let scores = cosine_similarity_matrix(unique_embeddings, target_embedding);

    let score_map: AHashMap<&str, f32> = unique_messages
        .iter()
        .zip(scores.iter())
        .map(|(msg, score)| (msg.as_str(), *score))
        .collect();

    let schema = batch.schema();
    let msg_idx = schema.index_of("message").unwrap();
    let msg_col = batch.column(msg_idx);

    let msg_ext = StringExtractor::new(msg_col.as_ref());

    let sig_col = schema.index_of("signature").ok().map(|i| batch.column(i));
    let sig_ext = sig_col.map(|c| StringExtractor::new(c.as_ref())).unwrap_or(StringExtractor::None);

    let mut matches: Vec<(usize, f32)> = Vec::with_capacity(batch.num_rows());

    let host_idx = schema.index_of("host").unwrap_or(0); // Assuming host is present, default to 0 if safe fallback needed
    let host_col = batch.column(host_idx);
    let host_ext = StringExtractor::new(host_col.as_ref());

    let sev_idx = schema.index_of("severity").unwrap_or(0);
    let _sev_col = batch.column(sev_idx).as_any().downcast_ref::<arrow::array::UInt8Array>().expect("Severity column is not UInt8");

    let undirected_topo = if spark_host.is_some() && max_hops.is_some() {
        Some(crate::rca::math::build_undirected_topo(topology_map))
    } else {
        None
    };

    for row in 0..batch.num_rows() {
        // Apply the same strip_and_extract as extract_unique_embeddings
        // so the score_map key matches the stripped representation.
        let sig_raw = sig_ext.extract(row)
            .or_else(|| msg_ext.extract(row))
            .unwrap_or_default();
        let cleaned = super::profiler::clean_json_envelope(sig_raw);
        let signature = Some(super::profiler::strip_and_extract(&cleaned));

        if let Some(sig) = signature {
            if let Some(&score) = score_map.get(sig.as_str()) {
                if score > threshold {
                    let mut keep = true;
                    // Strict physical domain isolation
                    if let (Some(req_domain), Some(host_val)) = (allowed_domain, host_ext.extract(row)) {
                        if let Some(node) = topology_map.get(host_val) {
                            if node.domain != *req_domain {
                                println!("DEBUG: keep=false because domain {:?} != {:?}", node.domain, req_domain);
                                keep = false;
                            }
                        } else {
                            println!("DEBUG: keep=false because host {} not in topology", host_val);
                            keep = false;
                        }
                    } else {
                        if allowed_domain.is_some() {
                            println!("DEBUG: allowed_domain is some, but host_val is none!");
                        }
                    }

                    if keep {
                        if let (Some(spark), Some(hops), Some(undirected)) = (spark_host, max_hops, &undirected_topo) {
                            if let Some(host_val) = host_ext.extract(row) {
                                let distance = crate::rca::math::min_hop_distance(
                                    &[host_val.to_string()],
                                    &[spark.to_string()],
                                    undirected,
                                    hops,
                                );
                                if distance.is_none() {
                                    keep = false;
                                }
                            }
                        }
                    }
                    
                    if keep {
                        matches.push((row, score));
                    }
                }
            }
        }
    }

    matches.sort_by(|a, b| b.1.partial_cmp(&a.1).unwrap_or(std::cmp::Ordering::Equal));
    matches.truncate(limit);

    if matches.is_empty() {
        return empty_correlated_batch();
    }

    build_correlated_batch(batch, &matches)
}

// ─── Internal Helpers ───

pub enum StringExtractor<'a> {
    Dict8(&'a DictionaryArray<UInt8Type>, &'a StringArray),
    Dict16(&'a DictionaryArray<UInt16Type>, &'a StringArray),
    Dict32(&'a DictionaryArray<UInt32Type>, &'a StringArray),
    Dict64(&'a DictionaryArray<UInt64Type>, &'a StringArray),
    Plain(&'a StringArray),
    Large(&'a LargeStringArray),
    None,
}

impl<'a> StringExtractor<'a> {
    pub fn new(col: &'a dyn Array) -> Self {
        if let Some(dict) = col.as_any().downcast_ref::<DictionaryArray<UInt32Type>>() {
            if let Some(values) = dict.values().as_any().downcast_ref::<StringArray>() {
                return Self::Dict32(dict, values);
            }
        }
        if let Some(dict) = col.as_any().downcast_ref::<DictionaryArray<UInt16Type>>() {
            if let Some(values) = dict.values().as_any().downcast_ref::<StringArray>() {
                return Self::Dict16(dict, values);
            }
        }
        if let Some(dict) = col.as_any().downcast_ref::<DictionaryArray<UInt8Type>>() {
            if let Some(values) = dict.values().as_any().downcast_ref::<StringArray>() {
                return Self::Dict8(dict, values);
            }
        }
        if let Some(dict) = col.as_any().downcast_ref::<DictionaryArray<UInt64Type>>() {
            if let Some(values) = dict.values().as_any().downcast_ref::<StringArray>() {
                return Self::Dict64(dict, values);
            }
        }
        if let Some(arr) = col.as_any().downcast_ref::<StringArray>() {
            return Self::Plain(arr);
        }
        if let Some(arr) = col.as_any().downcast_ref::<LargeStringArray>() {
            return Self::Large(arr);
        }
        Self::None
    }

    #[inline]
    pub fn extract(&self, row: usize) -> Option<&'a str> {
        match self {
            Self::Dict32(dict, values) => {
                if dict.is_null(row) { None } else { Some(values.value(dict.keys().value(row) as usize)) }
            }
            Self::Dict16(dict, values) => {
                if dict.is_null(row) { None } else { Some(values.value(dict.keys().value(row) as usize)) }
            }
            Self::Dict8(dict, values) => {
                if dict.is_null(row) { None } else { Some(values.value(dict.keys().value(row) as usize)) }
            }
            Self::Dict64(dict, values) => {
                if dict.is_null(row) { None } else { Some(values.value(dict.keys().value(row) as usize)) }
            }
            Self::Plain(arr) => {
                if arr.is_null(row) { None } else { Some(arr.value(row)) }
            }
            Self::Large(arr) => {
                if arr.is_null(row) { None } else { Some(arr.value(row)) }
            }
            Self::None => None,
        }
    }
}

pub fn empty_correlated_batch() -> RecordBatch {
    use arrow::datatypes::{DataType, Field, Schema};
    let schema = Schema::new(vec![
        Field::new("timestamp_ns", DataType::Int64, true),
        Field::new("host", DataType::Utf8, true),
        Field::new("severity", DataType::UInt8, true),
        Field::new("message", DataType::Utf8, true),
        Field::new("signature", DataType::Utf8, true),
        Field::new("mask_args", DataType::Utf8, true),
        Field::new("sim_score", DataType::Float32, false),
    ]);
    RecordBatch::new_empty(std::sync::Arc::new(schema))
}

/// R-7 Performance Fix: Use Arrow's `take` kernel to extract rows by index,
/// preserving dictionary encoding and eliminating per-row String allocations.
fn build_correlated_batch(
    source: &RecordBatch,
    matches: &[(usize, f32)],
) -> RecordBatch {
    use arrow::datatypes::{DataType, Field, Schema};
    use arrow::compute;

    // Build the row indices and sim_scores arrays
    let indices: Vec<u32> = matches.iter().map(|&(row, _)| row as u32).collect();
    let sim_scores: Vec<f32> = matches.iter().map(|&(_, score)| score).collect();
    let indices_array = UInt32Array::from(indices);

    let schema = source.schema();

    // Take columns directly from source — preserves dictionary encoding
    let take_col = |col_name: &str| -> Option<ArrayRef> {
        schema.index_of(col_name).ok().map(|idx| {
            compute::take(source.column(idx), &indices_array, None)
                .expect(&format!("take() failed on column '{}'", col_name))
        })
    };

    let ts_col = take_col("timestamp_ns")
        .unwrap_or_else(|| std::sync::Arc::new(Int64Array::from(vec![0i64; matches.len()])));
    let mut host_col = take_col("host")
        .unwrap_or_else(|| std::sync::Arc::new(StringArray::from(vec![""; matches.len()])));
    let sev_col = take_col("severity")
        .unwrap_or_else(|| std::sync::Arc::new(UInt8Array::from(vec![7u8; matches.len()])));
    let mut msg_col = take_col("message")
        .unwrap_or_else(|| std::sync::Arc::new(StringArray::from(vec![""; matches.len()])));
    let mut sig_col = take_col("signature")
        .unwrap_or_else(|| std::sync::Arc::new(StringArray::from(vec![""; matches.len()])));
    let mut mask_col = take_col("mask_args")
        .unwrap_or_else(|| std::sync::Arc::new(StringArray::from(vec!["[]"; matches.len()])));

    let cast_to_utf8 = |col: std::sync::Arc<dyn arrow::array::Array>| -> std::sync::Arc<dyn arrow::array::Array> {
        match col.data_type() {
            arrow::datatypes::DataType::Dictionary(_, _) => arrow::compute::cast(&col, &arrow::datatypes::DataType::Utf8).unwrap(),
            _ => col,
        }
    };

    host_col = cast_to_utf8(host_col);
    msg_col = cast_to_utf8(msg_col);
    sig_col = cast_to_utf8(sig_col);
    mask_col = cast_to_utf8(mask_col);

    // Determine the actual output data types from the taken columns
    let out_schema = Schema::new(vec![
        Field::new("timestamp_ns", ts_col.data_type().clone(), true),
        Field::new("host", host_col.data_type().clone(), true),
        Field::new("severity", sev_col.data_type().clone(), true),
        Field::new("message", msg_col.data_type().clone(), true),
        Field::new("signature", sig_col.data_type().clone(), true),
        Field::new("mask_args", mask_col.data_type().clone(), true),
        Field::new("sim_score", DataType::Float32, false),
    ]);

    RecordBatch::try_new(
        std::sync::Arc::new(out_schema),
        vec![
            ts_col,
            host_col,
            sev_col,
            msg_col,
            sig_col,
            mask_col,
            std::sync::Arc::new(Float32Array::from(sim_scores)),
        ],
    )
    .expect("Failed to build correlated batch")
}

/// Re-rank correlated events using the cross-encoder for high-precision filtering.
///
/// Takes the bi-encoder's correlated `RecordBatch` (output of `find_correlated_events`)
/// and re-ranks each unique message against the anomaly text using a cross-encoder.
/// Events scoring below `rerank_threshold` are pruned. Returns a new batch with an
/// additional `rerank_score` column, sorted by re-rank score descending.
pub fn rerank_correlated_events(
    batch: &RecordBatch,
    anomaly_text: &str,
    reranker: &crate::embed::LogReranker,
    rerank_threshold: f32,
    limit: usize,
) -> RecordBatch {
    if batch.num_rows() == 0 {
        return empty_reranked_batch();
    }

    let schema = batch.schema();
    let msg_idx = match schema.index_of("message") {
        Ok(i) => i,
        Err(_) => return empty_reranked_batch(),
    };

    let msg_col = batch.column(msg_idx);
    let msg_ext = StringExtractor::new(msg_col.as_ref());

    // Extract unique messages and their row indices
    let mut unique_msgs: Vec<String> = Vec::with_capacity(batch.num_rows());
    let mut msg_to_idx: AHashMap<String, usize> = AHashMap::new();
    let mut row_msg_indices: Vec<usize> = Vec::with_capacity(batch.num_rows());

    for row in 0..batch.num_rows() {
        let raw_msg = msg_ext.extract(row).unwrap_or_default();
        let msg_cleaned = super::profiler::clean_json_envelope(raw_msg);
        let msg = msg_cleaned.as_str();
        
        let idx = if let Some(&existing) = msg_to_idx.get(msg) {
            existing
        } else {
            let idx = unique_msgs.len();
            msg_to_idx.insert(msg.to_string(), idx);
            unique_msgs.push(msg.to_string());
            idx
        };
        row_msg_indices.push(idx);
    }

    // Re-rank unique messages via cross-encoder
    let doc_refs: Vec<&str> = unique_msgs.iter().map(|s| s.as_str()).collect();
    let rerank_results = match reranker.rerank(anomaly_text, &doc_refs) {
        Ok(r) => r,
        Err(e) => {
            warn!("Cross-encoder re-ranking failed, returning original batch: {}", e);
            return batch.clone();
        }
    };

    // Build a map from original doc index → re-rank score
    let mut rerank_scores: Vec<f32> = vec![0.0; unique_msgs.len()];
    for result in &rerank_results {
        let logit = result.score as f32;
        let prob = 1.0 / (1.0 + (-logit).exp());
        rerank_scores[result.index] = prob;
    }

    debug!(
        "Cross-encoder re-ranked {} unique templates against anomaly, threshold {}",
        unique_msgs.len(), rerank_threshold
    );

    // Extract columns from source batch
    let ts_idx = schema.index_of("timestamp_ns").ok();
    let host_idx = schema.index_of("host").ok();
    let sev_idx = schema.index_of("severity").ok();
    let sim_idx = schema.index_of("sim_score").ok();

    let _ts_arr = ts_idx.and_then(|i| batch.column(i).as_any().downcast_ref::<Int64Array>());
    let _sev_arr = sev_idx.and_then(|i| batch.column(i).as_any().downcast_ref::<UInt8Array>());
    let sim_arr = sim_idx.and_then(|i| batch.column(i).as_any().downcast_ref::<Float32Array>());

    let host_col = host_idx.map(|i| batch.column(i));
    let _host_ext = host_col.as_ref().map(|c| StringExtractor::new(c.as_ref())).unwrap_or(StringExtractor::None);

    // Collect rows that pass the re-rank threshold
    let mut scored_rows: Vec<(u32, f32, f32)> = Vec::with_capacity(batch.num_rows()); // (row, sim_score, rerank_score)
    for row in 0..batch.num_rows() {
        let msg_idx = row_msg_indices[row];
        let rr_score = rerank_scores[msg_idx];
        if rr_score >= rerank_threshold {
            let sim = sim_arr.map(|a| a.value(row)).unwrap_or(0.0);
            scored_rows.push((row as u32, sim, rr_score));
        }
    }

    // Sort by re-rank score descending
    scored_rows.sort_by(|a, b| b.2.partial_cmp(&a.2).unwrap_or(std::cmp::Ordering::Equal));
    scored_rows.truncate(limit);

    if scored_rows.is_empty() {
        return empty_reranked_batch();
    }

    // Build the row indices and sim_scores/rr_scores arrays
    let indices: Vec<u32> = scored_rows.iter().map(|&(r, _, _)| r).collect();
    let sim_scores: Vec<f32> = scored_rows.iter().map(|&(_, sim, _)| sim).collect();
    let rr_scores: Vec<f32> = scored_rows.iter().map(|&(_, _, rr)| rr).collect();
    let indices_array = UInt32Array::from(indices);

    let take_col = |col_name: &str| -> Option<arrow::array::ArrayRef> {
        schema.index_of(col_name).ok().map(|idx| {
            arrow::compute::take(batch.column(idx), &indices_array, None)
                .expect(&format!("take() failed on column '{}'", col_name))
        })
    };

    let ts_col = take_col("timestamp_ns").unwrap_or_else(|| std::sync::Arc::new(Int64Array::from(vec![0i64; scored_rows.len()])));
    let mut host_col = take_col("host").unwrap_or_else(|| std::sync::Arc::new(StringArray::from(vec![""; scored_rows.len()])));
    let sev_col = take_col("severity").unwrap_or_else(|| std::sync::Arc::new(UInt8Array::from(vec![7u8; scored_rows.len()])));
    let mut msg_col = take_col("message").unwrap_or_else(|| std::sync::Arc::new(StringArray::from(vec![""; scored_rows.len()])));
    let mut sig_col = take_col("signature").unwrap_or_else(|| std::sync::Arc::new(StringArray::from(vec![""; scored_rows.len()])));
    let mut mask_col = take_col("mask_args").unwrap_or_else(|| std::sync::Arc::new(StringArray::from(vec!["[]"; scored_rows.len()])));

    let cast_to_utf8 = |col: std::sync::Arc<dyn arrow::array::Array>| -> std::sync::Arc<dyn arrow::array::Array> {
        match col.data_type() {
            arrow::datatypes::DataType::Dictionary(_, _) => arrow::compute::cast(&col, &arrow::datatypes::DataType::Utf8).unwrap(),
            _ => col,
        }
    };

    host_col = cast_to_utf8(host_col);
    msg_col = cast_to_utf8(msg_col);
    sig_col = cast_to_utf8(sig_col);
    mask_col = cast_to_utf8(mask_col);

    use arrow::datatypes::{DataType, Field, Schema};
    let out_schema = Schema::new(vec![
        Field::new("timestamp_ns", ts_col.data_type().clone(), true),
        Field::new("host", host_col.data_type().clone(), true),
        Field::new("severity", sev_col.data_type().clone(), true),
        Field::new("message", msg_col.data_type().clone(), true),
        Field::new("signature", sig_col.data_type().clone(), true),
        Field::new("mask_args", mask_col.data_type().clone(), true),
        Field::new("sim_score", DataType::Float32, false),
        Field::new("rerank_score", DataType::Float32, false),
    ]);

    RecordBatch::try_new(
        std::sync::Arc::new(out_schema),
        vec![
            ts_col,
            host_col,
            sev_col,
            msg_col,
            sig_col,
            mask_col,
            std::sync::Arc::new(Float32Array::from(sim_scores)),
            std::sync::Arc::new(Float32Array::from(rr_scores)),
        ],
    )
    .expect("Failed to build re-ranked batch")
}

fn empty_reranked_batch() -> RecordBatch {
    use arrow::datatypes::{DataType, Field, Schema};
    let schema = Schema::new(vec![
        Field::new("timestamp_ns", DataType::Int64, true),
        Field::new("host", DataType::Utf8, true),
        Field::new("severity", DataType::UInt8, true),
        Field::new("message", DataType::Utf8, true),
        Field::new("signature", DataType::Utf8, true),
        Field::new("mask_args", DataType::Utf8, true),
        Field::new("sim_score", DataType::Float32, false),
        Field::new("rerank_score", DataType::Float32, false),
    ]);
    RecordBatch::new_empty(std::sync::Arc::new(schema))
}

// ═══════════════════════════════════════════════════════════
// Tests — TDD
// ═══════════════════════════════════════════════════════════

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::datatypes::{DataType, Field, Schema};
    use std::sync::Arc;

    #[test]
    fn test_identical_vectors_return_one() {
        let v = vec![1.0, 2.0, 3.0, 4.0];
        let score = cosine_similarity(&v, &v);
        assert!((score - 1.0).abs() < 1e-5, "Expected ~1.0");
    }

    #[test]
    fn test_orthogonal_vectors_return_zero() {
        let a = vec![1.0, 0.0, 0.0];
        let b = vec![0.0, 1.0, 0.0];
        let score = cosine_similarity(&a, &b);
        assert!(score.abs() < 1e-5, "Expected ~0.0");
    }

    fn make_test_batch(messages: Vec<&str>, severities: Vec<u8>) -> RecordBatch {
        let msg_array = StringArray::from(messages.iter().map(|s| Some(*s)).collect::<Vec<_>>());
        let sig_array = StringArray::from(messages.iter().map(|s| Some(*s)).collect::<Vec<_>>());
        
        let schema = Schema::new(vec![
            Field::new("timestamp_ns", DataType::Int64, true),
            Field::new("host", DataType::Utf8, true),
            Field::new("severity", DataType::UInt8, true),
            Field::new("message", DataType::Utf8, true),
            Field::new("signature", DataType::Utf8, true),
        ]);

        let n = messages.len();
        RecordBatch::try_new(
            Arc::new(schema),
            vec![
                Arc::new(Int64Array::from(vec![1_000_000_000i64; n])),
                Arc::new(StringArray::from(vec!["host-a"; n])),
                Arc::new(UInt8Array::from(severities)),
                Arc::new(msg_array),
                Arc::new(sig_array),
            ],
        ).unwrap()
    }

    #[cfg(feature = "integration-tests")]
    #[test]
    fn test_extract_unique_deduplicates() {
        let batch = make_test_batch(
            vec!["error A", "error A", "error B"],
            vec![3, 3, 3],
        );
        let embedder = crate::embed::LogEmbedder::new().unwrap();

        let (messages, embeddings) = extract_unique_embeddings(&batch, &embedder);
        assert_eq!(messages.len(), 2, "Should deduplicate to 2 unique messages");
        assert_eq!(embeddings.len(), 2);
    }
}
