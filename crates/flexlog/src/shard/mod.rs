//! Shard writer for LogFlex data.
//!
//! Uses the flex-format crate's shard encoder (SHD4) to write columnar log data
//! as compressed shards, with streaming manifest updates.

use anyhow::{Context, Result};
use arrow::record_batch::RecordBatch;
use bytes::Bytes;
use chrono::Utc;
use serde::{Deserialize, Serialize};
use tracing::debug;

use flex_format::shard::{encode_shard, encode_shard_v4_with_bloom, EncodeOptionsV4, ShardVersion};

/// File extension of LogFlex shards (the shard format's: `shd4`).
pub fn shard_extension() -> &'static str {
    ShardVersion::default().extension()
}

/// LogFlex streaming manifest — the reader-facing data contract.
///
/// Written alongside shards so FlexDB / PyFlex can
/// self-discover the dataset schema and time grains.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LogFlexManifest {
    pub format: String,
    pub version: u32,
    pub pipeline: String,
    pub description: String,

    pub live: TimeGrain,

    /// Column schema.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub columns: Vec<ManifestColumn>,

    /// Source type for log discovery.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub source_type: Option<String>,

    #[serde(rename = "createdAt")]
    pub created_at: String,
    #[serde(rename = "updatedAt")]
    pub updated_at: String,
}

/// Time grain for shard discovery.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TimeGrain {
    #[serde(rename = "epochInterval")]
    pub epoch_interval: u64,
    pub ttl: String,
    #[serde(rename = "filePattern")]
    pub file_pattern: String,
}

/// Column definition in the manifest.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ManifestColumn {
    pub name: String,
    #[serde(rename = "type")]
    pub col_type: String,
    pub temporal: bool,
}

impl LogFlexManifest {
    /// Create a new manifest for a LogFlex pipeline.
    pub fn new(pipeline: &str, description: &str, window_interval_secs: u64) -> Self {
        let now = Utc::now().to_rfc3339();
        Self {
            format: "logflex-streaming".to_string(),
            version: 1,
            pipeline: pipeline.to_string(),
            description: description.to_string(),
            live: TimeGrain {
                epoch_interval: window_interval_secs,
                ttl: "24h".to_string(),
                file_pattern: format!("{}-w{{window_start}}.{}", pipeline, shard_extension()),
            },
            columns: vec![
                ManifestColumn { name: "timestamp_ns".into(), col_type: "i64".into(), temporal: true },
                ManifestColumn { name: "severity".into(), col_type: "u8".into(), temporal: true },
                ManifestColumn { name: "host".into(), col_type: "enum32".into(), temporal: false },
                ManifestColumn { name: "process".into(), col_type: "enum32".into(), temporal: false },
                ManifestColumn { name: "namespace".into(), col_type: "enum32".into(), temporal: false },
                ManifestColumn { name: "pod".into(), col_type: "enum32".into(), temporal: false },
                ManifestColumn { name: "container".into(), col_type: "enum32".into(), temporal: false },
                ManifestColumn { name: "stream".into(), col_type: "u8".into(), temporal: true },
                ManifestColumn { name: "message".into(), col_type: "enum32".into(), temporal: true },
                ManifestColumn { name: "signature".into(), col_type: "enum32".into(), temporal: true },
                ManifestColumn { name: "mask_args".into(), col_type: "string".into(), temporal: false },
            ],
            source_type: Some("container_logs".to_string()),
            created_at: now.clone(),
            updated_at: now,
        }
    }

    /// Touch the updated timestamp.
    pub fn touch(&mut self) {
        self.updated_at = Utc::now().to_rfc3339();
    }

    /// Serialize to pretty JSON bytes.
    pub fn to_json(&self) -> Result<Vec<u8>> {
        Ok(serde_json::to_vec_pretty(self)?)
    }
}

/// Encode an Arrow RecordBatch into a LogFlex shard.
///
/// For log data: epoch_count = 1 (single window), entity_count = num_rows.
/// This produces a flat columnar shard where each row is a log line.
pub fn encode_logflex_shard(batch: &RecordBatch) -> Result<Bytes> {
    let num_rows = batch.num_rows() as u32;

    // For log data this is a flat table: 1 epoch × N entities (one entity per log line)
    encode_shard(batch, 1, num_rows, ShardVersion::default())
        .context("Failed to encode LogFlex shard")
}

/// Encode a LogFlex shard with an embedded Bloom filter for message tokens.
///
/// Extracts message strings from the batch, tokenizes them, builds a Bloom
/// filter, and embeds it as base64 in the shard's JSON header.
pub fn encode_logflex_shard_with_bloom(
    batch: &RecordBatch,
    bloom: &crate::bloom::BloomFilter,
    fp_rate: f64,
) -> Result<Bytes> {
    let num_rows = batch.num_rows() as u32;
    let bloom_bytes = bloom.to_bytes();

    encode_shard_v4_with_bloom(batch, 1, num_rows, &bloom_bytes, fp_rate, &EncodeOptionsV4::default())
        .context("Failed to encode LogFlex shard with Bloom filter")
}

/// Generate a shard filename for a given window.
pub fn shard_filename(pipeline: &str, window_start: i64) -> String {
    format!("{}-w{}.{}", pipeline, window_start, shard_extension())
}

/// Generate the manifest filename for a pipeline.
pub fn manifest_filename(pipeline: &str) -> String {
    format!("{}.manifest.json", pipeline)
}

/// Track shard writes for metrics.
#[derive(Debug, Clone)]
pub struct ShardTracker {
    pub pipeline: String,
    pub shards_written: u64,
    pub total_rows: u64,
    pub total_bytes: u64,
}

impl ShardTracker {
    pub fn new(pipeline: &str) -> Self {
        Self {
            pipeline: pipeline.to_string(),
            shards_written: 0,
            total_rows: 0,
            total_bytes: 0,
        }
    }

    pub fn record(&mut self, rows: u32, bytes: u64) {
        self.shards_written += 1;
        self.total_rows += rows as u64;
        self.total_bytes += bytes;
        debug!(
            pipeline = %self.pipeline,
            shards = self.shards_written,
            total_rows = self.total_rows,
            total_bytes = self.total_bytes,
            "Shard written"
        );
    }

    pub fn summary(&self) -> String {
        let avg_size = if self.shards_written > 0 {
            self.total_bytes / self.shards_written
        } else {
            0
        };
        format!(
            "Pipeline '{}': {} shards, {} rows, {} bytes (avg {} bytes/shard)",
            self.pipeline, self.shards_written, self.total_rows, self.total_bytes, avg_size
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::batch::{LogBatchBuilder, LogRow};

    fn build_test_batch(rows: usize) -> RecordBatch {
        let mut builder = LogBatchBuilder::new(rows);
        for i in 0..rows {
            builder.append(&LogRow {
                timestamp_ns: 1712160000_000000000 + i as i64 * 1_000_000,
                severity: if i % 10 == 0 { 4 } else { 2 },
                host: &format!("host-{}", i % 3),
                process: "test-svc",
                namespace: "default",
                pod: "test-pod-abc123",
                container: "test-container",
                stream: if i % 5 == 0 { "stderr" } else { "stdout" },
                message: &format!("Request {} processed", i),
                signature: &format!("Request {} processed", i),
                mask_args_json: "[]",
            });
        }
        builder.flush().unwrap()
    }

    #[test]
    fn test_encode_logflex_shard() {
        let batch = build_test_batch(100);
        let shard_bytes = encode_logflex_shard(&batch).unwrap();

        // Should be non-empty and start with SHD3 magic
        assert!(!shard_bytes.is_empty());
        assert_eq!(&shard_bytes[..4], b"SHD4");

        // Read the JSON header length
        let json_len = u32::from_le_bytes([
            shard_bytes[4], shard_bytes[5], shard_bytes[6], shard_bytes[7],
        ]) as usize;
        assert!(json_len > 0);

        // Parse the JSON schema
        let json_str = std::str::from_utf8(&shard_bytes[8..8 + json_len]).unwrap();
        let schema: serde_json::Value = serde_json::from_str(json_str).unwrap();

        // Verify column count = 11
        let columns = schema["columns"].as_array().unwrap();
        assert_eq!(columns.len(), 11);

        // Verify epoch_count = 1, entity_count = 100
        assert_eq!(schema["epoch_count"], 1);
        assert_eq!(schema["entity_count"], 100);
    }

    #[test]
    fn test_shard_compression_ratio() {
        let batch = build_test_batch(1000);
        let shard_bytes = encode_logflex_shard(&batch).unwrap();

        // 1000 log rows should compress significantly.
        // Raw data would be ~100 bytes/row × 1000 = ~100 KB
        // SHD3 with dictionary encoding + gzip should be much smaller.
        let raw_estimate = 100 * 1000;
        let ratio = raw_estimate as f64 / shard_bytes.len() as f64;

        // We expect at least 3:1 compression for dictionary-heavy log data
        assert!(
            ratio > 3.0,
            "Compression ratio {} is too low (shard: {} bytes, raw estimate: {} bytes)",
            ratio, shard_bytes.len(), raw_estimate
        );
    }

    #[test]
    fn test_shard_filename_format() {
        let name = shard_filename("network-syslog-west", 1712160000);
        assert_eq!(name, "network-syslog-west-w1712160000.shd4");
    }

    #[test]
    fn test_manifest_creation() {
        let manifest = LogFlexManifest::new("gke-logs", "GKE container logs", 60);

        assert_eq!(manifest.format, "logflex-streaming");
        assert_eq!(manifest.pipeline, "gke-logs");
        assert_eq!(manifest.columns.len(), 11);
        assert_eq!(manifest.live.epoch_interval, 60);
        assert_eq!(manifest.live.file_pattern, "gke-logs-w{window_start}.shd4");

        // Verify JSON serialization
        let json = manifest.to_json().unwrap();
        let json_str = String::from_utf8(json).unwrap();
        assert!(json_str.contains("\"logflex-streaming\""));
        assert!(json_str.contains("\"timestamp_ns\""));
    }

    #[test]
    fn test_shard_tracker() {
        let mut tracker = ShardTracker::new("test-pipeline");
        tracker.record(100, 5000);
        tracker.record(200, 8000);

        assert_eq!(tracker.shards_written, 2);
        assert_eq!(tracker.total_rows, 300);
        assert_eq!(tracker.total_bytes, 13000);
        assert!(tracker.summary().contains("2 shards"));
    }

    #[test]
    fn test_shard_contains_bloom_filter() {
        use crate::bloom::BloomFilterBuilder;

        let batch = build_test_batch(50);

        // Build a bloom filter from the messages
        let mut builder = BloomFilterBuilder::new(0.01);
        for i in 0..50 {
            builder.add_message(&format!("Request {} processed", i));
        }
        let bloom = builder.build();

        let shard_bytes = encode_logflex_shard_with_bloom(&batch, &bloom, 0.01).unwrap();

        // Verify SHD3 magic
        assert_eq!(&shard_bytes[..4], b"SHD4");

        // Parse JSON header
        let json_len = u32::from_le_bytes([
            shard_bytes[4], shard_bytes[5], shard_bytes[6], shard_bytes[7],
        ]) as usize;
        let json_str = std::str::from_utf8(&shard_bytes[8..8 + json_len]).unwrap();
        let schema: serde_json::Value = serde_json::from_str(json_str).unwrap();

        // Verify bloom_filter field exists and is a non-empty string
        let bloom_field = schema.get("bloom_filter").expect("bloom_filter field missing");
        assert!(bloom_field.is_string(), "bloom_filter should be a string");
        assert!(!bloom_field.as_str().unwrap().is_empty(), "bloom_filter should not be empty");

        // Verify bloom_fp_rate
        let fp_rate = schema.get("bloom_fp_rate").expect("bloom_fp_rate field missing");
        assert_eq!(fp_rate.as_f64().unwrap(), 0.01);
    }

    #[test]
    fn test_bloom_shard_round_trip() {
        use crate::bloom::{BloomFilter, BloomFilterBuilder};
        use base64::{Engine as _, engine::general_purpose::STANDARD};

        let batch = build_test_batch(100);

        // Build bloom with known tokens
        let mut builder = BloomFilterBuilder::new(0.01);
        for i in 0..100 {
            builder.add_message(&format!("Request {} processed", i));
        }
        let bloom = builder.build();

        let shard_bytes = encode_logflex_shard_with_bloom(&batch, &bloom, 0.01).unwrap();

        // Extract JSON header
        let json_len = u32::from_le_bytes([
            shard_bytes[4], shard_bytes[5], shard_bytes[6], shard_bytes[7],
        ]) as usize;
        let json_str = std::str::from_utf8(&shard_bytes[8..8 + json_len]).unwrap();
        let schema: serde_json::Value = serde_json::from_str(json_str).unwrap();

        // Decode bloom filter from base64
        let bloom_b64 = schema["bloom_filter"].as_str().unwrap();
        let bloom_bytes = STANDARD.decode(bloom_b64).unwrap();
        let restored = BloomFilter::from_bytes(&bloom_bytes).unwrap();

        // Verify membership — "request" appears in every message
        assert!(restored.might_contain("request"), "Should contain 'request'");
        assert!(restored.might_contain("processed"), "Should contain 'processed'");

        // Verify non-membership
        assert!(!restored.might_contain("xyznonexistent"), "Should not contain random token");
    }

    #[test]
    fn test_shard_without_bloom_has_no_bloom_field() {
        let batch = build_test_batch(10);
        let shard_bytes = encode_logflex_shard(&batch).unwrap();

        let json_len = u32::from_le_bytes([
            shard_bytes[4], shard_bytes[5], shard_bytes[6], shard_bytes[7],
        ]) as usize;
        let json_str = std::str::from_utf8(&shard_bytes[8..8 + json_len]).unwrap();
        let schema: serde_json::Value = serde_json::from_str(json_str).unwrap();

        // Regular shards should NOT have bloom_filter
        assert!(schema.get("bloom_filter").is_none(), "Non-bloom shard should not have bloom field");
    }
}
