//! `log_bloom` stage — generates per-batch Bloom filters for message token membership.
//!
//! Tokenizes the `source_column` (typically `message`), builds a Bloom filter,
//! and appends it as a `bloom_filter: Binary` column to the batch.
//!
//! This enables downstream consumers (FlexDB) to skip entire shards that
//! definitely don't contain a search term.

use std::collections::hash_map::DefaultHasher;
use std::collections::HashSet;
use std::hash::{Hash, Hasher};
use std::sync::Arc;

use anyhow::Result;
use arrow::array::*;
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use async_trait::async_trait;

use crate::engine::stage::{Stage, StageBatch, StageContext};

/// Configuration for the log_bloom stage.
#[derive(Debug, Clone)]
pub struct LogBloomConfig {
    /// Column to tokenize (default: "message").
    pub source_column: String,
    /// Target false positive rate (default: 0.01).
    pub false_positive_rate: f64,
}

impl Default for LogBloomConfig {
    fn default() -> Self {
        Self {
            source_column: "message".to_string(),
            false_positive_rate: 0.01,
        }
    }
}

/// Log Bloom filter stage.
pub struct LogBloomStage {
    config: LogBloomConfig,
}

impl LogBloomStage {
    pub fn new(config: LogBloomConfig) -> Self {
        Self { config }
    }
}

#[async_trait]
impl Stage for LogBloomStage {
    async fn process(
        &self,
        input: StageBatch,
        _ctx: &StageContext,
    ) -> Result<Vec<StageBatch>> {
        if input.batch.num_rows() == 0 {
            return Ok(vec![input]);
        }

        let batch = &input.batch;
        let schema = batch.schema();

        // Find source column
        let col_idx = match schema.column_with_name(&self.config.source_column) {
            Some((idx, _)) => idx,
            None => {
                tracing::warn!(
                    column = %self.config.source_column,
                    "log_bloom: source column not found — passing through"
                );
                return Ok(vec![input]);
            }
        };

        let col = batch.column(col_idx);

        // Extract all unique tokens from the column
        let mut all_tokens = HashSet::new();
        extract_string_tokens(col, &mut all_tokens);

        // Build bloom filter
        let mut bloom = BloomFilter::new(all_tokens.len(), self.config.false_positive_rate);
        for token in &all_tokens {
            bloom.insert(token);
        }

        // Serialize bloom filter and create a Binary column (one value repeated for all rows)
        let bloom_bytes = bloom.to_bytes();
        let bloom_array = BinaryArray::from_vec(vec![bloom_bytes.as_slice(); batch.num_rows()]);

        // Append bloom_filter column to batch
        let mut fields: Vec<Arc<Field>> = schema.fields().iter().cloned().collect();
        fields.push(Arc::new(Field::new("bloom_filter", DataType::Binary, false)));

        let mut columns: Vec<ArrayRef> = Vec::with_capacity(batch.num_columns() + 1);
        columns.extend(batch.columns().iter().cloned());
        columns.push(Arc::new(bloom_array));

        let new_schema = Arc::new(Schema::new(fields));
        let new_batch = RecordBatch::try_new(new_schema, columns)?;

        Ok(vec![StageBatch {
            table_name: input.table_name,
            batch: new_batch,
            epoch: input.epoch,
        }])
    }

    fn name(&self) -> &str {
        "log_bloom"
    }
}

/// Extract string tokens from an Arrow array (Utf8 or Dictionary).
fn extract_string_tokens(col: &ArrayRef, tokens: &mut HashSet<String>) {
    if let Some(arr) = col.as_any().downcast_ref::<StringArray>() {
        for i in 0..arr.len() {
            if !arr.is_null(i) {
                for token in tokenize(arr.value(i)) {
                    tokens.insert(token);
                }
            }
        }
    } else if let Some(dict) = col
        .as_any()
        .downcast_ref::<DictionaryArray<arrow::datatypes::UInt32Type>>()
    {
        // Optimization: tokenize dictionary values only (not every row)
        let values = dict.values();
        if let Some(str_values) = values.as_any().downcast_ref::<StringArray>() {
            for i in 0..str_values.len() {
                if !str_values.is_null(i) {
                    for token in tokenize(str_values.value(i)) {
                        tokens.insert(token);
                    }
                }
            }
        }
    }
}

// ─── Inlined Bloom Filter (same algorithm as flexlog::bloom) ───

/// Tokenize a log message: split on whitespace/punctuation, lowercase, min 3 chars.
fn tokenize(message: &str) -> Vec<String> {
    message
        .split(|c: char| c.is_whitespace() || c.is_ascii_punctuation())
        .filter(|t| t.len() >= 3)
        .map(|t| t.to_lowercase())
        .collect()
}

/// Compact Bloom filter using double-hashing.
struct BloomFilter {
    bits: Vec<u8>,
    num_bits: usize,
    num_hashes: u32,
    item_count: usize,
}

impl BloomFilter {
    fn new(expected_items: usize, fp_rate: f64) -> Self {
        let expected_items = expected_items.max(1);
        let fp_rate = fp_rate.max(1e-10).min(0.5);

        let num_bits =
            (-(expected_items as f64) * fp_rate.ln() / (2.0_f64.ln().powi(2))).ceil() as usize;
        let num_bits = num_bits.max(64);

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

    fn insert(&mut self, token: &str) {
        let (h1, h2) = double_hash(token);
        for i in 0..self.num_hashes {
            let bit_idx = combined_hash(h1, h2, i, self.num_bits);
            let byte_idx = bit_idx / 8;
            let bit_offset = bit_idx % 8;
            if byte_idx < self.bits.len() {
                self.bits[byte_idx] |= 1 << bit_offset;
            }
        }
        self.item_count += 1;
    }

    fn to_bytes(&self) -> Vec<u8> {
        let mut buf = Vec::with_capacity(12 + self.bits.len());
        buf.extend_from_slice(&(self.num_bits as u32).to_le_bytes());
        buf.extend_from_slice(&self.num_hashes.to_le_bytes());
        buf.extend_from_slice(&(self.item_count as u32).to_le_bytes());
        buf.extend_from_slice(&self.bits);
        buf
    }
}

fn double_hash(item: &str) -> (u64, u64) {
    let mut h1 = DefaultHasher::new();
    item.hash(&mut h1);
    let hash1 = h1.finish();

    let mut h2 = DefaultHasher::new();
    hash1.hash(&mut h2);
    42u64.hash(&mut h2);
    let hash2 = h2.finish();

    (hash1, hash2)
}

fn combined_hash(h1: u64, h2: u64, i: u32, m: usize) -> usize {
    (h1.wrapping_add((i as u64).wrapping_mul(h2)) % m as u64) as usize
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::stage::StageBatch;

    fn make_test_context() -> StageContext {
        StageContext {
            metrics: Arc::new(crate::metrics::prometheus::FlexStreamMetrics::new("test")),
            avro_schema: None,
            arrow_schema: None,
            lag_states: vec![],
            lookup_tables: std::collections::HashMap::new(),
            partition: 0,
            merge_collector: None,
            loopback_map: Arc::new(std::collections::HashMap::new()),
            bq_window_collector: None,
        }
    }

    fn make_log_batch(messages: &[&str]) -> RecordBatch {
        let message_array = StringArray::from(messages.to_vec());
        let severity_array = UInt8Array::from(vec![2u8; messages.len()]);

        RecordBatch::try_from_iter(vec![
            ("message", Arc::new(message_array) as ArrayRef),
            ("severity", Arc::new(severity_array) as ArrayRef),
        ])
        .unwrap()
    }

    #[tokio::test]
    async fn test_log_bloom_stage_adds_column() {
        let stage = LogBloomStage::new(LogBloomConfig::default());
        let messages = vec![
            "ERROR: authentication failed for user admin",
            "INFO: server started on port 8080",
            "WARN: disk space low on /dev/sda1",
        ];
        let batch = make_log_batch(&messages);
        let input = StageBatch::new(batch, 1000);
        let ctx = make_test_context();

        let result = stage.process(input, &ctx).await.unwrap();
        assert_eq!(result.len(), 1);

        let output = &result[0].batch;
        assert!(
            output.schema().column_with_name("bloom_filter").is_some(),
            "Should have bloom_filter column"
        );
        assert_eq!(output.num_rows(), 3);
    }

    #[tokio::test]
    async fn test_log_bloom_stage_empty_batch() {
        let stage = LogBloomStage::new(LogBloomConfig::default());
        let batch = make_log_batch(&[]);
        let input = StageBatch::new(batch, 1000);
        let ctx = make_test_context();

        let result = stage.process(input, &ctx).await.unwrap();
        assert_eq!(result.len(), 1);
        assert_eq!(result[0].batch.num_rows(), 0);
    }

    #[test]
    fn test_tokenize_log_message() {
        let tokens = tokenize("ERROR: authentication failed for user admin@host.com");
        assert!(tokens.contains(&"error".to_string()));
        assert!(tokens.contains(&"authentication".to_string()));
        assert!(tokens.contains(&"failed".to_string()));
    }
}
