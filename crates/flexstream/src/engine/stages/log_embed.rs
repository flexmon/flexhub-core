//! `log_embed` stage — generates semantic embedding vectors for ERROR/CRITICAL log messages.
//!
//! Uses a mock embedding function for testing (deterministic pseudo-random vectors).
//! In production, calls the Gemini `text-embedding-004` API via HTTP.

use std::sync::Arc;

use anyhow::Result;
use arrow::array::*;
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use async_trait::async_trait;

use crate::engine::stage::{Stage, StageBatch, StageContext};

/// Embedding vector dimensionality (Gemini text-embedding-004).
pub const EMBED_DIM: usize = 768;

/// Configuration for the log_embed stage.
#[derive(Debug, Clone)]
pub struct LogEmbedConfig {
    /// Embedding model name.
    pub model: String,
    /// Severity filter expression (e.g., ">= 4").
    pub severity_filter: String,
    /// Number of texts to batch per API call.
    pub batch_size: usize,
}

impl Default for LogEmbedConfig {
    fn default() -> Self {
        Self {
            model: "text-embedding-004".to_string(),
            severity_filter: "<= 3".to_string(),
            batch_size: 32,
        }
    }
}

/// Log embedding stage.
pub struct LogEmbedStage {
    #[allow(dead_code)]
    config: LogEmbedConfig,
    severity_threshold: u8,
}

impl LogEmbedStage {
    pub fn new(config: LogEmbedConfig) -> Self {
        let threshold = parse_severity_threshold(&config.severity_filter);
        Self {
            config,
            severity_threshold: threshold,
        }
    }
}

#[async_trait]
impl Stage for LogEmbedStage {
    async fn process(
        &self,
        input: StageBatch,
        _ctx: &StageContext,
    ) -> Result<Vec<StageBatch>> {
        let batch = &input.batch;
        let num_rows = batch.num_rows();

        if num_rows == 0 {
            return Ok(vec![input]);
        }

        let schema = batch.schema();

        // Find severity column
        let severity_idx = schema.column_with_name("severity").map(|(i, _)| i);

        // Find message column
        let message_idx = schema.column_with_name("message").map(|(i, _)| i);

        // Build embedding vectors
        let mut embedding_builder =
            FixedSizeListBuilder::new(Float32Builder::new(), EMBED_DIM as i32);

        for row in 0..num_rows {
            let severity = severity_idx
                .and_then(|idx| {
                    let col = batch.column(idx);
                    if col.is_null(row) {
                        return None;
                    }
                    col.as_any()
                        .downcast_ref::<UInt8Array>()
                        .map(|a| a.value(row))
                })
                .unwrap_or(0);

            if severity <= self.severity_threshold {
                // Extract message text
                let message = message_idx
                    .and_then(|idx| {
                        let col = batch.column(idx);
                        if col.is_null(row) {
                            return None;
                        }
                        if let Some(arr) = col.as_any().downcast_ref::<StringArray>() {
                            Some(arr.value(row).to_string())
                        } else if let Some(dict) = col.as_any().downcast_ref::<DictionaryArray<arrow::datatypes::UInt32Type>>() {
                            let values = dict.values().as_any().downcast_ref::<StringArray>()?;
                            let key = dict.keys().value(row) as usize;
                            Some(values.value(key).to_string())
                        } else {
                            None
                        }
                    })
                    .unwrap_or_default();

                // Generate embedding (mock: deterministic hash-based)
                let embedding = mock_embed(&message);
                let values = embedding_builder.values();
                for v in &embedding {
                    values.append_value(*v);
                }
                embedding_builder.append(true);
            } else {
                // Non-matching severity: null embedding
                let values = embedding_builder.values();
                for _ in 0..EMBED_DIM {
                    values.append_value(0.0);
                }
                embedding_builder.append(false); // null entry
            }
        }

        let embedding_array = embedding_builder.finish();

        // Append embedding column to batch
        let mut fields: Vec<Arc<Field>> = schema.fields().iter().cloned().collect();
        fields.push(Arc::new(Field::new(
            "embedding",
            DataType::FixedSizeList(
                Arc::new(Field::new("item", DataType::Float32, true)),
                EMBED_DIM as i32,
            ),
            true,
        )));

        let mut columns: Vec<ArrayRef> = Vec::with_capacity(batch.num_columns() + 1);
        columns.extend(batch.columns().iter().cloned());
        columns.push(Arc::new(embedding_array));

        let new_schema = Arc::new(Schema::new(fields));
        let new_batch = RecordBatch::try_new(new_schema, columns)?;

        Ok(vec![StageBatch {
            table_name: input.table_name,
            batch: new_batch,
            epoch: input.epoch,
        }])
    }

    fn name(&self) -> &str {
        "log_embed"
    }
}

/// Parse severity threshold from filter string like ">= 4".
fn parse_severity_threshold(filter: &str) -> u8 {
    let trimmed = filter.trim();
    let num_str = trimmed
        .trim_start_matches("<=")
        .trim_start_matches('<')
        .trim_start_matches(">=")
        .trim_start_matches('>')
        .trim();
    num_str.parse::<u8>().unwrap_or(3)
}

/// Mock embedding: deterministic hash-based pseudo-random vector.
///
/// In production this would call the Gemini text-embedding-004 API.
/// The mock ensures same input → same output for testing.
fn mock_embed(text: &str) -> Vec<f32> {
    use std::collections::hash_map::DefaultHasher;
    use std::hash::{Hash, Hasher};

    let mut embedding = Vec::with_capacity(EMBED_DIM);
    for i in 0..EMBED_DIM {
        let mut hasher = DefaultHasher::new();
        text.hash(&mut hasher);
        (i as u64).hash(&mut hasher);
        let hash = hasher.finish();
        // Map to [-1, 1] range
        let val = ((hash % 20000) as f32 / 10000.0) - 1.0;
        embedding.push(val);
    }

    // L2 normalize
    let norm: f32 = embedding.iter().map(|v| v * v).sum::<f32>().sqrt();
    if norm > 0.0 {
        for v in &mut embedding {
            *v /= norm;
        }
    }

    embedding
}

#[cfg(test)]
mod tests {
    use super::*;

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

    fn make_log_batch_with_severity(entries: &[(&str, u8)]) -> RecordBatch {
        let messages: Vec<&str> = entries.iter().map(|(m, _)| *m).collect();
        let severities: Vec<u8> = entries.iter().map(|(_, s)| *s).collect();

        let message_array = StringArray::from(messages);
        let severity_array = UInt8Array::from(severities);

        RecordBatch::try_from_iter(vec![
            ("message", Arc::new(message_array) as ArrayRef),
            ("severity", Arc::new(severity_array) as ArrayRef),
        ])
        .unwrap()
    }

    #[tokio::test]
    async fn test_log_embed_stage_adds_embedding_column() {
        let stage = LogEmbedStage::new(LogEmbedConfig {
            severity_filter: "<= 3".to_string(),
            ..Default::default()
        });

        let batch = make_log_batch_with_severity(&[
            ("ERROR: auth failed", 3),
            ("INFO: all good", 6),
            ("CRITICAL: disk full", 2),
        ]);
        let input = StageBatch::new(batch, 1000);
        let ctx = make_test_context();

        let result = stage.process(input, &ctx).await.unwrap();
        assert_eq!(result.len(), 1);

        let output = &result[0].batch;
        let schema = output.schema();
        let embed_col = schema.column_with_name("embedding");
        assert!(embed_col.is_some(), "Should have embedding column");
        assert_eq!(output.num_rows(), 3);
    }

    #[tokio::test]
    async fn test_log_embed_stage_filters_by_severity() {
        let stage = LogEmbedStage::new(LogEmbedConfig {
            severity_filter: "<= 3".to_string(),
            ..Default::default()
        });

        let batch = make_log_batch_with_severity(&[
            ("ERROR: auth failed", 3),     // Should get embedding
            ("INFO: all good", 6),         // Should be null
            ("CRITICAL: disk full", 2),    // Should get embedding
        ]);
        let input = StageBatch::new(batch, 1000);
        let ctx = make_test_context();

        let result = stage.process(input, &ctx).await.unwrap();
        let output = &result[0].batch;

        let (embed_idx, _) = output.schema().column_with_name("embedding").unwrap();
        let embed_col = output.column(embed_idx);
        let list_arr = embed_col
            .as_any()
            .downcast_ref::<FixedSizeListArray>()
            .unwrap();

        // Row 0 (severity=3): should have embedding (not null)
        assert!(!list_arr.is_null(0), "ERROR row should have embedding");

        // Row 1 (severity=6): should be null
        assert!(list_arr.is_null(1), "INFO row should have null embedding");

        // Row 2 (severity=2): should have embedding
        assert!(!list_arr.is_null(2), "CRITICAL row should have embedding");
    }

    #[test]
    fn test_mock_embed_deterministic() {
        let v1 = mock_embed("hello world");
        let v2 = mock_embed("hello world");
        assert_eq!(v1.len(), EMBED_DIM);
        assert_eq!(v1, v2, "Same input should produce same embedding");

        let v3 = mock_embed("different text");
        assert_ne!(v1, v3, "Different input should produce different embedding");
    }

    #[test]
    fn test_parse_severity_threshold() {
        assert_eq!(parse_severity_threshold("<= 3"), 3);
        assert_eq!(parse_severity_threshold("< 3"), 3);
        assert_eq!(parse_severity_threshold("2"), 2);
    }
}
