//! Arrow batch builder for structured log data.
//!
//! Accumulates parsed log rows into Arrow RecordBatches with
//! dictionary-encoded string columns for maximum compression.

use anyhow::{Context, Result};
use arrow::array::*;
use arrow::datatypes::{DataType, Field, Schema, UInt32Type};
use arrow::record_batch::RecordBatch;
use ahash::AHashMap;
use std::sync::Arc;

/// Builds Arrow RecordBatches from parsed log data.
///
/// Uses dictionary encoding for high-cardinality string columns
/// (host, process, facility, message templates) to achieve massive
/// compression ratios when written as SHD3 shards.
pub struct LogBatchBuilder {
    /// Capacity hint for builders.
    capacity: usize,
    /// Nanosecond timestamps.
    timestamp_ns: Vec<i64>,
    /// Severity level (0-7).
    severity: Vec<u8>,
    /// Host (dictionary-encoded).
    host_values: Vec<String>,
    host_dict: AHashMap<String, u32>,
    host_indices: Vec<u32>,
    /// Process name (dictionary-encoded).
    process_values: Vec<String>,
    process_dict: AHashMap<String, u32>,
    process_indices: Vec<u32>,
    /// Namespace (dictionary-encoded) — K8s specific.
    namespace_values: Vec<String>,
    namespace_dict: AHashMap<String, u32>,
    namespace_indices: Vec<u32>,
    /// Pod name (dictionary-encoded).
    pod_values: Vec<String>,
    pod_dict: AHashMap<String, u32>,
    pod_indices: Vec<u32>,
    /// Container name (dictionary-encoded).
    container_values: Vec<String>,
    container_dict: AHashMap<String, u32>,
    container_indices: Vec<u32>,
    /// Stream: stdout=0, stderr=1.
    stream: Vec<u8>,
    /// Message (dictionary-encoded for template dedup).
    message_values: Vec<String>,
    message_dict: AHashMap<String, u32>,
    message_indices: Vec<u32>,
    /// Signature (dictionary-encoded analytical trace extraction).
    signature_values: Vec<String>,
    signature_dict: AHashMap<String, u32>,
    signature_indices: Vec<u32>,
    /// Extracted token components for UI reconstruction.
    mask_args_builder: StringBuilder,
    /// Row count.
    len: usize,
    /// Total bytes of unique dictionary string values — tracks actual resident memory.
    dict_bytes: usize,
}

/// A single log row to append to the batch.
///
/// All fields are borrowed references — zero heap allocations per row.
/// `mask_args_json` is pre-serialized JSON (e.g. `"[]"` or `"[\"<NUM>:42\"]"`).
pub struct LogRow<'a> {
    pub timestamp_ns: i64,
    pub severity: u8,
    pub host: &'a str,
    pub process: &'a str,
    pub namespace: &'a str,
    pub pod: &'a str,
    pub container: &'a str,
    pub stream: &'a str,
    pub message: &'a str,
    pub signature: &'a str,
    pub mask_args_json: &'a str,
}

impl LogBatchBuilder {
    /// Create a new builder with the given capacity hint.
    pub fn new(capacity: usize) -> Self {
        Self {
            capacity,
            timestamp_ns: Vec::with_capacity(capacity),
            severity: Vec::with_capacity(capacity),
            host_values: Vec::new(),
            host_dict: AHashMap::new(),
            host_indices: Vec::with_capacity(capacity),
            process_values: Vec::new(),
            process_dict: AHashMap::new(),
            process_indices: Vec::with_capacity(capacity),
            namespace_values: Vec::new(),
            namespace_dict: AHashMap::new(),
            namespace_indices: Vec::with_capacity(capacity),
            pod_values: Vec::new(),
            pod_dict: AHashMap::new(),
            pod_indices: Vec::with_capacity(capacity),
            container_values: Vec::new(),
            container_dict: AHashMap::new(),
            container_indices: Vec::with_capacity(capacity),
            stream: Vec::with_capacity(capacity),
            message_values: Vec::new(),
            message_dict: AHashMap::new(),
            message_indices: Vec::with_capacity(capacity),
            signature_values: Vec::new(),
            signature_dict: AHashMap::new(),
            signature_indices: Vec::with_capacity(capacity),
            mask_args_builder: StringBuilder::with_capacity(capacity, capacity * 32),
            len: 0,
            dict_bytes: 0,
        }
    }

    /// Append a log row.
    pub fn append(&mut self, row: &LogRow<'_>) {
        self.timestamp_ns.push(row.timestamp_ns);
        self.severity.push(row.severity);

        self.host_indices.push(dict_insert(&mut self.host_dict, &mut self.host_values, row.host, &mut self.dict_bytes));
        self.process_indices.push(dict_insert(&mut self.process_dict, &mut self.process_values, row.process, &mut self.dict_bytes));
        self.namespace_indices.push(dict_insert(&mut self.namespace_dict, &mut self.namespace_values, row.namespace, &mut self.dict_bytes));
        self.pod_indices.push(dict_insert(&mut self.pod_dict, &mut self.pod_values, row.pod, &mut self.dict_bytes));
        self.container_indices.push(dict_insert(&mut self.container_dict, &mut self.container_values, row.container, &mut self.dict_bytes));

        self.stream.push(if row.stream == "stderr" { 1 } else { 0 });

        self.message_indices.push(dict_insert(&mut self.message_dict, &mut self.message_values, row.message, &mut self.dict_bytes));
        self.signature_indices.push(dict_insert(&mut self.signature_dict, &mut self.signature_values, row.signature, &mut self.dict_bytes));

        self.mask_args_builder.append_value(row.mask_args_json);

        self.len += 1;
    }

    /// Number of rows accumulated.
    pub fn len(&self) -> usize {
        self.len
    }

    /// Whether the builder is empty.
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// Actual resident dictionary memory in bytes (unique entries only).
    pub fn dict_bytes(&self) -> usize {
        self.dict_bytes
    }

    /// Flush accumulated rows into an Arrow RecordBatch.
    /// Resets the builder for the next window.
    pub fn flush(&mut self) -> Result<RecordBatch> {
        if self.len == 0 {
            anyhow::bail!("Cannot flush empty batch");
        }

        let schema     = self.schema();
        let timestamp_arr:  ArrayRef = Arc::new(Int64Array::from(std::mem::take(&mut self.timestamp_ns)));
        let severity_arr:   ArrayRef = Arc::new(UInt8Array::from(std::mem::take(&mut self.severity)));
        let host_arr:       ArrayRef = build_dict_array(&self.host_values, &self.host_indices);
        let process_arr:    ArrayRef = build_dict_array(&self.process_values, &self.process_indices);
        let namespace_arr:  ArrayRef = build_dict_array(&self.namespace_values, &self.namespace_indices);
        let pod_arr:        ArrayRef = build_dict_array(&self.pod_values, &self.pod_indices);
        let container_arr:  ArrayRef = build_dict_array(&self.container_values, &self.container_indices);
        let stream_arr:     ArrayRef = Arc::new(UInt8Array::from(std::mem::take(&mut self.stream)));
        let message_arr:    ArrayRef = build_dict_array(&self.message_values, &self.message_indices);
        let signature_arr:  ArrayRef = build_dict_array(&self.signature_values, &self.signature_indices);
        let mask_args_arr:  ArrayRef = Arc::new(self.mask_args_builder.finish());

        let batch = RecordBatch::try_new(
            Arc::new(schema),
            vec![
                timestamp_arr, severity_arr, host_arr, process_arr, namespace_arr,
                pod_arr, container_arr, stream_arr, message_arr, signature_arr, mask_args_arr
            ],
        ).context("Failed to build Arrow RecordBatch")?;

        self.reset();
        Ok(batch)
    }

    /// Get the Arrow schema for log batches.
    pub fn schema(&self) -> Schema {
        Schema::new(vec![
            Field::new("timestamp_ns", DataType::Int64, false),
            Field::new("severity", DataType::UInt8, false),
            Field::new("host", DataType::Dictionary(Box::new(DataType::UInt32), Box::new(DataType::Utf8)), false),
            Field::new("process", DataType::Dictionary(Box::new(DataType::UInt32), Box::new(DataType::Utf8)), false),
            Field::new("namespace", DataType::Dictionary(Box::new(DataType::UInt32), Box::new(DataType::Utf8)), false),
            Field::new("pod", DataType::Dictionary(Box::new(DataType::UInt32), Box::new(DataType::Utf8)), false),
            Field::new("container", DataType::Dictionary(Box::new(DataType::UInt32), Box::new(DataType::Utf8)), false),
            Field::new("stream", DataType::UInt8, false),
            Field::new("message", DataType::Dictionary(Box::new(DataType::UInt32), Box::new(DataType::Utf8)), false),
            Field::new("signature", DataType::Dictionary(Box::new(DataType::UInt32), Box::new(DataType::Utf8)), false),
            Field::new("mask_args", DataType::Utf8, false)
        ])
    }

    /// Reset builder for the next block.
    ///
    /// Clears AND shrinks all allocations to release RSS back to the OS.
    /// Without shrink_to(), Vecs permanently hold the high-water mark.
    fn reset(&mut self) {
        self.timestamp_ns.clear();
        self.timestamp_ns.shrink_to(self.capacity);
        self.severity.clear();
        self.severity.shrink_to(self.capacity);

        self.host_values.clear();
        self.host_values.shrink_to(0);
        self.host_dict.clear();
        self.host_dict.shrink_to(0);
        self.host_indices.clear();
        self.host_indices.shrink_to(self.capacity);

        self.process_values.clear();
        self.process_values.shrink_to(0);
        self.process_dict.clear();
        self.process_dict.shrink_to(0);
        self.process_indices.clear();
        self.process_indices.shrink_to(self.capacity);

        self.namespace_values.clear();
        self.namespace_values.shrink_to(0);
        self.namespace_dict.clear();
        self.namespace_dict.shrink_to(0);
        self.namespace_indices.clear();
        self.namespace_indices.shrink_to(self.capacity);

        self.pod_values.clear();
        self.pod_values.shrink_to(0);
        self.pod_dict.clear();
        self.pod_dict.shrink_to(0);
        self.pod_indices.clear();
        self.pod_indices.shrink_to(self.capacity);

        self.container_values.clear();
        self.container_values.shrink_to(0);
        self.container_dict.clear();
        self.container_dict.shrink_to(0);
        self.container_indices.clear();
        self.container_indices.shrink_to(self.capacity);

        self.stream.clear();
        self.stream.shrink_to(self.capacity);

        self.message_values.clear();
        self.message_values.shrink_to(0);
        self.message_dict.clear();
        self.message_dict.shrink_to(0);
        self.message_indices.clear();
        self.message_indices.shrink_to(self.capacity);

        self.signature_values.clear();
        self.signature_values.shrink_to(0);
        self.signature_dict.clear();
        self.signature_dict.shrink_to(0);
        self.signature_indices.clear();
        self.signature_indices.shrink_to(self.capacity);

        self.len = 0;
        self.dict_bytes = 0;
    }
}

/// Insert a value into a dictionary builder, returning its dense index.
/// Only allocates when the value is new. Tracks actual dictionary memory
/// via `dict_bytes` — incremented only on new insertions.
///
/// F-1 Performance Fix: moves the owned String into the HashMap (which
/// needs it for future lookups), then clones from the HashMap's stable
/// allocation for the values Vec. This avoids creating an intermediate
/// clone — the HashMap owns the canonical copy.
#[inline]
fn dict_insert(dict: &mut AHashMap<String, u32>, values: &mut Vec<String>, val: &str, dict_bytes: &mut usize) -> u32 {
    if let Some(&idx) = dict.get(val) {
        idx
    } else {
        let idx = values.len() as u32;
        let owned = val.to_string();
        *dict_bytes += owned.len();
        // Move owned into values, then clone the stable reference for dict.
        // Vec<String> entries are never removed during a batch, so the clone
        // source is guaranteed to remain valid.
        values.push(owned);
        dict.insert(values.last().unwrap().clone(), idx);
        idx
    }
}

/// Build a DictionaryArray<UInt32, Utf8> from values + indices.
fn build_dict_array(values: &[String], indices: &[u32]) -> ArrayRef {
    let dict_values = StringArray::from(values.iter().map(|s| s.as_str()).collect::<Vec<_>>());
    let keys = UInt32Array::from(indices.to_vec());
    Arc::new(
        DictionaryArray::<UInt32Type>::try_new(keys, Arc::new(dict_values))
            .expect("Failed to build DictionaryArray"),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_row<'a>(ts: i64, severity: u8, host: &'a str, message: &'a str) -> LogRow<'a> {
        LogRow {
            timestamp_ns: ts,
            severity,
            host,
            process: "test-svc",
            namespace: "default",
            pod: "test-pod-abc123",
            container: "test-container",
            stream: "stdout",
            message,
            signature: message,
            mask_args_json: "[]",
        }
    }

    #[test]
    fn test_batch_builder_produces_valid_arrow() {
        let mut builder = LogBatchBuilder::new(100);

        for i in 0..100 {
            builder.append(&sample_row(
                1712160000_000000000 + i * 1_000_000,
                if i % 10 == 0 { 4 } else { 2 }, // Every 10th is ERROR
                &format!("host-{}", i % 5),
                &format!("Request {} processed in {}ms", i, i * 10),
            ));
        }

        assert_eq!(builder.len(), 100);

        let batch = builder.flush().unwrap();
        assert_eq!(batch.num_rows(), 100);
        assert_eq!(batch.num_columns(), 11);

        // Verify schema
        let schema = batch.schema();
        assert_eq!(schema.field(0).name(), "timestamp_ns");
        assert_eq!(schema.field(1).name(), "severity");
        assert_eq!(schema.field(2).name(), "host");
        assert_eq!(schema.field(8).name(), "message");
        assert_eq!(schema.field(9).name(), "signature");
        assert_eq!(schema.field(10).name(), "mask_args");

        // Verify builder was reset
        assert_eq!(builder.len(), 0);
        assert!(builder.is_empty());
    }

    #[test]
    fn test_dictionary_encoding_on_host_column() {
        let mut builder = LogBatchBuilder::new(100);

        // 100 rows with only 3 unique hosts → dictionary should have 3 entries
        for i in 0..100 {
            let host = match i % 3 {
                0 => "gateway-01",
                1 => "gateway-02",
                _ => "gateway-03",
            };
            builder.append(&sample_row(1712160000 + i, 2, host, "test message"));
        }

        let batch = builder.flush().unwrap();

        // Host column is at index 2 — should be Dictionary(UInt32, LargeUtf8)
        let host_col = batch.column(2);
        let dict = host_col.as_any().downcast_ref::<DictionaryArray<UInt32Type>>().unwrap();

        // Dictionary should have exactly 3 unique values
        assert_eq!(dict.values().len(), 3);
        assert_eq!(dict.len(), 100);
    }

    #[test]
    fn test_empty_flush_returns_error() {
        let mut builder = LogBatchBuilder::new(10);
        let result = builder.flush();
        assert!(result.is_err());
    }

    #[test]
    fn test_stream_encoding() {
        let mut builder = LogBatchBuilder::new(10);

        builder.append(&LogRow {
            timestamp_ns: 1000,
            severity: 2,
            host: "h1",
            process: "p1",
            namespace: "ns",
            pod: "pod",
            container: "c",
            stream: "stdout",
            message: "info line",
            signature: "info line",
            mask_args_json: "[]",
        });
        builder.append(&LogRow {
            timestamp_ns: 2000,
            severity: 4,
            host: "h1",
            process: "p1",
            namespace: "ns",
            pod: "pod",
            container: "c",
            stream: "stderr",
            message: "error line",
            signature: "error line",
            mask_args_json: "[]",
        });

        let batch = builder.flush().unwrap();
        let stream_col = batch.column(7).as_any().downcast_ref::<UInt8Array>().unwrap();
        assert_eq!(stream_col.value(0), 0); // stdout → 0
        assert_eq!(stream_col.value(1), 1); // stderr → 1
    }

    #[test]
    fn test_message_template_dedup_in_dictionary() {
        let mut builder = LogBatchBuilder::new(100);

        // 50 rows with the same message template but different params
        // After template dedup (done upstream), these would map to 1 template.
        // Here we test that the dictionary naturally deduplicates identical strings.
        for _ in 0..50 {
            builder.append(&sample_row(1000, 2, "h1", "Connection accepted"));
        }
        for _ in 0..50 {
            builder.append(&sample_row(2000, 4, "h1", "Connection refused"));
        }

        let batch = builder.flush().unwrap();
        let msg_col = batch.column(8).as_any().downcast_ref::<DictionaryArray<UInt32Type>>().unwrap();

        // Only 2 unique messages
        assert_eq!(msg_col.values().len(), 2);
        assert_eq!(msg_col.len(), 100);
    }
}
