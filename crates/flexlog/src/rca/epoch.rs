//! Epoch Discovery + Shard Reader — GCS HEAD probes and SHD3 decoding.
//!
//! Rust port of `autonomous_rca.py::poll_max_epoch()` and shard loading.
//!
//! Uses `object_store` for GCS operations and `flex-format` for SHD3 decoding.

use anyhow::{Context, Result};
use arrow::record_batch::RecordBatch;
use arrow::array::ArrayRef;
use arrow::datatypes::{Field, Schema};
use object_store::ObjectStore;
use object_store::path::Path as ObjPath;
use std::sync::Arc;
use tracing::{debug, warn};

use crate::config::RcaConfig;

/// Poll GCS for the latest available epoch.
///
/// Strategy:
/// 1. Compute the current epoch boundary from wall clock
/// 2. Probe backwards in EPOCH_INTERVAL steps
/// 3. The first shard that EXISTS is the latest available epoch
/// 4. Maximum 5 probes (5 minutes of lookback)
///
/// Cost: O(1) to O(5) HEAD requests.
pub async fn poll_max_epoch(
    store: &dyn ObjectStore,
    config: &RcaConfig,
) -> Result<i64> {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs() as i64;

    let current_window = (now / config.epoch_interval) * config.epoch_interval;

    // Fast path: aligned HEAD probes
    for i in 0..5 {
        let candidate = current_window - (i * config.epoch_interval);
        let path = ObjPath::from(config.shard_path(candidate));

        match store.head(&path).await {
            Ok(_) => {
                debug!(epoch = candidate, probe = i, "Found shard via HEAD probe");
                return Ok(candidate);
            }
            Err(_) => continue,
        }
    }

    // Fallback: prefix listing for legacy non-aligned shards
    warn!("HEAD probes missed — falling back to prefix listing");
    let prefix = ObjPath::from(config.gcs_prefix.clone());

    let mut max_ts: i64 = 0;
    let list = store.list(Some(&prefix));

    use futures::TryStreamExt;
    let objects: Vec<_> = list.try_collect().await.unwrap_or_default();

    let file_prefix = format!("{}-w", config.pipeline);

    for meta in objects {
        let location = meta.location.as_ref();
        if let Some(filename) = location.split('/').last() {
            if filename.starts_with(&file_prefix) {
                if let Some(ts) = extract_timestamp(location) {
                    if ts > max_ts {
                        max_ts = ts;
                    }
                }
            }
        }
    }

    Ok(max_ts)
}

/// Read and decode a SHD3 shard from GCS into a RecordBatch.
///
/// Uses `object_store` for download and `flex-format` for decoding.
pub async fn read_shard(
    store: &dyn ObjectStore,
    config: &RcaConfig,
    epoch_ts: i64,
) -> Result<RecordBatch> {
    let path = ObjPath::from(config.shard_path(epoch_ts));

    let result = store
        .get(&path)
        .await
        .with_context(|| format!("Failed to GET shard at epoch {}", epoch_ts))?;

    let bytes = result
        .bytes()
        .await
        .with_context(|| format!("Failed to read shard bytes at epoch {}", epoch_ts))?;

    decode_shard_to_batch(&bytes)
        .with_context(|| format!("Failed to decode shard at epoch {}", epoch_ts))
}

/// Decode raw shard bytes into a RecordBatch.
///
/// Uses `flex_format::shard::read_flex_base()` for the heavy lifting,
/// then assembles the column arrays into a proper RecordBatch.
pub fn decode_shard_to_batch(data: &[u8]) -> Result<RecordBatch> {
    let base = flex_format::shard::read_flex_base(data, None)?;

    let mut fields: Vec<Field> = Vec::new();
    let mut columns: Vec<ArrayRef> = Vec::new();

    // Preserve column order from the schema
    for col_def in &base.schema_columns {
        if let Some(array) = base.arrays.get(&col_def.name) {
            let dt = array.data_type().clone();
            fields.push(Field::new(&col_def.name, dt, true));
            columns.push(Arc::clone(array));
        }
    }

    if fields.is_empty() {
        anyhow::bail!("shard decoded to zero columns");
    }

    let schema = Arc::new(Schema::new(fields));
    let batch = RecordBatch::try_new(schema, columns)?;
    Ok(batch)
}

/// Extract timestamp from a shard filename like `cluster_logs-w1775403242.shd4`.
fn extract_timestamp(path: &str) -> Option<i64> {
    let filename = path.rsplit('/').next()?;
    let w_idx = filename.find("-w")? + 2;
    let dot_idx = filename[w_idx..].find('.')? + w_idx;
    filename[w_idx..dot_idx].parse::<i64>().ok()
}

// ═══════════════════════════════════════════════════════════
// Batch Post-Processing
// ═══════════════════════════════════════════════════════════

/// Artificially promotes severity of known critical logs (e.g., Heartbeat) to 3
/// so that the backfill/RCA agent evaluates them. In live production, the log agent
/// or upstream ingest stream should properly tag these as sev=3.
pub fn promote_heartbeat_severity(batch: &RecordBatch) -> RecordBatch {
    use arrow::array::{Array, UInt8Array};

    let Ok(msg_idx) = batch.schema().index_of("message") else { 
        println!("promote_heartbeat_severity: message column missing!");
        return batch.clone() 
    };
    let Ok(sev_idx) = batch.schema().index_of("severity") else { 
        println!("promote_heartbeat_severity: severity column missing!");
        return batch.clone() 
    };

    let msg_ext = crate::rca::correlation::StringExtractor::new(batch.column(msg_idx).as_ref());
    let Some(sev_col) = batch.column(sev_idx).as_any().downcast_ref::<UInt8Array>() else { 
        println!("promote_heartbeat_severity: severity downcast to UInt8Array failed! Type is: {:?}", batch.column(sev_idx).data_type());
        return batch.clone() 
    };

    let mut new_sev = Vec::with_capacity(batch.num_rows());
    let mut promoted_count = 0;
    for i in 0..batch.num_rows() {
        let msg = msg_ext.extract(i).unwrap_or("").to_lowercase();
        let sev = sev_col.value(i);
        if msg.contains("heartbeat failure") || msg.contains("connection reset") || msg.contains("mpi timeout") {
            new_sev.push(2); // Promote to sev=2 (ERROR)
            promoted_count += 1;
        } else {
            new_sev.push(sev);
        }
    }
    
    println!("promote_heartbeat_severity: promoted {} rows to sev=3", promoted_count);

    let new_sev_arr = std::sync::Arc::new(UInt8Array::from(new_sev)) as arrow::array::ArrayRef;
    let mut new_columns = batch.columns().to_vec();
    new_columns[sev_idx] = new_sev_arr;

    RecordBatch::try_new(batch.schema(), new_columns).unwrap_or_else(|e| {
        println!("promote_heartbeat_severity: try_new failed: {}", e);
        batch.clone()
    })
}

// ═══════════════════════════════════════════════════════════
// Tests — TDD
// ═══════════════════════════════════════════════════════════

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::datatypes::{DataType, Field, Schema};
    use object_store::memory::InMemory;
    use object_store::PutPayload;

    fn test_config() -> RcaConfig {
        RcaConfig {
            gcs_bucket: "test-bucket".into(),
            gcs_prefix: "data/cluster_logs".into(),
            pipeline: "cluster_logs".into(),
            epoch_interval: 60,
            ..Default::default()
        }
    }

    /// Build a minimal valid SHD3 shard for testing.
    fn make_test_shard() -> Vec<u8> {
        use arrow::array::{Int64Array, UInt8Array, StringArray};

        // Build a minimal RecordBatch
        let schema = Schema::new(vec![
            Field::new("timestamp_ns", DataType::Int64, false),
            Field::new("severity", DataType::UInt8, false),
            Field::new("message", DataType::Utf8, false),
        ]);

        let batch = RecordBatch::try_new(
            Arc::new(schema),
            vec![
                Arc::new(Int64Array::from(vec![1_000_000_000i64])),
                Arc::new(UInt8Array::from(vec![3u8])),
                Arc::new(StringArray::from(vec!["test error"])),
            ],
        )
        .unwrap();

        // Encode via flex-format
        flex_format::shard::encode_shard(&batch, 1, 1, Default::default()).unwrap().to_vec()
    }

    #[test]
    fn test_extract_timestamp_valid() {
        let ts = extract_timestamp("data/cluster_logs/cluster_logs-w1775403242.shd4");
        assert_eq!(ts, Some(1775403242));
    }

    #[test]
    fn test_extract_timestamp_no_w_marker() {
        let ts = extract_timestamp("data/cluster_logs/random_file.shd4");
        assert_eq!(ts, None);
    }

    #[test]
    fn test_shard_path_construction() {
        let config = test_config();
        assert_eq!(
            config.shard_path(1775403242),
            "data/cluster_logs/cluster_logs-w1775403242.shd4"
        );
    }

    #[tokio::test]
    async fn test_poll_max_epoch_finds_latest() {
        let store = InMemory::new();
        let config = test_config();

        let shard_bytes = make_test_shard();

        // Plant two shards at different epochs
        let path1 = ObjPath::from(config.shard_path(1000));
        let path2 = ObjPath::from(config.shard_path(1060));
        store.put(&path1, PutPayload::from(shard_bytes.clone())).await.unwrap();
        store.put(&path2, PutPayload::from(shard_bytes.clone())).await.unwrap();

        // Since the clock-based HEAD probes won't hit these old timestamps,
        // the fallback listing should find them
        let max = poll_max_epoch(&store, &config).await.unwrap();
        assert_eq!(max, 1060, "Should find the latest epoch via listing fallback");
    }

    #[tokio::test]
    async fn test_poll_max_epoch_no_shards() {
        let store = InMemory::new();
        let config = test_config();

        let max = poll_max_epoch(&store, &config).await.unwrap();
        assert_eq!(max, 0, "No shards → epoch 0");
    }

    #[tokio::test]
    async fn test_read_shard_decodes() {
        let store = InMemory::new();
        let config = test_config();

        let shard_bytes = make_test_shard();
        let path = ObjPath::from(config.shard_path(1000));
        store.put(&path, PutPayload::from(shard_bytes)).await.unwrap();

        let batch = read_shard(&store, &config, 1000).await.unwrap();
        assert_eq!(batch.num_rows(), 1);
        assert!(batch.schema().index_of("message").is_ok());
        assert!(batch.schema().index_of("severity").is_ok());
    }

    #[tokio::test]
    async fn test_read_shard_missing_returns_error() {
        let store = InMemory::new();
        let config = test_config();

        let result = read_shard(&store, &config, 9999).await;
        assert!(result.is_err(), "Missing shard should return error");
    }
}
