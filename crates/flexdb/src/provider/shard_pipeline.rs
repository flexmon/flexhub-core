//! Generic shard pipeline — shared unfold state machine for FlexDB scan execution.
//!
//! All three format providers (GFB, MFB, H3F) share the same streaming pattern:
//! 1. Load shard data (async I/O)
//! 2. Generate epoch batches from loaded data (CPU-bound)
//! 3. Yield batches one-at-a-time with prefetch of next shard
//! 4. Filter out empty batches
//!
//! This module parameterizes that pattern with two closures:
//! - `load_fn`: async shard loading (format-specific I/O)
//! - `batches_fn`: epoch batch generation (format-specific decoding)

use arrow::datatypes::SchemaRef;
use arrow::record_batch::RecordBatch;
use datafusion::error::Result as DFResult;
use datafusion::execution::SendableRecordBatchStream;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::metrics::{BaselineMetrics, ExecutionPlanMetricsSet, MetricBuilder};
use futures::{Future, StreamExt};

use crate::catalog::manifest::ShardEntry;


/// Build a streaming RecordBatch pipeline over a list of shards.
///
/// The pipeline:
/// 1. Iterates shards sequentially
/// 2. Loads each shard via `load_fn` (async, format-specific)
/// 3. Generates all epoch batches via `batches_fn` (sync, format-specific)
/// 4. Yields batches one-at-a-time, prefetching the next shard
/// 5. Filters out empty batches
///
/// # Type Parameters
/// - `S`: Loaded shard data type (e.g. `CachedShard`, `HashMap<u32, Arc<dyn Array>>`)
/// - `L`: Async shard loader closure
/// - `B`: Sync batch generator closure
///
/// # Arguments
/// - `shards`: Ordered list of shards to process
/// - `data_dir`: Base directory for shard paths
/// - `output_schema`: Schema for the output stream
/// - `load_fn`: `Fn(shard_path: String, shard: ShardEntry) -> Future<DFResult<S>>`
/// - `batches_fn`: `Fn(shard: &ShardEntry, data: &S) -> Vec<DFResult<RecordBatch>>`
pub fn build_shard_pipeline<S, L, LFut, B>(
    shards: Vec<ShardEntry>,
    data_dir: String,
    output_schema: SchemaRef,
    load_fn: L,
    batches_fn: B,
    metrics: &ExecutionPlanMetricsSet,
    partition: usize,
) -> SendableRecordBatchStream
where
    S: Send + 'static,
    L: Fn(String, ShardEntry) -> LFut + Send + Clone + 'static,
    LFut: Future<Output = DFResult<S>> + Send + 'static,
    B: Fn(&ShardEntry, &S) -> Vec<DFResult<RecordBatch>> + Send + Clone + 'static,
{
    // Scan-level metrics so `/query` can report rows_scanned / bytes_scanned:
    //   output_rows   — raw rows produced by the scan (BaselineMetrics)
    //   bytes_scanned — decoded in-memory bytes processed by the scan
    // These populate as the stream is polled and are read after execution.
    let baseline = BaselineMetrics::new(metrics, partition);
    let bytes_scanned = MetricBuilder::new(metrics).counter("bytes_scanned", partition);

    let stream = futures::stream::iter(shards)
        .map(move |shard| {
            let load = load_fn.clone();
            let gen = batches_fn.clone();
            let data_dir = data_dir.clone();

            async move {
                let shard_path = make_shard_path(&data_dir, &shard.file);
                let mut output_batches = Vec::new();

                match load(shard_path, shard.clone()).await {
                    Ok(data) => {
                        let generated = gen(&shard, &data);
                        for res in generated {
                            output_batches.push(res);
                        }
                    }
                    Err(e) => {
                        let err_str = e.to_string();
                        if err_str.contains("not found") || err_str.contains("404")
                            || err_str.contains("NotFound") || err_str.contains("No such file") {
                            // Shard not found, likely not written yet (streaming epoch skip)
                            tracing::debug!("Shard not found (skipping): {}", shard.file);
                        } else {
                            output_batches.push(Err(e));
                        }
                    }
                }

                futures::stream::iter(output_batches)
            }
        })
        // Fetch up to `shard_prefetch()` shards concurrently, yielding results in
        // original order. Each in-flight shard is held decoded until its batches
        // are consumed, so this bounds the scan's memory (≈ prefetch × decoded
        // shard size, per partition) as well as hiding object-store latency.
        .buffered(shard_prefetch())
        .flatten()
        .filter(|result| {
            let keep = match result {
                Ok(batch) => batch.num_rows() > 0,
                Err(_) => true,
            };
            futures::future::ready(keep)
        })
        .map(move |result| {
            // Record scan metrics for each emitted batch (the raw rows/bytes the
            // scan produced, before any downstream aggregation).
            if let Ok(ref batch) = result {
                baseline.record_output(batch.num_rows());
                bytes_scanned.add(batch.get_array_memory_size());
            }
            result
        });

    Box::pin(RecordBatchStreamAdapter::new(
        output_schema,
        stream,
    ))
}


/// Default shards fetched concurrently per scan partition. Sized to hide
/// object-store (GCS) request latency.
pub const DEFAULT_SHARD_PREFETCH: usize = 64;

static SHARD_PREFETCH: std::sync::atomic::AtomicUsize =
    std::sync::atomic::AtomicUsize::new(DEFAULT_SHARD_PREFETCH);

/// Set the process-wide shard prefetch depth (from autotune; minimum 1).
pub fn set_shard_prefetch(n: usize) {
    SHARD_PREFETCH.store(n.max(1), std::sync::atomic::Ordering::Relaxed);
}

/// Current shard prefetch depth.
pub fn shard_prefetch() -> usize {
    SHARD_PREFETCH.load(std::sync::atomic::Ordering::Relaxed).max(1)
}

/// Build shard path from data_dir + filename.
#[inline]
fn make_shard_path(data_dir: &str, file: &str) -> String {
    if data_dir.is_empty() {
        file.to_string()
    } else {
        format!("{}/{}", data_dir, file)
    }
}
