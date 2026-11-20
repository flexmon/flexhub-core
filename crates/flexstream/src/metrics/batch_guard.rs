//! Aspect-oriented per-batch metrics guard.
//!
//! `BatchMetricsGuard` is constructed at the top of each batch iteration
//! in the partition processing loop. It accumulates processing state during
//! the batch and emits all common metrics on `finish()`, regardless of which
//! code path (composable stages, L2 windowed, L1 legacy, or passthrough)
//! processed the batch.
//!
//! This eliminates duplicated metric emission logic across 4 code paths,
//! ensuring new metrics are added in exactly one place.

use super::prometheus::FlexStreamMetrics;
use std::sync::Arc;
use std::time::{Instant, SystemTime, UNIX_EPOCH};

/// RAII-style per-batch metrics guard.
///
/// # Usage
/// ```rust,ignore
/// let mut guard = BatchMetricsGuard::new(&shared.metrics, partition);
/// // ... processing ...
/// guard.record_decode(decode_ms);
/// guard.set_event_time(watermark);
/// guard.record_loopback(count, "table");
/// guard.finish(); // emits all common metrics
/// ```
pub struct BatchMetricsGuard {
    metrics: Arc<FlexStreamMetrics>,
    partition_label: String,
    start: Instant,
    finished: bool,

    // ─── Accumulated state ───
    max_event_time: i64,
    decode_ms: u128,
    batch_processing_ms: Option<u128>,
    loopback_count: u64,
    loopback_table: Option<String>,
}

impl BatchMetricsGuard {
    /// Create a new guard at the start of a batch iteration.
    pub fn new(metrics: Arc<FlexStreamMetrics>, partition: i32) -> Self {
        Self {
            metrics,
            partition_label: partition.to_string(),
            start: Instant::now(),
            finished: false,
            max_event_time: 0,
            decode_ms: 0,
            batch_processing_ms: None,
            loopback_count: 0,
            loopback_table: None,
        }
    }

    /// Record the max event time (watermark) seen in this batch.
    /// Can be called multiple times; retains the maximum value.
    pub fn set_event_time(&mut self, t: i64) {
        if t > self.max_event_time {
            self.max_event_time = t;
        }
    }

    /// Record Avro decode latency for this batch (additive).
    pub fn record_decode(&mut self, ms: u128) {
        self.decode_ms += ms;
    }

    /// Provide an explicit batch processing time override.
    /// If not set, `finish()` uses `start.elapsed()` as the total batch latency.
    pub fn set_batch_processing_ms(&mut self, ms: u128) {
        self.batch_processing_ms = Some(ms);
    }

    /// Record loopback records published in this batch.
    pub fn record_loopback(&mut self, count: u64, table: &str) {
        self.loopback_count += count;
        self.loopback_table = Some(table.to_string());
    }

    /// Emit all accumulated metrics. Must be called exactly once per batch.
    ///
    /// Records:
    /// - `batches_processed` (counter, per partition)
    /// - `batch_latency_ms` (histogram, per partition)
    /// - `event_time_skew_seconds` (gauge, per partition)
    /// - `avro_decode_latency_ms` (histogram, if decode was recorded)
    /// - `loopback_published` (counter, if loopback was recorded)
    pub fn finish(mut self) {
        self.finished = true;

        // ─── batches_processed ───
        self.metrics
            .batches_processed
            .with_label_values(&[&self.partition_label])
            .inc();

        // ─── batch_latency_ms ───
        let latency_ms = self
            .batch_processing_ms
            .unwrap_or_else(|| self.start.elapsed().as_millis());
        self.metrics
            .batch_latency_ms
            .with_label_values(&[&self.partition_label])
            .observe(latency_ms as f64);

        // ─── avro_decode_latency_ms ───
        if self.decode_ms > 0 {
            self.metrics
                .avro_decode_latency_ms
                .observe(self.decode_ms as f64);
        }

        // ─── event_time_skew_seconds ───
        if self.max_event_time > 0 {
            let now_s = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_secs() as i64;
            // Normalize: millis → seconds if needed
            let event_s = if self.max_event_time > 1_000_000_000_000 {
                self.max_event_time / 1000
            } else {
                self.max_event_time
            };
            let skew_s = (now_s - event_s).max(0);
            self.metrics
                .event_time_skew_seconds
                .with_label_values(&[&self.partition_label])
                .set(skew_s);
        }

        // ─── loopback_published ───
        if self.loopback_count > 0 {
            if let Some(ref table) = self.loopback_table {
                self.metrics
                    .loopback_published
                    .with_label_values(&[table])
                    .inc_by(self.loopback_count);
            }
        }
    }
}

impl Drop for BatchMetricsGuard {
    fn drop(&mut self) {
        #[cfg(debug_assertions)]
        {
            if !self.finished {
                // In debug mode, warn loudly — a code path forgot to call finish()
                tracing::error!(
                    partition = %self.partition_label,
                    "BatchMetricsGuard dropped without finish() — metrics lost!"
                );
            }
        }

        // In release mode, silently emit metrics as a safety net if finish() was missed
        #[cfg(not(debug_assertions))]
        {
            if !self.finished {
                self.finished = true;
                self.metrics
                    .batches_processed
                    .with_label_values(&[&self.partition_label])
                    .inc();
                let now_s = SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_secs() as i64;
                if self.max_event_time > 0 {
                    let event_s = if self.max_event_time > 1_000_000_000_000 {
                        self.max_event_time / 1000
                    } else {
                        self.max_event_time
                    };
                    let skew_s = (now_s - event_s).max(0);
                    self.metrics
                        .event_time_skew_seconds
                        .with_label_values(&[&self.partition_label])
                        .set(skew_s);
                }
            }
        }
    }
}
