//! `log_anomaly` stage — z-score anomaly detection on log message rates.
//!
//! Maintains per-group rolling statistics (EWMA) and flags batches where
//! the message rate deviates significantly from the rolling baseline.

use std::collections::HashMap;
use std::fmt::Write as FmtWrite;
use std::sync::Arc;

use anyhow::Result;
use arrow::array::*;
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use async_trait::async_trait;
use dashmap::DashMap;

use crate::engine::stage::{Stage, StageBatch, StageContext};

/// Configuration for the log_anomaly stage.
#[derive(Debug, Clone)]
pub struct LogAnomalyConfig {
    /// Baseline window for statistics (e.g., "1h").
    pub baseline_window: String,
    /// Z-score threshold for flagging anomalies.
    pub threshold_z_score: f64,
    /// Columns to group by (e.g., ["host", "severity"]).
    pub group_by: Vec<String>,
}

impl Default for LogAnomalyConfig {
    fn default() -> Self {
        Self {
            baseline_window: "1h".to_string(),
            threshold_z_score: 3.0,
            group_by: vec![],
        }
    }
}

/// Rolling statistics for a single group.
#[derive(Debug, Clone)]
struct GroupStats {
    ewma_mean: f64,
    ewma_var: f64,
    observations: u64,
    /// Last epoch in which this group was observed — used for TTL eviction.
    last_seen_epoch: i64,
}

impl GroupStats {
    fn new(epoch: i64) -> Self {
        Self {
            ewma_mean: 0.0,
            ewma_var: 0.0,
            observations: 0,
            last_seen_epoch: epoch,
        }
    }

    fn update(&mut self, value: f64, alpha: f64, epoch: i64) {
        if self.observations == 0 {
            self.ewma_mean = value;
            self.ewma_var = 0.0;
        } else {
            let diff = value - self.ewma_mean;
            self.ewma_mean += alpha * diff;
            self.ewma_var = (1.0 - alpha) * (self.ewma_var + alpha * diff * diff);
        }
        self.observations += 1;
        self.last_seen_epoch = epoch;
    }

    fn z_score(&self, value: f64) -> f64 {
        if self.observations < 2 {
            return 0.0;
        }
        let stddev = self.ewma_var.sqrt().max(1.0);
        (value - self.ewma_mean) / stddev
    }
}

/// Pre-resolved group column — downcast once per batch, used per-row with zero allocation.
enum ResolvedGroupCol<'a> {
    Str(&'a StringArray),
    U8(&'a UInt8Array),
    I64(&'a Int64Array),
    DictStr(&'a DictionaryArray<arrow::datatypes::UInt32Type>, &'a StringArray),
    Missing,
}

/// Resolve group-by columns from the batch schema once. Eliminates per-row downcast.
fn resolve_group_cols<'a>(batch: &'a RecordBatch, group_by: &[String]) -> Vec<ResolvedGroupCol<'a>> {
    group_by.iter().map(|col_name| {
        let Some((idx, _)) = batch.schema().column_with_name(col_name) else {
            return ResolvedGroupCol::Missing;
        };
        let col = batch.column(idx);
        if let Some(arr) = col.as_any().downcast_ref::<StringArray>() {
            ResolvedGroupCol::Str(arr)
        } else if let Some(arr) = col.as_any().downcast_ref::<UInt8Array>() {
            ResolvedGroupCol::U8(arr)
        } else if let Some(arr) = col.as_any().downcast_ref::<Int64Array>() {
            ResolvedGroupCol::I64(arr)
        } else if let Some(dict) = col.as_any().downcast_ref::<DictionaryArray<arrow::datatypes::UInt32Type>>() {
            if let Some(vals) = dict.values().as_any().downcast_ref::<StringArray>() {
                ResolvedGroupCol::DictStr(dict, vals)
            } else {
                ResolvedGroupCol::Missing
            }
        } else {
            ResolvedGroupCol::Missing
        }
    }).collect()
}

/// Write a composite group key for a given row into a pre-allocated buffer (zero allocation).
fn write_group_key(cols: &[ResolvedGroupCol<'_>], row: usize, buf: &mut String) {
    for (i, col) in cols.iter().enumerate() {
        if i > 0 {
            buf.push('|');
        }
        match col {
            ResolvedGroupCol::Str(arr) => {
                if arr.is_null(row) { buf.push_str("null"); } else { buf.push_str(arr.value(row)); }
            }
            ResolvedGroupCol::U8(arr) => {
                if arr.is_null(row) { buf.push_str("null"); } else { let _ = write!(buf, "{}", arr.value(row)); }
            }
            ResolvedGroupCol::I64(arr) => {
                if arr.is_null(row) { buf.push_str("null"); } else { let _ = write!(buf, "{}", arr.value(row)); }
            }
            ResolvedGroupCol::DictStr(dict, vals) => {
                if dict.is_null(row) { buf.push_str("null"); } else {
                    buf.push_str(vals.value(dict.keys().value(row) as usize));
                }
            }
            ResolvedGroupCol::Missing => buf.push('?'),
        }
    }
}

/// Log anomaly detection stage.
pub struct LogAnomalyStage {
    config: LogAnomalyConfig,
    /// Per-group rolling statistics. Key = concatenated group values.
    group_stats: Arc<DashMap<String, GroupStats>>,
    /// EWMA decay factor derived from baseline_window.
    alpha: f64,
    /// State TTL in epochs — groups not seen for this many epochs are evicted.
    state_ttl_epochs: i64,
}

impl LogAnomalyStage {
    pub fn new(config: LogAnomalyConfig) -> Self {
        let alpha = parse_alpha_from_window(&config.baseline_window);
        let state_ttl_epochs = parse_ttl_epochs(&config.baseline_window);
        Self {
            config,
            group_stats: Arc::new(DashMap::new()),
            alpha,
            state_ttl_epochs,
        }
    }
}

#[async_trait]
impl Stage for LogAnomalyStage {
    async fn process(
        &self,
        input: StageBatch,
        _ctx: &StageContext,
    ) -> Result<Vec<StageBatch>> {
        let batch = &input.batch;
        let num_rows = batch.num_rows();
        let epoch = input.epoch;

        if num_rows == 0 {
            return Ok(vec![input]);
        }

        let schema = batch.schema();

        // Pre-resolve group columns ONCE — eliminates per-row downcast and schema lookup.
        let resolved_cols = resolve_group_cols(batch, &self.config.group_by);
        let is_grouped = !self.config.group_by.is_empty();

        // Reusable key buffer — cleared and reused per row throughout this function.
        let mut key_buf = String::with_capacity(64);

        // Pass 1: count per group, inserting HashMap keys only on first occurrence.
        let mut counts: HashMap<String, usize> = HashMap::new();
        if is_grouped {
            for row in 0..num_rows {
                key_buf.clear();
                write_group_key(&resolved_cols, row, &mut key_buf);
                if let Some(c) = counts.get_mut(key_buf.as_str()) {
                    *c += 1;
                } else {
                    counts.insert(key_buf.clone(), 1);
                }
            }
        } else {
            counts.insert("__all__".to_string(), num_rows);
        }

        // Pass 2: update stats per group, build group_scores (no per-row allocations).
        let mut group_scores: HashMap<String, (f64, bool)> = HashMap::with_capacity(counts.len());
        for (group_key, count) in counts {
            let count_f64 = count as f64;
            let mut stats = self.group_stats
                .entry(group_key.clone())
                .or_insert_with(|| GroupStats::new(epoch));
            let z = stats.z_score(count_f64);
            let is_anomaly = z.abs() > self.config.threshold_z_score;
            stats.update(count_f64, self.alpha, epoch);
            drop(stats);
            group_scores.insert(group_key, (z, is_anomaly));
        }

        // Pass 3: per-row scoring — zero allocation (key rebuilt into reused buffer).
        let mut anomaly_scores = Float64Builder::with_capacity(num_rows);
        let mut is_anomaly_flags = BooleanBuilder::with_capacity(num_rows);
        for row in 0..num_rows {
            let (z, is_anom) = if is_grouped {
                key_buf.clear();
                write_group_key(&resolved_cols, row, &mut key_buf);
                group_scores.get(key_buf.as_str()).copied().unwrap_or((0.0, false))
            } else {
                group_scores.get("__all__").copied().unwrap_or((0.0, false))
            };
            anomaly_scores.append_value(z);
            is_anomaly_flags.append_value(is_anom);
        }

        // Extend schema with anomaly columns — reuse existing Arc<Field> pointers.
        let mut fields: Vec<Arc<Field>> = schema.fields().iter().cloned().collect();
        fields.push(Arc::new(Field::new("anomaly_score", DataType::Float64, false)));
        fields.push(Arc::new(Field::new("is_anomaly", DataType::Boolean, false)));

        let mut columns: Vec<ArrayRef> = Vec::with_capacity(batch.num_columns() + 2);
        columns.extend(batch.columns().iter().cloned());
        columns.push(Arc::new(anomaly_scores.finish()));
        columns.push(Arc::new(is_anomaly_flags.finish()));

        let new_schema = Arc::new(Schema::new(fields));
        let new_batch = RecordBatch::try_new(new_schema, columns)?;

        Ok(vec![StageBatch {
            table_name: input.table_name,
            batch: new_batch,
            epoch: input.epoch,
        }])
    }

    fn evict_state(&self, flushed_epoch: i64) {
        let cutoff = flushed_epoch.saturating_sub(self.state_ttl_epochs);
        self.group_stats.retain(|_, stats| stats.last_seen_epoch >= cutoff);
    }

    fn name(&self) -> &str {
        "log_anomaly"
    }
}

/// Parse EWMA alpha from a window duration string.
fn parse_alpha_from_window(window: &str) -> f64 {
    let secs = parse_window_secs(window);
    let n = (secs / 60.0).max(2.0);
    2.0 / (n + 1.0)
}

/// Convert baseline_window to an approximate TTL in epochs (1 epoch ≈ 60s).
fn parse_ttl_epochs(window: &str) -> i64 {
    let secs = parse_window_secs(window);
    ((secs / 60.0) * 2.0).max(10.0) as i64
}

fn parse_window_secs(window: &str) -> f64 {
    let trimmed = window.trim().to_lowercase();
    if trimmed.ends_with('h') {
        trimmed.trim_end_matches('h').parse::<f64>().unwrap_or(1.0) * 3600.0
    } else if trimmed.ends_with('m') {
        trimmed.trim_end_matches('m').parse::<f64>().unwrap_or(60.0) * 60.0
    } else if trimmed.ends_with('s') {
        trimmed.trim_end_matches('s').parse::<f64>().unwrap_or(3600.0)
    } else {
        3600.0
    }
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

    fn make_host_batch(host: &str, n_rows: usize) -> RecordBatch {
        let hosts: Vec<&str> = vec![host; n_rows];
        let severity: Vec<u8> = vec![4u8; n_rows];
        let messages: Vec<String> = (0..n_rows).map(|i| format!("error {}", i)).collect();
        let msg_refs: Vec<&str> = messages.iter().map(|s| s.as_str()).collect();

        RecordBatch::try_from_iter(vec![
            ("host", Arc::new(StringArray::from(hosts)) as ArrayRef),
            ("severity", Arc::new(UInt8Array::from(severity)) as ArrayRef),
            ("message", Arc::new(StringArray::from(msg_refs)) as ArrayRef),
        ])
        .unwrap()
    }

    #[tokio::test]
    async fn test_anomaly_normal_traffic() {
        let stage = LogAnomalyStage::new(LogAnomalyConfig {
            threshold_z_score: 3.0,
            group_by: vec![],
            ..Default::default()
        });
        let ctx = make_test_context();

        for _ in 0..10 {
            let batch = make_host_batch("host-a", 100);
            let input = StageBatch::new(batch, 1000);
            let result = stage.process(input, &ctx).await.unwrap();

            let output = &result[0].batch;
            assert!(output.schema().column_with_name("anomaly_score").is_some());
            assert!(output.schema().column_with_name("is_anomaly").is_some());
        }

        let batch = make_host_batch("host-a", 100);
        let input = StageBatch::new(batch, 1000);
        let result = stage.process(input, &ctx).await.unwrap();
        let output = &result[0].batch;

        let (score_idx, _) = output.schema().column_with_name("anomaly_score").unwrap();
        let scores = output.column(score_idx).as_any().downcast_ref::<Float64Array>().unwrap();

        let z = scores.value(0);
        assert!(z.abs() < 3.0, "Normal traffic z-score should be < 3.0, got {}", z);
    }

    #[tokio::test]
    async fn test_anomaly_spike_detected() {
        let stage = LogAnomalyStage::new(LogAnomalyConfig {
            threshold_z_score: 2.0,
            group_by: vec![],
            ..Default::default()
        });
        let ctx = make_test_context();

        for _ in 0..20 {
            let batch = make_host_batch("host-a", 10);
            let input = StageBatch::new(batch, 1000);
            stage.process(input, &ctx).await.unwrap();
        }

        let batch = make_host_batch("host-a", 500);
        let input = StageBatch::new(batch, 1000);
        let result = stage.process(input, &ctx).await.unwrap();
        let output = &result[0].batch;

        let (anom_idx, _) = output.schema().column_with_name("is_anomaly").unwrap();
        let anomaly_flags = output.column(anom_idx).as_any().downcast_ref::<BooleanArray>().unwrap();

        let any_anomaly = (0..anomaly_flags.len()).any(|i| anomaly_flags.value(i));
        assert!(any_anomaly, "50× spike should trigger anomaly detection");
    }

    #[tokio::test]
    async fn test_anomaly_per_host_grouping() {
        let stage = LogAnomalyStage::new(LogAnomalyConfig {
            threshold_z_score: 2.0,
            group_by: vec!["host".to_string()],
            ..Default::default()
        });
        let ctx = make_test_context();

        for _ in 0..20 {
            let batch_a = make_host_batch("host-a", 10);
            stage.process(StageBatch::new(batch_a, 1000), &ctx).await.unwrap();
            let batch_b = make_host_batch("host-b", 10);
            stage.process(StageBatch::new(batch_b, 1000), &ctx).await.unwrap();
        }

        let batch_a = make_host_batch("host-a", 500);
        let result_a = stage.process(StageBatch::new(batch_a, 1000), &ctx).await.unwrap();
        let output_a = &result_a[0].batch;
        let (score_idx, _) = output_a.schema().column_with_name("anomaly_score").unwrap();
        let scores_a = output_a.column(score_idx).as_any().downcast_ref::<Float64Array>().unwrap();
        let z_a = scores_a.value(0);

        let batch_b = make_host_batch("host-b", 10);
        let result_b = stage.process(StageBatch::new(batch_b, 1000), &ctx).await.unwrap();
        let output_b = &result_b[0].batch;
        let scores_b = output_b.column(score_idx).as_any().downcast_ref::<Float64Array>().unwrap();
        let z_b = scores_b.value(0);

        assert!(
            z_a.abs() > z_b.abs(),
            "host-a (spiking) z={} should be higher than host-b (normal) z={}",
            z_a, z_b
        );
    }

    #[tokio::test]
    async fn test_anomaly_ewma_baseline_adapts() {
        let stage = LogAnomalyStage::new(LogAnomalyConfig {
            threshold_z_score: 3.0,
            group_by: vec![],
            baseline_window: "5m".to_string(),
        });
        let ctx = make_test_context();

        for _ in 0..10 {
            let batch = make_host_batch("host-a", 10);
            stage.process(StageBatch::new(batch, 1000), &ctx).await.unwrap();
        }

        for _ in 0..30 {
            let batch = make_host_batch("host-a", 50);
            stage.process(StageBatch::new(batch, 1000), &ctx).await.unwrap();
        }

        let batch = make_host_batch("host-a", 50);
        let result = stage.process(StageBatch::new(batch, 1000), &ctx).await.unwrap();
        let output = &result[0].batch;

        let (anom_idx, _) = output.schema().column_with_name("is_anomaly").unwrap();
        let flags = output.column(anom_idx).as_any().downcast_ref::<BooleanArray>().unwrap();

        let any_anomaly = (0..flags.len()).any(|i| flags.value(i));
        assert!(!any_anomaly, "After baseline adapts, 50 rows should be normal");
    }
}
