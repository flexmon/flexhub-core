use anyhow::Result;
use arrow::array::*;
use arrow::compute;
use arrow::datatypes::{DataType, Field};
use arrow::record_batch::RecordBatch;
use async_trait::async_trait;
use smallvec::SmallVec;
use std::sync::Arc;

use crate::engine::stage::{Stage, StageBatch, StageContext};

/// Linear interpolation stage — distributes additive values across time buckets.
///
/// Splits records spanning [record_ts - delta, record_ts] into multiple bucket records,
/// distributing additive columns proportionally and replicating non-additive columns.
pub struct LinearInterpolateStage {
    pub target_table: Option<String>,
    pub interval: u64,  // seconds per bucket
    pub key_columns: Vec<String>,
    pub time_field: String,
    pub delta_field: String,
    pub delta_default: i64,
    pub delta_max: i64,
    pub distribute_columns: Vec<DistributeColumn>,
    pub replicate_columns: Vec<String>,
}

#[derive(Clone)]
pub struct DistributeColumn {
    pub source: String,
    pub output: String,
}

#[async_trait]
impl Stage for LinearInterpolateStage {
    async fn process(&self, input: StageBatch, _ctx: &StageContext) -> Result<Vec<StageBatch>> {
        // Target table filter
        if let Some(ref target) = self.target_table {
            if input.table_name.as_deref() != Some(target) {
                return Ok(vec![input]);
            }
        }

        let batch = interpolate_batch(
            &input.batch,
            self.interval,
            &self.key_columns,
            &self.time_field,
            &self.delta_field,
            self.delta_default,
            self.delta_max,
            &self.distribute_columns,
            &self.replicate_columns,
        )?;

        Ok(vec![StageBatch {
            table_name: input.table_name,
            batch,
            epoch: input.epoch,
        }])
    }

    fn name(&self) -> &str { "linear_interpolate" }
}

#[allow(clippy::too_many_arguments)]
fn interpolate_batch(
    batch: &RecordBatch,
    interval: u64,
    key_columns: &[String],
    time_field: &str,
    delta_field: &str,
    delta_default: i64,
    delta_max: i64,
    distribute_columns: &[DistributeColumn],
    replicate_columns: &[String],
) -> Result<RecordBatch> {
    let num_rows = batch.num_rows();
    if num_rows == 0 {
        return Ok(batch.clone());
    }

    // ✅ Pre-resolve ALL column indices ONCE
    let time_idx = batch.schema().index_of(time_field)?;
    let delta_idx = batch.schema().index_of(delta_field)?;

    // ✅ Pre-downcast time and delta arrays ONCE
    let time_arr = batch.column(time_idx).as_any()
        .downcast_ref::<Int64Array>()
        .ok_or_else(|| anyhow::anyhow!("Time field must be Int64"))?;

    let delta_arr = batch.column(delta_idx).as_any()
        .downcast_ref::<Int64Array>()
        .ok_or_else(|| anyhow::anyhow!("Delta field must be Int64"))?;

    // Pre-resolve distribute column indices
    let mut dist_indices = Vec::with_capacity(distribute_columns.len());
    for col in distribute_columns {
        dist_indices.push(batch.schema().index_of(&col.source)?);
    }

    // Pre-resolve replicate column indices
    let mut rep_indices = Vec::with_capacity(replicate_columns.len());
    for col in replicate_columns {
        rep_indices.push(batch.schema().index_of(col)?);
    }

    // Calculate bucket assignments for each row
    let mut row_buckets: Vec<SmallVec<[(i64, f64); 4]>> = Vec::with_capacity(num_rows);

    for row_idx in 0..num_rows {
        let record_ts = time_arr.value(row_idx) / 1000;  // ms → s
        // Fall back to `delta_default` when delta is null OR resolves
        // to ≤0 seconds. delta=0 is the natural LAG output on FIRST
        // OBSERVATION of a key (no prior state to subtract from).
        // Without this coercion, first-obs records would produce
        // ts_start = ts_end → single-bucket spike at record_ts, which
        // — for sources whose terminals emit synchronized at 5-min-
        // aligned times — creates visible periodic bumps in the
        // aggregated output. Convert first, then check ≤0 so that
        // sub-second raw values (e.g. 500 ms → 0 s after integer
        // division) also fall through to the default.
        let raw_delta_secs = if delta_arr.is_null(row_idx) {
            0
        } else {
            delta_arr.value(row_idx) / 1000  // ms → s (integer div)
        };
        let delta = if raw_delta_secs <= 0 {
            delta_default
        } else {
            raw_delta_secs.min(delta_max)
        };

        let ts_start = record_ts - delta;
        let ts_end = record_ts;

        // Calculate overlapping buckets
        let buckets = calculate_buckets(ts_start, ts_end, interval);
        row_buckets.push(buckets);
    }

    // Count total output rows
    let total_output_rows: usize = row_buckets.iter().map(|b| b.len()).sum();

    // ✅ Build output arrays in BATCH mode
    let mut output_arrays: Vec<Arc<dyn Array>> = Vec::new();
    let mut output_fields: Vec<Arc<Field>> = Vec::new();

    // 1. Replicate key columns and non-additive columns.
    // SKIP any existing `bucket_ts` column from the input — we replace it with our
    // freshly-computed bucket_ts below. (Some upstream sources e.g. l2.mach3 carry
    // their own bucket_ts; without this skip we'd end up with TWO bucket_ts columns,
    // and Arrow's schema.index_of returns the FIRST match — which is the now-stale
    // input column, breaking downstream filters and window_assign.)
    let schema = batch.schema();
    for field_idx in 0..batch.num_columns() {
        let field = schema.field(field_idx);

        // Check if this is a distribute column source (skip for now, handled later)
        if distribute_columns.iter().any(|dc| dc.source.as_str() == field.name()) {
            continue;
        }

        // Skip fields whose name matches a distribute output — otherwise we end
        // up with two columns of the same name (the pre-existing null column
        // carried through from the union schema + the distributed value we
        // append below). Arrow's column_by_name returns the FIRST match, which
        // would be the null one, silently zeroing out downstream aggregations.
        // Same shape as the bucket_ts skip below.
        if distribute_columns.iter().any(|dc| dc.output.as_str() == field.name()) {
            continue;
        }

        // Skip pre-existing bucket_ts — we re-append it with fresh values below.
        if field.name() == "bucket_ts" {
            continue;
        }

        // Replicate this column
        let source_col = batch.column(field_idx);
        let replicated = replicate_column(source_col, &row_buckets, total_output_rows)?;

        output_fields.push(Arc::new(field.clone()));
        output_arrays.push(replicated);
    }

    // 2. Add bucket_ts column
    let bucket_ts_arr = build_bucket_ts_array(&row_buckets, total_output_rows);
    output_fields.push(Arc::new(Field::new("bucket_ts", DataType::Int64, false)));
    output_arrays.push(Arc::new(bucket_ts_arr));

    // 3. Distribute additive columns (always output as Float64 for precision)
    for (dist_col, &src_idx) in distribute_columns.iter().zip(&dist_indices) {
        let source_col = batch.column(src_idx);
        let distributed = distribute_column(source_col, &row_buckets, total_output_rows)?;

        output_fields.push(Arc::new(Field::new(
            &dist_col.output,
            DataType::Float64,
            true,
        )));
        output_arrays.push(distributed);
    }

    // ✅ Single RecordBatch construction
    let schema = arrow::datatypes::Schema::new(output_fields);
    Ok(RecordBatch::try_new(Arc::new(schema), output_arrays)?)
}

/// Calculate bucket timestamps and fractions for a time span.
/// Returns [(bucket_ts, fraction), ...]
fn calculate_buckets(ts_start: i64, ts_end: i64, interval: u64) -> SmallVec<[(i64, f64); 4]> {
    let interval_i64 = interval as i64;
    let span = (ts_end - ts_start).max(1);

    let first_bucket = (ts_start / interval_i64) * interval_i64;
    let last_bucket = (ts_end / interval_i64) * interval_i64;

    let mut buckets = SmallVec::new();

    let mut bucket = first_bucket;
    while bucket <= last_bucket {
        let bucket_start = bucket;
        let bucket_end = bucket + interval_i64;

        let overlap_start = ts_start.max(bucket_start);
        let overlap_end = ts_end.min(bucket_end);
        let overlap = (overlap_end - overlap_start).max(0);

        if overlap > 0 {
            let fraction = overlap as f64 / span as f64;
            buckets.push((bucket * 1000, fraction));  // Convert back to ms
        }

        bucket += interval_i64;
    }

    if buckets.is_empty() {
        buckets.push((last_bucket * 1000, 1.0));
    }

    buckets
}

/// Build bucket_ts array from bucket assignments.
fn build_bucket_ts_array(row_buckets: &[SmallVec<[(i64, f64); 4]>], total_rows: usize) -> Int64Array {
    let mut builder = Int64Builder::with_capacity(total_rows);
    for buckets in row_buckets {
        for &(bucket_ts, _) in buckets {
            builder.append_value(bucket_ts);
        }
    }
    builder.finish()
}

/// Replicate column values across buckets using arrow::compute::take.
fn replicate_column(
    col: &Arc<dyn Array>,
    row_buckets: &[SmallVec<[(i64, f64); 4]>],
    total_rows: usize,
) -> Result<Arc<dyn Array>> {
    let mut indices = Vec::with_capacity(total_rows);
    for (row_idx, buckets) in row_buckets.iter().enumerate() {
        for _ in buckets {
            indices.push(row_idx as u32);
        }
    }

    let indices_arr = UInt32Array::from(indices);
    let result = compute::take(col.as_ref(), &indices_arr, None)?;
    Ok(result)
}

/// Distribute column values proportionally across buckets.
/// Always outputs Float64 to preserve fractional precision.
fn distribute_column(
    col: &Arc<dyn Array>,
    row_buckets: &[SmallVec<[(i64, f64); 4]>],
    total_rows: usize,
) -> Result<Arc<dyn Array>> {
    let mut builder = Float64Builder::with_capacity(total_rows);

    // Handle different input types, always output Float64
    match col.data_type() {
        DataType::Int64 => {
            let src = col.as_any().downcast_ref::<Int64Array>().unwrap();

            for (row_idx, buckets) in row_buckets.iter().enumerate() {
                if src.is_null(row_idx) {
                    for _ in buckets {
                        builder.append_null();
                    }
                } else {
                    let value = src.value(row_idx) as f64;
                    for &(_, fraction) in buckets {
                        builder.append_value(value * fraction);
                    }
                }
            }
        }
        DataType::Float64 => {
            let src = col.as_any().downcast_ref::<Float64Array>().unwrap();

            for (row_idx, buckets) in row_buckets.iter().enumerate() {
                if src.is_null(row_idx) {
                    for _ in buckets {
                        builder.append_null();
                    }
                } else {
                    let value = src.value(row_idx);
                    for &(_, fraction) in buckets {
                        builder.append_value(value * fraction);
                    }
                }
            }
        }
        _ => return Err(anyhow::anyhow!("Unsupported distribute column type: {:?}", col.data_type())),
    }

    Ok(Arc::new(builder.finish()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::datatypes::Schema;

    #[test]
    fn test_calculate_buckets() {
        // Time span: 14:01:15 - 14:03:45 (150s)
        // Buckets: 14:01:00, 14:02:00, 14:03:00
        let ts_start = 14 * 3600 + 1 * 60 + 15;  // 14:01:15
        let ts_end = 14 * 3600 + 3 * 60 + 45;    // 14:03:45
        let interval = 60;  // 1 minute

        let buckets = calculate_buckets(ts_start, ts_end, interval);
        assert_eq!(buckets.len(), 3);

        // First bucket: 14:01:00, overlap = 45s, fraction = 45/150 = 0.30
        assert_eq!(buckets[0].0, 14 * 3600 * 1000 + 1 * 60 * 1000);
        assert!((buckets[0].1 - 0.30).abs() < 0.01);

        // Second bucket: 14:02:00, overlap = 60s, fraction = 60/150 = 0.40
        assert_eq!(buckets[1].0, 14 * 3600 * 1000 + 2 * 60 * 1000);
        assert!((buckets[1].1 - 0.40).abs() < 0.01);

        // Third bucket: 14:03:00, overlap = 45s, fraction = 45/150 = 0.30
        assert_eq!(buckets[2].0, 14 * 3600 * 1000 + 3 * 60 * 1000);
        assert!((buckets[2].1 - 0.30).abs() < 0.01);
    }

    #[tokio::test]
    async fn test_linear_interpolate() {
        let stage = LinearInterpolateStage {
            target_table: None,
            interval: 60,
            key_columns: vec!["macaddr".to_string()],
            time_field: "record_ts".to_string(),
            delta_field: "delta_record_ts".to_string(),
            delta_default: 150,
            delta_max: 300,
            distribute_columns: vec![
                DistributeColumn {
                    source: "byte_count_delta".to_string(),
                    output: "byte_count_delta".to_string(),
                },
            ],
            replicate_columns: vec!["macaddr".to_string()],
        };

        // Create test batch
        let schema = Arc::new(Schema::new(vec![
            Field::new("macaddr", DataType::Utf8, false),
            Field::new("record_ts", DataType::Int64, false),
            Field::new("delta_record_ts", DataType::Int64, false),
            Field::new("byte_count_delta", DataType::Int64, false),
        ]));

        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(StringArray::from(vec!["aa:bb:cc"])),
                Arc::new(Int64Array::from(vec![14 * 3600 * 1000 + 3 * 60 * 1000 + 45 * 1000])),  // 14:03:45
                Arc::new(Int64Array::from(vec![150])),  // 150s delta
                Arc::new(Int64Array::from(vec![1000])),  // 1000 bytes
            ],
        ).unwrap();

        let input = StageBatch {
            table_name: None,
            batch,
            epoch: 0,
        };

        let ctx = StageContext::test_default();

        let result = stage.process(input, &ctx).await.unwrap();
        assert_eq!(result.len(), 1);

        let interpolated = &result[0].batch;
        // Should produce 3 rows (one per bucket)
        assert_eq!(interpolated.num_rows(), 3);

        // Check distributed bytes sum to original (now Float64)
        let bytes_idx = interpolated.schema().index_of("byte_count_delta").unwrap();
        let bytes = interpolated.column(bytes_idx).as_any().downcast_ref::<Float64Array>().unwrap();
        let total: f64 = (0..3).map(|i| bytes.value(i)).sum();
        assert!((total - 1000.0).abs() < 0.01);
    }

    /// Regression: a record with delta_record_ts = 0 (first-observation
    /// from LAG state) must fall back to delta_default so its bytes are
    /// spread across delta_default seconds' worth of buckets, NOT
    /// concentrated into the single bucket containing record_ts. Prior
    /// to the fix, delta=0 produced a single-bucket spike that showed up
    /// as visible periodic bumps in aggregated L2 output when the source
    /// emits terminals synchronized at cadence-aligned times.
    #[tokio::test]
    async fn test_delta_zero_falls_back_to_default() {
        let stage = LinearInterpolateStage {
            target_table: None,
            interval: 60,
            key_columns: vec!["macaddr".to_string()],
            time_field: "record_ts".to_string(),
            delta_field: "delta_record_ts".to_string(),
            delta_default: 150,   // seconds — the expected spread on first-obs
            delta_max: 360,
            distribute_columns: vec![DistributeColumn {
                source: "byte_count_delta".to_string(),
                output: "byte_count_delta".to_string(),
            }],
            replicate_columns: vec!["macaddr".to_string()],
        };
        let schema = Arc::new(Schema::new(vec![
            Field::new("macaddr", DataType::Utf8, false),
            Field::new("record_ts", DataType::Int64, false),
            Field::new("delta_record_ts", DataType::Int64, false),
            Field::new("byte_count_delta", DataType::Int64, false),
        ]));
        // record_ts = 14:03:45.000 (ms), delta = 0 → should behave like
        // delta = 150 secs → spans 14:01:15 → 14:03:45 → 3 buckets.
        let record_ts_ms = (14 * 3600 + 3 * 60 + 45) * 1000;
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(StringArray::from(vec!["aa:bb:cc"])),
                Arc::new(Int64Array::from(vec![record_ts_ms])),
                Arc::new(Int64Array::from(vec![0i64])),   // first-obs delta
                Arc::new(Int64Array::from(vec![1000])),
            ],
        ).unwrap();
        let input = StageBatch { table_name: None, batch, epoch: 0 };
        let ctx = StageContext::test_default();
        let result = stage.process(input, &ctx).await.unwrap();
        let out = &result[0].batch;
        // With delta_default=150 → 3 buckets (14:01, 14:02, 14:03) — same
        // shape as if delta had been 150 explicitly.
        assert_eq!(out.num_rows(), 3,
            "delta=0 must fall back to delta_default (3 buckets), NOT collapse to 1");
        // Total bytes preserved across buckets.
        let bytes = out.column(out.schema().index_of("byte_count_delta").unwrap())
            .as_any().downcast_ref::<Float64Array>().unwrap();
        let total: f64 = (0..3).map(|i| bytes.value(i)).sum();
        assert!((total - 1000.0).abs() < 0.01,
            "distributed bytes must sum to original 1000, got {}", total);
    }

    /// Regression: null delta (as opposed to 0) falls back the same way
    /// — this exercised the pre-fix code path too but confirms the
    /// null case still works after refactor.
    #[tokio::test]
    async fn test_delta_null_falls_back_to_default() {
        let stage = LinearInterpolateStage {
            target_table: None,
            interval: 60,
            key_columns: vec!["macaddr".to_string()],
            time_field: "record_ts".to_string(),
            delta_field: "delta_record_ts".to_string(),
            delta_default: 150,
            delta_max: 360,
            distribute_columns: vec![DistributeColumn {
                source: "byte_count_delta".to_string(),
                output: "byte_count_delta".to_string(),
            }],
            replicate_columns: vec!["macaddr".to_string()],
        };
        let schema = Arc::new(Schema::new(vec![
            Field::new("macaddr", DataType::Utf8, false),
            Field::new("record_ts", DataType::Int64, false),
            Field::new("delta_record_ts", DataType::Int64, true),
            Field::new("byte_count_delta", DataType::Int64, false),
        ]));
        let record_ts_ms = (14 * 3600 + 3 * 60 + 45) * 1000;
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(StringArray::from(vec!["aa:bb:cc"])),
                Arc::new(Int64Array::from(vec![record_ts_ms])),
                Arc::new(Int64Array::from(vec![None::<i64>])),  // null delta
                Arc::new(Int64Array::from(vec![1000])),
            ],
        ).unwrap();
        let input = StageBatch { table_name: None, batch, epoch: 0 };
        let ctx = StageContext::test_default();
        let result = stage.process(input, &ctx).await.unwrap();
        assert_eq!(result[0].batch.num_rows(), 3);
    }

    #[tokio::test]
    async fn test_overlapping_boundary_buckets() {
        // Test case from production issue: records at :25 seconds every 5 minutes
        // Record 1: 12:07:25.821 with delta=300s spans 12:02:25.821 → 12:07:25.821
        // Record 2: 12:12:25.821 with delta=300s spans 12:07:25.821 → 12:12:25.821
        // Bucket 12:07:00 should get contributions from BOTH records

        let stage = LinearInterpolateStage {
            target_table: None,
            interval: 60,
            key_columns: vec!["mac_addr".to_string()],
            time_field: "record_ts".to_string(),
            delta_field: "delta_record_ts".to_string(),
            delta_default: 150,
            delta_max: 360,  // Allow slightly over 300s
            distribute_columns: vec![
                DistributeColumn {
                    source: "byte_count_delta".to_string(),
                    output: "byte_count_delta".to_string(),
                },
            ],
            replicate_columns: vec!["mac_addr".to_string(), "sdfid".to_string()],
        };

        let schema = Arc::new(Schema::new(vec![
            Field::new("mac_addr", DataType::Utf8, false),
            Field::new("sdfid", DataType::Int32, false),
            Field::new("record_ts", DataType::Int64, false),
            Field::new("delta_record_ts", DataType::Int64, false),
            Field::new("byte_count_delta", DataType::Int64, false),
        ]));

        // 12:07:25.821 in milliseconds (from epoch seconds: 12*3600 + 7*60 + 25 = 43645s)
        let ts1_ms = (12 * 3600 + 7 * 60 + 25) * 1000 + 821;
        // 12:12:25.821 in milliseconds
        let ts2_ms = (12 * 3600 + 12 * 60 + 25) * 1000 + 821;

        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(StringArray::from(vec!["586861065fe2", "586861065fe2"])),
                Arc::new(Int32Array::from(vec![3471, 3471])),
                Arc::new(Int64Array::from(vec![ts1_ms, ts2_ms])),
                Arc::new(Int64Array::from(vec![300000, 300000])),  // 300s delta
                Arc::new(Int64Array::from(vec![336015805, 468945030])),
            ],
        ).unwrap();

        let input = StageBatch {
            table_name: None,
            batch,
            epoch: 0,
        };

        let ctx = StageContext::test_default();

        let result = stage.process(input, &ctx).await.unwrap();
        assert_eq!(result.len(), 1);

        let interpolated = &result[0].batch;

        // Print all output rows for debugging
        println!("\n=== Interpolated output ===");
        let bucket_ts_idx = interpolated.schema().index_of("bucket_ts").unwrap();
        let bucket_ts_arr = interpolated.column(bucket_ts_idx).as_any().downcast_ref::<Int64Array>().unwrap();
        let bytes_idx = interpolated.schema().index_of("byte_count_delta").unwrap();
        let bytes_arr = interpolated.column(bytes_idx).as_any().downcast_ref::<Float64Array>().unwrap();

        for i in 0..interpolated.num_rows() {
            let ts_ms = bucket_ts_arr.value(i);
            let ts_s = ts_ms / 1000;
            let hour = (ts_s / 3600) % 24;
            let minute = (ts_s / 60) % 60;
            let bytes = bytes_arr.value(i);
            println!("  Row {}: bucket_ts = {}:{:02}:00, bytes = {:.2}", i, hour, minute, bytes);
        }

        // Expected buckets from Record 1 (12:07:25.821, delta=300s):
        //   12:02, 12:03, 12:04, 12:05, 12:06, 12:07 (6 buckets)
        // Expected buckets from Record 2 (12:12:25.821, delta=300s):
        //   12:07, 12:08, 12:09, 12:10, 12:11, 12:12 (6 buckets)
        // Total: 11 unique buckets (12:02 through 12:12)

        // Record 1: 12:07:25 with delta=300s
        // ts_start = 12:07:25 - 300 = 12:02:25 (loses .821 in integer division)
        // ts_end = 12:07:25
        // 12:07 bucket overlap: (12:07:25 - 12:07:00) = 25s, fraction = 25/300
        let record1_12_07_contribution = 336015805.0 * (25.0 / 300.0);

        // Record 2: 12:12:25 with delta=300s
        // ts_start = 12:12:25 - 300 = 12:07:25
        // ts_end = 12:12:25
        // 12:07 bucket overlap: (12:08:00 - 12:07:25) = 35s, fraction = 35/300
        let record2_12_07_contribution = 468945030.0 * (35.0 / 300.0);

        let expected_12_07_total = record1_12_07_contribution + record2_12_07_contribution;

        println!("\n=== Expected contributions to 12:07 bucket ===");
        println!("  From record 1 (12:07:25): {:.2}", record1_12_07_contribution);
        println!("  From record 2 (12:12:25): {:.2}", record2_12_07_contribution);
        println!("  Expected total: {:.2}", expected_12_07_total);

        // Find the 12:07 bucket and check its value
        let bucket_12_07_ms = (12 * 3600 + 7 * 60) * 1000;
        let mut found_12_07 = false;
        let mut actual_12_07_total = 0.0;

        for i in 0..interpolated.num_rows() {
            if bucket_ts_arr.value(i) == bucket_12_07_ms {
                actual_12_07_total += bytes_arr.value(i);
                found_12_07 = true;
            }
        }

        println!("  Actual total: {:.2}", actual_12_07_total);

        assert!(found_12_07, "12:07 bucket not found in output!");

        // Check if the actual value matches expected (within 1% tolerance)
        let diff_pct = ((actual_12_07_total - expected_12_07_total).abs() / expected_12_07_total) * 100.0;
        println!("  Difference: {:.2}%", diff_pct);

        assert!(
            diff_pct < 1.0,
            "12:07 bucket value mismatch! Expected {:.2}, got {:.2} (diff: {:.2}%)",
            expected_12_07_total, actual_12_07_total, diff_pct
        );
    }
}
