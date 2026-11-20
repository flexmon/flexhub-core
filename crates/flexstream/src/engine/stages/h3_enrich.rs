//! H3 Enrichment stage — derives H3 cell index strings from lat/lon columns.
//!
//! For each configured H3 resolution level, this stage reads the configured
//! latitude and longitude columns from the batch, computes the H3 cell index
//! at that resolution, and appends a new enum32-compatible string column
//! containing the hex-encoded H3 cell ID (e.g. "8528347bfffffff").
//!
//! # Design
//! - Pure Rust using `h3o` — zero C bindings, zero unsafe beyond Arrow internals.
//! - Null-safe: rows where lat or lon is null, NaN, or out of geographic range
//!   produce a null in the output column.
//! - Zero-copy for existing columns — only the new H3 string columns are allocated.
//! - SIMD-free hot path: ~40ns per cell at L5 on modern hardware, adequate for
//!   NDR flight-track rates (~3K msg/s).
//!
//! # Output type
//! Columns are emitted as `Dictionary(UInt32, Utf8)` — the Arrow representation
//! of `enum32` in the flex-format GFB encoder. This avoids a type-mismatch at
//! encoding time; plain `Utf8` would cause the GFB encoder to reject the column.
//!
//! # YAML Configuration
//! ```yaml
//! - type: h3_enrich
//!   lat_column: latitude      # Source float64/float32 latitude column
//!   lon_column: longitude     # Source float64/float32 longitude column
//!   levels:
//!     - { resolution: 4, output: h3_4 }
//!     - { resolution: 5, output: h3_5 }
//!     - { resolution: 6, output: h3_6 }
//!     - { resolution: 4, output: h3_cell_id, format: uint64 }   # UInt64: the H3F key
//! ```

use anyhow::{Context, Result};
use arrow::array::{Array, ArrayRef, Float64Array, Float32Array, StringDictionaryBuilder, UInt64Builder};
use arrow::datatypes::{DataType, Field, Schema, UInt32Type};
use arrow::record_batch::RecordBatch;
use async_trait::async_trait;
use h3o::{CellIndex, LatLng, Resolution};
use std::sync::Arc;
use tracing::{debug, warn};

use crate::engine::stage::{Stage, StageBatch, StageContext};

// ─── Config ───────────────────────────────────────────────────────────────────

/// How a level's cell index is written.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, serde::Deserialize, serde::Serialize)]
#[serde(rename_all = "lowercase")]
pub enum H3Format {
    /// Hex string, `Dictionary(UInt32, Utf8)` (enum32 for GFB).
    #[default]
    Hex,
    /// The 64-bit index as `UInt64` — the H3F key (`h3_cell_id`), and a
    /// `window_assign` group key.
    Uint64,
}

/// One H3 level to compute.
#[derive(Debug, Clone, serde::Deserialize, serde::Serialize)]
pub struct H3LevelSpec {
    /// H3 resolution (0–15).
    pub resolution: u8,
    /// Output column name (e.g. "h3_5").
    pub output: String,
    #[serde(default)]
    pub format: H3Format,
}

// ─── Stage ────────────────────────────────────────────────────────────────────

/// H3 enrichment stage — appends H3 cell index Dictionary<UInt32, Utf8> columns
/// derived from lat/lon. Output type matches the GFB encoder's `enum32` expectation.
pub struct H3EnrichStage {
    /// Name of the latitude column in the batch (float64 or float32).
    pub lat_column: String,
    /// Name of the longitude column in the batch (float64 or float32).
    pub lon_column: String,
    /// H3 resolution levels to compute and their output column names.
    pub levels: Vec<H3LevelSpec>,
}

#[async_trait]
impl Stage for H3EnrichStage {
    async fn process(
        &self,
        input: StageBatch,
        _ctx: &StageContext,
    ) -> Result<Vec<StageBatch>> {
        let batch = &input.batch;
        let schema = batch.schema();
        let n = batch.num_rows();

        // ── Locate lat/lon columns ───────────────────────────────────────────
        let lat_idx = schema.index_of(&self.lat_column)
            .with_context(|| format!(
                "[H3Enrich] Latitude column '{}' not found in schema. Available: {:?}",
                self.lat_column,
                schema.fields().iter().map(|f| f.name()).collect::<Vec<_>>()
            ))?;
        let lon_idx = schema.index_of(&self.lon_column)
            .with_context(|| format!(
                "[H3Enrich] Longitude column '{}' not found in schema. Available: {:?}",
                self.lon_column,
                schema.fields().iter().map(|f| f.name()).collect::<Vec<_>>()
            ))?;

        // ── Extract lat/lon as f64 slices (handles both f32 and f64 source) ──
        let lats = extract_f64(batch.column(lat_idx), n, &self.lat_column)?;
        let lons = extract_f64(batch.column(lon_idx), n, &self.lon_column)?;

        // ── Compute H3 for each configured level ────────────────────────────
        let mut new_fields: Vec<Field> = Vec::with_capacity(self.levels.len());
        let mut new_columns: Vec<ArrayRef> = Vec::with_capacity(self.levels.len());

        for spec in &self.levels {
            let resolution = Resolution::try_from(spec.resolution)
                .with_context(|| format!(
                    "[H3Enrich] Invalid H3 resolution {} for output '{}' (must be 0–15)",
                    spec.resolution, spec.output
                ))?;

            // Output type: Dictionary(UInt32, Utf8) = GFB encoder's enum32, or UInt64.
            let mut builder: StringDictionaryBuilder<UInt32Type> =
                StringDictionaryBuilder::with_capacity(n, n / 2, n * 16);
            let mut u64_builder = UInt64Builder::with_capacity(if spec.format == H3Format::Uint64 { n } else { 0 });
            let as_u64 = spec.format == H3Format::Uint64;

            let mut null_count = 0usize;

            for i in 0..n {
                let lat = lats[i];
                let lon = lons[i];

                // Guard: null sentinel (NaN used for missing values from nullable columns)
                if lat.is_nan() || lon.is_nan() {
                    if as_u64 { u64_builder.append_null() } else { builder.append_null() }
                    null_count += 1;
                    continue;
                }

                // Guard: geographic bounds (h3o panics on out-of-range)
                if !(-90.0..=90.0).contains(&lat) || !(-180.0..=180.0).contains(&lon) {
                    if as_u64 { u64_builder.append_null() } else { builder.append_null() }
                    null_count += 1;
                    continue;
                }

                match LatLng::new(lat, lon) {
                    Ok(coord) => {
                        let cell: CellIndex = coord.to_cell(resolution);
                        if as_u64 {
                            u64_builder.append_value(u64::from(cell));
                        } else {
                            // H3 cell as lowercase hex string (e.g. "8528347bfffffff")
                            let cell_str = format!("{:x}", u64::from(cell));
                            builder.append_value(&cell_str);
                        }
                    }
                    Err(e) => {
                        // Shouldn't happen after bounds check, but be defensive
                        warn!(lat, lon, error = %e, "[H3Enrich] LatLng construction failed, writing null");
                        if as_u64 { u64_builder.append_null() } else { builder.append_null() }
                        null_count += 1;
                    }
                }
            }

            if null_count > 0 {
                debug!(
                    output = %spec.output,
                    resolution = spec.resolution,
                    null_count,
                    rows = n,
                    "[H3Enrich] {} null cells (lat/lon missing or out of range)",
                    null_count
                );
            }

            if as_u64 {
                new_fields.push(Field::new(&spec.output, DataType::UInt64, true));
                new_columns.push(Arc::new(u64_builder.finish()) as ArrayRef);
            } else {
                // Dictionary(UInt32, Utf8) — matches GFB encoder enum32
                new_fields.push(Field::new(
                    &spec.output,
                    DataType::Dictionary(Box::new(DataType::UInt32), Box::new(DataType::Utf8)),
                    true,
                ));
                new_columns.push(Arc::new(builder.finish()) as ArrayRef);
            }
        }

        // ── Assemble output batch (existing columns + new H3 columns) ────────
        let out_schema = append_fields(&schema, new_fields);
        let mut out_columns: Vec<ArrayRef> = Vec::with_capacity(batch.num_columns() + new_columns.len());
        out_columns.extend(batch.columns().iter().cloned());
        out_columns.extend(new_columns);

        let out_batch = RecordBatch::try_new(Arc::new(out_schema), out_columns)
            .context("[H3Enrich] Failed to construct output RecordBatch")?;

        Ok(vec![StageBatch {
            table_name: input.table_name,
            batch: out_batch,
            epoch: input.epoch,
        }])
    }

    fn name(&self) -> &str { "h3_enrich" }
}

// ─── Helpers ──────────────────────────────────────────────────────────────────

/// Extract a column as a Vec<f64>, using NaN for null slots.
/// Supports both Float64 and Float32 source columns.
fn extract_f64(col: &ArrayRef, n: usize, name: &str) -> Result<Vec<f64>> {
    let data_type = col.data_type().clone();
    match data_type {
        DataType::Float64 => {
            let arr = col.as_any().downcast_ref::<Float64Array>()
                .with_context(|| format!("[H3Enrich] Failed to downcast '{}' to Float64", name))?;
            let vals: Vec<f64> = (0..n)
                .map(|i| if arr.is_null(i) { f64::NAN } else { arr.value(i) })
                .collect();
            Ok(vals)
        }
        DataType::Float32 => {
            let arr = col.as_any().downcast_ref::<Float32Array>()
                .with_context(|| format!("[H3Enrich] Failed to downcast '{}' to Float32", name))?;
            let vals: Vec<f64> = (0..n)
                .map(|i| if arr.is_null(i) { f64::NAN } else { arr.value(i) as f64 })
                .collect();
            Ok(vals)
        }
        other => {
            anyhow::bail!(
                "[H3Enrich] Column '{}' has unsupported type {:?} for H3 enrichment. \
                 Expected Float64 or Float32.",
                name, other
            )
        }
    }
}

/// Append new fields to an existing schema.
fn append_fields(schema: &Schema, new_fields: Vec<Field>) -> Schema {
    let mut fields: Vec<Arc<Field>> = schema.fields().iter().map(|f| f.clone()).collect();
    fields.extend(new_fields.into_iter().map(Arc::new));
    Schema::new(fields)
}

// ─── Unit Tests ───────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{DictionaryArray, Float64Array};
    use arrow::datatypes::{DataType, Field, Schema, UInt32Type};
    use std::sync::Arc;
    use crate::engine::stage::StageBatch;
    use crate::metrics::prometheus::FlexStreamMetrics;
    use crate::engine::stage::StageContext;

    fn make_ctx() -> StageContext {
        StageContext {
            metrics: Arc::new(FlexStreamMetrics::new("test")),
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

    fn lat_lon_batch(lats: &[Option<f64>], lons: &[Option<f64>]) -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![
            Field::new("latitude",  DataType::Float64, true),
            Field::new("longitude", DataType::Float64, true),
        ]));
        let lat_arr: Float64Array = lats.iter().collect();
        let lon_arr: Float64Array = lons.iter().collect();
        RecordBatch::try_new(schema, vec![
            Arc::new(lat_arr),
            Arc::new(lon_arr),
        ]).unwrap()
    }

    #[tokio::test]
    async fn test_h3_enrich_output_is_dictionary_uint32() {
        // Verify the output type is Dictionary(UInt32, Utf8) — required for GFB enum32
        let stage = H3EnrichStage {
            lat_column: "latitude".into(),
            lon_column: "longitude".into(),
            levels: vec![H3LevelSpec { resolution: 5, output: "h3_5".into(), format: H3Format::Hex }],
        };
        let batch = lat_lon_batch(&[Some(37.7749)], &[Some(-122.4194)]);
        let ctx = make_ctx();
        let outputs = stage.process(StageBatch::new(batch, 0), &ctx).await.unwrap();
        let out = &outputs[0].batch;

        let schema = out.schema();
        let h3_field = schema.field_with_name("h3_5").unwrap();
        assert_eq!(
            h3_field.data_type(),
            &DataType::Dictionary(Box::new(DataType::UInt32), Box::new(DataType::Utf8)),
            "h3_5 must be Dictionary(UInt32, Utf8) for GFB enum32 encoding"
        );

        // Verify it can be downcast to DictionaryArray<UInt32Type>
        let dict_col = out.column_by_name("h3_5").unwrap();
        let dict = dict_col.as_any().downcast_ref::<DictionaryArray<UInt32Type>>().unwrap();
        assert_eq!(dict.len(), 1);
        assert!(!dict.is_null(0));
        let key = dict.keys().value(0) as usize;
        let cell_str = dict.values().as_any().downcast_ref::<arrow::array::StringArray>().unwrap().value(key);
        assert!(cell_str.starts_with("85"), "L5 cell should start with '85', got '{}'", cell_str);
    }

    #[tokio::test]
    async fn test_h3_enrich_basic() {
        let stage = H3EnrichStage {
            lat_column: "latitude".into(),
            lon_column: "longitude".into(),
            levels: vec![
                H3LevelSpec { resolution: 5, output: "h3_5".into(), format: H3Format::Hex },
                H3LevelSpec { resolution: 4, output: "h3_4".into(), format: H3Format::Hex },
            ],
        };
        let batch = lat_lon_batch(
            &[Some(37.7749),  Some(51.5074),  Some(-33.8688)],
            &[Some(-122.4194), Some(-0.1278), Some(151.2093)],
        );
        let ctx = make_ctx();
        let outputs = stage.process(StageBatch::new(batch, 0), &ctx).await.unwrap();
        assert_eq!(outputs.len(), 1);
        let out = &outputs[0].batch;
        // 2 original + 2 H3 columns = 4
        assert_eq!(out.num_columns(), 4);
        assert_eq!(out.num_rows(), 3);

        let h3_5 = out.column_by_name("h3_5").unwrap()
            .as_any().downcast_ref::<DictionaryArray<UInt32Type>>().unwrap();
        for i in 0..3 {
            assert!(!h3_5.is_null(i), "Row {} should be non-null", i);
        }
        let h3_4 = out.column_by_name("h3_4").unwrap()
            .as_any().downcast_ref::<DictionaryArray<UInt32Type>>().unwrap();
        for i in 0..3 {
            assert!(!h3_4.is_null(i));
        }
    }

    #[tokio::test]
    async fn test_h3_enrich_null_passthrough() {
        let stage = H3EnrichStage {
            lat_column: "latitude".into(),
            lon_column: "longitude".into(),
            levels: vec![H3LevelSpec { resolution: 5, output: "h3_5".into(), format: H3Format::Hex }],
        };
        let batch = lat_lon_batch(
            &[Some(37.7749), None,         Some(-33.8688)],
            &[Some(-122.4194), Some(-0.1278), None],
        );
        let ctx = make_ctx();
        let out_batches = stage.process(StageBatch::new(batch, 0), &ctx).await.unwrap();
        let h3_5 = out_batches[0].batch.column_by_name("h3_5").unwrap()
            .as_any().downcast_ref::<DictionaryArray<UInt32Type>>().unwrap();
        assert!(!h3_5.is_null(0), "Row 0 should be non-null");
        assert!(h3_5.is_null(1),  "Row 1 (null lat) should be null");
        assert!(h3_5.is_null(2),  "Row 2 (null lon) should be null");
    }

    #[tokio::test]
    async fn test_h3_enrich_out_of_bounds() {
        // Latitude > 90 should produce null
        let stage = H3EnrichStage {
            lat_column: "latitude".into(),
            lon_column: "longitude".into(),
            levels: vec![H3LevelSpec { resolution: 5, output: "h3_5".into(), format: H3Format::Hex }],
        };
        let batch = lat_lon_batch(
            &[Some(91.0),   Some(37.7749)],
            &[Some(0.0),    Some(-122.4194)],
        );
        let ctx = make_ctx();
        let out_batches = stage.process(StageBatch::new(batch, 0), &ctx).await.unwrap();
        let h3_5 = out_batches[0].batch.column_by_name("h3_5").unwrap()
            .as_any().downcast_ref::<DictionaryArray<UInt32Type>>().unwrap();
        assert!(h3_5.is_null(0),  "Out-of-range lat should produce null");
        assert!(!h3_5.is_null(1), "Valid row should be non-null");
    }

    #[tokio::test]
    async fn test_h3_enrich_uint64_format_gives_the_h3f_key() {
        let stage = H3EnrichStage {
            lat_column: "latitude".into(),
            lon_column: "longitude".into(),
            levels: vec![H3LevelSpec { resolution: 4, output: "h3_cell_id".into(), format: H3Format::Uint64 }],
        };
        let batch = lat_lon_batch(&[Some(37.7749), None], &[Some(-122.4194), Some(1.0)]);
        let out = stage.process(StageBatch::new(batch, 0), &make_ctx()).await.unwrap();
        let col = out[0].batch.column_by_name("h3_cell_id").unwrap();
        assert_eq!(col.data_type(), &DataType::UInt64);
        let ids = col.as_any().downcast_ref::<arrow::array::UInt64Array>().unwrap();
        let expect = u64::from(LatLng::new(37.7749, -122.4194).unwrap().to_cell(Resolution::Four));
        assert_eq!(ids.value(0), expect);
        assert!(ids.is_null(1), "missing latitude gives null");
        let spec: H3LevelSpec = serde_yaml::from_str("{ resolution: 4, output: c, format: uint64 }").unwrap();
        assert_eq!(spec.format, H3Format::Uint64);
        let spec: H3LevelSpec = serde_yaml::from_str("{ resolution: 4, output: c }").unwrap();
        assert_eq!(spec.format, H3Format::Hex, "hex stays the default");
    }
}