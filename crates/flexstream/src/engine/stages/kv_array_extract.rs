//! KV array extraction stage — parse JSON array of `{field_name, field_value}` objects
//! into typed Arrow columns.
//!
//! Designed for `mmcms.events` payloads where `fields` is a stringified JSON array
//! of heterogeneous key-value pairs. Each element has `field_name` (string key),
//! `field_value` (heterogeneous JSON scalar), and optionally `encrypted_field_value`.
//!
//! Performance: uses `simd_json::to_borrowed_value` with a reusable parse buffer.
//! Pre-built alias→column index HashMap for O(1) per-element dispatch.
//! Pre-sized Arrow builders avoid per-row allocation.

use anyhow::Result;
use arrow::array::{
    Array, BooleanBuilder, Float64Builder, Int32Builder, Int64Builder,
    StringArray, StringBuilder, TimestampSecondBuilder,
};
use arrow::datatypes::{DataType, Field, Schema, TimeUnit};
use arrow::record_batch::RecordBatch;
use async_trait::async_trait;
use std::collections::HashMap;
use std::sync::Arc;

use crate::engine::stage::{Stage, StageBatch, StageContext};

/// Configuration for a single output column extracted from the KV array.
#[derive(Debug, Clone)]
pub struct KvColumn {
    /// Possible field_name values that map to this column (first match wins).
    pub aliases: Vec<String>,
    /// Output column name in the Arrow schema.
    pub output: String,
    /// Target Arrow data type.
    pub target_type: DataType,
}

/// KV array extraction stage.
///
/// Parses a JSON array column of `{field_name, field_value, encrypted_field_value?}`
/// objects and extracts typed columns. Supports heterogeneous JSON scalars with
/// type coercion (string→int, string→float, etc.) and encrypted value forwarding.
pub struct KvArrayExtractStage {
    /// Column name (Utf8) holding the JSON array string.
    pub source_field: String,
    /// JSON key for the field name (default "field_name").
    pub name_key: String,
    /// JSON key for the field value (default "field_value").
    pub value_key: String,
    /// JSON key for the encrypted value (default Some("encrypted_field_value")).
    pub encrypted_value_key: Option<String>,
    /// Whether to emit `<output>_encrypted` columns.
    pub emit_encrypted_columns: bool,
    /// If true, drop the source_field column from the output.
    pub drop_source: bool,
    /// Pre-compiled column definitions.
    pub columns: Vec<KvColumn>,
    /// alias → columns[i] index, built once at construction for O(1) lookup.
    pub alias_index: HashMap<String, usize>,
    /// Optional table guard — only process batches matching this table_name.
    pub target_table: Option<String>,
}

#[async_trait]
impl Stage for KvArrayExtractStage {
    async fn process(
        &self,
        input: StageBatch,
        _ctx: &StageContext,
    ) -> Result<Vec<StageBatch>> {
        // Table guard: pass through non-matching batches unchanged.
        if let Some(ref target) = self.target_table {
            if input.table_name.as_deref() != Some(target.as_str()) {
                return Ok(vec![input]);
            }
        }

        let batch = &input.batch;
        let schema = batch.schema();
        let num_rows = batch.num_rows();

        // Find the source column.
        let src_idx = match schema.index_of(&self.source_field) {
            Ok(idx) => idx,
            Err(_) => return Ok(vec![input]), // no source field → pass-through
        };

        let src_col = batch.column(src_idx);
        let src_arr = match src_col.as_any().downcast_ref::<StringArray>() {
            Some(arr) => arr,
            None => return Ok(vec![input]), // not a string column → pass-through
        };

        // Pre-allocate builders for extracted columns.
        let num_cols = self.columns.len();
        let mut builders: Vec<TypedBuilder> = self
            .columns
            .iter()
            .map(|c| make_builder(&c.target_type, num_rows))
            .collect();

        // Encrypted column builders (Utf8, one per column when emit_encrypted_columns=true).
        let mut enc_builders: Vec<StringBuilder> = if self.emit_encrypted_columns {
            (0..num_cols)
                .map(|_| StringBuilder::with_capacity(num_rows, num_rows * 32))
                .collect()
        } else {
            Vec::new()
        };

        // Reusable JSON parse buffer.
        let mut json_buf: Vec<u8> = Vec::with_capacity(4096);

        // Pre-allocate per-row tracking vectors OUTSIDE the row loop.
        // Both are reset with .fill() on each iteration — zero heap allocation per row.
        //
        // `seen` tracks whether a column has already been filled this row (avoids duplicate writes).
        // `enc_elem_idx` stores the KV-array element index (into `parsed.as_array()`) that carries
        // the encrypted value for each column. Storing an index (not a &str) sidesteps the lifetime
        // issue of borrowing from `parsed`, which is a loop-local. The encrypted &str is re-read
        // from `parsed` at write time within the same iteration — zero extra copies.
        let mut seen = vec![false; num_cols];
        let mut enc_elem_idx: Vec<Option<usize>> = if self.emit_encrypted_columns {
            vec![None; num_cols]
        } else {
            Vec::new()
        };

        for i in 0..num_rows {
            if src_arr.is_null(i) {
                // Null source → all output columns null.
                for (col_idx, _) in self.columns.iter().enumerate() {
                    builders[col_idx].append_null();
                }
                if self.emit_encrypted_columns {
                    for eb in enc_builders.iter_mut() {
                        eb.append_null();
                    }
                }
                continue;
            }

            // Parse with simd_json borrow (zero-alloc after buffer copy).
            json_buf.clear();
            json_buf.extend_from_slice(src_arr.value(i).as_bytes());
            let parsed = match simd_json::to_borrowed_value(&mut json_buf) {
                Ok(v) => v,
                Err(_) => {
                    // Malformed JSON → all nulls for this row.
                    for (col_idx, _) in self.columns.iter().enumerate() {
                        builders[col_idx].append_null();
                    }
                    if self.emit_encrypted_columns {
                        for eb in enc_builders.iter_mut() {
                            eb.append_null();
                        }
                    }
                    continue;
                }
            };

            // Reset per-row tracking (zero-cost fill, no allocation).
            seen.fill(false);
            if self.emit_encrypted_columns {
                enc_elem_idx.fill(None);
            }

            // The parsed value should be an array.
            use simd_json::prelude::*;
            if let Some(kv_arr) = parsed.as_array() {
                for (elem_idx, elem) in kv_arr.iter().enumerate() {
                    // Extract field_name.
                    let field_name = match elem.get(self.name_key.as_str()).and_then(|v| v.as_str())
                    {
                        Some(n) => n,
                        None => continue,
                    };

                    // Look up column index from alias_index.
                    let col_idx = match self.alias_index.get(field_name) {
                        Some(&idx) => idx,
                        None => continue, // unknown field → skip
                    };

                    // Extract field_value.
                    let field_value = elem.get(self.value_key.as_str());

                    if !seen[col_idx] {
                        // field_value present and non-null?
                        let has_value = field_value.map(|v| !v.is_null()).unwrap_or(false);

                        if has_value {
                            let fv = field_value.unwrap();
                            builders[col_idx].append_coerced_value(fv);
                            seen[col_idx] = true;
                            // When plaintext is present, encrypted column = NULL
                            // (enc_elem_idx[col_idx] stays None)
                        } else if self.emit_encrypted_columns {
                            // Check for encrypted value only when emit_encrypted_columns is set.
                            // Store the KV element index instead of a &str to avoid lifetime
                            // issues with borrowing from `parsed` across iterations.
                            let has_enc = self
                                .encrypted_value_key
                                .as_ref()
                                .and_then(|k| elem.get(k.as_str()))
                                .and_then(|v| v.as_str())
                                .is_some();
                            if has_enc {
                                enc_elem_idx[col_idx] = Some(elem_idx);
                                seen[col_idx] = true;
                                builders[col_idx].append_null();
                            }
                        }
                    }
                }

                // Fill encrypted builders — re-read encrypted &str from parsed by stored index.
                // One extra indexed access per column that has an encrypted value; no allocation.
                if self.emit_encrypted_columns {
                    for (col_idx, maybe_idx) in enc_elem_idx.iter().enumerate() {
                        match maybe_idx {
                            Some(ei) => {
                                let enc_val = kv_arr[*ei]
                                    .get(self.encrypted_value_key.as_deref().unwrap_or(""))
                                    .and_then(|v| v.as_str())
                                    .unwrap_or("");
                                enc_builders[col_idx].append_value(enc_val);
                            }
                            None => enc_builders[col_idx].append_null(),
                        }
                    }
                }
            } else if self.emit_encrypted_columns {
                // parsed was not an array — fill encrypted builders with null.
                for eb in enc_builders.iter_mut() {
                    eb.append_null();
                }
            }

            // Fill unseen columns with NULL.
            for (col_idx, _) in self.columns.iter().enumerate() {
                if !seen[col_idx] {
                    builders[col_idx].append_null();
                }
            }
            // Note: enc_builders are filled inside the kv_arr branch above (both
            // the array-present and array-absent paths). No additional work needed here.
        }

        // Build output arrays.
        let extracted_arrays: Vec<Arc<dyn Array>> =
            builders.iter_mut().map(|b| b.finish()).collect();

        // Build output schema: existing fields + extracted + optional encrypted.
        let mut fields: Vec<Arc<Field>> = Vec::new();
        let mut arrays: Vec<Arc<dyn Array>> = Vec::new();

        // Copy existing columns (optionally dropping source).
        for (idx, field) in schema.fields().iter().enumerate() {
            if self.drop_source && idx == src_idx {
                continue;
            }
            fields.push(field.clone()); // Arc<Field> refcount
            arrays.push(batch.column(idx).clone());
        }

        // Append extracted typed columns.
        // Use `builders[col_idx].output_data_type()` (not `col.target_type`) to ensure the
        // schema always matches the actual array type — critical for the Unsupported fallback,
        // which produces a StringArray regardless of what target_type was requested.
        for (col_idx, col) in self.columns.iter().enumerate() {
            let actual_dt = builders[col_idx].output_data_type();
            fields.push(Arc::new(Field::new(&col.output, actual_dt, true)));
            arrays.push(extracted_arrays[col_idx].clone());
        }

        // Append encrypted columns if enabled.
        if self.emit_encrypted_columns {
            for (col_idx, col) in self.columns.iter().enumerate() {
                let enc_name = format!("{}_encrypted", col.output);
                fields.push(Arc::new(Field::new(&enc_name, DataType::Utf8, true)));
                arrays.push(Arc::new(enc_builders[col_idx].finish()));
            }
        }

        let output = RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays)?;

        Ok(vec![StageBatch {
            table_name: input.table_name,
            batch: output,
            epoch: input.epoch,
        }])
    }

    fn name(&self) -> &str {
        "kv_array_extract"
    }
}

// ─── Helper functions ───────────────────────────────────────────────────────

/// Parse a type string from YAML config into an Arrow DataType.
///
/// Unknown type strings always map to `DataType::Utf8` (never to an exotic type),
/// ensuring the output schema and the `TypedBuilder` (which also falls back to
/// `StringBuilder`) are always consistent. This invariant means `TypedBuilder::Unsupported`
/// is unreachable when `make_builder` is fed a type produced by this function.
pub fn parse_data_type(type_str: &str) -> DataType {
    match type_str {
        "i32" => DataType::Int32,
        "i64" => DataType::Int64,
        "f64" | "float64" => DataType::Float64,
        "bool" | "boolean" => DataType::Boolean,
        "string" | "utf8" => DataType::Utf8,
        "timestamp_s" => DataType::Timestamp(TimeUnit::Second, None),
        _ => DataType::Utf8, // fallback — schema and builder both use Utf8; never mismatch
    }
}

enum TypedBuilder {
    Boolean(BooleanBuilder),
    Int32(Int32Builder),
    Int64(Int64Builder),
    Float64(Float64Builder),
    Utf8(StringBuilder),
    TimestampSecond(TimestampSecondBuilder),
    Unsupported(StringBuilder),
}

impl TypedBuilder {
    fn append_null(&mut self) {
        match self {
            Self::Boolean(b) => b.append_null(),
            Self::Int32(b) => b.append_null(),
            Self::Int64(b) => b.append_null(),
            Self::Float64(b) => b.append_null(),
            Self::Utf8(b) => b.append_null(),
            Self::TimestampSecond(b) => b.append_null(),
            Self::Unsupported(b) => b.append_null(),
        }
    }

    fn append_coerced_value(&mut self, value: &simd_json::BorrowedValue<'_>) {
        use simd_json::prelude::*;
        match self {
            Self::Int32(b) => {
                if let Some(i) = value.as_i64().and_then(|v| i32::try_from(v).ok()) {
                    b.append_value(i);
                } else if let Some(i) = value.as_str().and_then(|s| s.parse::<i32>().ok()) {
                    b.append_value(i);
                } else {
                    b.append_null();
                }
            }
            Self::Int64(b) => {
                if let Some(i) = value.as_i64() {
                    b.append_value(i);
                } else if let Some(i) = value.as_str().and_then(|s| s.parse::<i64>().ok()) {
                    b.append_value(i);
                } else {
                    b.append_null();
                }
            }
            Self::Float64(b) => {
                if let Some(f) = value.as_f64() {
                    b.append_value(f);
                } else if let Some(f) = value.as_str().and_then(|s| s.parse::<f64>().ok()) {
                    b.append_value(f);
                } else {
                    b.append_null();
                }
            }
            Self::Boolean(b) => {
                if let Some(v) = value.as_bool() {
                    b.append_value(v);
                } else if let Some(s) = value.as_str() {
                    b.append_value(s == "true" || s == "1");
                } else {
                    b.append_null();
                }
            }
            Self::Utf8(b) | Self::Unsupported(b) => {
                if let Some(s) = value.as_str() {
                    b.append_value(s);
                } else {
                    b.append_value(value.to_string().trim_matches('"'));
                }
            }
            Self::TimestampSecond(b) => {
                if let Some(i) = value.as_i64() {
                    b.append_value(i);
                } else if let Some(i) = value.as_str().and_then(|s| s.parse::<i64>().ok()) {
                    b.append_value(i);
                } else {
                    b.append_null();
                }
            }
        }
    }

    fn finish(&mut self) -> Arc<dyn Array> {
        match self {
            Self::Boolean(b) => Arc::new(b.finish()),
            Self::Int32(b) => Arc::new(b.finish()),
            Self::Int64(b) => Arc::new(b.finish()),
            Self::Float64(b) => Arc::new(b.finish()),
            Self::Utf8(b) => Arc::new(b.finish()),
            Self::TimestampSecond(b) => Arc::new(b.finish()),
            Self::Unsupported(b) => Arc::new(b.finish()),
        }
    }

    /// Return the Arrow DataType that `finish()` will produce.
    ///
    /// Used for schema construction so the declared field type always matches the
    /// actual array type — even for the `Unsupported` fallback, which produces
    /// `StringArray` regardless of what `target_type` was requested.
    fn output_data_type(&self) -> DataType {
        match self {
            Self::Boolean(_) => DataType::Boolean,
            Self::Int32(_) => DataType::Int32,
            Self::Int64(_) => DataType::Int64,
            Self::Float64(_) => DataType::Float64,
            Self::Utf8(_) | Self::Unsupported(_) => DataType::Utf8,
            Self::TimestampSecond(_) => DataType::Timestamp(TimeUnit::Second, None),
        }
    }
}

fn make_builder(dt: &DataType, capacity: usize) -> TypedBuilder {
    match dt {
        DataType::Boolean => TypedBuilder::Boolean(BooleanBuilder::with_capacity(capacity)),
        DataType::Int32 => TypedBuilder::Int32(Int32Builder::with_capacity(capacity)),
        DataType::Int64 => TypedBuilder::Int64(Int64Builder::with_capacity(capacity)),
        DataType::Float64 => TypedBuilder::Float64(Float64Builder::with_capacity(capacity)),
        DataType::Utf8 => TypedBuilder::Utf8(StringBuilder::with_capacity(capacity, capacity * 32)),
        DataType::Timestamp(TimeUnit::Second, _) => {
            TypedBuilder::TimestampSecond(TimestampSecondBuilder::with_capacity(capacity))
        }
        // This arm is unreachable when called with a type from `parse_data_type` (which always
        // maps unknown strings to DataType::Utf8). Retained as a defensive fallback for any
        // direct call with an exotic type — builder produces StringArray while the caller is
        // responsible for declaring Utf8 in the schema to stay consistent.
        _ => TypedBuilder::Unsupported(StringBuilder::with_capacity(capacity, capacity * 32)),
    }
}

// ─── Tests ───────────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{Float64Array, Int32Array, StringArray};
    use arrow::datatypes::{DataType, Field, Schema};
    use arrow::record_batch::RecordBatch;
    use std::sync::Arc;

    fn test_ctx() -> StageContext {
        StageContext::test_default()
    }

    fn make_stage(emit_encrypted: bool, drop_source: bool) -> KvArrayExtractStage {
        let columns = vec![
            KvColumn {
                aliases: vec!["latitude".into()],
                output: "latitude".into(),
                target_type: DataType::Float64,
            },
            KvColumn {
                aliases: vec!["longitude".into(), "longtiude".into()],
                output: "longitude".into(),
                target_type: DataType::Float64,
            },
            KvColumn {
                aliases: vec!["satelliteId".into()],
                output: "satelliteid".into(),
                target_type: DataType::Int32,
            },
            KvColumn {
                aliases: vec!["macAddress".into()],
                output: "mac_address".into(),
                target_type: DataType::Utf8,
            },
        ];

        let mut alias_index = HashMap::new();
        for (i, col) in columns.iter().enumerate() {
            for alias in &col.aliases {
                alias_index.insert(alias.clone(), i);
            }
        }

        KvArrayExtractStage {
            source_field: "fields".into(),
            name_key: "field_name".into(),
            value_key: "field_value".into(),
            encrypted_value_key: Some("encrypted_field_value".into()),
            emit_encrypted_columns: emit_encrypted,
            drop_source,
            columns,
            alias_index,
            target_table: None,
        }
    }

    fn make_input(json: &str) -> StageBatch {
        let schema = Arc::new(Schema::new(vec![
            Field::new("message_type", DataType::Utf8, false),
            Field::new("fields", DataType::Utf8, true),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(vec!["NtdNavigationUpdate"])),
                Arc::new(StringArray::from(vec![json])),
            ],
        )
        .unwrap();
        StageBatch::new(batch, 1000)
    }

    #[tokio::test]
    async fn test_basic_extraction() {
        let stage = make_stage(false, false);
        let input = make_input(
            r#"[{"field_name":"latitude","field_value":37.5},{"field_name":"longitude","field_value":-122.1},{"field_name":"satelliteId","field_value":42}]"#,
        );
        let outputs = stage.process(input, &test_ctx()).await.unwrap();
        assert_eq!(outputs.len(), 1);
        let out = &outputs[0].batch;
        // Check latitude
        let lat = out
            .column_by_name("latitude")
            .unwrap()
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap();
        assert!((lat.value(0) - 37.5).abs() < 1e-9);
        // Check longitude
        let lon = out
            .column_by_name("longitude")
            .unwrap()
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap();
        assert!((lon.value(0) - (-122.1)).abs() < 1e-9);
        // Check satelliteId
        let sat = out
            .column_by_name("satelliteid")
            .unwrap()
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        assert_eq!(sat.value(0), 42);
    }

    #[tokio::test]
    async fn test_alias_matching() {
        let stage = make_stage(false, false);
        // "longtiude" (typo alias) should map to "longitude" column
        let input = make_input(
            r#"[{"field_name":"longtiude","field_value":-122.5}]"#,
        );
        let outputs = stage.process(input, &test_ctx()).await.unwrap();
        let out = &outputs[0].batch;
        let lon = out
            .column_by_name("longitude")
            .unwrap()
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap();
        assert!((lon.value(0) - (-122.5)).abs() < 1e-9);
    }

    #[tokio::test]
    async fn test_missing_field_yields_null() {
        let stage = make_stage(false, false);
        // Only latitude provided — longitude, satelliteid, mac_address should be NULL
        let input = make_input(
            r#"[{"field_name":"latitude","field_value":10.0}]"#,
        );
        let outputs = stage.process(input, &test_ctx()).await.unwrap();
        let out = &outputs[0].batch;
        let lon = out
            .column_by_name("longitude")
            .unwrap()
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap();
        assert!(lon.is_null(0));
    }

    #[tokio::test]
    async fn test_encrypted_columns() {
        let stage = make_stage(true, false);
        // mac_address has encrypted_field_value but no field_value
        let input = make_input(
            r#"[{"field_name":"macAddress","encrypted_field_value":"ENCRYPTED_MAC"},{"field_name":"latitude","field_value":10.0}]"#,
        );
        let outputs = stage.process(input, &test_ctx()).await.unwrap();
        let out = &outputs[0].batch;
        // mac_address typed column should be NULL
        let mac = out
            .column_by_name("mac_address")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert!(mac.is_null(0));
        // mac_address_encrypted should have the ciphertext
        let mac_enc = out
            .column_by_name("mac_address_encrypted")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(mac_enc.value(0), "ENCRYPTED_MAC");
        // latitude_encrypted should be NULL (plaintext was present)
        let lat_enc = out
            .column_by_name("latitude_encrypted")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert!(lat_enc.is_null(0));
    }

    #[tokio::test]
    async fn test_plaintext_wins_over_encrypted() {
        let stage = make_stage(true, false);
        // Both field_value and encrypted_field_value present
        let input = make_input(
            r#"[{"field_name":"macAddress","field_value":"AA:BB:CC","encrypted_field_value":"ENCRYPTED"}]"#,
        );
        let outputs = stage.process(input, &test_ctx()).await.unwrap();
        let out = &outputs[0].batch;
        let mac = out
            .column_by_name("mac_address")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(mac.value(0), "AA:BB:CC");
        // Encrypted column should be NULL when plaintext is present
        let mac_enc = out
            .column_by_name("mac_address_encrypted")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert!(mac_enc.is_null(0));
    }

    #[tokio::test]
    async fn test_malformed_json_yields_all_null() {
        let stage = make_stage(false, false);
        let input = make_input("NOT VALID JSON {{{");
        let outputs = stage.process(input, &test_ctx()).await.unwrap();
        let out = &outputs[0].batch;
        let lat = out
            .column_by_name("latitude")
            .unwrap()
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap();
        assert!(lat.is_null(0));
    }

    #[tokio::test]
    async fn test_heterogeneous_string_to_number_coercion() {
        let stage = make_stage(false, false);
        // satelliteId as string "99" should coerce to i32
        let input = make_input(
            r#"[{"field_name":"satelliteId","field_value":"99"}]"#,
        );
        let outputs = stage.process(input, &test_ctx()).await.unwrap();
        let out = &outputs[0].batch;
        let sat = out
            .column_by_name("satelliteid")
            .unwrap()
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        assert_eq!(sat.value(0), 99);
    }

    #[tokio::test]
    async fn test_drop_source() {
        let stage = make_stage(false, true);
        let input = make_input(
            r#"[{"field_name":"latitude","field_value":1.0}]"#,
        );
        let outputs = stage.process(input, &test_ctx()).await.unwrap();
        let out = &outputs[0].batch;
        // "fields" column should have been dropped
        assert!(out.schema().index_of("fields").is_err());
        // "message_type" should still be present
        assert!(out.schema().index_of("message_type").is_ok());
    }

    #[tokio::test]
    async fn test_target_table_guard() {
        let mut stage = make_stage(false, false);
        stage.target_table = Some("NtdNavigationUpdate".into());

        // Non-matching table → pass through unchanged
        let schema = Arc::new(Schema::new(vec![
            Field::new("fields", DataType::Utf8, true),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![Arc::new(StringArray::from(vec![r#"[{"field_name":"latitude","field_value":1.0}]"#]))],
        )
        .unwrap();
        let input = StageBatch::named("OtherTable", batch, 1000);
        let outputs = stage.process(input, &test_ctx()).await.unwrap();
        assert_eq!(outputs.len(), 1);
        // Should NOT have extracted columns (passed through)
        assert!(outputs[0].batch.schema().index_of("latitude").is_err());
    }
}
