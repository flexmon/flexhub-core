//! Centralized Arrow column type coercion for *Flex formats.
//!
//! When FlexStream's processing pipeline produces Arrow columns with types
//! that don't match the manifest/YAML declaration (e.g., a JOIN enrichment
//! yields StringArray for a column declared as `int32`), this module casts
//! them to match before encoding.
//!
//! The manifest is the source of truth — encoders must produce shards that
//! match the declared types exactly.

use anyhow::Result;
use arrow::array::*;
use arrow::datatypes::{Field, Schema};
use arrow::record_batch::RecordBatch;
use std::sync::Arc;
use tracing::debug;

use crate::encode::ColumnTypeSpec;
use crate::schema::type_string_to_arrow;

/// Coerce an Arrow RecordBatch so each column matches the declared type.
///
/// For each column in `declared_columns`, if the batch has a column with
/// the same name but a different Arrow type, attempt to cast it using
/// Arrow's `compute::cast()` kernel.
///
/// Columns not in `declared_columns` are passed through unchanged.
/// Columns in `declared_columns` but missing from `batch` are skipped.
///
/// This is the **pre-encode guardrail** — called before `encode_shard_v3()`
/// to ensure shard data always matches the manifest schema.
pub fn coerce_batch_to_schema(
    batch: &RecordBatch,
    declared_columns: &[ColumnTypeSpec],
) -> Result<RecordBatch> {
    let schema = batch.schema();
    let mut new_arrays: Vec<Arc<dyn Array>> = Vec::with_capacity(batch.num_columns());
    let mut new_fields: Vec<Field> = Vec::with_capacity(batch.num_columns());
    let mut coerced_count = 0usize;

    for (col_idx, field) in schema.fields().iter().enumerate() {
        let col = batch.column(col_idx);

        // Look up declared type for this column
        if let Some(spec) = declared_columns
            .iter()
            .find(|s| s.name == *field.name() && s.col_type != "list_struct")
        {
            // `list_struct` is deliberately excluded above: the member list rides
            // in the runtime Arrow schema, not in the type string, so there is no
            // target type to coerce toward — `type_string_to_arrow` would panic
            // rather than guess one. The stage that produced the column already
            // built it as List<Struct>, and the encoder shreds it from there.
            let target_dt = type_string_to_arrow(&spec.col_type);

            if col.data_type() != &target_dt {
                // Type mismatch — delegate to centralized harmonize_array
                match crate::common::harmonize_array(col, &target_dt) {
                    Ok(harmonized) => {
                        debug!(
                            column = field.name().as_str(),
                            from = ?col.data_type(),
                            to = ?target_dt,
                            "Coerced column type to match manifest declaration"
                        );
                        new_arrays.push(harmonized);
                        new_fields.push(Field::new(field.name(), target_dt, field.is_nullable()));
                        coerced_count += 1;
                        continue;
                    }
                    Err(e) => {
                        anyhow::bail!(
                            "Strict type enforcement failed for column '{}': Expected '{:?}' from manifest, but found '{:?}' in Arrow stream. Error: {}",
                            field.name(),
                            target_dt,
                            col.data_type(),
                            e
                        );
                    }
                }
            }
        }

        // No coercion needed — pass through
        new_arrays.push(col.clone());
        new_fields.push(field.as_ref().clone());
    }

    if coerced_count > 0 {
        debug!(coerced = coerced_count, total = batch.num_columns(), "Batch type coercion complete");
    }

    let new_schema = Arc::new(Schema::new(new_fields));
    Ok(RecordBatch::try_new(new_schema, new_arrays)?)
}

// ═══════════════════════════════════════════════════════════
//  Tests
// ═══════════════════════════════════════════════════════════

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::datatypes::{DataType, Field, Schema};

    /// String column declared as int32 in manifest — should be coerced.
    #[test]
    fn test_coerce_string_to_int32() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("beamid", DataType::Utf8, true),
        ]));
        let arr = StringArray::from(vec![Some("42"), Some("7"), None, Some("100")]);
        let batch = RecordBatch::try_new(schema, vec![Arc::new(arr)]).unwrap();

        let declared = vec![
            ColumnTypeSpec { name: "beamid".into(), col_type: "int32".into(), source: None },
        ];

        let result = coerce_batch_to_schema(&batch, &declared).unwrap();
        assert_eq!(result.schema().field(0).data_type(), &DataType::Int32);

        let col = result.column(0).as_any().downcast_ref::<Int32Array>().unwrap();
        assert_eq!(col.value(0), 42);
        assert_eq!(col.value(1), 7);
        assert!(col.is_null(2));
        assert_eq!(col.value(3), 100);
    }

    /// A `list_struct` column declared in `temporal_columns` must pass through.
    ///
    /// `type_string_to_arrow` panics on "list_struct" rather than guessing — the
    /// member list is not in the type string — so resolving a target type here
    /// would take down the pipeline at the first shard flush.
    #[test]
    fn list_struct_is_passed_through_not_resolved() {
        use arrow::datatypes::Fields;

        let members: Fields = vec![Field::new("sym_rate", DataType::Float64, true)].into();
        let values = Arc::new(Float64Array::from(vec![1.5, 2.5])) as ArrayRef;
        let structs = StructArray::new(members.clone(), vec![values], None);
        let item = Arc::new(Field::new("item", DataType::Struct(members), false));
        let list = ListArray::new(
            item.clone(),
            arrow::buffer::OffsetBuffer::new(vec![0, 1, 2].into()),
            Arc::new(structs),
            None,
        );
        let dt = DataType::List(item);
        let schema = Arc::new(Schema::new(vec![Field::new("metrics", dt.clone(), true)]));
        let batch = RecordBatch::try_new(schema, vec![Arc::new(list)]).unwrap();

        let declared = vec![ColumnTypeSpec {
            name: "metrics".into(),
            col_type: "list_struct".into(),
            source: None,
        }];

        let result = coerce_batch_to_schema(&batch, &declared).unwrap();
        assert_eq!(result.schema().field(0).data_type(), &dt);
    }

    /// String column declared as float64 — should be coerced.
    #[test]
    fn test_coerce_string_to_float64() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("latitude", DataType::Utf8, true),
        ]));
        let arr = StringArray::from(vec![Some("37.7749"), Some("-122.4194")]);
        let batch = RecordBatch::try_new(schema, vec![Arc::new(arr)]).unwrap();

        let declared = vec![
            ColumnTypeSpec { name: "latitude".into(), col_type: "float64".into(), source: None },
        ];

        let result = coerce_batch_to_schema(&batch, &declared).unwrap();
        assert_eq!(result.schema().field(0).data_type(), &DataType::Float64);

        let col = result.column(0).as_any().downcast_ref::<Float64Array>().unwrap();
        assert!((col.value(0) - 37.7749).abs() < 0.001);
    }

    /// Column already matches declared type — should pass through unchanged.
    #[test]
    fn test_coerce_passthrough_matching_type() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("count", DataType::Int64, false),
        ]));
        let arr = Int64Array::from(vec![100, 200, 300]);
        let batch = RecordBatch::try_new(schema, vec![Arc::new(arr)]).unwrap();

        let declared = vec![
            ColumnTypeSpec { name: "count".into(), col_type: "int64".into(), source: None },
        ];

        let result = coerce_batch_to_schema(&batch, &declared).unwrap();
        assert_eq!(result.schema().field(0).data_type(), &DataType::Int64);
        assert_eq!(result.num_rows(), 3);
    }

    /// Mixed batch: some columns need coercion, some don't.
    #[test]
    fn test_coerce_mixed_batch() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("name", DataType::Utf8, true),
            Field::new("beamid", DataType::Utf8, true),
            Field::new("bytes", DataType::Int64, false),
        ]));
        let name = StringArray::from(vec!["alice", "bob"]);
        let beamid = StringArray::from(vec!["42", "99"]);
        let bytes = Int64Array::from(vec![1000, 2000]);
        let batch = RecordBatch::try_new(
            schema,
            vec![Arc::new(name), Arc::new(beamid), Arc::new(bytes)],
        ).unwrap();

        let declared = vec![
            ColumnTypeSpec { name: "name".into(), col_type: "string".into(), source: None },
            ColumnTypeSpec { name: "beamid".into(), col_type: "int32".into(), source: None },
            ColumnTypeSpec { name: "bytes".into(), col_type: "int64".into(), source: None },
        ];
        let result = coerce_batch_to_schema(&batch, &declared).unwrap();
        assert_eq!(result.schema().field(0).data_type(), &DataType::Dictionary(Box::new(DataType::UInt16), Box::new(DataType::Utf8)));
        assert_eq!(result.schema().field(1).data_type(), &DataType::Int32);
        assert_eq!(result.schema().field(2).data_type(), &DataType::Int64);

    }

    /// Column not in declared list — passes through unchanged.
    #[test]
    fn test_coerce_undeclared_column_passthrough() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("extra_col", DataType::Utf8, true),
        ]));
        let arr = StringArray::from(vec!["hello"]);
        let batch = RecordBatch::try_new(schema, vec![Arc::new(arr)]).unwrap();

        // Empty declared columns — everything passes through
        let result = coerce_batch_to_schema(&batch, &[]).unwrap();
        assert_eq!(result.schema().field(0).data_type(), &DataType::Utf8);
    }

    /// Int64 column declared as float64 — Arrow cast handles this.
    #[test]
    fn test_coerce_int64_to_float64() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("metric", DataType::Int64, false),
        ]));
        let arr = Int64Array::from(vec![100, 200, 300]);
        let batch = RecordBatch::try_new(schema, vec![Arc::new(arr)]).unwrap();

        let declared = vec![
            ColumnTypeSpec { name: "metric".into(), col_type: "float64".into(), source: None },
        ];

        let result = coerce_batch_to_schema(&batch, &declared).unwrap();
        assert_eq!(result.schema().field(0).data_type(), &DataType::Float64);
    }

    /// Regression: Avro produces Timestamp(Second, None) but manifest declares
    /// timestamp_s which maps to Timestamp(Second, Some("UTC")). The coercion
    /// must re-label the timezone metadata without altering values.
    /// Without this fix, encode_shard_v3 fails with:
    ///   "expected Timestamp(Second, Some("UTC")) but found Timestamp(Second, None)"
    #[test]
    fn test_coerce_timestamp_timezone_relabel() {
        use arrow::datatypes::TimeUnit;

        let schema = Arc::new(Schema::new(vec![
            Field::new("record_ts", DataType::Timestamp(TimeUnit::Second, None), true),
        ]));
        let arr = TimestampSecondArray::from(vec![Some(1700000000), Some(1700001000), None]);
        let batch = RecordBatch::try_new(schema, vec![Arc::new(arr)]).unwrap();

        let declared = vec![
            ColumnTypeSpec { name: "record_ts".into(), col_type: "timestamp_s".into(), source: None },
        ];

        let result = coerce_batch_to_schema(&batch, &declared).unwrap();
        // Must be Timestamp(Second, Some("UTC")) after coercion
        assert_eq!(
            result.schema().field(0).data_type(),
            &DataType::Timestamp(TimeUnit::Second, Some("UTC".into())),
            "Timestamp timezone must be re-labeled to UTC"
        );

        // Values must be preserved exactly
        let col = result.column(0).as_any()
            .downcast_ref::<TimestampSecondArray>().unwrap();
        assert_eq!(col.value(0), 1700000000);
        assert_eq!(col.value(1), 1700001000);
        assert!(col.is_null(2));
    }

    /// Regression: GFB geometry requires f32 but Avro sources produce f64.
    /// The coercion must cast Float64 → Float32 without panicking.
    /// Without this fix, the GFB encoder panicked:
    ///   "GFB longitude must be configured as float32 in pipeline.yaml"
    #[test]
    fn test_coerce_float64_to_float32_geometry() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("longitude", DataType::Float64, true),
            Field::new("latitude", DataType::Float64, true),
            Field::new("altitude", DataType::Float64, true),
        ]));
        let lon = Float64Array::from(vec![Some(-122.4194), Some(37.7749)]);
        let lat = Float64Array::from(vec![Some(37.7749), Some(-122.4194)]);
        let alt = Float64Array::from(vec![Some(10000.5), Some(35000.0)]);
        let batch = RecordBatch::try_new(
            schema,
            vec![Arc::new(lon), Arc::new(lat), Arc::new(alt)],
        ).unwrap();

        let declared = vec![
            ColumnTypeSpec { name: "longitude".into(), col_type: "float32".into(), source: None },
            ColumnTypeSpec { name: "latitude".into(), col_type: "float32".into(), source: None },
            ColumnTypeSpec { name: "altitude".into(), col_type: "float32".into(), source: None },
        ];

        let result = coerce_batch_to_schema(&batch, &declared).unwrap();
        assert_eq!(result.schema().field(0).data_type(), &DataType::Float32);
    }
}
