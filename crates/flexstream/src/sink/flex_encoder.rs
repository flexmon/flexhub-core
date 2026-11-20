//! *Flex encoding re-exports — delegates to the shared flex-format crate.
//!
//! Shards are written as SHD4 (`ShardOutput` below; `output.shard_format`
//! defaults to `shd4`).
//!
//! The encode/decode functions are re-exported from `flex_format::encode`;
//! `apply_source_renames` lives here because it is FlexStream-specific (the
//! pipeline output-spec `source:` rename is applied before any sink sees the
//! batch).

use anyhow::Result;
use arrow::array::{Array, ArrayRef, Float64Builder, Int32Builder, ListArray, ListBuilder, StringArray};
use arrow::datatypes::{DataType, Field};
use arrow::record_batch::RecordBatch;
use std::sync::Arc;

// Re-export everything from flex-format's encode module. encode_record_batch /
// encode_mfb_from_batch write the default format (SHD4); `encode_record_batch_as`
// takes an explicit `ShardVersion`.
pub use flex_format::encode::{
    FlexFormat,
    GeometryConfig,
    PositionColumns,
    ColumnTypeSpec,
    encode_column,
    hash_column_name,
    compress_gzip,
    flex_type_code,
    encode_record_batch,
    encode_record_batch_as,
    encode_mfb_from_batch,
    decode_mfb_to_batch,
    ShardVersion,
};

/// A pipeline's output: its Flex format, the shard file format it is written
/// in and, for GFB, the geometry its one-epoch files carry.
#[derive(Debug, Clone)]
pub struct ShardOutput {
    pub format: FlexFormat,
    pub version: ShardVersion,
    /// GFB `output.geometry`: one-epoch files (`encode_one_epoch`) write its
    /// position columns as `longitude` / `latitude` [/ `altitude`]. `None` for
    /// other formats. Multi-epoch shards take geometry from `MultiEpochShards`.
    pub geometry: Option<GeometryConfig>,
}

impl ShardOutput {
    /// The output written for a pipeline's `output` block.
    pub fn from_output_config(output: &crate::config::pipeline::OutputConfig) -> Result<Self> {
        let format = output.flex_format()?;
        let geometry = output.geometry.clone().filter(|_| format == FlexFormat::Gfb);
        Ok(Self { format, version: output.shard_version()?, geometry })
    }

    /// Encode one epoch's rows (output-spec renames already applied) as a
    /// one-epoch shard, coerced to `declared_columns`; GFB gets its geometry.
    pub fn encode_one_epoch(&self, batch: &RecordBatch, declared_columns: &[ColumnTypeSpec]) -> Result<bytes::Bytes> {
        flex_format::encode::encode_record_batch_with_geometry_as(
            batch, Some(declared_columns), self.geometry.as_ref(), self.version,
        )
    }

    /// Shard file extension (`shd4`).
    pub fn extension(&self) -> &'static str {
        self.version.extension()
    }
}

/// DGF rows must carry their cell: `_dg_cell_id`, after the output-spec renames
/// (`dgf.cell_id_column`). A shard without it would decode with zero cell ids,
/// so the write fails instead. FlexStream does not compute DGGRID cells.
/// Other formats pass.
pub fn require_cell_id(batch: &RecordBatch, format: &FlexFormat) -> Result<()> {
    const KEY: &str = crate::config::pipeline::DGF_CELL_ID;
    if *format == FlexFormat::Dgf && batch.schema().index_of(KEY).is_err() {
        anyhow::bail!(
            "dgf output: batch has no '{KEY}' column — each row must carry its DGGRID cell id \
             (set output.dgf.cell_id_column to the input column holding it)"
        );
    }
    Ok(())
}

// Shard v3 encoder (per-column gzip for HTTP Range Requests, now list-aware).
pub use flex_format::encode_shard_v3::encode_shard_v3;

/// Coerce Utf8 columns to `List<Int32>` or `List<Float64>` based on declared types.
///
/// For each Arrow column whose data type is `Utf8`, looks up a matching `ColumnTypeSpec`
/// (by `spec.source == col_name` or, when source is None, `spec.name == col_name`).
/// If the spec declares a list type (`list_int32`, `list_float64`, etc.), the column
/// values are parsed as JSON arrays and rebuilt as the proper Arrow List type.
///
/// Columns with no matching spec, or that are already the target type, are passed through
/// unchanged (zero-copy Arc clone). Column names are NOT changed by this function.
pub fn coerce_utf8_list_columns(batch: &RecordBatch, specs: &[ColumnTypeSpec]) -> Result<RecordBatch> {
    let needs_coercion = batch.schema().fields().iter().any(|f| {
        if !matches!(f.data_type(), DataType::Utf8) { return false; }
        let name = f.name().as_str();
        specs.iter().any(|s| {
            matches!(s.col_type.as_str(), "list_int32" | "int32[]" | "i32[]" | "list_float64" | "float64[]" | "f64[]")
            && (s.source.as_deref() == Some(name) || (s.source.is_none() && s.name == name))
        })
    });
    if !needs_coercion {
        return Ok(batch.clone());
    }

    let mut new_fields: Vec<Arc<Field>> = Vec::with_capacity(batch.num_columns());
    let mut new_cols: Vec<ArrayRef> = Vec::with_capacity(batch.num_columns());
    let schema = batch.schema();

    for col_idx in 0..batch.num_columns() {
        let field = schema.field(col_idx);
        let col = batch.column(col_idx);
        let col_name = field.name().as_str();

        if matches!(field.data_type(), DataType::Utf8) {
            if let Some(spec) = specs.iter().find(|s| {
                s.source.as_deref() == Some(col_name) || (s.source.is_none() && s.name == col_name)
            }) {
                let str_arr = col.as_any().downcast_ref::<StringArray>().unwrap();
                match spec.col_type.as_str() {
                    "list_int32" | "int32[]" | "i32[]" => {
                        let coerced = parse_json_to_list_i32(str_arr);
                        let dt = coerced.data_type().clone();
                        new_fields.push(Arc::new(Field::new(col_name, dt, field.is_nullable())));
                        new_cols.push(Arc::new(coerced) as ArrayRef);
                        continue;
                    }
                    "list_float64" | "float64[]" | "f64[]" => {
                        let coerced = parse_json_to_list_f64(str_arr);
                        let dt = coerced.data_type().clone();
                        new_fields.push(Arc::new(Field::new(col_name, dt, field.is_nullable())));
                        new_cols.push(Arc::new(coerced) as ArrayRef);
                        continue;
                    }
                    _ => {}
                }
            }
        }

        new_fields.push(Arc::new(field.clone()));
        new_cols.push(col.clone());
    }

    let schema = Arc::new(arrow::datatypes::Schema::new(new_fields));
    Ok(RecordBatch::try_new(schema, new_cols)?)
}

fn parse_json_to_list_i32(str_arr: &StringArray) -> ListArray {
    let mut builder = ListBuilder::new(Int32Builder::new());
    for i in 0..str_arr.len() {
        if str_arr.is_null(i) { builder.append_null(); continue; }
        let vals: Vec<serde_json::Value> = serde_json::from_str(str_arr.value(i)).unwrap_or_default();
        for v in &vals {
            builder.values().append_value(v.as_i64().map(|n| n as i32).unwrap_or(0));
        }
        builder.append(true);
    }
    builder.finish()
}

fn parse_json_to_list_f64(str_arr: &StringArray) -> ListArray {
    let mut builder = ListBuilder::new(Float64Builder::new());
    for i in 0..str_arr.len() {
        if str_arr.is_null(i) { builder.append_null(); continue; }
        let vals: Vec<serde_json::Value> = serde_json::from_str(str_arr.value(i)).unwrap_or_default();
        for v in &vals {
            builder.values().append_value(v.as_f64().unwrap_or(0.0));
        }
        builder.append(true);
    }
    builder.finish()
}

/// Rename batch columns according to `source` fields in the specs, coercing Utf8 list columns first.
///
/// 1. Coerces any Utf8 columns declared as `list_int32`/`list_float64` to proper Arrow List types.
/// 2. Renames columns: for each spec with `source` set, if the batch has a column named `source`,
///    that column is renamed to `name`.
/// Columns with no matching spec are passed through unchanged.
pub fn apply_source_renames(batch: &RecordBatch, specs: &[ColumnTypeSpec]) -> Result<RecordBatch> {
    // Coerce Utf8 → List columns before renaming so the correct type travels to GCS.
    let coerced = coerce_utf8_list_columns(batch, specs)?;

    if !specs.iter().any(|s| s.source.is_some()) {
        return Ok(coerced);
    }
    let schema = coerced.schema();
    let fields: Vec<Arc<Field>> = schema.fields().iter().map(|f| {
        if let Some(spec) = specs.iter().find(|s| {
            s.source.as_deref() == Some(f.name().as_str()) && s.name != f.name().as_str()
        }) {
            Arc::new(Field::new(&spec.name, f.data_type().clone(), f.is_nullable()))
        } else {
            f.clone()
        }
    }).collect();
    let new_schema = Arc::new(arrow::datatypes::Schema::new(fields));
    Ok(RecordBatch::try_new(new_schema, coerced.columns().to_vec())?)
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{Int64Array, StringArray};
    use arrow::datatypes::{Schema, Field, DataType};

    #[test]
    fn test_apply_source_renames_basic() {
        // Create batch with columns: "old_name", "value"
        let schema = Arc::new(Schema::new(vec![
            Field::new("old_name", DataType::Utf8, false),
            Field::new("value", DataType::Int64, false),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(vec!["a", "b"])),
                Arc::new(Int64Array::from(vec![1, 2])),
            ],
        ).unwrap();

        // Spec: rename "old_name" → "new_name"
        let specs = vec![
            ColumnTypeSpec {
                name: "new_name".to_string(),
                source: Some("old_name".to_string()),
                col_type: "string".to_string(),
            },
            ColumnTypeSpec {
                name: "value".to_string(),
                source: None,
                col_type: "int64".to_string(),
            },
        ];

        let result = apply_source_renames(&batch, &specs).unwrap();

        // Verify rename
        assert_eq!(result.schema().field(0).name(), "new_name");
        assert_eq!(result.schema().field(1).name(), "value");
        assert_eq!(result.num_rows(), 2);
    }

    #[test]
    fn test_apply_source_renames_no_renames() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("col1", DataType::Int64, false),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(Int64Array::from(vec![1, 2]))],
        ).unwrap();

        // No source fields - should return unchanged
        let specs = vec![
            ColumnTypeSpec {
                name: "col1".to_string(),
                source: None,
                col_type: "int64".to_string(),
            },
        ];

        let result = apply_source_renames(&batch, &specs).unwrap();
        assert_eq!(result.schema().field(0).name(), "col1");
    }
}
