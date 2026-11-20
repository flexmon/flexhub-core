//! Dimension enrichment JOIN stage — BQ lookup applied per-row.

use anyhow::Result;
use arrow::array::ArrayBuilder;
use async_trait::async_trait;
use std::sync::Arc;

use crate::engine::join::LookupTable;
use crate::engine::stage::{Stage, StageBatch, StageContext};

/// Dimension enrichment stage.
///
/// Performs a LEFT JOIN against a pre-loaded dimension table (from BigQuery).
/// The lookup table is loaded during init and periodically refreshed.
///
/// Supports both single-column and composite (multi-column) join keys.
/// For composite keys, values are concatenated with a separator at runtime
/// to match the keys built by `build_composite_key()` during dimension loading.
pub struct EnrichStage {
    /// Alias for this enrichment (for logging).
    pub alias: String,
    /// The pre-loaded lookup table.
    pub lookup_table: Arc<LookupTable>,
    /// Column name(s) used as the join key. Single-element for simple keys,
    /// multiple elements for composite keys.
    pub join_key_columns: Vec<String>,
    /// Separator for composite keys (e.g. ":"). Ignored for single-column keys.
    pub key_separator: String,
    /// Which `lookup_table.columns` to append (`None` = all). Set when reading a
    /// named state table, whose rows also hold the key columns.
    pub selected: Option<Vec<bool>>,
}

#[async_trait]
impl Stage for EnrichStage {
    async fn process(
        &self,
        input: StageBatch,
        _ctx: &StageContext,
    ) -> Result<Vec<StageBatch>> {
        let output = if self.join_key_columns.len() == 1 {
            // Single-column key — use the fast path via LookupTable::enrich().
            // `LookupTable::enrich` does its OWN internal Utf8 cast for probing,
            // so we pass the input batch unchanged. Do NOT rebuild the batch with
            // a Utf8-cast key column here — that would propagate the Utf8 type to
            // the output and overwrite any upstream type_cast (Int32 → Utf8
            // regression) downstream sinks would then see the wrong type.
            let key_col_name = &self.join_key_columns[0];
            let key_idx = input.batch.schema().index_of(key_col_name)
                .map_err(|_| anyhow::anyhow!(
                    "Enrich JOIN key column '{}' not found in batch schema",
                    key_col_name
                ))?;
            self.lookup_table.enrich_selected(&input.batch, key_idx, self.selected.as_deref())?
        } else {
            // Composite key — build probe key from multiple columns per row
            self.enrich_composite(&input.batch)?
        };

        Ok(vec![StageBatch {
            table_name: input.table_name,
            batch: output,
            epoch: input.epoch,
        }])
    }

    fn name(&self) -> &str { "enrich" }
}

impl EnrichStage {
    /// Enrich a batch using a composite key built from multiple columns.
    fn enrich_composite(
        &self,
        batch: &arrow::record_batch::RecordBatch,
    ) -> Result<arrow::record_batch::RecordBatch> {
        use arrow::array::*;
        use arrow::datatypes::{DataType, Field};
        use crate::engine::join::LookupValue;

        // Resolve column indices for all key components (O(F) once per batch).
        let key_indices: Vec<usize> = self.join_key_columns.iter()
            .map(|col| {
                batch.schema().index_of(col)
                    .map_err(|_| anyhow::anyhow!(
                        "Enrich composite key column '{}' not found in batch schema (key columns: {:?})",
                        col, self.join_key_columns
                    ))
            })
            .collect::<Result<_>>()?;

        // Resolve key columns to StringArray once per batch. Non-string columns are
        // cast to Utf8 and stored as an owned Arc; string columns borrow via Arc::clone
        // (cheap refcount bump, no data copy). Eliminates per-row downcast.
        let key_owned: Vec<Arc<dyn Array>> = key_indices.iter()
            .map(|&idx| {
                let col = batch.column(idx);
                if col.data_type() == &DataType::Utf8 {
                    Ok(Arc::clone(col))
                } else {
                    arrow::compute::cast(col, &DataType::Utf8)
                        .map_err(|e| anyhow::anyhow!(
                            "Enrich: cannot cast key column at index {} ({:?}) to Utf8: {}",
                            idx, col.data_type(), e
                        ))
                }
            })
            .collect::<Result<_>>()?;
        // Downcast to StringArray once — zero allocations per row.
        let key_arrays: Vec<&StringArray> = key_owned.iter()
            .map(|a| a.as_any().downcast_ref::<StringArray>()
                .ok_or_else(|| anyhow::anyhow!("Enrich: key column is not Utf8 after cast")))
            .collect::<Result<_>>()?;

        let n_rows = batch.num_rows();
        let col_types = self.lookup_table.get_column_types();

        // Typed builder enum — eliminates Box<dyn ArrayBuilder> virtual dispatch and
        // per-row downcast_mut inside the hot loop.
        enum LookupBuilder {
            Str(StringBuilder),
            I32(Int32Builder),
            I64(Int64Builder),
            F64(Float64Builder),
            Bool(BooleanBuilder),
        }
        impl LookupBuilder {
            fn append_null(&mut self) {
                match self {
                    LookupBuilder::Str(b) => b.append_null(),
                    LookupBuilder::I32(b) => b.append_null(),
                    LookupBuilder::I64(b) => b.append_null(),
                    LookupBuilder::F64(b) => b.append_null(),
                    LookupBuilder::Bool(b) => b.append_null(),
                }
            }
            fn finish(self) -> ArrayRef {
                match self {
                    LookupBuilder::Str(mut b) => Arc::new(b.finish()),
                    LookupBuilder::I32(mut b) => Arc::new(b.finish()),
                    LookupBuilder::I64(mut b) => Arc::new(b.finish()),
                    LookupBuilder::F64(mut b) => Arc::new(b.finish()),
                    LookupBuilder::Bool(mut b) => Arc::new(b.finish()),
                }
            }
        }
        let mut lookup_builders: Vec<LookupBuilder> = col_types.iter().map(|dt| match dt {
            DataType::Utf8  => LookupBuilder::Str(StringBuilder::with_capacity(n_rows, n_rows * 16)),
            DataType::Int32 => LookupBuilder::I32(Int32Builder::with_capacity(n_rows)),
            DataType::Int64 => LookupBuilder::I64(Int64Builder::with_capacity(n_rows)),
            DataType::Float64 => LookupBuilder::F64(Float64Builder::with_capacity(n_rows)),
            DataType::Boolean => LookupBuilder::Bool(BooleanBuilder::with_capacity(n_rows)),
            _ => LookupBuilder::Str(StringBuilder::with_capacity(n_rows, n_rows * 16)),
        }).collect();

        let mut hits = 0u64;
        // Reused key buffer — zero allocation per row for the composite key.
        let mut key_buf = String::with_capacity(64);

        for row_idx in 0..n_rows {
            // Build composite key directly into the reused buffer.
            key_buf.clear();
            for (i, arr) in key_arrays.iter().enumerate() {
                if i > 0 { key_buf.push_str(&self.key_separator); }
                if !arr.is_null(row_idx) { key_buf.push_str(arr.value(row_idx)); }
            }

            // get() accepts &str via Borrow<str> — no String allocation.
            if let Some(ref_guard) = self.lookup_table.shared().get(key_buf.as_str()) {
                hits += 1;
                let lookup_row = ref_guard.value();
                for (col_idx, value) in lookup_row.values.iter().enumerate() {
                    match (&mut lookup_builders[col_idx], value) {
                        // Exact-type matches (JSON Number path from BQ REST API numeric columns)
                        (LookupBuilder::Str(b), LookupValue::Utf8(s))    => b.append_value(s),
                        (LookupBuilder::I32(b), LookupValue::Int32(v))   => b.append_value(*v),
                        (LookupBuilder::I64(b), LookupValue::Int64(v))   => b.append_value(*v),
                        (LookupBuilder::F64(b), LookupValue::Float64(v)) => b.append_value(*v),
                        (LookupBuilder::Bool(b), LookupValue::Boolean(v)) => b.append_value(*v),
                        // Float64→integer coercions: BQ REST returns INTEGER as JSON number
                        // (parsed to Float64 first), then set_column_types marks Int64/Int32
                        // via bq_field_type_to_arrow — so we get (I32|I64, Float64) at probe time.
                        (LookupBuilder::I32(b), LookupValue::Float64(v)) => b.append_value(*v as i32),
                        (LookupBuilder::I64(b), LookupValue::Float64(v)) => b.append_value(*v as i64),
                        // String-to-numeric coercion: BQ REST API returns ALL scalar values
                        // (including SAFE_CAST INT64 / column_types int64 columns) as JSON
                        // strings. Parse the string into the target numeric type so that
                        // column_types overrides and SAFE_CAST queries don't silently null out.
                        (LookupBuilder::I64(b), LookupValue::Utf8(s)) => {
                            if let Ok(v) = s.parse::<i64>() { b.append_value(v) } else { b.append_null() }
                        }
                        (LookupBuilder::I32(b), LookupValue::Utf8(s)) => {
                            if let Ok(v) = s.parse::<i32>() { b.append_value(v) } else { b.append_null() }
                        }
                        (LookupBuilder::F64(b), LookupValue::Utf8(s)) => {
                            if let Ok(v) = s.parse::<f64>() { b.append_value(v) } else { b.append_null() }
                        }
                        // Null or any remaining mismatch → null sentinel
                        (builder, _) => builder.append_null(),
                    }
                }
            } else {
                for builder in &mut lookup_builders {
                    builder.append_null();
                }
            }
        }

        tracing::debug!(rows = n_rows, hits, miss = n_rows as u64 - hits, alias = %self.alias, "Composite key enrich completed");

        // Build enriched batch: original + lookup columns.
        let mut schema_fields: Vec<Arc<Field>> = batch.schema().fields().iter().map(|f| f.clone()).collect();
        let mut columns: Vec<ArrayRef> = Vec::with_capacity(batch.num_columns() + self.lookup_table.columns.len());
        columns.extend(batch.columns().iter().cloned());

        for (col_idx, col_name) in self.lookup_table.columns.iter().enumerate() {
            let new_field = Arc::new(Field::new(col_name, col_types[col_idx].clone(), true));
            let new_array = lookup_builders.remove(0).finish();
            if self.selected.as_ref().is_some_and(|m| !m[col_idx]) {
                continue;
            }

            // If the column already exists, replace it to avoid duplicate fields with different types.
            if let Ok(existing_idx) = batch.schema().index_of(col_name) {
                schema_fields[existing_idx] = new_field;
                columns[existing_idx] = new_array;
            } else {
                schema_fields.push(new_field);
                columns.push(new_array);
            }
        }

        let schema = std::sync::Arc::new(arrow::datatypes::Schema::new(schema_fields));
        Ok(arrow::record_batch::RecordBatch::try_new(schema, columns)?)
    }
}

/// Append a null to a type-specific builder (used by the single-key fast path).
#[allow(dead_code)]
fn append_null_to_builder(builder: &mut Box<dyn ArrayBuilder>, dt: &arrow::datatypes::DataType) {
    use arrow::array::*;
    use arrow::datatypes::DataType;
    match dt {
        DataType::Utf8 => builder.as_any_mut().downcast_mut::<StringBuilder>().unwrap().append_null(),
        DataType::Int32 => builder.as_any_mut().downcast_mut::<Int32Builder>().unwrap().append_null(),
        DataType::Int64 => builder.as_any_mut().downcast_mut::<Int64Builder>().unwrap().append_null(),
        DataType::Float64 => builder.as_any_mut().downcast_mut::<Float64Builder>().unwrap().append_null(),
        _ => builder.as_any_mut().downcast_mut::<StringBuilder>().unwrap().append_null(),
    }
}
