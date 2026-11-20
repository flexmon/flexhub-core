//! Array Enrich stage — lookup each element in a List array against a dimension table.
//!
//! For each element in the source List<Utf8> array:
//! 1. Apply column transforms (e.g., replace(_, -))
//! 2. Look up in BigQuery enrichment table
//! 3. Append result to output List array
//!
//! Outputs a new List array with the enriched values (e.g., List<Float64> for bits_per_sym lookup).

use anyhow::{Context, Result};
use arrow::array::{
    Array, Float64Builder, Int32Builder, Int64Builder, ListArray, StringBuilder, StringArray,
};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use async_trait::async_trait;
use std::sync::Arc;
use tracing::{error, warn};

use crate::engine::join::LookupTable;
use crate::engine::stage::{Stage, StageBatch, StageContext};
use crate::transform::column_transforms::TransformOp;

/// Array Enrich stage configuration.
pub struct ArrayEnrichLookupStage {
    /// Column name holding the List<Utf8> array to enrich.
    pub source_field: String,
    /// Output column name for the enriched List array.
    pub output_field: String,
    /// The pre-loaded lookup table (from BigQuery).
    pub lookup_table: Arc<LookupTable>,
    /// Transform operations to apply to each array element before lookup.
    /// Example: [Replace("_", "-")] to transform "flm_qpsk_1_2" → "flm-qpsk-1-2"
    pub transforms: Vec<TransformOp>,
    /// If true, drop the source_field column from output.
    pub drop_source: bool,
}

#[async_trait]
impl Stage for ArrayEnrichLookupStage {
    async fn process(
        &self,
        input: StageBatch,
        _ctx: &StageContext,
    ) -> Result<Vec<StageBatch>> {
        let batch = &input.batch;
        let schema = batch.schema();
        let num_rows = batch.num_rows();
        let epoch = input.epoch;
        let table_name = input.table_name.clone();

        // Find the source column
        let src_idx = match schema.index_of(&self.source_field) {
            Ok(idx) => idx,
            Err(_) => {
                warn!(
                    source_field = %self.source_field,
                    "array_enrich: source field not found, passing through"
                );
                return Ok(vec![input]);
            }
        };

        let src_col = batch.column(src_idx);
        let src_list = match src_col.as_any().downcast_ref::<ListArray>() {
            Some(arr) => arr,
            None => {
                warn!(
                    source_field = %self.source_field,
                    "array_enrich: source field is not ListArray, passing through"
                );
                return Ok(vec![input]);
            }
        };

        // Determine output data type based on lookup table
        let lookup_col_types = self.lookup_table.get_column_types();
        if lookup_col_types.is_empty() {
            return Err(anyhow::anyhow!(
                "array_enrich: lookup table has no columns to enrich"
            ));
        }

        // For now, we only support single-column enrichment (e.g., just bits_per_sym)
        // Multi-column would require returning List<Struct> which is more complex
        if lookup_col_types.len() != 1 {
            return Err(anyhow::anyhow!(
                "array_enrich: currently only supports single-column enrichment, found {} columns",
                lookup_col_types.len()
            ));
        }

        let output_type = &lookup_col_types[0];

        // Build enriched list based on output type
        match output_type {
            DataType::Float64 => {
                self.enrich_to_f64_list(src_list, num_rows, src_idx, batch, &schema, epoch, table_name)
            }
            DataType::Int64 => {
                self.enrich_to_i64_list(src_list, num_rows, src_idx, batch, &schema, epoch, table_name)
            }
            DataType::Int32 => {
                self.enrich_to_i32_list(src_list, num_rows, src_idx, batch, &schema, epoch, table_name)
            }
            DataType::Utf8 => {
                self.enrich_to_string_list(src_list, num_rows, src_idx, batch, &schema, epoch, table_name)
            }
            _ => Err(anyhow::anyhow!(
                "array_enrich: unsupported output type {:?}",
                output_type
            )),
        }
    }

    fn name(&self) -> &str {
        "array_enrich"
    }
}

impl ArrayEnrichLookupStage {
    /// Apply transforms to a string value.
    fn apply_transforms(&self, value: &str) -> String {
        let mut result = value.to_string();
        for transform in &self.transforms {
            result = match transform {
                crate::transform::column_transforms::TransformOp::Replace(from, to) => {
                    result.replace(from, to)
                }
                crate::transform::column_transforms::TransformOp::Lowercase => result.to_lowercase(),
                crate::transform::column_transforms::TransformOp::Uppercase => result.to_uppercase(),
                crate::transform::column_transforms::TransformOp::StripColons => result.replace(":", ""),
                _ => result, // Other transforms not applicable to simple string replacement
            };
        }
        result
    }

    /// Enrich to List<Float64>
    fn enrich_to_f64_list(
        &self,
        src_list: &ListArray,
        num_rows: usize,
        src_idx: usize,
        batch: &RecordBatch,
        schema: &Arc<Schema>,
        epoch: i64,
        table_name: Option<String>,
    ) -> Result<Vec<StageBatch>> {
        let mut list_builder = arrow::array::ListBuilder::new(Float64Builder::new());

        for i in 0..num_rows {
            if src_list.is_null(i) {
                list_builder.append_null();
                continue;
            }

            let original_list = src_list.value(i);
            let original_strings = original_list
                .as_any()
                .downcast_ref::<StringArray>()
                .with_context(|| {
                    format!("array_enrich: expected StringArray in list at row {}", i)
                })?;

            let values_builder = list_builder.values();
            let mut lookup_success = 0;
            let mut lookup_fail = 0;

            for j in 0..original_strings.len() {
                if original_strings.is_null(j) {
                    values_builder.append_null();
                    continue;
                }

                let raw_value = original_strings.value(j);
                let transformed = self.apply_transforms(raw_value);

                // Lookup in dimension table
                if let Some(ref_guard) = self.lookup_table.shared().get(transformed.as_str()) {
                    let lookup_row = ref_guard.value();
                    if let Some(crate::engine::join::LookupValue::Float64(v)) =
                        lookup_row.values.first()
                    {
                        values_builder.append_value(*v);
                        lookup_success += 1;
                    } else {
                        values_builder.append_null();
                        lookup_fail += 1;
                    }
                } else {
                    values_builder.append_null();
                    lookup_fail += 1;
                    if lookup_fail <= 3 {
                        warn!(
                            row = i,
                            element = j,
                            raw = raw_value,
                            transformed = %transformed,
                            "array_enrich: lookup failed for element"
                        );
                    }
                }
            }

            if original_strings.len() > 0 && lookup_success == 0 {
                warn!(
                    row = i,
                    total_elements = original_strings.len(),
                    failed = lookup_fail,
                    "array_enrich: ALL lookups failed for this row"
                );
            }

            list_builder.append(true);
        }

        let enriched_array = Arc::new(list_builder.finish());
        self.build_output_batch(enriched_array, src_idx, batch, schema, DataType::Float64, epoch, table_name)
    }

    /// Enrich to List<Int64>
    fn enrich_to_i64_list(
        &self,
        src_list: &ListArray,
        num_rows: usize,
        src_idx: usize,
        batch: &RecordBatch,
        schema: &Arc<Schema>,
        epoch: i64,
        table_name: Option<String>,
    ) -> Result<Vec<StageBatch>> {
        let mut list_builder = arrow::array::ListBuilder::new(Int64Builder::new());

        for i in 0..num_rows {
            if src_list.is_null(i) {
                list_builder.append_null();
                continue;
            }

            let original_list = src_list.value(i);
            let original_strings = original_list
                .as_any()
                .downcast_ref::<StringArray>()
                .with_context(|| {
                    format!("array_enrich: expected StringArray in list at row {}", i)
                })?;

            let values_builder = list_builder.values();

            for j in 0..original_strings.len() {
                if original_strings.is_null(j) {
                    values_builder.append_null();
                    continue;
                }

                let raw_value = original_strings.value(j);
                let transformed = self.apply_transforms(raw_value);

                if let Some(ref_guard) = self.lookup_table.shared().get(transformed.as_str()) {
                    let lookup_row = ref_guard.value();
                    if let Some(crate::engine::join::LookupValue::Int64(v)) =
                        lookup_row.values.first()
                    {
                        values_builder.append_value(*v);
                    } else {
                        values_builder.append_null();
                    }
                } else {
                    values_builder.append_null();
                }
            }

            list_builder.append(true);
        }

        let enriched_array = Arc::new(list_builder.finish());
        self.build_output_batch(enriched_array, src_idx, batch, schema, DataType::Int64, epoch, table_name)
    }

    /// Enrich to List<Int32>
    fn enrich_to_i32_list(
        &self,
        src_list: &ListArray,
        num_rows: usize,
        src_idx: usize,
        batch: &RecordBatch,
        schema: &Arc<Schema>,
        epoch: i64,
        table_name: Option<String>,
    ) -> Result<Vec<StageBatch>> {
        let mut list_builder = arrow::array::ListBuilder::new(Int32Builder::new());

        for i in 0..num_rows {
            if src_list.is_null(i) {
                list_builder.append_null();
                continue;
            }

            let original_list = src_list.value(i);
            let original_strings = original_list
                .as_any()
                .downcast_ref::<StringArray>()
                .with_context(|| {
                    format!("array_enrich: expected StringArray in list at row {}", i)
                })?;

            let values_builder = list_builder.values();

            for j in 0..original_strings.len() {
                if original_strings.is_null(j) {
                    values_builder.append_null();
                    continue;
                }

                let raw_value = original_strings.value(j);
                let transformed = self.apply_transforms(raw_value);

                if let Some(ref_guard) = self.lookup_table.shared().get(transformed.as_str()) {
                    let lookup_row = ref_guard.value();
                    if let Some(crate::engine::join::LookupValue::Int32(v)) =
                        lookup_row.values.first()
                    {
                        values_builder.append_value(*v);
                    } else {
                        values_builder.append_null();
                    }
                } else {
                    values_builder.append_null();
                }
            }

            list_builder.append(true);
        }

        let enriched_array = Arc::new(list_builder.finish());
        self.build_output_batch(enriched_array, src_idx, batch, schema, DataType::Int32, epoch, table_name)
    }

    /// Enrich to List<Utf8>
    fn enrich_to_string_list(
        &self,
        src_list: &ListArray,
        num_rows: usize,
        src_idx: usize,
        batch: &RecordBatch,
        schema: &Arc<Schema>,
        epoch: i64,
        table_name: Option<String>,
    ) -> Result<Vec<StageBatch>> {
        let mut list_builder = arrow::array::ListBuilder::new(StringBuilder::new());

        for i in 0..num_rows {
            if src_list.is_null(i) {
                list_builder.append_null();
                continue;
            }

            let original_list = src_list.value(i);
            let original_strings = original_list
                .as_any()
                .downcast_ref::<StringArray>()
                .with_context(|| {
                    format!("array_enrich: expected StringArray in list at row {}", i)
                })?;

            let values_builder = list_builder.values();

            for j in 0..original_strings.len() {
                if original_strings.is_null(j) {
                    values_builder.append_null();
                    continue;
                }

                let raw_value = original_strings.value(j);
                let transformed = self.apply_transforms(raw_value);

                if let Some(ref_guard) = self.lookup_table.shared().get(transformed.as_str()) {
                    let lookup_row = ref_guard.value();
                    if let Some(crate::engine::join::LookupValue::Utf8(v)) =
                        lookup_row.values.first()
                    {
                        values_builder.append_value(v);
                    } else {
                        values_builder.append_null();
                    }
                } else {
                    values_builder.append_null();
                }
            }

            list_builder.append(true);
        }

        let enriched_array = Arc::new(list_builder.finish());
        self.build_output_batch(enriched_array, src_idx, batch, schema, DataType::Utf8, epoch, table_name)
    }

    /// Build the output batch with enriched array column.
    fn build_output_batch(
        &self,
        enriched_array: Arc<dyn Array>,
        src_idx: usize,
        batch: &RecordBatch,
        schema: &Arc<Schema>,
        element_type: DataType,
        epoch: i64,
        table_name: Option<String>,
    ) -> Result<Vec<StageBatch>> {
        let mut fields: Vec<Field> = Vec::new();
        let mut arrays: Vec<Arc<dyn Array>> = Vec::new();

        // Copy existing columns (optionally dropping source)
        for (idx, field) in schema.fields().iter().enumerate() {
            if self.drop_source && idx == src_idx {
                continue;
            }
            fields.push(field.as_ref().clone());
            arrays.push(batch.column(idx).clone());
        }

        // Append the enriched array
        fields.push(Field::new(
            &self.output_field,
            DataType::List(Arc::new(Field::new("item", element_type, true))),
            true,
        ));
        arrays.push(enriched_array);

        let output = RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays)
            .context("Failed to create output batch in array_enrich")?;

        Ok(vec![StageBatch {
            table_name,
            batch: output,
            epoch,
        }])
    }
}
