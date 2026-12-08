//! JSON array unnest stage — fan-out: one input → multiple named sub-tables.

use anyhow::Result;
use arrow::array::{Array, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use async_trait::async_trait;
use std::sync::Arc;

use crate::engine::stage::{Stage, StageBatch, StageContext};
use crate::transform::json_flattener::JsonExtractPlan;

/// JSON unnest fan-out stage.
///
/// Holds pre-compiled `JsonExtractPlan`s and delegates to their `extract_batch` methods.
/// Takes a single RecordBatch and unnests JSON arrays from specified fields,
/// producing one named `StageBatch` per unnest config.
pub struct JsonUnnestStage {
    /// (table_name, plan, compiled_filter, literals) per sub-table
    pub plans: Vec<(
        String,
        JsonExtractPlan,
        Option<crate::engine::stages::lag::CompiledFilter>,
        Vec<(String, String)>
    )>,
}

#[async_trait]
impl Stage for JsonUnnestStage {
    async fn process(
        &self,
        input: StageBatch,
        ctx: &StageContext,
    ) -> Result<Vec<StageBatch>> {
        let batch = &input.batch;
        let num_rows = batch.num_rows();
        let schema = batch.schema();
        let mut outputs = Vec::new();

        // Collect unique source fields consumed by this stage's plans
        let consumed_sources: std::collections::HashSet<&str> = self.plans
            .iter()
            .map(|(_, plan, _, _)| plan.source_field.as_str())
            .collect();

        // Heavyweight columns consumed by prior stages (map_extract, avro_decode)
        // that should not be broadcast into sub-table rows.
        const DROP_AFTER_CONSUME: &[&str] = &["data", "tags", "metadata"];

        // Broadcast only columns NOT consumed by extraction stages.
        // This prevents duplicating ~50KB/row JSON `data` into every sub-table row.
        let mut broadcast_arrays: Vec<Arc<dyn arrow::array::Array>> = Vec::new();
        let mut broadcast_fields: Vec<Arc<Field>> = Vec::new();
        for (col_idx, field) in schema.fields().iter().enumerate() {
            let name = field.name().as_str();
            if consumed_sources.contains(name) || DROP_AFTER_CONSUME.contains(&name) {
                continue;
            }
            broadcast_fields.push(field.clone()); // Arc<Field> refcount
            broadcast_arrays.push(batch.column(col_idx).clone());
        }

        for (table_name, plan, row_filter, literal_cols) in &self.plans {
            // Find the source JSON field
            let source_arr = schema.index_of(&plan.source_field)
                .ok()
                .map(|i| batch.column(i))
                .and_then(|c| c.as_any().downcast_ref::<StringArray>());

            let data_refs: Vec<&str> = match source_arr {
                Some(arr) => (0..num_rows)
                    .map(|i| if arr.is_null(i) { "{}" } else { arr.value(i) })
                    .collect(),
                None => {
                    continue;
                },
            };

            let extracted = plan
                .extract_batch_with_stats(&data_refs, &broadcast_arrays, &broadcast_fields)
                .map(|(batch, parse_errors)| {
                    if parse_errors > 0 {
                        ctx.metrics.warnings_total
                            .with_label_values(&["json_unnest_parse"])
                            .inc_by(parse_errors);
                    }
                    batch
                });
            match extracted {
                Ok(unnested) if unnested.num_rows() > 0 => {
                    // Inject literal columns (e.g., direction = "rl")
                    let unnested = if !literal_cols.is_empty() {
                        let nr = unnested.num_rows();
                        let mut fields: Vec<Arc<Field>> = unnested.schema().fields().iter().map(|f| f.clone()).collect();
                        let mut arrays: Vec<Arc<dyn arrow::array::Array>> = unnested.columns().to_vec();
                        for (lit_name, lit_val) in literal_cols {
                            fields.push(Arc::new(Field::new(lit_name, DataType::Utf8, true)));
                            let arr = arrow::array::StringArray::from_iter_values(std::iter::repeat(lit_val.as_str()).take(nr));
                            arrays.push(Arc::new(arr));
                        }
                        RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays)
                            .unwrap_or(unnested)
                    } else {
                        unnested
                    };

                    // Apply row filter if specified
                    let filtered = if let Some(compiled_filter) = row_filter {
                        let matching_indices = compiled_filter.matches_batch(&unnested)?;
                        if matching_indices.is_empty() {
                            continue;
                        }
                        arrow::compute::take_record_batch(&unnested, &matching_indices)?
                    } else {
                        unnested
                    };

                    outputs.push(StageBatch::named(table_name, filtered, input.epoch));
                }
                Ok(_zero_rows) => {}
                Err(e) => {
                    tracing::warn!(error = format!("{:#}", e), table = %table_name, "JSON unnest failed");
                }
            }
        }

        Ok(outputs)
    }

    fn name(&self) -> &str { "json_unnest" }
}

