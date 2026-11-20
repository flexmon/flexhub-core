//! Vstat deep-unnest stage — single-level JSON array unnest for vstat's 3-level nesting.
//!
//! Chain three of these stages to unnest devices → results → DSCP:
//!
//! ```yaml
//! - type: vstat_unnest          # level 1: devices
//!   source_field: data
//!   array_path: "$.data.videoStreaming.devices"
//!   columns:
//!     - { path: "version",                         output: vstat_version,  field_type: string }
//!     - { path: "data.videoStreaming.version",      output: schema_version, field_type: i32    }
//!     - { path: "$.mac",                           output: device_mac,     field_type: string }
//!     - { path: "$.results",                       output: results_json,   field_type: string }
//!
//! - type: vstat_unnest          # level 2: results
//!   source_field: results_json
//!   array_path: "$.results"
//!   columns:
//!     - { path: "$.ts[0]", output: ts_end,        field_type: i64    }
//!     - { path: "$.ts[1]", output: total_seconds, field_type: i64    }
//!     - { path: "$.DSCP",  output: dscp_json,     field_type: string }
//!
//! - type: vstat_unnest          # level 3: DSCP
//!   source_field: dscp_json
//!   array_path: "$.DSCP"
//!   columns:
//!     - { path: "$[0]", output: dscp_marking, field_type: i32 }
//!     - { path: "$[1]", output: total_bytes,  field_type: i64 }
//! ```
//!
//! Path convention (vstat flattener, differs from json_unnest):
//! - `$`-prefixed → navigate from the **array element** (e.g., `$.mac`, `$.ts[0]`, `$[0]`)
//! - Unprefixed → navigate from the **document root** (e.g., `version`, `data.videoStreaming.version`)
//!
//! When `array_path` fails to navigate (e.g., source field is itself the JSON array), the
//! flattener falls back to the parsed root, which lets stages 2 and 3 treat their source
//! column as the array directly.

use anyhow::{Context, Result};
use arrow::array::{Array, Int64Array, Int64Builder, StringArray};
use arrow::datatypes::{DataType, Field};
use arrow::record_batch::RecordBatch;
use async_trait::async_trait;
use std::sync::Arc;

use crate::config::pipeline::VstatComputeSpec;
use crate::engine::stage::{Stage, StageBatch, StageContext};
use crate::transform::json_flattener_vstat::JsonExtractPlan;

pub struct VstatUnnestStage {
    pub plan: JsonExtractPlan,
    /// Extra column names to drop from broadcast in addition to `source_field`.
    pub drop_columns: Vec<String>,
    /// Post-unnest computed columns (col-op-col arithmetic).
    pub compute: Vec<VstatComputeSpec>,
}

#[async_trait]
impl Stage for VstatUnnestStage {
    async fn process(
        &self,
        input: StageBatch,
        _ctx: &StageContext,
    ) -> Result<Vec<StageBatch>> {
        let batch = &input.batch;
        let num_rows = batch.num_rows();
        let schema = batch.schema();

        // Heavyweight columns produced by avro_decode / map_extract that must not
        // be re-broadcast into sub-rows. The source_field is always excluded too.
        const DROP_AFTER_CONSUME: &[&str] = &["data", "tags", "metadata"];

        let mut broadcast_fields: Vec<Arc<Field>> = Vec::new();
        let mut broadcast_arrays: Vec<Arc<dyn arrow::array::Array>> = Vec::new();
        for (col_idx, field) in schema.fields().iter().enumerate() {
            let name = field.name().as_str();
            if name == self.plan.source_field
                || DROP_AFTER_CONSUME.contains(&name)
                || self.drop_columns.iter().any(|d| d.as_str() == name)
            {
                continue;
            }
            broadcast_fields.push(field.clone()); // Arc<Field> refcount
            broadcast_arrays.push(batch.column(col_idx).clone());
        }

        let source_arr = schema
            .index_of(&self.plan.source_field)
            .ok()
            .map(|i| batch.column(i))
            .and_then(|c| c.as_any().downcast_ref::<StringArray>());

        let data_refs: Vec<&str> = match source_arr {
            Some(arr) => (0..num_rows)
                .map(|i| if arr.is_null(i) { "{}" } else { arr.value(i) })
                .collect(),
            None => return Ok(vec![]),
        };

        match self.plan.extract_batch(&data_refs, &broadcast_arrays, &broadcast_fields) {
            Ok(unnested) if unnested.num_rows() > 0 => {
                let batch = if self.compute.is_empty() {
                    unnested
                } else {
                    match apply_compute(unnested, &self.compute) {
                        Ok(b) => b,
                        Err(e) => {
                            tracing::warn!(error = format!("{:#}", e), "VstatUnnestStage compute failed");
                            return Ok(vec![]);
                        }
                    }
                };
                Ok(vec![StageBatch {
                    table_name: input.table_name,
                    batch,
                    epoch: input.epoch,
                }])
            }
            Ok(_) => Ok(vec![]),
            Err(e) => {
                tracing::warn!(error = format!("{:#}", e), "VstatUnnestStage failed");
                Ok(vec![])
            }
        }
    }

    fn name(&self) -> &str {
        "vstat_unnest"
    }
}

fn apply_compute(batch: RecordBatch, specs: &[VstatComputeSpec]) -> Result<RecordBatch> {
    let mut fields: Vec<Arc<Field>> = batch.schema().fields().iter().cloned().collect();
    let mut arrays: Vec<Arc<dyn arrow::array::Array>> = Vec::with_capacity(batch.num_columns() + specs.len());
    arrays.extend(batch.columns().iter().cloned());

    for spec in specs {
        let lhs_idx = batch.schema().index_of(&spec.lhs)
            .map_err(|_| anyhow::anyhow!("vstat compute: column '{}' not found", spec.lhs))?;
        let rhs_idx = batch.schema().index_of(&spec.rhs)
            .map_err(|_| anyhow::anyhow!("vstat compute: column '{}' not found", spec.rhs))?;

        let lhs_col = batch.column(lhs_idx).as_any().downcast_ref::<Int64Array>()
            .ok_or_else(|| anyhow::anyhow!("vstat compute: '{}' is not Int64", spec.lhs))?;
        let rhs_col = batch.column(rhs_idx).as_any().downcast_ref::<Int64Array>()
            .ok_or_else(|| anyhow::anyhow!("vstat compute: '{}' is not Int64", spec.rhs))?;

        let mut builder = Int64Builder::with_capacity(lhs_col.len());
        for i in 0..lhs_col.len() {
            if lhs_col.is_null(i) || rhs_col.is_null(i) {
                builder.append_null();
            } else {
                let l = lhs_col.value(i);
                let r = rhs_col.value(i);
                let result = match spec.op.as_str() {
                    "+" => Some(l + r),
                    "-" => Some(l - r),
                    "*" => Some(l * r),
                    "/" => if r != 0 { Some(l / r) } else { None },
                    _ => None,
                };
                match result {
                    Some(v) => builder.append_value(v),
                    None => builder.append_null(),
                }
            }
        }

        let new_field = Arc::new(Field::new(&spec.output, DataType::Int64, true));
        let new_array: Arc<dyn arrow::array::Array> = Arc::new(builder.finish());

        if let Some(idx) = fields.iter().position(|f| f.name() == spec.output.as_str()) {
            fields[idx] = new_field;
            arrays[idx] = new_array;
        } else {
            fields.push(new_field);
            arrays.push(new_array);
        }
    }

    let schema = arrow::datatypes::Schema::new(fields);
    RecordBatch::try_new(Arc::new(schema), arrays)
        .context("Failed to build RecordBatch after vstat compute")
}
