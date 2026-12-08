use anyhow::Result;
use arrow::array::*;
use arrow::datatypes::{DataType, Field};
use arrow::record_batch::RecordBatch;
use async_trait::async_trait;
use dashmap::DashMap;
use std::sync::Arc;
use tracing::{debug, trace};

use crate::engine::stage::{Stage, StageBatch, StageContext};
use crate::engine::stages::slot_window_state_update::SlotState;
use crate::engine::stages::direct_state_update::{StateRecord, StateValue};

/// State enrich stage — enrich records with in-memory state.
///
/// Reads from shared DashMap state (populated by state_update stages) and adds
/// state fields to each record based on key lookup. Builds output arrays in batch mode.
pub struct StateEnrichStage {
    pub target_table: Option<String>,
    pub key_columns: Vec<String>,
    pub state_fields: Vec<StateField>,
    pub state_slot: Arc<DashMap<String, SlotState>>,
    pub state_direct: Arc<DashMap<String, StateRecord>>,
}

#[derive(Clone)]
pub struct StateField {
    pub name: String,
    pub data_type: DataType,
    pub nullable: bool,
}

#[async_trait]
impl Stage for StateEnrichStage {
    async fn process(&self, input: StageBatch, _ctx: &StageContext) -> Result<Vec<StageBatch>> {
        // Per-call diagnostics are debug-level: at warn they ran on every batch
        // and flooded the pod log (rotated within ~1-2 min on mach3 jobs).
        debug!(
            "StateEnrich called table_name={:?} target_table={:?} rows={} slot_state_size={} direct_state_size={}",
            input.table_name,
            self.target_table,
            input.batch.num_rows(),
            self.state_slot.len(),
            self.state_direct.len()
        );

        // Target table filter
        if let Some(ref target) = self.target_table {
            if input.table_name.as_deref() != Some(target) {
                return Ok(vec![input]);
            }
        }

        // Diagnostic: dump field coverage of state map every N calls
        use std::sync::atomic::{AtomicUsize, Ordering};
        static CALL_COUNT: AtomicUsize = AtomicUsize::new(0);
        let n = CALL_COUNT.fetch_add(1, Ordering::Relaxed);
        // Scans the whole state map, so only when debug logging is on.
        if n % 500 == 0 && tracing::enabled!(tracing::Level::DEBUG) {
            let mut field_coverage: std::collections::HashMap<String, usize> = std::collections::HashMap::new();
            let mut sample_keys_by_fields: std::collections::HashMap<String, Vec<String>> = std::collections::HashMap::new();
            for entry in self.state_slot.iter() {
                let key = entry.key().clone();
                let mut fields: Vec<&str> = entry.value().values.keys().map(|s| s.as_str()).collect();
                fields.sort();
                let fields_str = fields.join(",");
                *field_coverage.entry(fields_str.clone()).or_insert(0) += 1;
                let samples = sample_keys_by_fields.entry(fields_str).or_insert_with(Vec::new);
                if samples.len() < 3 { samples.push(key); }
            }
            debug!(
                "State map field-coverage (target={:?}): {:?}",
                self.target_table, field_coverage
            );
            for (f, keys) in sample_keys_by_fields.iter() {
                debug!("  fields=[{}] samples={:?}", f, keys);
            }
        }

        let batch = enrich_with_state(
            &input.batch,
            &self.key_columns,
            &self.state_fields,
            &self.state_slot,
            &self.state_direct,
        )?;

        Ok(vec![StageBatch {
            table_name: input.table_name,
            batch,
            epoch: input.epoch,
        }])
    }

    fn name(&self) -> &str { "state_enrich" }
}

fn enrich_with_state(
    batch: &RecordBatch,
    key_columns: &[String],
    state_fields: &[StateField],
    state_slot: &DashMap<String, SlotState>,
    state_direct: &DashMap<String, StateRecord>,
) -> Result<RecordBatch> {
    let num_rows = batch.num_rows();

    // Full schema dump (~5 KB per batch): trace only.
    trace!(
        "StateEnrich input schema fields={} schema={:?}",
        batch.schema().fields().len(),
        batch.schema().fields().iter().enumerate()
            .map(|(i, f)| (i, f.name(), f.data_type()))
            .collect::<Vec<_>>()
    );

    // ✅ Pre-resolve key column indices ONCE
    let mut key_indices = Vec::with_capacity(key_columns.len());
    for col in key_columns {
        key_indices.push(batch.schema().index_of(col)?);
    }

    // Build keys for each row
    let mut keys = Vec::with_capacity(num_rows);
    for row_idx in 0..num_rows {
        let mut key_parts = Vec::with_capacity(key_columns.len());
        for &col_idx in &key_indices {
            let col = batch.column(col_idx);
            let val = extract_string_value(col, row_idx);
            key_parts.push(val);
        }
        keys.push(key_parts.join(":"));
    }

    // Debug: log sample keys and state size
    if num_rows > 0 {
        debug!(
            "State enrich batch rows={} sample_key={:?} slot_state_size={} direct_state_size={}",
            num_rows,
            keys.first(),
            state_slot.len(),
            state_direct.len()
        );
    }

    // Start with existing columns
    let mut fields: Vec<Arc<Field>> = batch.schema().fields().iter().cloned().collect();
    let mut arrays: Vec<Arc<dyn Array>> = batch.columns().to_vec();

    // ✅ Build output arrays in BATCH mode for each state field
    for state_field in state_fields {
        let output_arr: Arc<dyn Array> = match &state_field.data_type {
            DataType::Int64 => {
                let mut builder = Int64Builder::with_capacity(num_rows);
                for key in &keys {
                    // Try direct state first
                    if let Some(state) = state_direct.get(key) {
                        if let Some(StateValue::Int64(val)) = state.fields.get(&state_field.name) {
                            builder.append_value(*val);
                            continue;
                        }
                    }
                    // Not found or wrong type
                    builder.append_null();
                }
                Arc::new(builder.finish())
            }
            DataType::Float64 => {
                let mut builder = Float64Builder::with_capacity(num_rows);
                let mut found_count = 0;
                let mut not_found_count = 0;
                let mut key_in_state_but_missing_field = 0;
                let mut key_not_in_state = 0;
                let mut sample_not_found_key: Option<String> = None;
                let mut sample_key_in_state_no_field: Option<String> = None;

                for key in &keys {
                    let mut found = false;

                    // Try slot state first
                    if let Some(state) = state_slot.get(key) {
                        if let Some(&val) = state.values.get(&state_field.name) {
                            builder.append_value(val);
                            found = true;
                            found_count += 1;
                        } else if !found {
                            key_in_state_but_missing_field += 1;
                            if sample_key_in_state_no_field.is_none() {
                                sample_key_in_state_no_field = Some(format!("{} (state has fields: {:?})", key, state.values.keys().collect::<Vec<_>>()));
                            }
                        }
                    } else if !found {
                        key_not_in_state += 1;
                    }

                    // Try direct state if not found in slot
                    if !found {
                        if let Some(state) = state_direct.get(key) {
                            if let Some(StateValue::Float64(val)) = state.fields.get(&state_field.name) {
                                builder.append_value(*val);
                                found = true;
                                found_count += 1;
                            }
                        }
                    }

                    if !found {
                        builder.append_null();
                        not_found_count += 1;
                        if sample_not_found_key.is_none() {
                            sample_not_found_key = Some(key.clone());
                        }
                    }
                }

                // Debug: log lookup results for Float64 fields
                if found_count > 0 || not_found_count > 5 {
                    // Sample a found value to verify it's non-zero
                    let sample_value = builder.values_slice().iter().find(|&&v| v != 0.0).copied();
                    debug!(
                        "State enrich Float64 field={} found={} not_found={} key_in_state_no_field={} key_not_in_state={} sample_value={:?} sample_not_found={:?} sample_no_field={:?}",
                        state_field.name, found_count, not_found_count, key_in_state_but_missing_field, key_not_in_state, sample_value, sample_not_found_key, sample_key_in_state_no_field
                    );
                }

                Arc::new(builder.finish())
            }
            DataType::Utf8 => {
                let mut builder = StringBuilder::with_capacity(num_rows, num_rows * 16);
                let mut found_count = 0;
                let mut not_found_count = 0;
                let mut sample_value: Option<String> = None;
                let mut sample_not_found_key: Option<String> = None;

                for key in &keys {
                    // Try direct state
                    if let Some(state) = state_direct.get(key) {
                        if let Some(StateValue::String(val)) = state.fields.get(&state_field.name) {
                            if sample_value.is_none() {
                                sample_value = Some(val.clone());
                            }
                            builder.append_value(val);
                            found_count += 1;
                            continue;
                        }
                    }
                    // Not found
                    if sample_not_found_key.is_none() {
                        sample_not_found_key = Some(key.clone());
                    }
                    builder.append_null();
                    not_found_count += 1;
                }

                // Debug: log lookup results for String fields
                if found_count > 0 || not_found_count > 5 {
                    debug!(
                        "State enrich String field={} found={} not_found={} sample_value={:?} sample_not_found={:?}",
                        state_field.name, found_count, not_found_count, sample_value, sample_not_found_key
                    );
                }

                Arc::new(builder.finish())
            }
            _ => return Err(anyhow::anyhow!("Unsupported state field type: {:?}", state_field.data_type)),
        };

        // Check if this field already exists in the schema
        if let Some(existing_idx) = fields.iter().position(|f| f.name() == &state_field.name) {
            // Replace existing field and array
            debug!(
                "StateEnrich replacing existing field={} at index={} (was at index {}, now replacing)",
                state_field.name, existing_idx, existing_idx
            );
            fields[existing_idx] = Arc::new(Field::new(
                &state_field.name,
                state_field.data_type.clone(),
                state_field.nullable,
            ));
            arrays[existing_idx] = output_arr;
        } else {
            // Append new field and array
            fields.push(Arc::new(Field::new(
                &state_field.name,
                state_field.data_type.clone(),
                state_field.nullable,
            )));
            arrays.push(output_arr);
        }
    }

    // ✅ Single RecordBatch construction
    let schema = arrow::datatypes::Schema::new(fields);
    Ok(RecordBatch::try_new(Arc::new(schema), arrays)?)
}

/// Extract string value from any Arrow array type at given row index.
fn extract_string_value(col: &Arc<dyn arrow::array::Array>, row_idx: usize) -> String {
    use arrow::datatypes::DataType;

    if col.is_null(row_idx) {
        return "null".to_string();
    }

    match col.data_type() {
        DataType::Utf8 => {
            col.as_any().downcast_ref::<StringArray>().unwrap().value(row_idx).to_string()
        }
        DataType::Int64 => {
            col.as_any().downcast_ref::<Int64Array>().unwrap().value(row_idx).to_string()
        }
        DataType::Int32 => {
            col.as_any().downcast_ref::<Int32Array>().unwrap().value(row_idx).to_string()
        }
        DataType::Float64 => {
            col.as_any().downcast_ref::<Float64Array>().unwrap().value(row_idx).to_string()
        }
        _ => format!("<unsupported:{:?}>", col.data_type()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::datatypes::Schema;
    use std::collections::HashMap;

    #[tokio::test]
    async fn test_state_enrich() {
        let state_slot = Arc::new(DashMap::new());
        let state_direct = Arc::new(DashMap::new());

        // Populate state
        let mut slot_values = HashMap::new();
        slot_values.insert("fl_sinr".to_string(), 15.5);
        state_slot.insert("aa:bb:cc:bsid1".to_string(), SlotState {
            values: slot_values,
            last_seen_secs: 0,
        });

        let stage = StateEnrichStage {
            target_table: None,
            key_columns: vec!["macaddr".to_string(), "bsid".to_string()],
            state_fields: vec![
                StateField {
                    name: "fl_sinr".to_string(),
                    data_type: DataType::Float64,
                    nullable: true,
                },
            ],
            state_slot: state_slot.clone(),
            state_direct: state_direct.clone(),
        };

        // Create test batch
        let schema = Arc::new(Schema::new(vec![
            Field::new("macaddr", DataType::Utf8, false),
            Field::new("bsid", DataType::Utf8, false),
        ]));

        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(StringArray::from(vec!["aa:bb:cc"])),
                Arc::new(StringArray::from(vec!["bsid1"])),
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

        let enriched = &result[0].batch;
        assert_eq!(enriched.num_columns(), 3);  // macaddr, bsid, fl_sinr

        let fl_sinr = enriched.column(2).as_any().downcast_ref::<Float64Array>().unwrap();
        assert_eq!(fl_sinr.value(0), 15.5);
    }
}
