//! Array Filter stage — filters array elements based on field conditions.
//!
//! Takes JSON string columns containing arrays of records and filters elements
//! based on user-defined conditions. Returns filtered arrays as JSON strings.
//!
//! Use case: Filter fl_slot_info/rl_slot_info arrays based on mod_code_pt values
//! or SINR thresholds.

use anyhow::{Context, Result};
use arrow::array::{Array, StringArray, StringBuilder};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use async_trait::async_trait;
use serde_json::Value as JsonValue;
use std::sync::Arc;
use tracing::warn;

use crate::engine::stage::{Stage, StageBatch, StageContext};

/// Filter operator for array element conditions.
#[derive(Debug, Clone, PartialEq)]
pub enum FilterOp {
    /// Field value must be in list
    In,
    /// Field value must not be in list
    NotIn,
    /// Field value >= threshold
    Gte,
    /// Field value <= threshold
    Lte,
    /// Field value > threshold
    Gt,
    /// Field value < threshold
    Lt,
    /// Field value == value
    Eq,
    /// Field value != value
    Ne,
}

impl FilterOp {
    pub fn from_str(s: &str) -> Option<Self> {
        match s.to_lowercase().as_str() {
            "in" => Some(FilterOp::In),
            "not_in" | "notin" => Some(FilterOp::NotIn),
            "gte" | ">=" => Some(FilterOp::Gte),
            "lte" | "<=" => Some(FilterOp::Lte),
            "gt" | ">" => Some(FilterOp::Gt),
            "lt" | "<" => Some(FilterOp::Lt),
            "eq" | "==" | "=" => Some(FilterOp::Eq),
            "ne" | "!=" => Some(FilterOp::Ne),
            _ => None,
        }
    }
}

/// Single filter condition for array elements.
#[derive(Debug, Clone)]
pub struct FilterCondition {
    /// Field name within array element record
    pub field: String,
    /// Filter operation
    pub op: FilterOp,
    /// Single value (for comparison ops: gte, lte, gt, lt, eq, ne)
    pub value: Option<JsonValue>,
    /// Multiple values (for in/not_in ops)
    pub values: Option<Vec<JsonValue>>,
    /// Column name to match against (for dynamic filtering: element.field == row.column)
    pub column: Option<String>,
}

impl FilterCondition {
    /// Check if a JSON object matches this condition.
    /// If `row_value` is provided, it's used instead of `self.value` for comparisons.
    fn matches(&self, obj: &JsonValue, row_value: Option<&JsonValue>) -> bool {
        let field_value = match obj.get(&self.field) {
            Some(v) => v,
            None => return false,  // field not present → doesn't match
        };

        // Use row_value if provided (column-based filtering), otherwise use self.value
        let compare_value = row_value.or(self.value.as_ref());

        match &self.op {
            FilterOp::In => {
                if let Some(ref vals) = self.values {
                    vals.contains(field_value)
                } else {
                    false
                }
            }
            FilterOp::NotIn => {
                if let Some(ref vals) = self.values {
                    !vals.contains(field_value)
                } else {
                    true
                }
            }
            FilterOp::Gte => {
                if let Some(val) = compare_value {
                    compare_json(field_value, val) >= 0
                } else {
                    false
                }
            }
            FilterOp::Lte => {
                if let Some(val) = compare_value {
                    compare_json(field_value, val) <= 0
                } else {
                    false
                }
            }
            FilterOp::Gt => {
                if let Some(val) = compare_value {
                    compare_json(field_value, val) > 0
                } else {
                    false
                }
            }
            FilterOp::Lt => {
                if let Some(val) = compare_value {
                    compare_json(field_value, val) < 0
                } else {
                    false
                }
            }
            FilterOp::Eq => {
                if let Some(val) = compare_value {
                    field_value == val
                } else {
                    false
                }
            }
            FilterOp::Ne => {
                if let Some(val) = compare_value {
                    field_value != val
                } else {
                    true
                }
            }
        }
    }
}

/// Compare two JSON values numerically (for numeric comparisons).
/// Returns -1 if a < b, 0 if equal, 1 if a > b.
fn compare_json(a: &JsonValue, b: &JsonValue) -> i8 {
    match (a, b) {
        (JsonValue::Number(a_num), JsonValue::Number(b_num)) => {
            let a_f64 = a_num.as_f64().unwrap_or(0.0);
            let b_f64 = b_num.as_f64().unwrap_or(0.0);
            if a_f64 < b_f64 {
                -1
            } else if a_f64 > b_f64 {
                1
            } else {
                0
            }
        }
        (JsonValue::String(a_str), JsonValue::String(b_str)) => {
            if a_str < b_str {
                -1
            } else if a_str > b_str {
                1
            } else {
                0
            }
        }
        _ => 0,  // can't compare
    }
}

/// Configuration for filtering one array field.
#[derive(Debug, Clone)]
pub struct ArrayFilterSpec {
    /// Source column name (must be a String/Utf8 column containing JSON array)
    pub source_field: String,
    /// Output column name for filtered array
    pub output_field: String,
    /// Filter conditions (all must match — AND semantics)
    pub conditions: Vec<FilterCondition>,
}

impl ArrayFilterSpec {
    /// Filter array elements matching all conditions.
    /// `row_values` maps column names to their JsonValue for this row (for column-based filtering).
    fn filter_array(&self, json_str: &str, row_values: &std::collections::HashMap<String, JsonValue>) -> Result<String> {
        let parsed: JsonValue = serde_json::from_str(json_str)
            .with_context(|| format!("Failed to parse JSON array from {}", self.source_field))?;

        let arr = match parsed.as_array() {
            Some(a) => a,
            None => return Ok("[]".to_string()),  // not an array → return empty array
        };

        let filtered: Vec<&JsonValue> = arr
            .iter()
            .filter(|elem| {
                // Element must be an object for field-based filtering
                if !elem.is_object() {
                    return false;
                }
                // All conditions must match (AND semantics)
                self.conditions.iter().all(|cond| {
                    // If condition has a column reference, use row value; otherwise use static value
                    let row_value = cond.column.as_ref().and_then(|col| row_values.get(col));
                    cond.matches(elem, row_value)
                })
            })
            .collect();

        serde_json::to_string(&filtered)
            .context("Failed to serialize filtered array to JSON")
    }
}

/// Extract a JsonValue from an Arrow array at the given row index.
/// Handles common Arrow types: Int32, Int64, Float64, String, Boolean.
fn extract_json_value(array: &dyn Array, row: usize) -> Option<JsonValue> {
    use arrow::array::*;
    use arrow::datatypes::DataType;

    if array.is_null(row) {
        return Some(JsonValue::Null);
    }

    match array.data_type() {
        DataType::Int32 => {
            let arr = array.as_any().downcast_ref::<Int32Array>()?;
            Some(JsonValue::Number(serde_json::Number::from(arr.value(row))))
        }
        DataType::Int64 => {
            let arr = array.as_any().downcast_ref::<Int64Array>()?;
            Some(JsonValue::Number(serde_json::Number::from(arr.value(row))))
        }
        DataType::Float64 => {
            let arr = array.as_any().downcast_ref::<Float64Array>()?;
            serde_json::Number::from_f64(arr.value(row))
                .map(JsonValue::Number)
        }
        DataType::Utf8 => {
            let arr = array.as_any().downcast_ref::<StringArray>()?;
            Some(JsonValue::String(arr.value(row).to_string()))
        }
        DataType::Boolean => {
            let arr = array.as_any().downcast_ref::<BooleanArray>()?;
            Some(JsonValue::Bool(arr.value(row)))
        }
        DataType::Dictionary(_, _) => {
            // Handle Dictionary (enum32) as string
            if let Some(dict) = array.as_any().downcast_ref::<arrow::array::DictionaryArray<arrow::datatypes::UInt32Type>>() {
                if let Some(str_arr) = dict.values().as_any().downcast_ref::<StringArray>() {
                    let key = dict.keys().value(row) as usize;
                    if key < str_arr.len() {
                        return Some(JsonValue::String(str_arr.value(key).to_string()));
                    }
                }
            }
            None
        }
        _ => None,
    }
}

/// Array Filter stage.
pub struct ArrayFilterStage {
    /// List of filter specifications (one per source array)
    pub filters: Vec<ArrayFilterSpec>,
}

#[async_trait]
impl Stage for ArrayFilterStage {
    async fn process(
        &self,
        input: StageBatch,
        _ctx: &StageContext,
    ) -> Result<Vec<StageBatch>> {
        let batch = &input.batch;
        let schema = batch.schema();
        let num_rows = batch.num_rows();

        let mut new_fields: Vec<Field> = schema.fields().iter().map(|f| f.as_ref().clone()).collect();
        let mut new_arrays: Vec<Arc<dyn Array>> = Vec::with_capacity(schema.fields().len() + self.filters.len());

        // Copy existing columns
        for i in 0..batch.num_columns() {
            new_arrays.push(batch.column(i).clone());
        }

        // Process each filter
        for filter_spec in &self.filters {
            let src_idx = match schema.index_of(&filter_spec.source_field) {
                Ok(idx) => idx,
                Err(_) => {
                    warn!(
                        source = %filter_spec.source_field,
                        "array_filter: source field not found, skipping filter"
                    );
                    continue;
                }
            };

            let src_col = batch.column(src_idx);
            let str_array = match src_col.as_any().downcast_ref::<StringArray>() {
                Some(arr) => arr,
                None => {
                    warn!(
                        source = %filter_spec.source_field,
                        "array_filter: source field is not StringArray, skipping"
                    );
                    continue;
                }
            };

            // Collect column references needed for dynamic filtering
            let mut column_indices: Vec<(String, usize, Arc<dyn Array>)> = Vec::new();
            for cond in &filter_spec.conditions {
                if let Some(ref col_name) = cond.column {
                    if let Ok(idx) = schema.index_of(col_name) {
                        column_indices.push((col_name.clone(), idx, batch.column(idx).clone()));
                    } else {
                        warn!(
                            column = %col_name,
                            "array_filter: column reference not found in schema"
                        );
                    }
                }
            }

            let mut builder = StringBuilder::with_capacity(num_rows, str_array.value_data().len());

            for i in 0..num_rows {
                if str_array.is_null(i) {
                    builder.append_null();
                    continue;
                }

                // Build row_values map from referenced columns
                let mut row_values = std::collections::HashMap::new();
                for (col_name, _idx, col_array) in &column_indices {
                    let json_val = extract_json_value(col_array.as_ref(), i);
                    if let Some(val) = json_val {
                        row_values.insert(col_name.clone(), val);
                    }
                }

                let json_str = str_array.value(i);
                match filter_spec.filter_array(json_str, &row_values) {
                    Ok(filtered_json) => builder.append_value(&filtered_json),
                    Err(e) => {
                        warn!(
                            row = i,
                            error = %e,
                            "array_filter: failed to filter array, passing through original"
                        );
                        builder.append_value(json_str);
                    }
                }
            }

            // Replace the column when the output name already exists in the
            // batch (matches derive/value_map behavior). Otherwise downstream
            // `schema.index_of(name)` returns the FIRST occurrence — the
            // pre-existing unfiltered column — and the filter is silently a
            // no-op for any spec where source_field == output_field.
            let new_field = Field::new(&filter_spec.output_field, DataType::Utf8, true);
            let new_array: Arc<dyn Array> = Arc::new(builder.finish());
            if let Some(existing_idx) = new_fields.iter().position(|f| f.name() == filter_spec.output_field.as_str()) {
                new_fields[existing_idx] = new_field;
                new_arrays[existing_idx] = new_array;
            } else {
                new_fields.push(new_field);
                new_arrays.push(new_array);
            }
        }

        let output_schema = Arc::new(Schema::new(new_fields));
        let output_batch = RecordBatch::try_new(output_schema, new_arrays)
            .context("Failed to create output batch in array_filter")?;

        Ok(vec![StageBatch {
            table_name: input.table_name,
            batch: output_batch,
            epoch: input.epoch,
        }])
    }

    fn name(&self) -> &str {
        "array_filter"
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::StringArray;
    use arrow::datatypes::{DataType, Field, Schema};
    use arrow::record_batch::RecordBatch;
    use std::sync::Arc;

    fn test_ctx() -> StageContext {
        StageContext::test_default()
    }

    #[tokio::test]
    async fn test_filter_by_numeric_field() {
        let stage = ArrayFilterStage {
            filters: vec![ArrayFilterSpec {
                source_field: "slots".into(),
                output_field: "filtered_slots".into(),
                conditions: vec![FilterCondition {
                    column: None,
                    field: "sinr".into(),
                    op: FilterOp::Gte,
                    value: Some(JsonValue::Number(serde_json::Number::from_f64(5.0).unwrap())),
                    values: None,
                }],
            }],
        };

        // Input: array with 3 elements, only 2 have sinr >= 5.0
        let json_data = r#"[{"slot_id":1,"sinr":8.5},{"slot_id":2,"sinr":2.3},{"slot_id":3,"sinr":6.1}]"#;
        let schema = Arc::new(Schema::new(vec![Field::new("slots", DataType::Utf8, true)]));
        let str_array = StringArray::from(vec![json_data]);
        let batch = RecordBatch::try_new(schema, vec![Arc::new(str_array)]).unwrap();

        let input = StageBatch::new(batch, 1000);
        let outputs = stage.process(input, &test_ctx()).await.unwrap();

        let out_batch = &outputs[0].batch;
        let filtered = out_batch
            .column_by_name("filtered_slots")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();

        let result_json = filtered.value(0);
        let result: Vec<JsonValue> = serde_json::from_str(result_json).unwrap();

        // Should have 2 elements
        assert_eq!(result.len(), 2);
        assert_eq!(result[0]["slot_id"], 1);
        assert_eq!(result[1]["slot_id"], 3);
    }

    #[tokio::test]
    async fn test_output_field_same_as_source_replaces_in_place() {
        // Regression: when source_field == output_field, the filter must
        // REPLACE the input column rather than appending a duplicate.
        // Otherwise downstream `schema.index_of(name)` returns the original
        // (unfiltered) column and the filter is silently a no-op.
        let stage = ArrayFilterStage {
            filters: vec![ArrayFilterSpec {
                source_field: "slots".into(),
                output_field: "slots".into(),   // SAME NAME as source
                conditions: vec![FilterCondition {
                    field: "sinr".into(),
                    op: FilterOp::Gte,
                    value: Some(JsonValue::Number(serde_json::Number::from_f64(5.0).unwrap())),
                    values: None,
                    column: None,
                }],
            }],
        };

        let json_data = r#"[{"slot_id":1,"sinr":8.5},{"slot_id":2,"sinr":2.3},{"slot_id":3,"sinr":6.1}]"#;
        let schema = Arc::new(Schema::new(vec![Field::new("slots", DataType::Utf8, true)]));
        let batch = RecordBatch::try_new(schema, vec![Arc::new(StringArray::from(vec![json_data]))]).unwrap();

        let outputs = stage.process(StageBatch::new(batch, 1000), &test_ctx()).await.unwrap();
        let out = &outputs[0].batch;

        // Column count must be unchanged (replaced, not appended).
        assert_eq!(out.num_columns(), 1, "expected 1 column, found {} — duplicate appended", out.num_columns());
        // Only one column named "slots".
        let out_schema = out.schema();
        let slots_cols: Vec<_> = out_schema.fields().iter().filter(|f| f.name() == "slots").collect();
        assert_eq!(slots_cols.len(), 1);
        // Content is the FILTERED array, not the original.
        let filtered_str = out.column(0).as_any().downcast_ref::<StringArray>().unwrap().value(0);
        let result: Vec<JsonValue> = serde_json::from_str(filtered_str).unwrap();
        assert_eq!(result.len(), 2, "expected 2 filtered elements, got {} — filter was a no-op", result.len());
        assert_eq!(result[0]["slot_id"], 1);
        assert_eq!(result[1]["slot_id"], 3);
    }

    #[tokio::test]
    async fn test_filter_by_in_list() {
        let stage = ArrayFilterStage {
            filters: vec![ArrayFilterSpec {
                source_field: "items".into(),
                output_field: "filtered_items".into(),
                conditions: vec![FilterCondition {
                    column: None,
                    field: "type".into(),
                    op: FilterOp::In,
                    value: None,
                    values: Some(vec![
                        JsonValue::String("A".into()),
                        JsonValue::String("B".into()),
                    ]),
                }],
            }],
        };

        let json_data = r#"[{"type":"A"},{"type":"C"},{"type":"B"},{"type":"D"}]"#;
        let schema = Arc::new(Schema::new(vec![Field::new("items", DataType::Utf8, true)]));
        let str_array = StringArray::from(vec![json_data]);
        let batch = RecordBatch::try_new(schema, vec![Arc::new(str_array)]).unwrap();

        let input = StageBatch::new(batch, 1000);
        let outputs = stage.process(input, &test_ctx()).await.unwrap();

        let out_batch = &outputs[0].batch;
        let filtered = out_batch
            .column_by_name("filtered_items")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();

        let result_json = filtered.value(0);
        let result: Vec<JsonValue> = serde_json::from_str(result_json).unwrap();

        // Should have 2 elements (A and B)
        assert_eq!(result.len(), 2);
    }

    #[tokio::test]
    async fn test_multiple_conditions_and() {
        let stage = ArrayFilterStage {
            filters: vec![ArrayFilterSpec {
                source_field: "data".into(),
                output_field: "filtered_data".into(),
                conditions: vec![
                    FilterCondition {
                        column: None,
                        field: "value".into(),
                        op: FilterOp::Gte,
                        value: Some(JsonValue::Number(serde_json::Number::from(10))),
                        values: None,
                    },
                    FilterCondition {
                        column: None,
                        field: "value".into(),
                        op: FilterOp::Lte,
                        value: Some(JsonValue::Number(serde_json::Number::from(20))),
                        values: None,
                    },
                ],
            }],
        };

        let json_data = r#"[{"value":5},{"value":15},{"value":25},{"value":12}]"#;
        let schema = Arc::new(Schema::new(vec![Field::new("data", DataType::Utf8, true)]));
        let str_array = StringArray::from(vec![json_data]);
        let batch = RecordBatch::try_new(schema, vec![Arc::new(str_array)]).unwrap();

        let input = StageBatch::new(batch, 1000);
        let outputs = stage.process(input, &test_ctx()).await.unwrap();

        let out_batch = &outputs[0].batch;
        let filtered = out_batch
            .column_by_name("filtered_data")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();

        let result_json = filtered.value(0);
        let result: Vec<JsonValue> = serde_json::from_str(result_json).unwrap();

        // Should have 2 elements (15 and 12, both in range [10,20])
        assert_eq!(result.len(), 2);
    }
}
