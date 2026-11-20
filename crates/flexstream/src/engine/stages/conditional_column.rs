//! Conditional column stage — compute new columns based on if/else conditions.
//!
//! Supports simple conditional logic to create boolean or string columns
//! based on the value of another column.
//!
//! Example:
//! ```yaml
//! - type: conditional_column
//!   rules:
//!     - output: available
//!       output_type: bool
//!       condition:
//!         source: operation
//!         equals: "DELETE"
//!         then: false
//!         else: true
//! ```

use anyhow::{Context as _, Result};
use arrow::array::{Array, BooleanBuilder, StringBuilder, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use std::sync::Arc;

use crate::engine::stage::{Stage, StageBatch, StageContext};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ConditionalRule {
    pub output: String,
    pub output_type: String,
    pub condition: Condition,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Condition {
    pub source: String,
    pub equals: String,
    pub then: serde_json::Value,
    #[serde(rename = "else")]
    pub else_value: serde_json::Value,
}

pub struct ConditionalColumnStage {
    pub rules: Vec<ConditionalRule>,
}

#[async_trait]
impl Stage for ConditionalColumnStage {
    async fn process(
        &self,
        input: StageBatch,
        _ctx: &StageContext,
    ) -> Result<Vec<StageBatch>> {
        let batch = &input.batch;
        let schema = batch.schema();
        let num_rows = batch.num_rows();

        let mut new_fields = Vec::new();
        let mut new_arrays: Vec<Arc<dyn Array>> = Vec::new();

        for rule in &self.rules {
            let src_idx = schema.index_of(&rule.condition.source)
                .with_context(|| format!("conditional_column: source column '{}' not found", rule.condition.source))?;

            let src_arr = batch.column(src_idx)
                .as_any()
                .downcast_ref::<StringArray>()
                .with_context(|| format!("conditional_column: source column '{}' must be string type", rule.condition.source))?;

            match rule.output_type.as_str() {
                "bool" => {
                    let then_val = rule.condition.then.as_bool()
                        .with_context(|| "'then' must be boolean for bool output_type")?;
                    let else_val = rule.condition.else_value.as_bool()
                        .with_context(|| "'else' must be boolean for bool output_type")?;

                    let mut builder = BooleanBuilder::with_capacity(num_rows);
                    for i in 0..num_rows {
                        if src_arr.is_null(i) {
                            builder.append_null();
                        } else {
                            builder.append_value(if src_arr.value(i) == rule.condition.equals { then_val } else { else_val });
                        }
                    }
                    new_fields.push(Field::new(&rule.output, DataType::Boolean, true));
                    new_arrays.push(Arc::new(builder.finish()));
                }
                "string" => {
                    let then_val = rule.condition.then.as_str()
                        .with_context(|| "'then' must be string for string output_type")?;
                    let else_val = rule.condition.else_value.as_str()
                        .with_context(|| "'else' must be string for string output_type")?;

                    let mut builder = StringBuilder::with_capacity(num_rows, num_rows * 16);
                    for i in 0..num_rows {
                        if src_arr.is_null(i) {
                            builder.append_null();
                        } else {
                            builder.append_value(if src_arr.value(i) == rule.condition.equals { then_val } else { else_val });
                        }
                    }
                    new_fields.push(Field::new(&rule.output, DataType::Utf8, true));
                    new_arrays.push(Arc::new(builder.finish()));
                }
                other => {
                    return Err(anyhow::anyhow!(
                        "conditional_column: unsupported output_type '{}', must be 'bool' or 'string'", other
                    ));
                }
            }
        }

        let mut fields: Vec<Field> = schema.fields().iter().map(|f| f.as_ref().clone()).collect();
        let mut arrays: Vec<Arc<dyn Array>> = batch.columns().to_vec();
        fields.extend(new_fields);
        arrays.extend(new_arrays);

        let output = RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays)?;
        Ok(vec![StageBatch { table_name: input.table_name, batch: output, epoch: input.epoch }])
    }

    fn name(&self) -> &str { "conditional_column" }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{BooleanArray, StringArray};
    use arrow::datatypes::{DataType, Field, Schema};
    use std::sync::Arc;
    use crate::engine::stage::{StageBatch, StageContext};

    fn test_ctx() -> StageContext {
        StageContext {
            metrics: Arc::new(crate::metrics::prometheus::FlexStreamMetrics::new("test")),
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

    fn make_batch(ops: Vec<Option<&str>>) -> StageBatch {
        let schema = Arc::new(Schema::new(vec![
            Field::new("operation", DataType::Utf8, true),
        ]));
        let arr = StringArray::from(ops);
        let batch = RecordBatch::try_new(schema, vec![Arc::new(arr)]).unwrap();
        StageBatch::new(batch, 0)
    }

    fn rule(output: &str, ty: &str, source: &str, equals: &str, then: serde_json::Value, else_val: serde_json::Value) -> ConditionalRule {
        ConditionalRule {
            output: output.into(),
            output_type: ty.into(),
            condition: Condition {
                source: source.into(),
                equals: equals.into(),
                then,
                else_value: else_val,
            },
        }
    }

    #[tokio::test]
    async fn bool_delete_false_else_true() {
        // inventory feed: operation == "DELETE" → available = false, else true
        let stage = ConditionalColumnStage {
            rules: vec![rule("available", "bool", "operation", "DELETE",
                serde_json::Value::Bool(false),
                serde_json::Value::Bool(true))],
        };
        let input = make_batch(vec![Some("DELETE"), Some("UPDATE"), Some("DELETE"), Some("INSERT")]);
        let outputs = stage.process(input, &test_ctx()).await.unwrap();

        assert_eq!(outputs.len(), 1);
        let batch = &outputs[0].batch;
        let col = batch.column_by_name("available").unwrap()
            .as_any().downcast_ref::<BooleanArray>().unwrap();

        assert_eq!(col.value(0), false, "DELETE → false");
        assert_eq!(col.value(1), true,  "UPDATE → true");
        assert_eq!(col.value(2), false, "DELETE → false");
        assert_eq!(col.value(3), true,  "INSERT → true");
    }

    #[tokio::test]
    async fn null_source_produces_null_output() {
        let stage = ConditionalColumnStage {
            rules: vec![rule("available", "bool", "operation", "DELETE",
                serde_json::Value::Bool(false),
                serde_json::Value::Bool(true))],
        };
        let input = make_batch(vec![Some("DELETE"), None, Some("UPDATE")]);
        let outputs = stage.process(input, &test_ctx()).await.unwrap();
        let batch = &outputs[0].batch;
        let col = batch.column_by_name("available").unwrap()
            .as_any().downcast_ref::<BooleanArray>().unwrap();

        assert_eq!(col.value(0), false);
        assert!(col.is_null(1), "null source → null output");
        assert_eq!(col.value(2), true);
    }

    #[tokio::test]
    async fn string_output_type() {
        let stage = ConditionalColumnStage {
            rules: vec![rule("op_label", "string", "operation", "DELETE",
                serde_json::Value::String("removed".into()),
                serde_json::Value::String("active".into()))],
        };
        let input = make_batch(vec![Some("DELETE"), Some("UPDATE")]);
        let outputs = stage.process(input, &test_ctx()).await.unwrap();
        let batch = &outputs[0].batch;
        let col = batch.column_by_name("op_label").unwrap()
            .as_any().downcast_ref::<StringArray>().unwrap();

        assert_eq!(col.value(0), "removed");
        assert_eq!(col.value(1), "active");
    }

    #[tokio::test]
    async fn original_columns_preserved() {
        let stage = ConditionalColumnStage {
            rules: vec![rule("available", "bool", "operation", "DELETE",
                serde_json::Value::Bool(false),
                serde_json::Value::Bool(true))],
        };
        let input = make_batch(vec![Some("DELETE")]);
        let outputs = stage.process(input, &test_ctx()).await.unwrap();
        let batch = &outputs[0].batch;

        // Both the original column and the new one should be present
        assert!(batch.schema().field_with_name("operation").is_ok());
        assert!(batch.schema().field_with_name("available").is_ok());
        assert_eq!(batch.num_columns(), 2);
    }
}
