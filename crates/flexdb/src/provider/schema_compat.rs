//! Schema compatibility utilities
//!
//! Handles schema mismatches between different data sources, particularly
//! dictionary encoding differences (UInt16 vs UInt32).
//!
//! We normalize every dictionary column to `Dictionary(UInt32, _)` — the WIDEST
//! key type. A manifest may declare a column as a low-cardinality dict (UInt16),
//! but the SHD3 writer auto-promotes to UInt32 keys once a shard's cardinality
//! exceeds 65 535. Normalizing down to UInt16 then overflows and fails for those
//! high-cardinality columns, whereas UInt16 → UInt32 always succeeds. UInt32 is a
//! superset, so this is lossless and consistent across every shard/batch.

use arrow::array::{Array, ArrayRef, RecordBatch};
use arrow::compute::cast;
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::error::{DataFusionError, Result as DFResult};
use std::sync::Arc;

/// Cast a batch's dictionary columns so their key types match `target_schema`
/// (which uses UInt32 keys, per `normalize_schema_dictionary_types`).
pub fn normalize_dictionary_encoding(batch: RecordBatch, target_schema: &Schema) -> DFResult<RecordBatch> {
    let batch_schema = batch.schema();

    // Check if any dictionary columns need casting
    let mut needs_cast = false;
    for (i, field) in batch_schema.fields().iter().enumerate() {
        if let DataType::Dictionary(key_type, _) = field.data_type() {
            let target_field = target_schema.field(i);
            if let DataType::Dictionary(target_key_type, _) = target_field.data_type() {
                if key_type.as_ref() != target_key_type.as_ref() {
                    needs_cast = true;
                    break;
                }
            }
        }
    }

    if !needs_cast {
        return Ok(batch);
    }

    // Cast dictionary columns to match target schema
    let mut new_columns: Vec<ArrayRef> = Vec::with_capacity(batch.num_columns());

    for (i, column) in batch.columns().iter().enumerate() {
        let field = batch_schema.field(i);
        let target_field = target_schema.field(i);

        match (field.data_type(), target_field.data_type()) {
            (
                DataType::Dictionary(src_key, src_val),
                DataType::Dictionary(tgt_key, tgt_val)
            ) if src_key != tgt_key && src_val == tgt_val => {
                // Cast dictionary to use target key type
                let target_type = DataType::Dictionary(
                    Box::new(tgt_key.as_ref().clone()),
                    Box::new(tgt_val.as_ref().clone()),
                );
                let casted = cast(column, &target_type)
                    .map_err(|e| DataFusionError::ArrowError(e, None))?;
                new_columns.push(casted);
            }
            _ => {
                new_columns.push(column.clone());
            }
        }
    }

    RecordBatch::try_new(Arc::new(target_schema.clone()), new_columns)
        .map_err(|e| DataFusionError::ArrowError(e, None))
}

/// Create a schema with normalized dictionary types (all UInt32 keys).
/// UInt32 is the widest key, so it holds any cardinality a shard may contain
/// (the SHD3 writer promotes to UInt32 keys above 65 535 distinct values).
pub fn normalize_schema_dictionary_types(schema: &Schema) -> Schema {
    let new_fields: Vec<Field> = schema
        .fields()
        .iter()
        .map(|field| {
            match field.data_type() {
                DataType::Dictionary(key_type, value_type) => {
                    // Normalize all dictionary key types to UInt32
                    if **key_type != DataType::UInt32 {
                        Field::new(
                            field.name(),
                            DataType::Dictionary(
                                Box::new(DataType::UInt32),
                                value_type.clone(),
                            ),
                            field.is_nullable(),
                        )
                        .with_metadata(field.metadata().clone())
                    } else {
                        field.as_ref().clone()
                    }
                }
                _ => field.as_ref().clone(),
            }
        })
        .collect();

    Schema::new(new_fields).with_metadata(schema.metadata().clone())
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{StringArray, UInt16Array, UInt32Array};
    use arrow::datatypes::{DataType, Field, Schema};

    #[test]
    fn test_normalize_schema() {
        let schema = Schema::new(vec![
            Field::new("col1", DataType::Dictionary(Box::new(DataType::UInt16), Box::new(DataType::Utf8)), false),
            Field::new("col2", DataType::Dictionary(Box::new(DataType::UInt32), Box::new(DataType::Utf8)), false),
            Field::new("col3", DataType::Int32, false),
        ]);

        let normalized = normalize_schema_dictionary_types(&schema);

        // col1 should be normalized UInt16 -> UInt32 (widest key)
        assert_eq!(
            normalized.field(0).data_type(),
            &DataType::Dictionary(Box::new(DataType::UInt32), Box::new(DataType::Utf8))
        );

        // col2 should stay UInt32
        assert_eq!(
            normalized.field(1).data_type(),
            &DataType::Dictionary(Box::new(DataType::UInt32), Box::new(DataType::Utf8))
        );

        // col3 should be unchanged
        assert_eq!(normalized.field(2).data_type(), &DataType::Int32);
    }
}
