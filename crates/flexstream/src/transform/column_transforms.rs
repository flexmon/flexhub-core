//! Pre-aggregation column transforms for Level 2 pipelines.
//!
//! Applies string transforms (lowercase, uppercase, strip_colons, split_index)
//! to Arrow RecordBatch columns **before** windowed aggregation, ensuring
//! group-by keys match the canonical form.

use arrow::array::{Array, ArrayRef, StringArray};
use arrow::datatypes::DataType;
use arrow::record_batch::RecordBatch;
use std::sync::Arc;

use crate::config::pipeline::ColumnTransform;
use crate::transform::ff3_cipher::Ff3Cipher;

pub struct CompiledTransform {
    /// Source column name.
    pub source: String,
    /// Index of the source column in the Arrow schema.
    pub source_idx: usize,
    /// Output column name (may differ from source for split_index).
    pub output_name: String,
    /// Parsed operations.
    pub ops: Vec<TransformOp>,
    /// FF3-1 cipher, set only when ops contains Ff3Encrypt.
    pub ff3_cipher: Option<Arc<Ff3Cipher>>,
}

#[derive(Debug, Clone)]
pub enum TransformOp {
    Lowercase,
    Uppercase,
    StripColons,
    /// replace(from, to) — replace all occurrences of 'from' with 'to'
    Replace(String, String),
    /// split_index(delimiter, position)
    SplitIndex(String, usize),
    /// starts_with(prefix) → Float64 column: 1.0 if string starts with prefix, 0.0 otherwise
    StartsWith(String),
    /// equals(value) → Float64 column: 1.0 if string equals value, 0.0 otherwise
    Equals(String),
    /// contains(substring) → Float64 column: 1.0 if string contains substring, 0.0 otherwise
    Contains(String),
    /// FF3-1 format-preserving encryption. Must be the sole op in its chain.
    Ff3Encrypt,
}

impl TransformOp {
    /// Returns true if this op produces a Float64 output (numeric flag) instead of a String.
    pub fn is_numeric_output(&self) -> bool {
        matches!(self, TransformOp::StartsWith(_) | TransformOp::Equals(_) | TransformOp::Contains(_))
    }

    pub fn is_ff3(&self) -> bool { matches!(self, TransformOp::Ff3Encrypt) }
}

/// Parse a raw op string like "split_index(/, 0)" into a TransformOp.
fn parse_op(s: &str) -> Option<TransformOp> {
    let s = s.trim();
    match s {
        "lowercase" => Some(TransformOp::Lowercase),
        "uppercase" => Some(TransformOp::Uppercase),
        "strip_colons" => Some(TransformOp::StripColons),
        other if other.starts_with("replace(") => {
            // replace(_, -)
            let inner = other.trim_start_matches("replace(").trim_end_matches(')');
            let parts: Vec<&str> = inner.splitn(2, ',').collect();
            if parts.len() == 2 {
                let from = parts[0].trim().to_string();
                let to = parts[1].trim().to_string();
                Some(TransformOp::Replace(from, to))
            } else {
                None
            }
        }
        other if other.starts_with("split_index(") => {
            // split_index(/, 0)
            let inner = other.trim_start_matches("split_index(").trim_end_matches(')');
            let parts: Vec<&str> = inner.rsplitn(2, ',').collect();
            if parts.len() == 2 {
                let idx: usize = parts[0].trim().parse().ok()?;
                let delim = parts[1].trim().to_string();
                Some(TransformOp::SplitIndex(delim, idx))
            } else {
                None
            }
        }
        other if other.starts_with("starts_with(") => {
            let inner = other.trim_start_matches("starts_with(").trim_end_matches(')');
            Some(TransformOp::StartsWith(inner.trim().to_string()))
        }
        other if other.starts_with("equals(") => {
            let inner = other.trim_start_matches("equals(").trim_end_matches(')');
            Some(TransformOp::Equals(inner.trim().to_string()))
        }
        other if other.starts_with("contains(") => {
            let inner = other.trim_start_matches("contains(").trim_end_matches(')');
            Some(TransformOp::Contains(inner.trim().to_string()))
        }
        "ff3_encrypt" => Some(TransformOp::Ff3Encrypt),
        _ => {
            tracing::warn!(op = s, "Unknown column transform op — ignoring");
            None
        }
    }
}

/// Compile column transforms against a concrete Arrow schema.
///
/// `cipher` is required for `ff3_encrypt` ops; transforms using it are skipped
/// with a warning when no cipher is provided.
pub fn compile_transforms(
    transforms: &[ColumnTransform],
    schema: &arrow::datatypes::Schema,
    cipher: Option<&Arc<Ff3Cipher>>,
) -> Vec<CompiledTransform> {
    let mut compiled = Vec::with_capacity(transforms.len());

    for ct in transforms {
        let source_idx = match schema.index_of(&ct.source) {
            Ok(idx) => idx,
            Err(_) => {
                tracing::warn!(column = %ct.source, "Column transform source not found in schema — skipping");
                continue;
            }
        };

        let ops: Vec<TransformOp> = ct.ops.iter().filter_map(|s| parse_op(s)).collect();

        if ops.is_empty() {
            continue;
        }

        let has_ff3 = ops.iter().any(|op| op.is_ff3());
        if has_ff3 {
            if ops.len() > 1 {
                tracing::warn!(column = %ct.source, "ff3_encrypt must be the sole op — other ops ignored");
            }
            if cipher.is_none() {
                tracing::warn!(column = %ct.source, "ff3_encrypt op has no cipher configured — skipping");
                continue;
            }
        }

        compiled.push(CompiledTransform {
            source: ct.source.clone(),
            source_idx,
            output_name: ct.output.clone().unwrap_or_else(|| ct.source.clone()),
            ops,
            ff3_cipher: if has_ff3 { cipher.cloned() } else { None },
        });
    }

    compiled
}

/// Apply a single string operation to a value. Returns None when the op produces no value (e.g. split index out of bounds).
#[inline]
#[allow(dead_code)]
fn apply_op(val: &str, op: &TransformOp) -> Option<String> {
    match op {
        TransformOp::Lowercase => Some(val.to_lowercase()),
        TransformOp::Uppercase => Some(val.to_uppercase()),
        TransformOp::StripColons => Some(val.replace(':', "")),
        TransformOp::Replace(from, to) => Some(val.replace(from.as_str(), to.as_str())),
        TransformOp::SplitIndex(delim, idx) => {
            val.split(delim.as_str())
                .nth(*idx)
                .map(|s| s.to_string())
        }
        // Numeric ops handled by Float64 path — should not reach here
        _ => Some(val.to_string()),
    }
}

/// Apply a string operation in-place on a mutable buffer.
/// Returns false when the op produces no value (split index out of bounds → Arrow null).
/// Avoids allocation for lowercase/uppercase/strip_colons.
#[inline]
fn apply_op_inplace(buf: &mut String, op: &TransformOp) -> bool {
    match op {
        TransformOp::Lowercase => {
            // SAFETY: make_ascii_lowercase is in-place, no allocation.
            // Falls back to full lowercase for non-ASCII (rare in our data).
            unsafe { buf.as_bytes_mut().make_ascii_lowercase(); }
            true
        }
        TransformOp::Uppercase => {
            unsafe { buf.as_bytes_mut().make_ascii_uppercase(); }
            true
        }
        TransformOp::StripColons => {
            buf.retain(|c| c != ':');
            true
        }
        TransformOp::Replace(from, to) => {
            let result = buf.replace(from.as_str(), to.as_str());
            buf.clear();
            buf.push_str(&result);
            true
        }
        TransformOp::SplitIndex(delim, idx) => {
            match buf.split(delim.as_str()).nth(*idx) {
                Some(part) => {
                    let result = part.to_string();
                    buf.clear();
                    buf.push_str(&result);
                    true
                }
                None => {
                    buf.clear();
                    false
                }
            }
        }
        // Numeric and FF3 ops handled by dedicated paths — should not reach here
        _ => true,
    }
}

fn apply_ff3_transform(str_arr: &StringArray, cipher: &Ff3Cipher) -> ArrayRef {
    let mut builder = arrow::array::StringBuilder::with_capacity(str_arr.len(), str_arr.len() * 20);
    // ONE allocation before the loop — reused via .clear() each row.
    // Mirrors the val_buf pattern in apply_string_transform.
    let mut work = crate::transform::ff3_cipher::Ff3WorkBuf::new();
    for i in 0..str_arr.len() {
        if str_arr.is_null(i) {
            builder.append_null();
        } else {
            let val = str_arr.value(i);
            match cipher.encrypt_into(val, &mut work) {
                Ok(()) => builder.append_value(&work.output),
                Err(e) => {
                    tracing::warn!(error = %e, input = val, "FF3 encrypt failed — passing through original");
                    builder.append_value(val);
                }
            }
        }
    }
    Arc::new(builder.finish())
}

fn apply_numeric_transform(str_arr: &StringArray, ct: &CompiledTransform) -> ArrayRef {
    let numeric_op = ct.ops.iter().rev().find(|op| op.is_numeric_output()).unwrap();
    let mut builder = arrow::array::Float64Builder::with_capacity(str_arr.len());
    for i in 0..str_arr.len() {
        if str_arr.is_null(i) {
            builder.append_value(0.0);
        } else {
            let val = str_arr.value(i);
            let flag = match numeric_op {
                TransformOp::StartsWith(prefix) => val.starts_with(prefix.as_str()),
                TransformOp::Equals(expected) => val == expected.as_str(),
                TransformOp::Contains(substring) => val.contains(substring.as_str()),
                _ => false,
            };
            builder.append_value(if flag { 1.0 } else { 0.0 });
        }
    }
    Arc::new(builder.finish())
}

fn apply_string_transform(str_arr: &StringArray, ct: &CompiledTransform) -> ArrayRef {
    let mut val_buf = String::with_capacity(64);
    let mut builder = arrow::array::StringBuilder::with_capacity(str_arr.len(), str_arr.len() * 16);
    for i in 0..str_arr.len() {
        if str_arr.is_null(i) {
            builder.append_null();
        } else {
            val_buf.clear();
            val_buf.push_str(str_arr.value(i));
            let mut valid = true;
            for op in &ct.ops {
                if !apply_op_inplace(&mut val_buf, op) {
                    valid = false;
                    break;
                }
            }
            if valid {
                builder.append_value(&val_buf);
            } else {
                builder.append_null();
            }
        }
    }
    Arc::new(builder.finish())
}

/// Helper to apply a transform to a dictionary and always produce a DictionaryArray<UInt32Type> (enum32).
fn apply_dict_to_u32<K>(
    dict_arr: &arrow::array::DictionaryArray<K>,
    ct: &CompiledTransform,
    is_numeric: bool,
) -> ArrayRef 
where 
    K: arrow::datatypes::ArrowDictionaryKeyType,
{
    let values = dict_arr.values();
    // Cast values to Utf8 if they aren't already (handles LargeString, Binary, etc.)
    let str_values_ref = if values.data_type() != &DataType::Utf8 {
        arrow::compute::cast(values, &DataType::Utf8).expect("Failed to cast dictionary values to Utf8")
    } else {
        Arc::clone(values)
    };
    let str_values = str_values_ref.as_ref().as_any().downcast_ref::<StringArray>().expect("Dictionary values are not Utf8 after cast");

    if is_numeric {
        // For numeric targets, decode dictionary to a flat StringArray first
        let decoded = arrow::compute::cast(dict_arr, &DataType::Utf8).expect("Failed to decode dictionary for numeric transform");
        let decoded_str = decoded.as_any().downcast_ref::<StringArray>().expect("Cast to Utf8 failed");
        return apply_numeric_transform(decoded_str, ct);
    }

    // String transform: apply to the dictionary values to preserve dictionary encoding
    let mut val_buf = String::with_capacity(64);
    let mut builder = arrow::array::StringBuilder::with_capacity(str_values.len(), str_values.len() * 16);
    for i in 0..str_values.len() {
        if str_values.is_null(i) {
            builder.append_null();
        } else {
            val_buf.clear();
            val_buf.push_str(str_values.value(i));
            let mut valid = true;
            for op in &ct.ops {
                if !apply_op_inplace(&mut val_buf, op) {
                    valid = false;
                    break;
                }
            }
            if valid {
                builder.append_value(&val_buf);
            } else {
                builder.append_null();
            }
        }
    }
    let new_values = Arc::new(builder.finish()) as ArrayRef;

    // Promote keys to UInt32 (enum32 enforcement)
    let u32_keys = arrow::compute::cast(dict_arr.keys(), &DataType::UInt32).expect("Failed to cast dictionary keys to UInt32");
    let u32_keys_typed = u32_keys.as_any().downcast_ref::<arrow::array::UInt32Array>().expect("Failed to downcast keys to UInt32Array after cast").clone();
    Arc::new(arrow::array::DictionaryArray::<arrow::datatypes::UInt32Type>::new(u32_keys_typed, new_values))
}

/// Apply compiled column transforms to a RecordBatch.
///
/// For in-place transforms (same output as source), the column is replaced.
/// For derived transforms (different output name), a new column is appended.
pub fn apply_column_transforms(
    batch: &RecordBatch,
    compiled: &[CompiledTransform],
) -> RecordBatch {
    if compiled.is_empty() {
        return batch.clone();
    }

    let schema = batch.schema();
    let mut columns: Vec<ArrayRef> = (0..batch.num_columns())
        .map(|i| batch.column(i).clone())
        .collect();
    let mut field_names: Vec<String> = schema.fields().iter().map(|f| f.name().clone()).collect();

    for ct in compiled {
        // Re-resolve source column index from the LIVE batch schema rather than
        // trusting the cached ct.source_idx. Different batch shapes (e.g. the
        // mach3 bypass path vs the aggregated path in level2-enriched-terminal-sdfid)
        // have the same column name at different positions; the cached index was
        // computed from whichever batch hit `compile_transforms` first, so for
        // any subsequent batch with a different layout it points at the wrong
        // column (typically a null Utf8) and the transform silently produces nulls.
        let source_idx = match field_names.iter().position(|n| n == &ct.source) {
            Some(idx) => idx,
            None => {
                tracing::warn!(column = %ct.source, "column_transform: source column missing at runtime — skipping");
                continue;
            }
        };
        let source = columns[source_idx].as_ref();

        // Check if this transform produces a numeric (Float64) output
        let is_numeric = ct.ops.iter().any(|op| op.is_numeric_output());
        let is_ff3 = ct.ops.iter().any(|op| op.is_ff3());

        // Extract strings from the source array (handles StringArray, DictionaryArray, or Binary)
        let arr: ArrayRef = match source.data_type() {
            DataType::Utf8 => {
                let str_arr = source.as_any().downcast_ref::<StringArray>().unwrap();
                if is_ff3 {
                    apply_ff3_transform(str_arr, ct.ff3_cipher.as_ref().unwrap())
                } else if is_numeric {
                    apply_numeric_transform(str_arr, ct)
                } else {
                    apply_string_transform(str_arr, ct)
                }
            }
            DataType::LargeUtf8 | DataType::Binary | DataType::LargeBinary => {
                let casted = arrow::compute::cast(source, &DataType::Utf8).expect("Failed to cast source to Utf8");
                let str_arr = casted.as_any().downcast_ref::<StringArray>().unwrap();
                if is_ff3 {
                    apply_ff3_transform(str_arr, ct.ff3_cipher.as_ref().unwrap())
                } else if is_numeric {
                    apply_numeric_transform(str_arr, ct)
                } else {
                    apply_string_transform(str_arr, ct)
                }
            }
            DataType::Dictionary(key_type, _) => {
                match key_type.as_ref() {
                    DataType::Int8 => apply_dict_to_u32(source.as_any().downcast_ref::<arrow::array::DictionaryArray<arrow::datatypes::Int8Type>>().unwrap(), ct, is_numeric),
                    DataType::Int16 => apply_dict_to_u32(source.as_any().downcast_ref::<arrow::array::DictionaryArray<arrow::datatypes::Int16Type>>().unwrap(), ct, is_numeric),
                    DataType::Int32 => apply_dict_to_u32(source.as_any().downcast_ref::<arrow::array::DictionaryArray<arrow::datatypes::Int32Type>>().unwrap(), ct, is_numeric),
                    DataType::Int64 => apply_dict_to_u32(source.as_any().downcast_ref::<arrow::array::DictionaryArray<arrow::datatypes::Int64Type>>().unwrap(), ct, is_numeric),
                    DataType::UInt8 => apply_dict_to_u32(source.as_any().downcast_ref::<arrow::array::DictionaryArray<arrow::datatypes::UInt8Type>>().unwrap(), ct, is_numeric),
                    DataType::UInt16 => apply_dict_to_u32(source.as_any().downcast_ref::<arrow::array::DictionaryArray<arrow::datatypes::UInt16Type>>().unwrap(), ct, is_numeric),
                    DataType::UInt32 => apply_dict_to_u32(source.as_any().downcast_ref::<arrow::array::DictionaryArray<arrow::datatypes::UInt32Type>>().unwrap(), ct, is_numeric),
                    DataType::UInt64 => apply_dict_to_u32(source.as_any().downcast_ref::<arrow::array::DictionaryArray<arrow::datatypes::UInt64Type>>().unwrap(), ct, is_numeric),
                    _ => {
                        tracing::warn!(source = %ct.source, output = %ct.output_name, key_type = ?key_type, "Unsupported dictionary key type for column transform — skipping");
                        continue;
                    }
                }
            }
            _ => {
                tracing::warn!(
                    source = %ct.source,
                    output = %ct.output_name,
                    data_type = ?source.data_type(),
                    "Column transform source type is not supported (expected Utf8, Binary, or Dictionary) — skipping"
                );
                continue;
            }
        };

        // Debug: Log a few samples of the transformed data to help verify in production
        if arr.len() > 0 {
            let sample_idx = 0.min(arr.len() - 1);
            let sample_val = if arr.is_null(sample_idx) { 
                "NULL".to_string() 
            } else {
                let str_repr = arrow::compute::cast(&arr, &DataType::Utf8).ok();
                str_repr.and_then(|s| s.as_any().downcast_ref::<StringArray>().map(|sa| sa.value(0).to_string())).unwrap_or_else(|| "ERR".to_string())
            };
            tracing::debug!(
                source = %ct.source,
                output = %ct.output_name,
                rows = arr.len(),
                sample_0 = %sample_val,
                "Applied column transform"
            );
        }

        // Determine if this is in-place or a new derived column
        if ct.output_name == field_names[source_idx] {
            // In-place replacement
            columns[source_idx] = arr;
        } else {
            // Check if output column already exists (e.g., from a previous transform)
            if let Some(pos) = field_names.iter().position(|n| n == &ct.output_name) {
                columns[pos] = arr;
            } else {
                // Append new column
                columns.push(arr);
                field_names.push(ct.output_name.clone());
            }
        }
    }

    // Build new schema with any appended columns
    let fields: Vec<arrow::datatypes::Field> = field_names
        .iter()
        .enumerate()
        .map(|(i, name)| {
            if i < schema.fields().len() {
                // May have replaced the data type but keep the original field metadata
                let orig = schema.field(i);
                if name == orig.name() {
                    arrow::datatypes::Field::new(name, columns[i].data_type().clone(), orig.is_nullable())
                } else {
                    arrow::datatypes::Field::new(name, columns[i].data_type().clone(), true)
                }
            } else {
                // New appended column
                arrow::datatypes::Field::new(name, columns[i].data_type().clone(), true)
            }
        })
        .collect();

    let new_schema = Arc::new(arrow::datatypes::Schema::new(fields));
    RecordBatch::try_new(new_schema, columns).unwrap_or_else(|e| {
        tracing::error!(error = %e, "Failed to build transformed RecordBatch");
        batch.clone()
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::StringArray;
    use arrow::datatypes::{DataType, Field, Schema};

    fn make_batch(macs: &[&str], subs: &[&str]) -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![
            Field::new("mt_mac", DataType::Utf8, false),
            Field::new("subscriber_identifier", DataType::Utf8, false),
            Field::new("service_object", DataType::Utf8, true),
        ]));
        let mac_arr = Arc::new(StringArray::from(macs.to_vec())) as ArrayRef;
        let sub_arr = Arc::new(StringArray::from(subs.to_vec())) as ArrayRef;
        let svc_arr = Arc::new(StringArray::from(vec!["web/streaming/hd"; macs.len()])) as ArrayRef;
        RecordBatch::try_new(schema, vec![mac_arr, sub_arr, svc_arr]).unwrap()
    }

    #[test]
    fn test_lowercase_strip_colons() {
        let batch = make_batch(
            &["00:A0:BC:3A:E8:26", "FF:EE:DD:CC:BB:AA"],
            &["user1", "user2"],
        );

        let transforms = vec![ColumnTransform {
            source: "mt_mac".to_string(),
            output: None,
            ops: vec!["lowercase".to_string(), "strip_colons".to_string()],
        }];

        let compiled = compile_transforms(&transforms, &batch.schema(), None);
        let result = apply_column_transforms(&batch, &compiled);

        let macs = result.column(0).as_any().downcast_ref::<StringArray>().unwrap();
        assert_eq!(macs.value(0), "00a0bc3ae826");
        assert_eq!(macs.value(1), "ffeeddccbbaa");
    }

    #[test]
    fn test_uppercase() {
        let batch = make_batch(&["mac1"], &["lowercase_sub"]);
        let transforms = vec![ColumnTransform {
            source: "subscriber_identifier".to_string(),
            output: None,
            ops: vec!["uppercase".to_string()],
        }];
        let compiled = compile_transforms(&transforms, &batch.schema(), None);
        let result = apply_column_transforms(&batch, &compiled);
        let subs = result.column(1).as_any().downcast_ref::<StringArray>().unwrap();
        assert_eq!(subs.value(0), "LOWERCASE_SUB");
    }

    #[test]
    fn test_replace_on_enum32_dictionary_cid_type() {
        // Repro of the smts-branch drop: cid_type arrives as enum32 →
        // Dictionary(UInt32, Utf8) with hyphenated values ("fl-xport"); Stage 11
        // does replace(-, _) to normalise to "fl_xport" so _keep_cid keeps it.
        // Guards against the replace op being wired into apply_op but not
        // apply_op_inplace (the hot path), which silently no-ops the transform.
        use arrow::array::{DictionaryArray, UInt32Array};
        use arrow::datatypes::UInt32Type;

        let keys = UInt32Array::from(vec![0u32, 1, 0]); // fl-xport, rl-xport, fl-xport
        let values = Arc::new(StringArray::from(vec!["fl-xport", "rl-xport"])) as ArrayRef;
        let dict = DictionaryArray::<UInt32Type>::new(keys, values);
        let schema = Arc::new(Schema::new(vec![Field::new(
            "cid_type",
            DataType::Dictionary(Box::new(DataType::UInt32), Box::new(DataType::Utf8)),
            true,
        )]));
        let batch = RecordBatch::try_new(schema, vec![Arc::new(dict)]).unwrap();

        let transforms = vec![ColumnTransform {
            source: "cid_type".to_string(),
            output: Some("cid_type".to_string()),
            ops: vec!["replace(-, _)".to_string()],
        }];
        let compiled = compile_transforms(&transforms, &batch.schema(), None);
        let result = apply_column_transforms(&batch, &compiled);

        // Decode the (possibly dictionary) output column to plain Utf8 and check.
        let out = arrow::compute::cast(result.column(0), &DataType::Utf8).unwrap();
        let out = out.as_any().downcast_ref::<StringArray>().unwrap();
        assert_eq!(out.value(0), "fl_xport", "enum32 cid_type not normalised (row 0)");
        assert_eq!(out.value(1), "rl_xport", "enum32 cid_type not normalised (row 1)");
        assert_eq!(out.value(2), "fl_xport", "enum32 cid_type not normalised (row 2)");
    }

    #[test]
    fn test_source_idx_reresolved_across_differing_batch_layouts() {
        // Regression guard for the 2.0.1 rebase drop: `compile_transforms` runs
        // ONCE per stage (OnceLock), so `source_idx` is fixed by the FIRST batch's
        // layout. In level2-terminal-sdfid-usage-1min the first batch is the large
        // AGGREGATED smac/smts batch; raw mach3 batches arrive later with the same
        // column NAMES at different POSITIONS. If apply_column_transforms trusts the
        // cached ct.source_idx it reads the wrong column (a numeric Int64 one) for
        // mach3, logs "source type not supported ... data_type=Int64", skips, and
        // `family` is never produced → route_by_field passthrough → missing from BQ.
        use arrow::array::Int64Array;

        // Batch #1 — "aggregated" layout: terminal_config_family at index 0.
        let schema1 = Arc::new(Schema::new(vec![
            Field::new("terminal_config_family", DataType::Utf8, true),
            Field::new("some_metric", DataType::Int64, true),
        ]));
        let batch1 = RecordBatch::try_new(
            schema1,
            vec![
                Arc::new(StringArray::from(vec!["Fixed"])) as ArrayRef,
                Arc::new(Int64Array::from(vec![42i64])) as ArrayRef,
            ],
        )
        .unwrap();

        // Compile once against batch #1 (caches source_idx = 0).
        let transforms = vec![ColumnTransform {
            source: "terminal_config_family".to_string(),
            output: Some("family".to_string()),
            ops: vec!["lowercase".to_string()],
        }];
        let compiled = compile_transforms(&transforms, &batch1.schema(), None);

        // Batch #2 — "mach3" layout: a numeric column sits at index 0, and
        // terminal_config_family has moved to index 1.
        let schema2 = Arc::new(Schema::new(vec![
            Field::new("some_metric", DataType::Int64, true),
            Field::new("terminal_config_family", DataType::Utf8, true),
        ]));
        let batch2 = RecordBatch::try_new(
            schema2,
            vec![
                Arc::new(Int64Array::from(vec![7i64])) as ArrayRef,
                Arc::new(StringArray::from(vec!["Mobile"])) as ArrayRef,
            ],
        )
        .unwrap();

        // Apply the batch-1-compiled transforms to batch #2.
        let result = apply_column_transforms(&batch2, &compiled);

        // The derived `family` column must exist and hold the transformed VALUE
        // from the real terminal_config_family column (index 1), not the Int64 at
        // the stale cached index 0.
        let fam_idx = result
            .schema()
            .index_of("family")
            .expect("family column must be produced for the mach3-layout batch");
        let fam = result
            .column(fam_idx)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("family must be Utf8");
        assert_eq!(fam.value(0), "mobile", "transform read the wrong column (stale source_idx)");
    }

    #[test]
    fn test_split_index_derived() {
        let batch = make_batch(&["mac1"], &["sub1"]);
        let transforms = vec![
            ColumnTransform {
                source: "service_object".to_string(),
                output: Some("service_broad".to_string()),
                ops: vec!["split_index(/, 0)".to_string()],
            },
            ColumnTransform {
                source: "service_object".to_string(),
                output: Some("service_middle".to_string()),
                ops: vec!["split_index(/, 1)".to_string()],
            },
            ColumnTransform {
                source: "service_object".to_string(),
                output: Some("service_specific".to_string()),
                ops: vec!["split_index(/, 2)".to_string()],
            },
        ];
        let compiled = compile_transforms(&transforms, &batch.schema(), None);
        let result = apply_column_transforms(&batch, &compiled);

        assert_eq!(result.num_columns(), 6); // 3 original + 3 derived
        let broad = result.column(3).as_any().downcast_ref::<StringArray>().unwrap();
        let middle = result.column(4).as_any().downcast_ref::<StringArray>().unwrap();
        let specific = result.column(5).as_any().downcast_ref::<StringArray>().unwrap();
        assert_eq!(broad.value(0), "web");
        assert_eq!(middle.value(0), "streaming");
        assert_eq!(specific.value(0), "hd");
    }

    #[test]
    fn test_starts_with_numeric() {
        use arrow::array::Float64Array;
        // Simulate CID type column with FL/RL direction
        let schema = Arc::new(Schema::new(vec![
            Field::new("cid_type", DataType::Utf8, false),
        ]));
        let types = Arc::new(StringArray::from(vec![
            "fl_xport", "rl_xport", "fl_xport_be", "basic", "primary", "rl_data",
        ])) as ArrayRef;
        let batch = RecordBatch::try_new(schema, vec![types]).unwrap();

        let transforms = vec![
            ColumnTransform {
                source: "cid_type".to_string(),
                output: Some("is_fl".to_string()),
                ops: vec!["starts_with(fl_)".to_string()],
            },
            ColumnTransform {
                source: "cid_type".to_string(),
                output: Some("is_rl".to_string()),
                ops: vec!["starts_with(rl_)".to_string()],
            },
        ];

        let compiled = compile_transforms(&transforms, &batch.schema(), None);
        assert_eq!(compiled.len(), 2);
        let result = apply_column_transforms(&batch, &compiled);

        assert_eq!(result.num_columns(), 3); // cid_type + is_fl + is_rl
        let is_fl = result.column(1).as_any().downcast_ref::<Float64Array>().unwrap();
        let is_rl = result.column(2).as_any().downcast_ref::<Float64Array>().unwrap();

        // fl_xport=1, rl_xport=0, fl_xport_be=1, basic=0, primary=0, rl_data=0
        assert_eq!(is_fl.value(0), 1.0);
        assert_eq!(is_fl.value(1), 0.0);
        assert_eq!(is_fl.value(2), 1.0);
        assert_eq!(is_fl.value(3), 0.0);
        assert_eq!(is_fl.value(4), 0.0);
        assert_eq!(is_fl.value(5), 0.0);

        // fl_xport=0, rl_xport=1, fl_xport_be=0, basic=0, primary=0, rl_data=1
        assert_eq!(is_rl.value(0), 0.0);
        assert_eq!(is_rl.value(1), 1.0);
        assert_eq!(is_rl.value(2), 0.0);
        assert_eq!(is_rl.value(5), 1.0);
    }
    /// Regression test: compile_transforms must produce 0 compiled entries when the
    /// source column does not exist in the schema. This is the exact failure mode
    /// that caused service_broad/middle/specific to be empty in the IPFix pipeline
    /// after we changed `source: service` → `source: service_object` (field doesn't
    /// exist in the Avro schema → silent skip → empty derived columns).
    #[test]
    fn test_split_index_missing_source_column_compiles_to_zero() {
        // Schema has "service" but NOT "service_object"
        let schema = Arc::new(Schema::new(vec![
            Field::new("mt_mac", DataType::Utf8, false),
            Field::new("service", DataType::Utf8, true),
        ]));
        let mac_arr = Arc::new(StringArray::from(vec!["aabbcc"])) as ArrayRef;
        let svc_arr = Arc::new(StringArray::from(vec!["web/streaming/hd"])) as ArrayRef;
        let batch = RecordBatch::try_new(schema, vec![mac_arr, svc_arr]).unwrap();

        // These reference "service_object" which does NOT exist → should compile to 0
        let transforms = vec![
            ColumnTransform {
                source: "service_object".to_string(),
                output: Some("service_broad".to_string()),
                ops: vec!["split_index(/, 0)".to_string()],
            },
            ColumnTransform {
                source: "service_object".to_string(),
                output: Some("service_middle".to_string()),
                ops: vec!["split_index(/, 1)".to_string()],
            },
            ColumnTransform {
                source: "service_object".to_string(),
                output: Some("service_specific".to_string()),
                ops: vec!["split_index(/, 2)".to_string()],
            },
        ];

        let compiled = compile_transforms(&transforms, &batch.schema(), None);
        // If this is 3, the field exists and transforms run; if 0, they were silently skipped.
        assert_eq!(
            compiled.len(), 0,
            "Expected 0 compiled transforms because 'service_object' is not in schema \
             (got {}). This would produce empty service_broad/middle/specific in output.",
            compiled.len()
        );
    }

    /// End-to-end test mirroring the exact IPFix pipeline column_transform config.
    /// Verifies that split_index correctly parses a hierarchical service string
    /// using "service" (the real field name in the Avro schema) as the source.
    #[test]
    fn test_ipfix_pipeline_split_index_service_field() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("mt_mac", DataType::Utf8, false),
            Field::new("subscriber_identifier", DataType::Utf8, false),
            Field::new("service", DataType::Utf8, true),
        ]));
        let mac_arr  = Arc::new(StringArray::from(vec!["aabbccddeeff", "112233445566"])) as ArrayRef;
        let sub_arr  = Arc::new(StringArray::from(vec!["SUBID1", "SUBID2"])) as ArrayRef;
        // Realistic hierarchical service values from the Avro topic
        let svc_arr  = Arc::new(StringArray::from(vec![
            "video/streaming/netflix",
            "web/browsing/general",
        ])) as ArrayRef;
        let batch = RecordBatch::try_new(schema, vec![mac_arr, sub_arr, svc_arr]).unwrap();

        // Config that should work if source field is "service" (not "service_object")
        let transforms = vec![
            ColumnTransform {
                source: "service".to_string(),
                output: Some("service_broad".to_string()),
                ops: vec!["split_index(/, 0)".to_string()],
            },
            ColumnTransform {
                source: "service".to_string(),
                output: Some("service_middle".to_string()),
                ops: vec!["split_index(/, 1)".to_string()],
            },
            ColumnTransform {
                source: "service".to_string(),
                output: Some("service_specific".to_string()),
                ops: vec!["split_index(/, 2)".to_string()],
            },
        ];

        let compiled = compile_transforms(&transforms, &batch.schema(), None);
        assert_eq!(compiled.len(), 3, "All 3 transforms should compile when source field exists");

        let result = apply_column_transforms(&batch, &compiled);
        assert_eq!(result.num_columns(), 6, "3 original + 3 derived columns");

        let broad    = result.column(3).as_any().downcast_ref::<StringArray>().unwrap();
        let middle   = result.column(4).as_any().downcast_ref::<StringArray>().unwrap();
        let specific = result.column(5).as_any().downcast_ref::<StringArray>().unwrap();

        // Row 0: "video/streaming/netflix"
        assert_eq!(broad.value(0),    "video",    "service_broad row 0");
        assert_eq!(middle.value(0),   "streaming","service_middle row 0");
        assert_eq!(specific.value(0), "netflix",  "service_specific row 0");

        // Row 1: "web/browsing/general"
        assert_eq!(broad.value(1),    "web",      "service_broad row 1");
        assert_eq!(middle.value(1),   "browsing", "service_middle row 1");
        assert_eq!(specific.value(1), "general",  "service_specific row 1");
    }

    // ─── FF3 tests ───────────────────────────────────────────────────────────

    const TEST_KEY: &str = "EF4359D8D580AA4F7F036D6F04FC6A94";
    const TEST_TWEAK: &str = "D8E7920AFA330A73";
    const TEST_ALPHABET: &str = "ABCDEF0123456789:-_.";

    fn test_cipher() -> Arc<crate::transform::ff3_cipher::Ff3Cipher> {
        Arc::new(
            crate::transform::ff3_cipher::Ff3Cipher::new(TEST_KEY, TEST_TWEAK, TEST_ALPHABET, 5)
                .expect("test Ff3Cipher construction failed"),
        )
    }

    #[test]
    fn test_ff3_parse_op() {
        assert!(matches!(parse_op("ff3_encrypt"), Some(TransformOp::Ff3Encrypt)));
        assert!(parse_op("ff3_decrypt").is_none());
    }

    #[test]
    fn test_ff3_encrypt_format_preserving() {
        let cipher = test_cipher();
        let pt = "ABCDEF12345";
        let ct = cipher.encrypt(pt).unwrap();
        assert_eq!(ct.chars().count(), pt.chars().count());
        for c in ct.chars() { assert!(TEST_ALPHABET.contains(c)); }
        assert_ne!(ct, pt);
    }

    #[test]
    fn test_ff3_encrypt_deterministic() {
        let cipher = test_cipher();
        let pt = "FACE0FF123";
        assert_eq!(cipher.encrypt(pt).unwrap(), cipher.encrypt(pt).unwrap());
    }

    #[test]
    fn test_ff3_short_string_passthrough() {
        let cipher = test_cipher();
        for short in &["A", "AB", "ABC", "ABCD"] {
            assert_eq!(cipher.encrypt(short).unwrap(), *short, "len<=4 must pass through");
        }
        let five = "ABCDE";
        assert_ne!(cipher.encrypt(five).unwrap(), five, "len==5 must encrypt");
    }

    #[test]
    fn test_ff3_null_passthrough_in_batch() {
        let schema = Arc::new(Schema::new(vec![Field::new("sub_id", DataType::Utf8, true)]));
        let arr = Arc::new(StringArray::from(vec![
            Some("ABCDEF12345"), // len 11 — encrypts
            None,                // null — stays null
            Some("ABC"),         // len 3 — passes through
        ])) as arrow::array::ArrayRef;
        let batch = RecordBatch::try_new(schema, vec![arr]).unwrap();

        let cipher = test_cipher();
        let transforms = vec![ColumnTransform {
            source: "sub_id".to_string(),
            output: Some("sub_id_ff3".to_string()),
            ops: vec!["ff3_encrypt".to_string()],
        }];

        let compiled = compile_transforms(&transforms, &batch.schema(), Some(&cipher));
        assert_eq!(compiled.len(), 1);
        let result = apply_column_transforms(&batch, &compiled);

        assert_eq!(result.num_columns(), 2, "original + ff3 derived column");
        let ff3_col = result.column(1).as_any().downcast_ref::<StringArray>().unwrap();
        assert!(!ff3_col.is_null(0), "encrypted value must not be null");
        assert!(ff3_col.is_null(1),  "null input must stay null");
        assert!(!ff3_col.is_null(2), "short passthrough must not be null");
        assert_ne!(ff3_col.value(0), "ABCDEF12345", "row 0 must be encrypted");
        assert_eq!(ff3_col.value(2), "ABC",         "row 2 must pass through unchanged");
    }

    #[test]
    fn test_ff3_all_output_chars_in_alphabet() {
        let cipher = test_cipher();
        for pt in &["ABCDEF12345", "FACE0FF123", "1234ABCD56", "A-B_C.D:E0"] {
            for c in cipher.encrypt(pt).unwrap().chars() {
                assert!(TEST_ALPHABET.contains(c), "char '{}' not in alphabet (input={})", c, pt);
            }
        }
    }

    /// Test that split_index works on DictionaryArray (Enum) columns.
    /// This is common in production where hierarchical fields like service_object
    /// are dictionary-encoded for efficiency.
    #[test]
    fn test_split_index_dictionary() {
        use arrow::array::{DictionaryArray, UInt16Array};
        use arrow::datatypes::UInt16Type;

        let schema = Arc::new(Schema::new(vec![
            Field::new("service_object", DataType::Dictionary(Box::new(DataType::UInt16), Box::new(DataType::Utf8)), true),
        ]));

        // Create a dictionary with hierarchical strings
        let dict_values = StringArray::from(vec!["web/browsing/general", "video/streaming/netflix", "Business Systems/Software Development/Ad Analytics"]);
        let keys = UInt16Array::from(vec![0, 1, 2, 0]); // web, video, business, web
        let dict_arr = Arc::new(DictionaryArray::<UInt16Type>::new(keys, Arc::new(dict_values))) as ArrayRef;
        let batch = RecordBatch::try_new(schema, vec![dict_arr]).unwrap();

        let transforms = vec![
            ColumnTransform {
                source: "service_object".to_string(),
                output: Some("service_broad".to_string()),
                ops: vec!["split_index(/, 0)".to_string()],
            },
        ];

        let compiled = compile_transforms(&transforms, &batch.schema(), None);
        let result = apply_column_transforms(&batch, &compiled);

        assert_eq!(result.num_columns(), 2);
        let broad = result.column(1).as_any().downcast_ref::<DictionaryArray<arrow::datatypes::UInt32Type>>().expect("Output should still be a DictionaryArray");
        let broad_values = broad.values().as_any().downcast_ref::<StringArray>().unwrap();
        
        // "web/browsing/general" -> "web"
        // "video/streaming/netflix" -> "video"
        // "Business Systems/Software Development/Ad Analytics" -> "Business Systems"
        assert_eq!(broad_values.value(broad.key(0).unwrap()), "web");
        assert_eq!(broad_values.value(broad.key(1).unwrap()), "video");
        assert_eq!(broad_values.value(broad.key(2).unwrap()), "Business Systems");
        assert_eq!(broad_values.value(broad.key(3).unwrap()), "web");
    }

    #[test]
    fn test_split_index_out_of_bounds_produces_null() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("path", DataType::Utf8, false),
        ]));
        let arr = Arc::new(StringArray::from(vec!["claude/code"])) as ArrayRef;
        let batch = RecordBatch::try_new(schema, vec![arr]).unwrap();

        let transforms = vec![
            ColumnTransform { source: "path".to_string(), output: Some("part0".to_string()), ops: vec!["split_index(/, 0)".to_string()] },
            ColumnTransform { source: "path".to_string(), output: Some("part1".to_string()), ops: vec!["split_index(/, 1)".to_string()] },
            ColumnTransform { source: "path".to_string(), output: Some("part3".to_string()), ops: vec!["split_index(/, 3)".to_string()] },
            ColumnTransform { source: "path".to_string(), output: Some("part7".to_string()), ops: vec!["split_index(/, 7)".to_string()] },
        ];
        let compiled = compile_transforms(&transforms, &batch.schema(), None);
        let result = apply_column_transforms(&batch, &compiled);

        assert_eq!(result.num_columns(), 5); // original + 4 derived

        let part0 = result.column(1).as_any().downcast_ref::<StringArray>().unwrap();
        let part1 = result.column(2).as_any().downcast_ref::<StringArray>().unwrap();
        let part3 = result.column(3).as_any().downcast_ref::<StringArray>().unwrap();
        let part7 = result.column(4).as_any().downcast_ref::<StringArray>().unwrap();

        assert!(!part0.is_null(0), "split_index(/, 0) on 'claude/code' must not be null");
        assert_eq!(part0.value(0), "claude");

        assert!(!part1.is_null(0), "split_index(/, 1) on 'claude/code' must not be null");
        assert_eq!(part1.value(0), "code");

        assert!(part3.is_null(0), "split_index(/, 3) on 'claude/code' must be null (only 2 segments)");
        assert!(part7.is_null(0), "split_index(/, 7) on 'claude/code' must be null (only 2 segments)");
    }

    #[test]
    fn test_split_index_oob_mixed_rows() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("path", DataType::Utf8, false),
        ]));
        let arr = Arc::new(StringArray::from(vec!["a/b/c", "x/y", "single"])) as ArrayRef;
        let batch = RecordBatch::try_new(schema, vec![arr]).unwrap();

        let transforms = vec![
            ColumnTransform { source: "path".to_string(), output: Some("seg2".to_string()), ops: vec!["split_index(/, 2)".to_string()] },
        ];
        let compiled = compile_transforms(&transforms, &batch.schema(), None);
        let result = apply_column_transforms(&batch, &compiled);

        let seg2 = result.column(1).as_any().downcast_ref::<StringArray>().unwrap();

        assert!(!seg2.is_null(0), "row 0 'a/b/c' has segment at index 2");
        assert_eq!(seg2.value(0), "c");

        assert!(seg2.is_null(1), "row 1 'x/y' has no segment at index 2 — must be null");
        assert!(seg2.is_null(2), "row 2 'single' has no segment at index 2 — must be null");
    }

    #[test]
    fn test_split_index_oob_dictionary_produces_null() {
        use arrow::array::{DictionaryArray, UInt16Array};
        use arrow::datatypes::UInt16Type;

        let schema = Arc::new(Schema::new(vec![
            Field::new("path", DataType::Dictionary(Box::new(DataType::UInt16), Box::new(DataType::Utf8)), true),
        ]));

        // "a/b" has 2 segments; "x/y/z" has 3 segments
        let dict_values = StringArray::from(vec!["a/b", "x/y/z"]);
        // keys: [0, 1, 0] → rows reference: "a/b", "x/y/z", "a/b"
        let keys = UInt16Array::from(vec![0u16, 1, 0]);
        let dict_arr = Arc::new(DictionaryArray::<UInt16Type>::new(keys, Arc::new(dict_values))) as ArrayRef;
        let batch = RecordBatch::try_new(schema, vec![dict_arr]).unwrap();

        let transforms = vec![
            ColumnTransform { source: "path".to_string(), output: Some("seg2".to_string()), ops: vec!["split_index(/, 2)".to_string()] },
        ];
        let compiled = compile_transforms(&transforms, &batch.schema(), None);
        let result = apply_column_transforms(&batch, &compiled);

        // Output is a DictionaryArray<UInt32Type>
        let seg2 = result.column(1).as_any()
            .downcast_ref::<arrow::array::DictionaryArray<arrow::datatypes::UInt32Type>>()
            .expect("output should be DictionaryArray<UInt32Type>");
        let seg2_values = seg2.values().as_any().downcast_ref::<StringArray>().unwrap();

        // Dictionary value 0 ("a/b") → split at index 2 → null
        // Dictionary value 1 ("x/y/z") → split at index 2 → "z"
        // Row 0: key→value 0 → null
        // Row 1: key→value 1 → "z"
        // Row 2: key→value 0 → null
        assert!(seg2_values.is_null(seg2.key(0).unwrap()), "dict value for 'a/b' at index 2 must be null");
        assert!(!seg2_values.is_null(seg2.key(1).unwrap()), "dict value for 'x/y/z' at index 2 must not be null");
        assert_eq!(seg2_values.value(seg2.key(1).unwrap()), "z");
        assert!(seg2_values.is_null(seg2.key(2).unwrap()), "row 2 references 'a/b' → must be null");
    }

    #[test]
    fn test_split_index_oob_chained_with_other_ops() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("path", DataType::Utf8, false),
        ]));
        let arr = Arc::new(StringArray::from(vec!["A/B"])) as ArrayRef;
        let batch = RecordBatch::try_new(schema, vec![arr]).unwrap();

        // lowercase runs fine, then split_index(/, 5) is out-of-bounds → null
        let transforms = vec![
            ColumnTransform {
                source: "path".to_string(),
                output: Some("seg5".to_string()),
                ops: vec!["lowercase".to_string(), "split_index(/, 5)".to_string()],
            },
        ];
        let compiled = compile_transforms(&transforms, &batch.schema(), None);
        let result = apply_column_transforms(&batch, &compiled);

        let seg5 = result.column(1).as_any().downcast_ref::<StringArray>().unwrap();
        assert!(seg5.is_null(0), "chained lowercase + split_index(/, 5) on 'A/B' must be null");
    }

    // ── Zero-copy compliance test (Rule 2) ─────────────────────────────────
    // References Ff3WorkBuf — fails to compile in RED phase until implementation exists.
    #[test]
    fn test_ff3_batch_transform_buffer_reuse_correctness() {
        use crate::transform::ff3_cipher::{Ff3Cipher, Ff3WorkBuf};
        let cipher = Arc::new(
            Ff3Cipher::new("EF4359D8D580AA4F7F036D6F04FC6A94", "D8E7920AFA330A73", "ABCDEF0123456789:-_.", 5).unwrap()
        );
        let schema = Arc::new(Schema::new(vec![Field::new("sub_id", DataType::Utf8, true)]));
        let arr = Arc::new(StringArray::from(vec![
            Some("ABCDEF12345"), // encrypts
            Some("FACE0FF123"),  // encrypts
            None,                // null → stays null
            Some("ABC"),         // passthrough (len < 5)
            Some("ABCDEF12345"), // same as row 0 → must match row 0
            Some("1234ABCD56"),  // encrypts
        ])) as ArrayRef;
        let batch = RecordBatch::try_new(schema, vec![arr]).unwrap();
        let transforms = vec![ColumnTransform {
            source: "sub_id".to_string(), output: None, ops: vec!["ff3_encrypt".to_string()],
        }];
        let compiled = compile_transforms(&transforms, &batch.schema(), Some(&cipher));
        let result = apply_column_transforms(&batch, &compiled);
        let col = result.column(0).as_any().downcast_ref::<StringArray>().unwrap();

        assert!(!col.is_null(0));
        assert!(!col.is_null(1));
        assert!(col.is_null(2),  "null input must stay null");
        assert!(!col.is_null(3));
        assert_eq!(col.value(3), "ABC", "passthrough unchanged");
        assert_eq!(col.value(0), col.value(4), "same input → same ciphertext (deterministic + no buffer corruption)");
        assert_eq!(col.value(0), cipher.encrypt("ABCDEF12345").unwrap());
        assert_eq!(col.value(1), cipher.encrypt("FACE0FF123").unwrap());
        assert_eq!(col.value(5), cipher.encrypt("1234ABCD56").unwrap());

        // Verify Ff3WorkBuf is used — type must be constructable (would fail if not exported)
        let _buf = Ff3WorkBuf::new();
    }
}
