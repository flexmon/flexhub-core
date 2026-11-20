use std::sync::Arc;
use arrow::array::{Array, ArrayRef, Float32Builder, Float64Builder, DictionaryArray, FixedSizeListArray, ListArray, Float16Array, Float32Array, Float64Array, StringArray};
use arrow::datatypes::{DataType, UInt32Type, UInt16Type, UInt64Type, Int32Type, Int64Type};
use datafusion::common::{Result, DataFusionError};
use datafusion::logical_expr::{ColumnarValue, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility};

fn get_f32_vec(arr: &Arc<dyn Array>, i: usize) -> Option<Vec<f32>> {
    if arr.is_null(i) {
        return None;
    }

    // Try dictionary arrays
    if let Some(dict) = arr.as_any().downcast_ref::<DictionaryArray<UInt32Type>>() {
        let keys = dict.keys();
        if keys.is_null(i) { return None; }
        return get_f32_vec(dict.values(), keys.value(i) as usize);
    }
    if let Some(dict) = arr.as_any().downcast_ref::<DictionaryArray<UInt16Type>>() {
        let keys = dict.keys();
        if keys.is_null(i) { return None; }
        return get_f32_vec(dict.values(), keys.value(i) as usize);
    }
    if let Some(dict) = arr.as_any().downcast_ref::<DictionaryArray<UInt64Type>>() {
        let keys = dict.keys();
        if keys.is_null(i) { return None; }
        return get_f32_vec(dict.values(), keys.value(i) as usize);
    }
    if let Some(dict) = arr.as_any().downcast_ref::<DictionaryArray<Int32Type>>() {
        let keys = dict.keys();
        if keys.is_null(i) { return None; }
        return get_f32_vec(dict.values(), keys.value(i) as usize);
    }
    if let Some(dict) = arr.as_any().downcast_ref::<DictionaryArray<Int64Type>>() {
        let keys = dict.keys();
        if keys.is_null(i) { return None; }
        return get_f32_vec(dict.values(), keys.value(i) as usize);
    }

    // Extraction helper for list values
    let extract_list_values = |values: ArrayRef| -> Option<Vec<f32>> {
        if let Some(f16s) = values.as_any().downcast_ref::<Float16Array>() {
            return Some(f16s.iter().map(|v| v.unwrap_or(half::f16::from_f32(0.0)).to_f32()).collect());
        }
        if let Some(f32s) = values.as_any().downcast_ref::<Float32Array>() {
            return Some(f32s.iter().map(|v| v.unwrap_or(0.0)).collect());
        }
        if let Some(f64s) = values.as_any().downcast_ref::<Float64Array>() {
            return Some(f64s.iter().map(|v| v.unwrap_or(0.0) as f32).collect());
        }
        None
    };

    // Try fixed size list
    if let Some(fsl) = arr.as_any().downcast_ref::<FixedSizeListArray>() {
        return extract_list_values(fsl.value(i));
    }
    // Try list
    if let Some(fsl) = arr.as_any().downcast_ref::<ListArray>() {
        return extract_list_values(fsl.value(i));
    }
    // Try utf8 JSON parse
    if let Some(strs) = arr.as_any().downcast_ref::<StringArray>() {
        let js: std::result::Result<Vec<f32>, _> = serde_json::from_str(strs.value(i));
        if let Ok(vec) = js {
            return Some(vec);
        }
    }

    None
}

fn cosine_similarity(a: &[f32], b: &[f32]) -> f32 {
    let len = a.len().min(b.len());
    if len == 0 {
        return 0.0;
    }
    let mut dot = 0.0;
    let mut norm_a = 0.0;
    let mut norm_b = 0.0;
    for i in 0..len {
        let x = a[i];
        let y = b[i];
        dot += x * y;
        norm_a += x * x;
        norm_b += y * y;
    }
    if norm_a == 0.0 || norm_b == 0.0 {
        0.0
    } else {
        dot / (norm_a.sqrt() * norm_b.sqrt())
    }
}

#[derive(Debug)]
pub struct SimilarityUDF {
    signature: Signature,
}

impl SimilarityUDF {
    pub fn new() -> Self {
        Self {
            signature: Signature::any(2, Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for SimilarityUDF {
    fn as_any(&self) -> &dyn std::any::Any { self }
    fn name(&self) -> &str { "similarity" }
    fn signature(&self) -> &Signature { &self.signature }
    fn return_type(&self, _args: &[DataType]) -> Result<DataType> { Ok(DataType::Float32) }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let n = args.args.iter()
            .map(|a| match a {
                ColumnarValue::Array(arr) => arr.len(),
                ColumnarValue::Scalar(_) => 1,
            })
            .max()
            .unwrap_or(1);

        let a_arr = args.args[0].clone().into_array(n)?;
        let b_arr = args.args[1].clone().into_array(n)?;

        let mut builder = Float32Builder::with_capacity(n);
        for i in 0..n {
            let vec_a = get_f32_vec(&a_arr, i);
            let vec_b = get_f32_vec(&b_arr, i);
            match (vec_a, vec_b) {
                (Some(a), Some(b)) => {
                    builder.append_value(cosine_similarity(&a, &b));
                }
                _ => {
                    builder.append_null();
                }
            }
        }

        Ok(ColumnarValue::Array(Arc::new(builder.finish())))
    }
}

// ─── array_sum ───────────────────────────────────────────────────────────────

fn sum_array_ref(arr: &ArrayRef) -> Option<f64> {
    if let Some(f64s) = arr.as_any().downcast_ref::<Float64Array>() {
        return Some(f64s.iter().filter_map(|v| v).sum());
    }
    if let Some(f32s) = arr.as_any().downcast_ref::<Float32Array>() {
        return Some(f32s.iter().filter_map(|v| v).map(|v| v as f64).sum());
    }
    if let Some(f16s) = arr.as_any().downcast_ref::<Float16Array>() {
        return Some(f16s.iter().filter_map(|v| v).map(|v| v.to_f64()).sum());
    }
    None
}

/// `array_sum(list) → Float64`
///
/// Sum of all non-null elements in a `List<Float>` (Float16/32/64) or
/// `FixedSizeList<Float>`. Null list → null result; empty list → 0.0.
#[derive(Debug)]
pub struct ArraySumUDF {
    signature: Signature,
}

impl ArraySumUDF {
    pub fn new() -> Self {
        Self {
            signature: Signature::any(1, Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for ArraySumUDF {
    fn as_any(&self) -> &dyn std::any::Any { self }
    fn name(&self) -> &str { "array_sum" }
    fn signature(&self) -> &Signature { &self.signature }
    fn return_type(&self, _args: &[DataType]) -> Result<DataType> { Ok(DataType::Float64) }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let n = args.args.iter()
            .map(|a| match a {
                ColumnarValue::Array(arr) => arr.len(),
                ColumnarValue::Scalar(_) => 1,
            })
            .max()
            .unwrap_or(1);

        let arr = args.args[0].clone().into_array(n)?;
        let mut builder = Float64Builder::with_capacity(n);

        for i in 0..n {
            if arr.is_null(i) {
                builder.append_null();
                continue;
            }
            if let Some(list) = arr.as_any().downcast_ref::<ListArray>() {
                match sum_array_ref(&list.value(i)) {
                    Some(s) => builder.append_value(s),
                    None => builder.append_null(),
                }
            } else if let Some(list) = arr.as_any().downcast_ref::<FixedSizeListArray>() {
                match sum_array_ref(&list.value(i)) {
                    Some(s) => builder.append_value(s),
                    None => builder.append_null(),
                }
            } else {
                return Err(DataFusionError::Execution(
                    format!("array_sum: unsupported input type {:?}", arr.data_type()),
                ));
            }
        }

        Ok(ColumnarValue::Array(Arc::new(builder.finish())))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{Float32Builder, FixedSizeListBuilder, StringBuilder, Float32Array};

    #[test]
    fn test_cosine_similarity() {
        let a = vec![1.0, 0.0, 0.0];
        let b = vec![1.0, 0.0, 0.0];
        assert!((cosine_similarity(&a, &b) - 1.0).abs() < 1e-6);

        let a = vec![1.0, 0.0];
        let b = vec![0.0, 1.0];
        assert!((cosine_similarity(&a, &b) - 0.0).abs() < 1e-6);

        let a = vec![2.0, 3.0];
        let b = vec![4.0, 6.0];
        assert!((cosine_similarity(&a, &b) - 1.0).abs() < 1e-6);
    }

    #[test]
    fn test_array_sum_list_f64() {
        let udf = ArraySumUDF::new();

        // Row 0: [1.0, 2.0, 3.0] → 6.0
        // Row 1: null list → null
        // Row 2: [] → 0.0
        let mut builder = arrow::array::ListBuilder::new(Float64Builder::new());
        builder.values().append_value(1.0);
        builder.values().append_value(2.0);
        builder.values().append_value(3.0);
        builder.append(true);
        builder.append(false); // null row
        builder.append(true);  // empty list
        let arr = Arc::new(builder.finish()) as ArrayRef;

        let args = ScalarFunctionArgs {
            args: vec![ColumnarValue::Array(arr)],
            number_rows: 3,
            return_type: &DataType::Float64,
        };
        let result = udf.invoke_with_args(args).unwrap();
        let ColumnarValue::Array(out) = result else { panic!("expected array") };
        let out = out.as_any().downcast_ref::<Float64Array>().unwrap();

        assert!((out.value(0) - 6.0).abs() < 1e-9);
        assert!(out.is_null(1));
        assert!((out.value(2) - 0.0).abs() < 1e-9);
    }

    #[test]
    fn test_array_sum_fixed_size_list_f32() {
        let udf = ArraySumUDF::new();

        let mut list_builder = FixedSizeListBuilder::new(Float32Builder::new(), 3);
        list_builder.values().append_value(1.0);
        list_builder.values().append_value(2.0);
        list_builder.values().append_value(3.0);
        list_builder.append(true);
        let arr = Arc::new(list_builder.finish()) as ArrayRef;

        let args = ScalarFunctionArgs {
            args: vec![ColumnarValue::Array(arr)],
            number_rows: 1,
            return_type: &DataType::Float64,
        };
        let result = udf.invoke_with_args(args).unwrap();
        let ColumnarValue::Array(out) = result else { panic!("expected array") };
        let out = out.as_any().downcast_ref::<Float64Array>().unwrap();
        assert!((out.value(0) - 6.0).abs() < 1e-6);
    }

    #[test]
    fn test_similarity_udf_json_target() {
        // Test UDF directly via invoke_with_args
        let udf = SimilarityUDF::new();

        // 1. Array A: Native List [1.0, 2.0]
        let mut list_builder = FixedSizeListBuilder::new(Float32Builder::new(), 2);
        list_builder.values().append_value(1.0);
        list_builder.values().append_value(2.0);
        list_builder.append(true);
        let arr_a = Arc::new(list_builder.finish()) as ArrayRef;

        // 2. Array B: JSON Target "[1.0, 2.0]"
        let mut str_builder = StringBuilder::new();
        str_builder.append_value("[1.0, 2.0]");
        let arr_b = Arc::new(str_builder.finish()) as ArrayRef;

        let args = ScalarFunctionArgs {
            args: vec![ColumnarValue::Array(arr_a), ColumnarValue::Array(arr_b)],
            number_rows: 1,
            return_type: &DataType::Float32,
        };

        let result = udf.invoke_with_args(args).unwrap();
        if let ColumnarValue::Array(res_arr) = result {
            let res_f32 = res_arr.as_any().downcast_ref::<Float32Array>().unwrap();
            assert!((res_f32.value(0) - 1.0).abs() < 1e-6);
        } else {
            panic!("Expected array");
        }
    }
}
