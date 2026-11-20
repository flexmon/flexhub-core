//! \`similarity()\` SQL UDF — Zero-copy Cosine Similarity for \`DictListFloat16\` embeddings.
//!
//! Signature:
//!   similarity(embedding_col, target_vector_json_string) → Float32
//!
//! Because our embeddings are \`Dictionary(UInt32, FixedSizeList(Float16, 384))\`,
//! we optimize by compiling the cosine similarity against the unique dictionary
//! values exactly ONCE per unique template, then mapping those results back out to the
//! millions of rows via the dictionary indices.

use std::sync::Arc;

use arrow::array::*;
use arrow::datatypes::{DataType, Field};
use datafusion::common::Result;
use datafusion::logical_expr::{
    ColumnarValue, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, TypeSignature,
    Volatility,
};
use datafusion::prelude::SessionContext;
use half::f16;

fn cosine_similarity_f16(a: &[f16], b: &[f32]) -> f32 {
    let mut dot = 0.0;
    let mut norm_a = 0.0;
    let mut norm_b = 0.0;

    for (v_a, v_b) in a.iter().zip(b.iter()) {
        let fa = v_a.to_f32();
        let fb = *v_b;
        dot += fa * fb;
        norm_a += fa * fa;
        norm_b += fb * fb;
    }

    if norm_a == 0.0 || norm_b == 0.0 {
        0.0
    } else {
        dot / (norm_a.sqrt() * norm_b.sqrt())
    }
}

/// Determine the output row count from a slice of ColumnarValues.
fn row_count(args: &[ColumnarValue]) -> usize {
    args.iter()
        .map(|a| match a {
            ColumnarValue::Array(arr) => arr.len(),
            ColumnarValue::Scalar(_) => 1,
        })
        .max()
        .unwrap_or(1)
}

// ─── Similarity UDF ───

#[derive(Debug)]
struct Similarity {
    signature: Signature,
}

impl Similarity {
    fn new() -> Self {
        Self {
            signature: Signature::one_of(
                vec![TypeSignature::Exact(vec![
                    DataType::Dictionary(
                        Box::new(DataType::UInt32),
                        Box::new(DataType::FixedSizeList(
                            Arc::new(Field::new("item", DataType::Float16, true)),
                            384,
                        )),
                    ),
                    DataType::Utf8,
                ])],
                Volatility::Immutable,
            ),
        }
    }
}

impl ScalarUDFImpl for Similarity {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    fn name(&self) -> &str {
        "similarity"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _args: &[DataType]) -> Result<DataType> {
        Ok(DataType::Float32)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let n = row_count(&args.args);

        // Parse target vector completely ONCE
        let target_scalar = match &args.args[1] {
            ColumnarValue::Scalar(datafusion::scalar::ScalarValue::Utf8(Some(s))) => s.clone(),
            _ => {
                return Err(datafusion::error::DataFusionError::Internal(
                    "similarity: target_vector must be a constant JSON float array string".into(),
                ))
            }
        };

        let target_vec: Vec<f32> = serde_json::from_str(&target_scalar).map_err(|e| {
            datafusion::error::DataFusionError::Internal(format!(
                "similarity: Invalid target vector JSON: {}",
                e
            ))
        })?;

        if target_vec.len() != 384 {
            return Err(datafusion::error::DataFusionError::Internal(
                "similarity: target_vector length must be exactly 384".into(),
            ));
        }

        let embedding_arr = args.args[0].clone().into_array(n)?;
        let mut builder = Float32Builder::with_capacity(n);

        if let Some(dict) = embedding_arr
            .as_any()
            .downcast_ref::<DictionaryArray<arrow::datatypes::UInt32Type>>()
        {
            if let Some(list) = dict.values().as_any().downcast_ref::<FixedSizeListArray>() {
                if let Some(f16_values) = list.values().as_any().downcast_ref::<Float16Array>() {
                    // COMPUTE ONCE PER TEMPLATE (Dictionary length) INSTEAD OF N-ROWS
                    let dict_len = list.len();
                    let mut template_scores = vec![0.0f32; dict_len];
                    let raw_f16_slice = f16_values.values();

                    for i in 0..dict_len {
                        if list.is_null(i) {
                            template_scores[i] = 0.0;
                            continue;
                        }
                        let start = i * 384;
                        let end = start + 384;
                        // Avoid bounds panic
                        if end <= raw_f16_slice.len() {
                            let slice = &raw_f16_slice[start..end];
                            template_scores[i] = cosine_similarity_f16(slice, &target_vec);
                        }
                    }

                    // MAP BACK TO MILLIONS OF ROWS IN O(1) ARRAY DEREFERENCES
                    let keys = dict.keys();
                    for i in 0..n {
                        if keys.is_null(i) {
                            builder.append_null();
                        } else {
                            let key = keys.value(i) as usize;
                            builder.append_value(template_scores[key]);
                        }
                    }

                    return Ok(ColumnarValue::Array(Arc::new(builder.finish())));
                }
            }
        }

        Err(datafusion::error::DataFusionError::Internal(
            "similarity: First argument MUST be DictListFloat16 embedding array".into(),
        ))
    }
}

/// Register the \`similarity\` UDF.
pub fn register(ctx: &SessionContext) {
    ctx.register_udf(ScalarUDF::from(Similarity::new()));
}
