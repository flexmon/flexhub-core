//! JSON extraction UDF for FlexDB.
//!
//! `json_extract(json_text, key) -> Utf8`
//!
//! Returns the top-level `key` from a JSON-object string. String values are
//! returned as-is; non-string values (numbers, bools, nested objects/arrays) are
//! returned as their compact JSON text. Returns NULL when the input is NULL, is
//! not a JSON object, fails to parse, or the key is absent.
//!
//! Accepts `Utf8`, `LargeUtf8`, or dictionary-encoded string inputs (the arg is
//! cast to `Utf8` first) — so it works directly on `config_json`-style columns.

use std::any::Any;
use std::sync::{Arc, OnceLock};

use datafusion::arrow::array::{Array, ArrayRef, StringArray, StringBuilder};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::DataType;
use datafusion::common::Result as DFResult;
use datafusion::logical_expr::{ScalarUDF, ScalarUDFImpl, Signature, Volatility};
use datafusion::physical_plan::ColumnarValue;
use datafusion::prelude::SessionContext;

/// Register all JSON UDFs.
pub fn register_json_udfs(ctx: &SessionContext) {
    ctx.register_udf(ScalarUDF::from(JsonExtract {}));
    tracing::info!("json_extract() UDF registered");
}

#[derive(Debug)]
struct JsonExtract {}

impl ScalarUDFImpl for JsonExtract {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn name(&self) -> &str {
        "json_extract"
    }

    fn signature(&self) -> &Signature {
        static SIGNATURE: OnceLock<Signature> = OnceLock::new();
        // Accept any two arg types; we cast to Utf8 internally so dictionary /
        // large-string inputs work without the planner rejecting them.
        SIGNATURE.get_or_init(|| Signature::any(2, Volatility::Immutable))
    }

    fn return_type(&self, _args: &[DataType]) -> DFResult<DataType> {
        Ok(DataType::Utf8)
    }

    fn invoke(&self, args: &[ColumnarValue]) -> DFResult<ColumnarValue> {
        // Materialize both args to equal-length arrays, cast to Utf8.
        let arrays = ColumnarValue::values_to_arrays(args)?;
        let json_arr = cast(&arrays[0], &DataType::Utf8)?;
        let key_arr = cast(&arrays[1], &DataType::Utf8)?;
        let json_arr = json_arr.as_any().downcast_ref::<StringArray>().unwrap();
        let key_arr = key_arr.as_any().downcast_ref::<StringArray>().unwrap();

        let mut out = StringBuilder::new();
        for i in 0..json_arr.len() {
            if json_arr.is_null(i) || key_arr.is_null(i) {
                out.append_null();
                continue;
            }
            let key = key_arr.value(i);
            match serde_json::from_str::<serde_json::Value>(json_arr.value(i)) {
                Ok(serde_json::Value::Object(map)) => match map.get(key) {
                    Some(serde_json::Value::String(s)) => out.append_value(s),
                    Some(serde_json::Value::Null) | None => out.append_null(),
                    Some(v) => out.append_value(v.to_string()),
                },
                _ => out.append_null(),
            }
        }
        Ok(ColumnarValue::Array(Arc::new(out.finish()) as ArrayRef))
    }
}
