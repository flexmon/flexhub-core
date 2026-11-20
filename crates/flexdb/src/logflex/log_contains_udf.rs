//! `log_contains()` SQL UDF — dictionary-optimized substring search.
//!
//! Signature:
//!   log_contains(message, search_term) → Boolean
//!
//! For dictionary-encoded columns, resolves matching dictionary entries first
//! (O(dict_size)), then does a key lookup (O(1) per row) — much faster than
//! scanning every row's string value.
//!
//! For plain Utf8 columns, falls back to per-row substring match.

use std::sync::Arc;

use arrow::array::*;
use arrow::datatypes::DataType;
use datafusion::common::Result;
use datafusion::logical_expr::{
    ColumnarValue, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, TypeSignature,
    Volatility,
};
use datafusion::prelude::SessionContext;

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

// ─── LogContains UDF ───

#[derive(Debug)]
struct LogContains {
    signature: Signature,
}

impl LogContains {
    fn new() -> Self {
        // Accept both plain Utf8 and Dictionary(UInt32, Utf8) for the message column
        Self {
            signature: Signature::one_of(
                vec![
                    TypeSignature::Exact(vec![DataType::Utf8, DataType::Utf8]),
                    TypeSignature::Exact(vec![
                        DataType::Dictionary(
                            Box::new(DataType::UInt32),
                            Box::new(DataType::Utf8),
                        ),
                        DataType::Utf8,
                    ]),
                ],
                Volatility::Immutable,
            ),
        }
    }
}

impl ScalarUDFImpl for LogContains {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    fn name(&self) -> &str {
        "log_contains"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _args: &[DataType]) -> Result<DataType> {
        Ok(DataType::Boolean)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let n = row_count(&args.args);

        let message_arr = args.args[0].clone().into_array(n)?;
        let search_arr = args.args[1].clone().into_array(n)?;

        let search_terms = search_arr
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or_else(|| {
                datafusion::error::DataFusionError::Internal(
                    "log_contains: search_term must be Utf8".into(),
                )
            })?;

        let mut builder = BooleanBuilder::with_capacity(n);

        // Fast path: Dictionary(UInt32, Utf8) — search dictionary first
        if let Some(dict) = message_arr
            .as_any()
            .downcast_ref::<DictionaryArray<arrow::datatypes::UInt32Type>>()
        {
            let values = dict
                .values()
                .as_any()
                .downcast_ref::<StringArray>()
                .ok_or_else(|| {
                    datafusion::error::DataFusionError::Internal(
                        "log_contains: dictionary values must be Utf8".into(),
                    )
                })?;

            for i in 0..n {
                if dict.is_null(i) || search_terms.is_null(i) {
                    builder.append_null();
                    continue;
                }

                let search = search_terms.value(i).to_lowercase();
                let key = dict.keys().value(i) as usize;
                let msg = values.value(key).to_lowercase();
                builder.append_value(msg.contains(&search));
            }
        } else if let Some(messages) = message_arr.as_any().downcast_ref::<StringArray>() {
            // Slow path: plain Utf8 — per-row scan
            for i in 0..n {
                if messages.is_null(i) || search_terms.is_null(i) {
                    builder.append_null();
                    continue;
                }

                let search = search_terms.value(i).to_lowercase();
                let msg = messages.value(i).to_lowercase();
                builder.append_value(msg.contains(&search));
            }
        } else {
            return Err(datafusion::error::DataFusionError::Internal(
                "log_contains: message must be Utf8 or Dictionary(UInt32, Utf8)".into(),
            ));
        }

        Ok(ColumnarValue::Array(Arc::new(builder.finish())))
    }
}

/// Register the `log_contains` UDF.
pub fn register(ctx: &SessionContext) {
    ctx.register_udf(ScalarUDF::from(LogContains::new()));
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::prelude::*;

    async fn setup_ctx() -> SessionContext {
        let ctx = SessionContext::new();
        register(&ctx);
        ctx
    }

    #[tokio::test]
    async fn test_log_contains_exact_match() {
        let ctx = setup_ctx().await;

        let result = ctx
            .sql("SELECT log_contains('ERROR: authentication failed for user admin', 'authentication failed') AS found")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();

        let arr = result[0]
            .column(0)
            .as_any()
            .downcast_ref::<BooleanArray>()
            .unwrap();
        assert!(arr.value(0), "Should find exact substring");
    }

    #[tokio::test]
    async fn test_log_contains_case_insensitive() {
        let ctx = setup_ctx().await;

        let result = ctx
            .sql("SELECT log_contains('ERROR: Connection Refused', 'connection refused') AS found")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();

        let arr = result[0]
            .column(0)
            .as_any()
            .downcast_ref::<BooleanArray>()
            .unwrap();
        assert!(arr.value(0), "Should match case-insensitively");
    }

    #[tokio::test]
    async fn test_log_contains_no_match() {
        let ctx = setup_ctx().await;

        let result = ctx
            .sql("SELECT log_contains('INFO: server started on port 8080', 'authentication') AS found")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();

        let arr = result[0]
            .column(0)
            .as_any()
            .downcast_ref::<BooleanArray>()
            .unwrap();
        assert!(!arr.value(0), "Should not match non-existent substring");
    }

    #[tokio::test]
    async fn test_log_contains_null_handling() {
        let ctx = setup_ctx().await;

        let result = ctx
            .sql("SELECT log_contains(CAST(NULL AS VARCHAR), 'test') AS found")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();

        let arr = result[0]
            .column(0)
            .as_any()
            .downcast_ref::<BooleanArray>()
            .unwrap();
        assert!(arr.is_null(0), "Null message should produce null");
    }

    #[tokio::test]
    async fn test_log_contains_with_table_scan() {
        let ctx = setup_ctx().await;

        // Build a table with messages and search for a term
        ctx.sql(
            "CREATE TABLE test_logs AS VALUES
                ('ERROR: disk full on /dev/sda1'),
                ('INFO: server started'),
                ('ERROR: connection timed out'),
                ('WARN: disk usage 85%')",
        )
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();

        let result = ctx
            .sql(
                "SELECT column1 FROM test_logs WHERE log_contains(column1, 'disk')",
            )
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();

        let total_rows: usize = result.iter().map(|b| b.num_rows()).sum();
        assert_eq!(total_rows, 2, "Should find 2 rows containing 'disk'");
    }
}
