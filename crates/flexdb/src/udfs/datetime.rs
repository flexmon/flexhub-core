//! DateTime UDFs for FlexDB
//!
//! Provides NOW() function that returns current UTC timestamp

use datafusion::arrow::datatypes::{DataType, TimeUnit};
use datafusion::common::{internal_err, Result as DFResult};
use datafusion::logical_expr::simplify::{ExprSimplifyResult, SimplifyInfo};
use datafusion::logical_expr::{Expr, ScalarFunctionArgs, ScalarUDF, Volatility};
use datafusion::physical_plan::ColumnarValue;
use datafusion::prelude::SessionContext;
use datafusion::scalar::ScalarValue;

/// Register all datetime UDFs
pub fn register_datetime_udfs(ctx: &SessionContext) {
    let udf = now_udf();
    tracing::info!("Registering NOW() UDF override");
    ctx.register_udf(udf);
    tracing::info!("NOW() UDF registered successfully");
}

/// NOW() - returns current UTC timestamp
fn now_udf() -> ScalarUDF {
    ScalarUDF::from(NowFunction {})
}

/// NOW() is **Stable**, not Volatile: it returns one value for the whole query —
/// the query's start time — which is what SQL requires.
///
/// Stability is what makes time-scoped queries prune. The optimizer folds a
/// Stable call to a literal through [`simplify`](Self::simplify), so
/// `_epoch_start >= now() - INTERVAL '5 minutes'` becomes a constant comparison
/// that DataFusion pushes into the table scan, where `epoch_pruning` turns it
/// into a shard range. A Volatile NOW() is never folded, the filter never
/// reaches the scan, and every query reads every shard.
///
/// `invoke` deliberately errors, as DataFusion's built-in `now()` does. The
/// optimizer's constant evaluator runs before `simplify` and folds any
/// non-Volatile function by invoking it; a working `invoke` would be called once
/// per NOW() in the query, each returning a different wall-clock time
/// (`now() = now()` would be false). Erroring defers folding to `simplify`,
/// which yields one timestamp per query.
#[derive(Debug)]
struct NowFunction {}

impl datafusion::logical_expr::ScalarUDFImpl for NowFunction {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    fn name(&self) -> &str {
        "now"
    }

    fn signature(&self) -> &datafusion::logical_expr::Signature {
        use std::sync::OnceLock;
        use datafusion::logical_expr::Signature;

        static SIGNATURE: OnceLock<Signature> = OnceLock::new();
        SIGNATURE.get_or_init(|| {
            Signature::exact(vec![], Volatility::Stable)
        })
    }

    fn return_type(&self, _args: &[DataType]) -> DFResult<DataType> {
        Ok(DataType::Timestamp(TimeUnit::Nanosecond, Some("+00:00".into())))
    }

    /// Fold NOW() to the query start time at planning — the same timestamp for
    /// every NOW() in the query (DataFusion's built-in `now()` does the same).
    fn simplify(&self, _args: Vec<Expr>, info: &dyn SimplifyInfo) -> DFResult<ExprSimplifyResult> {
        let now_nanos = info
            .execution_props()
            .query_execution_start_time
            .timestamp_nanos_opt();
        Ok(ExprSimplifyResult::Simplified(Expr::Literal(
            ScalarValue::TimestampNanosecond(now_nanos, Some("+00:00".into())),
        )))
    }

    fn invoke_with_args(&self, _args: ScalarFunctionArgs) -> DFResult<ColumnarValue> {
        internal_err!("now() must be folded by simplify() at planning; it is never invoked")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::logical_expr::ScalarUDFImpl;

    fn ctx() -> SessionContext {
        let ctx = SessionContext::new();
        register_datetime_udfs(&ctx);
        ctx
    }

    #[test]
    fn now_is_stable() {
        assert_eq!(NowFunction {}.signature().volatility, Volatility::Stable);
    }

    /// The optimized plan must hold a literal, not a NOW() call — otherwise the
    /// filter cannot be pushed into the scan and no shard is pruned.
    #[tokio::test]
    async fn now_folds_to_literal_in_optimized_plan() {
        let plan = ctx()
            .sql("SELECT now() - INTERVAL '5 minutes' AS t")
            .await
            .unwrap()
            .into_optimized_plan()
            .unwrap();
        let shown = format!("{}", plan.display_indent());
        assert!(!shown.contains("now("), "now() was not folded:\n{shown}");
    }

    /// Every NOW() in one query returns the same timestamp.
    #[tokio::test]
    async fn now_is_constant_within_a_query() {
        let batches = ctx()
            .sql("SELECT now() = now() AS same")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let same = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<datafusion::arrow::array::BooleanArray>()
            .unwrap()
            .value(0);
        assert!(same);
    }

    /// The folded value is the current time, not a stale or zero timestamp.
    #[tokio::test]
    async fn now_returns_current_time() {
        let before = chrono::Utc::now().timestamp();
        let batches = ctx()
            .sql("SELECT CAST(EXTRACT(EPOCH FROM now()) AS BIGINT) AS s")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let s = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<datafusion::arrow::array::Int64Array>()
            .unwrap()
            .value(0);
        let after = chrono::Utc::now().timestamp();
        assert!(s >= before - 1 && s <= after + 1, "now()={s}, expected {before}..={after}");
    }
}
