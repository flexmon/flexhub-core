//! LogFlex UDFs for FlexDB.
//!
//! Extends DataFusion with log-specific SQL functions:
//! - `recompose()` — reconstruct original raw log line from structured columns
//! - `log_contains()` — dictionary-optimized substring search

pub mod recompose_udf;
pub mod log_contains_udf;
pub mod similarity_udf;

use datafusion::prelude::SessionContext;

/// Register all LogFlex UDFs into a DataFusion session.
pub fn register_log_udfs(ctx: &SessionContext) {
    recompose_udf::register(ctx);
    log_contains_udf::register(ctx);
    similarity_udf::register(ctx);

    tracing::info!("Registered LogFlex UDFs (recompose, log_contains, similarity)");
}
