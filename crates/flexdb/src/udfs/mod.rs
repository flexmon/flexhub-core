//! UDF registration for the DataFusion session.
//!
//! Every `SessionContext` flexdb builds goes through [`register_all_udfs`], so
//! the HTTP server, the REPL and the per-view scoped contexts all expose the
//! same function set. Add a builtin by registering it there; add one from
//! outside this crate via [`register_udf_provider`].

pub mod datetime;
pub mod json;

use std::sync::OnceLock;

use datafusion::prelude::SessionContext;

pub use datetime::register_datetime_udfs;
pub use json::register_json_udfs;

/// Installs additional UDFs into a freshly-built session.
type UdfProvider = Box<dyn Fn(&SessionContext) + Send + Sync>;

static UDF_PROVIDER: OnceLock<UdfProvider> = OnceLock::new();

/// Register a provider that installs extra UDFs into every `SessionContext`
/// flexdb builds — the runtime seam for functions that cannot live in this
/// crate. First write wins: later calls are ignored and return `false`.
///
/// Call once at process start, before the catalog is built. Sessions created
/// earlier (there are none in normal startup) will not see the provider.
///
/// The `flexdb` binary is a thin shell over this library, so a provider
/// registered here is the one every session in the process sees — the server's,
/// the REPL's, and the per-view scoped ones. To ship extra UDFs, depend on
/// `flexdb`, call this, then drive the server with [`crate::AppState`] and
/// [`crate::api`]; see `src/main.rs` for the shape.
// Nothing in this crate calls it — that is the point of a seam.
pub fn register_udf_provider<F>(f: F) -> bool
where
    F: Fn(&SessionContext) + Send + Sync + 'static,
{
    UDF_PROVIDER.set(Box::new(f)).is_ok()
}

/// Register the builtin UDFs, then any provider installed via
/// [`register_udf_provider`].
pub fn register_all_udfs(ctx: &SessionContext) {
    crate::spatial::register_spatial_udfs(ctx);
    crate::math::register_math_udfs(ctx);
    register_datetime_udfs(ctx);
    register_json_udfs(ctx);

    if let Some(provider) = UDF_PROVIDER.get() {
        tracing::info!("Installing out-of-tree UDFs from registered provider");
        provider(ctx);
    }
}
