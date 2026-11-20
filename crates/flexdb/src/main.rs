//! FlexDB — Native Rust SQL query engine for *Flex binary formats.
//!
//! This binary really is thin now: the entire startup path lives in
//! [`flexdb::cli::run`] so that a downstream crate wrapping FlexDB with its own
//! UDFs runs the identical code, instead of maintaining a copy of it.
//!
//! Production-grade architecture:
//! - YAML-based dataset catalog (configurable, live-reloadable)
//! - Shared SessionContext with all tables pre-registered
//! - Query concurrency limiter (tokio Semaphore)
//! - Health/readiness endpoints
//! - Graceful shutdown with SIGTERM/SIGINT handling
//! - POST /catalog/reload for live catalog refresh

use anyhow::Result;

#[tokio::main]
async fn main() -> Result<()> {
    flexdb::cli::run().await
}
