//! FlexStream — purpose-built stateful Kafka-to-*Flex processing engine.
//!
//! Consumes Kafka topics, applies columnar transforms (flatten, LAG deltas,
//! window aggregation), and produces *Flex binary output to GCS for direct
//! consumption by downstream query engines.
//!
//! This binary is a thin wrapper around [`flexstream::cli::run`]. Overlay
//! binaries that add custom stages register them (via
//! `flexstream::engine::stage::register_stage_factory`) and then call the same
//! entrypoint.

// jemalloc returns freed pages to the OS via background threads, preventing the
// RSS growth caused by glibc's free-list accumulation under high allocation pressure
// (e.g. per-row Avro Record construction in the loopback publisher).
#[global_allocator]
static ALLOC: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

#[tokio::main(flavor = "multi_thread")]
async fn main() -> anyhow::Result<()> {
    flexstream::cli::run().await
}
