//! FlexLog — AI-native log collection agent.
//!
//! Captures logs from syslog, container stdout/stderr, and custom sources.
//! Structures them into Arrow columnar batches, applies edge processing
//! (parse, dedup, dictionary-encode), and writes LogFlex SHD3 shards
//! directly to GCS or ships to a remote FlexStream instance via gRPC.

pub mod reader;
pub mod parser;
pub mod batch;
pub mod bloom;
pub mod metrics;
pub mod shard;
pub mod sink;
pub mod wal;
pub mod config;
pub mod pipeline;
pub mod proto;
pub mod receiver;
pub mod diagnostic;
pub mod embed;
pub mod rca;
pub mod telemetry;
pub mod forensics;
pub mod agent;

