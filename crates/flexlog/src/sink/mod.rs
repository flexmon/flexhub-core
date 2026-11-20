//! Sink layer — GCS output and FlexStream gRPC forwarding.
//!
//! Supports two modes:
//! - `gcs`: Write SHD3 shards directly to GCS or local filesystem
//! - `flexstream`: Ship Arrow batches to a remote FlexStream instance via gRPC

pub mod gcs;
pub mod flexstream;
