//! MFB decoder — re-exports from flex-format shared library.
//!
//! Thin wrapper that delegates to flex_format::encode::decode_mfb_to_batch.
//! The decode_mfb_with_names variant performs a post-decode column projection.

use anyhow::{Context, Result};
use arrow::record_batch::RecordBatch;

/// Decode a raw MFB buffer into an Arrow RecordBatch.
pub fn decode_mfb(data: &[u8]) -> Result<RecordBatch> {
    flex_format::encode::decode_mfb_to_batch(data)
}

/// Decode with optional column name projection.
///
/// If `column_names` is non-empty, only those columns are returned.
pub fn decode_mfb_with_names(
    data: &[u8],
    column_names: &[String],
    _decompress: bool, // Ignored: SHD2 handles internal gzip
) -> Result<RecordBatch> {
    let batch = flex_format::encode::decode_mfb_to_batch(data)?;

    if column_names.is_empty() {
        return Ok(batch);
    }

    // Project to requested columns
    let schema = batch.schema();
    let indices: Vec<usize> = column_names
        .iter()
        .filter_map(|name| schema.index_of(name).ok())
        .collect();

    batch.project(&indices)
        .context("Column projection failed")
}
