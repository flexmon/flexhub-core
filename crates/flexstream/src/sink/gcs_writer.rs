//! Async writer for *Flex shard output.
//!
//! Supports both GCS (`gs://bucket/prefix`) and local filesystem paths
//! for development/testing. Auto-detects based on the URL prefix.

use anyhow::{Context, Result};
use bytes::Bytes;
use object_store::gcp::GoogleCloudStorageBuilder;
use object_store::local::LocalFileSystem;
use object_store::path::Path as ObjectPath;
use object_store::ObjectStore;
use std::sync::Arc;
use tracing::{debug, info};

/// Writer for *Flex shard output (GCS or local filesystem).
#[derive(Clone)]
pub struct GcsWriter {
    store: Arc<dyn ObjectStore>,
    base_path: String,
}

impl GcsWriter {
    /// Create a new writer.
    ///
    /// - `gs://bucket-name/prefix/` → GCS
    /// - `./output/` or `/abs/path/` → local filesystem
    pub async fn new(output_path: &str) -> Result<Self> {
        if output_path.starts_with("gs://") {
            // GCS mode
            let (bucket, prefix) = parse_gcs_url(output_path)?;
            let store = GoogleCloudStorageBuilder::new()
                .with_bucket_name(&bucket)
                .build()
                .context("Failed to build GCS client")?;
            info!(bucket = %bucket, prefix = %prefix, "GCS writer initialized");
            Ok(Self {
                store: Arc::new(store),
                base_path: prefix,
            })
        } else {
            // Local filesystem mode
            let abs_path = if output_path.starts_with("./") || output_path.starts_with("../") {
                let cwd = std::env::current_dir().context("Failed to get current directory")?;
                cwd.join(output_path)
            } else {
                std::path::PathBuf::from(output_path)
            };
            // Create the output directory if it doesn't exist
            std::fs::create_dir_all(&abs_path)
                .context(format!("Failed to create output directory: {:?}", abs_path))?;

            let store = LocalFileSystem::new_with_prefix(&abs_path)
                .context("Failed to build local filesystem writer")?;
            info!(path = %abs_path.display(), "Local filesystem writer initialized");
            Ok(Self {
                store: Arc::new(store),
                base_path: String::new(), // LocalFileSystem already has the prefix
            })
        }
    }

    /// Create the parent directory for a relative path (local filesystem mode only).
    /// No-op for GCS — GCS is a flat namespace and does not require directory creation.
    pub fn ensure_parent_dir(&self, relative_path: &str) -> Result<()> {
        if self.base_path.is_empty() {
            // Local filesystem mode: LocalFileSystem::put() does not create parent dirs.
            if let Some(parent) = std::path::Path::new(relative_path).parent() {
                if parent != std::path::Path::new("") {
                    std::fs::create_dir_all(parent)
                        .context(format!("Failed to create late output dir: {:?}", parent))?;
                }
            }
        }
        Ok(())
    }

    /// Write bytes to output.
    pub async fn write(&self, relative_path: &str, data: Bytes) -> Result<()> {
        let full_path = if self.base_path.is_empty() {
            relative_path.to_string()
        } else {
            format!("{}/{}", self.base_path, relative_path)
        };
        let object_path = ObjectPath::from(full_path.as_str());

        let size = data.len();
        self.store
            .put(&object_path, data.into())
            .await
            .context(format!("Failed to write output to {}", full_path))?;

        debug!(path = %full_path, size = size, "Written to output");
        Ok(())
    }

    /// Generate a shard filename.
    ///
    /// Format: `{pipeline}-w{window_start}.{ext}`
    /// All streaming outputs use a uniform naming convention:
    /// one file per epoch per table, deterministically addressable.
    pub fn shard_filename(
        pipeline: &str,
        _partition: i32,
        window_start: i64,
        _shard_idx: u32,
        extension: &str,
    ) -> String {
        format!(
            "{}-w{}.{}",
            pipeline, window_start, extension
        )
    }

    /// Generate a merged shard filename.
    /// Same format as shard_filename — kept for API compatibility.
    pub fn merged_filename(
        pipeline: &str,
        window_start: i64,
        _shard_idx: u32,
        extension: &str,
    ) -> String {
        format!(
            "{}-w{}.{}",
            pipeline, window_start, extension
        )
    }

    /// Generate a filename for late-arriving straggler data.
    /// Routes records arriving after the timeout bounds into a separate directory
    /// without destroying the primary temporal shard.
    pub fn late_filename(
        pipeline: &str,
        window_start: i64,
        extension: &str,
    ) -> String {
        format!(
            "{}-late/{}-w{}-late.{}",
            pipeline, pipeline, window_start, extension
        )
    }




    /// Check if a path exists (for idempotent writes / fencing).
    pub async fn exists(&self, relative_path: &str) -> Result<bool> {
        let full_path = if self.base_path.is_empty() {
            relative_path.to_string()
        } else {
            format!("{}/{}", self.base_path, relative_path)
        };
        let object_path = ObjectPath::from(full_path.as_str());

        match self.store.head(&object_path).await {
            Ok(_) => Ok(true),
            Err(object_store::Error::NotFound { .. }) => Ok(false),
            Err(e) => Err(e.into()),
        }
    }

    /// Write raw bytes to a path (for checkpoint state files).
    pub async fn write_bytes(&self, relative_path: &str, data: &[u8]) -> Result<()> {
        let full_path = if self.base_path.is_empty() {
            relative_path.to_string()
        } else {
            format!("{}/{}", self.base_path, relative_path)
        };
        let object_path = ObjectPath::from(full_path.as_str());
        let bytes = Bytes::copy_from_slice(data);

        self.store
            .put(&object_path, bytes.into())
            .await
            .context(format!("Failed to write to {}", full_path))?;

        debug!(path = %full_path, size = data.len(), "Written bytes to output");
        Ok(())
    }

    /// Read raw bytes from a path (for checkpoint restoration).
    pub async fn read_bytes(&self, relative_path: &str) -> Result<Vec<u8>> {
        let full_path = if self.base_path.is_empty() {
            relative_path.to_string()
        } else {
            format!("{}/{}", self.base_path, relative_path)
        };
        let object_path = ObjectPath::from(full_path.as_str());

        let result = self.store
            .get(&object_path)
            .await
            .context(format!("Failed to read from {}", full_path))?;

        let bytes = result.bytes().await
            .context(format!("Failed to read bytes from {}", full_path))?;

        debug!(path = %full_path, size = bytes.len(), "Read bytes from output");
        Ok(bytes.to_vec())
    }

    /// Delete a file from the store (for checkpoint cleanup).
    pub async fn delete(&self, relative_path: &str) -> Result<()> {
        let full_path = if self.base_path.is_empty() {
            relative_path.to_string()
        } else {
            format!("{}/{}", self.base_path, relative_path)
        };
        let object_path = ObjectPath::from(full_path.as_str());

        self.store
            .delete(&object_path)
            .await
            .context(format!("Failed to delete {}", full_path))?;

        debug!(path = %full_path, "Deleted from output");
        Ok(())
    }

    /// List files under a prefix (for checkpoint cleanup).
    /// Returns relative paths (without base_path prefix).
    pub async fn list_prefix(&self, prefix: &str) -> Result<Vec<String>> {
        use futures::TryStreamExt;

        let full_prefix = if self.base_path.is_empty() {
            prefix.to_string()
        } else {
            format!("{}/{}", self.base_path, prefix)
        };
        let list_prefix = ObjectPath::from(full_prefix.as_str());

        let mut paths = Vec::new();
        let mut stream = self.store.list(Some(&list_prefix));
        while let Some(meta) = stream.try_next().await? {
            let key = meta.location.to_string();
            // Return relative path (strip base_path if present)
            let relative = if !self.base_path.is_empty() && key.starts_with(&self.base_path) {
                key[self.base_path.len()..].trim_start_matches('/').to_string()
            } else {
                key
            };
            paths.push(relative);
        }
        Ok(paths)
    }
}

/// Parse a GCS URL into (bucket, prefix).
/// `gs://bucket-name/some/prefix` → ("bucket-name", "some/prefix")
fn parse_gcs_url(url: &str) -> Result<(String, String)> {
    let url = url.trim_end_matches('/');
    let stripped = url
        .strip_prefix("gs://")
        .ok_or_else(|| anyhow::anyhow!("GCS URL must start with gs://: {}", url))?;

    let (bucket, prefix) = match stripped.find('/') {
        Some(idx) => (stripped[..idx].to_string(), stripped[idx + 1..].to_string()),
        None => (stripped.to_string(), String::new()),
    };

    Ok((bucket, prefix))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_shard_filename_format() {
        let result = GcsWriter::shard_filename("test-pipeline", 0, 1774312860, 0, "shd3");
        assert_eq!(result, "test-pipeline-w1774312860.shd3");
    }

    #[test]
    fn test_shard_filename_multi_partition() {
        let result = GcsWriter::shard_filename("my-job", 3, 1774312920, 5, "shd3");
        assert_eq!(result, "my-job-w1774312920.shd3");
    }

    #[test]
    fn test_merged_filename_format() {
        let result = GcsWriter::merged_filename("test-pipeline", 1774312860, 0, "shd3");
        assert_eq!(result, "test-pipeline-w1774312860.shd3");
    }

    /// Regression: single-table pipeline (pipeline == table) must NOT produce
    /// a doubled prefix like `level1-ndr-flight-tracks-level1-ndr-flight-tracks-...`
    #[test]
    fn test_shard_filename_no_doubled_prefix() {
        let pipeline = "level1-ndr-flight-tracks";
        let table = "level1-ndr-flight-tracks";
        let prefix = if pipeline == table {
            pipeline.to_string()
        } else {
            format!("{}-{}", pipeline, table)
        };
        let result = GcsWriter::shard_filename(&prefix, 0, 1774312860, 0, "shd3");
        assert_eq!(
            result,
            "level1-ndr-flight-tracks-w1774312860.shd3",
            "Single-table pipeline should NOT have doubled prefix"
        );
        assert!(
            !result.contains("level1-ndr-flight-tracks-level1-ndr-flight-tracks"),
            "Filename '{}' must NOT contain doubled pipeline name", result
        );
    }

    /// Multi-table pipeline preserves both pipeline and table in the prefix.
    #[test]
    fn test_shard_filename_multi_table_preserves_both() {
        let pipeline = "level1-statpush-mmlb";
        let table = "flq";
        let prefix = if pipeline == table {
            pipeline.to_string()
        } else {
            format!("{}-{}", pipeline, table)
        };
        let result = GcsWriter::shard_filename(&prefix, 0, 1774312860, 0, "shd3");
        assert_eq!(
            result,
            "level1-statpush-mmlb-flq-w1774312860.shd3",
            "Multi-table pipeline should include both pipeline and table"
        );
    }

    #[test]
    fn test_parse_gcs_url() {
        let (bucket, prefix) = parse_gcs_url("gs://my-bucket/path/to/data").unwrap();
        assert_eq!(bucket, "my-bucket");
        assert_eq!(prefix, "path/to/data");
    }
}
