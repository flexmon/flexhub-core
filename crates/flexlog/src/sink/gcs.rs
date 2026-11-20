//! GCS / local filesystem output writer.
//!
//! Wraps `object_store` for transparent GCS and local filesystem writes.
//! Same pattern as FlexStream's `gcs_writer.rs`.

use anyhow::{Context, Result};
use bytes::Bytes;
use object_store::gcp::GoogleCloudStorageBuilder;
use object_store::local::LocalFileSystem;
use object_store::path::Path as ObjectPath;
use object_store::ObjectStore;
use std::sync::Arc;
use tracing::{debug, info};

/// Writer for LogFlex shard output (GCS or local filesystem).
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
                let cwd = std::env::current_dir().context("Failed to get CWD")?;
                cwd.join(output_path)
            } else {
                std::path::PathBuf::from(output_path)
            };
            std::fs::create_dir_all(&abs_path)
                .context(format!("Failed to create output directory: {:?}", abs_path))?;

            let store = LocalFileSystem::new_with_prefix(&abs_path)
                .context("Failed to build local filesystem writer")?;
            info!(path = %abs_path.display(), "Local filesystem writer initialized");
            Ok(Self {
                store: Arc::new(store),
                base_path: String::new(),
            })
        }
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
            .context(format!("Failed to write to {}", full_path))?;

        debug!(path = %full_path, size, "Written to output");
        Ok(())
    }

    /// Check if a path exists.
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

    /// Write `<pipeline>.manifest.json` unless it already exists.
    ///
    /// Returns `true` when this call created the manifest. An existing object
    /// is never overwritten. FlexDB skips a table whose folder has no
    /// manifest, so every writer that produces shards must call this.
    pub async fn ensure_manifest(
        &self,
        pipeline: &str,
        description: &str,
        window_interval_secs: u64,
    ) -> Result<bool> {
        let file = crate::shard::manifest_filename(pipeline);
        if self.exists(&file).await? {
            return Ok(false);
        }
        let manifest =
            crate::shard::LogFlexManifest::new(pipeline, description, window_interval_secs);
        self.write(&file, Bytes::from(manifest.to_json()?))
            .await
            .context("Failed to write manifest")?;
        Ok(true)
    }

    /// Read bytes from a path.
    pub async fn read_bytes(&self, relative_path: &str) -> Result<Bytes> {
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

        Ok(bytes)
    }
}

/// Parse a GCS URL into (bucket, prefix).
fn parse_gcs_url(url: &str) -> Result<(String, String)> {
    let stripped = url.strip_prefix("gs://").context("Not a gs:// URL")?;
    let slash = stripped.find('/').unwrap_or(stripped.len());
    let bucket = stripped[..slash].to_string();
    let prefix = if slash < stripped.len() {
        stripped[slash + 1..].trim_end_matches('/').to_string()
    } else {
        String::new()
    };
    Ok((bucket, prefix))
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    #[tokio::test]
    async fn test_local_write_and_read() {
        let tmpdir = TempDir::new().unwrap();
        let writer = GcsWriter::new(tmpdir.path().to_str().unwrap()).await.unwrap();

        let data = Bytes::from("test shard data");
        writer.write("test-w1000.shd4", data.clone()).await.unwrap();

        // Verify file exists
        assert!(writer.exists("test-w1000.shd4").await.unwrap());
        assert!(!writer.exists("nonexistent.shd4").await.unwrap());

        // Read back
        let read_data = writer.read_bytes("test-w1000.shd4").await.unwrap();
        assert_eq!(read_data, data);
    }

    #[tokio::test]
    async fn test_local_write_shard_and_manifest() {
        let tmpdir = TempDir::new().unwrap();
        let writer = GcsWriter::new(tmpdir.path().to_str().unwrap()).await.unwrap();

        // Write a shard
        let shard_data = Bytes::from(vec![0u8; 1024]);
        writer.write("pipeline-w1712160000.shd4", shard_data).await.unwrap();

        // Write a manifest
        let manifest = r#"{"format": "logflex-streaming", "version": 1}"#;
        writer.write("pipeline.manifest.json", Bytes::from(manifest)).await.unwrap();

        // Both should exist
        assert!(writer.exists("pipeline-w1712160000.shd4").await.unwrap());
        assert!(writer.exists("pipeline.manifest.json").await.unwrap());
    }

    #[tokio::test]
    async fn test_ensure_manifest_writes_once_and_never_overwrites() {
        let tmpdir = TempDir::new().unwrap();
        let writer = GcsWriter::new(tmpdir.path().to_str().unwrap()).await.unwrap();

        assert!(writer.ensure_manifest("p1", "", 60).await.unwrap());
        let first = writer.read_bytes("p1.manifest.json").await.unwrap();
        let parsed: serde_json::Value = serde_json::from_slice(&first).unwrap();
        assert_eq!(parsed["format"], "logflex-streaming");
        assert_eq!(parsed["pipeline"], "p1");
        assert_eq!(parsed["live"]["epochInterval"], 60);

        // A second call leaves the existing object untouched.
        assert!(!writer.ensure_manifest("p1", "different", 300).await.unwrap());
        assert_eq!(writer.read_bytes("p1.manifest.json").await.unwrap(), first);
    }

    #[test]
    fn test_parse_gcs_url() {
        let (bucket, prefix) = parse_gcs_url("gs://my-bucket/path/to/logs/").unwrap();
        assert_eq!(bucket, "my-bucket");
        assert_eq!(prefix, "path/to/logs");
    }

    #[test]
    fn test_parse_gcs_url_no_prefix() {
        let (bucket, prefix) = parse_gcs_url("gs://my-bucket").unwrap();
        assert_eq!(bucket, "my-bucket");
        assert_eq!(prefix, "");
    }
}
