//! Manifest engine — file discovery + filename-based partition pruning.
//!
//! Reads file listings from GCS or local directories and extracts
//! epoch timestamps from filenames (e.g., `...-w1773671580.shd4`).
//! Time-range filtering is O(N) on filenames — no data is read.

use std::sync::Arc;
use object_store::ObjectStore;
use object_store::path::Path as StorePath;
use regex::Regex;

/// Detected Flex format type.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FlexFormat {
    /// Shard files (SHD4, the universal container for MFB, GFB, H3F, DGF).
    Shard,
}

/// A single file entry in a Flex dataset.
#[derive(Debug, Clone)]
pub struct FlexFileEntry {
    pub path: String,
    pub win_start: Option<u64>,
    pub shard_id: Option<u32>,
    pub size_bytes: u64,
}

/// Query cost estimate — computed from manifest without reading data.
#[derive(Debug, Clone)]
pub struct QueryEstimate {
    pub file_count: usize,
    pub total_bytes: u64,
    pub est_memory_bytes: u64,
    pub time_span: Option<(u64, u64)>,
}

impl std::fmt::Display for QueryEstimate {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let gb = self.total_bytes as f64 / 1_073_741_824.0;
        let mem_gb = self.est_memory_bytes as f64 / 1_073_741_824.0;
        write!(
            f,
            "QueryEstimate: {} files, {:.1} GB compressed, ~{:.1} GB memory",
            self.file_count, gb, mem_gb,
        )?;
        if let Some((min, max)) = self.time_span {
            write!(f, ", span: {} → {}", min, max)?;
        }
        Ok(())
    }
}

/// Discovered Flex dataset manifest.
#[derive(Debug, Clone)]
pub struct FlexManifest {
    pub path: String,
    pub format: FlexFormat,
    pub files: Vec<FlexFileEntry>,
    pub time_span: Option<(u64, u64)>,
    pub total_bytes: u64,
}

impl FlexManifest {
    /// Discover files in a GCS or local directory.
    pub async fn discover(path: &str, store: Arc<dyn ObjectStore>, prefix: &StorePath) -> anyhow::Result<Self> {
        let mut files = Vec::new();
        // Match -w{epoch} with optional -s{shard} suffix
        let epoch_re = Regex::new(r"-w(\d+)(?:-s(\d+))?\.")?;

        // FAST PATH: If the path is an exact shard file, just HEAD it.
        let is_exact_file = path.ends_with(".shd3") || path.ends_with(".shd4") || path.ends_with(".shard");
        if is_exact_file {
            if let Ok(meta) = store.head(prefix).await {
                let file_path = meta.location.to_string();
                let (win_start, shard_id) = if let Some(caps) = epoch_re.captures(&file_path) {
                    let ws: u64 = caps[1].parse().unwrap_or(0);
                    let sid: u32 = caps.get(2).map(|m| m.as_str().parse().unwrap_or(0)).unwrap_or(0);
                    (Some(ws), Some(sid))
                } else {
                    (None, None)
                };
                files.push(FlexFileEntry {
                    path: file_path,
                    win_start,
                    shard_id,
                    size_bytes: meta.size as u64,
                });
            }
        } else {
            // DIRECTORY PATH: List all objects under the prefix
            let mut list_stream = store.list(Some(prefix));
            use futures::StreamExt;
            while let Some(meta) = list_stream.next().await {
                let meta = meta?;
                let file_path = meta.location.to_string();

                let is_data = file_path.ends_with(".shd3") || file_path.ends_with(".shd4") || file_path.ends_with(".shard");
                if !is_data {
                    continue;
                }

                let (win_start, shard_id) = if let Some(caps) = epoch_re.captures(&file_path) {
                    let ws: u64 = caps[1].parse().unwrap_or(0);
                    let sid: u32 = caps.get(2).map(|m| m.as_str().parse().unwrap_or(0)).unwrap_or(0);
                    (Some(ws), Some(sid))
                } else {
                    (None, None)
                };

                files.push(FlexFileEntry {
                    path: file_path,
                    win_start,
                    shard_id,
                    size_bytes: meta.size as u64,
                });
            }
        }

        // Sort by window timestamp for consistent ordering
        files.sort_by_key(|f| (f.win_start, f.shard_id));

        let total_bytes: u64 = files.iter().map(|f| f.size_bytes).sum();
        let time_span = if files.iter().any(|f| f.win_start.is_some()) {
            let min = files.iter().filter_map(|f| f.win_start).min().unwrap_or(0);
            let max = files.iter().filter_map(|f| f.win_start).max().unwrap_or(0);
            Some((min, max))
        } else {
            None
        };

        Ok(FlexManifest {
            path: path.to_string(),
            format: FlexFormat::Shard,
            files,
            time_span,
            total_bytes,
        })
    }

    /// Prune file list to only files within [start_epoch, end_epoch).
    /// This is FREE — pure filename math, no data is read.
    pub fn time_range(&self, start_epoch: u64, end_epoch: u64) -> FlexManifest {
        let files: Vec<FlexFileEntry> = self.files.iter()
            .filter(|f| {
                match f.win_start {
                    Some(ws) => ws >= start_epoch && ws < end_epoch,
                    None => true, // Keep files without timestamps (e.g., base files)
                }
            })
            .cloned()
            .collect();

        let total_bytes: u64 = files.iter().map(|f| f.size_bytes).sum();
        let time_span = if files.iter().any(|f| f.win_start.is_some()) {
            let min = files.iter().filter_map(|f| f.win_start).min().unwrap_or(0);
            let max = files.iter().filter_map(|f| f.win_start).max().unwrap_or(0);
            Some((min, max))
        } else {
            None
        };

        FlexManifest {
            path: self.path.clone(),
            format: self.format,
            files,
            time_span,
            total_bytes,
        }
    }

    /// Compute a query estimate without reading any data.
    pub fn estimate(&self) -> QueryEstimate {
        QueryEstimate {
            file_count: self.files.len(),
            total_bytes: self.total_bytes,
            est_memory_bytes: self.total_bytes * 4, // ~4× decompression ratio
            time_span: self.time_span,
        }
    }
}

/// Parse an ISO date string or epoch seconds into a Unix timestamp.
pub fn parse_timestamp(s: &str) -> anyhow::Result<u64> {
    // Try epoch seconds first
    if let Ok(ts) = s.parse::<u64>() {
        return Ok(ts);
    }
    // Try ISO 8601 date/datetime
    if s.len() == 10 {
        // "2026-03-15" → midnight UTC
        let parts: Vec<&str> = s.split('-').collect();
        if parts.len() == 3 {
            let y: i64 = parts[0].parse()?;
            let m: i64 = parts[1].parse()?;
            let d: i64 = parts[2].parse()?;
            let days = days_from_civil(y, m, d);
            return Ok((days * 86400) as u64);
        }
    }
    anyhow::bail!("Cannot parse timestamp: '{}'. Use epoch seconds or YYYY-MM-DD.", s)
}

/// Days from civil date (algorithm from Howard Hinnant).
fn days_from_civil(y: i64, m: i64, d: i64) -> i64 {
    let y = if m <= 2 { y - 1 } else { y };
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = (y - era * 400) as u64;
    let m = if m > 2 { m - 3 } else { m + 9 } as u64;
    let doy = (153 * m + 2) / 5 + d as u64 - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146097 + doe as i64 - 719468
}

/// Build an ObjectStore from a path string.
pub fn build_object_store(path: &str) -> anyhow::Result<(Arc<dyn ObjectStore>, StorePath)> {
    if path.starts_with("gs://") {
        let without_scheme = &path[5..];
        let parts: Vec<&str> = without_scheme.splitn(2, '/').collect();
        let bucket = parts[0];
        let prefix = if parts.len() > 1 { parts[1] } else { "" };

        let gcs = object_store::gcp::GoogleCloudStorageBuilder::new()
            .with_bucket_name(bucket)
            .build()?;
        Ok((Arc::new(gcs), StorePath::from(prefix)))
    } else {
        let local = object_store::local::LocalFileSystem::new();
        Ok((Arc::new(local), StorePath::from(path)))
    }
}
