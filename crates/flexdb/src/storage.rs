//! Storage backend abstraction.
//!
//! Supports local filesystem and GCS buckets via the `object_store` crate.
//! The backend is selected based on the `FLEXDB_DATA_DIR` env var:
//!   - `./path/to/data` or `/absolute/path` → local filesystem
//!   - `gs://bucket-name/prefix` → Google Cloud Storage
//!
//! Optional disk cache (`FLEXDB_DISK_CACHE_DIR`):
//!   When set, compressed files fetched from GCS are cached on local disk.
//!   This avoids repeated GCS reads for the same files across queries.
//!   Entries expire after `FLEXDB_DISK_CACHE_TTL_SECS` (default 300; `0`
//!   disables expiry) — see `DiskCache::is_fresh`.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use anyhow::Result;
use bytes::Bytes;
use object_store::gcp::GoogleCloudStorageBuilder;
use object_store::local::LocalFileSystem;
use object_store::ObjectStore;
use object_store::ObjectStoreExt;
use object_store::path::Path as ObjPath;

/// Unified storage backend for reading *Flex data files.
#[derive(Clone)]
pub struct FlexStore {
    store: Arc<dyn ObjectStore>,
    prefix: String,
    kind: StoreKind,
    disk_cache: Option<DiskCache>,
    /// Reusable HTTP client for GCS JSON API fallback (avoids rebuilding connection pool)
    http_client: reqwest::Client,
}

#[allow(dead_code)]
#[derive(Debug, Clone)]
enum StoreKind {
    Local { root: PathBuf },
    Gcs { #[allow(dead_code)] bucket: String },
}

/// Transparent disk cache for GCS files with max-entries eviction and a
/// time-to-live bound on staleness.
#[derive(Clone)]
struct DiskCache {
    cache_dir: PathBuf,
    hits: Arc<AtomicU64>,
    misses: Arc<AtomicU64>,
    max_entries: usize,
    /// How long a cached block may be served before it must be re-fetched.
    /// `None` disables expiry entirely.
    ttl: Option<Duration>,
}

impl std::fmt::Debug for DiskCache {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DiskCache")
            .field("dir", &self.cache_dir)
            .field("max_entries", &self.max_entries)
            .field("ttl", &self.ttl)
            .field("hits", &self.hits.load(Ordering::Relaxed))
            .field("misses", &self.misses.load(Ordering::Relaxed))
            .finish()
    }
}

/// Default max entries for disk cache
const DISK_CACHE_MAX_ENTRIES: usize = 10_000;

/// Default freshness window for a disk-cached block, in seconds.
///
/// The cache key is a path, and paths in this system are **not** immutable
/// content addresses: a merge flush rewrites a shard at the same key, manifest
/// reconcile rewrites the manifest, and the late-records path adds shards to an
/// epoch that has already been read. Without a bound, a cached block would be
/// served for the process's whole lifetime — hours after the object behind it
/// changed — and the query would return data that silently does not match GCS.
///
/// Five minutes keeps the cache useful within a query burst while capping how
/// far behind a reader can fall. A stronger scheme (store the object's ETag and
/// revalidate with a `HEAD`) would remove staleness rather than bound it, but it
/// costs a round trip per read, which is most of what this cache exists to
/// avoid. Set `FLEXDB_DISK_CACHE_TTL_SECS=0` for a bucket known to be
/// write-once.
const DISK_CACHE_DEFAULT_TTL_SECS: u64 = 300;

/// Join `rel` onto `base` in path string space, collapsing `.` and `..`
/// segments. `..` pops the last segment of `base`; `.`/empty segments are
/// skipped; anything else descends. Trailing slashes on `base` are ignored.
/// This never touches object-store keys — it only rewrites the prefix string
/// (object stores don't resolve `..` themselves).
///
/// Examples: `("a/b/c", "..") == "a/b"`, `("a/b/", "../..") == "a"`,
/// `("a", "sub") == "a/sub"`, `("a/b", "") == "a/b"`.
pub(crate) fn normalize_join(base: &str, rel: &str) -> String {
    let mut parts: Vec<&str> = base
        .split('/')
        .filter(|s| !s.is_empty())
        .collect();
    for seg in rel.split('/') {
        match seg {
            "" | "." => {}
            ".." => { parts.pop(); }
            other => parts.push(other),
        }
    }
    parts.join("/")
}

impl DiskCache {
    fn new(cache_dir: PathBuf) -> Self {
        let ttl_secs = std::env::var("FLEXDB_DISK_CACHE_TTL_SECS")
            .ok()
            .and_then(|v| v.parse::<u64>().ok())
            .unwrap_or(DISK_CACHE_DEFAULT_TTL_SECS);
        Self {
            cache_dir,
            hits: Arc::new(AtomicU64::new(0)),
            misses: Arc::new(AtomicU64::new(0)),
            max_entries: DISK_CACHE_MAX_ENTRIES,
            ttl: (ttl_secs > 0).then(|| Duration::from_secs(ttl_secs)),
        }
    }

    /// Whether a cache file is still inside its TTL and may be served.
    ///
    /// A file we cannot stat counts as not fresh: either it does not exist (an
    /// ordinary miss) or we cannot prove its age, and serving unprovable bytes
    /// is the failure this check exists to prevent.
    fn is_fresh(&self, path: &Path) -> bool {
        let Some(ttl) = self.ttl else { return true };
        let Ok(modified) = std::fs::metadata(path).and_then(|m| m.modified()) else {
            return false;
        };
        match modified.elapsed() {
            Ok(age) => age < ttl,
            // mtime in the future — clock skew, or a network filesystem. The
            // file was written no earlier than now, so it cannot be expired.
            Err(_) => true,
        }
    }

    /// Drop an expired cache file so the next read re-fetches and re-caches it.
    /// Best-effort: if the unlink fails the entry simply expires again next time.
    fn discard(&self, path: &Path) {
        if std::fs::remove_file(path).is_ok() {
            tracing::debug!("Disk cache entry expired: {}", path.display());
        }
    }

    /// Convert a relative file path to a cache path.
    fn cache_path(&self, relative_path: &str) -> PathBuf {
        // Sanitize path: replace / with _ to flatten into single directory
        let safe_name = relative_path.replace('/', "_");
        self.cache_dir.join(safe_name)
    }

    /// Convert a relative path + range to a range cache file path.
    fn range_cache_path(&self, relative_path: &str, range: &std::ops::Range<u64>) -> PathBuf {
        let safe_name = relative_path.replace('/', "_");
        self.cache_dir.join(format!("{}.r_{}_{}", safe_name, range.start, range.end))
    }

    /// Try to read from disk cache. Expired entries are dropped, not served.
    fn get(&self, relative_path: &str) -> Option<Vec<u8>> {
        let path = self.cache_path(relative_path);
        if !self.is_fresh(&path) {
            self.discard(&path);
            return None;
        }
        match std::fs::read(&path) {
            Ok(data) => {
                self.hits.fetch_add(1, Ordering::Relaxed);
                Some(data)
            }
            Err(_) => None,
        }
    }

    /// Try to read a range from a locally cached file or range block.
    fn get_range(&self, relative_path: &str, range: &std::ops::Range<u64>) -> Option<Vec<u8>> {
        // 1. Check if the full file exists on local disk, and is still inside
        //    its TTL. Expiring it here re-runs `exists()` against the unlink.
        let full_path = self.cache_path(relative_path);
        if full_path.exists() && !self.is_fresh(&full_path) {
            self.discard(&full_path);
        }
        if full_path.exists() {
            if let Ok(file) = std::fs::File::open(&full_path) {
                let len = (range.end.saturating_sub(range.start)) as usize;
                let mut buf = vec![0u8; len];
                #[cfg(unix)]
                {
                    use std::os::unix::fs::FileExt;
                    if file.read_exact_at(&mut buf, range.start).is_ok() {
                        self.hits.fetch_add(1, Ordering::Relaxed);
                        return Some(buf);
                    }
                }
                #[cfg(not(unix))]
                {
                    use std::io::{Seek, SeekFrom, Read};
                    let mut f = file;
                    if f.seek(SeekFrom::Start(range.start)).is_ok() && f.read_exact(&mut buf).is_ok() {
                        self.hits.fetch_add(1, Ordering::Relaxed);
                        return Some(buf);
                    }
                }
            }
        }

        // 2. Check if a dedicated range cache block exists. It carries its own
        //    mtime, so it expires independently of the full-file entry.
        let range_path = self.range_cache_path(relative_path, range);
        if !self.is_fresh(&range_path) {
            self.discard(&range_path);
            return None;
        }
        if let Ok(data) = std::fs::read(&range_path) {
            self.hits.fetch_add(1, Ordering::Relaxed);
            return Some(data);
        }

        None
    }

    /// Write to disk cache (best-effort, errors are swallowed).
    /// Triggers eviction if cache exceeds max_entries.
    fn put(&self, relative_path: &str, data: &[u8]) {
        let path = self.cache_path(relative_path);
        // Ensure cache directory exists
        if let Some(parent) = path.parent() {
            let _ = std::fs::create_dir_all(parent);
        }
        match std::fs::write(&path, data) {
            Ok(_) => {
                self.misses.fetch_add(1, Ordering::Relaxed);
                // Best-effort eviction check
                let total = self.misses.load(Ordering::Relaxed);
                let check_interval = (self.max_entries / 10).clamp(1, 100) as u64;
                if total % check_interval == 0 {
                    self.evict_if_needed();
                }
            }
            Err(e) => {
                tracing::warn!("Disk cache write failed for {}: {}", relative_path, e);
            }
        }
    }

    /// Write a range block to the disk cache.
    fn put_range(&self, relative_path: &str, range: &std::ops::Range<u64>, data: &[u8]) {
        // If full file already exists, range is already covered
        let full_path = self.cache_path(relative_path);
        if full_path.exists() {
            return;
        }

        let range_path = self.range_cache_path(relative_path, range);
        if let Some(parent) = range_path.parent() {
            let _ = std::fs::create_dir_all(parent);
        }
        match std::fs::write(&range_path, data) {
            Ok(_) => {
                self.misses.fetch_add(1, Ordering::Relaxed);
                let total = self.misses.load(Ordering::Relaxed);
                let check_interval = (self.max_entries / 10).clamp(1, 100) as u64;
                if total % check_interval == 0 {
                    self.evict_if_needed();
                }
            }
            Err(e) => {
                tracing::warn!("Disk cache range write failed for {}: {}", relative_path, e);
            }
        }
    }

    /// Evict oldest entries if cache exceeds max_entries.
    fn evict_if_needed(&self) {
        let entries: Vec<_> = match std::fs::read_dir(&self.cache_dir) {
            Ok(iter) => iter.filter_map(|e| e.ok()).collect(),
            Err(_) => return,
        };

        if entries.len() <= self.max_entries {
            return;
        }

        // Sort by modified time (oldest first), delete excess
        let mut by_time: Vec<_> = entries.into_iter()
            .filter_map(|e| {
                let modified = e.metadata().ok()?.modified().ok()?;
                Some((modified, e.path()))
            })
            .collect();
        by_time.sort_by_key(|(t, _)| *t);

        let to_remove = by_time.len().saturating_sub(self.max_entries);
        for (_, path) in by_time.into_iter().take(to_remove) {
            let _ = std::fs::remove_file(path);
        }

        tracing::info!("Disk cache evicted {} entries (max: {})", to_remove, self.max_entries);
    }

    /// Get cache statistics.
    pub fn stats(&self) -> (u64, u64) {
        (self.hits.load(Ordering::Relaxed), self.misses.load(Ordering::Relaxed))
    }
}

impl std::fmt::Debug for FlexStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FlexStore")
            .field("kind", &self.kind)
            .field("prefix", &self.prefix)
            .field("disk_cache", &self.disk_cache)
            .finish()
    }
}

impl FlexStore {
    /// Create a store from a data directory URI.
    ///
    /// - `./path` or `/path` → local filesystem
    /// - `gs://bucket/prefix` → Google Cloud Storage
    ///
    /// If `FLEXDB_DISK_CACHE_DIR` is set, GCS reads are cached to local disk.
    pub fn from_uri(uri: &str) -> Result<Self> {
        if uri.starts_with("gs://") {
            Self::from_gcs_uri(uri)
        } else {
            Self::from_local(uri)
        }
    }


    /// Create a local filesystem store.
    fn from_local(path: &str) -> Result<Self> {
        let abs_path = std::fs::canonicalize(path)
            .unwrap_or_else(|_| PathBuf::from(path));
        let store = LocalFileSystem::new_with_prefix(&abs_path)?;
        Ok(Self {
            store: Arc::new(store),
            prefix: String::new(),
            kind: StoreKind::Local { root: abs_path },
            disk_cache: None, // No caching needed for local stores
            http_client: reqwest::Client::new(),
        })
    }

    /// Create a GCS store from a `gs://bucket/prefix` URI.
    fn from_gcs_uri(uri: &str) -> Result<Self> {
        let trimmed = uri.trim_start_matches("gs://");
        let (bucket, prefix) = match trimmed.find('/') {
            Some(idx) => (&trimmed[..idx], &trimmed[idx + 1..]),
            None => (trimmed, ""),
        };

        let store = GoogleCloudStorageBuilder::from_env()
            .with_bucket_name(bucket)
            .build()?;

        tracing::info!("GCS store: bucket={}, prefix={}", bucket, prefix);

        // Initialize disk cache if configured
        let disk_cache = std::env::var("FLEXDB_DISK_CACHE_DIR")
            .ok()
            .map(|dir| {
                let cache_dir = PathBuf::from(&dir);
                let _ = std::fs::create_dir_all(&cache_dir);
                tracing::info!("Disk cache enabled: {}", dir);
                DiskCache::new(cache_dir)
            });

        Ok(Self {
            store: Arc::new(store),
            prefix: prefix.to_string(),
            kind: StoreKind::Gcs { bucket: bucket.to_string() },
            disk_cache,
            http_client: reqwest::Client::new(),
        })
    }

    /// Return the full URI of this store's root (e.g. `gs://bucket/prefix` or local abs path).
    pub fn root_uri(&self) -> String {
        match &self.kind {
            StoreKind::Gcs { bucket } => {
                if self.prefix.is_empty() {
                    format!("gs://{}", bucket)
                } else {
                    format!("gs://{}/{}", bucket, self.prefix)
                }
            }
            StoreKind::Local { root } => root.to_string_lossy().into_owned(),
        }
    }

    /// Clone this store re-rooted by applying `rel` to its prefix. `".."` moves
    /// the root up one level; a plain segment descends. Shares the underlying
    /// object_store Arc + disk cache — only the string prefix changes. Used by
    /// union manifests (`baseDir`) whose shards live in sibling folders of the
    /// manifest's parent. Pure string manipulation; never touches object keys.
    pub fn reparent(&self, rel: &str) -> FlexStore {
        let mut s = self.clone();
        s.prefix = normalize_join(&s.prefix, rel);
        s
    }

    /// Test-only accessor for the (private) store prefix.
    #[cfg(test)]
    pub(crate) fn prefix_for_test(&self) -> &str {
        &self.prefix
    }

    /// Read a file as raw bytes.
    ///
    /// For GCS stores with disk cache enabled:
    ///   1. Check disk cache → return if hit
    ///   2. Fetch from GCS → write to disk cache → return
    pub async fn read(&self, relative_path: &str) -> Result<Bytes> {
        // ── Check disk cache first ──
        if let Some(ref cache) = self.disk_cache {
            if let Some(cached) = cache.get(relative_path) {
                return Ok(Bytes::from(cached));
            }
        }

        // ── Fetch from Object Store ──
        let full_path = if self.prefix.is_empty() {
            relative_path.to_string()
        } else {
            format!("{}/{}", self.prefix, relative_path)
        };

        let obj_path = ObjPath::from(full_path.as_str());

        // Primary path: stream response chunks (handles most GCS objects)
        // Fallback: if Content-Length header is missing (large GCS objects with
        // chunked transfer encoding), use head() + get_range() instead.
        use futures::TryStreamExt;
        let bytes = match self.store.get_opts(&obj_path, object_store::GetOptions::default()).await {
            Ok(result) => {
                let chunks: Vec<Bytes> = result.into_stream().try_collect().await?;
                // Single-chunk fast path: return directly without copy
                if chunks.len() == 1 {
                    chunks.into_iter().next().unwrap()
                } else {
                    let total_len: usize = chunks.iter().map(|c| c.len()).sum();
                    let mut buf = bytes::BytesMut::with_capacity(total_len);
                    for chunk in chunks {
                        buf.extend_from_slice(&chunk);
                    }
                    buf.freeze()
                }
            }
            Err(e) if e.to_string().contains("Content-Length") => {
                // Fallback: object_store's header_meta() requires Content-Length, but
                // GCS XML API omits it for large objects with chunked transfer encoding.
                // Use direct reqwest download via GCS JSON API which always includes it.
                match &self.kind {
                    StoreKind::Gcs { bucket } => {
                        tracing::warn!(
                            "Content-Length missing for '{}', using GCS JSON API fallback",
                            relative_path,
                        );
                        self.gcs_json_download(bucket, &full_path).await?
                    }
                    StoreKind::Local { .. } => return Err(e.into()),
                }
            }
            Err(e) => return Err(e.into()),
        };

        // ── Write to disk cache (best-effort) ──
        if let Some(ref cache) = self.disk_cache {
            cache.put(relative_path, &bytes);
        }

        Ok(bytes)
    }

    /// Read a specific byte range from a file.
    ///
    /// For GCS, this translates to an HTTP Range Request — only the requested
    /// bytes are transferred. For local files, seeks to the offset and reads.
    ///
    /// When disk caching is enabled (`FLEXDB_DISK_CACHE_DIR`), checks for local
    /// cached files or range blocks before issuing remote HTTP range requests.
    pub async fn read_range(&self, relative_path: &str, range: std::ops::Range<u64>) -> Result<Bytes> {
        // ── 1. Check disk cache first ──
        if let Some(ref cache) = self.disk_cache {
            if let Some(cached) = cache.get_range(relative_path, &range) {
                return Ok(Bytes::from(cached));
            }
        }

        let full_path = if self.prefix.is_empty() {
            relative_path.to_string()
        } else {
            format!("{}/{}", self.prefix, relative_path)
        };

        let obj_path = ObjPath::from(full_path.as_str());
        let bytes = self.store.get_range(&obj_path, range.clone()).await?;

        // ── 2. Write range to disk cache (best-effort) ──
        if let Some(ref cache) = self.disk_cache {
            cache.put_range(relative_path, &range, &bytes);
        }

        Ok(bytes)
    }

    /// Attach a local disk cache to this store (e.g. local NVMe mount or test dir).
    pub fn with_disk_cache(mut self, cache_dir: PathBuf) -> Self {
        let _ = std::fs::create_dir_all(&cache_dir);
        self.disk_cache = Some(DiskCache::new(cache_dir));
        self
    }

    /// Set the maximum number of entries for the attached disk cache before eviction triggers.
    pub fn with_disk_cache_max_entries(mut self, max_entries: usize) -> Self {
        if let Some(ref mut cache) = self.disk_cache {
            cache.max_entries = max_entries;
        }
        self
    }

    /// Override how long the attached disk cache may serve an entry before
    /// re-fetching it. `None` disables expiry (only correct for a write-once
    /// bucket). Overrides `FLEXDB_DISK_CACHE_TTL_SECS`.
    pub fn with_disk_cache_ttl(mut self, ttl: Option<Duration>) -> Self {
        if let Some(ref mut cache) = self.disk_cache {
            cache.ttl = ttl;
        }
        self
    }

    /// Force eviction on disk cache if entry count exceeds max_entries.
    pub fn disk_cache_evict(&self) {
        if let Some(ref cache) = self.disk_cache {
            cache.evict_if_needed();
        }
    }

    /// Return disk cache statistics `(hits, misses)` if enabled.
    pub fn disk_cache_stats(&self) -> Option<(u64, u64)> {
        self.disk_cache.as_ref().map(|c| c.stats())
    }
}

#[async_trait::async_trait]
impl crate::format::decode_shard_v3::AsyncShardReader for FlexStore {
    async fn read_range(&self, path: &str, offset: u64, len: u64) -> Result<Vec<u8>> {
        let bytes = self.read_range(path, offset..offset+len).await?;
        Ok(bytes.to_vec())
    }
}

impl FlexStore {
    /// Read multiple byte ranges from a single file in one round-trip.
    ///
    /// GCS supports multi-range requests — fetches all requested column data
    /// without N sequential HTTP round-trips. Returns one `Bytes` per range.
    pub async fn read_ranges(&self, relative_path: &str, ranges: &[std::ops::Range<u64>]) -> Result<Vec<Bytes>> {
        let full_path = if self.prefix.is_empty() {
            relative_path.to_string()
        } else {
            format!("{}/{}", self.prefix, relative_path)
        };

        let obj_path = ObjPath::from(full_path.as_str());
        let results = self.store.get_ranges(&obj_path, ranges).await?;

        Ok(results)
    }

    /// Read multiple byte ranges, automatically coalescing adjacent ranges within `max_gap`.
    ///
    /// Reduces HTTP range request count when accessing adjacent columns in a shard file.
    pub async fn read_ranges_coalesced(
        &self,
        relative_path: &str,
        ranges: &[std::ops::Range<u64>],
        max_gap: u64,
    ) -> Result<Vec<Bytes>> {
        if ranges.is_empty() {
            return Ok(Vec::new());
        }

        let (coalesced, mappings) = coalesce_ranges(ranges, max_gap);
        let coalesced_bytes = self.read_ranges(relative_path, &coalesced).await?;

        let mut output = Vec::with_capacity(ranges.len());
        for &(coal_idx, offset, len) in &mappings {
            let slice = coalesced_bytes[coal_idx].slice(offset..offset + len);
            output.push(slice);
        }

        Ok(output)
    }
}

/// Coalesce adjacent or close byte ranges to minimize HTTP range request count.
///
/// Merges any sorted ranges where `next_range.start - current_range.end <= max_gap`.
/// Returns the list of coalesced ranges and the slice mappings `(coalesced_idx, offset, len)`
/// for each original range in their original order.
pub fn coalesce_ranges(
    ranges: &[std::ops::Range<u64>],
    max_gap: u64,
) -> (Vec<std::ops::Range<u64>>, Vec<(usize, usize, usize)>) {
    if ranges.is_empty() {
        return (Vec::new(), Vec::new());
    }

    // Preserve original indices for mapping
    let mut indexed: Vec<(usize, std::ops::Range<u64>)> = ranges.iter()
        .cloned()
        .enumerate()
        .collect();
    // Sort by start offset
    indexed.sort_by_key(|(_, r)| r.start);

    let mut coalesced = Vec::new();
    let mut mappings = vec![(0, 0, 0); ranges.len()];

    let mut cur_coalesced_start = indexed[0].1.start;
    let mut cur_coalesced_end = indexed[0].1.end;
    let mut cur_coalesced_idx = 0;

    for (orig_idx, range) in indexed {
        if range.start <= cur_coalesced_end + max_gap {
            // Merge into current coalesced range
            cur_coalesced_end = cur_coalesced_end.max(range.end);
        } else {
            // Push previous coalesced range and start a new one
            coalesced.push(cur_coalesced_start..cur_coalesced_end);
            cur_coalesced_idx += 1;
            cur_coalesced_start = range.start;
            cur_coalesced_end = range.end;
        }

        let slice_offset = (range.start - cur_coalesced_start) as usize;
        let slice_len = (range.end - range.start) as usize;
        mappings[orig_idx] = (cur_coalesced_idx, slice_offset, slice_len);
    }
    coalesced.push(cur_coalesced_start..cur_coalesced_end);

    (coalesced, mappings)
}

impl FlexStore {

    /// Direct GCS JSON API download — bypasses object_store's header_meta()
    /// which requires Content-Length (missing for large chunked GCS objects).
    ///
    /// Uses the JSON API media download endpoint with chunked streaming:
    ///   GET https://storage.googleapis.com/download/storage/v1/b/{bucket}/o/{object}?alt=media
    async fn gcs_json_download(&self, bucket: &str, object_path: &str) -> Result<Bytes> {
        let encoded_object = urlencoding::encode(object_path);
        let url = format!(
            "https://storage.googleapis.com/download/storage/v1/b/{}/o/{}?alt=media",
            bucket, encoded_object,
        );

        // Get access token from Application Default Credentials
        let token = Self::gcs_access_token().await?;

        let client = &self.http_client;
        let resp = client
            .get(&url)
            .bearer_auth(&token)
            // Prevent GCS from auto-decompressing gzipped objects —
            // we need the raw compressed bytes for our own decoders.
            .header("Accept-Encoding", "identity")
            .send()
            .await?;

        if !resp.status().is_success() {
            anyhow::bail!(
                "GCS JSON API download failed: {} {} for {}",
                resp.status(),
                resp.status().canonical_reason().unwrap_or(""),
                object_path,
            );
        }

        // Chunked streaming download — recommended for large GCS objects.
        // Pre-allocate from Content-Length when available, otherwise start at 1MB.
        let size_hint = resp.content_length().unwrap_or(1 << 20) as usize;
        let mut buf = Vec::with_capacity(size_hint);
        let mut resp = resp;
        while let Some(chunk) = resp.chunk().await? {
            buf.extend_from_slice(&chunk);
        }

        tracing::info!(
            "GCS JSON API streamed download: {} ({} bytes)",
            object_path,
            buf.len(),
        );
        Ok(Bytes::from(buf))
    }

    /// Get a GCS access token from Application Default Credentials.
    /// On GKE with Workload Identity, uses the metadata server.
    /// Locally, uses the gcloud CLI token.
    async fn gcs_access_token() -> Result<String> {
        // Try GKE metadata server first (fast, no subprocess)
        let meta_url = "http://metadata.google.internal/computeMetadata/v1/instance/service-accounts/default/token";
        let client = reqwest::Client::new();
        match client
            .get(meta_url)
            .header("Metadata-Flavor", "Google")
            .timeout(std::time::Duration::from_secs(2))
            .send()
            .await
        {
            Ok(resp) if resp.status().is_success() => {
                let body: serde_json::Value = resp.json().await?;
                if let Some(token) = body.get("access_token").and_then(|t| t.as_str()) {
                    return Ok(token.to_string());
                } else {
                    tracing::warn!("Metadata server response missing access_token field");
                }
            }
            Ok(resp) => {
                tracing::warn!("GKE metadata server responded with error status: {}", resp.status());
            }
            Err(e) => {
                tracing::warn!("GKE metadata server request failed or timed out: {}", e);
            }
        }

        // Fallback: use gcloud CLI (local development)
        let output = tokio::process::Command::new("gcloud")
            .args(["auth", "application-default", "print-access-token"])
            .output()
            .await?;

        if !output.status.success() {
            anyhow::bail!("Failed to get GCS access token via gcloud CLI");
        }

        Ok(String::from_utf8_lossy(&output.stdout).trim().to_string())
    }

    /// List files matching a suffix in a directory.
    pub async fn list_files(&self, dir: &str, suffix: &str) -> Result<Vec<String>> {
        let prefix_path = if self.prefix.is_empty() {
            if dir.is_empty() { None } else { Some(ObjPath::from(dir)) }
        } else if dir.is_empty() {
            Some(ObjPath::from(self.prefix.as_str()))
        } else {
            Some(ObjPath::from(format!("{}/{}", self.prefix, dir).as_str()))
        };

        let listing = self.store.list(prefix_path.as_ref());
        let prefix = self.prefix.clone();
        let suffix = suffix.to_string();

        use futures::TryStreamExt;
        // Stream-filter: process each ObjectMeta inline instead of collecting all into memory
        let files: Vec<String> = listing
            .try_filter_map(|meta| {
                let path_str = meta.location.to_string();
                let result = if path_str.ends_with(&suffix) {
                    let relative = if !prefix.is_empty() && path_str.starts_with(&prefix) {
                        path_str[prefix.len()..].trim_start_matches('/').to_string()
                    } else {
                        path_str
                    };
                    Some(relative)
                } else {
                    None
                };
                std::future::ready(Ok(result))
            })
            .try_collect()
            .await?;

        Ok(files)
    }

    /// Read a local file directly (for backward compat during transition).
    /// Only works with local filesystem stores.
    pub fn read_local_sync(&self, relative_path: &str) -> Result<Vec<u8>> {
        match &self.kind {
            StoreKind::Local { root } => {
                let path = root.join(relative_path);
                Ok(std::fs::read(&path)?)
            }
            StoreKind::Gcs { .. } => {
                anyhow::bail!("Cannot use sync read with GCS store — use async read() instead");
            }
        }
    }

    pub fn is_gcs(&self) -> bool {
        matches!(self.kind, StoreKind::Gcs { .. })
    }

    /// Check whether a single file exists (HEAD request for GCS, stat for local).
    pub async fn exists(&self, relative_path: &str) -> bool {
        let full_path = if self.prefix.is_empty() {
            relative_path.to_string()
        } else {
            format!("{}/{}", self.prefix, relative_path)
        };
        let obj_path = ObjPath::from(full_path.as_str());
        self.store.head(&obj_path).await.is_ok()
    }

    /// Resolve streaming shard files by computed unix timestamps.
    ///
    /// For each timestamp, calls the GCS JSON API directly with prefix
    /// `{dir}/{file_prefix}w{ts}-` to find the one matching shard file.
    /// Bypasses `object_store::Path` which normalizes mid-filename prefixes.
    ///
    /// Concurrent — all timestamps are resolved in parallel.
    /// Missing files are silently skipped (like any database: return what's there).
    pub async fn list_by_timestamps(
        &self,
        dir: &str,
        file_prefix: &str,
        timestamps: &[u64],
        extension: &str,
    ) -> Result<Vec<String>> {
        let bucket = match &self.kind {
            StoreKind::Gcs { bucket } => bucket.clone(),
            StoreKind::Local { .. } => {
                // Local fallback: use object_store list with HashSet filter
                return self.list_by_timestamps_local(dir, file_prefix, timestamps, extension).await;
            }
        };

        let token = Self::gcs_access_token().await?;
        let client = &self.http_client;
        let ext_suffix = format!(".{}", extension);

        use futures::future::join_all;

        let futs: Vec<_> = timestamps.iter().map(|&ts| {
            let bucket = bucket.clone();
            let token = token.clone();
            let client = client.clone();
            let store_prefix = self.prefix.clone();
            let ext_suffix = ext_suffix.clone();

            let sp = store_prefix.trim_end_matches('/');
            let dp = dir.trim_matches('/');
            
            // Build GCS object prefix: {store_prefix}/{dir}/{file_prefix}{ts}
            let gcs_prefix = if sp.is_empty() {
                if dp.is_empty() { format!("{}{}", file_prefix, ts) }
                else { format!("{}/{}{}", dp, file_prefix, ts) }
            } else if dp.is_empty() {
                format!("{}/{}{}", sp, file_prefix, ts)
            } else {
                format!("{}/{}/{}{}", sp, dp, file_prefix, ts)
            };

            async move {
                let exact_shd = format!("{}{}", gcs_prefix, ext_suffix);
                let url = format!(
                    "https://storage.googleapis.com/storage/v1/b/{}/o/{}",
                    bucket,
                    urlencoding::encode(&exact_shd),
                );

                let resp = match client
                    .head(&url)
                    .bearer_auth(&token)
                    .timeout(std::time::Duration::from_secs(4))
                    .send()
                    .await
                {
                    Ok(r) => r,
                    Err(_) => return Vec::new(),
                };

                if resp.status().is_success() {
                    let relative = if !store_prefix.is_empty() && exact_shd.starts_with(&store_prefix) {
                        exact_shd[store_prefix.len()..].trim_start_matches('/').to_string()
                    } else {
                        exact_shd
                    };
                    vec![relative]
                } else {
                    Vec::new()
                }
            }
        }).collect();
        
        use futures::StreamExt;
        let results = futures::stream::iter(futs)
            .buffer_unordered(100)
            .collect::<Vec<_>>()
            .await;
            
        let mut all_files: Vec<String> = results.into_iter().flatten().collect();
        all_files.sort();
        Ok(all_files)
    }

    /// Local filesystem fallback for list_by_timestamps (uses object_store list + filter).
    async fn list_by_timestamps_local(
        &self,
        dir: &str,
        file_prefix: &str,
        timestamps: &[u64],
        extension: &str,
    ) -> Result<Vec<String>> {
        use std::collections::HashSet;
        let valid_prefixes: HashSet<String> = timestamps.iter()
            .map(|ts| format!("{}{}", file_prefix, ts))
            .collect();
        tracing::info!("list_by_timestamps_local inputs -> dir: '{}', file_prefix: '{}', suffix_ext: '{}', valid_prefixes: {:?}", dir, file_prefix, extension, valid_prefixes);
        let suffix = format!(".{}", extension);

        let prefix_path = if self.prefix.is_empty() {
            if dir.is_empty() { None } else { Some(ObjPath::from(dir)) }
        } else if dir.is_empty() {
            Some(ObjPath::from(self.prefix.as_str()))
        } else {
            Some(ObjPath::from(format!("{}/{}", self.prefix, dir).as_str()))
        };

        let listing = self.store.list(prefix_path.as_ref());
        let store_prefix = self.prefix.clone();

        use futures::TryStreamExt;
        let files: Vec<String> = listing
            .try_filter_map(|meta| {
                let path_str = meta.location.to_string();
                let result = if path_str.ends_with(&suffix) {
                    let relative = if !store_prefix.is_empty() && path_str.starts_with(&store_prefix) {
                        path_str[store_prefix.len()..].trim_start_matches('/').to_string()
                    } else {
                        path_str
                    };
                    let basename = relative.rsplit('/').next().unwrap_or(&relative);
                    if valid_prefixes.iter().any(|vp| basename.starts_with(vp.as_str())) {
                        Some(relative)
                    } else {
                        None
                    }
                } else {
                    None
                };
                std::future::ready(Ok(result))
            })
            .try_collect()
            .await?;
        Ok(files)
    }

    /// Get disk cache statistics (hits, misses). Returns (0, 0) if no cache.
    pub fn cache_stats(&self) -> (u64, u64) {
        self.disk_cache.as_ref().map_or((0, 0), |c| c.stats())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use object_store::memory::InMemory;
    use object_store::ObjectStoreExt;

    /// Helper: create a FlexStore backed by InMemory object store with the given prefix.
    fn make_test_store(prefix: &str) -> (FlexStore, Arc<InMemory>) {
        let mem = Arc::new(InMemory::new());
        let store = FlexStore {
            store: mem.clone() as Arc<dyn ObjectStore>,
            prefix: prefix.to_string(),
            kind: StoreKind::Local { root: std::path::PathBuf::from("/test") },
            disk_cache: None,
            http_client: reqwest::Client::new(),
        };
        (store, mem)
    }

    /// Helper: write bytes to the in-memory store at a given path.
    async fn put_bytes(mem: &InMemory, path: &str, data: &[u8]) {
        let obj_path = ObjPath::from(path);
        let payload = object_store::PutPayload::from(bytes::Bytes::from(data.to_vec()));
        mem.put(&obj_path, payload)
            .await
            .expect("put failed");
    }

    #[tokio::test]
    async fn test_storage_read_basic() {
        let (store, mem) = make_test_store("");
        put_bytes(&mem, "test_file.bin", b"hello world").await;

        let result = store.read("test_file.bin").await.unwrap();
        assert_eq!(result.as_ref(), b"hello world");
    }

    #[tokio::test]
    async fn test_storage_read_with_gcs_prefix() {
        let (store, mem) = make_test_store("data/v1");
        put_bytes(&mem, "data/v1/shard_0001.bin.gz", b"compressed shard data").await;

        let result = store.read("shard_0001.bin.gz").await.unwrap();
        assert_eq!(result.as_ref(), b"compressed shard data");
    }

    #[tokio::test]
    async fn test_storage_read_not_found_returns_error() {
        let (store, _mem) = make_test_store("");
        let result = store.read("nonexistent.bin").await;
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn test_storage_read_large_binary_1mb() {
        // Simulate a large binary payload (1MB) — ensures streaming collection works
        let (store, mem) = make_test_store("prefix");
        let large_data: Vec<u8> = (0..1_000_000u32).map(|i| (i % 256) as u8).collect();
        put_bytes(&mem, "prefix/big_shard.bin", &large_data).await;

        let result = store.read("big_shard.bin").await.unwrap();
        assert_eq!(result.len(), 1_000_000);
        assert_eq!(result[0], 0);
        assert_eq!(result[255], 255);
        assert_eq!(result[256], 0); // wraps around
    }

    #[tokio::test]
    async fn test_storage_list_filters_by_suffix() {
        let (store, mem) = make_test_store("data");
        put_bytes(&mem, "data/shard_0001.mfb.gz", b"a").await;
        put_bytes(&mem, "data/shard_0002.mfb.gz", b"b").await;
        put_bytes(&mem, "data/shard_0003.gfb.gz", b"c").await;
        put_bytes(&mem, "data/manifest.json", b"d").await;

        let mfb_files = store.list_files("", ".mfb.gz").await.unwrap();
        assert_eq!(mfb_files.len(), 2);
        assert!(mfb_files.iter().all(|f| f.ends_with(".mfb.gz")));

        let json_files = store.list_files("", ".json").await.unwrap();
        assert_eq!(json_files.len(), 1);
        assert!(json_files[0].ends_with("manifest.json"));
    }

    #[tokio::test]
    async fn test_storage_list_filters_by_subdir() {
        let (store, mem) = make_test_store("data");
        put_bytes(&mem, "data/sub/a.bin", b"a").await;
        put_bytes(&mem, "data/sub/b.bin", b"b").await;
        put_bytes(&mem, "data/other/c.bin", b"c").await;

        let sub_files = store.list_files("sub", ".bin").await.unwrap();
        assert_eq!(sub_files.len(), 2);
    }

    #[tokio::test]
    async fn test_storage_read_empty_file() {
        let (store, mem) = make_test_store("");
        put_bytes(&mem, "empty.bin", b"").await;

        let result = store.read("empty.bin").await.unwrap();
        assert_eq!(result.len(), 0);
    }

    #[tokio::test]
    async fn test_storage_read_binary_roundtrip_256_bytes() {
        // Write all 256 byte values and verify round-trip
        let (store, mem) = make_test_store("");
        let data: Vec<u8> = (0..=255u8).collect();
        put_bytes(&mem, "binary_test.bin", &data).await;

        let result = store.read("binary_test.bin").await.unwrap();
        assert_eq!(result.len(), 256);
        for i in 0..=255u8 {
            assert_eq!(result[i as usize], i, "byte mismatch at index {}", i);
        }
    }

    #[tokio::test]
    async fn test_storage_disk_cache_hit_and_miss() {
        // Create a store with disk cache enabled
        let cache_dir = tempfile::tempdir().unwrap();
        let mem = Arc::new(InMemory::new());
        let store = FlexStore {
            store: mem.clone() as Arc<dyn ObjectStore>,
            prefix: "".to_string(),
            kind: StoreKind::Local { root: std::path::PathBuf::from("/test") },
            disk_cache: Some(DiskCache::new(cache_dir.path().to_path_buf())),
            http_client: reqwest::Client::new(),
        };

        put_bytes(&mem, "cached_file.bin", b"cache me").await;

        // First read: cache miss
        let result1 = store.read("cached_file.bin").await.unwrap();
        assert_eq!(result1.as_ref(), b"cache me");
        let (hits, misses) = store.cache_stats();
        assert_eq!(hits, 0);
        assert_eq!(misses, 1);

        // Second read: cache hit (served from disk, not object store)
        let result2 = store.read("cached_file.bin").await.unwrap();
        assert_eq!(result2.as_ref(), b"cache me");
        let (hits, misses) = store.cache_stats();
        assert_eq!(hits, 1);
        assert_eq!(misses, 1);
    }

    #[tokio::test]
    async fn test_storage_read_sequential_10_files() {
        let (store, mem) = make_test_store("pfx");
        for i in 0..10u32 {
            let name = format!("pfx/shard_{:04}.bin", i);
            let data = format!("data for shard {}", i);
            put_bytes(&mem, &name, data.as_bytes()).await;
        }

        // Read all 10 and verify each
        for i in 0..10u32 {
            let name = format!("shard_{:04}.bin", i);
            let expected = format!("data for shard {}", i);
            let result = store.read(&name).await.unwrap();
            assert_eq!(
                std::str::from_utf8(&result).unwrap(),
                expected,
                "mismatch for shard {}",
                i,
            );
        }
    }

    #[tokio::test]
    async fn test_storage_range_read_basic() {
        let (store, mem) = make_test_store("");
        put_bytes(&mem, "test.bin", b"Hello World! Range reads work!").await;

        // Read "World" (bytes 6..11)
        let result = store.read_range("test.bin", 6..11).await.unwrap();
        assert_eq!(result.as_ref(), b"World");
    }

    #[tokio::test]
    async fn test_storage_range_read_first_bytes() {
        let (store, mem) = make_test_store("pfx");
        put_bytes(&mem, "pfx/shard.bin", b"SHD2\x02\x00\x03\x00rest of data").await;

        // Read just the first 8 bytes (magic + version + column_count)
        let result = store.read_range("shard.bin", 0..8).await.unwrap();
        assert_eq!(&result[0..4], b"SHD2");
        assert_eq!(result.len(), 8);
    }

    #[tokio::test]
    async fn test_storage_multi_range_read() {
        let (store, mem) = make_test_store("");
        // Simulate a file with header + 3 columns at known offsets
        let mut data = vec![0u8; 100];
        // Column A at offset 16..24
        data[16..24].copy_from_slice(b"COLUMN_A");
        // Column B at offset 40..48
        data[40..48].copy_from_slice(b"COLUMN_B");
        // Column C at offset 72..80
        data[72..80].copy_from_slice(b"COLUMN_C");
        put_bytes(&mem, "multi.bin", &data).await;

        // Read only columns A and C (skip B)
        let ranges = vec![16u64..24, 72..80];
        let results = store.read_ranges("multi.bin", &ranges).await.unwrap();
        assert_eq!(results.len(), 2);
        assert_eq!(results[0].as_ref(), b"COLUMN_A");
        assert_eq!(results[1].as_ref(), b"COLUMN_C");
    }

    // ── GCS Integration Tests ──
    // Run with: cargo test -- --ignored
    // Requires: gcloud auth application-default login

    #[tokio::test]
    #[ignore] // Requires GCS credentials
    async fn test_storage_gcs_json_api_fallback() {
        // This file is known to trigger Content-Length Header missing from
        // the object_store GCS XML API client. Verify our JSON API fallback works.
        let store = FlexStore::from_uri("gs://my-bucket/data").unwrap();
        let result: Result<Bytes> = store
            .gcs_json_download(
                "my-bucket",
                "data/sample-dataset/sample_base.mfb.gz",
            )
            .await;
        match result {
            Ok(bytes) => {
                println!("✓ JSON API streamed download: {} bytes", bytes.len());
                assert!(bytes.len() > 1000, "Expected substantial file, got {} bytes", bytes.len());
            }
            Err(e) => panic!("✗ JSON API download failed: {}", e),
        }
    }

    #[tokio::test]
    #[ignore] // Requires GCS credentials
    async fn test_storage_gcs_content_length_fallback() {
        // End-to-end test: FlexStore::read() should succeed for files that
        // trigger the Content-Length error, using the JSON API fallback path.
        let store = FlexStore::from_uri("gs://my-bucket/data").unwrap();
        let result: Result<Bytes> = store.read("sample-dataset/sample_base.mfb.gz").await;
        match result {
            Ok(bytes) => {
                println!("✓ FlexStore read (with fallback): {} bytes", bytes.len());
                assert!(bytes.len() > 1000, "Expected substantial file, got {} bytes", bytes.len());
            }
            Err(e) => panic!("✗ FlexStore read failed: {}", e),
        }
    }

    #[test]
    fn test_normalize_join() {
        assert_eq!(normalize_join("a/b/c", ".."), "a/b");
        assert_eq!(normalize_join("a/b/c/", ".."), "a/b");   // trailing slash ignored
        assert_eq!(normalize_join("a/b/", "../.."), "");     // popping both segments empties the path
        assert_eq!(normalize_join("a/b/c/", "../.."), "a");  // two levels up from a/b/c
        assert_eq!(normalize_join("a", "sub"), "a/sub");
        assert_eq!(normalize_join("a/b", ""), "a/b");        // empty rel is a no-op
        assert_eq!(normalize_join("a/b", "."), "a/b");
        assert_eq!(normalize_join("a/b", "./.."), "a");
        // Realistic nested-resource case: manifest folder -> parent events/ folder.
        assert_eq!(
            normalize_join("data/resources/events/widget", ".."),
            "data/resources/events",
        );
    }

    #[test]
    fn test_reparent_moves_prefix_up_one_level() {
        let (store, _mem) = make_test_store("data/resources/events/widget");
        let parent = store.reparent("..");
        assert_eq!(parent.prefix, "data/resources/events");
        // Original store is unchanged (reparent returns a clone).
        assert_eq!(store.prefix, "data/resources/events/widget");
        // A no-op rel leaves the prefix intact.
        assert_eq!(store.reparent("").prefix, store.prefix);
    }
}
