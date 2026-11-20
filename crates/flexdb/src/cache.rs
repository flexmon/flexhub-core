//! Shard cache — async LRU cache for decoded shard data.
//!
//! Caches decompressed + decoded shard data (post-gunzip) keyed by file path.
//! On cache hit, skips GCS fetch (~100-200ms) and gzip decompression entirely.
//! Uses `moka` for async, bounded, weight-based eviction.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

/// Cached shard payload — decoded data, ready to produce RecordBatches.
#[derive(Clone)]
pub enum CachedShard {
    /// MFB/H3F temporal shard: decoded Float32Array (Deprecated in favor of ArrowArray)
    TemporalF32(Arc<arrow::array::Float32Array>),

    /// Generic Arrow Array (replaces TemporalF32 for polymorphic SHD2 caching)
    ArrowArray(Arc<dyn arrow::array::Array>),

    /// v2 Selective columns: hash -> decompressed data
    SelectiveColumns(Arc<flex_format::common::ColumnMap>),

    /// Array variant preventing dictionary value stripping.
    ArrowArrayMap(Arc<std::collections::HashMap<u32, Arc<dyn arrow::array::Array>>>),
}

impl CachedShard {
    /// Exact byte size for cache weight accounting.
    pub fn byte_size(&self) -> u64 {
        match self {
            CachedShard::TemporalF32(v) => (v.len() * 4) as u64,

            CachedShard::ArrowArray(v) => v.get_buffer_memory_size() as u64,

            CachedShard::SelectiveColumns(map) => {
                map.values().map(|v| v.len() as u64).sum()
            }

            CachedShard::ArrowArrayMap(map) => {
                map.values().map(|v| v.get_buffer_memory_size() as u64).sum()
            }
        }
    }
}

/// Thread-safe async LRU cache for parsed SHD3 shard metadata indices.
///
/// Prevents repetitive GCS range reads of the 8-byte header and JSON schema
/// when accessing multiple columns or running repeated queries against the same shard file.
#[derive(Clone)]
pub struct ShardIndexCache {
    pub inner: moka::future::Cache<String, Arc<flex_format::shard_v3_types::ShardV3Index>>,
    pub hits: Arc<AtomicU64>,
    pub misses: Arc<AtomicU64>,
}

/// Approximate heap footprint of a parsed shard index, for cache weighting.
///
/// Counts the struct, its column vector, and the bytes behind each column name.
/// The `Vec`'s spare capacity and allocator overhead are ignored — this only has
/// to be proportional, not exact, for eviction to hold a memory budget.
fn index_weight(index: &flex_format::shard_v3_types::ShardV3Index) -> u32 {
    use flex_format::shard_v3_types::{ShardV3ColumnInfo, ShardV3Index};

    let bytes = std::mem::size_of::<ShardV3Index>()
        + index
            .columns
            .iter()
            .map(|c| std::mem::size_of::<ShardV3ColumnInfo>() + c.name.len())
            .sum::<usize>();

    // Never zero: moka treats a zero-weight entry as free, so a run of them
    // would sit in the cache forever regardless of the budget.
    bytes.clamp(1, u32::MAX as usize) as u32
}

impl ShardIndexCache {
    /// Create an index cache bounded by **bytes**, not entry count.
    ///
    /// This used to cap entries instead, at a flat 50,000. An index is not a
    /// fixed-size thing — it carries one record per column plus every column
    /// name — so a wide table could hold tens of kilobytes per entry and the
    /// "bounded" cache would run to gigabytes while reporting itself in bounds.
    /// The sibling `ShardCache` has always weighed its shards; this now matches.
    pub fn with_byte_budget(max_bytes: u64) -> Self {
        let cache = moka::future::Cache::builder()
            .max_capacity(max_bytes)
            .weigher(|_key: &String, value: &Arc<flex_format::shard_v3_types::ShardV3Index>| -> u32 {
                index_weight(value)
            })
            .build();
        Self {
            inner: cache,
            hits: Arc::new(AtomicU64::new(0)),
            misses: Arc::new(AtomicU64::new(0)),
        }
    }

    /// Current estimated byte size of cached indices.
    pub fn size_bytes(&self) -> u64 {
        self.inner.weighted_size()
    }

    /// Number of cached indices.
    pub fn entry_count(&self) -> u64 {
        self.inner.entry_count()
    }

    /// Retrieve an index or load it using `loader` with single-flight request coalescing.
    pub async fn get_or_try_load<F, Fut, E>(&self, path: &str, loader: F) -> Result<Arc<flex_format::shard_v3_types::ShardV3Index>, E>
    where
        F: FnOnce() -> Fut,
        Fut: std::future::Future<Output = Result<flex_format::shard_v3_types::ShardV3Index, E>>,
        E: Send + Sync + 'static + Clone,
    {
        if let Some(index) = self.inner.get(path).await {
            self.hits.fetch_add(1, Ordering::Relaxed);
            return Ok(index);
        }

        let executed = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let exec_flag = executed.clone();

        let res = self.inner.try_get_with(path.to_string(), async move {
            exec_flag.store(true, Ordering::SeqCst);
            let idx = loader().await?;
            Ok::<_, E>(Arc::new(idx))
        }).await;

        match res {
            Ok(idx) => {
                if executed.load(Ordering::SeqCst) {
                    self.misses.fetch_add(1, Ordering::Relaxed);
                } else {
                    self.hits.fetch_add(1, Ordering::Relaxed);
                }
                Ok(idx)
            }
            Err(e) => {
                self.misses.fetch_add(1, Ordering::Relaxed);
                Err((*e).clone())
            }
        }
    }
}

/// Thread-safe async LRU shard cache with memory-budget eviction.
pub struct ShardCache {
    pub inner: moka::future::Cache<String, CachedShard>,
    pub indices: ShardIndexCache,
    pub hits: AtomicU64,
    pub misses: AtomicU64,
}

impl ShardCache {
    /// Fraction of the shard budget also allowed for parsed indices, and the
    /// floor below which that fraction stops being useful.
    ///
    /// Indices are far smaller than the column data they point at, so a small
    /// share is enough. Deriving it from `max_mb` keeps the server to a single
    /// memory knob: previously the index cache ignored the budget entirely, so
    /// a deliberately tiny cache still admitted 50,000 indices. The floor keeps
    /// small configurations (and tests) able to hold a working set at all.
    const INDEX_BUDGET_DIVISOR: u64 = 16;
    const INDEX_BUDGET_FLOOR_BYTES: u64 = 4 * 1024 * 1024;

    /// Create a new shard cache with the given memory budget in megabytes.
    ///
    /// The index cache is sized from the same budget; see the constants above.
    /// Total resident memory is therefore `max_mb` plus at most
    /// `max(max_mb/16, 4 MiB)`.
    pub fn new(max_mb: u64) -> Self {
        let max_bytes = max_mb * 1024 * 1024;
        let index_bytes =
            (max_bytes / Self::INDEX_BUDGET_DIVISOR).max(Self::INDEX_BUDGET_FLOOR_BYTES);
        let cache = moka::future::Cache::builder()
            .max_capacity(max_bytes)
            .weigher(|_key: &String, value: &CachedShard| -> u32 {
                // Weight in bytes, capped at u32::MAX (~4GB per entry)
                value.byte_size().min(u32::MAX as u64) as u32
            })
            .build();

        Self {
            inner: cache,
            indices: ShardIndexCache::with_byte_budget(index_bytes),
            hits: AtomicU64::new(0),
            misses: AtomicU64::new(0),
        }
    }

    /// Read shard index from cache, or read from storage and populate the cache.
    pub async fn read_shard_index(
        &self,
        reader: &dyn flex_format::decode_shard_v3::AsyncShardReader,
        path: &str,
    ) -> anyhow::Result<Arc<flex_format::shard_v3_types::ShardV3Index>> {
        self.indices.get_or_try_load(path, || async {
            flex_format::decode_shard_v3::read_shard_index(reader, path).await
                .map_err(|e| e.to_string())
        }).await.map_err(|e| anyhow::anyhow!(e))
    }

    /// Get a cached shard, returning None on miss.
    pub async fn get(&self, key: &str) -> Option<CachedShard> {
        let result = self.inner.get(key).await;
        if result.is_some() {
            self.hits.fetch_add(1, Ordering::Relaxed);
        } else {
            self.misses.fetch_add(1, Ordering::Relaxed);
        }
        result
    }

    /// Insert a shard into the cache.
    pub async fn insert(&self, key: String, value: CachedShard) {
        self.inner.insert(key, value).await;
    }

    /// Retrieve a cached shard or load it via `init`, with in-flight request coalescing.
    ///
    /// Correctly accounts for hits, misses, and coalesced concurrent requests.
    pub async fn get_or_try_insert_with<F, E>(&self, key: String, init: F) -> Result<CachedShard, E>
    where
        F: std::future::Future<Output = Result<CachedShard, E>>,
        E: Send + Sync + 'static + Clone,
    {
        // 1. Fast path: check if entry is already present
        if let Some(val) = self.inner.get(&key).await {
            self.hits.fetch_add(1, Ordering::Relaxed);
            return Ok(val);
        }

        // 2. Cold path with single-flight coalescing
        let executed = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let exec_flag = executed.clone();

        let res = self.inner.try_get_with(key, async move {
            exec_flag.store(true, Ordering::SeqCst);
            init.await
        }).await;

        match res {
            Ok(val) => {
                if executed.load(Ordering::SeqCst) {
                    self.misses.fetch_add(1, Ordering::Relaxed);
                } else {
                    // Coalesced caller that shared an in-flight fetch
                    self.hits.fetch_add(1, Ordering::Relaxed);
                }
                Ok(val)
            }
            Err(e) => {
                self.misses.fetch_add(1, Ordering::Relaxed);
                Err((*e).clone())
            }
        }
    }

    /// Current estimated byte size of cached entries.
    pub fn size_bytes(&self) -> u64 {
        self.inner.weighted_size()
    }

    /// Number of cached entries.
    pub fn entry_count(&self) -> u64 {
        self.inner.entry_count()
    }
}
