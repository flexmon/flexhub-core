//! Comprehensive Test Suite for FlexDB Caching System
//!
//! Enforces TDD contracts for:
//! 1. Hit/miss accounting accuracy (no miss-counted-as-hit bugs)
//! 2. In-flight request coalescing (thundering herd protection)
//! 3. Zero-copy buffer pointer preservation
//! 4. Byte-weighted eviction and memory budget compliance

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use arrow::array::{Array, Float32Array, Int32Array};
use arrow::record_batch::RecordBatch;
use arrow::datatypes::{DataType, Field, Schema};
use flexdb::cache::{CachedShard, ShardCache};

#[tokio::test]
async fn test_shard_cache_hit_miss_accounting() {
    // 10 MB cache
    let cache = Arc::new(ShardCache::new(10));

    let key = "shard_1:0x00000001".to_string();
    let load_count = Arc::new(AtomicUsize::new(0));

    // ── 1. Cold Fetch (Miss) ──
    let lc = load_count.clone();
    let res = cache.get_or_try_insert_with(key.clone(), async move {
        lc.fetch_add(1, Ordering::SeqCst);
        let arr: Arc<dyn Array> = Arc::new(Float32Array::from(vec![1.0, 2.0, 3.0]));
        Ok::<_, String>(CachedShard::ArrowArray(arr))
    }).await;

    assert!(res.is_ok(), "Cold fetch must succeed");
    assert_eq!(load_count.load(Ordering::SeqCst), 1, "Loader must execute on miss");
    assert_eq!(cache.misses.load(Ordering::SeqCst), 1, "Miss count must be exactly 1");
    assert_eq!(cache.hits.load(Ordering::SeqCst), 0, "Hit count must be 0 on cold miss");

    // ── 2. Warm Fetch (Hit) ──
    let lc = load_count.clone();
    let res2 = cache.get_or_try_insert_with(key.clone(), async move {
        lc.fetch_add(1, Ordering::SeqCst);
        let arr: Arc<dyn Array> = Arc::new(Float32Array::from(vec![99.0]));
        Ok::<_, String>(CachedShard::ArrowArray(arr))
    }).await;

    assert!(res2.is_ok(), "Warm fetch must succeed");
    assert_eq!(load_count.load(Ordering::SeqCst), 1, "Loader must NOT execute on cache hit");
    assert_eq!(cache.misses.load(Ordering::SeqCst), 1, "Miss count must remain 1");
    assert_eq!(cache.hits.load(Ordering::SeqCst), 1, "Hit count must now be 1");

    // Verify data returned on hit matches original
    if let Ok(CachedShard::ArrowArray(arr)) = res2 {
        let f32_arr = arr.as_any().downcast_ref::<Float32Array>().unwrap();
        assert_eq!(f32_arr.value(0), 1.0);
    } else {
        panic!("Expected ArrowArray variant");
    }

    // ── 3. Failed Fetch (Error / Miss) ──
    let err_key = "shard_err:0x00000002".to_string();
    let err_res = cache.get_or_try_insert_with(err_key.clone(), async move {
        Err::<CachedShard, String>("GCS 404 Not Found".to_string())
    }).await;

    assert!(err_res.is_err(), "Failed fetch must propagate error");
    assert_eq!(cache.misses.load(Ordering::SeqCst), 2, "Miss count must increment on error");
    assert_eq!(cache.hits.load(Ordering::SeqCst), 1, "Hit count must not increment on error");
}

#[tokio::test]
async fn test_in_flight_request_coalescing() {
    let cache = Arc::new(ShardCache::new(10));
    let key = "coalesce_shard:0x12345678".to_string();
    let loader_executions = Arc::new(AtomicUsize::new(0));

    // Spawn 50 concurrent tasks querying the exact same missing shard column simultaneously
    let mut handles = Vec::new();
    for _ in 0..50 {
        let c = cache.clone();
        let k = key.clone();
        let le = loader_executions.clone();

        let handle = tokio::spawn(async move {
            c.get_or_try_insert_with(k, async move {
                // Simulate I/O latency
                tokio::time::sleep(Duration::from_millis(50)).await;
                le.fetch_add(1, Ordering::SeqCst);
                let arr: Arc<dyn Array> = Arc::new(Int32Array::from(vec![10, 20, 30, 40]));
                Ok::<_, String>(CachedShard::ArrowArray(arr))
            }).await
        });
        handles.push(handle);
    }

    let mut results = Vec::new();
    for h in handles {
        let res = h.await.unwrap();
        assert!(res.is_ok());
        results.push(res.unwrap());
    }

    // CRITICAL: Loader must only have executed ONCE across all 50 concurrent requests
    assert_eq!(
        loader_executions.load(Ordering::SeqCst),
        1,
        "Thundering herd coalescing failed: loader executed multiple times!"
    );

    // Verify all 50 tasks got the same array data
    for res in results {
        if let CachedShard::ArrowArray(arr) = res {
            let i32_arr = arr.as_any().downcast_ref::<Int32Array>().unwrap();
            assert_eq!(i32_arr.len(), 4);
            assert_eq!(i32_arr.value(0), 10);
        } else {
            panic!("Expected CachedShard::ArrowArray");
        }
    }
}

#[tokio::test]
async fn test_zero_copy_buffer_pointer_equality() {
    let cache = Arc::new(ShardCache::new(10));
    let key = "zero_copy_shard:0x000000aa".to_string();

    let cached_arr: Arc<dyn Array> = Arc::new(Float32Array::from(vec![100.0, 200.0, 300.0]));
    let original_buf_ptr = cached_arr.to_data().buffers()[0].as_ptr();

    let arr_clone = cached_arr.clone();
    let res = cache.get_or_try_insert_with(key.clone(), async move {
        Ok::<_, String>(CachedShard::ArrowArray(arr_clone))
    }).await.unwrap();

    let retrieved_arr = match res {
        CachedShard::ArrowArray(arr) => arr,
        _ => panic!("Expected ArrowArray"),
    };

    // Construct a RecordBatch using the retrieved Arc pointer
    let schema = Arc::new(Schema::new(vec![
        Field::new("metric", DataType::Float32, false),
    ]));
    let batch = RecordBatch::try_new(schema, vec![retrieved_arr.clone()]).unwrap();

    // Verify that the memory buffer in the RecordBatch is the EXACT same buffer address
    let batch_col = batch.column(0);
    let batch_buf_ptr = batch_col.to_data().buffers()[0].as_ptr();

    assert_eq!(
        original_buf_ptr, batch_buf_ptr,
        "Zero-copy violation: RecordBatch buffer memory address differs from cached buffer!"
    );
}

#[tokio::test]
async fn test_byte_weighted_eviction() {
    // 1 MB cache
    let cache = Arc::new(ShardCache::new(1));

    // Insert 3 arrays of 400KB each (total 1.2MB > 1.0MB capacity)
    // 100,000 f32s = 400,000 bytes
    let make_array = || -> Arc<dyn Array> {
        Arc::new(Float32Array::from(vec![1.0f32; 100_000]))
    };

    for i in 1..=3 {
        let key = format!("shard_{}:0x01", i);
        let arr = make_array();
        let _ = cache.get_or_try_insert_with(key, async move {
            Ok::<_, String>(CachedShard::ArrowArray(arr))
        }).await.unwrap();
    }

    // Give moka a brief moment for background eviction loop to process
    tokio::time::sleep(Duration::from_millis(50)).await;

    // The total cache size must not exceed the 1MB budget (plus small margin)
    let total_size = cache.size_bytes();
    assert!(
        total_size <= 1024 * 1024 + 100_000,
        "Cache size {} exceeded memory limit!",
        total_size
    );
}

/// The index cache must evict on bytes, not on entry count.
///
/// It used to cap entries at a flat 50,000 with no weigher. An index carries one
/// record per column plus every column name, so a wide table runs to tens of
/// kilobytes; 50,000 of those is gigabytes, while the cache reported itself
/// within its "capacity". A tiny configured budget did not shrink it either,
/// because the entry cap ignored the memory budget entirely.
#[tokio::test]
async fn test_index_cache_evicts_on_bytes_not_entry_count() {
    use flexdb::cache::ShardIndexCache;
    use flex_format::shard_v3_types::{FlexDataType, ShardV3ColumnInfo, ShardV3Index};

    // A deliberately wide index: 400 columns with long names is roughly 40 KB.
    let wide_index = || ShardV3Index {
        version: 3,
        epoch_count: 1,
        entity_count: 1,
        header_size: 8,
        struct_groups: vec![],
        columns: (0..400)
            .map(|i| ShardV3ColumnInfo {
                name: format!("a_rather_long_column_name_number_{:04}", i),
                data_type: FlexDataType::Float32,
                nullable: true,
                offset: 0,
                compressed_len: 0,
                decompressed_len: 0,
                v4: None,
            })
            .collect(),
    };

    // 1 MB budget. Under the old entry-count cap, all 200 of these would be
    // retained — roughly 8 MB — because 200 is far below 50,000.
    let budget: u64 = 1024 * 1024;
    let cache = ShardIndexCache::with_byte_budget(budget);

    for i in 0..200 {
        let path = format!("shard_{:04}.shd3", i);
        let _ = cache
            .get_or_try_load(&path, || async { Ok::<_, String>(wide_index()) })
            .await
            .unwrap();
    }

    // moka evicts on a background task; give it a moment to drain.
    tokio::time::sleep(Duration::from_millis(200)).await;
    cache.inner.run_pending_tasks().await;

    let size = cache.size_bytes();
    assert!(
        size <= budget + 100_000,
        "index cache held {} bytes against a {} byte budget",
        size,
        budget
    );
    assert!(
        cache.entry_count() < 200,
        "nothing was evicted: {} of 200 entries retained",
        cache.entry_count()
    );
}

/// Mock AsyncShardReader that counts range reads.
struct MockShardReader {
    header_bytes: Vec<u8>,
    column_bytes: Vec<u8>,
    pub range_read_count: Arc<AtomicUsize>,
}

#[async_trait::async_trait]
impl flex_format::decode_shard_v3::AsyncShardReader for MockShardReader {
    async fn read_range(&self, _path: &str, offset: u64, len: u64) -> anyhow::Result<Vec<u8>> {
        self.range_read_count.fetch_add(1, Ordering::SeqCst);
        let start = offset as usize;
        let end = (offset + len) as usize;

        if start < self.header_bytes.len() {
            let slice_end = end.min(self.header_bytes.len());
            Ok(self.header_bytes[start..slice_end].to_vec())
        } else {
            // Column data
            Ok(self.column_bytes.clone())
        }
    }
}

#[tokio::test]
async fn test_shard_index_cache_avoids_repeated_io() {
    let json_schema = r#"{"epoch_count":1,"entity_count":10,"columns":[{"name":"test_metric","data_type":"float32","nullable":false,"compressed_len":16,"decompressed_len":40}]}"#;
    let json_bytes = json_schema.as_bytes();
    let json_len = json_bytes.len() as u32;

    let mut header = Vec::new();
    header.extend_from_slice(b"SHD3");
    header.extend_from_slice(&json_len.to_le_bytes());
    header.extend_from_slice(json_bytes);

    let read_counter = Arc::new(AtomicUsize::new(0));
    let reader = MockShardReader {
        header_bytes: header,
        column_bytes: vec![0u8; 16],
        range_read_count: read_counter.clone(),
    };

    let cache = ShardCache::new(10);
    let path = "gs://bucket/test_shard.shd3";

    // ── 1. First index read: cold (miss) ──
    let index1 = cache.read_shard_index(&reader, path).await.expect("Index read must succeed");
    assert_eq!(index1.columns.len(), 1);
    assert_eq!(index1.columns[0].name, "test_metric");

    // Must have executed 2 range reads: [0..8] for header, [8..8+len] for schema JSON
    assert_eq!(read_counter.load(Ordering::SeqCst), 2, "First read must issue 2 range requests for index");
    assert_eq!(cache.indices.misses.load(Ordering::SeqCst), 1);
    assert_eq!(cache.indices.hits.load(Ordering::SeqCst), 0);

    // ── 2. Subsequent 10 reads on same shard: warm (hits) ──
    for _ in 0..10 {
        let idx = cache.read_shard_index(&reader, path).await.expect("Warm index read must succeed");
        assert_eq!(idx.columns[0].name, "test_metric");
    }

    // CRITICAL: Zero additional range reads from storage!
    assert_eq!(
        read_counter.load(Ordering::SeqCst), 2,
        "Subsequent index reads must hit cache and issue ZERO storage range requests!"
    );
    assert_eq!(cache.indices.misses.load(Ordering::SeqCst), 1);
    assert_eq!(cache.indices.hits.load(Ordering::SeqCst), 10);

    // ── 3. Using cached index to load column directly ──
    let hash = flex_format::common::fnv1a_hash("test_metric");
    let _ = flex_format::decode_shard_v3::load_column_selective_with_index(
        &reader, path, hash, &index1
    ).await;

    // Only 1 new range read for the column bytes (total 3 instead of 2+1=3 vs 2+2+1=5)
    assert_eq!(
        read_counter.load(Ordering::SeqCst), 3,
        "load_column_selective_with_index must execute only 1 range read for the column bytes"
    );
}

#[test]
fn test_range_coalescing_logic() {
    use flexdb::storage::coalesce_ranges;

    let ranges = vec![
        100..200,   // Range 0
        250..350,   // Range 1 (gap = 50 <= 64) -> coalesced with Range 0
        1000..1500, // Range 2 (gap = 650 > 64) -> new range
        1550..1800, // Range 3 (gap = 50 <= 64) -> coalesced with Range 2
    ];

    let (coalesced, mappings) = coalesce_ranges(&ranges, 64);

    // 4 original ranges should be coalesced into 2 ranges
    assert_eq!(coalesced.len(), 2, "Must coalesce 4 ranges into 2 ranges");
    assert_eq!(coalesced[0], 100..350, "First coalesced range must cover 100..350");
    assert_eq!(coalesced[1], 1000..1800, "Second coalesced range must cover 1000..1800");

    // Check mappings
    assert_eq!(mappings[0], (0, 0, 100));     // Coalesced 0, offset 0, len 100
    assert_eq!(mappings[1], (0, 150, 100));   // Coalesced 0, offset 150, len 100
    assert_eq!(mappings[2], (1, 0, 500));     // Coalesced 1, offset 0, len 500
    assert_eq!(mappings[3], (1, 550, 250));   // Coalesced 1, offset 550, len 250
}

#[test]
fn test_range_coalescing_zero_copy_slices() {
    use flexdb::storage::coalesce_ranges;
    use bytes::Bytes;

    // Simulated file of 2000 bytes
    let file_data: Vec<u8> = (0..2000).map(|i| (i % 256) as u8).collect();
    let file_bytes = Bytes::from(file_data);

    let ranges = vec![
        10..50,     // Range 0
        60..100,    // Range 1 (gap 10)
        500..600,   // Range 2 (gap 400)
    ];

    let (coalesced, mappings) = coalesce_ranges(&ranges, 32);

    assert_eq!(coalesced.len(), 2);
    assert_eq!(coalesced[0], 10..100);
    assert_eq!(coalesced[1], 500..600);

    // Fetch simulated coalesced buffers
    let coal_0 = file_bytes.slice(10..100);
    let coal_1 = file_bytes.slice(500..600);
    let coalesced_buffers = vec![coal_0, coal_1];

    // Reconstruct original range slices via mappings
    let slice_0 = coalesced_buffers[mappings[0].0].slice(mappings[0].1..mappings[0].1 + mappings[0].2);
    let slice_1 = coalesced_buffers[mappings[1].0].slice(mappings[1].1..mappings[1].1 + mappings[1].2);
    let slice_2 = coalesced_buffers[mappings[2].0].slice(mappings[2].1..mappings[2].1 + mappings[2].2);

    // Assert that sliced bytes match the exact bytes if read directly
    assert_eq!(slice_0.as_ref(), &file_bytes[10..50]);
    assert_eq!(slice_1.as_ref(), &file_bytes[60..100]);
    assert_eq!(slice_2.as_ref(), &file_bytes[500..600]);
}

#[tokio::test]
async fn test_disk_cache_intercepts_read_range() {
    use flexdb::storage::FlexStore;

    // Create a temporary data root directory and write a test file
    let data_dir = tempfile::tempdir().unwrap();
    let file_path = data_dir.path().join("sim_data.bin");
    let test_bytes: Vec<u8> = (0..500).map(|i| (i % 256) as u8).collect();
    std::fs::write(&file_path, &test_bytes).unwrap();

    // Create a temporary cache directory
    let cache_dir = tempfile::tempdir().unwrap();

    // Build store and attach disk cache
    let store = FlexStore::from_uri(data_dir.path().to_str().unwrap()).unwrap()
        .with_disk_cache(cache_dir.path().to_path_buf());

    // ── 1. First range read: cold (fetches from store, writes to disk cache) ──
    let range = 20..80;
    let b1 = store.read_range("sim_data.bin", range.clone()).await.unwrap();
    assert_eq!(&b1[..], &test_bytes[20..80]);

    let stats1 = store.disk_cache_stats().unwrap();
    assert_eq!(stats1.0, 0, "First read should be a disk cache miss");
    assert_eq!(stats1.1, 1, "First read should register 1 miss (written to cache)");

    // ── 2. Second range read for the same range: warm (disk cache hit!) ──
    let b2 = store.read_range("sim_data.bin", range.clone()).await.unwrap();
    assert_eq!(&b2[..], &test_bytes[20..80]);

    let stats2 = store.disk_cache_stats().unwrap();
    assert_eq!(stats2.0, 1, "Second read must be a disk cache HIT");
    assert_eq!(stats2.1, 1, "Miss count must not increase on warm disk cache read");

    // ── 3. Check full file disk cache hit ──
    // Place a full copy in the cache dir
    let full_cached_file = cache_dir.path().join("full_file.bin");
    let full_data: Vec<u8> = vec![42u8; 1000];
    std::fs::write(&full_cached_file, &full_data).unwrap();

    // Reading a range of "full_file.bin" must read directly from the full local file
    let b3 = store.read_range("full_file.bin", 100..200).await.unwrap();
    assert_eq!(b3.len(), 100);
    assert_eq!(&b3[..], &vec![42u8; 100][..]);

    let stats3 = store.disk_cache_stats().unwrap();
    assert_eq!(stats3.0, 2, "Full file range read must increment disk cache hits to 2");
}

#[tokio::test]
async fn test_disk_cache_eviction_under_size_limit() {
    use flexdb::storage::FlexStore;

    // Create a temporary data root directory and write multiple test files
    let data_dir = tempfile::tempdir().unwrap();
    for i in 0..6 {
        let file_path = data_dir.path().join(format!("chunk_{}.bin", i));
        let test_bytes = vec![i as u8; 100];
        std::fs::write(&file_path, &test_bytes).unwrap();
    }

    // Create a temporary cache directory with max_entries = 3
    let cache_dir = tempfile::tempdir().unwrap();
    let store = FlexStore::from_uri(data_dir.path().to_str().unwrap()).unwrap()
        .with_disk_cache(cache_dir.path().to_path_buf())
        .with_disk_cache_max_entries(3);

    // Read 5 chunks sequentially with small pauses so modified timestamps differ
    for i in 0..5 {
        let _ = store.read_range(&format!("chunk_{}.bin", i), 0..50).await.unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(15)).await;
    }

    // Explicitly trigger eviction if not already triggered
    store.disk_cache_evict();

    // Verify the number of files in cache_dir does not exceed max_entries (3)
    let cached_files: Vec<_> = std::fs::read_dir(cache_dir.path())
        .unwrap()
        .filter_map(|e| e.ok())
        .collect();

    assert!(
        cached_files.len() <= 3,
        "Disk cache must prune entries to <= max_entries (3), found {}",
        cached_files.len()
    );

    // The most recently read chunk (chunk 4) must still be present and valid
    let hit_data = store.read_range("chunk_4.bin", 0..50).await.unwrap();
    assert_eq!(hit_data.len(), 50);
    assert_eq!(hit_data[0], 4);
}

/// The disk cache keys on path, and paths here are not immutable: a merge
/// flush, a manifest reconcile, or a late-shard write all rewrite an object at
/// a key that has already been cached. Before the TTL the cache served those
/// bytes for the life of the process. This pins both halves of the contract —
/// stale inside the window, re-fetched after it.
///
/// The timings are deliberately loose. mtime granularity is nanoseconds on
/// ext4 but a whole second on some filesystems, so a sub-second TTL would make
/// the "still inside the window" half flaky on the coarse ones.
#[tokio::test]
async fn test_disk_cache_refetches_after_ttl_expires() {
    use flexdb::storage::FlexStore;

    let data_dir = tempfile::tempdir().unwrap();
    let file_path = data_dir.path().join("mutable.bin");
    std::fs::write(&file_path, vec![1u8; 200]).unwrap();

    let cache_dir = tempfile::tempdir().unwrap();
    let store = FlexStore::from_uri(data_dir.path().to_str().unwrap())
        .unwrap()
        .with_disk_cache(cache_dir.path().to_path_buf())
        .with_disk_cache_ttl(Some(std::time::Duration::from_secs(2)));

    // ── 1. Cold read caches the v1 bytes ──
    let v1 = store.read_range("mutable.bin", 0..50).await.unwrap();
    assert_eq!(v1[0], 1, "cold read must see the original contents");

    // ── 2. The object is rewritten in place, exactly as a merge flush does ──
    std::fs::write(&file_path, vec![2u8; 200]).unwrap();

    // ── 3. Inside the TTL the cache still answers with v1. This is the bound
    //       the TTL buys, not a bug — asserted so nobody "fixes" it silently. ──
    let stale = store.read_range("mutable.bin", 0..50).await.unwrap();
    assert_eq!(stale[0], 1, "inside the TTL the cached copy is still served");
    assert_eq!(
        store.disk_cache_stats().unwrap().0,
        1,
        "that read must be counted as a disk cache hit"
    );

    // ── 4. Past the TTL the entry is dropped and the new bytes are fetched ──
    tokio::time::sleep(std::time::Duration::from_millis(2500)).await;

    let fresh = store.read_range("mutable.bin", 0..50).await.unwrap();
    assert_eq!(
        fresh[0], 2,
        "after the TTL the cache must re-fetch, not serve the stale v1 block"
    );
    assert_eq!(
        store.disk_cache_stats().unwrap().0,
        1,
        "the expired read must not be counted as a hit"
    );

    // ── 5. And the refreshed entry is itself cached ──
    let warm = store.read_range("mutable.bin", 0..50).await.unwrap();
    assert_eq!(warm[0], 2, "the re-fetched block must be re-cached");
    assert_eq!(
        store.disk_cache_stats().unwrap().0,
        2,
        "the read after the re-fetch must be a hit again"
    );
}

/// `with_disk_cache_ttl(None)` (and `FLEXDB_DISK_CACHE_TTL_SECS=0`) is the
/// opt-out for a bucket known to be write-once. It must genuinely disable
/// expiry rather than fall back to the default window.
#[tokio::test]
async fn test_disk_cache_ttl_can_be_disabled() {
    use flexdb::storage::FlexStore;

    let data_dir = tempfile::tempdir().unwrap();
    let file_path = data_dir.path().join("immutable.bin");
    std::fs::write(&file_path, vec![7u8; 200]).unwrap();

    let cache_dir = tempfile::tempdir().unwrap();
    let store = FlexStore::from_uri(data_dir.path().to_str().unwrap())
        .unwrap()
        .with_disk_cache(cache_dir.path().to_path_buf())
        .with_disk_cache_ttl(None);

    let first = store.read_range("immutable.bin", 0..50).await.unwrap();
    assert_eq!(first[0], 7);

    // Backdate the cache file well past any plausible TTL.
    let cached = cache_dir.path().join("immutable.bin.r_0_50");
    assert!(cached.exists(), "cold read should have written a range block");
    let old = std::time::SystemTime::now() - std::time::Duration::from_secs(86_400);
    let handle = std::fs::File::options().write(true).open(&cached).unwrap();
    handle
        .set_times(std::fs::FileTimes::new().set_modified(old))
        .unwrap();
    drop(handle);

    std::fs::write(&file_path, vec![9u8; 200]).unwrap();

    let second = store.read_range("immutable.bin", 0..50).await.unwrap();
    assert_eq!(
        second[0], 7,
        "with expiry disabled, a day-old cache entry must still be served"
    );
}

#[test]
fn test_sql_affinity_key_extraction() {
    use flexdb::affinity::extract_affinity_key;

    // 1. Between clause
    let sql1 = "SELECT * FROM aircraft_tracks WHERE epoch BETWEEN 1710000000 AND 1710003600";
    assert_eq!(extract_affinity_key(sql1), "aircraft_tracks:1710000000-1710003600");

    // 2. Greater-or-equal clause
    let sql2 = "SELECT airline, count(*) FROM flights WHERE epoch >= 1600000000 GROUP BY airline";
    assert_eq!(extract_affinity_key(sql2), "flights:1600000000");

    // 3. Equality clause
    let sql3 = "SELECT * FROM metrics WHERE epoch = 42";
    assert_eq!(extract_affinity_key(sql3), "metrics:42");

    // 4. Default / table only
    let sql4 = "SELECT host, cpu FROM system_logs ORDER BY time DESC";
    assert_eq!(extract_affinity_key(sql4), "system_logs:all");
}

/// Non-ASCII in a query must not crash the router.
///
/// The keyword search runs over a lowercased copy of the SQL, but the byte
/// offsets it produces are used to slice the *original*. `str::to_lowercase`
/// is Unicode-aware and does not preserve byte length — `İ` (U+0130, 2 bytes)
/// lowercases to `i̇` (U+0069 U+0307, 3 bytes) — so every such character
/// before the FROM shifts the offset one byte further right in the original
/// than in the copy.
///
/// That is a panic, not a mis-parse: slicing past the end, or into the middle
/// of a multi-byte character, both abort. This is user-supplied SQL reaching
/// a routing helper, so the panic is reachable from a query.
#[test]
fn affinity_key_survives_non_ascii_sql() {
    use flexdb::affinity::extract_affinity_key;

    // Offset runs past the end of the original: 24 > len 22.
    assert_eq!(extract_affinity_key("SELECT 'İİİ' FROM t"), "t:all");

    // Offset lands inside a multi-byte character rather than past the end.
    assert_eq!(extract_affinity_key("SELECT 'İ' FROM İt"), "İt:all");
    assert_eq!(extract_affinity_key("SELECT 'İİ' FROM aİb"), "aİb:all");

    // Not a crash, but the same root cause: the drifted offset silently reads
    // the wrong token, so this query used to route under the table "HERE".
    assert_eq!(
        extract_affinity_key("SELECT 'İİİ' FROM t WHERE epoch = 42"),
        "t:42"
    );

    // Non-ASCII after the FROM never shifted anything; keep it working.
    assert_eq!(extract_affinity_key("SELECT * FROM méta WHERE epoch = 7"), "méta:7");
}

/// Table names must keep the case they were written with.
///
/// The fix for the above swaps `to_lowercase` for `to_ascii_lowercase`. That is
/// only correct because SQL keywords are ASCII; it must not start folding the
/// identifiers themselves, which are echoed into the affinity key and therefore
/// into the cache-routing decision.
#[test]
fn affinity_key_preserves_table_name_case() {
    use flexdb::affinity::extract_affinity_key;

    assert_eq!(extract_affinity_key("select * from MixedCase"), "MixedCase:all");
    assert_eq!(
        extract_affinity_key("SELECT * FROM MixedCase WHERE EPOCH = 5"),
        "MixedCase:5"
    );
}

#[test]
fn test_consistent_hash_ring_shard_affinity() {
    use flexdb::affinity::ConsistentHashRing;

    let mut ring = ConsistentHashRing::new(128);
    for i in 0..4 {
        ring.add_node(&format!("flexdb-{}", i));
    }

    // 1. Determinism: Same key always maps to the same node
    let key = "aircraft_tracks:2026-09-11";
    let node1 = ring.get_node(key).unwrap();
    let node2 = ring.get_node(key).unwrap();
    assert_eq!(node1, node2, "Consistent hash ring must be deterministic");

    // 2. Map 1000 keys across 4 nodes
    let keys: Vec<String> = (0..1000).map(|i| format!("shard_metric_{}.shd3", i)).collect();
    let original_assignments: Vec<String> = keys.iter()
        .map(|k| ring.get_node(k).unwrap().to_string())
        .collect();

    // 3. Scale up from 4 to 5 nodes
    ring.add_node("flexdb-4");

    let new_assignments: Vec<String> = keys.iter()
        .map(|k| ring.get_node(k).unwrap().to_string())
        .collect();

    // In a ring with N=4 -> N=5, only ~1/(N+1) = 20% of keys should migrate.
    // At least 70% of keys must remain on their original nodes.
    let unchanged = original_assignments.iter().zip(&new_assignments)
        .filter(|(orig, new)| orig == new)
        .count();

    let retention_ratio = unchanged as f64 / 1000.0;
    assert!(
        retention_ratio >= 0.70,
        "Expected >= 70% cache key retention on scale up, got {:.1}%",
        retention_ratio * 100.0
    );
}

#[tokio::test]
async fn test_multi_worker_cache_hit_rate_under_affinity_routing() {
    use flexdb::affinity::ConsistentHashRing;
    use flexdb::cache::{ShardCache, CachedShard};
    use arrow::array::Float32Array;

    // Simulate 4 node caches
    let nodes_count = 4;
    let mut ring = ConsistentHashRing::new(128);
    let mut caches = Vec::new();
    for i in 0..nodes_count {
        ring.add_node(&format!("pod-{}", i));
        caches.push(ShardCache::new(50));
    }

    // 20 distinct shards, queried repeatedly for a total of 200 queries
    let shards: Vec<String> = (0..20).map(|i| format!("shard_{}.shd3", i)).collect();

    // Workload simulation: Each shard is queried 10 times
    let mut query_keys = Vec::new();
    for _ in 0..10 {
        for s in &shards {
            query_keys.push(s.clone());
        }
    }

    // ── Workload with Consistent Shard Affinity Routing ──
    let mut total_hits = 0;
    let mut total_misses = 0;

    for key in &query_keys {
        let target_node = ring.get_node(key).unwrap();
        let pod_index: usize = target_node.strip_prefix("pod-").unwrap().parse().unwrap();
        let cache = &caches[pod_index];

        let res = cache.get_or_try_insert_with(key.clone(), async {
            Ok::<_, String>(CachedShard::ArrowArray(Arc::new(Float32Array::from(vec![1.0, 2.0]))))
        }).await.unwrap();

        match res {
            CachedShard::ArrowArray(arr) => assert_eq!(arr.len(), 2),
            _ => panic!("Expected ArrowArray"),
        }
    }

    for c in &caches {
        total_hits += c.hits.load(Ordering::SeqCst);
        total_misses += c.misses.load(Ordering::SeqCst);
    }

    let hit_ratio = total_hits as f64 / (total_hits + total_misses) as f64;
    // Out of 200 queries on 20 shards, exactly 20 initial misses (cold), and 180 hits = 90% hit rate!
    assert!(
        hit_ratio >= 0.85,
        "Consistent affinity routing must achieve >= 85% cache hit rate, got {:.1}%",
        hit_ratio * 100.0
    );
    assert_eq!(total_misses, 20, "Total cold misses must equal exact number of distinct shards (20)");
    assert_eq!(total_hits, 180, "Total hits must be 180 out of 200 queries");
}
