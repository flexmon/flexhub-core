/// TDD tests for parallel BQ writers (writer_parallelism config).
///
/// Phase 1 (RED): All tests fail until implementation is complete.
/// Phase 2 (GREEN): Add writer_parallelism to BqSinkConfig and refactor BqWindowCollector.
///
/// Design: N independent writer tasks, each with their own channel and BqWriterPool.
/// Round-robin routing via AtomicUsize. Zero-copy: routing is an Arc refcount increment only.
use arrow::array::Int64Array;
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use flexstream::sink::bq_writer::{BqSinkConfig, BqWindowBatch, BqWindowCollector};
use std::sync::Arc;
use tokio::sync::mpsc;

// ─── Helpers ─────────────────────────────────────────────────────────────────

fn minimal_bq_cfg_with_parallelism(parallelism: usize) -> BqSinkConfig {
    BqSinkConfig {
        channel_capacity: 2048,
        writer_parallelism: parallelism,
        enabled: true,
        project: "proj".into(),
        dataset: "ds".into(),
        table: Some("tbl".into()),
        tables: Default::default(),
        write_mode: "default".into(),

        columns: None,
        partition_by: None,
        cluster_by: vec![],
        flush_strategy: "per_batch".into(),
        batch_size: 50000,
        auto_create_table: false,
        timestamp_columns: vec![],
        include_create_tstamp: false,
        partition_field: None,
        partition_expiration_ms: None,
        require_partition_filter: None,
        clustering_fields: None,
        schema_path: None,
    }
}

fn make_batch(n: usize) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, false)]));
    let col: Vec<i64> = (0..n as i64).collect();
    RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(col))]).unwrap()
}

fn make_collector_with_channels(n: usize, per_channel_capacity: usize) -> (BqWindowCollector, Vec<mpsc::Receiver<BqWindowBatch>>) {
    let mut senders = Vec::with_capacity(n);
    let mut receivers = Vec::with_capacity(n);
    for _ in 0..n {
        let (tx, rx) = mpsc::channel(per_channel_capacity);
        senders.push(tx);
        receivers.push(rx);
    }
    (BqWindowCollector::new_parallel(senders), receivers)
}

// ─── Test 1: Default writer_parallelism is 1 ─────────────────────────────────

#[test]
fn test_bq_sink_config_writer_parallelism_default() {
    let yaml = r#"
        enabled: true
        project: proj
        dataset: ds
        table: tbl
    "#;
    let cfg: BqSinkConfig = serde_yaml::from_str(yaml).unwrap();
    assert_eq!(cfg.writer_parallelism, 1, "default writer_parallelism must be 1");
}

// ─── Test 2: Explicit writer_parallelism is parsed correctly ─────────────────

#[test]
fn test_bq_sink_config_writer_parallelism_explicit() {
    let yaml = r#"
        enabled: true
        project: proj
        dataset: ds
        table: tbl
        writer_parallelism: 4
    "#;
    let cfg: BqSinkConfig = serde_yaml::from_str(yaml).unwrap();
    assert_eq!(cfg.writer_parallelism, 4);
}

// ─── Test 3: Zero-copy architecture guard ────────────────────────────────────
//
// Submitting a batch to the parallel collector must NOT copy underlying buffer
// data. The Arc<dyn Array> column pointers must be identical before and after.

#[test]
fn test_parallel_collector_zero_copy_arc_preserved() {
    let (collector, mut receivers) = make_collector_with_channels(4, 16);

    let batch = make_batch(100);
    // Capture the raw pointer to the column's underlying buffer before submission.
    let col_ptr = Arc::as_ptr(batch.column(0));

    let table_name = "tbl".to_string();
    collector.submit(BqWindowBatch { table_name, batch: batch.clone() });

    // Drain whichever channel received the batch.
    let received = receivers.iter_mut().find_map(|rx| rx.try_recv().ok())
        .expect("batch must be received by one channel");

    let received_col_ptr = Arc::as_ptr(received.batch.column(0));
    assert_eq!(
        col_ptr, received_col_ptr,
        "Arc<dyn Array> pointer must be identical — no deep copy on routing"
    );
}

// ─── Test 4: Round-robin distributes evenly across N writers ─────────────────

#[tokio::test]
async fn test_parallel_collector_round_robin_distribution() {
    let n = 4;
    let (collector, mut receivers) = make_collector_with_channels(n, 64);

    // Submit 100 batches — expect ~25 per writer (exact round-robin).
    for _ in 0..100 {
        collector.submit(BqWindowBatch {
            table_name: "tbl".into(),
            batch: make_batch(10),
        });
    }

    let counts: Vec<usize> = receivers.iter_mut()
        .map(|rx| {
            let mut count = 0;
            while rx.try_recv().is_ok() { count += 1; }
            count
        })
        .collect();

    // Each writer must have received exactly 25 (strict round-robin).
    assert_eq!(counts, vec![25, 25, 25, 25], "round-robin must distribute evenly: {:?}", counts);
}

// ─── Test 5: N=1 is backward compatible with single-writer behavior ──────────

#[test]
fn test_parallel_collector_single_writer_backward_compat() {
    let (tx, mut rx) = mpsc::channel(64);
    let collector = BqWindowCollector::new(tx);  // existing constructor

    for _ in 0..10 {
        collector.submit(BqWindowBatch { table_name: "tbl".into(), batch: make_batch(5) });
    }

    let mut count = 0;
    while rx.try_recv().is_ok() { count += 1; }
    assert_eq!(count, 10, "N=1 must deliver all batches to the single channel");
}

// ─── Test 6: channel_capacity is divided evenly across N writers ──────────────

#[test]
fn test_parallel_collector_channel_capacity_divided() {
    let total_capacity = 2048usize;
    let n = 4usize;
    let per_writer = total_capacity / n;  // 512

    // Create N channels each with per_writer capacity, fill each to the limit.
    let (collector, mut receivers) = make_collector_with_channels(n, per_writer);

    // Fill every writer's channel to exactly per_writer (512) slots.
    // Round-robin: submit n*per_writer batches total.
    for _ in 0..(n * per_writer) {
        collector.submit(BqWindowBatch { table_name: "tbl".into(), batch: make_batch(1) });
    }

    let counts: Vec<usize> = receivers.iter_mut()
        .map(|rx| {
            let mut count = 0;
            while rx.try_recv().is_ok() { count += 1; }
            count
        })
        .collect();

    // Each channel should have received exactly per_writer batches.
    assert!(
        counts.iter().all(|&c| c == per_writer),
        "each channel should receive exactly {per_writer} batches, got: {counts:?}"
    );
}

// ─── Test 7: Drop on full channel — warn log, no panic ───────────────────────
//
// When a writer's channel is full, submit() must drop the batch and log a
// warning. It must NOT block (try_send), must NOT panic, must NOT stall other
// writers. The test verifies the non-panic contract; log verification is
// exercised via the existing warn!() call in submit().

#[test]
fn test_parallel_collector_drop_on_full_channel() {
    // N=2, capacity=2 per channel.
    let (collector, mut receivers) = make_collector_with_channels(2, 2);

    // Submit 4 batches to fill both channels (2 each via round-robin).
    for _ in 0..4 {
        collector.submit(BqWindowBatch { table_name: "tbl".into(), batch: make_batch(1) });
    }

    // Now both channels are full. Submit 2 more — one to each full channel.
    // These must be dropped silently (no panic, no block).
    collector.submit(BqWindowBatch { table_name: "tbl".into(), batch: make_batch(1) });
    collector.submit(BqWindowBatch { table_name: "tbl".into(), batch: make_batch(1) });

    // Verify only the original 4 (capacity) are present, none of the dropped ones.
    let total: usize = receivers.iter_mut()
        .map(|rx| { let mut c = 0; while rx.try_recv().is_ok() { c += 1; } c })
        .sum();
    assert_eq!(total, 4, "only 4 batches fit (2 per channel); 2 must be dropped");
}
