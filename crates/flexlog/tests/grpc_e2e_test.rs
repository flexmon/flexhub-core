#![cfg(feature = "integration-tests")]
//! End-to-end integration test: agent WAL → gRPC client → receiver → verify.
//!
//! Spins up a local gRPC server, writes batches through the WAL,
//! ships them via FlexStreamSink, and verifies the receiver got them.

use flexlog::batch::{LogBatchBuilder, LogRow};
use flexlog::receiver::FlexLogReceiverService;
use flexlog::sink::flexstream::FlexStreamSink;
use flexlog::wal::{WalWriter, OverflowPolicy};

use arrow::array::*;
use tempfile::TempDir;
use tokio::sync::mpsc;

/// Build a small log batch for testing.
fn build_log_batch(rows: usize, host: &str) -> arrow::record_batch::RecordBatch {
    let mut builder = LogBatchBuilder::new(rows);
    for i in 0..rows {
        builder.append(&LogRow {
            timestamp_ns: 1712160000_000000000 + i as i64 * 500_000,
            severity: 2,
            host,
            process: "kubelet",
            namespace: "default",
            pod: "app-pod-abc123",
            container: "app",
            stream: "stdout",
            message: &format!("Request processed in {}ms", i * 10),
            signature: &format!("Request processed in {}ms", i * 10),
            mask_args_json: "[]",
        });
    }
    builder.flush().unwrap()
}

/// Spin up a local gRPC receiver, returning (endpoint, batch_rx, abort_handle).
async fn start_test_receiver() -> (
    String,
    mpsc::Receiver<flexlog::receiver::ReceivedBatch>,
    tokio::task::AbortHandle,
) {
    let (batch_tx, batch_rx) = mpsc::channel(32);
    let receiver_svc = FlexLogReceiverService::new(batch_tx);

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let endpoint = format!("http://127.0.0.1:{}", addr.port());

    let handle = tokio::spawn(async move {
        tonic::transport::Server::builder()
            .add_service(receiver_svc.into_server())
            .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener))
            .await
            .unwrap();
    });

    // Give server a moment to bind
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;

    (endpoint, batch_rx, handle.abort_handle())
}

#[tokio::test]
async fn test_e2e_agent_to_receiver_via_grpc() {
    let (endpoint, mut batch_rx, abort) = start_test_receiver().await;

    // Create agent WAL
    let tmpdir = TempDir::new().unwrap();
    let now_ns = chrono::Utc::now().timestamp_nanos_opt().unwrap_or(0);
    let mut wal = WalWriter::with_dir(
        tmpdir.path(), 100 * 1024 * 1024, 0, OverflowPolicy::DropOldest,
    ).unwrap();

    // Write 3 batches to WAL
    let batch1 = build_log_batch(50, "node-001");
    let batch2 = build_log_batch(75, "node-002");
    let batch3 = build_log_batch(100, "node-003");

    wal.write(&batch1, now_ns).unwrap();
    wal.write(&batch2, now_ns + 1_000_000_000).unwrap();
    wal.write(&batch3, now_ns + 2_000_000_000).unwrap();
    assert_eq!(wal.pending_count(), 3);

    // Connect gRPC client sink
    let mut sink = FlexStreamSink::connect(
        &endpoint, "gke-logs", "test-agent-001", "zstd",
    ).await.unwrap();

    // Handshake
    let last_acked = sink.handshake().await.unwrap();
    assert_eq!(last_acked, 0);

    // Ship all WAL segments
    let pending = wal.pending_segments();
    for seq in &pending {
        let (_meta, batch) = wal.read_segment(*seq).unwrap();
        let acked = sink.send_batch(*seq, now_ns, &batch).await.unwrap();
        assert_eq!(acked, *seq);
        wal.ack(*seq).unwrap();
    }
    assert_eq!(wal.pending_count(), 0);

    // Verify receiver got all 3 batches
    let r1 = batch_rx.recv().await.unwrap();
    assert_eq!(r1.sequence, 0);
    assert_eq!(r1.batch.num_rows(), 50);
    assert_eq!(r1.agent_id, "test-agent-001");
    assert_eq!(r1.pipeline, "gke-logs");

    let r2 = batch_rx.recv().await.unwrap();
    assert_eq!(r2.sequence, 1);
    assert_eq!(r2.batch.num_rows(), 75);

    let r3 = batch_rx.recv().await.unwrap();
    assert_eq!(r3.sequence, 2);
    assert_eq!(r3.batch.num_rows(), 100);

    // Verify data integrity — host column of first batch
    let host_col = r1.batch.column(2).as_any()
        .downcast_ref::<DictionaryArray<arrow::datatypes::UInt32Type>>()
        .unwrap();
    let values = host_col.values().as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    assert_eq!(values.value(0), "node-001");

    // Clean shutdown
    abort.abort();
}

#[tokio::test]
async fn test_e2e_receiver_dedup_and_resumption() {
    let (endpoint, mut batch_rx, abort) = start_test_receiver().await;

    let mut sink = FlexStreamSink::connect(&endpoint, "test", "agent-01", "none").await.unwrap();
    sink.handshake().await.unwrap();

    // Send sequence 0
    let batch = build_log_batch(10, "node-1");
    sink.send_batch(0, 1000, &batch).await.unwrap();
    let r = batch_rx.recv().await.unwrap();
    assert_eq!(r.sequence, 0);

    // Send duplicate sequence 0 — should be ACK'd but not forwarded
    let acked = sink.send_batch(0, 1000, &batch).await.unwrap();
    assert_eq!(acked, 0);

    // Verify no duplicate was forwarded
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    assert!(batch_rx.try_recv().is_err());

    // New handshake reports last_acked_sequence = 0
    let mut sink2 = FlexStreamSink::connect(&endpoint, "test", "agent-01", "none").await.unwrap();
    let resumed_at = sink2.handshake().await.unwrap();
    assert_eq!(resumed_at, 0);

    abort.abort();
}
