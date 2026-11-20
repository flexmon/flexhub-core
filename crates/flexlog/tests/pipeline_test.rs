#![cfg(feature = "integration-tests")]
//! Integration tests for the full log pipeline:
//! log row → Arrow batch → SHD3 shard → disk → read back + verify.

use flexlog::batch::{LogBatchBuilder, LogRow};
use flexlog::shard::{encode_logflex_shard, shard_filename, manifest_filename, LogFlexManifest};
use flexlog::sink::gcs::GcsWriter;

use arrow::array::*;
use arrow::datatypes::UInt32Type;
use bytes::Bytes;
use tempfile::TempDir;

/// Build a realistic K8s log batch.
fn build_k8s_log_batch(rows: usize) -> arrow::record_batch::RecordBatch {
    let mut builder = LogBatchBuilder::new(rows);

    let hosts = ["node-pool-a-001", "node-pool-a-002", "node-pool-b-001"];
    let namespaces = ["default", "kube-system", "production"];
    let pods = [
        "auth-svc-7b8d4f6c9-x2k4p",
        "gateway-svc-5c9b3d2a1-m7n9q",
        "coredns-5644d7b6d9-abcde",
    ];
    let containers = ["auth-svc", "gateway", "coredns"];
    let messages = [
        "Handling request GET /api/v1/users",
        "TLS handshake complete with client 10.0.1.5:43210",
        "DNS query: kubernetes.default.svc.cluster.local IN A",
        "Connection pool: 42/100 active",
        "Health check passed",
    ];

    for i in 0..rows {
        builder.append(&LogRow {
            timestamp_ns: 1712160000_000000000 + i as i64 * 500_000, // 0.5ms apart
            severity: match i % 20 {
                0 => 4,  // 5% ERROR
                1..=3 => 3, // 15% WARN
                _ => 2,  // 80% INFO
            },
            host: hosts[i % hosts.len()],
            process: "kubelet",
            namespace: namespaces[i % namespaces.len()],
            pod: pods[i % pods.len()],
            container: containers[i % containers.len()],
            stream: if i % 10 == 0 { "stderr" } else { "stdout" },
            message: messages[i % messages.len()],
            signature: messages[i % messages.len()],
            mask_args_json: "[]",
        });
    }

    builder.flush().unwrap()
}

#[tokio::test]
async fn test_full_shard_write_and_read_roundtrip() {
    let tmpdir = TempDir::new().unwrap();
    let writer = GcsWriter::new(tmpdir.path().to_str().unwrap()).await.unwrap();

    // Build batch
    let batch = build_k8s_log_batch(500);
    assert_eq!(batch.num_rows(), 500);

    // Encode to SHD3
    let shard_bytes = encode_logflex_shard(&batch).unwrap();
    assert!(!shard_bytes.is_empty());

    // Write shard to disk
    let window_start: i64 = 1712160000;
    let filename = shard_filename("gke-logs", window_start);
    writer.write(&filename, shard_bytes.clone()).await.unwrap();

    // Read back the raw bytes
    let read_bytes = writer.read_bytes(&filename).await.unwrap();
    assert_eq!(read_bytes.len(), shard_bytes.len());
    assert_eq!(&read_bytes[..4], b"SHD3");

    // Parse the JSON schema from the shard
    let json_len = u32::from_le_bytes([
        read_bytes[4], read_bytes[5], read_bytes[6], read_bytes[7],
    ]) as usize;
    let json_str = std::str::from_utf8(&read_bytes[8..8 + json_len]).unwrap();
    let schema: serde_json::Value = serde_json::from_str(json_str).unwrap();

    assert_eq!(schema["epoch_count"], 1);
    assert_eq!(schema["entity_count"], 500);

    let columns = schema["columns"].as_array().unwrap();
    assert_eq!(columns.len(), 11);

    // Verify column names match our schema
    let col_names: Vec<&str> = columns.iter()
        .map(|c| c["name"].as_str().unwrap())
        .collect();
    assert_eq!(col_names, vec![
        "timestamp_ns", "severity", "host", "process",
        "namespace", "pod", "container", "stream", "message", "signature", "mask_args"
    ]);

    // Verify dictionary columns are DictString32
    for dict_col in ["host", "process", "namespace", "pod", "container", "message"] {
        let col = columns.iter()
            .find(|c| c["name"] == dict_col)
            .unwrap();
        assert_eq!(
            col["data_type"], "dict_string32",
            "Column '{}' should be dict_string32",
            dict_col
        );
    }
}

#[tokio::test]
async fn test_manifest_written_on_shard_flush() {
    let tmpdir = TempDir::new().unwrap();
    let writer = GcsWriter::new(tmpdir.path().to_str().unwrap()).await.unwrap();

    // Build and write shard
    let batch = build_k8s_log_batch(100);
    let shard_bytes = encode_logflex_shard(&batch).unwrap();
    let filename = shard_filename("gke-logs", 1712160000);
    writer.write(&filename, shard_bytes).await.unwrap();

    // Write manifest
    let manifest = LogFlexManifest::new("gke-logs", "GKE container logs test", 60);
    let manifest_json = manifest.to_json().unwrap();
    let manifest_file = manifest_filename("gke-logs");
    writer.write(&manifest_file, Bytes::from(manifest_json)).await.unwrap();

    // Verify both exist
    assert!(writer.exists(&filename).await.unwrap());
    assert!(writer.exists(&manifest_file).await.unwrap());

    // Read manifest back and verify
    let manifest_bytes = writer.read_bytes(&manifest_file).await.unwrap();
    let read_manifest: LogFlexManifest = serde_json::from_slice(&manifest_bytes).unwrap();

    assert_eq!(read_manifest.format, "logflex-streaming");
    assert_eq!(read_manifest.pipeline, "gke-logs");
    assert_eq!(read_manifest.columns.len(), 11);
    assert_eq!(read_manifest.live.epoch_interval, 60);
    assert_eq!(read_manifest.live.file_pattern, "gke-logs-w{window_start}.shd4");
}

#[test]
fn test_dictionary_encoding_compression_effectiveness() {
    // Test that dictionary encoding dramatically reduces shard size
    // for log data with repeated strings (the core value proposition).
    let mut builder = LogBatchBuilder::new(10000);

    // Simulate realistic log scenario:
    // 10,000 lines from 5 pods across 3 hosts with 20 unique message templates
    for i in 0..10000 {
        builder.append(&LogRow {
            timestamp_ns: 1712160000_000000000 + i as i64 * 100_000,
            severity: 2,
            host: &format!("node-{}", i % 3),
            process: "app",
            namespace: "production",
            pod: &format!("app-deployment-{}", i % 5),
            container: "app",
            stream: "stdout",
            message: &format!("Template message variant {}", i % 20),
            signature: &format!("Template message variant {}", i % 20),
            mask_args_json: "[]",
        });
    }

    let batch = builder.flush().unwrap();

    // Check dictionary sizes — the key insight of LogFlex
    let host_col = batch.column(2).as_any()
        .downcast_ref::<DictionaryArray<UInt32Type>>().unwrap();
    assert_eq!(host_col.values().len(), 3, "Only 3 unique hosts");

    let pod_col = batch.column(5).as_any()
        .downcast_ref::<DictionaryArray<UInt32Type>>().unwrap();
    assert_eq!(pod_col.values().len(), 5, "Only 5 unique pods");

    let msg_col = batch.column(8).as_any()
        .downcast_ref::<DictionaryArray<UInt32Type>>().unwrap();
    assert_eq!(msg_col.values().len(), 20, "Only 20 unique messages");

    // Encode and verify compression
    let shard = encode_logflex_shard(&batch).unwrap();

    // Raw data estimate: 10000 rows × ~80 bytes/row = ~800 KB
    // With dictionary encoding: 3+5+1+1+20 = 30 unique strings + indices
    // Expected: >10x compression for log data
    let raw_estimate = 10000 * 80;
    let ratio = raw_estimate as f64 / shard.len() as f64;
    eprintln!(
        "10K row shard: {} bytes (raw estimate: {} bytes, ratio: {:.1}x)",
        shard.len(), raw_estimate, ratio
    );
    assert!(ratio > 5.0, "Compression ratio {:.1}x is too low for log data", ratio);
}
