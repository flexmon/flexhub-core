#![cfg(feature = "integration-tests")]
//! Integration tests enforcing RCA anomaly extraction from simulated chaos logs.
use flexlog::batch::{LogBatchBuilder, LogRow};
use flexlog::embed::LogEmbedder;
use flexlog::rca::anomaly;

#[tokio::test]
async fn test_rca_anomaly_extraction_from_chaos_payload() {
    let mut builder = LogBatchBuilder::new(100);

    // Baseline Normal Logs
    for i in 0..50 {
        builder.append(&LogRow {
            timestamp_ns: 1712160000_000000000 + i as i64 * 100_000,
            severity: 6, // 6 = INFO
            host: "api-gateway-01",
            process: "envoy",
            namespace: "default",
            pod: "api-gateway-01-xyz",
            container: "envoy",
            stream: "stdout",
            message: "INFO: health check OK",
            signature: "INFO: health check OK",
            mask_args_json: "[]",
        });
    }

    // Insert the Chaos Payload directly derived from test_chaos_generator
    builder.append(&LogRow {
        timestamp_ns: 1712160000_500000000,
        severity: 1, // FATAL scale
        host: "core-router-01",
        process: "bgp",
        namespace: "network",
        pod: "core-router-01",
        container: "bgp",
        stream: "stderr",
        message: "FATAL: BGP route advertisement withdrawn",
        signature: "FATAL: BGP route advertisement withdrawn",
        mask_args_json: "[]",
    });

    builder.append(&LogRow {
        timestamp_ns: 1712160000_600000000,
        severity: 1,
        host: "core-router-02",
        process: "bgp",
        namespace: "network",
        pod: "core-router-02",
        container: "bgp",
        stream: "stderr",
        message: "CRITICAL: All ingress traffic dropping due to BGP route withdrawal",
        signature: "CRITICAL: All ingress traffic dropping due to BGP route withdrawal",
        mask_args_json: "[]",
    });

    let batch = builder.flush().unwrap();
    let embedder = LogEmbedder::new().expect("Failed to init embedder");
    let masker = flexlog::parser::masking::MaskingEngine::new(&flexlog::config::MaskingConfig::default());

    // Execute RCA stage 1: Anomaly finding
    let sparks = anomaly::find_sparks(&batch, &embedder, &masker);

    // Verify it ignored the INFO messages and extracted exactly the 2 critical ones.
    // NOTE: 'find_sparks' dedups by template signature and limits anomalies to unique types.
    // Because they have different signatures, both should be detected as sparks!
    assert_eq!(sparks.len(), 2, "Expected exactly 2 anomalies extracted from payload");

    let messages: Vec<&str> = sparks.iter().map(|s| s.message.as_str()).collect();
    assert!(messages.contains(&"FATAL: BGP route advertisement withdrawn"));
    assert!(messages.contains(&"CRITICAL: All ingress traffic dropping due to BGP route withdrawal"));

    // Verify embeddings were generated
    assert_eq!(sparks[0].embedding.len(), 384, "Embedding dimensions should match all-MiniLM-L6-v2");
}
