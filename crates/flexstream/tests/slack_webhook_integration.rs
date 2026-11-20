use arrow::array::{
    Float32Array, Int64Array, StringArray, UInt32Array,
};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use flexstream::engine::stage::{Stage, StageBatch, StageContext};
use flexstream::engine::stages::webhook_dispatch::WebhookDispatchStage;
use std::sync::Arc;

#[tokio::test]
async fn test_slack_webhook_dispatch() {
    // Requires SLACK_WEBHOOK_URL env var — skips if not set so CI doesn't fail without credentials.
    let hook_url = match std::env::var("SLACK_WEBHOOK_URL") {
        Ok(url) => url,
        Err(_) => {
            println!("SLACK_WEBHOOK_URL not set — skipping integration test");
            return;
        }
    };
    std::env::remove_var("PAGERDUTY_ROUTING_KEY"); // Don't trigger PagerDuty in this test

    // 1. Build a dummy RecordBatch with the schema required by WebhookDispatchStage
    let schema = Arc::new(Schema::new(vec![
        Field::new("rca_narrative", DataType::Utf8, true),
        Field::new("zones_affected", DataType::Utf8, true),
        Field::new("zone_count", DataType::UInt32, true),
        Field::new("temporal_spark_zone", DataType::Utf8, true),
        Field::new("temporal_spark_epoch", DataType::Int64, true),
        Field::new("spark_error", DataType::Utf8, true),
        Field::new("dominant_zone", DataType::Utf8, true),
        Field::new("dominant_error", DataType::Utf8, true),
        Field::new("total_hosts_affected", DataType::Int64, true),
        Field::new("max_blast_radius", DataType::Int64, true),
        Field::new("avg_confidence", DataType::Float32, true),
        Field::new("cluster_id", DataType::UInt32, true),
    ]));

    let rca_narrative = Arc::new(StringArray::from(vec!["The `flexlog-agent` in multiple zones experienced a cascading connection failure due to an upstream BGP route flap, resulting in severe dropped packet counts across 5 nodes."]));
    let zones_affected = Arc::new(StringArray::from(vec!["us-east4-a, us-east4-b"]));
    let zone_count = Arc::new(UInt32Array::from(vec![2]));
    let temporal_spark_zone = Arc::new(StringArray::from(vec!["us-east4-a"]));
    let temporal_spark_epoch = Arc::new(Int64Array::from(vec![1775877600])); // some UNIX time
    let spark_error = Arc::new(StringArray::from(vec!["connection reset by peer during handshake"]));
    let dominant_zone = Arc::new(StringArray::from(vec!["us-east4-b"]));
    let dominant_error = Arc::new(StringArray::from(vec!["timeout waiting for BGP convergence"]));
    let total_hosts_affected = Arc::new(Int64Array::from(vec![5]));
    let max_blast_radius = Arc::new(Int64Array::from(vec![3]));
    let avg_confidence = Arc::new(Float32Array::from(vec![0.92]));
    let cluster_id = Arc::new(UInt32Array::from(vec![0xDEADBEEF]));

    let batch = RecordBatch::try_new(schema, vec![
        rca_narrative,
        zones_affected,
        zone_count,
        temporal_spark_zone,
        temporal_spark_epoch,
        spark_error,
        dominant_zone,
        dominant_error,
        total_hosts_affected,
        max_blast_radius,
        avg_confidence,
        cluster_id,
    ]).unwrap();

    let stage_batch = StageBatch::new(batch, 0);
    // Minimal mock context for this stage
    let metrics = flexstream::metrics::prometheus::FlexStreamMetrics::new("test");
    let ctx = StageContext {
        metrics: Arc::new(metrics),
        avro_schema: None,
        arrow_schema: None,
        lag_states: vec![],
        lookup_tables: std::collections::HashMap::new(),
        partition: 0,
        merge_collector: None,
        loopback_map: Arc::new(std::collections::HashMap::new()),
            bq_window_collector: None,
    };

    let stage = WebhookDispatchStage::new();

    let result = stage.process(stage_batch, &ctx).await;
    assert!(result.is_ok(), "Webhook dispatch failed!");
    
    // Allow reqwest to flush/complete
    tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    
    println!("Successfully dispatched to Slack webhook (URL redacted)");
}
