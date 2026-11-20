//! TDD tests for optional GCS sinking.
//!
//! BQ and Kafka loopback must work without a GCS bucket configured.
//! The encode step is GCS-specific and must be skipped when no GCS writer exists.
//! BQ-only L1 pipelines must write per-batch via the collector, not per-shard.

use std::sync::Arc;
use arrow::array::{Int64Array, Float64Array};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;

use flexstream::engine::pipeline::SinkDispatch;
use flexstream::config::pipeline::PipelineConfig;

// ─── Tests 1-4: SinkDispatch routing (3rd arg: has_bq_collector) ───

#[test]
fn test_sink_dispatch_bq_only_skips_encode() {
    let dispatch = SinkDispatch::resolve(false, true, false);
    assert!(dispatch.write_bq,    "BQ must write when bq_pool exists and no collector");
    assert!(!dispatch.encode_flex, "Flex encode must be skipped when no GCS writer");
    assert!(!dispatch.write_gcs,  "GCS write must be skipped when no GCS writer");
}

#[test]
fn test_sink_dispatch_gcs_only_skips_bq() {
    let dispatch = SinkDispatch::resolve(true, false, false);
    assert!(!dispatch.write_bq,   "No BQ pool → no BQ write");
    assert!(dispatch.encode_flex, "GCS writer present → must encode");
    assert!(dispatch.write_gcs,   "GCS writer present → must write");
}

#[test]
fn test_sink_dispatch_both_sinks_enabled_with_collector() {
    // GCS+BQ: collector always exists when BQ is enabled → shard flush must NOT write BQ
    let dispatch = SinkDispatch::resolve(true, true, true);
    assert!(!dispatch.write_bq,  "Collector handles BQ — shard flush must not duplicate");
    assert!(dispatch.encode_flex, "Must encode when GCS writer exists");
    assert!(dispatch.write_gcs,  "Must write GCS when writer exists");
}

#[test]
fn test_sink_dispatch_no_sinks_is_noop() {
    let dispatch = SinkDispatch::resolve(false, false, false);
    assert!(!dispatch.write_bq,    "No pool → no BQ write");
    assert!(!dispatch.encode_flex, "No GCS writer → no encode");
    assert!(!dispatch.write_gcs,   "No GCS writer → no GCS write");
}

// ─── Test 5: BQ collector prevents double-write in shard flush ───
// When bq_window_collector handles BQ, shard flush must NOT also write BQ.

#[test]
fn test_sink_dispatch_bq_collector_prevents_double_write() {
    // GCS + BQ pool + BQ collector active: shard flush must skip BQ (collector handles it)
    let dispatch = SinkDispatch::resolve(true, true, true);
    assert!(!dispatch.write_bq,  "BQ collector present → shard flush must NOT write BQ");
    assert!(dispatch.encode_flex, "GCS still encodes");
    assert!(dispatch.write_gcs,  "GCS still writes");

    // No GCS + BQ pool + BQ collector active: both GCS and shard-flush BQ skipped
    let dispatch = SinkDispatch::resolve(false, true, true);
    assert!(!dispatch.write_bq,   "BQ collector handles writes — shard flush must not duplicate");
    assert!(!dispatch.encode_flex, "No GCS → no encode");
    assert!(!dispatch.write_gcs,  "No GCS → no write");
}

// ─── Test 6: Pipeline config parses without format field ───
// BQ-only pipelines must not require format/shard_period/epoch_interval.

#[test]
fn test_pipeline_config_deserializes_without_format() {
    let yaml = r#"
name: bq-only-test
version: 1
tuning_bucket: "gs://my-bucket/flexstream/job_configuration"
source:
  type: kafka
  env: GCPPROD
  topic_id: "abc123"
  topic_name: "test.topic"
  format: avro
  consumer_group: "test-cg"
  startup_mode: latest-offset
auth:
  username_env: KAFKA_SVC_USER
  password_secret: "projects/test/secrets/test/versions/latest"
  password_env: KAFKA_SVC_PASSWORD
output:
  bq_sink:
    enabled: true
    project: test-project
    dataset: test-dataset
    table: test-table
    flush_strategy: per_batch
    batch_size: 5000
    include_create_tstamp: false
"#;
    let config: PipelineConfig = serde_yaml::from_str(yaml)
        .expect("Pipeline YAML without format/shard_period/epoch_interval must parse");

    assert!(config.output.gcs_bucket.is_none());
    assert_eq!(config.output.format, "mfb", "format must default to mfb");
    assert!(config.output.bq_sink.is_some());
    assert!(config.output.bq_sink.as_ref().unwrap().enabled);
}

// ─── Test 5: ShardTracker accepts zero bytes (GREEN immediately) ───

#[test]
fn test_shard_tracker_records_zero_bytes_when_gcs_skipped() {
    use flexstream::sink::manifest::ShardTracker;
    let mut tracker = ShardTracker::new("test-pipeline");
    // BQ-only flush: no encode happened, size is 0
    tracker.record_shard(100, 0);
    assert_eq!(tracker.shards_written, 1);
    assert_eq!(tracker.total_rows, 100);
    assert_eq!(tracker.total_bytes, 0, "GCS-skipped shard must record 0 bytes");
}

// ─── Test 8: BQ batch coalescing groups by table and concats (RED) ───

#[test]
fn test_coalesce_pending_batches_groups_by_table() {
    use flexstream::sink::bq_writer::{BqWindowBatch, coalesce_pending_batches};

    let schema = Arc::new(Schema::new(vec![
        Field::new("value", DataType::Int64, false),
    ]));

    let batches = vec![
        BqWindowBatch {
            table_name: "table_a".into(),
            batch: RecordBatch::try_new(schema.clone(), vec![
                Arc::new(Int64Array::from(vec![1, 2])),
            ]).unwrap(),
        },
        BqWindowBatch {
            table_name: "table_b".into(),
            batch: RecordBatch::try_new(schema.clone(), vec![
                Arc::new(Int64Array::from(vec![10, 20, 30])),
            ]).unwrap(),
        },
        BqWindowBatch {
            table_name: "table_a".into(),
            batch: RecordBatch::try_new(schema.clone(), vec![
                Arc::new(Int64Array::from(vec![3, 4, 5])),
            ]).unwrap(),
        },
    ];

    let coalesced = coalesce_pending_batches(batches);

    assert_eq!(coalesced.len(), 2, "Must produce one entry per unique table");

    let a = coalesced.iter().find(|(t, _)| t == "table_a").expect("table_a must exist");
    assert_eq!(a.1.num_rows(), 5, "table_a: 2 + 3 rows coalesced");
    let a_vals = a.1.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
    assert_eq!(a_vals.values(), &[1, 2, 3, 4, 5]);

    let b = coalesced.iter().find(|(t, _)| t == "table_b").expect("table_b must exist");
    assert_eq!(b.1.num_rows(), 3, "table_b: 3 rows unchanged");
}

#[test]
fn test_coalesce_single_batch_no_copy() {
    use flexstream::sink::bq_writer::{BqWindowBatch, coalesce_pending_batches};

    let schema = Arc::new(Schema::new(vec![
        Field::new("value", DataType::Int64, false),
    ]));
    let original_col: Arc<dyn arrow::array::Array> = Arc::new(Int64Array::from(vec![1, 2, 3]));
    let batch = RecordBatch::try_new(schema.clone(), vec![original_col.clone()]).unwrap();

    let batches = vec![BqWindowBatch {
        table_name: "single".into(),
        batch: batch.clone(),
    }];

    let coalesced = coalesce_pending_batches(batches);
    assert_eq!(coalesced.len(), 1);
    assert!(
        Arc::ptr_eq(coalesced[0].1.column(0), &original_col),
        "Single-batch coalesce must be zero-copy — no concat needed"
    );
}

// ─── Test 10: channel_capacity defaults to 512 and is configurable ───

#[test]
fn test_bq_sink_channel_capacity_default() {
    let yaml = r#"
name: test
version: 1
tuning_bucket: "gs://test"
source:
  type: kafka
  env: GCPPROD
  topic_id: "abc"
  topic_name: "test"
  format: avro
  consumer_group: "test"
  startup_mode: latest-offset
auth:
  username_env: U
  password_secret: "projects/p/secrets/s/versions/latest"
  password_env: P
output:
  bq_sink:
    enabled: true
    project: p
    dataset: d
    table: t
"#;
    let config: PipelineConfig = serde_yaml::from_str(yaml).unwrap();
    let bq = config.output.bq_sink.unwrap();
    assert_eq!(bq.channel_capacity, 512, "channel_capacity must default to 512");
}

#[test]
fn test_bq_sink_channel_capacity_configurable() {
    let yaml = r#"
name: test
version: 1
tuning_bucket: "gs://test"
source:
  type: kafka
  env: GCPPROD
  topic_id: "abc"
  topic_name: "test"
  format: avro
  consumer_group: "test"
  startup_mode: latest-offset
auth:
  username_env: U
  password_secret: "projects/p/secrets/s/versions/latest"
  password_env: P
output:
  bq_sink:
    enabled: true
    project: p
    dataset: d
    table: t
    channel_capacity: 4096
"#;
    let config: PipelineConfig = serde_yaml::from_str(yaml).unwrap();
    let bq = config.output.bq_sink.unwrap();
    assert_eq!(bq.channel_capacity, 4096, "channel_capacity must be configurable");
}

// ─── Test 11: RecordBatch clone is zero-copy Arc share (GREEN immediately) ───

#[test]
fn test_record_batch_bq_path_is_zero_copy() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("flow_end_seconds", DataType::Int64, false),
        Field::new("incoming_octets",  DataType::Float64, false),
    ]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Int64Array::from(vec![1700000000i64, 1700000010i64])),
            Arc::new(Float64Array::from(vec![42.0f64, 43.0f64])),
        ],
    ).unwrap();

    // RecordBatch::clone() is a zero-copy Arc refcount bump — no buffer data copied.
    let cloned = batch.clone();
    assert!(
        Arc::ptr_eq(batch.column(0), cloned.column(0)),
        "RecordBatch clone for BQ path must be zero-copy Arc share — \
         col 0 must point to same buffer"
    );
    assert!(
        Arc::ptr_eq(batch.column(1), cloned.column(1)),
        "RecordBatch clone for BQ path must be zero-copy Arc share — \
         col 1 must point to same buffer"
    );
}
