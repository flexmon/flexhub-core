use arrow::array::*;
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use flexstream::engine::merge::{MergeBatch, MergeCollector, merge_writer_loop};
use flexstream::metrics::prometheus::FlexStreamMetrics;
use flexstream::sink::flex_encoder::{FlexFormat, ShardOutput};
use flexstream::sink::gcs_writer::GcsWriter;
use flex_format::encode::ColumnTypeSpec;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use tokio::sync::mpsc;
use tempfile::tempdir;

#[tokio::test]
async fn test_merge_writer_loop_concatenation() {
    let dir = tempdir().unwrap();
    let output_path = dir.path().to_str().unwrap();
    
    let gcs_writer = Arc::new(GcsWriter::new(output_path).await.unwrap());
    let metrics = Arc::new(FlexStreamMetrics::new("test-pipeline"));
    let partition_count = Arc::new(AtomicUsize::new(2)); // Expecting 2 partitions
    
    let (tx, rx) = mpsc::channel(10);
    let collector = MergeCollector::new(tx);
    
    let _pipeline_name = "test-pipeline".to_string();
    let shard_period_secs = 1;
    
    // Static and temporal columns for the encoder
    let declared_columns = vec![
        ColumnTypeSpec { name: "id".to_string(), col_type: "int32".to_string(), source: None },
        ColumnTypeSpec { name: "val".to_string(), col_type: "int32".to_string(), source: None },
    ];

    // Spawn the merge writer loop
    let loop_gcs = Arc::clone(&gcs_writer);
    let loop_metrics = Arc::clone(&metrics);
    let loop_partitions = Arc::clone(&partition_count);
    let loop_declared = declared_columns.clone();
    
    tokio::spawn(async move {
        merge_writer_loop(
            rx,
            loop_gcs,
            ShardOutput { format: FlexFormat::Mfb, version: Default::default(), geometry: None }, // MetricFlex Binary, SHD4
            false,           // compress
            "test-pipeline".to_string(),
            loop_partitions,
            shard_period_secs,
            loop_metrics,
            None,            // bq_writer_pool
            loop_declared,
            false,           // late_records disabled — this test only exercises the quorum flush
            0,               // no key_watermark
            None,            // single-epoch output
        )
        .await;
    });

    // Create 2 batches from 2 different partitions
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("val", DataType::Int32, false),
    ]));

    // Partition 0
    let batch0 = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int32Array::from(vec![1, 2])),
            Arc::new(Int32Array::from(vec![10, 20])),
        ],
    ).unwrap();

    // Partition 1
    let batch1 = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int32Array::from(vec![3, 4])),
            Arc::new(Int32Array::from(vec![30, 40])),
        ],
    ).unwrap();

    let window_start = 1234567890;

    // Submit batch 0
    collector.submit(MergeBatch {
        window_start,
        shard_idx: 0,
        partition: 0,
        table_name: "test_table".to_string(),
        batch: batch0,
        row_count: 2,
        is_completion_signal: true,
    }).await.unwrap();

    // Submit batch 1
    collector.submit(MergeBatch {
        window_start,
        shard_idx: 0,
        partition: 1,
        table_name: "test_table".to_string(),
        batch: batch1,
        row_count: 2,
        is_completion_signal: true,
    }).await.unwrap();

    // Wait for the merge writer to process and write the file
    // The loop checks for received >= expected
    tokio::time::sleep(tokio::time::Duration::from_millis(500)).await;

    // Verify the output file exists
    // Path: {pipeline}-{table}-w{window}.shd4
    let shard_name = format!("test-pipeline-test_table-w{}.shd4", window_start);
    let shard_file = dir.path().join(&shard_name);
    
    assert!(shard_file.exists(), "Merged shard file should exist at {:?}", shard_file);
    
    let file_size = std::fs::metadata(&shard_file).unwrap().len();
    println!("Merged shard file size: {} bytes", file_size);
    assert!(file_size > 0);
}

/// GFB with 60 s shards of 10 s epochs: six epoch windows become ONE file,
/// named by the shard start, holding all six epochs epoch-major.
#[tokio::test]
async fn test_multi_epoch_gfb_shard_assembly() {
    use flexstream::config::pipeline::OutputConfig;
    use flexstream::engine::merge::MultiEpochShards;

    let dir = tempdir().unwrap();
    let gcs_writer = Arc::new(GcsWriter::new(dir.path().to_str().unwrap()).await.unwrap());
    let metrics = Arc::new(FlexStreamMetrics::new("test-pipeline"));
    let partition_count = Arc::new(AtomicUsize::new(1));
    let (tx, rx) = mpsc::channel(32);
    let collector = MergeCollector::new(tx);

    let output: OutputConfig = serde_yaml::from_str(r#"
format: gfb
gcs_bucket: /unused
shard_period: 60s
epoch_interval: 10s
merge_partitions: true
entity_key: id
geometry:
  type: point
  has_altitude: true
  geom_is_temporal: true
  position_columns: { lon: lon, lat: lat, alt: alt }
static_columns:
  - { name: model, type: enum32 }
temporal_columns:
  - { name: speed, type: float64 }
"#).unwrap();
    let multi_epoch = MultiEpochShards::from_output_config(&output);
    assert!(multi_epoch.is_some(), "gfb with 6 epochs per shard enables assembly");
    let declared: Vec<ColumnTypeSpec> = output.static_columns.iter().chain(output.temporal_columns.iter()).cloned().collect();

    tokio::spawn(merge_writer_loop(
        rx, Arc::clone(&gcs_writer), ShardOutput { format: FlexFormat::Gfb, version: Default::default(), geometry: None }, false, "test-pipeline".to_string(),
        Arc::clone(&partition_count), 60, Arc::clone(&metrics), None, declared, false, 0, multi_epoch,
    ));

    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Utf8, false),
        Field::new("lon", DataType::Float64, false),
        Field::new("lat", DataType::Float64, false),
        Field::new("alt", DataType::Float64, false),
        Field::new("model", DataType::Utf8, false),
        Field::new("speed", DataType::Float64, false),
    ]));
    let shard_start: i64 = 29_833_334 * 60;           // aligned to the 60 s shard grid
    for e in 0..6i64 {
        // Entity "b" is silent in epoch 2.
        let ids: Vec<&str> = if e == 2 { vec!["a"] } else { vec!["a", "b"] };
        let n = ids.len();
        let batch = RecordBatch::try_new(Arc::clone(&schema), vec![
            Arc::new(StringArray::from(ids.clone())),
            Arc::new(Float64Array::from((0..n).map(|i| -100.0 + i as f64 + e as f64 * 0.01).collect::<Vec<_>>())),
            Arc::new(Float64Array::from((0..n).map(|i| 40.0 + i as f64).collect::<Vec<_>>())),
            Arc::new(Float64Array::from(vec![12_000.0; n])),
            Arc::new(StringArray::from(vec!["m1"; n])),
            Arc::new(Float64Array::from(vec![250.0; n])),
        ]).unwrap();
        collector.submit(MergeBatch {
            window_start: shard_start + e * 10, shard_idx: 0, partition: 0,
            table_name: "geo".to_string(), row_count: n as u32, batch, is_completion_signal: true,
        }).await.unwrap();
    }
    tokio::time::sleep(tokio::time::Duration::from_millis(500)).await;

    let files: Vec<String> = std::fs::read_dir(dir.path()).unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .filter(|f| f.ends_with(".shd4")).collect();
    assert_eq!(files, vec![format!("test-pipeline-geo-w{shard_start}.shd4")], "one file per shard, named by shard start");

    let bytes = std::fs::read(dir.path().join(&files[0])).unwrap();
    assert_eq!(&bytes[0..4], b"SHD4");
    let len = u32::from_le_bytes(bytes[4..8].try_into().unwrap()) as usize;
    let header: serde_json::Value = serde_json::from_slice(&bytes[8..8 + len]).unwrap();
    assert_eq!(header["epoch_count"], 6);
    assert_eq!(header["entity_count"], 2);
    let cols: Vec<String> = header["columns"].as_array().unwrap().iter()
        .map(|c| c["name"].as_str().unwrap().to_string()).collect();
    for c in ["longitude", "latitude", "altitude", "id", "model", "speed"] {
        assert!(cols.contains(&c.to_string()), "missing column {c}: {cols:?}");
    }
}
