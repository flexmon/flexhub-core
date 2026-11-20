use std::sync::Arc;
use arrow::array::*;
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use flex_format::mfb::{self};
use flex_format::encode_shard_v3::encode_shard_v3;
use flex_format::decode_shard_v3::{AsyncShardReader, load_column_selective};

struct MemoryShardReader {
    data: Vec<u8>,
}

#[async_trait::async_trait]
impl AsyncShardReader for MemoryShardReader {
    async fn read_range(&self, _path: &str, offset: u64, len: u64) -> anyhow::Result<Vec<u8>> {
        let start = offset as usize;
        let end = (offset + len) as usize;
        Ok(self.data[start..end].to_vec())
    }
}

#[tokio::test]
async fn test_mfb_v2_roundtrip_with_static_and_temporal() {
    let num_entities = 10;

    // 1. Define Schema
    let _schema = Arc::new(Schema::new(vec![
        Field::new("entity_id", DataType::UInt32, false),
        Field::new("device_type", DataType::Utf8, false),
        Field::new("throughput", DataType::Float32, true),
        Field::new("packet_loss", DataType::Float32, true),
    ]));

    // 2. Mock static data (base file)
    let base_batch = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("entity_id", DataType::UInt32, false),
            Field::new("device_type", DataType::Utf8, false),
        ])),
        vec![
            Arc::new(UInt32Array::from((0..num_entities as u32).collect::<Vec<_>>())),
            Arc::new(StringArray::from(vec!["Phone"; num_entities])),
        ],
    ).unwrap();

    let base_bytes = encode_shard_v3(&base_batch, 0, num_entities as u32).unwrap();
    let mut base_data = mfb::read_mfb_base(&base_bytes).unwrap();
    base_data.inject_temporal_columns(&[
        ("throughput".to_string(), "f32".to_string(), true),
        ("packet_loss".to_string(), "f32".to_string(), true),
    ]);

    // 3. Mock temporal data (single-epoch shard)
    let shard_batch = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("throughput", DataType::Float32, false),
            Field::new("packet_loss", DataType::Float32, false),
        ])),
        vec![
            Arc::new(Float32Array::from(vec![10.0; num_entities])),
            Arc::new(Float32Array::from(vec![0.01; num_entities])),
        ],
    ).unwrap();

    let shard_bytes = encode_shard_v3(&shard_batch, 1, num_entities as u32).unwrap();
    let reader = MemoryShardReader { data: shard_bytes.to_vec() };

    // 4. Load temporal columns selectively
    let mut shard_values = std::collections::HashMap::new();
    for col_name in &["throughput", "packet_loss"] {
        if let Some(array) = load_column_selective(&reader, "shard.bin", flex_format::common::fnv1a_hash(col_name)).await.unwrap() {
            shard_values.insert(flex_format::common::fnv1a_hash(col_name), array);
        }
    }

    // Verify shard has both columns with correct data
    let tp_hash = flex_format::common::fnv1a_hash("throughput");
    let tp_arr = shard_values.get(&tp_hash).expect("throughput should be in shard");
    assert_eq!(tp_arr.len(), num_entities);

    // 5. Convert to RecordBatch for epoch 0
    let epoch = 0u32;
    let start_timestamp = 1700000000;
    let epoch_interval = 60;

    let batch = mfb::mfb_to_record_batch(
        &base_data,
        epoch,
        epoch as usize,
        Some(&shard_values),
        start_timestamp,
        epoch_interval,
        None,
        None,
    ).unwrap();

    // 6. Verify Batch
    assert_eq!(batch.num_rows(), num_entities);
    assert_eq!(batch.num_columns(), 8); // 1 (_entity_id) + 4 (data fields) + 3 (virtual epoch)

    // Column 0 = _entity_id (auto-prepended hash)
    // Column 1 = entity_id (from schema)
    // Column 2 = device_type
    // Column 3 = throughput
    // Column 4 = packet_loss
    // Columns 5-7 = virtual epoch columns

    let entity_id_col = batch.column(1).as_any().downcast_ref::<UInt32Array>().unwrap();
    assert_eq!(entity_id_col.value(0), 0);

    let device_col = batch.column(2).as_any().downcast_ref::<arrow::array::DictionaryArray<arrow::datatypes::UInt32Type>>().unwrap();
    assert_eq!(device_col.values().as_any().downcast_ref::<StringArray>().unwrap().value(device_col.key(0).unwrap() as usize), "Phone");

    let tp_col = batch.column(3).as_any().downcast_ref::<Float32Array>().unwrap();
    assert_eq!(tp_col.value(0), 10.0);

    let pl_col = batch.column(4).as_any().downcast_ref::<Float32Array>().unwrap();
    assert_eq!(pl_col.value(0), 0.01);

    // Check virtual columns
    let epoch_col = batch.column(5).as_any().downcast_ref::<UInt32Array>().unwrap();
    assert_eq!(epoch_col.value(0), epoch);
}
