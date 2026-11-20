//! Streaming shards holding several epochs per file (`live.shardEpochs`), read
//! without a base file: every column has `epoch_count × N` rows, epoch-major
//! (row `e·N + i`), and `N` comes from the SHD4 header — never from a column's
//! length over the epoch index.

use std::collections::HashMap;
use std::sync::Arc;

use arrow::array::*;
use arrow::datatypes::{Field, Schema};
use arrow::record_batch::RecordBatch;
use flex_format::common::fnv1a_hash;
use flex_format::decode_shard_v3::{load_columns_selective_with_index, read_shard_index, AsyncShardReader};
use flex_format::shard_v3_types::ShardV3Index;
use flex_format::shard_v4::{encode_shard_v4, EncodeOptionsV4};

const EPOCHS: usize = 6;
const N: usize = 3;

struct Mem(Vec<u8>);

#[async_trait::async_trait]
impl AsyncShardReader for Mem {
    async fn read_range(&self, _path: &str, offset: u64, len: u64) -> anyhow::Result<Vec<u8>> {
        Ok(self.0[offset as usize..(offset + len) as usize].to_vec())
    }
}

/// Encode `cols` as a 6-epoch SHD4 shard of 3 entities, then decode every
/// column back (as FlexDB does) along with the header.
fn shard(cols: Vec<(&str, ArrayRef)>) -> (ShardV3Index, Vec<(String, ArrayRef)>) {
    let fields: Vec<Field> = cols.iter().map(|(n, a)| Field::new(*n, a.data_type().clone(), true)).collect();
    let batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), cols.into_iter().map(|(_, a)| a).collect()).unwrap();
    let bytes = encode_shard_v4(&batch, EPOCHS as u32, N as u32, &EncodeOptionsV4::default()).unwrap().to_vec();
    let mem = Mem(bytes);
    let idx = futures::executor::block_on(read_shard_index(&mem, "")).unwrap();
    let hashes: Vec<u32> = idx.columns.iter().map(|c| fnv1a_hash(&c.name)).collect();
    let mut map = futures::executor::block_on(load_columns_selective_with_index(&mem, "", &hashes, &idx)).unwrap();
    let cols = idx.columns.iter().map(|c| (c.name.clone(), map.remove(&fnv1a_hash(&c.name)).unwrap())).collect();
    (idx, cols)
}

/// Cell ids in a per-file order, repeated per epoch, and a value `10·epoch + i`
/// per row with entity 1's epoch-2 sample missing (null).
fn cell_ids() -> ArrayRef {
    Arc::new(UInt64Array::from((0..EPOCHS * N).map(|r| 900 + (r % N) as u64).collect::<Vec<_>>()))
}

fn values() -> ArrayRef {
    Arc::new(Float64Array::from(
        (0..EPOCHS * N)
            .map(|r| {
                let (e, i) = (r / N, r % N);
                if e == 2 && i == 1 { None } else { Some((10 * e + i) as f64) }
            })
            .collect::<Vec<_>>(),
    ))
}

fn f64_col(b: &RecordBatch, name: &str) -> Float64Array {
    let col = b.column_by_name(name).unwrap();
    arrow::compute::cast(col, &arrow::datatypes::DataType::Float64).unwrap().as_primitive::<arrow::datatypes::Float64Type>().clone()
}

fn assert_epoch(b: &RecordBatch, epoch: usize, first_epoch: u32) {
    assert_eq!(b.num_rows(), N, "epoch {epoch}: one row per entity");
    let v = f64_col(b, "value");
    for i in 0..N {
        if epoch == 2 && i == 1 {
            assert!(v.is_null(i), "missing sample is null");
        } else {
            assert_eq!(v.value(i), (10 * epoch + i) as f64, "epoch {epoch} entity {i}");
        }
    }
    let e = b.column_by_name("_epoch").unwrap();
    let e = arrow::compute::cast(e, &arrow::datatypes::DataType::UInt64).unwrap();
    assert_eq!(e.as_primitive::<arrow::datatypes::UInt64Type>().value(0), (first_epoch as usize + epoch) as u64);
}

#[test]
fn h3f_streaming_six_epochs_uses_header_entity_count() {
    let (idx, cols) = shard(vec![("h3_cell_id", cell_ids()), ("value", values())]);
    assert_eq!((idx.epoch_count, idx.entity_count), (EPOCHS as u32, N as u32));

    let specs = vec![("value".to_string(), "f64".to_string(), true)];
    let data = flex_format::h3flex::H3fData::from_manifest_skeleton(&specs);
    assert_eq!(data.data_count, 0, "streaming skeleton: no base file");
    let tv: Vec<(&str, ArrayRef)> = cols.iter().map(|(n, a)| (n.as_str(), a.clone())).collect();

    for e in 0..EPOCHS {
        let b = flex_format::h3flex::h3f_to_record_batch_with_count(
            &data, 600 + e as u32, e, Some(&tv), 0, 10, None, Some(idx.entity_count as usize),
        ).unwrap();
        assert_epoch(&b, e, 600);
        let ids = b.column_by_name("h3_cell_id").unwrap().as_primitive::<arrow::datatypes::UInt64Type>();
        assert_eq!(ids.values().to_vec(), vec![900, 901, 902]);
    }

    // The legacy inference (len / (local_epoch + 1)) is wrong for such a file:
    // epoch 0 would see all 18 rows as entities.
    let legacy = flex_format::h3flex::h3f_to_record_batch(&data, 600, 0, Some(&tv), 0, 10, None).unwrap();
    assert_eq!(legacy.num_rows(), EPOCHS * N);
}

/// A static column stored in a streaming shard is read per epoch from the
/// shard (the file's entity order), not from the base file.
#[test]
fn h3f_static_column_read_from_streaming_shard() {
    let base = {
        let schema = Arc::new(Schema::new(vec![
            Field::new("h3_cell_id", arrow::datatypes::DataType::UInt64, false),
            Field::new("count", arrow::datatypes::DataType::UInt32, false),
        ]));
        let b = RecordBatch::try_new(schema, vec![
            Arc::new(UInt64Array::from(vec![1u64, 2])),
            Arc::new(UInt32Array::from(vec![42, 99])),
        ]).unwrap();
        flex_format::encode_shard_v3::encode_shard_v3(&b, 0, 2).unwrap().to_vec()
    };
    let mut data = flex_format::h3flex::read_h3f_base(&base).unwrap();
    data.inject_temporal_columns(&[("value".to_string(), "f64".to_string(), true)]);

    let counts: ArrayRef = Arc::new(UInt32Array::from((0..EPOCHS * N).map(|r| 7 + (r % N) as u32).collect::<Vec<_>>()));
    let (idx, cols) = shard(vec![("h3_cell_id", cell_ids()), ("count", counts), ("value", values())]);
    let tv: Vec<(&str, ArrayRef)> = cols.iter().map(|(n, a)| (n.as_str(), a.clone())).collect();

    let b = flex_format::h3flex::h3f_to_record_batch_with_count(
        &data, 3, 3, Some(&tv), 0, 10, None, Some(idx.entity_count as usize),
    ).unwrap();
    assert_eq!(b.num_rows(), N);
    let count = b.column_by_name("count").unwrap().as_primitive::<arrow::datatypes::UInt32Type>();
    assert_eq!(count.values().to_vec(), vec![7, 8, 9]);
    assert_epoch(&b, 3, 0);

    // Without the static in the shard, the base file's array is used when it
    // matches the entity count.
    let tv_no_static: Vec<(&str, ArrayRef)> = tv.iter().filter(|(n, _)| *n != "count").cloned().collect();
    let two: Vec<(&str, ArrayRef)> = tv_no_static.iter().map(|(n, a)| (*n, a.slice(0, 2 * EPOCHS))).collect();
    let b = flex_format::h3flex::h3f_to_record_batch_with_count(&data, 0, 0, Some(&two), 0, 10, None, Some(2)).unwrap();
    let count = b.column_by_name("count").unwrap().as_primitive::<arrow::datatypes::UInt32Type>();
    assert_eq!(count.values().to_vec(), vec![42, 99]);
}

#[test]
fn dgf_streaming_six_epochs_uses_header_entity_count() {
    let (idx, cols) = shard(vec![("_dg_cell_id", cell_ids()), ("value", values())]);
    let specs = vec![("value".to_string(), "f64".to_string(), true)];
    let data = flex_format::dgflex::DgfData::from_manifest_skeleton(&specs);
    let tv: Vec<(&str, ArrayRef)> = cols.iter().map(|(n, a)| (n.as_str(), a.clone())).collect();

    for e in 0..EPOCHS {
        let b = flex_format::dgflex::dgf_to_record_batch_with_count(
            &data, 1200 + e as u32, e, Some(&tv), 0, 10, None, Some(idx.entity_count as usize),
        ).unwrap();
        assert_epoch(&b, e, 1200);
        let ids = b.column_by_name("_dg_cell_id").unwrap().as_primitive::<arrow::datatypes::UInt64Type>();
        assert_eq!(ids.values().to_vec(), vec![900, 901, 902]);
        let start = b.column_by_name("_epoch_start").unwrap();
        let start = arrow::compute::cast(start, &arrow::datatypes::DataType::Int64).unwrap();
        // _epoch_start = startTimestamp + epoch × epochInterval (10 s), in seconds.
        assert_eq!(start.as_primitive::<arrow::datatypes::Int64Type>().value(0), (1200 + e as i64) * 10);
    }
}

#[test]
fn mfb_streaming_six_epochs_with_entity_count_override() {
    use flex_format::encode::ColumnTypeSpec;
    let spec = |n: &str, t: &str| ColumnTypeSpec { name: n.into(), col_type: t.into(), source: None };
    let schema = flex_format::schema::FlexSchema::from_output_config(
        "mfb", &[], &[spec("sensor_id", "string"), spec("value", "f64")], Some("sensor_id"), None,
    );
    let data = flex_format::mfb::MfbData::from_schema(&schema, 0, 0, 10);
    let keys: ArrayRef = Arc::new(StringArray::from((0..EPOCHS * N).map(|r| format!("s{}", (N - 1) - r % N)).collect::<Vec<_>>()));
    let (idx, cols) = shard(vec![("sensor_id", keys), ("value", values())]);
    let map: HashMap<u32, ArrayRef> = cols.iter().map(|(n, a)| (fnv1a_hash(n), a.clone())).collect();

    for e in 0..EPOCHS {
        let b = flex_format::mfb::mfb_to_record_batch(
            &data, 60 + e as u32, e, Some(&map), 0, 10, Some(idx.entity_count as usize), None,
        ).unwrap();
        assert_epoch(&b, e, 60);
        let k = b.column_by_name("sensor_id").unwrap();
        let k = arrow::compute::cast(k, &arrow::datatypes::DataType::Utf8).unwrap();
        let k = k.as_string::<i32>();
        assert_eq!((0..N).map(|i| k.value(i).to_string()).collect::<Vec<_>>(), vec!["s2", "s1", "s0"]);
    }
}
