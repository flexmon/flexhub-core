//! Conformance fixtures for SHD3 and SHD4: the batch, the files, and the expected
//! values every reader must produce. Shared by `examples/conformance.rs` (writes the
//! committed fixtures) and `tests/conformance.rs` (checks them).
#![allow(dead_code)]

use std::path::Path;
use std::sync::Arc;

use anyhow::Result;
use arrow::array::*;
use arrow::buffer::{NullBuffer, OffsetBuffer};
use arrow::datatypes::{DataType, Field, Fields, Int32Type, Schema, UInt16Type};
use arrow::record_batch::RecordBatch;
use serde_json::{json, Map, Value};

use flex_format::encode_shard_v3::encode_shard_v3;
use flex_format::geometry::{coord_type, polygon_arrow_type, ring_type};
use flex_format::shard_v4::{encode_shard_v4, CodecPolicy, EncodeOptionsV4};

/// Rows per column: small enough to read in expected.json (`ramp_batch` is the large one).
pub const ROWS: usize = 6;

pub fn batch() -> RecordBatch {
    let dict16: DictionaryArray<UInt16Type> = vec![Some("alpha"), None, Some("beta"), Some("alpha"), Some("γάμμα"), None].into_iter().collect();
    let ints = ListArray::from_iter_primitive::<Int32Type, _, _>(vec![
        Some(vec![Some(1), None, Some(3)]),
        None,
        Some(vec![]),
        Some(vec![Some(4)]),
        Some(vec![Some(-5), Some(6)]),
        None,
    ]);
    let floats = ListArray::new(
        Arc::new(Field::new("item", DataType::Float64, true)),
        OffsetBuffer::from_lengths([2, 0, 1, 0, 1, 1]),
        Arc::new(Float64Array::from(vec![Some(1.5), Some(2.5), None, Some(-0.25), Some(1e300)])),
        Some(NullBuffer::from(vec![true, false, true, true, true, true])),
    );
    let strings = ListArray::new(
        Arc::new(Field::new("item", DataType::Utf8, true)),
        OffsetBuffer::from_lengths([1, 2, 0, 1, 0, 2]),
        Arc::new(StringArray::from(vec![Some("a"), Some("b"), None, Some("a"), Some("c"), Some("b")])),
        None,
    );
    let bools = ListArray::new(
        Arc::new(Field::new("item", DataType::Boolean, true)),
        OffsetBuffer::from_lengths([3, 0, 1, 2, 0, 1]),
        Arc::new(BooleanArray::from(vec![true, false, true, false, true, true, false])),
        None,
    );
    // Polygons: a unit triangle, a null, a square with a triangular hole, and three empties.
    let coords = Float64Array::from(vec![
        0.0, 0.0, 1.0, 0.0, 0.0, 1.0, 0.0, 0.0, // triangle ring
        0.0, 0.0, 4.0, 0.0, 4.0, 4.0, 0.0, 4.0, 0.0, 0.0, // square ring
        1.0, 1.0, 2.0, 1.0, 1.0, 2.0, 1.0, 1.0, // hole
    ]);
    let DataType::FixedSizeList(xy, _) = coord_type() else { unreachable!() };
    let points = FixedSizeListArray::new(xy, 2, Arc::new(coords), None);
    let DataType::List(vertices) = ring_type() else { unreachable!() };
    let rings = ListArray::new(vertices, OffsetBuffer::from_lengths([4, 5, 4]), Arc::new(points), None);
    let DataType::List(ring_field) = polygon_arrow_type() else { unreachable!() };
    let shapes = ListArray::new(
        ring_field,
        OffsetBuffer::from_lengths([1, 0, 2, 0, 0, 0]),
        Arc::new(rings),
        Some(NullBuffer::from(vec![true, false, true, true, true, true])),
    );
    let members = Fields::from(vec![Field::new("sym", DataType::Float64, true), Field::new("band", DataType::Int32, true)]);
    let structs = StructArray::new(
        members.clone(),
        vec![Arc::new(Float64Array::from(vec![1.0, 2.0, 3.0, 4.0])), Arc::new(Int32Array::from(vec![10, 20, 30, 40]))],
        None,
    );
    let metrics = ListArray::new(
        Arc::new(Field::new("item", DataType::Struct(members), true)),
        OffsetBuffer::from_lengths([2, 0, 1, 1, 0, 0]),
        Arc::new(structs),
        None,
    );

    let cols: Vec<(&str, ArrayRef)> = vec![
        ("f32", Arc::new(Float32Array::from(vec![Some(1.5), None, Some(-2.0), Some(4.0), Some(f32::MAX), None]))),
        ("f64", Arc::new(Float64Array::from(vec![None, Some(2.5), Some(3.5), None, Some(-1e-300), Some(0.0)]))),
        ("i8", Arc::new(Int8Array::from(vec![Some(-128), Some(2), None, Some(127), Some(0), Some(-1)]))),
        ("i16", Arc::new(Int16Array::from(vec![Some(-300), None, Some(2), Some(4), Some(32767), Some(-32768)]))),
        ("i32", Arc::new(Int32Array::from(vec![Some(7), Some(8), Some(9), None, Some(i32::MIN), Some(i32::MAX)]))),
        ("i64", Arc::new(Int64Array::from(vec![None, None, Some(1 << 40), Some(-5), Some(i64::MIN), Some(i64::MAX)]))),
        ("u8", Arc::new(UInt8Array::from(vec![Some(1), None, Some(255), Some(0), Some(7), Some(8)]))),
        ("u16", Arc::new(UInt16Array::from(vec![Some(1), Some(2), None, Some(65535), Some(0), Some(9)]))),
        ("u32", Arc::new(UInt32Array::from(vec![None, Some(2), Some(3), Some(4), Some(u32::MAX), Some(0)]))),
        ("u64", Arc::new(UInt64Array::from(vec![Some(u64::MAX), Some(2), Some(3), None, Some(0), Some(1 << 63)]))),
        ("flag", Arc::new(BooleanArray::from(vec![Some(true), None, Some(false), Some(true), Some(true), Some(false)]))),
        ("ts", Arc::new(TimestampSecondArray::from(vec![Some(1_700_000_000), None, Some(0), Some(5), Some(-1), Some(86_400)]))),
        ("ts_ns", Arc::new(TimestampNanosecondArray::from(vec![Some(1), Some(2), None, Some(i64::MAX), Some(0), Some(3)]).with_timezone("UTC"))),
        ("name", Arc::new(StringArray::from(vec![Some("x"), Some("y"), None, Some("x"), Some(""), Some("zé")]))),
        ("code", Arc::new(dict16)),
        ("list_ints", Arc::new(ints)),
        ("list_floats", Arc::new(floats)),
        ("list_strings", Arc::new(strings)),
        ("list_bools", Arc::new(bools)),
        ("shape", Arc::new(shapes)),
        ("metrics", Arc::new(metrics)),
    ];
    let fields: Vec<Field> = cols.iter().map(|(n, a)| Field::new(*n, a.data_type().clone(), true)).collect();
    RecordBatch::try_new(Arc::new(Schema::new(fields)), cols.into_iter().map(|(_, a)| a).collect()).unwrap()
}

/// A large, repetitive column (separate file) so LZ4 and ZSTD are actually chosen.
pub fn ramp_batch() -> RecordBatch {
    let n = 50_000;
    let cols: Vec<(&str, ArrayRef)> = vec![
        ("ramp", Arc::new(Float32Array::from_iter((0..n).map(|i| (i % 97 != 0).then_some((i / 250) as f32))))),
        ("steps", Arc::new(Int64Array::from_iter_values((0..n as i64).map(|i| i / 1000)))),
    ];
    let fields: Vec<Field> = cols.iter().map(|(n, a)| Field::new(*n, a.data_type().clone(), true)).collect();
    RecordBatch::try_new(Arc::new(Schema::new(fields)), cols.into_iter().map(|(_, a)| a).collect()).unwrap()
}

pub const FILES: [(&str, Option<CodecPolicy>); 5] = [
    ("conformance.shd3", None),
    ("conformance.shd4", Some(CodecPolicy::Auto)),
    ("conformance-raw.shd4", Some(CodecPolicy::None)),
    ("conformance-lz4.shd4", Some(CodecPolicy::Lz4)),
    ("conformance-zstd.shd4", Some(CodecPolicy::Zstd)),
];

pub fn encode(b: &RecordBatch, policy: Option<CodecPolicy>) -> Vec<u8> {
    let rows = b.num_rows() as u32;
    match policy {
        None => encode_shard_v3(b, 1, rows).unwrap().to_vec(),
        Some(codec) => encode_shard_v4(b, 1, rows, &EncodeOptionsV4 { codec, zstd_level: 1 }).unwrap().to_vec(),
    }
}

/// One row's value as JSON (nulls as null; 64-bit ints and timestamps as strings).
pub fn value(arr: &dyn Array, i: usize) -> Value {
    use arrow::datatypes::*;
    if arr.is_null(i) {
        return Value::Null;
    }
    macro_rules! num {
        ($t:ty) => {
            json!(arr.as_any().downcast_ref::<$t>().unwrap().value(i))
        };
    }
    macro_rules! big {
        ($t:ty) => {
            json!(arr.as_any().downcast_ref::<$t>().unwrap().value(i).to_string())
        };
    }
    match arr.data_type() {
        // As its exact f64 value: JSON round-trips f64 precisely, not f32's shortest form.
        DataType::Float32 => json!(arr.as_any().downcast_ref::<Float32Array>().unwrap().value(i) as f64),
        DataType::Float64 => num!(Float64Array),
        DataType::Int8 => num!(Int8Array),
        DataType::Int16 => num!(Int16Array),
        DataType::Int32 => num!(Int32Array),
        DataType::UInt8 => num!(UInt8Array),
        DataType::UInt16 => num!(UInt16Array),
        DataType::UInt32 => num!(UInt32Array),
        DataType::Int64 => big!(Int64Array),
        DataType::UInt64 => big!(UInt64Array),
        DataType::Timestamp(TimeUnit::Second, _) => big!(TimestampSecondArray),
        DataType::Timestamp(TimeUnit::Millisecond, _) => big!(TimestampMillisecondArray),
        DataType::Timestamp(TimeUnit::Microsecond, _) => big!(TimestampMicrosecondArray),
        DataType::Timestamp(TimeUnit::Nanosecond, _) => big!(TimestampNanosecondArray),
        DataType::Boolean => num!(BooleanArray),
        DataType::Utf8 => num!(StringArray),
        DataType::Dictionary(_, _) => {
            let strings = arrow::compute::cast(&arr.slice(i, 1), &DataType::Utf8).unwrap();
            value(strings.as_ref(), 0)
        }
        DataType::List(_) => {
            let l = arr.as_any().downcast_ref::<ListArray>().unwrap().value(i);
            Value::Array((0..l.len()).map(|j| value(l.as_ref(), j)).collect())
        }
        DataType::FixedSizeList(_, _) => {
            let l = arr.as_any().downcast_ref::<FixedSizeListArray>().unwrap().value(i);
            Value::Array((0..l.len()).map(|j| value(l.as_ref(), j)).collect())
        }
        dt => panic!("conformance: no JSON form for {dt}"),
    }
}

pub fn column_json(arr: &dyn Array) -> Vec<Value> {
    (0..arr.len()).map(|i| value(arr, i)).collect()
}

/// `{ column: { type, values } }` for every physical column of a decoded file.
pub fn decoded_json(bytes: &[u8]) -> Map<String, Value> {
    struct Mem(Vec<u8>);
    #[async_trait::async_trait]
    impl flex_format::decode_shard_v3::AsyncShardReader for Mem {
        async fn read_range(&self, _p: &str, off: u64, len: u64) -> anyhow::Result<Vec<u8>> {
            Ok(self.0[off as usize..(off + len) as usize].to_vec())
        }
    }
    let mem = Mem(bytes.to_vec());
    let idx = futures::executor::block_on(flex_format::decode_shard_v3::read_shard_index(&mem, "")).unwrap();
    let rows = idx.entity_count as usize * idx.epoch_count.max(1) as usize;
    idx.columns
        .iter()
        .map(|c| {
            let payload = bytes[c.offset as usize..c.offset as usize + c.compressed_len as usize].to_vec();
            let arr = flex_format::decode_shard_v3::decode_column_payload(c, payload, rows).unwrap();
            let ty = serde_json::to_value(c.data_type).unwrap();
            (c.name.clone(), json!({ "type": ty, "values": column_json(arr.as_ref()) }))
        })
        .collect()
}

pub fn write_fixtures(dir: &Path) -> Result<()> {
    std::fs::create_dir_all(dir)?;
    let mut expected = Map::new();
    for (name, policy) in FILES {
        let bytes = encode(&batch(), policy);
        std::fs::write(dir.join(name), &bytes)?;
        expected.insert(name.to_string(), Value::Object(decoded_json(&bytes)));
    }
    for (name, policy) in [("ramp.shd4", Some(CodecPolicy::Auto)), ("ramp.shd3", None)] {
        let bytes = encode(&ramp_batch(), policy);
        std::fs::write(dir.join(name), &bytes)?;
        // Values are large: record a checksum-like summary instead of every row.
        let cols = decoded_json(&bytes);
        let summary: Map<String, Value> = cols
            .into_iter()
            .map(|(k, v)| {
                let vals = v["values"].as_array().unwrap();
                let nulls = vals.iter().filter(|x| x.is_null()).count();
                let first: Vec<Value> = vals.iter().take(3).cloned().collect();
                let last = vals.last().cloned().unwrap_or(Value::Null);
                (k, json!({ "type": v["type"], "rows": vals.len(), "nulls": nulls, "first": first, "last": last }))
            })
            .collect();
        expected.insert(name.to_string(), Value::Object(summary));
    }
    std::fs::write(dir.join("expected.json"), serde_json::to_string_pretty(&Value::Object(expected))?)?;
    Ok(())
}
