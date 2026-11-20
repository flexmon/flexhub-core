//! SHD4 round trips: values *and nulls* come back exactly, types match what the
//! SHD3 decoder produces for the same data, every buffer is 64-byte aligned, and
//! the shared selective-read API reads both formats.

use std::sync::Arc;

use arrow::array::*;
use arrow::buffer::{NullBuffer, OffsetBuffer};
use arrow::compute::cast;
use arrow::datatypes::{DataType, Field, Fields, Int32Type, Schema, TimeUnit, UInt16Type};
use arrow::record_batch::RecordBatch;
use flex_format::decode_shard_v3::{
    decode_column_to_arrow_from_gz, load_columns_selective_with_index, read_shard_index, AsyncShardReader,
};
use flex_format::encode_shard_v3::encode_shard_v3;
use flex_format::geometry::{coord_type, polygon_arrow_type, ring_type};
use flex_format::shard_v3_types::{FlexDataType, ShardV3Index};
use flex_format::shard_v4::{encode_shard_v4, encode_shard_v4_with_bloom, parse_header, Codec, CodecPolicy, EncodeOptionsV4, NodeV4};

struct Mem(Vec<u8>);

#[async_trait::async_trait]
impl AsyncShardReader for Mem {
    async fn read_range(&self, _path: &str, offset: u64, len: u64) -> anyhow::Result<Vec<u8>> {
        Ok(self.0[offset as usize..(offset + len) as usize].to_vec())
    }
}

fn index(bytes: &[u8]) -> ShardV3Index {
    futures::executor::block_on(read_shard_index(&Mem(bytes.to_vec()), "")).unwrap()
}

/// Every column of a shard, through the format-agnostic selective-read API.
fn read_all(bytes: &[u8]) -> Vec<(String, ArrayRef)> {
    let idx = index(bytes);
    let hashes: Vec<u32> = idx.columns.iter().map(|c| flex_format::common::fnv1a_hash(&c.name)).collect();
    let mut map = futures::executor::block_on(load_columns_selective_with_index(&Mem(bytes.to_vec()), "", &hashes, &idx)).unwrap();
    idx.columns.iter().map(|c| (c.name.clone(), map.remove(&flex_format::common::fnv1a_hash(&c.name)).unwrap())).collect()
}

/// SHD3's decoded columns (types to match; numeric nulls are lost there).
fn read_v3(batch: &RecordBatch) -> Vec<(String, ArrayRef)> {
    let bytes = encode_shard_v3(batch, 1, batch.num_rows() as u32).unwrap();
    let idx = index(&bytes);
    idx.columns
        .iter()
        .map(|c| {
            let gz = &bytes[c.offset as usize..c.offset as usize + c.compressed_len as usize];
            (c.name.clone(), decode_column_to_arrow_from_gz(c.data_type, gz, c.decompressed_len as usize, batch.num_rows()).unwrap())
        })
        .collect()
}

fn batch(cols: Vec<(&str, ArrayRef)>) -> RecordBatch {
    let fields: Vec<Field> = cols.iter().map(|(n, a)| Field::new(*n, a.data_type().clone(), true)).collect();
    RecordBatch::try_new(Arc::new(Schema::new(fields)), cols.into_iter().map(|(_, a)| a).collect()).unwrap()
}

/// Round trip `b` through SHD4 and check values, nulls and SHD3 type parity.
fn assert_roundtrip(b: &RecordBatch, opts: &EncodeOptionsV4) -> Vec<u8> {
    let bytes = encode_shard_v4(b, 1, b.num_rows() as u32, opts).unwrap().to_vec();
    assert_eq!(&bytes[..4], b"SHD4");
    let v4 = read_all(&bytes);
    let v3 = read_v3(b);
    assert_eq!(v4.len(), v3.len());
    for ((name, got), (_, v3_arr)) in v4.iter().zip(&v3) {
        assert_eq!(got.data_type(), v3_arr.data_type(), "{name}: type differs from SHD3's");
        let original = b.column_by_name(name).unwrap();
        let expected = match (original.data_type(), got.data_type()) {
            (a, b) if a == b => original.clone(),
            // SHD3's timestamps are the raw values labelled UTC.
            (DataType::Timestamp(..), DataType::Timestamp(..)) => make_array(original.to_data().into_builder().data_type(got.data_type().clone()).build().unwrap()),
            _ => cast(original, got.data_type()).unwrap(),
        };
        assert_eq!(got.to_data(), expected.to_data(), "{name}: values/nulls differ");
        assert_eq!(got.null_count(), original.null_count(), "{name}: null count");
    }
    bytes
}

fn all_buffers(node: &NodeV4, out: &mut Vec<(u64, Codec)>) {
    for b in node.validity.iter().chain(&node.buffers) {
        out.push((b.offset, b.codec));
    }
    for c in &node.children {
        all_buffers(c, out);
    }
}

fn header(bytes: &[u8]) -> flex_format::shard_v4::ShardV4Header {
    let n = u32::from_le_bytes(bytes[4..8].try_into().unwrap()) as usize;
    parse_header(&bytes[8..8 + n]).unwrap().0
}

fn scalars() -> RecordBatch {
    batch(vec![
        ("f32", Arc::new(Float32Array::from(vec![Some(1.5), None, Some(-2.0), Some(4.0)])) as ArrayRef),
        ("f64", Arc::new(Float64Array::from(vec![None, Some(2.5), Some(3.5), None]))),
        ("i8", Arc::new(Int8Array::from(vec![Some(-1), Some(2), None, Some(4)]))),
        ("i16", Arc::new(Int16Array::from(vec![Some(-300), None, Some(2), Some(4)]))),
        ("i32", Arc::new(Int32Array::from(vec![Some(7), Some(8), Some(9), None]))),
        ("i64", Arc::new(Int64Array::from(vec![None, None, Some(1 << 40), Some(-5)]))),
        ("u8", Arc::new(UInt8Array::from(vec![Some(1), None, Some(255), Some(0)]))),
        ("u16", Arc::new(UInt16Array::from(vec![Some(1), Some(2), None, Some(65535)]))),
        ("u32", Arc::new(UInt32Array::from(vec![None, Some(2), Some(3), Some(4)]))),
        ("u64", Arc::new(UInt64Array::from(vec![Some(u64::MAX), Some(2), Some(3), None]))),
        ("flag", Arc::new(BooleanArray::from(vec![Some(true), None, Some(false), Some(true)]))),
        ("ts", Arc::new(TimestampSecondArray::from(vec![Some(1_700_000_000), None, Some(0), Some(5)]))),
        ("ts_ms", Arc::new(TimestampMillisecondArray::from(vec![Some(1), Some(2), None, Some(4)]).with_timezone("UTC"))),
    ])
}

#[test]
fn scalars_keep_values_and_nulls() {
    assert_roundtrip(&scalars(), &EncodeOptionsV4::default());
}

#[test]
fn strings_dictionaries_keep_nulls() {
    let dict16: DictionaryArray<UInt16Type> = vec![Some("a"), None, Some("b"), Some("a")].into_iter().collect();
    let b = batch(vec![
        ("plain", Arc::new(StringArray::from(vec![Some("x"), Some("y"), None, Some("x")])) as ArrayRef),
        ("dict16", Arc::new(dict16)),
    ]);
    let bytes = assert_roundtrip(&b, &EncodeOptionsV4::default());
    let types: Vec<_> = header(&bytes).columns.iter().map(|c| c.data_type).collect();
    assert_eq!(types, [FlexDataType::DictString32, FlexDataType::DictString], "same flex types as SHD3");
}

#[test]
fn lists_keep_null_lists_and_null_elements() {
    let ints = ListArray::from_iter_primitive::<Int32Type, _, _>(vec![Some(vec![Some(1), None, Some(3)]), None, Some(vec![]), Some(vec![Some(4)])]);
    let floats = {
        let values = Float64Array::from(vec![Some(1.0), Some(2.0), None]);
        ListArray::new(Arc::new(Field::new("item", DataType::Float64, true)), OffsetBuffer::from_lengths([2, 0, 1, 0]), Arc::new(values), Some(NullBuffer::from(vec![true, false, true, true])))
    };
    let strings = {
        let values = StringArray::from(vec![Some("a"), Some("b"), None, Some("a")]);
        ListArray::new(Arc::new(Field::new("item", DataType::Utf8, true)), OffsetBuffer::from_lengths([1, 2, 0, 1]), Arc::new(values), None)
    };
    let b = batch(vec![("ints", Arc::new(ints) as ArrayRef), ("floats", Arc::new(floats)), ("strings", Arc::new(strings))]);
    assert_roundtrip(&b, &EncodeOptionsV4::default());
}

#[test]
fn polygons_roundtrip() {
    // Two polygons: a triangle, and a null.
    let coords = Float64Array::from(vec![0.0, 0.0, 1.0, 0.0, 0.0, 1.0, 0.0, 0.0]);
    let DataType::FixedSizeList(xy, _) = coord_type() else { unreachable!() };
    let points = FixedSizeListArray::new(xy, 2, Arc::new(coords), None);
    let DataType::List(vertices) = ring_type() else { unreachable!() };
    let rings = ListArray::new(vertices, OffsetBuffer::from_lengths([4]), Arc::new(points), None);
    let DataType::List(ring_field) = polygon_arrow_type() else { unreachable!() };
    let polygons = ListArray::new(ring_field, OffsetBuffer::from_lengths([1, 0]), Arc::new(rings), Some(NullBuffer::from(vec![true, false])));
    let b = batch(vec![("shape", Arc::new(polygons) as ArrayRef)]);
    assert_roundtrip(&b, &EncodeOptionsV4::default());
}

#[test]
fn struct_groups_regroup_through_the_selective_reader() {
    let fields = Fields::from(vec![Field::new("sym", DataType::Float64, true), Field::new("band", DataType::Int32, true)]);
    let structs = StructArray::new(
        fields.clone(),
        vec![Arc::new(Float64Array::from(vec![1.0, 2.0, 3.0])), Arc::new(Int32Array::from(vec![10, 20, 30]))],
        None,
    );
    let item = Arc::new(Field::new("item", DataType::Struct(fields), true));
    let list = ListArray::new(item, OffsetBuffer::from_lengths([2, 1]), Arc::new(structs), None);
    let b = batch(vec![("metrics", Arc::new(list.clone()) as ArrayRef)]);
    let bytes = encode_shard_v4(&b, 1, 2, &EncodeOptionsV4::default()).unwrap().to_vec();
    let h = header(&bytes);
    assert_eq!(h.struct_groups[0].members, ["metrics.sym", "metrics.band"]);

    let idx = index(&bytes);
    let hash = flex_format::common::fnv1a_hash("metrics");
    let got = futures::executor::block_on(load_columns_selective_with_index(&Mem(bytes.clone()), "", &[hash], &idx)).unwrap();
    let regrouped = got[&hash].as_any().downcast_ref::<ListArray>().unwrap();
    assert_eq!(regrouped.value_offsets(), list.value_offsets());
    let s = regrouped.values().as_any().downcast_ref::<StructArray>().unwrap();
    assert_eq!(s.column(0).as_any().downcast_ref::<Float64Array>().unwrap().values(), &[1.0, 2.0, 3.0]);
}

#[test]
fn sliced_inputs_store_only_their_rows() {
    let full = scalars();
    let sliced = full.slice(1, 3);
    assert_roundtrip(&sliced, &EncodeOptionsV4::default());
    let list = ListArray::from_iter_primitive::<Int32Type, _, _>(vec![Some(vec![Some(1)]), Some(vec![Some(2), Some(3)]), None]);
    assert_roundtrip(&batch(vec![("l", Arc::new(list.slice(1, 2)) as ArrayRef)]), &EncodeOptionsV4::default());
}

#[test]
fn every_codec_policy_decodes_the_same_and_buffers_are_aligned() {
    // Large enough to compress: a repetitive column and a noisy one.
    let n = 20_000;
    let b = batch(vec![
        ("steady", Arc::new(Float32Array::from_iter_values((0..n).map(|i| (i / 100) as f32))) as ArrayRef),
        ("noisy", Arc::new(UInt64Array::from_iter_values((0..n as u64).map(|i| i.wrapping_mul(0x9E37_79B9_7F4A_7C15))))),
        ("sparse", Arc::new(Int32Array::from_iter((0..n).map(|i| (i % 7 == 0).then_some(i))))),
    ]);
    for policy in [CodecPolicy::Auto, CodecPolicy::None, CodecPolicy::Lz4, CodecPolicy::Zstd] {
        let bytes = assert_roundtrip(&b, &EncodeOptionsV4 { codec: policy, zstd_level: 1 });
        let n_json = u32::from_le_bytes(bytes[4..8].try_into().unwrap()) as usize;
        let data_start = (8 + n_json).div_ceil(64) * 64;
        let h = header(&bytes);
        for c in &h.columns {
            let mut bufs = Vec::new();
            all_buffers(&c.node, &mut bufs);
            for (off, codec) in bufs {
                assert_eq!((data_start as u64 + c.offset + off) % 64, 0, "{policy:?} {}: unaligned buffer", c.name);
                if policy == CodecPolicy::None {
                    assert_eq!(codec, Codec::None);
                }
            }
        }
        if policy == CodecPolicy::Auto {
            let codec_of = |name: &str| h.columns.iter().find(|c| c.name == name).unwrap().node.buffers[0].codec;
            assert_ne!(codec_of("steady"), Codec::None, "repetitive data compresses");
            assert_eq!(codec_of("noisy"), Codec::None, "incompressible data is stored raw");
        }
    }
}

#[test]
fn raw_buffers_decode_without_copying() {
    let values = UInt64Array::from_iter_values((0..4096u64).map(|i| i.wrapping_mul(0x9E37_79B9_7F4A_7C15)));
    let b = batch(vec![("v", Arc::new(values) as ArrayRef)]);
    let bytes = encode_shard_v4(&b, 1, 4096, &EncodeOptionsV4 { codec: CodecPolicy::None, zstd_level: 1 }).unwrap();
    let idx = index(&bytes);
    let col = &idx.columns[0];
    let file = arrow::buffer::Buffer::from_vec(bytes.to_vec());
    let span = file.slice_with_length(col.offset as usize, col.compressed_len as usize);
    let arr = flex_format::shard_v4::decode_column(col.v4.as_ref().unwrap(), &span).unwrap();
    let values = arr.to_data().buffers()[0].as_ptr();
    assert!(values >= file.as_ptr() && values < unsafe { file.as_ptr().add(file.len()) }, "values point into the file bytes");
}

#[test]
fn bloom_filter_and_counts_in_the_header() {
    let b = scalars();
    let bytes = encode_shard_v4_with_bloom(&b, 2, 2, &[1, 2, 3], 0.01, &EncodeOptionsV4::default()).unwrap();
    let h = header(&bytes);
    assert_eq!((h.version, h.epoch_count, h.entity_count), (4, 2, 2));
    assert_eq!(h.bloom_fp_rate, Some(0.01));
    let idx = index(&bytes);
    assert_eq!((idx.version, idx.columns.len()), (4, b.num_columns()));
}

#[test]
fn shd3_files_still_read_through_the_same_api() {
    let b = scalars();
    let bytes = encode_shard_v3(&b, 1, 4).unwrap();
    let idx = index(&bytes);
    assert_eq!(idx.version, 3);
    assert_eq!(read_all(&bytes).len(), b.num_columns());
}

#[test]
fn timestamps_without_timezone_get_shd3s_utc_type() {
    let b = batch(vec![("t", Arc::new(TimestampMicrosecondArray::from(vec![Some(1), None])) as ArrayRef)]);
    let bytes = encode_shard_v4(&b, 1, 2, &EncodeOptionsV4::default()).unwrap();
    let got = read_all(&bytes);
    assert_eq!(got[0].1.data_type(), &DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())));
    assert_eq!(got[0].1.null_count(), 1);
}

#[test]
fn base_readers_read_shd4_like_shd3() {
    let b = scalars();
    let v3 = encode_shard_v3(&b, 1, 4).unwrap();
    let v4 = encode_shard_v4(&b, 1, 4, &EncodeOptionsV4::default()).unwrap();
    let (a3, a4) = (
        flex_format::base_reader::read_flex_base_shd3(&v3, None).unwrap(),
        flex_format::base_reader::read_flex_base_shd3(&v4, None).unwrap(),
    );
    assert_eq!((a4.epoch_count, a4.entity_count), (a3.epoch_count, a3.entity_count));
    let types = |m: &std::collections::HashMap<String, ArrayRef>| {
        let mut v: Vec<_> = m.iter().map(|(k, a)| (k.clone(), a.data_type().clone())).collect();
        v.sort_by(|x, y| x.0.cmp(&y.0));
        v
    };
    assert_eq!(types(&a4.arrays), types(&a3.arrays));
    assert_eq!(a4.arrays["f32"].null_count(), 1, "SHD4 keeps the null SHD3 loses");
    assert_eq!(a3.arrays["f32"].null_count(), 0);

    // A format-level reader on top of the base reader, with a projection.
    let names = vec!["f64".to_string(), "u16".to_string()];
    flex_format::mfb::read_mfb_base_with_names(&v4, Some(&names)).unwrap();
    flex_format::mfb::read_mfb_base(&v4).unwrap();
}

#[test]
fn mfb_batch_decode_keeps_timestamp_units_and_structs() {
    // decode_mfb_to_batch (pyflex.decode_mfb, checkpoint restore) used to rebuild types
    // from the legacy FlexType table: ms/us/ns timestamps and List<Struct> failed.
    let fields = Fields::from(vec![Field::new("sym", DataType::Float64, true)]);
    let structs = StructArray::new(fields.clone(), vec![Arc::new(Float64Array::from(vec![1.0, 2.0]))], None);
    let list = ListArray::new(Arc::new(Field::new("item", DataType::Struct(fields), true)), OffsetBuffer::from_lengths([1, 1]), Arc::new(structs), None);
    let b = batch(vec![
        ("ts_ns", Arc::new(TimestampNanosecondArray::from(vec![Some(1), None]).with_timezone("UTC")) as ArrayRef),
        ("metrics", Arc::new(list)),
    ]);
    for bytes in [encode_shard_v3(&b, 1, 2).unwrap().to_vec(), encode_shard_v4(&b, 1, 2, &EncodeOptionsV4::default()).unwrap().to_vec()] {
        let out = flex_format::encode::decode_mfb_to_batch(&bytes).unwrap();
        assert_eq!(out.column_by_name("ts_ns").unwrap().data_type(), &DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into())));
        assert!(matches!(out.column_by_name("metrics").unwrap().data_type(), DataType::List(_)));
    }
}

/// A float column's null rows hold NaN in the values buffer (validity kept), so
/// a reader viewing the values alone sees "no data". Other types are unchanged.
#[test]
fn float_null_slots_hold_nan() {
    let b = batch(vec![
        ("f32", Arc::new(Float32Array::from(vec![Some(1.5), None, Some(-2.0), None])) as ArrayRef),
        ("f64", Arc::new(Float64Array::from(vec![None, Some(3.25), None, Some(0.0)])) as ArrayRef),
        ("i32", Arc::new(Int32Array::from(vec![Some(7), None, Some(9), None])) as ArrayRef),
    ]);
    let bytes = encode_shard_v4(&b, 1, 4, &EncodeOptionsV4::default()).unwrap();
    let cols = read_all(&bytes);

    let f32s = cols[0].1.as_primitive::<arrow::datatypes::Float32Type>();
    assert_eq!(f32s.null_count(), 2);
    assert_eq!((f32s.value(0), f32s.value(2)), (1.5, -2.0));
    assert!(f32s.is_null(1) && f32s.values()[1].is_nan() && f32s.values()[3].is_nan());

    let f64s = cols[1].1.as_primitive::<arrow::datatypes::Float64Type>();
    assert_eq!(f64s.null_count(), 2);
    assert_eq!((f64s.value(1), f64s.value(3)), (3.25, 0.0));
    assert!(f64s.is_null(0) && f64s.values()[0].is_nan() && f64s.values()[2].is_nan());

    let i32s = cols[2].1.as_primitive::<arrow::datatypes::Int32Type>();
    assert_eq!(i32s.null_count(), 2);
    assert_eq!((i32s.value(0), i32s.value(2)), (7, 9));
}

/// The multi-epoch transposer's missing samples are nulls, written as NaN in a
/// float column's values.
#[test]
fn transposer_missing_sample_is_nan() {
    use flex_format::encode::ColumnTypeSpec;
    let spec = |n: &str, t: &str| ColumnTypeSpec { name: n.into(), col_type: t.into(), source: None };
    let schema = flex_format::schema::FlexSchema::from_output_config(
        "mfb", &[], &[spec("id", "string"), spec("v", "float64")], Some("id"), None,
    );
    let epoch = |rows: &[(&str, f64)]| batch(vec![
        ("id", Arc::new(StringArray::from(rows.iter().map(|r| r.0).collect::<Vec<_>>())) as ArrayRef),
        ("v", Arc::new(Float64Array::from(rows.iter().map(|r| r.1).collect::<Vec<_>>())) as ArrayRef),
    ]);
    // `a` has no sample in epoch 1.
    let epochs = vec![epoch(&[("a", 1.0), ("b", 2.0)]), epoch(&[("b", 3.0)])];
    let mut cache = flex_format::encode_transposer::TransposerCache::default();
    let bytes = flex_format::encode_transposer::encode_multi_epoch_shard(&epochs, &schema, &mut cache).unwrap();
    let idx = index(&bytes);
    assert_eq!((idx.epoch_count, idx.entity_count), (2, 2));
    let cols = read_all(&bytes);
    let v = &cols.iter().find(|(n, _)| n == "v").unwrap().1;
    let v = v.as_primitive::<arrow::datatypes::Float64Type>();
    assert_eq!(v.len(), 4, "epoch-major: 2 epochs × 2 entities");
    assert_eq!((v.value(0), v.value(1), v.value(3)), (1.0, 2.0, 3.0));
    assert!(v.is_null(2) && v.values()[2].is_nan());
}
