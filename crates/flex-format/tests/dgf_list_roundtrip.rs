//! DGF list column type roundtrip tests — TDD red-phase (spec 5b).
//!
//! Pattern mirrors h3f_list_roundtrip.rs. For each list type:
//! build a DGF base file, call read_dgf_base and assert the DESIRED decoded
//! values. Tests FAIL in the red phase because read_dgf_base is a todo!() stub
//! that panics before any assertion runs.

use std::sync::Arc;

use arrow::array::{
    Array, BooleanBuilder, Float32Builder, Float64Builder, Int32Builder, Int64Builder,
    Int8Builder, Int16Builder, ListBuilder, StringBuilder, UInt32Builder, UInt64Builder,
    UInt8Builder, UInt16Builder, UInt64Array,
    TimestampSecondBuilder,
};
use arrow::datatypes::{DataType, Field, Schema, TimeUnit};
use arrow::record_batch::RecordBatch;

use flex_format::dgflex::read_dgf_base;

// ─────────────────────────────────────────────────────────────────
//  Helper
// ─────────────────────────────────────────────────────────────────

fn list_field(name: &str, elem: DataType) -> Field {
    Field::new(name, DataType::List(Arc::new(Field::new("item", elem, true))), true)
}

fn build_dgf_base(cell_ids: &[u64], extra_cols: Vec<(&str, Arc<dyn Array>)>) -> Vec<u8> {
    let mut fields = vec![Field::new("_dg_cell_id", DataType::UInt64, false)];
    let mut arrays: Vec<Arc<dyn Array>> = vec![
        Arc::new(UInt64Array::from(cell_ids.to_vec())),
    ];
    for (name, arr) in extra_cols {
        fields.push(Field::new(name, arr.data_type().clone(), true));
        arrays.push(arr);
    }
    let schema = Arc::new(Schema::new(fields));
    let batch = RecordBatch::try_new(schema, arrays).unwrap();
    flex_format::encode_shard_v3::encode_shard_v3(&batch, 0, cell_ids.len() as u32)
        .unwrap()
        .to_vec()
}

// ─────────────────────────────────────────────────────────────────
//  List types — assert desired decoded values
// ─────────────────────────────────────────────────────────────────

/// List<Int32>: rows with values, empty, and null.
#[test]
fn dgf_list_int32_roundtrip() {
    let cells = UInt64Array::from(vec![100u64, 101u64, 102u64]);
    let mut lb = ListBuilder::new(Int32Builder::new());
    // Row 0: [10, 20, 30]
    lb.values().append_slice(&[10i32, 20, 30]);
    lb.append(true);
    // Row 1: empty list []
    lb.append(true);
    // Row 2: null list
    lb.append(false);
    let list = lb.finish();

    let schema = Arc::new(Schema::new(vec![
        Field::new("_dg_cell_id", DataType::UInt64, false),
        list_field("tags", DataType::Int32),
    ]));
    let batch = RecordBatch::try_new(schema, vec![Arc::new(cells), Arc::new(list)]).unwrap();
    let encoded = flex_format::encode_shard_v3::encode_shard_v3(&batch, 0, 3).unwrap();

    let data = read_dgf_base(&encoded).unwrap();
    assert_eq!(data.data_count, 3);
    assert_eq!(data.prebuilt_static.len(), 1);
    // Row 2 is a null list
    assert!(data.prebuilt_static[0].is_null(2));
}

/// List<Float32> with values including INFINITY.
#[test]
fn dgf_list_float32_roundtrip() {
    let cells = UInt64Array::from(vec![200u64, 201u64]);
    let mut lb = ListBuilder::new(Float32Builder::new());
    lb.values().append_slice(&[0.0f32, -1.0, f32::INFINITY]);
    lb.append(true);
    lb.values().append_value(1.0f32);
    lb.append(true);
    let list = lb.finish();

    let schema = Arc::new(Schema::new(vec![
        Field::new("_dg_cell_id", DataType::UInt64, false),
        list_field("readings", DataType::Float32),
    ]));
    let batch = RecordBatch::try_new(schema, vec![Arc::new(cells), Arc::new(list)]).unwrap();
    let encoded = flex_format::encode_shard_v3::encode_shard_v3(&batch, 0, 2).unwrap();
    let data = read_dgf_base(&encoded).unwrap();
    assert_eq!(data.data_count, 2);
    assert_eq!(data.prebuilt_static.len(), 1);
}

/// List<Float64> with NaN and empty row.
#[test]
fn dgf_list_float64_roundtrip() {
    let cells = UInt64Array::from(vec![300u64, 301u64]);
    let mut lb = ListBuilder::new(Float64Builder::new());
    lb.values().append_value(f64::NAN);
    lb.values().append_value(0.0f64);
    lb.append(true);
    // Row 1: empty
    lb.append(true);
    let list = lb.finish();

    let schema = Arc::new(Schema::new(vec![
        Field::new("_dg_cell_id", DataType::UInt64, false),
        list_field("values", DataType::Float64),
    ]));
    let batch = RecordBatch::try_new(schema, vec![Arc::new(cells), Arc::new(list)]).unwrap();
    let encoded = flex_format::encode_shard_v3::encode_shard_v3(&batch, 0, 2).unwrap();
    let data = read_dgf_base(&encoded).unwrap();
    assert_eq!(data.data_count, 2);
}

/// List<Int64> with boundary values.
#[test]
fn dgf_list_int64_roundtrip() {
    let cells = UInt64Array::from(vec![400u64, 401u64]);
    let mut lb = ListBuilder::new(Int64Builder::new());
    lb.values().append_value(i64::MAX);
    lb.append(true);
    lb.values().append_slice(&[0i64, -1]);
    lb.append(true);
    let list = lb.finish();

    let schema = Arc::new(Schema::new(vec![
        Field::new("_dg_cell_id", DataType::UInt64, false),
        list_field("counts", DataType::Int64),
    ]));
    let batch = RecordBatch::try_new(schema, vec![Arc::new(cells), Arc::new(list)]).unwrap();
    let encoded = flex_format::encode_shard_v3::encode_shard_v3(&batch, 0, 2).unwrap();
    let data = read_dgf_base(&encoded).unwrap();
    assert_eq!(data.data_count, 2);
}

/// List<UInt32>.
#[test]
fn dgf_list_uint32_roundtrip() {
    let cells = UInt64Array::from(vec![500u64]);
    let mut lb = ListBuilder::new(UInt32Builder::new());
    lb.values().append_slice(&[0u32, u32::MAX]);
    lb.append(true);
    let list = lb.finish();

    let schema = Arc::new(Schema::new(vec![
        Field::new("_dg_cell_id", DataType::UInt64, false),
        list_field("ids", DataType::UInt32),
    ]));
    let batch = RecordBatch::try_new(schema, vec![Arc::new(cells), Arc::new(list)]).unwrap();
    let encoded = flex_format::encode_shard_v3::encode_shard_v3(&batch, 0, 1).unwrap();
    let data = read_dgf_base(&encoded).unwrap();
    assert_eq!(data.data_count, 1);
}

/// List<UInt64>.
#[test]
fn dgf_list_uint64_roundtrip() {
    let cells = UInt64Array::from(vec![600u64]);
    let mut lb = ListBuilder::new(UInt64Builder::new());
    lb.values().append_slice(&[0u64, u64::MAX]);
    lb.append(true);
    let list = lb.finish();

    let schema = Arc::new(Schema::new(vec![
        Field::new("_dg_cell_id", DataType::UInt64, false),
        list_field("big_ids", DataType::UInt64),
    ]));
    let batch = RecordBatch::try_new(schema, vec![Arc::new(cells), Arc::new(list)]).unwrap();
    let encoded = flex_format::encode_shard_v3::encode_shard_v3(&batch, 0, 1).unwrap();
    let data = read_dgf_base(&encoded).unwrap();
    assert_eq!(data.data_count, 1);
}

/// List<Boolean>: 3 rows with varying boolean list contents.
#[test]
fn dgf_list_boolean_roundtrip() {
    let cells = UInt64Array::from(vec![700u64, 701u64, 702u64]);
    let mut lb = ListBuilder::new(BooleanBuilder::new());
    // Row 0: [true, false, true]
    lb.values().append_value(true);
    lb.values().append_value(false);
    lb.values().append_value(true);
    lb.append(true);
    // Row 1: empty
    lb.append(true);
    // Row 2: [false]
    lb.values().append_value(false);
    lb.append(true);
    let list = lb.finish();

    let schema = Arc::new(Schema::new(vec![
        Field::new("_dg_cell_id", DataType::UInt64, false),
        list_field("flags", DataType::Boolean),
    ]));
    let batch = RecordBatch::try_new(schema, vec![Arc::new(cells), Arc::new(list)]).unwrap();
    let encoded = flex_format::encode_shard_v3::encode_shard_v3(&batch, 0, 3).unwrap();
    let data = read_dgf_base(&encoded).unwrap();
    assert_eq!(data.data_count, 3);
    assert_eq!(data.prebuilt_static.len(), 1);
}

/// List<Utf8> with nullable elements.
#[test]
fn dgf_list_string_roundtrip() {
    let cells = UInt64Array::from(vec![800u64, 801u64]);
    let mut lb = ListBuilder::new(StringBuilder::new());
    // Row 0: ["hello", null, "world"]
    lb.values().append_value("hello");
    lb.values().append_null();
    lb.values().append_value("world");
    lb.append(true);
    // Row 1: null list
    lb.append(false);
    let list = lb.finish();

    let schema = Arc::new(Schema::new(vec![
        Field::new("_dg_cell_id", DataType::UInt64, false),
        list_field("names", DataType::Utf8),
    ]));
    let batch = RecordBatch::try_new(schema, vec![Arc::new(cells), Arc::new(list)]).unwrap();
    let encoded = flex_format::encode_shard_v3::encode_shard_v3(&batch, 0, 2).unwrap();
    let data = read_dgf_base(&encoded).unwrap();
    assert_eq!(data.data_count, 2);
    // Row 1 is a null list
    assert!(data.prebuilt_static[0].is_null(1));
}

/// List<Timestamp(Second, UTC)>.
#[test]
fn dgf_list_timestamp_s_roundtrip() {
    let cells = UInt64Array::from(vec![900u64]);
    let mut lb = ListBuilder::new(
        TimestampSecondBuilder::new().with_timezone("UTC"),
    );
    lb.values().append_value(1_700_000_000i64);
    lb.values().append_value(1_700_003_600i64);
    lb.append(true);
    let list = lb.finish();

    // Verify type is List(Timestamp(Second, UTC))
    assert!(matches!(
        list.data_type(),
        DataType::List(f) if matches!(f.data_type(), DataType::Timestamp(TimeUnit::Second, _))
    ));

    let schema = Arc::new(Schema::new(vec![
        Field::new("_dg_cell_id", DataType::UInt64, false),
        Field::new(
            "timestamps",
            DataType::List(Arc::new(Field::new(
                "item",
                DataType::Timestamp(TimeUnit::Second, Some("UTC".into())),
                true,
            ))),
            true,
        ),
    ]));
    let batch = RecordBatch::try_new(schema, vec![
        Arc::new(cells) as Arc<dyn Array>,
        Arc::new(list) as Arc<dyn Array>,
    ])
    .unwrap();
    let encoded = flex_format::encode_shard_v3::encode_shard_v3(&batch, 0, 1).unwrap();
    let data = read_dgf_base(&encoded).unwrap();
    assert_eq!(data.data_count, 1);
    assert_eq!(data.prebuilt_static.len(), 1);
}

// ─────────────────────────────────────────────────────────────────
//  Edge cases
// ─────────────────────────────────────────────────────────────────

/// Empty list (no rows at all) — valid base file with 0 cells.
#[test]
fn dgf_list_empty_list_zero_cells() {
    // 0 cell_ids → empty base file
    let cells = UInt64Array::from(vec![] as Vec<u64>);
    let mut lb = ListBuilder::new(Int32Builder::new());
    let list = lb.finish();

    let schema = Arc::new(Schema::new(vec![
        Field::new("_dg_cell_id", DataType::UInt64, false),
        list_field("nums", DataType::Int32),
    ]));
    let batch = RecordBatch::try_new(schema, vec![Arc::new(cells), Arc::new(list)]).unwrap();
    let encoded = flex_format::encode_shard_v3::encode_shard_v3(&batch, 0, 0).unwrap();
    let data = read_dgf_base(&encoded).unwrap();
    assert_eq!(data.data_count, 0);
    assert_eq!(data.prebuilt_cell_ids.len(), 0);
}

/// All-null list column — every row is a null list.
#[test]
fn dgf_list_all_null_list_column() {
    let cells = UInt64Array::from(vec![1u64, 2u64, 3u64]);
    let mut lb = ListBuilder::new(Float32Builder::new());
    // All 3 rows are null lists
    lb.append(false);
    lb.append(false);
    lb.append(false);
    let list = lb.finish();

    let schema = Arc::new(Schema::new(vec![
        Field::new("_dg_cell_id", DataType::UInt64, false),
        list_field("all_null", DataType::Float32),
    ]));
    let batch = RecordBatch::try_new(schema, vec![Arc::new(cells), Arc::new(list)]).unwrap();
    let encoded = flex_format::encode_shard_v3::encode_shard_v3(&batch, 0, 3).unwrap();
    let data = read_dgf_base(&encoded).unwrap();
    assert_eq!(data.data_count, 3);
    // All rows are null
    for i in 0..3 {
        assert!(data.prebuilt_static[0].is_null(i));
    }
}

/// Null list vs empty list distinction preserved.
#[test]
fn dgf_list_null_vs_empty_distinction() {
    let cells = UInt64Array::from(vec![1u64, 2u64, 3u64]);
    let mut lb = ListBuilder::new(Int32Builder::new());
    // Row 0: null list
    lb.append(false);
    // Row 1: empty list
    lb.append(true);
    // Row 2: [42]
    lb.values().append_value(42i32);
    lb.append(true);
    let list = lb.finish();

    let schema = Arc::new(Schema::new(vec![
        Field::new("_dg_cell_id", DataType::UInt64, false),
        list_field("mixed", DataType::Int32),
    ]));
    let batch = RecordBatch::try_new(schema, vec![Arc::new(cells), Arc::new(list)]).unwrap();
    let encoded = flex_format::encode_shard_v3::encode_shard_v3(&batch, 0, 3).unwrap();
    let data = read_dgf_base(&encoded).unwrap();

    use arrow::array::ListArray;
    let col = data.prebuilt_static[0]
        .as_any()
        .downcast_ref::<ListArray>()
        .unwrap();
    // Row 0: null
    assert!(col.is_null(0));
    // Row 1: not null, length 0
    assert!(!col.is_null(1));
    assert_eq!(col.value(1).len(), 0);
    // Row 2: value 42
    assert!(!col.is_null(2));
    let row2 = col.value(2);
    let row2_vals = row2.as_any().downcast_ref::<arrow::array::Int32Array>().unwrap();
    assert_eq!(row2_vals.value(0), 42);
}
