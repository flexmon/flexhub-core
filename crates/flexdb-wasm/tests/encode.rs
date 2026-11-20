//! `encode::encode_columns` (behind the wasm `encodeShard`): typed-array columns in the
//! data SDK's shape round-trip through flex-format's reader as SHD4, and per-column
//! `validity` round-trips through the store as SQL nulls.

use std::sync::atomic::AtomicBool;
use std::sync::Arc;

use arrow::array::{Array, AsArray, RecordBatch};
use arrow::datatypes::{Float32Type, Float64Type, Int64Type, TimestampSecondType, UInt16Type, UInt32Type, UInt64Type};
use flex_format::shard::read_flex_base;
use flexdb_wasm::encode::{encode_columns, EncodeColumn};
use flexdb_wasm::flex_table::FlexTable;
use flexdb_wasm::new_session;
use flexdb_wasm::store::FlexStore;

fn col(name: &str, type_name: &str, bytes: Vec<u8>) -> EncodeColumn {
    EncodeColumn { name: name.into(), type_name: type_name.into(), bytes, dictionary: None, validity: None }
}
fn le<T: Copy, const N: usize>(values: &[T], f: fn(T) -> [u8; N]) -> Vec<u8> {
    values.iter().flat_map(|&v| f(v)).collect()
}

#[test]
fn every_sdk_type_round_trips_as_shd4() {
    let cells: Vec<u64> = vec![0x8528342bfffffff, 0x8528340ffffffff, 7];
    let demand: Vec<f32> = (0..6).map(|i| i as f32 * 1.5).collect(); // 2 epochs × 3 cells
    let mut airline = col("airline", "dict_string32", le(&[1u32, 0, u32::MAX], u32::to_le_bytes));
    airline.dictionary = Some(vec!["Delta".into(), "United".into()]);
    let mut band = col("band", "dict_string", le(&[0u16, u16::MAX, 0], u16::to_le_bytes));
    band.dictionary = Some(vec!["Ka".into()]);
    let cols = vec![
        col("h3_cell_id", "u_int64", le(&cells, u64::to_le_bytes)), // per entity (3)
        col("demand_mbps", "float32", le(&demand, f32::to_le_bytes)), // per epoch × entity (6)
        airline,
        band,
        col("ok", "boolean", vec![1, 0, 1]),
        col("ts", "timestamp_s", le(&[1_700_000_000i64, 1, 2], i64::to_le_bytes)),
        col("n", "int64", le(&[-5i64, 0, 5], i64::to_le_bytes)),
    ];
    let bytes = encode_columns(&cols, 2, 3, None).unwrap();
    assert_eq!(&bytes[..4], b"SHD4");

    let base = read_flex_base(&bytes, None).unwrap();
    assert_eq!((base.epoch_count, base.entity_count), (2, 3));
    let a = |n: &str| base.arrays[n].clone();
    assert_eq!(a("h3_cell_id").as_primitive::<UInt64Type>().values().to_vec(), cells);
    assert_eq!(a("demand_mbps").as_primitive::<Float32Type>().values().to_vec(), demand);

    let air = a("airline");
    let air = air.as_dictionary::<UInt32Type>();
    let names = air.values().as_string::<i32>();
    assert_eq!(names.value(air.keys().value(0) as usize), "United");
    assert_eq!(names.value(air.keys().value(1) as usize), "Delta");
    assert!(air.is_null(2), "code 0xFFFFFFFF is null");

    let band = a("band");
    let band = band.as_dictionary::<UInt16Type>();
    assert!(band.is_valid(0) && band.is_null(1) && band.is_valid(2));

    let ok = a("ok");
    let ok = ok.as_boolean();
    assert_eq!((ok.value(0), ok.value(1), ok.value(2)), (true, false, true));
    assert_eq!(a("ts").as_primitive::<TimestampSecondType>().value(0), 1_700_000_000);
    assert_eq!(a("n").as_primitive::<Int64Type>().values().to_vec(), vec![-5, 0, 5]);
}

#[test]
fn codecs_and_errors() {
    let values: Vec<f32> = (0..10_000).map(|i| (i % 7) as f32).collect();
    let cols = vec![col("v", "float32", le(&values, f32::to_le_bytes))];
    let raw = encode_columns(&cols, 1, 10_000, Some("none")).unwrap();
    let packed = encode_columns(&cols, 1, 10_000, Some("auto")).unwrap();
    assert!(packed.len() < raw.len() / 2, "auto compresses a repetitive column");
    for b in [&raw, &packed] {
        let base = read_flex_base(b, None).unwrap();
        assert_eq!(base.arrays["v"].as_primitive::<Float32Type>().values().to_vec(), values);
    }

    // A code past the dictionary's end has no string: it's stored as null.
    let mut stray = col("airline", "dict_string32", le(&[0u32, 5, 1], u32::to_le_bytes));
    stray.dictionary = Some(vec!["Delta".into()]);
    let base = read_flex_base(&encode_columns(&[stray], 1, 3, None).unwrap(), None).unwrap();
    let air = base.arrays["airline"].clone();
    let air = air.as_dictionary::<UInt32Type>();
    assert!(air.is_valid(0) && air.is_null(1) && air.is_null(2));

    assert!(encode_columns(&cols, 1, 1, Some("snappy")).is_err());
    assert!(encode_columns(&[col("x", "utf8", vec![])], 1, 0, None).is_err());
    assert!(encode_columns(&[col("x", "float32", vec![1, 2, 3])], 1, 0, None).is_err()); // not whole f32s
    assert!(encode_columns(&[col("x", "dict_string32", vec![0; 4])], 1, 1, None).is_err()); // no dictionary
}

// ── validity: missing samples as nulls ──────────────────────────────────────────

/// 2 epochs × 4 entities; every column has a row per (epoch, entity), epoch-major.
fn columns_with_nulls() -> Vec<EncodeColumn> {
    let with = |mut c: EncodeColumn, validity: [u8; 8]| {
        c.validity = Some(validity.to_vec());
        c
    };
    let mut airline = col("airline", "dict_string32", le(&[0u32, 1, u32::MAX, 0, 1, 5, 0, 1], u32::to_le_bytes));
    airline.dictionary = Some(vec!["Delta".into(), "United".into()]);
    vec![
        col("cell", "u_int64", le(&[7u64, 8, 9, 10, 9, 7, 10, 8], u64::to_le_bytes)), // no validity
        // A null's bytes are whatever the caller left there: 999 must not reach SUM.
        with(col("demand", "float32", le(&[1f32, 2., 999., 4., 5., 999., 999., 8.], f32::to_le_bytes)), [1, 1, 0, 1, 1, 0, 0, 1]),
        with(col("n", "int32", le(&[10i32, 20, 30, 40, 50, 60, 70, 80], i32::to_le_bytes)), [0, 1, 1, 1, 1, 1, 1, 0]),
        with(col("ok", "boolean", vec![1, 1, 1, 1, 0, 0, 0, 0]), [0, 1, 1, 1, 1, 1, 1, 1]),
        with(col("ts", "timestamp_s", le(&[1_700_000_000i64; 8], i64::to_le_bytes)), [1, 1, 1, 1, 1, 1, 1, 0]),
        // Null where the code has no string (rows 2, 5) or validity says so (3, 7).
        with(airline, [1, 1, 1, 0, 1, 1, 1, 0]),
    ]
}

const NULLS_MANIFEST: &str = r#"{
    "format": "mfb-streaming",
    "live": { "epochInterval": 10, "shardEpochs": 2 },
    "columns": [
        { "name": "cell", "type": "uint64", "temporal": false },
        { "name": "demand", "type": "float32", "temporal": true },
        { "name": "n", "type": "int32", "temporal": true },
        { "name": "ok", "type": "boolean", "temporal": true },
        { "name": "ts", "type": "timestamp_s", "temporal": true },
        { "name": "airline", "type": "dict_string32", "temporal": true }
    ]
}"#;

async fn query(sql: &str, shard: &[u8]) -> Vec<RecordBatch> {
    let mut store = FlexStore::default();
    let ds = store.open("t", NULLS_MANIFEST, &[]).unwrap();
    ds.write().unwrap().add_shard(shard, 0, None).unwrap();
    store.after_load("t", 0);
    let ctx = new_session(1, Arc::new(AtomicBool::new(true)), None);
    ctx.register_table("t", Arc::new(FlexTable::new(ds, store.clock.clone()))).unwrap();
    ctx.sql(sql).await.unwrap().collect().await.unwrap()
}

fn i64s(batches: &[RecordBatch], i: usize) -> Vec<i64> {
    batches.iter().flat_map(|b| b.column(i).as_primitive::<Int64Type>().values().to_vec()).collect()
}

#[tokio::test]
async fn validity_nulls_round_trip_through_the_store() {
    let shard = encode_columns(&columns_with_nulls(), 2, 4, None).unwrap();

    let nulls = "SELECT COUNT(*), COUNT(cell), \
        SUM(CASE WHEN demand IS NULL THEN 1 ELSE 0 END), SUM(CASE WHEN n IS NULL THEN 1 ELSE 0 END), \
        SUM(CASE WHEN ok IS NULL THEN 1 ELSE 0 END), SUM(CASE WHEN ts IS NULL THEN 1 ELSE 0 END), \
        SUM(CASE WHEN airline IS NULL THEN 1 ELSE 0 END) FROM t";
    let r = query(nulls, &shard).await;
    assert_eq!((0..7).map(|i| i64s(&r, i)[0]).collect::<Vec<_>>(), [8, 8, 3, 2, 1, 1, 4], "IS NULL counts");

    // Aggregates skip nulls.
    let r = query("SELECT CAST(SUM(demand) AS DOUBLE), CAST(AVG(demand) AS DOUBLE), SUM(n), MAX(n), COUNT(ok) FROM t", &shard).await;
    let f = |i: usize| r[0].column(i).as_primitive::<Float64Type>().value(0);
    assert_eq!((f(0), f(1)), (20.0, 4.0));
    assert_eq!((i64s(&r, 2)[0], r[0].column(3).as_primitive::<arrow::datatypes::Int32Type>().value(0)), (270, 70));
    assert_eq!(i64s(&r, 4)[0], 7);

    // Per epoch (epoch-major rows: 0..4 is epoch 0, 4..8 epoch 1).
    let r = query("SELECT _epoch, COUNT(*), COUNT(demand) FROM t GROUP BY _epoch ORDER BY _epoch", &shard).await;
    assert_eq!((i64s(&r, 1), i64s(&r, 2)), (vec![4, 4], vec![3, 2]));

    // Dictionary codes and validity combine.
    let r = query("SELECT airline, COUNT(*) FROM t GROUP BY airline ORDER BY airline NULLS LAST", &shard).await;
    let names = arrow::compute::cast(r[0].column(0), &arrow::datatypes::DataType::Utf8).unwrap();
    let names = names.as_string::<i32>();
    assert_eq!((names.value(0), names.value(1), names.is_null(2)), ("Delta", "United", true));
    assert_eq!(i64s(&r, 1), [2, 2, 4]);
}

#[test]
fn validity_on_a_16_bit_dictionary_and_errors() {
    // dict_string: code 0xFFFF and validity both null.
    let mut band = col("band", "dict_string", le(&[0u16, u16::MAX, 0, 0], u16::to_le_bytes));
    band.dictionary = Some(vec!["Ka".into()]);
    band.validity = Some(vec![1, 1, 0, 255]); // any nonzero byte is valid
    let base = read_flex_base(&encode_columns(&[band], 1, 4, None).unwrap(), None).unwrap();
    let band = base.arrays["band"].clone();
    let band = band.as_dictionary::<UInt16Type>();
    assert_eq!((0..4).map(|i| band.is_valid(i)).collect::<Vec<_>>(), [true, false, false, true]);

    // A float's null slots are written as NaN; validity is kept.
    let mut f = col("f", "float64", le(&[1f64, 0., 3.], f64::to_le_bytes));
    f.validity = Some(vec![1, 0, 1]);
    let base = read_flex_base(&encode_columns(&[f], 1, 3, None).unwrap(), None).unwrap();
    let f = base.arrays["f"].as_primitive::<Float64Type>().clone();
    assert!(f.is_null(1) && f.values()[1].is_nan() && f.values()[0] == 1.0 && f.null_count() == 1);

    // All valid: no nulls stored.
    let mut v = col("v", "float32", le(&[1f32, 2.], f32::to_le_bytes));
    v.validity = Some(vec![1, 1]);
    let base = read_flex_base(&encode_columns(&[v], 1, 2, None).unwrap(), None).unwrap();
    assert_eq!(base.arrays["v"].null_count(), 0);

    // One byte per row, or a clear error.
    let mut short = col("demand", "float32", le(&[1f32, 2., 3.], f32::to_le_bytes));
    short.validity = Some(vec![1, 0]);
    let err = encode_columns(&[short], 1, 3, None).unwrap_err().to_string();
    assert!(err.contains("demand") && err.contains("validity has 2 bytes") && err.contains("3 rows"), "{err}");
}
