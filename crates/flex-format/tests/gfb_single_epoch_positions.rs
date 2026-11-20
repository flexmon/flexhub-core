//! One-epoch GFB shards (a streaming pipeline with `shard_period ==
//! epoch_interval`) carry their geometry: the configured position columns —
//! Float64 and nullable, as a window aggregation emits them — are written as
//! the `longitude` / `latitude` columns GFB readers look up. Regression: they
//! were written only under their own names, so readers found no geometry and
//! decoded every position as (0, 0).

use std::sync::Arc;

use arrow::array::*;
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use flex_format::encode::{
    encode_record_batch_with_geometry_as, ColumnTypeSpec, GeometryConfig, PositionColumns, ShardVersion,
};

fn geometry(has_altitude: bool) -> GeometryConfig {
    GeometryConfig {
        geom_type: "point".into(),
        has_altitude,
        geom_is_temporal: true,
        position_columns: PositionColumns {
            lon: "lon".into(),
            lat: "lat".into(),
            alt: has_altitude.then(|| "alt".into()),
        },
    }
}

fn spec(name: &str, t: &str) -> ColumnTypeSpec {
    ColumnTypeSpec { name: name.into(), col_type: t.into(), source: None }
}

/// Rows shaped like a window flush: string group key, nullable Float64 lat/lon.
fn batch(lons: Vec<Option<f64>>, lats: Vec<Option<f64>>) -> RecordBatch {
    let ids: Vec<String> = (0..lons.len()).map(|i| format!("alert-{i}")).collect();
    let score: Vec<f64> = (0..lons.len()).map(|i| i as f64 / 10.0).collect();
    RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("alert_id", DataType::Utf8, true),
            Field::new("lat", DataType::Float64, true),
            Field::new("lon", DataType::Float64, true),
            Field::new("score", DataType::Float64, true),
        ])),
        vec![
            Arc::new(StringArray::from(ids)),
            Arc::new(Float64Array::from(lats)),
            Arc::new(Float64Array::from(lons)),
            Arc::new(Float64Array::from(score)),
        ],
    )
    .unwrap()
}

fn declared() -> Vec<ColumnTypeSpec> {
    vec![spec("alert_id", "enum32"), spec("score", "float64")]
}

/// Decode with the GFB reader FlexDB uses and return (longitude, latitude).
fn decoded_positions(bytes: &[u8]) -> (Vec<f32>, Vec<f32>) {
    let data = flex_format::gfb::read_gfb_base(bytes).expect("a one-epoch GFB shard reads as GFB");
    let fpp = data.floats_per_pos;
    let pos = data.static_positions.expect("the shard carries positions");
    let n = data.data_count;
    ((0..n).map(|i| pos[i * fpp]).collect(), (0..n).map(|i| pos[i * fpp + 1]).collect())
}

fn header_columns(bytes: &[u8]) -> Vec<String> {
    let len = u32::from_le_bytes(bytes[4..8].try_into().unwrap()) as usize;
    let header: serde_json::Value = serde_json::from_slice(&bytes[8..8 + len]).unwrap();
    header["columns"].as_array().unwrap().iter().map(|c| c["name"].as_str().unwrap().to_string()).collect()
}

#[test]
fn single_epoch_gfb_float64_positions_round_trip() {
    let lons = [-122.4194, 151.2093, -0.1278, 179.9];
    let lats = [37.7749, -33.8688, 51.5074, -16.5];
    let b = batch(lons.iter().map(|&v| Some(v)).collect(), lats.iter().map(|&v| Some(v)).collect());

    let bytes = encode_record_batch_with_geometry_as(&b, Some(&declared()), Some(&geometry(false)), ShardVersion::Shd4).unwrap();
    assert_eq!(&bytes[0..4], b"SHD4");
    let cols = header_columns(&bytes);
    assert!(cols.iter().any(|c| c == "longitude") && cols.iter().any(|c| c == "latitude"), "columns: {cols:?}");
    assert!(!cols.iter().any(|c| c == "altitude"), "no altitude without has_altitude: {cols:?}");

    let (lon, lat) = decoded_positions(&bytes);
    assert_eq!(lon, lons.iter().map(|&v| v as f32).collect::<Vec<_>>());
    assert_eq!(lat, lats.iter().map(|&v| v as f32).collect::<Vec<_>>());
}

#[test]
fn single_epoch_gfb_nullable_positions_keep_values_and_nulls() {
    let lons = vec![Some(10.5), None, Some(-45.25), Some(0.0)];
    let lats = vec![Some(-20.5), None, Some(60.75), Some(1.0)];
    let b = batch(lons.clone(), lats.clone());

    for version in [ShardVersion::Shd4, ShardVersion::Shd3] {
        let bytes = encode_record_batch_with_geometry_as(&b, Some(&declared()), Some(&geometry(false)), version).unwrap();
        // Rows with a position decode to it. (A null row's value slot is the
        // shard decoder's fill — NaN in SHD4 — so it is checked as null below.)
        let (lon, lat) = decoded_positions(&bytes);
        assert_eq!(lon.len(), 4);
        for i in [0, 2, 3] {
            assert_eq!(lon[i] as f64, lons[i].unwrap(), "{version:?} row {i}");
            assert_eq!(lat[i] as f64, lats[i].unwrap(), "{version:?} row {i}");
        }

        // The row without a position is not given one: null in SHD4, which
        // keeps nulls; SHD3 stores no float validity, so its slot is 0.
        let base = flex_format::base_reader::read_flex_base_shd3(&bytes, None).unwrap();
        let col = base.arrays.get("longitude").expect("longitude written");
        assert_eq!(col.data_type(), &DataType::Float32);
        let col = col.as_any().downcast_ref::<Float32Array>().unwrap();
        match version {
            ShardVersion::Shd4 => assert!(col.is_null(1) && !col.is_null(0)),
            ShardVersion::Shd3 => assert_eq!(col.value(1), 0.0),
        }
    }
}

#[test]
fn single_epoch_gfb_altitude_column() {
    let b = batch(vec![Some(1.0), Some(2.0)], vec![Some(3.0), Some(4.0)]);
    let alt: ArrayRef = Arc::new(Float32Array::from(vec![35_000.0f32, 120.0]));
    let mut fields: Vec<Field> = b.schema().fields().iter().map(|f| f.as_ref().clone()).collect();
    fields.push(Field::new("alt", DataType::Float32, false));
    let mut columns = b.columns().to_vec();
    columns.push(alt);
    let b = RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap();

    let bytes = encode_record_batch_with_geometry_as(&b, None, Some(&geometry(true)), ShardVersion::Shd4).unwrap();
    let data = flex_format::gfb::read_gfb_base(&bytes).unwrap();
    assert_eq!(data.floats_per_pos, 3);
    assert_eq!(data.static_positions.unwrap(), vec![1.0, 3.0, 35_000.0, 2.0, 4.0, 120.0]);
}

#[test]
fn single_epoch_gfb_missing_position_column_is_an_error() {
    let b = batch(vec![Some(1.0)], vec![Some(2.0)]);
    let mut geom = geometry(false);
    geom.position_columns.lon = "lng".into();
    let err = encode_record_batch_with_geometry_as(&b, None, Some(&geom), ShardVersion::Shd4).unwrap_err();
    assert!(err.to_string().contains("'lng'"), "{err}");
}
