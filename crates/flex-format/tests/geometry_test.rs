use arrow::datatypes::DataType;
use flex_format::geometry::{
    GEOARROW_CRS, GEOARROW_MULTIPOLYGON, GEOARROW_POLYGON, multi_polygon_arrow_type,
    multi_polygon_field, polygon_arrow_type, polygon_field,
};
use flex_format::schema::type_string_to_arrow;
use flex_format::shard_v3_types::FlexDataType;

#[test]
fn manifest_type_string_matches_the_geoarrow_type() {
    // The whole point of this assertion: a manifest declaring "polygon" and a
    // decoder producing a structurally different List must never diverge, or
    // the provider reconcile path silently empties the column.
    assert_eq!(type_string_to_arrow("polygon"), polygon_arrow_type());
    assert_eq!(type_string_to_arrow("multi_polygon"), multi_polygon_arrow_type());
}

#[test]
fn polygon_type_is_geoarrow_native_nesting() {
    // List<List<FixedSizeList<f64, 2>>>
    let DataType::List(rings) = polygon_arrow_type() else {
        panic!("polygon must be a List");
    };
    let DataType::List(verts) = rings.data_type().clone() else {
        panic!("polygon rings must be a List");
    };
    let DataType::FixedSizeList(xy, 2) = verts.data_type().clone() else {
        panic!("polygon vertices must be FixedSizeList<_, 2>");
    };
    assert_eq!(xy.data_type(), &DataType::Float64);
}

#[test]
fn multi_polygon_is_one_level_deeper_than_polygon() {
    let DataType::List(polys) = multi_polygon_arrow_type() else {
        panic!("multi_polygon must be a List");
    };
    assert_eq!(polys.data_type(), &polygon_arrow_type());
}

#[test]
fn fields_carry_geoarrow_extension_metadata() {
    let f = polygon_field("geometry");
    assert_eq!(f.metadata().get("ARROW:extension:name").map(String::as_str), Some(GEOARROW_POLYGON));
    assert_eq!(f.metadata().get("ARROW:extension:metadata").map(String::as_str), Some(GEOARROW_CRS));

    let f = multi_polygon_field("geometry");
    assert_eq!(f.metadata().get("ARROW:extension:name").map(String::as_str), Some(GEOARROW_MULTIPOLYGON));
}

#[test]
fn geometry_types_serialize_to_the_wire_names() {
    assert_eq!(serde_json::to_string(&FlexDataType::Polygon).unwrap(), "\"polygon\"");
    assert_eq!(serde_json::to_string(&FlexDataType::MultiPolygon).unwrap(), "\"multi_polygon\"");
    assert!(FlexDataType::Polygon.is_geometry());
    assert!(FlexDataType::MultiPolygon.is_geometry());
    assert!(!FlexDataType::ListFloat64.is_geometry());
    // Geometry is NOT a flat list — the byte-slicing paths must not treat it as one.
    assert!(!FlexDataType::Polygon.is_list());
}

#[test]
fn unknown_geometry_names_still_fall_back_gracefully() {
    // Forward compatibility: a reader that predates a future geometry type must
    // degrade to Unknown rather than fail to parse the shard header.
    let t: FlexDataType = serde_json::from_str("\"geometry_collection\"").unwrap();
    assert_eq!(t, FlexDataType::Unknown);
}

// ═══════════════════════════════════════════════════════════
//  Task 2 — polygon encode/decode round trips
// ═══════════════════════════════════════════════════════════

use std::sync::Arc;

use arrow::array::{Array, ArrayRef, FixedSizeListArray, Float64Array, ListArray, RecordBatch};
use arrow::buffer::{OffsetBuffer, ScalarBuffer};
use arrow::datatypes::{Field, Schema};
use flex_format::decode_shard_v3::decode_column_to_arrow_from_gz;
use flex_format::encode_shard_v3::encode_shard_v3;
use flex_format::geometry::{coord_type, ring_type};
use flex_format::shard_v3_types::{SHARD_V3_MAGIC, ShardV3Schema};

/// Build a `List<List<FixedSizeList<f64,2>>>` from `[polygon][ring][(x, y)]`.
/// `None` for a whole polygon means a NULL row.
fn polygons(rows: &[Option<Vec<Vec<(f64, f64)>>>]) -> ArrayRef {
    let mut coords: Vec<f64> = Vec::new();
    let mut ring_offsets: Vec<i32> = vec![0];
    let mut row_offsets: Vec<i32> = vec![0];
    let mut row_valid: Vec<bool> = Vec::new();

    for row in rows {
        match row {
            Some(rings) => {
                for ring in rings {
                    for (x, y) in ring {
                        coords.push(*x);
                        coords.push(*y);
                    }
                    ring_offsets.push((coords.len() / 2) as i32);
                }
                row_valid.push(true);
            }
            None => row_valid.push(false),
        }
        row_offsets.push((ring_offsets.len() - 1) as i32);
    }

    let xy = FixedSizeListArray::new(
        Arc::new(Field::new("xy", DataType::Float64, false)),
        2,
        Arc::new(Float64Array::from(coords)) as ArrayRef,
        None,
    );
    let rings = ListArray::new(
        Arc::new(Field::new("vertices", coord_type(), true)),
        OffsetBuffer::new(ScalarBuffer::from(ring_offsets)),
        Arc::new(xy) as ArrayRef,
        None,
    );
    Arc::new(ListArray::new(
        Arc::new(Field::new("rings", ring_type(), true)),
        OffsetBuffer::new(ScalarBuffer::from(row_offsets)),
        Arc::new(rings) as ArrayRef,
        Some(row_valid.into()),
    ))
}

/// Encode a one-column batch to SHD3 and read that same column back out.
///
/// There is no synchronous whole-shard decoder in the crate — `read_shard_index`
/// is async and takes an `AsyncShardReader`. So the header is walked here the
/// same way `read_shard_index` walks it, then the single column is handed to the
/// real `decode_column_to_arrow_from_gz`. That keeps the codec under test.
fn round_trip_named(field: Field, col: ArrayRef) -> ArrayRef {
    let name = field.name().clone();
    let schema = Arc::new(Schema::new(vec![field]));
    let rows = col.len() as u32;
    let batch = RecordBatch::try_new(schema, vec![col]).expect("batch");
    let bytes = encode_shard_v3(&batch, 1, rows).expect("encode");

    assert_eq!(&bytes[0..4], SHARD_V3_MAGIC, "SHD3 magic");
    let json_len = u32::from_le_bytes(bytes[4..8].try_into().unwrap()) as usize;
    let shard: ShardV3Schema =
        serde_json::from_slice(&bytes[8..8 + json_len]).expect("SHD3 header JSON");

    let mut offset = 8 + json_len;
    for c in &shard.columns {
        let end = offset + c.compressed_len as usize;
        if c.name == name {
            return decode_column_to_arrow_from_gz(
                c.data_type,
                &bytes[offset..end],
                c.decompressed_len as usize,
                rows as usize,
            )
            .expect("decode");
        }
        offset = end;
    }
    panic!("column {name} missing from the encoded shard");
}

fn round_trip(col: ArrayRef) -> ArrayRef {
    round_trip_named(polygon_field("geometry"), col)
}

#[test]
fn polygon_round_trips_a_simple_square() {
    let square = vec![vec![(0.0, 0.0), (1.0, 0.0), (1.0, 1.0), (0.0, 1.0), (0.0, 0.0)]];
    let col = polygons(&[Some(square)]);
    assert_eq!(&round_trip(col.clone()), &col);
}

#[test]
fn polygon_round_trips_a_ring_with_a_hole() {
    // Two rings in one polygon: the hole must survive as a second ring, not be
    // flattened into the outer one.
    let with_hole = vec![
        vec![(0.0, 0.0), (4.0, 0.0), (4.0, 4.0), (0.0, 4.0), (0.0, 0.0)],
        vec![(1.0, 1.0), (2.0, 1.0), (2.0, 2.0), (1.0, 2.0), (1.0, 1.0)],
    ];
    let col = polygons(&[Some(with_hole)]);
    let out = round_trip(col.clone());
    assert_eq!(&out, &col);

    let list = out.as_any().downcast_ref::<ListArray>().unwrap();
    let rings = list.value(0);
    assert_eq!(rings.len(), 2, "the hole must survive as a distinct ring");
}

#[test]
fn polygon_round_trips_null_and_empty_rows() {
    let square = vec![vec![(0.0, 0.0), (1.0, 0.0), (1.0, 1.0), (0.0, 0.0)]];
    let col = polygons(&[Some(square), None, Some(vec![])]);
    let out = round_trip(col.clone());
    assert_eq!(&out, &col);

    let list = out.as_any().downcast_ref::<ListArray>().unwrap();
    assert!(!list.is_null(0));
    assert!(list.is_null(1), "a NULL polygon must stay NULL");
    assert!(!list.is_null(2));
    assert_eq!(list.value(2).len(), 0, "an empty polygon is not a NULL one");
}

#[test]
fn polygon_round_trips_many_rows() {
    let rows: Vec<_> = (0..64)
        .map(|i| {
            let f = i as f64;
            Some(vec![vec![(f, f), (f + 1.0, f), (f + 1.0, f + 1.0), (f, f)]])
        })
        .collect();
    let col = polygons(&rows);
    assert_eq!(&round_trip(col.clone()), &col);
}

// ═══════════════════════════════════════════════════════════
//  Task 3 — multipolygon round trips and the pinned wire layout
// ═══════════════════════════════════════════════════════════

/// Build a `List<List<List<FixedSizeList<f64,2>>>>` from `[row][polygon][ring][(x, y)]`.
fn multi_polygons(rows: &[Vec<Vec<Vec<(f64, f64)>>>]) -> ArrayRef {
    let mut coords: Vec<f64> = Vec::new();
    let mut ring_offsets: Vec<i32> = vec![0];
    let mut poly_offsets: Vec<i32> = vec![0];
    let mut row_offsets: Vec<i32> = vec![0];

    for row in rows {
        for poly in row {
            for ring in poly {
                for (x, y) in ring {
                    coords.push(*x);
                    coords.push(*y);
                }
                ring_offsets.push((coords.len() / 2) as i32);
            }
            poly_offsets.push((ring_offsets.len() - 1) as i32);
        }
        row_offsets.push((poly_offsets.len() - 1) as i32);
    }

    let xy = FixedSizeListArray::new(
        Arc::new(Field::new("xy", DataType::Float64, false)),
        2,
        Arc::new(Float64Array::from(coords)) as ArrayRef,
        None,
    );
    let rings = ListArray::new(
        Arc::new(Field::new("vertices", coord_type(), true)),
        OffsetBuffer::new(ScalarBuffer::from(ring_offsets)),
        Arc::new(xy) as ArrayRef,
        None,
    );
    let polys = ListArray::new(
        Arc::new(Field::new("rings", ring_type(), true)),
        OffsetBuffer::new(ScalarBuffer::from(poly_offsets)),
        Arc::new(rings) as ArrayRef,
        None,
    );
    Arc::new(ListArray::new(
        Arc::new(Field::new("polygons", polygon_arrow_type(), true)),
        OffsetBuffer::new(ScalarBuffer::from(row_offsets)),
        Arc::new(polys) as ArrayRef,
        None,
    ))
}

fn round_trip_multi(col: ArrayRef) -> ArrayRef {
    round_trip_named(multi_polygon_field("geometry"), col)
}

#[test]
fn multi_polygon_round_trips_two_disjoint_squares() {
    let row = vec![
        vec![vec![(0.0, 0.0), (1.0, 0.0), (1.0, 1.0), (0.0, 0.0)]],
        vec![vec![(5.0, 5.0), (6.0, 5.0), (6.0, 6.0), (5.0, 5.0)]],
    ];
    let col = multi_polygons(&[row]);
    let out = round_trip_multi(col.clone());
    assert_eq!(&out, &col);

    let list = out.as_any().downcast_ref::<ListArray>().unwrap();
    assert_eq!(list.value(0).len(), 2, "both polygons must survive");
}

#[test]
fn multi_polygon_round_trips_an_empty_row_between_full_ones() {
    let a = vec![vec![vec![(0.0, 0.0), (1.0, 0.0), (1.0, 1.0), (0.0, 0.0)]]];
    let b = vec![vec![vec![(9.0, 9.0), (8.0, 9.0), (8.0, 8.0), (9.0, 9.0)]]];
    let col = multi_polygons(&[a, vec![], b]);
    let out = round_trip_multi(col.clone());
    assert_eq!(&out, &col);

    let list = out.as_any().downcast_ref::<ListArray>().unwrap();
    assert_eq!(list.value(1).len(), 0, "the empty row must not absorb its neighbours");
    assert_eq!(list.value(2).len(), 1);
}

/// Gunzip the named column's block out of an encoded SHD3 buffer.
fn column_bytes(bytes: &[u8], name: &str) -> Vec<u8> {
    use std::io::Read;
    let json_len = u32::from_le_bytes(bytes[4..8].try_into().unwrap()) as usize;
    let shard: ShardV3Schema = serde_json::from_slice(&bytes[8..8 + json_len]).unwrap();

    let mut offset = 8 + json_len;
    for c in &shard.columns {
        let end = offset + c.compressed_len as usize;
        if c.name == name {
            let mut raw = Vec::new();
            flate2::read::GzDecoder::new(&bytes[offset..end]).read_to_end(&mut raw).unwrap();
            assert_eq!(raw.len(), c.decompressed_len as usize, "decompressed_len must match");
            return raw;
        }
        offset = end;
    }
    panic!("column {name} missing");
}

#[test]
fn polygon_wire_layout_is_pinned() {
    // A round-trip proves the encoder and decoder agree with each other. This
    // pins what they agree ON, so a layout change cannot pass silently — a
    // reordered or resized level would still round-trip, but not match here.
    let square = vec![vec![(0.0, 0.0), (1.0, 0.0), (1.0, 1.0), (0.0, 0.0)]];
    let col = polygons(&[Some(square)]);
    let schema = Arc::new(Schema::new(vec![polygon_field("geometry")]));
    let batch = RecordBatch::try_new(schema, vec![col]).unwrap();
    let bytes = encode_shard_v3(&batch, 1, 1).unwrap();
    let raw = column_bytes(&bytes, "geometry");

    // row validity   : u32 len = 0 (no bitmap; the single row is non-null)
    // ring offsets   : i32 x 2 = [0, 1]
    // ring validity  : u32 len = 0
    // coord offsets  : i32 x 2 = [0, 4]
    // coord validity : u32 len = 0
    // coords         : f64 x 8 = 0,0  1,0  1,1  0,0
    // Total = 4 + 8 + 4 + 8 + 4 + 64 = 92 bytes.
    assert_eq!(raw.len(), 92, "polygon wire layout changed size");

    let u32_at = |p: usize| u32::from_le_bytes(raw[p..p + 4].try_into().unwrap());
    let i32_at = |p: usize| i32::from_le_bytes(raw[p..p + 4].try_into().unwrap());
    let f64_at = |p: usize| f64::from_le_bytes(raw[p..p + 8].try_into().unwrap());

    assert_eq!(u32_at(0), 0, "row validity bitmap length");
    assert_eq!((i32_at(4), i32_at(8)), (0, 1), "ring offsets");
    assert_eq!(u32_at(12), 0, "ring validity bitmap length");
    assert_eq!((i32_at(16), i32_at(20)), (0, 4), "coord offsets");
    assert_eq!(u32_at(24), 0, "coord validity bitmap length");

    let coords: Vec<f64> = (0..8).map(|i| f64_at(28 + i * 8)).collect();
    assert_eq!(
        coords,
        vec![0.0, 0.0, 1.0, 0.0, 1.0, 1.0, 0.0, 0.0],
        "coordinates must be interleaved (x, y) pairs in ring order — \
         a transposition here swaps lon and lat"
    );
}

#[test]
fn multi_polygon_wire_layout_has_one_more_level_than_polygon() {
    // Same square, once as a polygon and once as a single-polygon multipolygon.
    // The multipolygon must cost exactly one extra offset level: a u32 bitmap
    // length plus two i32 offsets = 12 bytes. Anything else means a level was
    // dropped or duplicated.
    let ring = vec![(0.0, 0.0), (1.0, 0.0), (1.0, 1.0), (0.0, 0.0)];

    let p = polygons(&[Some(vec![ring.clone()])]);
    let p_bytes = encode_shard_v3(
        &RecordBatch::try_new(Arc::new(Schema::new(vec![polygon_field("geometry")])), vec![p]).unwrap(),
        1,
        1,
    )
    .unwrap();

    let m = multi_polygons(&[vec![vec![ring]]]);
    let m_bytes = encode_shard_v3(
        &RecordBatch::try_new(Arc::new(Schema::new(vec![multi_polygon_field("geometry")])), vec![m]).unwrap(),
        1,
        1,
    )
    .unwrap();

    assert_eq!(
        column_bytes(&m_bytes, "geometry").len(),
        column_bytes(&p_bytes, "geometry").len() + 12,
        "a multipolygon is exactly one offset level deeper than a polygon"
    );
}
