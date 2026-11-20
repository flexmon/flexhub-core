//! Region boundary storage: batch builders and the static-MFB round-trip.

use arrow::array::Array;
use arrow::datatypes::DataType;
use flexdb::spatial::region_data::{
    Region, RegionCells, RegionSet, region_cells_batch, regions_batch, region_sets_batch,
};

#[test]
fn region_cells_batch_flattens_one_row_per_cell() {
    let entries = vec![
        RegionCells {
            set_id: "ne_continents".into(),
            region_id: "north_america".into(),
            cells: vec![0x8428309ffffffff, 0x842830bffffffff],
        },
        RegionCells {
            set_id: "ne_continents".into(),
            region_id: "europe".into(),
            cells: vec![0x841f849ffffffff],
        },
    ];

    let batch = region_cells_batch(&entries).unwrap();

    assert_eq!(batch.num_rows(), 3);
    assert_eq!(batch.num_columns(), 3);

    let schema = batch.schema();
    assert_eq!(schema.field(0).name(), "set_id");
    assert_eq!(schema.field(1).name(), "region_id");
    assert_eq!(schema.field(2).name(), "cell");

    // Low-cardinality strings are dictionary-encoded: `type_string_to_arrow`
    // has no mapping that yields plain Utf8, so the physical array must be a
    // dictionary for the manifest declaration to match.
    assert_eq!(
        schema.field(0).data_type(),
        &DataType::Dictionary(Box::new(DataType::UInt16), Box::new(DataType::Utf8))
    );
    assert_eq!(schema.field(2).data_type(), &DataType::UInt64);
}

#[test]
fn region_sets_batch_allows_an_open_ended_validity_window() {
    let sets = vec![RegionSet {
        set_id: "ne_continents".into(),
        name: "Natural Earth continents".into(),
        source: "naturalearthdata.com".into(),
        resolution: 5,
        valid_from: 0,
        valid_to: None,
    }];

    let batch = region_sets_batch(&sets).unwrap();

    assert_eq!(batch.num_rows(), 1);
    let schema = batch.schema();
    assert_eq!(schema.field_with_name("resolution").unwrap().data_type(), &DataType::UInt8);

    // Open-ended is the OPEN_ENDED sentinel, not a null: SHD3 writes scalar
    // primitives without a validity bitmap, so a null would read back as 0 and
    // an unexpired set would look like it lapsed in 1970.
    assert!(!schema.field_with_name("valid_to").unwrap().is_nullable());
    let valid_to = batch
        .column_by_name("valid_to")
        .unwrap()
        .as_any()
        .downcast_ref::<arrow::array::TimestampSecondArray>()
        .unwrap();
    assert!(!valid_to.is_null(0));
    assert_eq!(valid_to.value(0), flexdb::spatial::region_data::OPEN_ENDED);
}

#[test]
fn regions_batch_carries_display_names() {
    let regions = vec![Region {
        set_id: "ne_continents".into(),
        region_id: "north_america".into(),
        name: "North America".into(),
    }];

    let batch = regions_batch(&regions).unwrap();
    assert_eq!(batch.num_rows(), 1);
    assert_eq!(batch.num_columns(), 3);
}

use std::sync::Arc;

use datafusion::prelude::SessionContext;
use flexdb::catalog::manifest::FlexManifest;
use flexdb::provider::mfb_provider::MfbTableProvider;
use flexdb::spatial::region_data::write_static_mfb;
use flexdb::storage::FlexStore;

/// Write a region table to a tempdir and read it back through the real MFB
/// provider. The point is the *storage shape*: base file, no shards,
/// `epochCount: 0`.
#[tokio::test]
async fn a_static_region_table_round_trips_through_the_mfb_provider() {
    let dir = tempfile::tempdir().unwrap();

    let entries = vec![
        RegionCells {
            set_id: "ne_continents".into(),
            region_id: "north_america".into(),
            cells: vec![0x8428309ffffffff, 0x842830bffffffff],
        },
        RegionCells {
            set_id: "ne_continents".into(),
            region_id: "europe".into(),
            cells: vec![0x841f849ffffffff],
        },
    ];
    let batch = region_cells_batch(&entries).unwrap();
    write_static_mfb(dir.path(), "region_cells", &batch).unwrap();

    let manifest_json =
        std::fs::read_to_string(dir.path().join("region_cells.manifest.json")).unwrap();
    let manifest: FlexManifest = serde_json::from_str(&manifest_json).unwrap();

    // `data_dir` is relative to the store root, not absolute: `from_local` roots
    // the object store at the path it is given and the provider joins `data_dir`
    // onto that. The catalog produces an empty one for a manifest sitting at the
    // top of its prefix (`catalog/mod.rs:743`), which is the shape here.
    let store = FlexStore::from_uri(&dir.path().to_string_lossy()).unwrap();
    let provider = MfbTableProvider::from_manifest(manifest, String::new(), store, vec![])
        .await
        .expect("static MFB snapshot must load without shards");

    let ctx = SessionContext::new();
    ctx.register_table("region_cells", Arc::new(provider)).unwrap();

    let all = ctx
        .sql("SELECT set_id, region_id, cell FROM region_cells")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let total: usize = all.iter().map(|b| b.num_rows()).sum();
    assert_eq!(total, 3, "all three cells must come back");

    let na = ctx
        .sql("SELECT cell FROM region_cells WHERE region_id = 'north_america'")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let na_rows: usize = na.iter().map(|b| b.num_rows()).sum();
    assert_eq!(na_rows, 2, "filtering on a dictionary column must work");
}

/// The join in the spec's motivating query, in miniature: a telemetry-shaped
/// table joined to region cells on cell equality.
#[tokio::test]
async fn telemetry_joins_to_region_cells_on_the_cell_column() {
    use arrow::array::{StringArray, UInt64Array};
    use arrow::datatypes::{Field, Schema};
    use arrow::record_batch::RecordBatch;

    let dir = tempfile::tempdir().unwrap();
    let entries = vec![RegionCells {
        set_id: "ne_continents".into(),
        region_id: "north_america".into(),
        cells: vec![0x8428309ffffffff],
    }];
    write_static_mfb(dir.path(), "region_cells", &region_cells_batch(&entries).unwrap()).unwrap();

    let manifest: FlexManifest = serde_json::from_str(
        &std::fs::read_to_string(dir.path().join("region_cells.manifest.json")).unwrap(),
    )
    .unwrap();
    let store = FlexStore::from_uri(&dir.path().to_string_lossy()).unwrap();
    let provider = MfbTableProvider::from_manifest(manifest, String::new(), store, vec![])
        .await
        .unwrap();

    let ctx = SessionContext::new();
    ctx.register_table("region_cells", Arc::new(provider)).unwrap();

    // One row inside the region, one outside.
    let telemetry = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("device", DataType::Utf8, false),
            Field::new("h3_cell_id", DataType::UInt64, false),
        ])),
        vec![
            Arc::new(StringArray::from(vec!["a", "b"])) as arrow::array::ArrayRef,
            Arc::new(UInt64Array::from(vec![0x8428309ffffffff_u64, 0x841f849ffffffff_u64])),
        ],
    )
    .unwrap();
    ctx.register_batch("telemetry", telemetry).unwrap();

    let joined = ctx
        .sql(
            "SELECT t.device \
             FROM telemetry t \
             JOIN region_cells r ON t.h3_cell_id = r.cell \
             WHERE r.set_id = 'ne_continents' AND r.region_id = 'north_america'",
        )
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();

    let rows: usize = joined.iter().map(|b| b.num_rows()).sum();
    assert_eq!(rows, 1, "only the device inside the region may survive the join");
}

/// `region_cells` above only exercises dict and UInt64. `region_sets` is the
/// table with a `uint8` and two `timestamp_s` columns in it, and the loader
/// writes all three tables — so prove this shape loads too rather than
/// discovering it against a bucket.
#[tokio::test]
async fn a_region_sets_table_round_trips_with_its_timestamps() {
    let dir = tempfile::tempdir().unwrap();

    let sets = vec![
        RegionSet {
            set_id: "ne_continents_2026".into(),
            name: "Natural Earth continents (2026)".into(),
            source: "naturalearthdata.com".into(),
            resolution: 5,
            valid_from: 1_767_225_600, // 2026-01-01T00:00:00Z
            valid_to: None,
        },
        RegionSet {
            set_id: "beam_plan_v6".into(),
            name: "Beam plan v6".into(),
            source: "internal".into(),
            resolution: 7,
            valid_from: 1_735_689_600,
            valid_to: Some(1_767_225_600),
        },
    ];
    write_static_mfb(dir.path(), "region_sets", &region_sets_batch(&sets).unwrap()).unwrap();

    let manifest: FlexManifest = serde_json::from_str(
        &std::fs::read_to_string(dir.path().join("region_sets.manifest.json")).unwrap(),
    )
    .unwrap();
    let store = FlexStore::from_uri(&dir.path().to_string_lossy()).unwrap();
    let provider = MfbTableProvider::from_manifest(manifest, String::new(), store, vec![])
        .await
        .expect("a region_sets snapshot must load");

    let ctx = SessionContext::new();
    ctx.register_table("region_sets", Arc::new(provider)).unwrap();

    // The question a query actually asks: which set was authoritative at this
    // instant? One uniform range test, no null handling — the point of the
    // OPEN_ENDED sentinel.
    let batches = ctx
        .sql(
            "SELECT resolution FROM region_sets \
             WHERE valid_from <= TIMESTAMP '2026-06-01T00:00:00Z' \
               AND TIMESTAMP '2026-06-01T00:00:00Z' < valid_to",
        )
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let rows: usize = batches.iter().map(|b| b.num_rows()).sum();
    assert_eq!(rows, 1, "exactly one set is in force in mid-2026");

    let res = batches
        .iter()
        .find(|b| b.num_rows() > 0)
        .unwrap()
        .column(0)
        .as_any()
        .downcast_ref::<arrow::array::UInt8Array>()
        .expect("resolution must survive as UInt8")
        .value(0);
    assert_eq!(res, 5, "the resolution a query needs to build its join key");

    // valid_from must come back as a real instant, not raw seconds.
    let ts = ctx
        .sql("SELECT set_id FROM region_sets WHERE valid_from < TIMESTAMP '2025-06-01T00:00:00Z'")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let ts_rows: usize = ts.iter().map(|b| b.num_rows()).sum();
    assert_eq!(ts_rows, 1, "timestamp comparison must work against valid_from");
}

// ═══════════════════════════════════════════════════════════
//  Phase 2 — canonical boundary geometry
// ═══════════════════════════════════════════════════════════

use flex_format::geometry::multi_polygon_arrow_type;
use flexdb::spatial::region_data::{RegionGeometry, region_geometry_batch};

fn square(x: f64, y: f64) -> geo::MultiPolygon<f64> {
    geo::MultiPolygon(vec![geo::Polygon::new(
        geo::LineString::from(vec![
            (x, y),
            (x + 1.0, y),
            (x + 1.0, y + 1.0),
            (x, y + 1.0),
            (x, y),
        ]),
        vec![],
    )])
}

#[test]
fn region_geometry_batch_has_the_geoarrow_schema() {
    let batch = region_geometry_batch(&[RegionGeometry {
        set_id: "s1".into(),
        region_id: "r1".into(),
        geometry: square(0.0, 0.0),
    }])
    .expect("batch");

    let f = batch.schema().field_with_name("geometry").unwrap().clone();
    assert_eq!(f.data_type(), &multi_polygon_arrow_type());
    assert_eq!(
        f.metadata().get("ARROW:extension:name").map(String::as_str),
        Some("geoarrow.multipolygon"),
    );
    assert_eq!(batch.num_rows(), 1);
}

#[test]
fn region_geometry_batch_keeps_interior_rings() {
    // A hole must survive as a second ring on the same polygon, exterior first.
    let with_hole = geo::MultiPolygon(vec![geo::Polygon::new(
        geo::LineString::from(vec![(0.0, 0.0), (4.0, 0.0), (4.0, 4.0), (0.0, 4.0), (0.0, 0.0)]),
        vec![geo::LineString::from(vec![
            (1.0, 1.0),
            (2.0, 1.0),
            (2.0, 2.0),
            (1.0, 2.0),
            (1.0, 1.0),
        ])],
    )]);
    let batch = region_geometry_batch(&[RegionGeometry {
        set_id: "s1".into(),
        region_id: "r1".into(),
        geometry: with_hole,
    }])
    .unwrap();

    let geom = batch.column_by_name("geometry").unwrap();
    let rows = geom.as_any().downcast_ref::<arrow::array::ListArray>().unwrap();
    let polys = rows.value(0);
    let polys = polys.as_any().downcast_ref::<arrow::array::ListArray>().unwrap();
    assert_eq!(polys.len(), 1, "one polygon");
    let rings = polys.value(0);
    assert_eq!(rings.len(), 2, "exterior plus one interior ring");
}

/// The end-to-end assertion: geometry written as a static MFB snapshot must come
/// back out of the provider structurally identical. This is where a
/// manifest-type / encoded-type mismatch would surface as empty values.
#[tokio::test]
async fn region_geometry_round_trips_through_the_mfb_provider() {
    let dir = tempfile::tempdir().unwrap();
    let batch = region_geometry_batch(&[
        RegionGeometry {
            set_id: "s1".into(),
            region_id: "r1".into(),
            geometry: square(0.0, 0.0),
        },
        RegionGeometry {
            set_id: "s1".into(),
            region_id: "r2".into(),
            geometry: square(5.0, 5.0),
        },
    ])
    .unwrap();
    write_static_mfb(dir.path(), "region_geometry", &batch).unwrap();

    let manifest: FlexManifest = serde_json::from_str(
        &std::fs::read_to_string(dir.path().join("region_geometry.manifest.json")).unwrap(),
    )
    .unwrap();
    let store = FlexStore::from_uri(&dir.path().to_string_lossy()).unwrap();
    let provider = MfbTableProvider::from_manifest(manifest, String::new(), store, vec![])
        .await
        .expect("a geometry-bearing static snapshot must load");

    let ctx = SessionContext::new();
    ctx.register_table("region_geometry", Arc::new(provider)).unwrap();

    let out = ctx
        .sql("SELECT region_id, geometry FROM region_geometry ORDER BY region_id")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let rows: usize = out.iter().map(|b| b.num_rows()).sum();
    assert_eq!(rows, 2);

    // The geometry column must survive the provider's schema reconcile with its
    // values intact — an empty column here is the manifest-type mismatch bug.
    let geom = out[0].column_by_name("geometry").expect("geometry column");
    assert_eq!(geom.data_type(), &multi_polygon_arrow_type());
    let list = geom.as_any().downcast_ref::<arrow::array::ListArray>().unwrap();
    assert_eq!(list.value(0).len(), 1, "r1 must still have its polygon");
}
