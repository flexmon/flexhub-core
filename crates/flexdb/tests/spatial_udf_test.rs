//! End-to-end tests for the spatial UDFs, driven through SQL.
//!
//! Deliberately *not* behind `integration-tests`: everything here runs against
//! an in-memory table in-process, with no server, no GCS and no fixture files,
//! so it all runs in CI.
//!
//! `spatial/region.rs` has the geometry-level unit tests. These check the layer
//! above it — that the functions are registered under the right names, that
//! argument coercion picks the overload we meant, and that the two independent
//! point-in-polygon implementations agree when driven from SQL.

use std::sync::Arc;

use arrow::array::{Array, BooleanArray, Float64Array, Int64Array, StringArray, UInt64Array};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use datafusion::datasource::MemTable;
use datafusion::prelude::SessionContext;

/// An irregular quadrilateral over San Francisco. Irregular on purpose: a
/// rectangle on round coordinates invites grid points and cell centres to land
/// exactly on an edge, where a disagreement between two implementations would
/// be a floating-point tie rather than a real bug.
const SF: &str = "POLYGON((-122.52 37.71, -122.35 37.70, -122.36 37.83, -122.51 37.81, -122.52 37.71))";

/// The same quadrilateral as GeoJSON.
const SF_GEOJSON: &str = r#"{"type":"Polygon","coordinates":[
    [[-122.52,37.71],[-122.35,37.70],[-122.36,37.83],[-122.51,37.81],[-122.52,37.71]]]}"#;

fn ctx() -> SessionContext {
    let ctx = SessionContext::new();
    flexdb::spatial::register_spatial_udfs(&ctx);
    ctx
}

async fn run(ctx: &SessionContext, sql: &str) -> Vec<RecordBatch> {
    ctx.sql(sql)
        .await
        .unwrap_or_else(|e| panic!("plan failed for `{sql}`: {e}"))
        .collect()
        .await
        .unwrap_or_else(|e| panic!("execute failed for `{sql}`: {e}"))
}

/// The single value produced by a one-row, one-column query.
async fn scalar(ctx: &SessionContext, sql: &str) -> RecordBatch {
    let batches = run(ctx, sql).await;
    assert_eq!(batches.len(), 1, "expected one batch from `{sql}`");
    assert_eq!(batches[0].num_rows(), 1, "expected one row from `{sql}`");
    batches[0].clone()
}

async fn scalar_i64(ctx: &SessionContext, sql: &str) -> i64 {
    let b = scalar(ctx, sql).await;
    b.column(0).as_any().downcast_ref::<Int64Array>().expect("Int64 result").value(0)
}

async fn scalar_bool(ctx: &SessionContext, sql: &str) -> Option<bool> {
    let b = scalar(ctx, sql).await;
    let a = b.column(0).as_any().downcast_ref::<BooleanArray>().expect("Boolean result");
    (!a.is_null(0)).then(|| a.value(0))
}

async fn scalar_string(ctx: &SessionContext, sql: &str) -> Option<String> {
    let b = scalar(ctx, sql).await;
    let a = b.column(0).as_any().downcast_ref::<StringArray>().expect("Utf8 result");
    (!a.is_null(0)).then(|| a.value(0).to_string())
}

/// The vertices of [`SF`], for generating points along its edges.
const SF_RING: [(f64, f64); 5] = [
    (37.71, -122.52),
    (37.70, -122.35),
    (37.83, -122.36),
    (37.81, -122.51),
    (37.71, -122.52),
];

/// A grid of points covering the test polygon and a margin around it, plus a
/// dense band hugging its edges.
///
/// The grid offsets are deliberately not round: stepping by exactly 0.01 from a
/// round origin puts points on the polygon's vertices.
///
/// The band is the part that earns its keep. A uniform grid samples the fringe
/// only by accident, and the fringe is the *only* place the two predicates can
/// differ — everywhere else one of them short-circuits on a cell lookup that is
/// right by construction. So walk each edge and straddle it at two scales,
/// including points exactly on the line.
fn point_grid() -> (Vec<f64>, Vec<f64>) {
    let mut lats = Vec::new();
    let mut lngs = Vec::new();
    for i in 0..44 {
        for j in 0..47 {
            lats.push(37.6503 + f64::from(i) * 0.006_11);
            lngs.push(-122.5817 + f64::from(j) * 0.006_37);
        }
    }

    const STEPS: i32 = 40;
    for edge in SF_RING.windows(2) {
        let ((lat0, lng0), (lat1, lng1)) = (edge[0], edge[1]);
        for s in 0..=STEPS {
            let t = f64::from(s) / f64::from(STEPS);
            let lat = lat0 + (lat1 - lat0) * t;
            let lng = lng0 + (lng1 - lng0) * t;
            // On the edge, then either side of it at two magnitudes — one
            // comfortably inside a cell, one down at the precision where a
            // ray-cast and a cell lookup are most likely to part company.
            for (dlat, dlng) in [
                (0.0, 0.0),
                (0.000_4, 0.0),
                (-0.000_4, 0.0),
                (0.0, 0.000_4),
                (0.0, -0.000_4),
                (0.000_004, 0.0),
                (-0.000_004, 0.0),
                (0.0, 0.000_004),
                (0.0, -0.000_004),
            ] {
                lats.push(lat + dlat);
                lngs.push(lng + dlng);
            }
        }
    }

    (lats, lngs)
}

/// Register `points(lat, lng)`, repeating the grid `repeats` times so the scan
/// spans more than one RecordBatch.
async fn with_points(ctx: &SessionContext, repeats: usize) -> usize {
    let (mut lats, mut lngs) = point_grid();
    let one = lats.len();
    for _ in 1..repeats {
        lats.extend_from_within(..one);
        lngs.extend_from_within(..one);
    }
    let n = lats.len();

    let schema = Arc::new(Schema::new(vec![
        Field::new("lat", DataType::Float64, false),
        Field::new("lng", DataType::Float64, false),
    ]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(Float64Array::from(lats)), Arc::new(Float64Array::from(lngs))],
    )
    .unwrap();
    let table = MemTable::try_new(schema, vec![vec![batch]]).unwrap();
    ctx.register_table("points", Arc::new(table)).unwrap();
    n
}

/// Register `cells(hex, raw)` — the same H3 cells in both representations.
async fn with_cells(ctx: &SessionContext) {
    use h3o::{LatLng, Resolution};
    let mut hex = Vec::new();
    let mut raw = Vec::new();
    for i in 0..50 {
        let ll = LatLng::new(37.70 + f64::from(i) * 0.002, -122.45 + f64::from(i) * 0.003).unwrap();
        let cell = ll.to_cell(Resolution::Nine);
        hex.push(format!("{:x}", u64::from(cell)));
        raw.push(u64::from(cell));
    }
    let schema = Arc::new(Schema::new(vec![
        Field::new("hex", DataType::Utf8, false),
        Field::new("raw", DataType::UInt64, false),
    ]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(StringArray::from(hex)) as Arc<dyn Array>,
            Arc::new(UInt64Array::from(raw)),
        ],
    )
    .unwrap();
    let table = MemTable::try_new(schema, vec![vec![batch]]).unwrap();
    ctx.register_table("cells", Arc::new(table)).unwrap();
}

// ─── Dual-type cell arguments ───

#[tokio::test]
async fn hex_and_uint64_cells_give_the_same_answers() {
    // The point of the UInt64 overloads: H3F stores `h3_cell_id` as a native
    // u64, so before this every H3 UDF was unusable on the format they were
    // written for. Both spellings must be interchangeable.
    let ctx = ctx();
    with_cells(&ctx).await;

    for (hex_call, raw_call) in [
        ("h3_resolution(hex)", "h3_resolution(raw)"),
        ("h3_is_valid(hex)", "h3_is_valid(raw)"),
        ("h3_contains(h3_parent(hex, 5), hex)", "h3_contains(h3_parent(raw, 5), raw)"),
        ("h3_distance(hex, h3_parent(hex, 9))", "h3_distance(raw, h3_parent(raw, 9))"),
    ] {
        let sql =
            format!("SELECT count(*) FROM cells WHERE {hex_call} IS DISTINCT FROM {raw_call}");
        assert_eq!(scalar_i64(&ctx, &sql).await, 0, "mismatch: {hex_call} vs {raw_call}");
    }

    // h3_parent returns a different *type* per overload, so the values cannot
    // be compared directly. Round both through h3_boundary_wkt, which takes
    // either type and returns Utf8 for both.
    let sql = "SELECT count(*) FROM cells WHERE h3_boundary_wkt(h3_parent(hex, 5)) \
               IS DISTINCT FROM h3_boundary_wkt(h3_parent(raw, 5))";
    assert_eq!(scalar_i64(&ctx, sql).await, 0);
}

#[tokio::test]
async fn h3_parent_returns_the_type_it_was_given() {
    let ctx = ctx();
    with_cells(&ctx).await;

    let hex_out = run(&ctx, "SELECT h3_parent(hex, 5) AS p FROM cells LIMIT 1").await;
    assert_eq!(hex_out[0].schema().field(0).data_type(), &DataType::Utf8);

    let raw_out = run(&ctx, "SELECT h3_parent(raw, 5) AS p FROM cells LIMIT 1").await;
    assert_eq!(raw_out[0].schema().field(0).data_type(), &DataType::UInt64);
}

#[tokio::test]
async fn h3_from_latlng_has_both_output_types() {
    let ctx = ctx();
    let hex = scalar_string(&ctx, "SELECT h3_from_latlng(37.77, -122.42, 9)").await.unwrap();

    let b = scalar(&ctx, "SELECT h3_from_latlng_u64(37.77, -122.42, 9)").await;
    assert_eq!(b.schema().field(0).data_type(), &DataType::UInt64);
    let raw = b.column(0).as_any().downcast_ref::<UInt64Array>().unwrap().value(0);

    assert_eq!(hex, format!("{raw:x}"), "the two forms must be the same 64 bits");
}

// ─── Point in polygon ───

#[tokio::test]
async fn polygon_predicates_agree_over_a_grid() {
    // The load-bearing test for the whole feature. `st_point_in_polygon` walks
    // every edge; `st_point_in_polygon_h3` answers from a cell lookup and only
    // falls back to the edge walk on the fringe. They must never disagree, at
    // any resolution — the resolution is a speed dial, not an accuracy one.
    //
    // The point set includes a band along the boundary (see `point_grid`), so
    // the fringe path is sampled deliberately rather than by luck. Changing the
    // resolution moves the interior/fringe split underneath those points, which
    // is what makes running this at three resolutions worth the time.
    let ctx = ctx();
    let total = with_points(&ctx, 1).await;

    for resolution in [5, 7, 9] {
        let disagreements = scalar_i64(
            &ctx,
            &format!(
                "SELECT count(*) FROM points WHERE st_point_in_polygon(lat, lng, '{SF}') \
                 IS DISTINCT FROM st_point_in_polygon_h3(lat, lng, '{SF}', {resolution})"
            ),
        )
        .await;
        assert_eq!(disagreements, 0, "resolution {resolution} disagreed with the exact test");
    }

    // A test that only ever saw `false` would also report zero disagreements.
    let inside = scalar_i64(
        &ctx,
        &format!("SELECT count(*) FROM points WHERE st_point_in_polygon(lat, lng, '{SF}')"),
    )
    .await;
    assert!(inside > 100, "only {inside} of {total} grid points were inside the polygon");
    assert!(inside < total as i64, "every grid point was inside; the margin is too small");
}

#[tokio::test]
async fn polygon_predicates_are_stable_across_batches() {
    // `invoke_with_args` runs once per batch and the region cache is shared
    // across them, so a caching bug shows up as later batches differing from
    // the first. Six copies of the grid is comfortably more than one 8192-row
    // batch.
    let ctx = ctx();
    let total = with_points(&ctx, 6).await;
    assert!(total > 8192, "need more than one batch to make this test meaningful");

    let disagreements = scalar_i64(
        &ctx,
        &format!(
            "SELECT count(*) FROM points WHERE st_point_in_polygon(lat, lng, '{SF}') \
             IS DISTINCT FROM st_point_in_polygon_h3(lat, lng, '{SF}', 8)"
        ),
    )
    .await;
    assert_eq!(disagreements, 0);

    // And the same grid repeated must give the same count each time round.
    let inside = scalar_i64(
        &ctx,
        &format!("SELECT count(*) FROM points WHERE st_point_in_polygon_h3(lat, lng, '{SF}', 8)"),
    )
    .await;
    assert_eq!(inside % 6, 0, "the repeated grid produced an inconsistent count: {inside}");
}

#[tokio::test]
async fn wkt_and_geojson_boundaries_agree() {
    let ctx = ctx();
    with_points(&ctx, 1).await;
    let geojson = SF_GEOJSON.replace('\n', " ");
    let disagreements = scalar_i64(
        &ctx,
        &format!(
            "SELECT count(*) FROM points WHERE st_point_in_polygon(lat, lng, '{SF}') \
             IS DISTINCT FROM st_point_in_polygon(lat, lng, '{geojson}')"
        ),
    )
    .await;
    assert_eq!(disagreements, 0);
}

// ─── Polyfill ───

#[tokio::test]
async fn scalar_and_table_polyfill_return_the_same_cells() {
    let ctx = ctx();
    // array_length returns UInt64; cast so it lines up with count(*)'s Int64.
    let from_list = scalar_i64(
        &ctx,
        &format!("SELECT CAST(array_length(h3_polyfill('{SF}', 8)) AS BIGINT)"),
    )
    .await;
    let from_table =
        scalar_i64(&ctx, &format!("SELECT count(*) FROM h3_polyfill_table('{SF}', 8)")).await;

    assert!(from_list > 0, "the polygon should tile into some cells at resolution 8");
    assert_eq!(from_list, from_table, "the two forms must produce the same cell set");

    // Every cell is distinct — a polyfill that double-counted would still match
    // on count if both forms shared the bug, so check for duplicates directly.
    let distinct = scalar_i64(
        &ctx,
        &format!("SELECT count(DISTINCT cell) FROM h3_polyfill_table('{SF}', 8)"),
    )
    .await;
    assert_eq!(distinct, from_table);
}

#[tokio::test]
async fn polyfilled_cells_are_inside_the_boundary() {
    // h3_polyfill selects on the cell centroid, and st_h3_in_polygon tests the
    // centroid, so every polyfilled cell must satisfy it. This is what makes
    // `JOIN h3_polyfill_table(...)` and `WHERE st_h3_in_polygon(...)` two ways
    // of writing the same filter.
    let ctx = ctx();
    let outside = scalar_i64(
        &ctx,
        &format!(
            "SELECT count(*) FROM h3_polyfill_table('{SF}', 8) \
             WHERE NOT st_h3_in_polygon(cell, '{SF}')"
        ),
    )
    .await;
    assert_eq!(outside, 0);
}

#[tokio::test]
async fn polyfill_output_column_matches_a_uint64_cell_column() {
    // The reason `cell` is UInt64: joining it against H3F's h3_cell_id must not
    // need a cast. If this ever needs `arrow_cast` to plan, the type drifted.
    let ctx = ctx();
    with_cells(&ctx).await;
    let matched = scalar_i64(
        &ctx,
        &format!(
            "SELECT count(*) FROM cells c \
             JOIN h3_polyfill_table('{SF}', 9) r ON c.raw = r.cell"
        ),
    )
    .await;
    assert!(matched > 0, "the sample cells lie inside the polygon, so some should join");
}

#[tokio::test]
async fn polyfill_refuses_an_oversized_region() {
    let ctx = ctx();
    let err = ctx
        .sql("SELECT count(*) FROM h3_polyfill_table('POLYGON((0 0, 20 0, 20 20, 0 20, 0 0))', 12)")
        .await
        .err()
        .expect("a 20-degree box at resolution 12 must be refused");
    assert!(err.to_string().contains("limit"), "unhelpful error: {err}");
}

// ─── h3_boundary_wkt ───

#[tokio::test]
async fn boundary_wkt_contains_its_own_cell_centre() {
    // Round trip: take a cell, ask for its hexagon, then ask whether the point
    // that produced the cell is inside that hexagon. Catches a coordinate-order
    // swap, which is the classic way to get this wrong and the one thing that
    // would not show up as a parse error.
    let ctx = ctx();
    let sql = "SELECT st_point_in_polygon(37.7749, -122.4194, \
               h3_boundary_wkt(h3_from_latlng_u64(37.7749, -122.4194, 9)))";
    assert_eq!(scalar_bool(&ctx, sql).await, Some(true));

    let wkt = scalar_string(&ctx, "SELECT h3_boundary_wkt(h3_from_latlng(37.7749, -122.4194, 9))")
        .await
        .unwrap();
    assert!(wkt.starts_with("POLYGON"), "not WKT: {wkt}");
}

// ─── Nulls and errors ───

#[tokio::test]
async fn null_inputs_produce_null_output() {
    let ctx = ctx();
    for sql in [
        "SELECT h3_parent(CAST(NULL AS VARCHAR), 5)",
        "SELECT h3_resolution(CAST(NULL AS VARCHAR))",
        "SELECT h3_boundary_wkt(CAST(NULL AS VARCHAR))",
        "SELECT h3_from_latlng(CAST(NULL AS DOUBLE), -122.4, 9)",
    ] {
        let b = scalar(&ctx, sql).await;
        assert!(b.column(0).is_null(0), "expected NULL from `{sql}`");
    }

    for sql in [
        format!("SELECT st_point_in_polygon(CAST(NULL AS DOUBLE), -122.4, '{SF}')"),
        format!("SELECT st_point_in_polygon_h3(37.77, CAST(NULL AS DOUBLE), '{SF}', 8)"),
        format!("SELECT st_h3_in_polygon(CAST(NULL AS VARCHAR), '{SF}')"),
        "SELECT st_point_in_polygon(37.77, -122.4, CAST(NULL AS VARCHAR))".to_string(),
    ] {
        assert_eq!(scalar_bool(&ctx, &sql).await, None, "expected NULL from `{sql}`");
    }

    // An unparseable cell is NULL, not an error: cell columns come from data,
    // and one bad row should not fail the query.
    assert_eq!(scalar_bool(&ctx, "SELECT h3_is_valid('not-a-cell')").await, Some(false));
    let b = scalar(&ctx, "SELECT h3_resolution('not-a-cell')").await;
    assert!(b.column(0).is_null(0));
}

#[tokio::test]
async fn an_off_globe_coordinate_is_null_from_both_predicates() {
    // h3o accepts a latitude of 91 and wraps it onto a real cell, so without an
    // explicit range check the H3 predicate would answer for a point that does
    // not exist — and answer something different from the planar one. Both
    // return NULL instead, which also keeps `h3_from_latlng` from minting a
    // confident cell ID out of bad data.
    let ctx = ctx();
    for (lat, lng) in [("91.0", "0.0"), ("-90.5", "0.0"), ("0.0", "181.0")] {
        for f in ["st_point_in_polygon(%LAT%, %LNG%, '%B%')", "st_point_in_polygon_h3(%LAT%, %LNG%, '%B%', 8)"] {
            let sql = format!(
                "SELECT {}",
                f.replace("%LAT%", lat).replace("%LNG%", lng).replace("%B%", SF)
            );
            assert_eq!(scalar_bool(&ctx, &sql).await, None, "expected NULL from `{sql}`");
        }
        let sql = format!("SELECT h3_from_latlng({lat}, {lng}, 9)");
        assert_eq!(scalar_string(&ctx, &sql).await, None, "expected NULL from `{sql}`");
    }

    // A coordinate that is merely far from the polygon still answers false —
    // the guard must not have swallowed the ordinary outside case.
    let sql = format!("SELECT st_point_in_polygon_h3(-33.86, 151.21, '{SF}', 8)");
    assert_eq!(scalar_bool(&ctx, &sql).await, Some(false));
}

#[tokio::test]
async fn a_bad_boundary_is_an_error_not_a_null() {
    // The opposite rule from a bad cell. A boundary is written by whoever wrote
    // the query, so a typo in it should stop the query rather than quietly
    // return "nothing matched" — which looks exactly like a correct empty result.
    let ctx = ctx();
    for boundary in ["POLYGON((0 0, 1", "POINT(1 1)", "{not json", ""] {
        let sql = format!("SELECT st_point_in_polygon(37.77, -122.4, '{boundary}')");
        let outcome = match ctx.sql(&sql).await {
            Err(e) => Err(e),
            Ok(df) => df.collect().await,
        };
        assert!(outcome.is_err(), "boundary `{boundary}` should have been rejected");
    }
}

#[tokio::test]
async fn an_antimeridian_crossing_boundary_is_rejected() {
    // h3o would tile this by guessing the short way round while the planar test
    // would take the long way, so the two predicates would disagree. Refusing
    // the input is the only way to keep the promise that they never do.
    let ctx = ctx();
    let sql = "SELECT st_point_in_polygon(5.0, 175.0, \
               'POLYGON((170 0, -170 0, -170 10, 170 10, 170 0))')";
    let outcome = match ctx.sql(sql).await {
        Err(e) => Err(e),
        Ok(df) => df.collect().await,
    };
    let err = outcome.err().expect("an antimeridian-crossing polygon must be rejected");
    assert!(err.to_string().contains("antimeridian"), "unhelpful error: {err}");

    // Split into a MultiPolygon it is accepted, which is the fix the error
    // message tells you to apply.
    assert_eq!(
        scalar_bool(
            &ctx,
            "SELECT st_point_in_polygon(5.0, 175.0, \
             'MULTIPOLYGON(((170 0, 180 0, 180 10, 170 10, 170 0)), \
             ((-180 0, -170 0, -170 10, -180 10, -180 0)))')"
        )
        .await,
        Some(true)
    );
}

#[tokio::test]
async fn an_out_of_range_resolution_is_reported() {
    let ctx = ctx();
    let sql = format!("SELECT st_point_in_polygon_h3(37.77, -122.4, '{SF}', 20)");
    let outcome = match ctx.sql(&sql).await {
        Err(e) => Err(e),
        Ok(df) => df.collect().await,
    };
    let err = outcome.err().expect("resolution 20 does not exist");
    assert!(err.to_string().contains("0 and 15"), "unhelpful error: {err}");
}
