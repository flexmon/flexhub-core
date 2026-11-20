//! UDFs that read boundary geometry out of a column rather than a literal.

use std::sync::Arc;

use arrow::array::{Array, ArrayRef, BooleanArray, Int64Array, ListArray, StringArray};
use arrow::buffer::NullBuffer;
use arrow::datatypes::DataType;
use arrow::record_batch::RecordBatch;
use datafusion::datasource::MemTable;
use datafusion::prelude::SessionContext;
use flexdb::spatial::region_data::{RegionGeometry, region_geometry_batch};
use flexdb::spatial::register_spatial_udfs;

/// The unit square (0,0)-(1,1) as a one-row `region_geometry` batch.
///
/// Built with `region_geometry_batch`, so the tests exercise the same builder
/// the loader uses rather than a parallel construction.
fn unit_square_batch() -> RecordBatch {
    region_geometry_batch(&[RegionGeometry {
        set_id: "s1".into(),
        region_id: "unit_square".into(),
        geometry: geo::MultiPolygon(vec![geo::Polygon::new(
            geo::LineString::from(vec![
                (0.0, 0.0),
                (1.0, 0.0),
                (1.0, 1.0),
                (0.0, 1.0),
                (0.0, 0.0),
            ]),
            vec![],
        )]),
    }])
    .expect("batch")
}

/// The same batch with the geometry NULL.
///
/// The array is re-wrapped with an all-null validity buffer rather than nested
/// by hand a second time: a NULL row still carries offsets, and reusing
/// `region_geometry_batch` keeps them consistent with a real row's.
fn null_geometry_batch() -> RecordBatch {
    let batch = unit_square_batch();
    let geom = batch.column(2).as_any().downcast_ref::<ListArray>().unwrap();
    let DataType::List(child) = geom.data_type().clone() else { unreachable!() };
    let nulled = ListArray::new(
        child,
        geom.offsets().clone(),
        Arc::clone(geom.values()),
        Some(NullBuffer::new_null(geom.len())),
    );
    RecordBatch::try_new(
        batch.schema(),
        vec![
            Arc::clone(batch.column(0)),
            Arc::clone(batch.column(1)),
            Arc::new(nulled) as ArrayRef,
        ],
    )
    .expect("batch")
}

/// Register `batch` as table `g` in a context carrying the spatial UDFs.
fn ctx_with(batch: RecordBatch) -> SessionContext {
    let ctx = SessionContext::new();
    register_spatial_udfs(&ctx);
    let schema = batch.schema();
    let table = MemTable::try_new(schema, vec![vec![batch]]).unwrap();
    ctx.register_table("g", Arc::new(table)).unwrap();
    ctx
}

async fn ctx_with_unit_square() -> SessionContext {
    ctx_with(unit_square_batch())
}

fn bool_at(batches: &[RecordBatch], col: usize) -> Option<bool> {
    let a = batches[0].column(col).as_any().downcast_ref::<BooleanArray>().unwrap();
    if a.is_null(0) { None } else { Some(a.value(0)) }
}

fn int_at(batches: &[RecordBatch], col: usize) -> Option<i64> {
    let a = batches[0].column(col).as_any().downcast_ref::<Int64Array>().unwrap();
    if a.is_null(0) { None } else { Some(a.value(0)) }
}

fn str_at(batches: &[RecordBatch], col: usize) -> Option<String> {
    let a = batches[0].column(col).as_any().downcast_ref::<StringArray>().unwrap();
    if a.is_null(0) { None } else { Some(a.value(0).to_string()) }
}

#[tokio::test]
async fn point_inside_a_stored_boundary_is_contained() {
    let ctx = ctx_with_unit_square().await;
    let df = ctx.sql("SELECT st_point_in_geom(0.5, 0.5, geometry) AS hit FROM g").await.unwrap();
    let batches = df.collect().await.unwrap();
    assert_eq!(bool_at(&batches, 0), Some(true));
}

#[tokio::test]
async fn point_outside_a_stored_boundary_is_not_contained() {
    let ctx = ctx_with_unit_square().await;
    let df = ctx.sql("SELECT st_point_in_geom(9.0, 9.0, geometry) AS hit FROM g").await.unwrap();
    let batches = df.collect().await.unwrap();
    assert_eq!(bool_at(&batches, 0), Some(false));
}

#[tokio::test]
async fn stored_geometry_agrees_with_the_same_boundary_as_a_wkt_literal() {
    // The load-bearing test. It proves the stored geometry means the same thing
    // as a hand-written boundary, which is what makes Phase 2 a replacement for
    // Phase 1's cell approximation rather than a second, subtly different answer.
    let ctx = ctx_with_unit_square().await;
    let df = ctx
        .sql(
            "SELECT st_point_in_geom(0.25, 0.75, geometry)
                 = st_point_in_polygon(0.25, 0.75,
                     'POLYGON((0 0, 1 0, 1 1, 0 1, 0 0))') AS agree
             FROM g",
        )
        .await
        .unwrap();
    let batches = df.collect().await.unwrap();
    assert_eq!(bool_at(&batches, 0), Some(true));
}

#[tokio::test]
async fn stored_geometry_repolyfills_at_a_resolution_the_loader_never_used() {
    // The capability Phase 1 cannot offer at all.
    let ctx = ctx_with_unit_square().await;
    for res in [4u8, 7u8] {
        let df = ctx
            .sql(&format!(
                "SELECT CAST(array_length(h3_polyfill_geom(geometry, {res})) AS BIGINT) AS n FROM g"
            ))
            .await
            .unwrap();
        let batches = df.collect().await.unwrap();
        assert!(int_at(&batches, 0).unwrap() > 0, "res {res} produced no cells");
    }
}

#[tokio::test]
async fn finer_resolution_yields_more_cells() {
    let ctx = ctx_with_unit_square().await;
    let df = ctx
        .sql(
            "SELECT CAST(array_length(h3_polyfill_geom(geometry, 4)) AS BIGINT) AS coarse,
                    CAST(array_length(h3_polyfill_geom(geometry, 7)) AS BIGINT) AS fine
             FROM g",
        )
        .await
        .unwrap();
    let batches = df.collect().await.unwrap();
    assert!(int_at(&batches, 1).unwrap() > int_at(&batches, 0).unwrap());
}

#[tokio::test]
async fn repolyfill_agrees_with_the_same_boundary_as_a_wkt_literal() {
    // Same containment mode, same cells: the stored geometry must tile exactly
    // as the literal does, or `region_cells` and `region_geometry` would drift.
    let ctx = ctx_with_unit_square().await;
    let df = ctx
        .sql(
            "SELECT h3_polyfill_geom(geometry, 7)
                  = h3_polyfill('POLYGON((0 0, 1 0, 1 1, 0 1, 0 0))', 7) AS agree
             FROM g",
        )
        .await
        .unwrap();
    let batches = df.collect().await.unwrap();
    assert_eq!(bool_at(&batches, 0), Some(true));
}

#[tokio::test]
async fn stored_geometry_exports_as_parseable_wkt() {
    let ctx = ctx_with_unit_square().await;
    let df = ctx.sql("SELECT st_geom_to_wkt(geometry) AS w FROM g").await.unwrap();
    let batches = df.collect().await.unwrap();
    let w = str_at(&batches, 0).unwrap();
    assert!(w.starts_with("MULTIPOLYGON"), "got {w}");
    // Round-trip: the exported WKT must be accepted by the literal path.
    let df = ctx.sql(&format!("SELECT st_point_in_polygon(0.5, 0.5, '{w}') AS hit")).await.unwrap();
    assert_eq!(bool_at(&df.collect().await.unwrap(), 0), Some(true));
}

#[tokio::test]
async fn a_null_geometry_gives_null_not_an_error() {
    // Matches the null-in / null-out contract every other spatial UDF follows.
    //
    // The null has to be a NULL *row* of the geometry column. A bare SQL `NULL`
    // has no type and these signatures are exact on a nested list, which nothing
    // coerces into; and SQL constructs that produce a null from a value —
    // `NULLIF`, `CASE ... = ...` — all need equality, which arrow-rs refuses on
    // a nested list ("Nested comparison ... use make_comparator instead").
    let ctx = ctx_with(null_geometry_batch());
    let df = ctx.sql("SELECT st_point_in_geom(0.5, 0.5, geometry) AS hit FROM g").await.unwrap();
    assert_eq!(bool_at(&df.collect().await.unwrap(), 0), None);

    // The other two follow the same contract.
    let df = ctx.sql("SELECT st_geom_to_wkt(geometry) AS w FROM g").await.unwrap();
    assert_eq!(str_at(&df.collect().await.unwrap(), 0), None);
    let df = ctx.sql("SELECT h3_polyfill_geom(geometry, 7) AS c FROM g").await.unwrap();
    assert!(df.collect().await.unwrap()[0].column(0).is_null(0));
}

#[tokio::test]
async fn an_off_globe_coordinate_gives_null() {
    // Same rule as every other spatial UDF: bad data is NULL, not "outside".
    let ctx = ctx_with_unit_square().await;
    let df = ctx.sql("SELECT st_point_in_geom(91.0, 0.5, geometry) AS hit FROM g").await.unwrap();
    assert_eq!(bool_at(&df.collect().await.unwrap(), 0), None);
}
