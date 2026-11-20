//! GeoJSON import: FeatureCollection -> named regions.

use flexdb::spatial::region_import::regions_from_geojson;

/// Two square "continents", the shape a Natural Earth extract has.
fn two_feature_collection() -> &'static str {
    r#"{
      "type": "FeatureCollection",
      "features": [
        {
          "type": "Feature",
          "properties": { "id": "north_america", "label": "North America" },
          "geometry": {
            "type": "Polygon",
            "coordinates": [[[-100,40],[-100,45],[-95,45],[-95,40],[-100,40]]]
          }
        },
        {
          "type": "Feature",
          "properties": { "id": "europe", "label": "Europe" },
          "geometry": {
            "type": "MultiPolygon",
            "coordinates": [[[[10,50],[10,52],[12,52],[12,50],[10,50]]]]
          }
        }
      ]
    }"#
}

#[test]
fn a_feature_collection_becomes_one_region_per_feature() {
    let regions = regions_from_geojson(two_feature_collection(), "id", Some("label")).unwrap();

    assert_eq!(regions.len(), 2);
    assert_eq!(regions[0].region_id, "north_america");
    assert_eq!(regions[0].name, "North America");
    assert_eq!(regions[1].region_id, "europe");
    // Both shapes normalise to MultiPolygon, whichever they started as.
    assert_eq!(regions[0].geometry.0.len(), 1);
    assert_eq!(regions[1].geometry.0.len(), 1);
}

#[test]
fn the_name_property_falls_back_to_the_id() {
    let regions = regions_from_geojson(two_feature_collection(), "id", None).unwrap();
    assert_eq!(regions[0].name, "north_america");
}

#[test]
fn a_missing_id_property_is_an_error_naming_the_property() {
    let err = regions_from_geojson(two_feature_collection(), "iso_a3", None).unwrap_err();
    let msg = err.to_string();
    assert!(msg.contains("iso_a3"), "error must name the missing property, got: {msg}");
}

#[test]
fn a_non_areal_geometry_is_rejected() {
    let point = r#"{
      "type": "FeatureCollection",
      "features": [
        { "type": "Feature",
          "properties": { "id": "x" },
          "geometry": { "type": "Point", "coordinates": [0, 0] } }
      ]
    }"#;
    let err = regions_from_geojson(point, "id", None).unwrap_err();
    assert!(err.to_string().to_lowercase().contains("polygon"));
}

#[test]
fn duplicate_region_ids_are_rejected() {
    let dupes = r#"{
      "type": "FeatureCollection",
      "features": [
        { "type": "Feature", "properties": { "id": "a" },
          "geometry": { "type": "Polygon",
            "coordinates": [[[0,0],[0,1],[1,1],[1,0],[0,0]]] } },
        { "type": "Feature", "properties": { "id": "a" },
          "geometry": { "type": "Polygon",
            "coordinates": [[[2,2],[2,3],[3,3],[3,2],[2,2]]] } }
      ]
    }"#;
    let err = regions_from_geojson(dupes, "id", None).unwrap_err();
    assert!(err.to_string().contains("duplicate"));
}

#[test]
fn a_ring_spanning_more_than_180_degrees_is_rejected_at_import() {
    // A single ring stretched from the western Pacific to the eastern Pacific.
    // Whether its interior is the short way across the dateline or the long way
    // across Eurasia is not recoverable from the vertices, and h3o and `geo`
    // guess differently — so `region_cells` would disagree with
    // `st_point_in_polygon` over the same boundary. Import must refuse it, for
    // the same reason a query literal is refused.
    let across = r#"{
      "type": "FeatureCollection",
      "features": [
        { "type": "Feature", "properties": { "id": "pacific" },
          "geometry": { "type": "Polygon",
            "coordinates": [[[170,-10],[170,10],[-170,10],[-170,-10],[170,-10]]] } }
      ]
    }"#;
    let err = regions_from_geojson(across, "id", None).unwrap_err();
    let msg = err.to_string();
    assert!(msg.contains("pacific"), "error must name the region, got: {msg}");
    assert!(msg.contains("antimeridian"), "error must explain the cause, got: {msg}");
}

#[test]
fn the_same_region_split_at_the_dateline_is_accepted() {
    // The RFC 7946 form of the region above: two rings, neither ambiguous.
    // This is the fix the error message tells the caller to apply, so it has to
    // actually work.
    let split = r#"{
      "type": "FeatureCollection",
      "features": [
        { "type": "Feature", "properties": { "id": "pacific" },
          "geometry": { "type": "MultiPolygon", "coordinates": [
            [[[170,-10],[170,10],[180,10],[180,-10],[170,-10]]],
            [[[-180,-10],[-180,10],[-170,10],[-170,-10],[-180,-10]]]
          ] } }
      ]
    }"#;
    let regions = regions_from_geojson(split, "id", None).unwrap();
    assert_eq!(regions[0].geometry.0.len(), 2, "both halves must survive import");
}

use flexdb::spatial::region_import::cells_for_regions;
use h3o::Resolution;

#[test]
fn every_region_gets_a_non_empty_cell_set_at_a_workable_resolution() {
    let regions = regions_from_geojson(two_feature_collection(), "id", Some("label")).unwrap();
    let coverage = cells_for_regions(&regions, "ne_continents", Resolution::Four).unwrap();

    assert_eq!(coverage.len(), 2);
    for c in &coverage {
        assert_eq!(c.set_id, "ne_continents");
        assert!(!c.cells.is_empty(), "region '{}' polyfilled to nothing", c.region_id);
    }
    assert_eq!(coverage[0].region_id, "north_america");
}

#[test]
fn cells_are_sorted_and_deduplicated() {
    let regions = regions_from_geojson(two_feature_collection(), "id", None).unwrap();
    let coverage = cells_for_regions(&regions, "s", Resolution::Four).unwrap();

    for c in &coverage {
        let mut sorted = c.cells.clone();
        sorted.sort_unstable();
        sorted.dedup();
        assert_eq!(&sorted, &c.cells, "cells must be sorted and deduplicated on write");
    }
}

#[test]
fn a_finer_resolution_yields_strictly_more_cells() {
    let regions = regions_from_geojson(two_feature_collection(), "id", None).unwrap();
    let coarse = cells_for_regions(&regions, "s", Resolution::Three).unwrap();
    let fine = cells_for_regions(&regions, "s", Resolution::Five).unwrap();

    assert!(
        fine[0].cells.len() > coarse[0].cells.len(),
        "res 5 ({}) must cover the same area with more cells than res 3 ({})",
        fine[0].cells.len(),
        coarse[0].cells.len()
    );
}

#[test]
fn the_error_for_an_oversized_region_names_the_region() {
    // A whole-hemisphere box at a fine resolution blows past MAX_POLYFILL_CELLS.
    let huge = r#"{
      "type": "FeatureCollection",
      "features": [
        { "type": "Feature", "properties": { "id": "hemisphere" },
          "geometry": { "type": "Polygon",
            "coordinates": [[[-179,-80],[-179,80],[-1,80],[-1,-80],[-179,-80]]] } }
      ]
    }"#;
    let regions = regions_from_geojson(huge, "id", None).unwrap();
    let err = cells_for_regions(&regions, "s", Resolution::Nine).unwrap_err();
    assert!(
        err.to_string().contains("hemisphere"),
        "error must name the offending region, got: {err}"
    );
}
