//! GeoArrow native geometry types — the single source of truth.
//!
//! `DataType::List(Field)` compares the whole child `Field`, name and
//! nullability included. If the encoder, the decoder and
//! `type_string_to_arrow` each build these types inline, any disagreement in a
//! child field name produces a manifest type that does not equal the decoded
//! type, and the MFB provider's reconcile path silently yields empty values.
//! Construct these types here and nowhere else.
//!
//! Child field names follow the GeoArrow convention. They are not load-bearing
//! for interop — consumers dispatch on the extension name and the physical
//! layout — but they must be internally consistent, which is why they live in
//! one place.

use std::sync::Arc;

use arrow::datatypes::{DataType, Field};

/// Arrow extension name for a polygon column.
pub const GEOARROW_POLYGON: &str = "geoarrow.polygon";
/// Arrow extension name for a multipolygon column.
pub const GEOARROW_MULTIPOLYGON: &str = "geoarrow.multipolygon";
/// Extension metadata. Every coordinate in flex-format is WGS84.
pub const GEOARROW_CRS: &str = r#"{"crs":"EPSG:4326"}"#;

/// `FixedSizeList<f64, 2>` — one (x, y) coordinate pair.
pub fn coord_type() -> DataType {
    DataType::FixedSizeList(Arc::new(Field::new("xy", DataType::Float64, false)), 2)
}

/// `List<FixedSizeList<f64, 2>>` — one linear ring.
pub fn ring_type() -> DataType {
    DataType::List(Arc::new(Field::new("vertices", coord_type(), true)))
}

/// `List<List<FixedSizeList<f64, 2>>>` — one polygon: outer ring first, holes after.
pub fn polygon_arrow_type() -> DataType {
    DataType::List(Arc::new(Field::new("rings", ring_type(), true)))
}

/// `List<List<List<FixedSizeList<f64, 2>>>>` — one multipolygon.
pub fn multi_polygon_arrow_type() -> DataType {
    DataType::List(Arc::new(Field::new("polygons", polygon_arrow_type(), true)))
}

fn tagged(name: &str, dt: DataType, ext: &str) -> Field {
    Field::new(name, dt, true).with_metadata(
        [
            ("ARROW:extension:name".to_string(), ext.to_string()),
            ("ARROW:extension:metadata".to_string(), GEOARROW_CRS.to_string()),
        ]
        .into_iter()
        .collect(),
    )
}

/// A polygon column field, tagged so GeoArrow-aware readers recognise it.
pub fn polygon_field(name: &str) -> Field {
    tagged(name, polygon_arrow_type(), GEOARROW_POLYGON)
}

/// A multipolygon column field, tagged so GeoArrow-aware readers recognise it.
pub fn multi_polygon_field(name: &str) -> Field {
    tagged(name, multi_polygon_arrow_type(), GEOARROW_MULTIPOLYGON)
}
