//! Spatial UDFs over *stored* boundary geometry.
//!
//! Functions:
//!   st_point_in_geom(lat, lng, geometry) → Boolean
//!   h3_polyfill_geom(geometry, resolution) → List<UInt64>
//!   st_geom_to_wkt(geometry) → Utf8
//!
//! The difference from [`super::geo_udfs`] is where the boundary comes from.
//! There it is a WKT or GeoJSON *literal*; here it is a GeoArrow multipolygon
//! *column*, normally `region_geometry.geometry` joined in from the boundary
//! tables. That is what lets a query test exact containment, or re-tile at a
//! resolution the loader never ran, without anyone re-running the loader.
//!
//! Naming follows the existing split: `st_*` for lat/lng geometry, `h3_*` for
//! cell-space operations.
//!
//! ## Why these do not use `PreparedRegion`
//!
//! `st_point_in_polygon_h3` tiles its boundary once and answers each row with a
//! cell lookup. That trade pays off because a literal boundary is one geometry
//! for the whole query, so the two polyfills are amortised over every row.
//!
//! A geometry *column* has no such guarantee, and there is no stable cache key
//! to hang a tiling on. Paying two polyfills to answer one row would be far
//! worse than the planar test it replaces. So `st_point_in_geom` uses the same
//! planar `geo::Contains` that `st_point_in_polygon` uses — which is also why
//! the two agree by construction rather than by careful matching.

use std::sync::Arc;

use arrow::array::*;
use arrow::datatypes::{DataType, Field};
use datafusion::common::{internal_err, Result};
use datafusion::logical_expr::{
    ColumnarValue, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility,
};
use datafusion::prelude::SessionContext;
use flex_format::geometry::multi_polygon_arrow_type;
use geo::{Contains, Coord, LineString, MultiPolygon, Point, Polygon};
use h3o::geom::ContainmentMode;
use wkt::ToWkt as _;

use super::region::{polyfill_cells, reject_antimeridian};
use super::{on_globe, require_resolution, row_count};

// ─── Reading a geometry column ───

/// The geometry argument of one of these UDFs, as a column.
///
/// `Signature::exact` pins the type, so the downcast cannot fail in practice;
/// the error is kept rather than unwrapped because an `internal_err` naming the
/// function is a better failure than a panic inside a query.
fn geometry_column<'a>(value: &'a ColumnarValue, fn_name: &str) -> Result<Option<&'a ListArray>> {
    match value {
        ColumnarValue::Array(arr) => match arr.as_any().downcast_ref::<ListArray>() {
            Some(a) => Ok(Some(a)),
            None => internal_err!(
                "{fn_name}: expected a GeoArrow multipolygon column, got {}",
                arr.data_type()
            ),
        },
        // A typed NULL scalar. Nothing else can reach here: the signature is
        // exact on a nested list, and no literal has that type.
        ColumnarValue::Scalar(_) => Ok(None),
    }
}

/// Read row `i` of a GeoArrow multipolygon column as a `geo::MultiPolygon`.
///
/// `None` for a NULL row, which callers turn into SQL NULL.
fn geom_at(arr: &ListArray, i: usize) -> Option<MultiPolygon<f64>> {
    if arr.is_null(i) {
        return None;
    }
    let polys = arr.value(i);
    let polys = polys.as_any().downcast_ref::<ListArray>()?;

    let mut out = Vec::with_capacity(polys.len());
    for p in 0..polys.len() {
        let rings = polys.value(p);
        let rings = rings.as_any().downcast_ref::<ListArray>()?;

        let mut lines = Vec::with_capacity(rings.len());
        for r in 0..rings.len() {
            let verts = rings.value(r);
            let verts = verts.as_any().downcast_ref::<FixedSizeListArray>()?;
            let mut coords = Vec::with_capacity(verts.len());
            for v in 0..verts.len() {
                let xy = verts.value(v);
                let xy = xy.as_any().downcast_ref::<Float64Array>()?;
                coords.push(Coord { x: xy.value(0), y: xy.value(1) });
            }
            lines.push(LineString::new(coords));
        }
        // Exterior first, holes after — the order region_geometry_batch writes.
        let (exterior, interiors) = lines.split_first()?;
        out.push(Polygon::new(exterior.clone(), interiors.to_vec()));
    }
    Some(MultiPolygon(out))
}

/// Memoises the previous row's geometry within one `invoke_with_args`.
///
/// Converting a thousand-vertex boundary out of Arrow once per row is the same
/// cost trap [`super::region::RegionCache`] exists to avoid for literals, and a
/// region join repeats one boundary across every telemetry row it matched.
///
/// The key is the row's `(start, end)` offsets into the child array, not its
/// coordinates: two rows spanning the same range of the same array are the same
/// geometry, and comparing offsets is O(1) where comparing coordinates would
/// cost as much as the conversion it is meant to save. A copy that lands at a
/// different offset simply misses and is rebuilt, which is correct either way.
struct GeomMemo {
    last: Option<((i32, i32), Arc<MultiPolygon<f64>>)>,
}

impl GeomMemo {
    fn new() -> Self {
        Self { last: None }
    }

    fn get(&mut self, arr: &ListArray, i: usize) -> Option<Arc<MultiPolygon<f64>>> {
        if arr.is_null(i) {
            return None;
        }
        let offsets = arr.value_offsets();
        let key = (offsets[i], offsets[i + 1]);
        if let Some((seen, value)) = &self.last {
            if *seen == key {
                return Some(Arc::clone(value));
            }
        }
        let value = Arc::new(geom_at(arr, i)?);
        self.last = Some((key, Arc::clone(&value)));
        Some(value)
    }
}

// ─── st_point_in_geom ───

/// Exact point-in-polygon against a stored boundary column.
///
/// Returns exactly what `st_point_in_polygon` returns for the same boundary:
/// both run the same planar test, and both gate on [`on_globe`] first so an
/// impossible coordinate is NULL rather than "outside".
#[derive(Debug)]
struct StPointInGeom {
    signature: Signature,
}
impl StPointInGeom {
    fn new() -> Self {
        Self {
            signature: Signature::exact(
                vec![DataType::Float64, DataType::Float64, multi_polygon_arrow_type()],
                Volatility::Immutable,
            ),
        }
    }
}
impl ScalarUDFImpl for StPointInGeom {
    fn as_any(&self) -> &dyn std::any::Any { self }
    fn name(&self) -> &str { "st_point_in_geom" }
    fn signature(&self) -> &Signature { &self.signature }
    fn return_type(&self, _args: &[DataType]) -> Result<DataType> { Ok(DataType::Boolean) }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let n = row_count(&args.args);
        let lat_arr = args.args[0].clone().into_array(n)?;
        let lng_arr = args.args[1].clone().into_array(n)?;
        let lats = lat_arr.as_any().downcast_ref::<Float64Array>().unwrap();
        let lngs = lng_arr.as_any().downcast_ref::<Float64Array>().unwrap();
        let geoms = geometry_column(&args.args[2], self.name())?;

        let mut memo = GeomMemo::new();
        let mut builder = BooleanBuilder::with_capacity(n);
        for i in 0..n {
            if lats.is_null(i) || lngs.is_null(i) || !on_globe(lats.value(i), lngs.value(i)) {
                builder.append_null();
                continue;
            }
            let Some(geom) = geoms.and_then(|g| memo.get(g, i)) else {
                builder.append_null();
                continue;
            };
            // geo is x/y, so longitude goes first.
            builder.append_value(geom.contains(&Point::new(lngs.value(i), lats.value(i))));
        }
        Ok(ColumnarValue::Array(Arc::new(builder.finish())))
    }
}

// ─── h3_polyfill_geom ───

/// Tile a stored boundary into H3 cells at any resolution.
///
/// The same `ContainmentMode::ContainsCentroid` as `h3_polyfill`, so a stored
/// boundary and the same boundary as a literal produce the identical cell set.
///
/// **Not the loader's mode.** `region_import` tiles with `Covers`, because
/// `region_cells` is a prefilter that must not drop a real point. So this does
/// not reproduce `region_cells`, even at the set's own resolution — on Hawaii at
/// res 5 it returns 53 cells where the loader stored 105. Use it to tile at a
/// *different* resolution; re-run the loader to get a covering.
#[derive(Debug)]
struct H3PolyfillGeom {
    signature: Signature,
}
impl H3PolyfillGeom {
    fn new() -> Self {
        Self {
            signature: Signature::exact(
                vec![multi_polygon_arrow_type(), DataType::Int64],
                Volatility::Immutable,
            ),
        }
    }
}
impl ScalarUDFImpl for H3PolyfillGeom {
    fn as_any(&self) -> &dyn std::any::Any { self }
    fn name(&self) -> &str { "h3_polyfill_geom" }
    fn signature(&self) -> &Signature { &self.signature }
    fn return_type(&self, _args: &[DataType]) -> Result<DataType> {
        // Must be built the same way `ListBuilder::finish` builds it, or
        // DataFusion rejects the result for not matching its own declaration.
        Ok(DataType::List(Arc::new(Field::new_list_field(DataType::UInt64, true))))
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let n = row_count(&args.args);
        let geoms = geometry_column(&args.args[0], self.name())?;
        let res_arr = args.args[1].clone().into_array(n)?;
        let resolutions = res_arr.as_any().downcast_ref::<Int64Array>().unwrap();

        let mut memo = GeomMemo::new();
        let mut builder = ListBuilder::new(UInt64Builder::new())
            .with_field(Arc::new(Field::new_list_field(DataType::UInt64, true)));
        for i in 0..n {
            if resolutions.is_null(i) {
                builder.append_null();
                continue;
            }
            let Some(geom) = geoms.and_then(|g| memo.get(g, i)) else {
                builder.append_null();
                continue;
            };
            // An out-of-range resolution decides how the whole region is tiled,
            // so it is a query error, not a per-row NULL.
            let resolution = require_resolution(resolutions.value(i))?;
            // The same rule the importer and the literal path apply: an
            // ambiguous ring would tile differently from how `geo` reads it.
            reject_antimeridian(&geom)?;
            for cell in polyfill_cells(&geom, resolution, ContainmentMode::ContainsCentroid)? {
                builder.values().append_value(u64::from(cell));
            }
            builder.append(true);
        }
        Ok(ColumnarValue::Array(Arc::new(builder.finish())))
    }
}

// ─── st_geom_to_wkt ───

/// Export a stored boundary as WKT.
///
/// The bridge back to the literal-taking UDFs: every function that accepts a
/// WKT boundary works on a stored column through this, and WKT is what other
/// geospatial tooling reads.
#[derive(Debug)]
struct StGeomToWkt {
    signature: Signature,
}
impl StGeomToWkt {
    fn new() -> Self {
        Self {
            signature: Signature::exact(
                vec![multi_polygon_arrow_type()],
                Volatility::Immutable,
            ),
        }
    }
}
impl ScalarUDFImpl for StGeomToWkt {
    fn as_any(&self) -> &dyn std::any::Any { self }
    fn name(&self) -> &str { "st_geom_to_wkt" }
    fn signature(&self) -> &Signature { &self.signature }
    fn return_type(&self, _args: &[DataType]) -> Result<DataType> { Ok(DataType::Utf8) }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let n = row_count(&args.args);
        let geoms = geometry_column(&args.args[0], self.name())?;

        let mut memo = GeomMemo::new();
        let mut builder = StringBuilder::with_capacity(n, n * 64);
        for i in 0..n {
            match geoms.and_then(|g| memo.get(g, i)) {
                Some(geom) => builder.append_value(geom.wkt_string()),
                None => builder.append_null(),
            }
        }
        Ok(ColumnarValue::Array(Arc::new(builder.finish())))
    }
}

/// Register the stored-geometry UDFs.
pub(crate) fn register(ctx: &SessionContext) {
    ctx.register_udf(ScalarUDF::from(StPointInGeom::new()));
    ctx.register_udf(ScalarUDF::from(H3PolyfillGeom::new()));
    ctx.register_udf(ScalarUDF::from(StGeomToWkt::new()));

    tracing::info!("Registered 3 stored-geometry UDFs");
}
