//! Traditional geometry UDFs for DataFusion.
//!
//! Functions:
//!   st_distance_m(lat1, lng1, lat2, lng2) → Float64  (meters, Haversine)
//!   st_point_in_bbox(lat, lng, min_lat, min_lng, max_lat, max_lng) → Boolean
//!   st_point_in_polygon(lat, lng, boundary) → Boolean
//!   st_point_in_polygon_h3(lat, lng, boundary, resolution) → Boolean
//!
//! The last two answer the same question by different routes and must always
//! agree; see [`super::region`] for how the H3 one stays exact.

use std::sync::Arc;

use arrow::array::*;
use arrow::datatypes::DataType;
use datafusion::common::Result;
use datafusion::logical_expr::{ColumnarValue, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility};
use datafusion::prelude::SessionContext;
use geo::{Contains, Distance, Haversine, MultiPolygon, Point};

use super::region::{PreparedRegion, RegionCache};
use super::{on_globe, require_resolution, row_count, BoundaryMemo, ConstUtf8};

// ─── st_distance_m ───

#[derive(Debug)]
struct StDistanceM {
    signature: Signature,
}
impl StDistanceM {
    fn new() -> Self {
        Self {
            signature: Signature::exact(
                vec![DataType::Float64, DataType::Float64, DataType::Float64, DataType::Float64],
                Volatility::Immutable,
            ),
        }
    }
}
impl ScalarUDFImpl for StDistanceM {
    fn as_any(&self) -> &dyn std::any::Any { self }
    fn name(&self) -> &str { "st_distance_m" }
    fn signature(&self) -> &Signature { &self.signature }
    fn return_type(&self, _args: &[DataType]) -> Result<DataType> { Ok(DataType::Float64) }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let n = row_count(&args.args);

        let lat1_arr = args.args[0].clone().into_array(n)?;
        let lng1_arr = args.args[1].clone().into_array(n)?;
        let lat2_arr = args.args[2].clone().into_array(n)?;
        let lng2_arr = args.args[3].clone().into_array(n)?;

        let lat1 = lat1_arr.as_any().downcast_ref::<Float64Array>().unwrap();
        let lng1 = lng1_arr.as_any().downcast_ref::<Float64Array>().unwrap();
        let lat2 = lat2_arr.as_any().downcast_ref::<Float64Array>().unwrap();
        let lng2 = lng2_arr.as_any().downcast_ref::<Float64Array>().unwrap();

        let mut builder = Float64Builder::with_capacity(n);
        for i in 0..n {
            if lat1.is_null(i) || lng1.is_null(i) || lat2.is_null(i) || lng2.is_null(i) {
                builder.append_null();
                continue;
            }
            let p1 = Point::new(lng1.value(i), lat1.value(i));
            let p2 = Point::new(lng2.value(i), lat2.value(i));
            builder.append_value(Haversine::distance(p1, p2));
        }
        Ok(ColumnarValue::Array(Arc::new(builder.finish())))
    }
}

// ─── st_point_in_bbox ───

#[derive(Debug)]
struct StPointInBbox {
    signature: Signature,
}
impl StPointInBbox {
    fn new() -> Self {
        Self {
            signature: Signature::exact(
                vec![
                    DataType::Float64, DataType::Float64,
                    DataType::Float64, DataType::Float64,
                    DataType::Float64, DataType::Float64,
                ],
                Volatility::Immutable,
            ),
        }
    }
}
impl ScalarUDFImpl for StPointInBbox {
    fn as_any(&self) -> &dyn std::any::Any { self }
    fn name(&self) -> &str { "st_point_in_bbox" }
    fn signature(&self) -> &Signature { &self.signature }
    fn return_type(&self, _args: &[DataType]) -> Result<DataType> { Ok(DataType::Boolean) }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let n = row_count(&args.args);

        let lat_arr = args.args[0].clone().into_array(n)?;
        let lng_arr = args.args[1].clone().into_array(n)?;
        let min_lat_arr = args.args[2].clone().into_array(n)?;
        let min_lng_arr = args.args[3].clone().into_array(n)?;
        let max_lat_arr = args.args[4].clone().into_array(n)?;
        let max_lng_arr = args.args[5].clone().into_array(n)?;

        let lat = lat_arr.as_any().downcast_ref::<Float64Array>().unwrap();
        let lng = lng_arr.as_any().downcast_ref::<Float64Array>().unwrap();
        let min_lat = min_lat_arr.as_any().downcast_ref::<Float64Array>().unwrap();
        let min_lng = min_lng_arr.as_any().downcast_ref::<Float64Array>().unwrap();
        let max_lat = max_lat_arr.as_any().downcast_ref::<Float64Array>().unwrap();
        let max_lng = max_lng_arr.as_any().downcast_ref::<Float64Array>().unwrap();

        let mut builder = BooleanBuilder::with_capacity(n);
        for i in 0..n {
            if lat.is_null(i) || lng.is_null(i) {
                builder.append_null();
                continue;
            }
            let la = lat.value(i);
            let ln = lng.value(i);
            let inside = la >= min_lat.value(i) && la <= max_lat.value(i)
                      && ln >= min_lng.value(i) && ln <= max_lng.value(i);
            builder.append_value(inside);
        }
        Ok(ColumnarValue::Array(Arc::new(builder.finish())))
    }
}

// ─── st_point_in_polygon ───

/// Exact point-in-polygon against a WKT or GeoJSON boundary.
///
/// This is the reference implementation: one ray-casting test per row against
/// every edge of the polygon. Correct always, and the right choice when the
/// boundary is simple or the row count is small. For a detailed boundary over a
/// large scan, `st_point_in_polygon_h3` does the same job in roughly constant
/// time per row.
#[derive(Debug)]
struct StPointInPolygon {
    signature: Signature,
    cache: Arc<RegionCache>,
}
impl StPointInPolygon {
    fn new(cache: Arc<RegionCache>) -> Self {
        Self {
            signature: Signature::exact(
                vec![DataType::Float64, DataType::Float64, DataType::Utf8],
                Volatility::Immutable,
            ),
            cache,
        }
    }
}
impl ScalarUDFImpl for StPointInPolygon {
    fn as_any(&self) -> &dyn std::any::Any { self }
    fn name(&self) -> &str { "st_point_in_polygon" }
    fn signature(&self) -> &Signature { &self.signature }
    fn return_type(&self, _args: &[DataType]) -> Result<DataType> { Ok(DataType::Boolean) }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let n = row_count(&args.args);
        let lat_arr = args.args[0].clone().into_array(n)?;
        let lng_arr = args.args[1].clone().into_array(n)?;
        let lats = lat_arr.as_any().downcast_ref::<Float64Array>().unwrap();
        let lngs = lng_arr.as_any().downcast_ref::<Float64Array>().unwrap();
        let boundaries = ConstUtf8::new(&args.args[2], self.name())?;

        let mut memo: BoundaryMemo<'_, MultiPolygon<f64>> = BoundaryMemo::new();
        let mut builder = BooleanBuilder::with_capacity(n);
        for i in 0..n {
            // `on_globe` as well as the null check, so this matches
            // `st_point_in_polygon_h3` on an off-globe coordinate. Without it
            // the planar test would happily answer for latitude 91 while the H3
            // one returned NULL, and the two would disagree.
            if lats.is_null(i) || lngs.is_null(i) || !on_globe(lats.value(i), lngs.value(i)) {
                builder.append_null();
                continue;
            }
            let Some(boundary) = boundaries.value(i) else {
                builder.append_null();
                continue;
            };
            // Unlike a null coordinate, a boundary that will not parse is a
            // mistake in the query — fail loudly rather than return all-NULL.
            let geom = memo.get(boundary, |b| self.cache.geometry(b))?;
            // geo is x/y, so longitude goes first.
            builder.append_value(geom.contains(&Point::new(lngs.value(i), lats.value(i))));
        }
        Ok(ColumnarValue::Array(Arc::new(builder.finish())))
    }
}

// ─── st_point_in_polygon_h3 ───

/// Point-in-polygon accelerated by an H3 tiling of the boundary.
///
/// Returns exactly what [`StPointInPolygon`] returns — the tiling is an index,
/// not an approximation. The boundary is tiled once per (boundary, resolution)
/// per session; each row then costs one `latLngToCell` and one hash lookup,
/// with the full edge walk reserved for the small fraction of points that land
/// in a cell the boundary passes through.
///
/// Resolution is the accuracy/memory dial: finer means a thinner fringe and
/// fewer exact tests, at the cost of a bigger cell set. Resolution 7-9 suits
/// most regions.
#[derive(Debug)]
struct StPointInPolygonH3 {
    signature: Signature,
    cache: Arc<RegionCache>,
}
impl StPointInPolygonH3 {
    fn new(cache: Arc<RegionCache>) -> Self {
        Self {
            signature: Signature::exact(
                vec![DataType::Float64, DataType::Float64, DataType::Utf8, DataType::Int64],
                Volatility::Immutable,
            ),
            cache,
        }
    }
}
impl ScalarUDFImpl for StPointInPolygonH3 {
    fn as_any(&self) -> &dyn std::any::Any { self }
    fn name(&self) -> &str { "st_point_in_polygon_h3" }
    fn signature(&self) -> &Signature { &self.signature }
    fn return_type(&self, _args: &[DataType]) -> Result<DataType> { Ok(DataType::Boolean) }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let n = row_count(&args.args);
        let lat_arr = args.args[0].clone().into_array(n)?;
        let lng_arr = args.args[1].clone().into_array(n)?;
        let res_arr = args.args[3].clone().into_array(n)?;
        let lats = lat_arr.as_any().downcast_ref::<Float64Array>().unwrap();
        let lngs = lng_arr.as_any().downcast_ref::<Float64Array>().unwrap();
        let resolutions = res_arr.as_any().downcast_ref::<Int64Array>().unwrap();
        let boundaries = ConstUtf8::new(&args.args[2], self.name())?;

        // Keyed on the boundary alone, so a resolution column that changes
        // between rows falls back to the shared cache rather than silently
        // reusing the wrong tiling. In practice the resolution is a literal.
        let mut memo: BoundaryMemo<'_, PreparedRegion> = BoundaryMemo::new();
        let mut last_resolution: Option<i64> = None;

        let mut builder = BooleanBuilder::with_capacity(n);
        for i in 0..n {
            if lats.is_null(i) || lngs.is_null(i) || resolutions.is_null(i) {
                builder.append_null();
                continue;
            }
            let Some(boundary) = boundaries.value(i) else {
                builder.append_null();
                continue;
            };
            let raw_resolution = resolutions.value(i);
            // An out-of-range resolution decides how the whole region is tiled,
            // so it is a query error, not a per-row NULL.
            let resolution = require_resolution(raw_resolution)?;
            if last_resolution != Some(raw_resolution) {
                memo = BoundaryMemo::new();
                last_resolution = Some(raw_resolution);
            }
            let region = memo.get(boundary, |b| self.cache.prepared(b, resolution))?;
            match region.contains_point(lats.value(i), lngs.value(i)) {
                Some(v) => builder.append_value(v),
                None => builder.append_null(),
            }
        }
        Ok(ColumnarValue::Array(Arc::new(builder.finish())))
    }
}

/// Register all geometry UDFs.
pub(crate) fn register(ctx: &SessionContext, cache: &Arc<RegionCache>) {
    ctx.register_udf(ScalarUDF::from(StDistanceM::new()));
    ctx.register_udf(ScalarUDF::from(StPointInBbox::new()));
    ctx.register_udf(ScalarUDF::from(StPointInPolygon::new(Arc::clone(cache))));
    ctx.register_udf(ScalarUDF::from(StPointInPolygonH3::new(Arc::clone(cache))));

    tracing::info!("Registered 4 geometry UDFs");
}
