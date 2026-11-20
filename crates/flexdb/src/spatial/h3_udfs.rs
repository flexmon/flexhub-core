//! H3-native spatial UDFs for DataFusion.
//!
//! Functions:
//!   h3_contains(parent, child) → Boolean
//!   h3_parent(cell, resolution) → same type as `cell`
//!   h3_distance(cell_a, cell_b) → Int32
//!   h3_from_latlng(lat, lng, resolution) → Utf8
//!   h3_from_latlng_u64(lat, lng, resolution) → UInt64
//!   h3_resolution(cell) → UInt8
//!   h3_is_valid(cell) → Boolean
//!   h3_boundary_wkt(cell) → Utf8
//!   st_h3_in_polygon(cell, boundary) → Boolean
//!   h3_polyfill(boundary, resolution) → List<UInt64>
//!
//! Every `cell` argument accepts a hex string or a native `UInt64` — see the
//! module docs on [`super`] for why both exist.

use std::sync::Arc;

use arrow::array::*;
use arrow::datatypes::{DataType, Field};
use datafusion::common::Result;
use datafusion::logical_expr::{
    ColumnarValue, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, TypeSignature,
    Volatility,
};
use datafusion::prelude::SessionContext;
use geo::{Contains, MultiPolygon, Point};
use h3o::geom::ContainmentMode;
use h3o::{CellIndex, LatLng};
use wkt::ToWkt;

use super::region::{polyfill_cells, RegionCache};
use super::{
    cell_return_type, on_globe, require_resolution, resolution_from_i64, row_count, BoundaryMemo,
    CellBuilder, CellColumn, ConstUtf8,
};

/// Overload set for a function taking N cells and nothing else.
///
/// **The `UInt64` variant must come first.** DataFusion resolves a `OneOf` by
/// walking the list and taking the first entry the arguments can be *coerced*
/// into, and its coercion table says any type at all coerces into `Utf8`. With
/// the string variant first, a `UInt64` column would be cast to its decimal
/// representation and then read back as hex — every row silently NULL. With the
/// integer variant first, a `Utf8` argument fails it (nothing coerces into
/// `UInt64` except narrower integers) and falls through to the string variant,
/// which is what we want.
fn cell_signature(arity: usize) -> Signature {
    Signature::one_of(
        vec![
            TypeSignature::Exact(vec![DataType::UInt64; arity]),
            TypeSignature::Exact(vec![DataType::Utf8; arity]),
        ],
        Volatility::Immutable,
    )
}

/// As [`cell_signature`], with a trailing `Int64` resolution argument.
fn cell_and_resolution_signature() -> Signature {
    Signature::one_of(
        vec![
            TypeSignature::Exact(vec![DataType::UInt64, DataType::Int64]),
            TypeSignature::Exact(vec![DataType::Utf8, DataType::Int64]),
        ],
        Volatility::Immutable,
    )
}

/// As [`cell_signature`], with a trailing `Utf8` boundary argument.
fn cell_and_boundary_signature() -> Signature {
    Signature::one_of(
        vec![
            TypeSignature::Exact(vec![DataType::UInt64, DataType::Utf8]),
            TypeSignature::Exact(vec![DataType::Utf8, DataType::Utf8]),
        ],
        Volatility::Immutable,
    )
}

// ─── h3_contains ───

#[derive(Debug)]
struct H3Contains {
    signature: Signature,
}
impl H3Contains {
    fn new() -> Self {
        Self { signature: cell_signature(2) }
    }
}
impl ScalarUDFImpl for H3Contains {
    fn as_any(&self) -> &dyn std::any::Any { self }
    fn name(&self) -> &str { "h3_contains" }
    fn signature(&self) -> &Signature { &self.signature }
    fn return_type(&self, _args: &[DataType]) -> Result<DataType> { Ok(DataType::Boolean) }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let n = row_count(&args.args);
        let parent_arr = args.args[0].clone().into_array(n)?;
        let child_arr = args.args[1].clone().into_array(n)?;
        let parents = CellColumn::new(&parent_arr, self.name())?;
        let children = CellColumn::new(&child_arr, self.name())?;

        let mut builder = BooleanBuilder::with_capacity(n);
        for i in 0..n {
            let result = (|| -> Option<bool> {
                let parent = parents.cell(i)?;
                let child = children.cell(i)?;
                let child_parent = child.parent(parent.resolution())?;
                Some(child_parent == parent)
            })();
            match result {
                Some(v) => builder.append_value(v),
                None => builder.append_null(),
            }
        }
        Ok(ColumnarValue::Array(Arc::new(builder.finish())))
    }
}

// ─── h3_parent ───

#[derive(Debug)]
struct H3Parent {
    signature: Signature,
}
impl H3Parent {
    fn new() -> Self {
        Self { signature: cell_and_resolution_signature() }
    }
}
impl ScalarUDFImpl for H3Parent {
    fn as_any(&self) -> &dyn std::any::Any { self }
    fn name(&self) -> &str { "h3_parent" }
    fn signature(&self) -> &Signature { &self.signature }
    /// Cell in, same kind of cell out — so `h3_parent(h3_cell_id, 5)` on H3F
    /// stays a `UInt64` that can be joined straight back against another cell
    /// column, instead of forcing a cast at every use site.
    fn return_type(&self, args: &[DataType]) -> Result<DataType> { Ok(cell_return_type(args)) }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let n = row_count(&args.args);
        let cell_arr = args.args[0].clone().into_array(n)?;
        let res_arr = args.args[1].clone().into_array(n)?;
        let cells = CellColumn::new(&cell_arr, self.name())?;
        let resolutions = res_arr.as_any().downcast_ref::<Int64Array>().unwrap();

        let mut builder = CellBuilder::new(args.return_type, n)?;
        for i in 0..n {
            let parent = (|| -> Option<CellIndex> {
                if resolutions.is_null(i) {
                    return None;
                }
                let cell = cells.cell(i)?;
                cell.parent(resolution_from_i64(resolutions.value(i))?)
            })();
            builder.append(parent);
        }
        Ok(ColumnarValue::Array(builder.finish()))
    }
}

// ─── h3_distance ───

#[derive(Debug)]
struct H3Distance {
    signature: Signature,
}
impl H3Distance {
    fn new() -> Self {
        Self { signature: cell_signature(2) }
    }
}
impl ScalarUDFImpl for H3Distance {
    fn as_any(&self) -> &dyn std::any::Any { self }
    fn name(&self) -> &str { "h3_distance" }
    fn signature(&self) -> &Signature { &self.signature }
    fn return_type(&self, _args: &[DataType]) -> Result<DataType> { Ok(DataType::Int32) }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let n = row_count(&args.args);
        let a_arr = args.args[0].clone().into_array(n)?;
        let b_arr = args.args[1].clone().into_array(n)?;
        let a_cells = CellColumn::new(&a_arr, self.name())?;
        let b_cells = CellColumn::new(&b_arr, self.name())?;

        let mut builder = Int32Builder::with_capacity(n);
        for i in 0..n {
            let result = (|| -> Option<i32> {
                let a = a_cells.cell(i)?;
                let b = b_cells.cell(i)?;
                // `grid_distance` is already i32; it errors for cells at
                // different resolutions or too far apart to share a local IJ
                // frame, both of which are NULL rather than a query failure.
                a.grid_distance(b).ok()
            })();
            match result {
                Some(v) => builder.append_value(v),
                None => builder.append_null(),
            }
        }
        Ok(ColumnarValue::Array(Arc::new(builder.finish())))
    }
}

// ─── h3_from_latlng / h3_from_latlng_u64 ───

/// Two functions rather than one, because DataFusion picks an overload from the
/// argument types and these two differ only in what they return. The `_u64`
/// form is the one to use when the result is going to be compared against an
/// H3F `h3_cell_id` or a DGF `_dg_cell_id`.
#[derive(Debug)]
struct H3FromLatLng {
    signature: Signature,
    name: &'static str,
    return_type: DataType,
}
impl H3FromLatLng {
    fn new(name: &'static str, return_type: DataType) -> Self {
        Self {
            signature: Signature::exact(
                vec![DataType::Float64, DataType::Float64, DataType::Int64],
                Volatility::Immutable,
            ),
            name,
            return_type,
        }
    }
}
impl ScalarUDFImpl for H3FromLatLng {
    fn as_any(&self) -> &dyn std::any::Any { self }
    fn name(&self) -> &str { self.name }
    fn signature(&self) -> &Signature { &self.signature }
    fn return_type(&self, _args: &[DataType]) -> Result<DataType> { Ok(self.return_type.clone()) }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let n = row_count(&args.args);
        let lat_arr = args.args[0].clone().into_array(n)?;
        let lng_arr = args.args[1].clone().into_array(n)?;
        let res_arr = args.args[2].clone().into_array(n)?;
        let lats = lat_arr.as_any().downcast_ref::<Float64Array>().unwrap();
        let lngs = lng_arr.as_any().downcast_ref::<Float64Array>().unwrap();
        let resolutions = res_arr.as_any().downcast_ref::<Int64Array>().unwrap();

        let mut builder = CellBuilder::new(args.return_type, n)?;
        for i in 0..n {
            let cell = (|| -> Option<CellIndex> {
                if lats.is_null(i) || lngs.is_null(i) || resolutions.is_null(i) {
                    return None;
                }
                // h3o wraps an out-of-range latitude onto a real cell somewhere
                // else rather than rejecting it, so bad data would come back as
                // a confident wrong answer. NULL is the honest result.
                if !on_globe(lats.value(i), lngs.value(i)) {
                    return None;
                }
                let ll = LatLng::new(lats.value(i), lngs.value(i)).ok()?;
                Some(ll.to_cell(resolution_from_i64(resolutions.value(i))?))
            })();
            builder.append(cell);
        }
        Ok(ColumnarValue::Array(builder.finish()))
    }
}

// ─── h3_resolution ───

#[derive(Debug)]
struct H3Resolution {
    signature: Signature,
}
impl H3Resolution {
    fn new() -> Self {
        Self { signature: cell_signature(1) }
    }
}
impl ScalarUDFImpl for H3Resolution {
    fn as_any(&self) -> &dyn std::any::Any { self }
    fn name(&self) -> &str { "h3_resolution" }
    fn signature(&self) -> &Signature { &self.signature }
    fn return_type(&self, _args: &[DataType]) -> Result<DataType> { Ok(DataType::UInt8) }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let n = row_count(&args.args);
        let cell_arr = args.args[0].clone().into_array(n)?;
        let cells = CellColumn::new(&cell_arr, self.name())?;

        let mut builder = UInt8Builder::with_capacity(n);
        for i in 0..n {
            match cells.cell(i) {
                Some(cell) => builder.append_value(u8::from(cell.resolution())),
                None => builder.append_null(),
            }
        }
        Ok(ColumnarValue::Array(Arc::new(builder.finish())))
    }
}

// ─── h3_is_valid ───

#[derive(Debug)]
struct H3IsValid {
    signature: Signature,
}
impl H3IsValid {
    fn new() -> Self {
        Self { signature: cell_signature(1) }
    }
}
impl ScalarUDFImpl for H3IsValid {
    fn as_any(&self) -> &dyn std::any::Any { self }
    fn name(&self) -> &str { "h3_is_valid" }
    fn signature(&self) -> &Signature { &self.signature }
    fn return_type(&self, _args: &[DataType]) -> Result<DataType> { Ok(DataType::Boolean) }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let n = row_count(&args.args);
        let cell_arr = args.args[0].clone().into_array(n)?;
        let cells = CellColumn::new(&cell_arr, self.name())?;

        let mut builder = BooleanBuilder::with_capacity(n);
        for i in 0..n {
            // Deliberately never null: this is the predicate you reach for when
            // you do not trust the column, and `WHERE NOT h3_is_valid(c)` has to
            // return the junk rows rather than filter them out as unknown. A SQL
            // NULL is therefore `false` here, not NULL — `cell()` already folds
            // nulls and unparseable bits together into `None`.
            builder.append_value(cells.cell(i).is_some());
        }
        Ok(ColumnarValue::Array(Arc::new(builder.finish())))
    }
}

// ─── h3_boundary_wkt ───

/// The cell's hexagon as a WKT `POLYGON`, for handing to a mapping tool.
#[derive(Debug)]
struct H3BoundaryWkt {
    signature: Signature,
}
impl H3BoundaryWkt {
    fn new() -> Self {
        Self { signature: cell_signature(1) }
    }
}
impl ScalarUDFImpl for H3BoundaryWkt {
    fn as_any(&self) -> &dyn std::any::Any { self }
    fn name(&self) -> &str { "h3_boundary_wkt" }
    fn signature(&self) -> &Signature { &self.signature }
    fn return_type(&self, _args: &[DataType]) -> Result<DataType> { Ok(DataType::Utf8) }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let n = row_count(&args.args);
        let cell_arr = args.args[0].clone().into_array(n)?;
        let cells = CellColumn::new(&cell_arr, self.name())?;

        // A hexagon ring is seven "lng lat" pairs; 220 bytes is a comfortable
        // upper bound at full double precision.
        let mut builder = StringBuilder::with_capacity(n, n * 220);
        for i in 0..n {
            match cells.cell(i) {
                Some(cell) => {
                    let polygon = geo::Polygon::from(cell);
                    builder.append_value(polygon.wkt_string());
                }
                None => builder.append_null(),
            }
        }
        Ok(ColumnarValue::Array(Arc::new(builder.finish())))
    }
}

// ─── st_h3_in_polygon ───

/// Is a cell's centre inside a boundary?
///
/// This is the cheap sibling of `st_point_in_polygon_h3`: it needs no polyfill,
/// just the parsed geometry, because a cell already *is* a point once you take
/// its centre. Note that is the definition — a cell that straddles the boundary
/// counts as inside only if its centre is inside. That is the same rule
/// `h3_polyfill` uses, so `st_h3_in_polygon(c, b)` and `c IN h3_polyfill(b, r)`
/// agree for any cell at resolution `r`.
#[derive(Debug)]
struct StH3InPolygon {
    signature: Signature,
    cache: Arc<RegionCache>,
}
impl StH3InPolygon {
    fn new(cache: Arc<RegionCache>) -> Self {
        Self { signature: cell_and_boundary_signature(), cache }
    }
}
impl ScalarUDFImpl for StH3InPolygon {
    fn as_any(&self) -> &dyn std::any::Any { self }
    fn name(&self) -> &str { "st_h3_in_polygon" }
    fn signature(&self) -> &Signature { &self.signature }
    fn return_type(&self, _args: &[DataType]) -> Result<DataType> { Ok(DataType::Boolean) }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let n = row_count(&args.args);
        let cell_arr = args.args[0].clone().into_array(n)?;
        let cells = CellColumn::new(&cell_arr, self.name())?;
        let boundaries = ConstUtf8::new(&args.args[1], self.name())?;

        let mut memo: BoundaryMemo<'_, MultiPolygon<f64>> = BoundaryMemo::new();
        let mut builder = BooleanBuilder::with_capacity(n);
        for i in 0..n {
            let (Some(cell), Some(boundary)) = (cells.cell(i), boundaries.value(i)) else {
                builder.append_null();
                continue;
            };
            // A bad boundary is a bug in the query, not a property of the row,
            // so it fails the whole call rather than nulling one value.
            let geom = memo.get(boundary, |b| self.cache.geometry(b))?;
            let centre = LatLng::from(cell);
            builder.append_value(geom.contains(&Point::new(centre.lng(), centre.lat())));
        }
        Ok(ColumnarValue::Array(Arc::new(builder.finish())))
    }
}

// ─── h3_polyfill ───

/// Every cell whose centre falls inside the boundary, as a `List<UInt64>`.
///
/// `ContainsCentroid` is H3's own `polygonToCells` rule, and it is the only mode
/// that assigns each cell to exactly one region when you polyfill a set of
/// adjacent boundaries. `Covers` would hand edge cells to both neighbours and
/// duplicate rows on the join.
///
/// For a region big enough that the list is unwieldy, use the table function
/// `h3_polyfill_table` instead — same cells, one per row.
#[derive(Debug)]
struct H3Polyfill {
    signature: Signature,
    cache: Arc<RegionCache>,
}
impl H3Polyfill {
    fn new(cache: Arc<RegionCache>) -> Self {
        Self {
            signature: Signature::exact(
                vec![DataType::Utf8, DataType::Int64],
                Volatility::Immutable,
            ),
            cache,
        }
    }
}
impl ScalarUDFImpl for H3Polyfill {
    fn as_any(&self) -> &dyn std::any::Any { self }
    fn name(&self) -> &str { "h3_polyfill" }
    fn signature(&self) -> &Signature { &self.signature }
    fn return_type(&self, _args: &[DataType]) -> Result<DataType> {
        // Must be built the same way `ListBuilder::finish` builds it, or
        // DataFusion rejects the result for not matching its own declaration.
        Ok(DataType::List(Arc::new(Field::new_list_field(DataType::UInt64, true))))
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let n = row_count(&args.args);
        let boundaries = ConstUtf8::new(&args.args[0], self.name())?;
        let res_arr = args.args[1].clone().into_array(n)?;
        let resolutions = res_arr.as_any().downcast_ref::<Int64Array>().unwrap();

        let mut memo: BoundaryMemo<'_, MultiPolygon<f64>> = BoundaryMemo::new();
        // Both arguments are normally literals, in which case DataFusion folds
        // this away at planning time and `n` is 1. The per-row cost only shows
        // up when the boundary comes from a column, and the memo covers that.
        let mut builder = ListBuilder::new(UInt64Builder::new())
            .with_field(Arc::new(Field::new_list_field(DataType::UInt64, true)));
        for i in 0..n {
            let Some(boundary) = boundaries.value(i) else {
                builder.append_null();
                continue;
            };
            if resolutions.is_null(i) {
                builder.append_null();
                continue;
            }
            let resolution = require_resolution(resolutions.value(i))?;
            let geom = memo.get(boundary, |b| self.cache.geometry(b))?;
            for cell in polyfill_cells(&geom, resolution, ContainmentMode::ContainsCentroid)? {
                builder.values().append_value(u64::from(cell));
            }
            builder.append(true);
        }
        Ok(ColumnarValue::Array(Arc::new(builder.finish())))
    }
}

/// Register all H3 UDFs.
pub(crate) fn register(ctx: &SessionContext, cache: &Arc<RegionCache>) {
    ctx.register_udf(ScalarUDF::from(H3Contains::new()));
    ctx.register_udf(ScalarUDF::from(H3Parent::new()));
    ctx.register_udf(ScalarUDF::from(H3Distance::new()));
    ctx.register_udf(ScalarUDF::from(H3FromLatLng::new("h3_from_latlng", DataType::Utf8)));
    ctx.register_udf(ScalarUDF::from(H3FromLatLng::new(
        "h3_from_latlng_u64",
        DataType::UInt64,
    )));
    ctx.register_udf(ScalarUDF::from(H3Resolution::new()));
    ctx.register_udf(ScalarUDF::from(H3IsValid::new()));
    ctx.register_udf(ScalarUDF::from(H3BoundaryWkt::new()));
    ctx.register_udf(ScalarUDF::from(StH3InPolygon::new(Arc::clone(cache))));
    ctx.register_udf(ScalarUDF::from(H3Polyfill::new(Arc::clone(cache))));

    tracing::info!("Registered 10 H3 spatial UDFs");
}
