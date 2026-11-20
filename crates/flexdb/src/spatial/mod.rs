//! Spatial UDF registration for DataFusion.
//!
//! Registers H3-native and traditional geometry functions, plus the shared
//! argument-decoding helpers the two use.
//!
//! ## Cell columns come in two types
//!
//! H3 cells reach FlexDB two ways. H3F's `h3_cell_id` and DGF's `_dg_cell_id`
//! are native `UInt64` — that is what the binary formats store and what the
//! providers hand back. Cells that arrive from Kafka, BigQuery or a SQL literal
//! are the canonical 15-character lowercase hex string. Both are the same 64
//! bits, so every cell-taking UDF accepts either via [`CellColumn`], and every
//! cell-returning UDF gives back whichever type it was handed via [`CellBuilder`].

// `register_spatial_udfs` is the entry point the server needs; the UDF
// submodules stay crate-internal so that `RegionCache` and friends do not become
// part of flexdb's public API. `region` is public because the `region_loader`
// binary is a separate crate and needs the parser and the tiler — only the two
// functions and the cell cap inside it are `pub`.
pub(crate) mod geo_udfs;
pub(crate) mod geom_udfs;
pub(crate) mod h3_udfs;
pub(crate) mod polyfill_table;
pub mod region;
pub mod region_data;
pub mod region_import;

use std::sync::Arc;

use arrow::array::{Array, ArrayRef, StringArray, StringBuilder, UInt64Array, UInt64Builder};
use arrow::datatypes::DataType;
use datafusion::common::{exec_err, internal_err, Result, ScalarValue};
use datafusion::logical_expr::ColumnarValue;
use datafusion::prelude::SessionContext;
use h3o::{CellIndex, Resolution};

use region::RegionCache;

/// Register all spatial UDFs with a DataFusion session.
///
/// The polygon functions share one [`RegionCache`], so a boundary used by
/// `st_point_in_polygon` in the WHERE clause and by `h3_polyfill` in the SELECT
/// is parsed once for the session rather than once per function per batch.
pub fn register_spatial_udfs(ctx: &SessionContext) {
    let cache = Arc::new(RegionCache::new());
    h3_udfs::register(ctx, &cache);
    geo_udfs::register(ctx, &cache);
    polyfill_table::register(ctx, &cache);
    // No RegionCache: a geometry column has no stable cache key. See the
    // module docs for why the stored-geometry path is planar rather than tiled.
    geom_udfs::register(ctx);
}

/// Determine the output row count from a slice of ColumnarValues.
/// Column arrays have the full batch length; scalar constants have length 1.
pub(crate) fn row_count(args: &[ColumnarValue]) -> usize {
    args.iter()
        .map(|a| match a {
            ColumnarValue::Array(arr) => arr.len(),
            ColumnarValue::Scalar(_) => 1,
        })
        .max()
        .unwrap_or(1)
}

/// An H3 resolution argument, validated.
///
/// `Resolution::try_from` takes a `u8`, so an `as` cast would silently wrap 256
/// to resolution 0 — a query asking for nonsense would return plausible-looking
/// continent-sized cells instead of complaining.
pub(crate) fn resolution_from_i64(v: i64) -> Option<Resolution> {
    u8::try_from(v).ok().and_then(|r| Resolution::try_from(r).ok())
}

/// As [`resolution_from_i64`], but reports the bad value.
///
/// Used where the resolution decides how a whole region is tiled rather than
/// what one row evaluates to: silently nulling every row of a polyfill because
/// someone typed 20 hides the mistake instead of pointing at it.
pub(crate) fn require_resolution(v: i64) -> Result<Resolution> {
    match resolution_from_i64(v) {
        Some(r) => Ok(r),
        None => exec_err!("H3 resolution must be between 0 and 15, got {v}"),
    }
}

/// Is this a point on the globe?
///
/// h3o does **not** range-check: `LatLng::new` rejects only infinities and NaN,
/// so a latitude of 91 is accepted and wrapped onto a real cell somewhere else
/// entirely. That matters because `st_point_in_polygon` and
/// `st_point_in_polygon_h3` promise to return the same answer, and only one of
/// them goes through h3o — an unchecked latitude is the one input that could
/// make them disagree. Every UDF that turns a lat/lng pair into a cell or tests
/// it against a region gates on this first and returns SQL NULL when it fails,
/// which is also the honest answer: an off-globe coordinate is bad data, not a
/// point that happens to be outside the region.
///
/// NaN fails too — every comparison against NaN is false, so the range check
/// rejects it without a separate `is_finite` test.
pub(crate) fn on_globe(lat: f64, lng: f64) -> bool {
    (-90.0..=90.0).contains(&lat) && (-180.0..=180.0).contains(&lng)
}

// ─── Dual-type cell input ───

/// A column of H3 cells, hex-string or native `UInt64`.
pub(crate) enum CellColumn<'a> {
    Hex(&'a StringArray),
    Raw(&'a UInt64Array),
}

impl<'a> CellColumn<'a> {
    /// `fn_name` is only used for the error message, which should never fire —
    /// the UDF signature restricts the input to the two types handled here.
    pub(crate) fn new(arr: &'a ArrayRef, fn_name: &str) -> Result<Self> {
        match arr.data_type() {
            DataType::Utf8 => Ok(Self::Hex(arr.as_any().downcast_ref::<StringArray>().unwrap())),
            DataType::UInt64 => Ok(Self::Raw(arr.as_any().downcast_ref::<UInt64Array>().unwrap())),
            other => internal_err!("{fn_name}: expected Utf8 or UInt64 cell column, got {other}"),
        }
    }

    /// `None` for a null or for bits that are not a valid cell — callers turn
    /// both into SQL NULL, which is what the existing UDFs already did for
    /// unparseable hex.
    pub(crate) fn cell(&self, i: usize) -> Option<CellIndex> {
        let raw = match self {
            Self::Hex(a) => {
                if a.is_null(i) {
                    return None;
                }
                u64::from_str_radix(a.value(i), 16).ok()?
            }
            Self::Raw(a) => {
                if a.is_null(i) {
                    return None;
                }
                a.value(i)
            }
        };
        CellIndex::try_from(raw).ok()
    }
}

// ─── Dual-type cell output ───

/// Builds a cell column of whichever type the UDF said it would return.
pub(crate) enum CellBuilder {
    Hex(StringBuilder),
    Raw(UInt64Builder),
}

impl CellBuilder {
    /// 16 bytes per value: an H3 index is 15 hex characters at every resolution.
    pub(crate) fn new(return_type: &DataType, n: usize) -> Result<Self> {
        match return_type {
            DataType::Utf8 => Ok(Self::Hex(StringBuilder::with_capacity(n, n * 16))),
            DataType::UInt64 => Ok(Self::Raw(UInt64Builder::with_capacity(n))),
            other => internal_err!("cell output must be Utf8 or UInt64, got {other}"),
        }
    }

    pub(crate) fn append(&mut self, cell: Option<CellIndex>) {
        match (self, cell) {
            (Self::Hex(b), Some(c)) => b.append_value(format!("{:x}", u64::from(c))),
            (Self::Hex(b), None) => b.append_null(),
            (Self::Raw(b), Some(c)) => b.append_value(u64::from(c)),
            (Self::Raw(b), None) => b.append_null(),
        }
    }

    pub(crate) fn finish(self) -> ArrayRef {
        match self {
            Self::Hex(mut b) => Arc::new(b.finish()),
            Self::Raw(mut b) => Arc::new(b.finish()),
        }
    }
}

/// Cell in, same type out.
///
/// DataFusion asks for the return type before it sees any data, so a UDF that
/// mirrors its input type has to answer from the declared argument types.
pub(crate) fn cell_return_type(arg_types: &[DataType]) -> DataType {
    match arg_types.first() {
        Some(DataType::UInt64) => DataType::UInt64,
        _ => DataType::Utf8,
    }
}

// ─── Boundary arguments ───

/// A boundary argument that is usually — but not necessarily — a literal.
///
/// Region boundaries run to megabytes of WKT. `ColumnarValue::into_array(n)`
/// would expand a literal one into `n` copies of that string before the first
/// row is evaluated, so the scalar case is kept as a borrow into the
/// `ScalarValue` instead. The column case is supported because a boundary can
/// legitimately come from a joined dimension table.
pub(crate) enum ConstUtf8<'a> {
    Scalar(Option<&'a str>),
    Column(&'a StringArray),
}

impl<'a> ConstUtf8<'a> {
    pub(crate) fn new(value: &'a ColumnarValue, fn_name: &str) -> Result<Self> {
        match value {
            ColumnarValue::Scalar(
                ScalarValue::Utf8(s) | ScalarValue::LargeUtf8(s) | ScalarValue::Utf8View(s),
            ) => Ok(Self::Scalar(s.as_deref())),
            ColumnarValue::Scalar(other) => {
                internal_err!("{fn_name}: expected a string boundary, got {}", other.data_type())
            }
            ColumnarValue::Array(arr) => match arr.as_any().downcast_ref::<StringArray>() {
                Some(a) => Ok(Self::Column(a)),
                None => internal_err!(
                    "{fn_name}: expected a Utf8 boundary column, got {}",
                    arr.data_type()
                ),
            },
        }
    }

    /// `None` means SQL NULL. A literal NULL boundary nulls every row rather
    /// than raising, which is what every other UDF here does with a null input.
    pub(crate) fn value(&self, i: usize) -> Option<&'a str> {
        match self {
            Self::Scalar(s) => *s,
            Self::Column(a) => {
                if a.is_null(i) {
                    None
                } else {
                    Some(a.value(i))
                }
            }
        }
    }

    /// True when every row shares one boundary, so the caller can hoist the
    /// cache lookup out of the row loop.
    #[allow(dead_code)]
    pub(crate) fn is_constant(&self) -> bool {
        matches!(self, Self::Scalar(_))
    }
}

/// Memoises the previous row's boundary lookup within one `invoke_with_args`.
///
/// [`RegionCache`] is behind a mutex. Taking that lock once per row would put
/// every partition of a scan in a queue behind each other for what is nearly
/// always the same answer, since the boundary is a literal. Remembering just
/// the last one takes the lock out of the row loop entirely.
///
/// The comparison is on the slice's address and length, not its contents: a
/// boundary is a WKT string that can run to megabytes, and a memcmp per row
/// would cost more than the lock it saves. Address equality holds for the
/// literal case ([`ConstUtf8::Scalar`] hands back the same `&str` every row);
/// for a column it usually misses, and a miss just falls through to the cache,
/// which is correct either way.
pub(crate) struct BoundaryMemo<'a, T> {
    last: Option<(&'a str, Arc<T>)>,
}

impl<'a, T> BoundaryMemo<'a, T> {
    pub(crate) fn new() -> Self {
        Self { last: None }
    }

    pub(crate) fn get(
        &mut self,
        boundary: &'a str,
        load: impl FnOnce(&str) -> Result<Arc<T>>,
    ) -> Result<Arc<T>> {
        if let Some((seen, value)) = &self.last {
            if std::ptr::eq(seen.as_ptr(), boundary.as_ptr()) && seen.len() == boundary.len() {
                return Ok(Arc::clone(value));
            }
        }
        let value = load(boundary)?;
        self.last = Some((boundary, Arc::clone(&value)));
        Ok(value)
    }
}
