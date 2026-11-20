//! `h3_polyfill_table(boundary, resolution)` — a boundary's cells, one per row.
//!
//! The scalar `h3_polyfill` returns a `List<UInt64>`, which is convenient for a
//! single lookup and awkward for everything else: joining a region against a
//! cell-keyed table means unnesting it first, and a region at resolution 9 can
//! carry hundreds of thousands of cells in one value. As a table function the
//! same cells arrive as ordinary rows, so the planner can hash-join them:
//!
//! ```sql
//! SELECT t.*
//! FROM   h3f_table t
//! JOIN   h3_polyfill_table('POLYGON((...))', 8) r ON t.h3_cell_id = r.cell
//! ```
//!
//! The output column is `cell UInt64`, matching H3F's `h3_cell_id` and DGF's
//! `_dg_cell_id` so the join needs no cast.

use std::sync::Arc;

use arrow::array::{ArrayRef, UInt64Array};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use arrow::record_batch::RecordBatch;
use datafusion::catalog::{TableFunctionImpl, TableProvider};
use datafusion::common::{plan_err, Result, ScalarValue};
use datafusion::datasource::MemTable;
use datafusion::logical_expr::Expr;
use datafusion::prelude::SessionContext;
use h3o::geom::ContainmentMode;

use super::region::{polyfill_cells, RegionCache};
use super::require_resolution;

/// Rows per emitted batch. Also the partition size: one batch per partition
/// lets DataFusion spread a large region's cells across cores on the join,
/// which is the whole reason to prefer this over the scalar form.
const BATCH_ROWS: usize = 8192;

#[derive(Debug)]
pub(crate) struct H3PolyfillTable {
    cache: Arc<RegionCache>,
}

impl H3PolyfillTable {
    fn new(cache: Arc<RegionCache>) -> Self {
        Self { cache }
    }

    fn schema() -> SchemaRef {
        // Not nullable: a polyfill either produces a cell or produces no row.
        Arc::new(Schema::new(vec![Field::new("cell", DataType::UInt64, false)]))
    }
}

impl TableFunctionImpl for H3PolyfillTable {
    fn call(&self, args: &[Expr]) -> Result<Arc<dyn TableProvider>> {
        let [boundary_expr, resolution_expr] = args else {
            return plan_err!(
                "h3_polyfill_table takes exactly 2 arguments (boundary, resolution), got {}",
                args.len()
            );
        };

        // A table function is resolved at planning time, before any data
        // exists, so its arguments genuinely have to be constants — there is no
        // row to read a column from. Say so rather than letting the user wonder
        // why a column reference did not work.
        let boundary = match boundary_expr {
            Expr::Literal(ScalarValue::Utf8(Some(s)) | ScalarValue::LargeUtf8(Some(s))) => s,
            other => {
                return plan_err!(
                    "h3_polyfill_table: boundary must be a string literal, got {other}"
                )
            }
        };
        let resolution = match resolution_expr {
            Expr::Literal(ScalarValue::Int64(Some(v))) => require_resolution(*v)?,
            Expr::Literal(ScalarValue::UInt64(Some(v))) => {
                require_resolution(i64::try_from(*v).unwrap_or(i64::MAX))?
            }
            other => {
                return plan_err!(
                    "h3_polyfill_table: resolution must be an integer literal, got {other}"
                )
            }
        };

        let geom = self.cache.geometry(boundary)?;
        // ContainsCentroid — H3's own polygonToCells rule, so a cell belongs to
        // exactly one of a set of adjacent regions and the join cannot double
        // count. See `h3_polyfill` for the same note.
        let cells = polyfill_cells(&geom, resolution, ContainmentMode::ContainsCentroid)?;

        let schema = Self::schema();
        let mut partitions: Vec<Vec<RecordBatch>> = cells
            .chunks(BATCH_ROWS)
            .map(|chunk| {
                // Via a Vec, not `collect()`: arrow's primitive `FromIterator` is
                // over `Option<Native>`, so an iterator of plain `u64` does not
                // satisfy it.
                let values: Vec<u64> = chunk.iter().copied().map(u64::from).collect();
                let column: ArrayRef = Arc::new(UInt64Array::from(values));
                RecordBatch::try_new(Arc::clone(&schema), vec![column]).map(|b| vec![b])
            })
            .collect::<std::result::Result<_, _>>()?;

        // An empty boundary is legal (a polygon smaller than one cell with no
        // centroid inside it), but MemTable needs at least one partition to
        // report a schema from.
        if partitions.is_empty() {
            partitions.push(vec![RecordBatch::new_empty(Arc::clone(&schema))]);
        }

        Ok(Arc::new(MemTable::try_new(schema, partitions)?))
    }
}

pub(crate) fn register(ctx: &SessionContext, cache: &Arc<RegionCache>) {
    ctx.register_udtf("h3_polyfill_table", Arc::new(H3PolyfillTable::new(Arc::clone(cache))));

    tracing::info!("Registered 1 spatial table function");
}
