//! Arrow datasets: query results (e.g. a FlexDB `/query` Arrow IPC response) held
//! in the FlexStore under the same budget, eviction and stats as flex datasets.
//!
//! The IPC bytes become the arrays' buffer: a stream is decoded in place, so the
//! only copy is the one that brought the bytes into wasm. Live updates append a
//! chunk and trim rows that left the window, without re-registering the table:
//! `ArrowTable` reads the set at scan time.

use std::any::Any;
use std::io::Cursor;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, RwLock};

use anyhow::{anyhow, bail, Result};
use arrow::array::{Array, BooleanArray, Float64Array, RecordBatch};
use arrow::buffer::Buffer;
use arrow::compute::kernels::cmp::{gt_eq, lt};
use arrow::compute::{and, cast, filter_record_batch};
use arrow::datatypes::{DataType, SchemaRef};
use arrow::ipc::reader::{FileReader, StreamDecoder, StreamReader};
use async_trait::async_trait;
use datafusion::catalog::Session;
use datafusion::datasource::{MemTable, TableProvider, TableType};
use datafusion::error::DataFusionError;
use datafusion::logical_expr::Expr;
use datafusion::physical_plan::ExecutionPlan;

/// Batches decoded from one IPC payload. They share its buffer, so its bytes stay
/// allocated until every batch is gone.
pub struct ArrowChunk {
    pub batches: Vec<RecordBatch>,
    pub bytes: usize,
}

pub struct ArrowSet {
    pub schema: SchemaRef,
    pub chunks: Vec<ArrowChunk>,
    /// Holds; an unretained set is evictable when the store is over budget.
    pub retain: u32,
    pub last_used: AtomicU64,
    /// Set when evicted, closed or replaced: scans error instead of reading nothing.
    pub dropped: bool,
}

impl ArrowSet {
    /// A set holding one IPC payload (stream or file format).
    pub fn from_ipc(bytes: Vec<u8>) -> Result<Self> {
        let (schema, chunk) = decode_ipc(bytes)?;
        Ok(Self { schema, chunks: vec![chunk], retain: 0, last_used: AtomicU64::new(0), dropped: false })
    }

    pub fn rows(&self) -> usize {
        self.chunks.iter().flat_map(|c| &c.batches).map(RecordBatch::num_rows).sum()
    }

    pub fn bytes(&self) -> usize {
        self.chunks.iter().map(|c| c.bytes).sum()
    }

    /// Append an IPC payload with the same columns. Returns rows added.
    pub fn append_ipc(&mut self, bytes: Vec<u8>) -> Result<usize> {
        let (schema, chunk) = decode_ipc(bytes)?;
        self.check_columns(&schema)?;
        Ok(self.push(chunk))
    }

    /// Error unless `schema` has the same column names and types as the set.
    pub fn check_columns(&self, schema: &SchemaRef) -> Result<()> {
        let same = schema.fields().len() == self.schema.fields().len()
            && schema.fields().iter().zip(self.schema.fields()).all(|(a, b)| a.name() == b.name() && a.data_type() == b.data_type());
        if !same {
            bail!("appended rows have different columns ({schema:?}) from the dataset's ({:?})", self.schema);
        }
        Ok(())
    }

    /// Add a decoded chunk whose columns were checked with `check_columns`. Returns its rows.
    pub fn push(&mut self, chunk: ArrowChunk) -> usize {
        let rows = chunk.batches.iter().map(RecordBatch::num_rows).sum();
        self.chunks.push(chunk);
        rows
    }

    /// Keep only rows with `from <= column < to` (compared as Float64). Batches fully
    /// inside stay as they are; batches straddling a bound are copied, keeping their
    /// rows. Returns rows removed.
    pub fn trim(&mut self, column: &str, from: f64, to: f64) -> Result<usize> {
        let index = self.schema.index_of(column).map_err(|_| anyhow!("no column {column}"))?;
        let mut removed = 0;
        let mut copied = Vec::new();
        for chunk in &mut self.chunks {
            let mut kept = Vec::with_capacity(chunk.batches.len());
            for batch in chunk.batches.drain(..) {
                let mask = in_range(batch.column(index), from, to)?;
                let keep = mask.true_count();
                removed += batch.num_rows() - keep;
                if keep == batch.num_rows() {
                    kept.push(batch);
                } else if keep > 0 {
                    copied.push(filter_record_batch(&batch, &mask)?);
                }
            }
            chunk.batches = kept;
        }
        self.chunks.retain(|c| !c.batches.is_empty());
        if !copied.is_empty() {
            let bytes = copied.iter().map(RecordBatch::get_array_memory_size).sum();
            self.chunks.push(ArrowChunk { batches: copied, bytes });
        }
        Ok(removed)
    }

    pub fn batches(&self) -> Vec<RecordBatch> {
        self.chunks.iter().flat_map(|c| c.batches.iter().cloned()).collect()
    }

    /// Free the data; later scans error with "dropped".
    pub fn drop_data(&mut self) {
        self.chunks.clear();
        self.dropped = true;
    }
}

fn in_range(values: &dyn Array, from: f64, to: f64) -> Result<BooleanArray> {
    let values = cast(values, &DataType::Float64)?;
    let lo = Float64Array::new_scalar(from);
    let hi = Float64Array::new_scalar(to);
    let mask = and(&gt_eq(&values, &lo)?, &lt(&values, &hi)?)?;
    // Nulls fall outside every range.
    Ok(match mask.nulls() {
        Some(nulls) => BooleanArray::new(mask.values() & nulls.inner(), None),
        None => mask,
    })
}

/// Decode an IPC payload. A stream is decoded over the bytes themselves (no copy);
/// the rare file-format payload is read with a copy.
pub fn decode_ipc(bytes: Vec<u8>) -> Result<(SchemaRef, ArrowChunk)> {
    if bytes.starts_with(b"ARROW1") {
        let reader = FileReader::try_new(Cursor::new(&bytes), None)?;
        let schema = reader.schema();
        let batches: Vec<RecordBatch> = reader.collect::<Result<_, _>>()?;
        let size = batches.iter().map(RecordBatch::get_array_memory_size).sum();
        return Ok((schema, ArrowChunk { batches, bytes: size }));
    }
    // The schema message alone (an empty result has no batch to take it from).
    let schema = StreamReader::try_new(Cursor::new(&bytes), None)?.schema();
    let size = bytes.len();
    let mut buffer = Buffer::from_vec(bytes);
    let mut decoder = StreamDecoder::new();
    let mut batches = Vec::new();
    // decode() returns a batch, or None once the buffer is used up.
    while let Some(batch) = decoder.decode(&mut buffer)? {
        batches.push(batch);
    }
    decoder.finish()?;
    Ok((schema, ArrowChunk { batches, bytes: size }))
}

/// DataFusion table over an Arrow dataset. Reads the set at scan time, so appends
/// and trims show up without re-registering.
pub struct ArrowTable {
    name: String,
    schema: SchemaRef,
    set: Arc<RwLock<ArrowSet>>,
    clock: Arc<AtomicU64>,
}

impl ArrowTable {
    pub fn new(name: &str, set: Arc<RwLock<ArrowSet>>, clock: Arc<AtomicU64>) -> Self {
        let schema = set.read().unwrap().schema.clone();
        Self { name: name.to_string(), schema, set, clock }
    }
}

impl std::fmt::Debug for ArrowTable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ArrowTable").field("name", &self.name).finish_non_exhaustive()
    }
}

#[async_trait]
impl TableProvider for ArrowTable {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> datafusion::error::Result<Arc<dyn ExecutionPlan>> {
        let batches = {
            let set = self.set.read().map_err(|_| DataFusionError::Internal("dataset lock poisoned".into()))?;
            if set.dropped {
                return Err(DataFusionError::Plan(format!("dataset {} was dropped from the store (evicted or closed); load it again", self.name)));
            }
            set.last_used.store(self.clock.fetch_add(1, Ordering::Relaxed) + 1, Ordering::Relaxed);
            set.batches()
        };
        // MemTable over the current batches (Arc clones, no data copy) does the projection.
        MemTable::try_new(self.schema.clone(), vec![batches])?.scan(state, projection, filters, limit).await
    }
}
