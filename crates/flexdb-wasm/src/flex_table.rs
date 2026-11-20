//! A flex dataset held in the store (base file + time shards), and the DataFusion
//! table over it.
//!
//! The table is exactly the one FlexDB exposes for the same manifest — one row per
//! entity per epoch, schema from `FlexSchema::to_arrow_schema()` — but each epoch's
//! RecordBatch is built at scan time from shared Arrow arrays:
//!   * static columns: the same base array is shared by every epoch (no broadcast copy)
//!   * temporal columns: zero-copy `slice()` of the shard array
//!   * float columns hold NaN in null rows (validity kept), so views read gaps as NaN
//!   * `_epoch` / `_epoch_start` / `_epoch_end`: built only when projected, only
//!     for epochs that survive FlexDB's own `extract_epoch_range` pruning, and only
//!     as each batch is pulled — a scan never holds them for every epoch at once.
//!
//! Shards are added and evicted while the table stays registered; a scan sees the
//! shards resident when it starts (and keeps their arrays alive until it ends).
//!
//! Streaming manifests (those with a `live` block, e.g. `gfb-streaming`) have no base
//! file: every shard is self-contained, with its own entities, static columns and
//! dictionaries, as FlexDB reads them. Every stored column then lives in the shard,
//! and each shard has its own row count. Their string-dictionary columns are remapped
//! at ingest onto one dictionary per column for the whole dataset
//! ([`SharedDictionary`]), so a scan's batches share it — which is what lets GROUP BY
//! run on the codes (`dict_group`) without remapping per batch.

use std::any::Any;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::io::Read;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, RwLock};

use anyhow::{anyhow, bail, Context, Result};
use arrow::array::{
    make_array, new_null_array, Array, ArrayData, ArrayRef, AsArray, DictionaryArray, PrimitiveArray, RecordBatch,
    RecordBatchOptions, StringArray, TimestampSecondArray, UInt32Array,
};
use arrow::buffer::{Buffer, MutableBuffer, ScalarBuffer};
use arrow::compute::{cast, SortOptions};
use arrow::datatypes::{ArrowPrimitiveType, DataType, SchemaRef};
use async_trait::async_trait;
use datafusion::catalog::Session;
use datafusion::datasource::{TableProvider, TableType};
use datafusion::error::DataFusionError;
use datafusion::execution::TaskContext;
use datafusion::logical_expr::{Expr, TableProviderFilterPushDown};
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_expr::{EquivalenceProperties, LexOrdering, PhysicalSortExpr};
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, Partitioning, PlanProperties, SendableRecordBatchStream,
};
use flex_format::decode_shard_v3::{decode_column_to_arrow, read_shard_index, AsyncShardReader};
use flex_format::schema::{EntityKeyDef, FlexSchema, ManifestColumn};
use flex_format::shard_v3_types::{FlexDataType, ShardV3ColumnInfo, ShardV3Index};
use flexdb::provider::epoch_pruning::extract_epoch_range;
use serde::Deserialize;

/// The subset of a flex manifest the store needs. Accepts both the camelCase
/// manifests written by the JS data-sdk and FlexStream's.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Manifest {
    pub format: String,
    #[serde(default)]
    pub columns: Vec<ManifestColumn>,
    #[serde(default)]
    pub entity_key: Option<serde_json::Value>,
    #[serde(default, alias = "start_timestamp")]
    pub start_timestamp: Option<u64>,
    #[serde(default, alias = "epoch_interval")]
    pub epoch_interval: Option<u64>,
    #[serde(default)]
    pub live: Option<serde_json::Value>,
}

impl Manifest {
    /// Streaming (FlexDB's `is_streaming`): self-contained shards, no base file.
    pub fn is_streaming(&self) -> bool {
        self.live.is_some()
    }
}

enum Source {
    EntityId,
    Static(ArrayRef),
    Temporal,
    Epoch,
    EpochStart,
    EpochEnd,
    Missing,
}

/// A run of consecutive epochs (one manifest shard, or a window of one), keyed in
/// the dataset by its first epoch.
pub struct Shard {
    pub epoch_count: usize,
    /// Rows per epoch: the dataset's entity count, or the file's own for streaming shards.
    pub entity_count: usize,
    /// Column name → `epoch_count × entity_count` rows, epoch-major.
    arrays: HashMap<String, ArrayRef>,
    /// Holders (e.g. a renderer using this shard). Retained shards are never evicted.
    pub retain: u32,
    /// Columns whose codes refer to the dataset's shared dictionary for that column.
    shared: HashSet<String>,
    pub last_used: AtomicU64,
}

impl Shard {
    /// A stored column (tests and diagnostics).
    pub fn arrays_for_test(&self, name: &str) -> Option<&ArrayRef> {
        self.arrays.get(name)
    }

    /// Bytes this shard holds. A shared dictionary's values belong to the dataset
    /// (counted once there), not to each shard that points at them.
    pub fn bytes(&self) -> usize {
        self.arrays
            .iter()
            .map(|(name, a)| {
                let all = a.get_array_memory_size();
                if self.shared.contains(name) {
                    all.saturating_sub(a.as_any_dictionary().values().get_array_memory_size())
                } else {
                    all
                }
            })
            .sum()
    }
}

/// A zero-copy slice of a primitive column, typed for JS typed-array views.
pub enum ColumnSlice<'a> {
    I8(&'a [i8]),
    I16(&'a [i16]),
    I32(&'a [i32]),
    I64(&'a [i64]),
    U8(&'a [u8]),
    U16(&'a [u16]),
    U32(&'a [u32]),
    U64(&'a [u64]),
    F32(&'a [f32]),
    F64(&'a [f64]),
}

pub struct Dataset {
    schema: SchemaRef,
    decoder: ShardDecoder,
    /// Entities per epoch (0 for streaming datasets, whose shards each have their own).
    entity_count: usize,
    streaming: bool,
    /// Streaming only: column → the dictionary its shards' codes are merged onto.
    dictionaries: HashMap<String, SharedDictionary>,
    merge_dictionaries: bool,
    start_ts: u64,
    interval: u64,
    sources: Vec<Source>,
    entity_ids: ArrayRef,
    pub shards: BTreeMap<u64, Shard>,
}

/// SHD3 reader over bytes already in wasm memory.
struct MemReader<'a>(&'a [u8]);

#[async_trait]
impl AsyncShardReader for MemReader<'_> {
    async fn read_range(&self, _path: &str, offset: u64, len: u64) -> Result<Vec<u8>> {
        let (s, e) = (offset as usize, (offset + len) as usize);
        self.0.get(s..e).map(<[u8]>::to_vec).ok_or_else(|| anyhow!("read past end of shard ({s}..{e})"))
    }
}

fn index_of(bytes: &[u8]) -> Result<ShardV3Index> {
    futures::executor::block_on(read_shard_index(&MemReader(bytes), ""))
}

fn fixed_width(dt: FlexDataType) -> Option<usize> {
    use FlexDataType::*;
    Some(match dt {
        Int8 | UInt8 => 1,
        Int16 | UInt16 => 2,
        Float32 | Int32 | UInt32 => 4,
        Float64 | Int64 | UInt64 | TimestampS | TimestampMs | TimestampUs | TimestampNs => 8,
        _ => return None,
    })
}

/// Wrap little-endian bytes as a primitive Arrow array, taking ownership of the
/// allocation (no copy) when it is suitably aligned, which the wasm allocator
/// guarantees for every width up to 8 bytes.
fn primitive_from_bytes(dt: &DataType, bytes: Vec<u8>, rows: usize) -> Result<ArrayRef> {
    let width = dt.primitive_width().ok_or_else(|| anyhow!("{dt} is not a fixed-width type"))?;
    if bytes.len() != rows * width {
        bail!("expected {} bytes for {rows} rows of {dt}, got {}", rows * width, bytes.len());
    }
    let buffer = if bytes.as_ptr() as usize % width == 0 {
        Buffer::from_vec(bytes)
    } else {
        let mut aligned = MutableBuffer::from_len_zeroed(bytes.len());
        aligned.as_slice_mut().copy_from_slice(&bytes);
        aligned.into()
    };
    Ok(make_array(ArrayData::builder(dt.clone()).len(rows).add_buffer(buffer).build()?))
}

/// Decode one column into `target` type. Fixed-width columns are inflated straight
/// into the buffer the Arrow array keeps (no second copy). With an epoch window the
/// gzip stream is skipped up to the window, so peak memory is the window only.
fn decode_column(
    bytes: &[u8],
    col: &ShardV3ColumnInfo,
    target: &DataType,
    entity_count: usize,
    total_rows: usize,
    window: Option<(usize, usize)>,
) -> Result<ArrayRef> {
    let gz = bytes
        .get(col.offset as usize..col.offset as usize + col.compressed_len as usize)
        .ok_or_else(|| anyhow!("column {} extends past end of shard", col.name))?;
    if let Some(v4) = &col.v4 {
        // SHD4: Arrow buffers. One aligned copy of the column's bytes; raw buffers are
        // then used in place, compressed ones decompress straight into Arrow buffers.
        let arr = conform(flex_format::shard_v4::decode_column(v4, &Buffer::from(gz))?, target)?;
        return Ok(match window {
            Some((first, count)) => compact(&arr.slice(first * entity_count, count * entity_count)),
            None => arr,
        });
    }
    if gz.is_empty() {
        return conform(decode_column_to_arrow(col.data_type, &[], 0)?, target);
    }
    let mut dec = flate2::read::GzDecoder::new(gz);
    let direct = fixed_width(col.data_type).filter(|&w| target.primitive_width() == Some(w));
    match (direct, window) {
        (Some(w), win) => {
            let (first, rows) = win.map(|(f, c)| (f * entity_count, c * entity_count)).unwrap_or((0, total_rows));
            std::io::copy(&mut (&mut dec).take((first * w) as u64), &mut std::io::sink())?;
            let mut buf = vec![0u8; rows * w];
            dec.read_exact(&mut buf).with_context(|| format!("column {} shorter than expected", col.name))?;
            primitive_from_bytes(target, buf, rows)
        }
        (None, win) => {
            let mut buf = Vec::with_capacity(col.decompressed_len as usize);
            dec.read_to_end(&mut buf)?;
            let arr = conform(decode_column_to_arrow(col.data_type, &buf, total_rows)?, target)?;
            Ok(match win {
                Some((first, count)) => arr.slice(first * entity_count, count * entity_count),
                None => arr,
            })
        }
    }
}

/// A float column with NaN in its null rows' value slots (validity unchanged), so a
/// zero-copy view reads a missing sample as NaN whatever the writer left there (older
/// encoders wrote 0). Other columns, and floats without nulls, are returned as they are.
pub fn nan_nulls(arr: ArrayRef) -> ArrayRef {
    fn fill<T: ArrowPrimitiveType>(a: &PrimitiveArray<T>, nan: T::Native) -> ArrayRef {
        let nulls = a.nulls().expect("has nulls");
        let values: ScalarBuffer<T::Native> = a.values().iter().zip(nulls.iter()).map(|(&v, ok)| if ok { v } else { nan }).collect();
        Arc::new(PrimitiveArray::<T>::new(values, Some(nulls.clone())))
    }
    if arr.null_count() == 0 {
        return arr;
    }
    match arr.data_type() {
        DataType::Float32 => fill(arr.as_primitive::<arrow::datatypes::Float32Type>(), f32::NAN),
        DataType::Float64 => fill(arr.as_primitive::<arrow::datatypes::Float64Type>(), f64::NAN),
        _ => arr,
    }
}

/// Copy a slice into its own buffers, so the rest of the decoded column can be freed.
fn compact(arr: &ArrayRef) -> ArrayRef {
    let data = arr.to_data();
    let mut out = arrow::array::MutableArrayData::new(vec![&data], false, data.len());
    out.extend(0, 0, data.len());
    make_array(out.freeze())
}

fn is_string_dictionary(dt: &DataType) -> bool {
    matches!(dt, DataType::Dictionary(k, v) if **v == DataType::Utf8 && k.is_dictionary_key_type())
}

/// One string dictionary for a column across a streaming dataset's shards. Shards'
/// codes are remapped onto it at ingest; it only grows, so a shard's codes stay
/// valid as later shards add values (its values array is a prefix of `latest`).
struct SharedDictionary {
    codes: HashMap<Box<str>, u32>,
    values: Vec<Box<str>>,
    /// `values` as an array (rebuilt when it grows).
    array: ArrayRef,
    /// Distinct values the column's key type can index.
    capacity: usize,
    /// Merging stopped (the key type is full): later shards keep their own dictionary.
    full: bool,
}

impl SharedDictionary {
    fn new(dt: &DataType) -> Self {
        let capacity = match dt {
            DataType::Dictionary(k, _) => match k.as_ref() {
                DataType::Int8 => 1 << 7,
                DataType::UInt8 => 1 << 8,
                DataType::Int16 => 1 << 15,
                DataType::UInt16 => 1 << 16,
                DataType::Int32 => 1 << 31,
                _ => u32::MAX as usize,
            },
            _ => 0,
        };
        Self { codes: HashMap::new(), values: Vec::new(), array: Arc::new(StringArray::from(Vec::<&str>::new())), capacity, full: false }
    }

    /// `arr` with its codes remapped onto this dictionary, or None when the merged
    /// dictionary would outgrow the key type (then merging stops for the column).
    fn merge(&mut self, arr: &ArrayRef) -> Result<Option<ArrayRef>> {
        if self.full {
            return Ok(None);
        }
        let dict = arr.as_any_dictionary();
        let Some(strings) = dict.values().as_string_opt::<i32>() else { return Ok(None) };
        let added = strings.iter().flatten().filter(|v| !self.codes.contains_key(*v)).collect::<HashSet<_>>().len();
        if self.values.len() + added > self.capacity {
            self.full = true;
            return Ok(None);
        }
        // Local code → shared code (None: a null dictionary value).
        let map: Vec<Option<u32>> = strings
            .iter()
            .map(|v| {
                v.map(|s| {
                    let next = self.values.len() as u32;
                    let code = *self.codes.entry(s.into()).or_insert(next);
                    if code == next {
                        self.values.push(s.into());
                    }
                    code
                })
            })
            .collect();
        if added > 0 {
            self.array = Arc::new(self.values.iter().map(|v| Some(v.as_ref())).collect::<StringArray>());
        }
        let keys = cast(dict.keys(), &DataType::UInt32)?;
        let keys = keys.as_primitive::<arrow::datatypes::UInt32Type>();
        let codes: UInt32Array = (0..keys.len())
            .map(|i| if keys.is_null(i) { None } else { map.get(keys.value(i) as usize).copied().flatten() })
            .collect();
        let DataType::Dictionary(key_type, _) = arr.data_type() else { unreachable!() };
        let keys = cast(&codes, key_type)?;
        let data = keys.to_data().into_builder().data_type(arr.data_type().clone()).child_data(vec![self.array.to_data()]).build()?;
        Ok(Some(make_array(data)))
    }

    /// A merged shard column over the dictionary as it is now.
    fn latest(&self, arr: &ArrayRef) -> ArrayRef {
        if arr.as_any_dictionary().values().len() == self.array.len() {
            return arr.clone();
        }
        // SAFETY: the shard's codes index its values array, a prefix of `self.array`
        // (the dictionary only grows), so they index `self.array` too.
        make_array(unsafe { arr.to_data().into_builder().child_data(vec![self.array.to_data()]).build_unchecked() })
    }
}

/// The string values of a dictionary array (any key width).
fn dictionary_values(arr: &dyn Array) -> Option<&StringArray> {
    arr.as_any_dictionary_opt()?.values().as_any().downcast_ref::<StringArray>()
}

/// Rows per epoch assumed for a streaming dataset's first shard, before any is resident.
const STREAMING_ENTITY_GUESS: usize = 4096;

fn conform(arr: ArrayRef, target: &DataType) -> Result<ArrayRef> {
    if arr.data_type() == target {
        Ok(arr)
    } else {
        cast(&arr, target).with_context(|| format!("cast {} -> {target}", arr.data_type()))
    }
}

fn normalize_format(f: &str) -> &'static str {
    let f = f.to_ascii_lowercase();
    if f.starts_with("gfb") || f.starts_with("geoflex") {
        "gfb"
    } else if f.starts_with("h3f") || f.starts_with("h3flex") {
        "h3f"
    } else if f.starts_with("dgf") {
        "dgf"
    } else {
        "mfb"
    }
}

fn entity_key_def(v: &Option<serde_json::Value>) -> Option<EntityKeyDef> {
    match v.as_ref()? {
        serde_json::Value::String(name) => Some(EntityKeyDef { name: name.clone(), key_type: "string".into() }),
        serde_json::Value::Object(o) => Some(EntityKeyDef {
            name: o.get("name")?.as_str()?.to_string(),
            key_type: o.get("type").and_then(|t| t.as_str()).unwrap_or("string").to_string(),
        }),
        _ => None,
    }
}

fn primitive_slice<T: ArrowPrimitiveType>(arr: &dyn Array, from: usize, len: usize) -> Option<&[T::Native]> {
    let values = arr.as_any().downcast_ref::<PrimitiveArray<T>>()?.values();
    values.get(from..from + len)
}

fn column_slice(arr: &dyn Array, from: usize, len: usize) -> Option<ColumnSlice<'_>> {
    use arrow::datatypes::*;
    Some(match arr.data_type() {
        DataType::Int8 => ColumnSlice::I8(primitive_slice::<Int8Type>(arr, from, len)?),
        DataType::Int16 => ColumnSlice::I16(primitive_slice::<Int16Type>(arr, from, len)?),
        DataType::Int32 => ColumnSlice::I32(primitive_slice::<Int32Type>(arr, from, len)?),
        DataType::Int64 => ColumnSlice::I64(primitive_slice::<Int64Type>(arr, from, len)?),
        DataType::UInt8 => ColumnSlice::U8(primitive_slice::<UInt8Type>(arr, from, len)?),
        DataType::UInt16 => ColumnSlice::U16(primitive_slice::<UInt16Type>(arr, from, len)?),
        DataType::UInt32 => ColumnSlice::U32(primitive_slice::<UInt32Type>(arr, from, len)?),
        DataType::UInt64 => ColumnSlice::U64(primitive_slice::<UInt64Type>(arr, from, len)?),
        DataType::Float32 => ColumnSlice::F32(primitive_slice::<Float32Type>(arr, from, len)?),
        DataType::Float64 => ColumnSlice::F64(primitive_slice::<Float64Type>(arr, from, len)?),
        DataType::Timestamp(TimeUnit::Second, _) => ColumnSlice::I64(primitive_slice::<TimestampSecondType>(arr, from, len)?),
        DataType::Timestamp(TimeUnit::Millisecond, _) => ColumnSlice::I64(primitive_slice::<TimestampMillisecondType>(arr, from, len)?),
        DataType::Timestamp(TimeUnit::Microsecond, _) => ColumnSlice::I64(primitive_slice::<TimestampMicrosecondType>(arr, from, len)?),
        DataType::Timestamp(TimeUnit::Nanosecond, _) => ColumnSlice::I64(primitive_slice::<TimestampNanosecondType>(arr, from, len)?),
        DataType::Dictionary(k, _) if **k == DataType::UInt32 => {
            let keys = arr.as_any().downcast_ref::<DictionaryArray<UInt32Type>>()?.keys().values();
            ColumnSlice::U32(keys.get(from..from + len)?)
        }
        DataType::Dictionary(k, _) if **k == DataType::UInt16 => {
            let keys = arr.as_any().downcast_ref::<DictionaryArray<UInt16Type>>()?.keys().values();
            ColumnSlice::U16(keys.get(from..from + len)?)
        }
        _ => return None,
    })
}

/// `startTimestamp` and epoch interval exactly as FlexDB reads them, so `_epoch_start`,
/// `_epoch_end` and time-filter pruning match the server: `_epoch_start = start +
/// _epoch × interval`, with the interval from the top level or, for streaming
/// manifests, the `live` block (FlexDB's `effective_epoch_interval`; 0 if absent).
fn epoch_timing(manifest_json: &str, m: &Manifest) -> (u64, u64) {
    match serde_json::from_str::<flexdb::catalog::manifest::FlexManifest>(manifest_json) {
        Ok(f) => (f.start_timestamp.unwrap_or(0), f.effective_epoch_interval()),
        Err(_) => (m.start_timestamp.unwrap_or(0), m.epoch_interval.unwrap_or(0)),
    }
}

/// Arrow schema of a manifest's table, and which of its columns are stored per shard
/// (for streaming manifests, every stored column).
fn manifest_layout(m: &Manifest) -> (SchemaRef, Vec<bool>) {
    let format = normalize_format(&m.format);
    let (geom_type, has_alt) = if format == "gfb" { (Some(1), Some(true)) } else { (None, None) };
    let schema = FlexSchema::from_manifest(format, &m.columns, entity_key_def(&m.entity_key), geom_type, has_alt)
        .to_arrow_schema();
    let temporal: Vec<&str> = m.columns.iter().filter(|c| c.temporal).map(|c| c.name.as_str()).collect();
    let geometry = ["longitude", "latitude", "altitude"];
    let is_temporal = schema
        .fields()
        .iter()
        .map(|f| {
            let name = f.name().as_str();
            let stored = !name.starts_with("_epoch") && name != "_entity_id";
            stored && (m.is_streaming() || temporal.contains(&name) || (format == "gfb" && geometry.contains(&name)))
        })
        .collect();
    (schema, is_temporal)
}

/// Decodes a dataset's shard files into Arrow arrays. Built from the manifest alone,
/// immutable, and its output is `Send`: decode workers run it in parallel on shared
/// memory while the engine thread owns the `Dataset` (see `Dataset::adopt_shard`).
pub struct ShardDecoder {
    /// Temporal columns (stored per shard) and their Arrow types, in schema order.
    columns: Vec<(String, DataType)>,
}

/// One shard's temporal columns, decoded and ready for `Dataset::adopt_shard`.
pub struct DecodedShard {
    entity_count: usize,
    /// The decoded window: first epoch within the shard, and epoch count.
    from: usize,
    count: usize,
    arrays: Vec<(String, ArrayRef)>,
}

impl DecodedShard {
    pub fn bytes(&self) -> usize {
        self.arrays.iter().map(|(_, a)| a.get_array_memory_size()).sum()
    }
}

impl ShardDecoder {
    pub fn from_manifest(manifest_json: &str) -> Result<Self> {
        let m: Manifest = serde_json::from_str(manifest_json).context("parse manifest")?;
        Ok(Self::new(&m))
    }

    fn new(m: &Manifest) -> Self {
        let (schema, is_temporal) = manifest_layout(m);
        let columns = schema
            .fields()
            .iter()
            .zip(is_temporal)
            .filter(|(_, t)| *t)
            .map(|(f, _)| (f.name().clone(), f.data_type().clone()))
            .collect();
        Self { columns }
    }

    /// Decode a shard file (SHD3, optionally whole-file gzipped); `window` keeps only
    /// `(first, count)` of its epochs.
    pub fn decode(&self, bytes: &[u8], window: Option<(usize, usize)>) -> Result<DecodedShard> {
        let bytes = flex_format::common::maybe_gunzip(bytes)?;
        let idx = index_of(&bytes)?;
        let n = idx.entity_count as usize;
        let shard_epochs = idx.epoch_count.max(1) as usize;
        let (from, count) = window
            .map(|(f, c)| (f.min(shard_epochs), c.min(shard_epochs - f.min(shard_epochs))))
            .unwrap_or((0, shard_epochs));
        let win = (count < shard_epochs).then_some((from, count));
        let mut arrays = Vec::new();
        for (name, dt) in &self.columns {
            if let Some(col) = idx.columns.iter().find(|c| &c.name == name) {
                arrays.push((name.clone(), nan_nulls(decode_column(&bytes, col, dt, n, n * shard_epochs, win)?)));
            }
        }
        Ok(DecodedShard { entity_count: n, from, count, arrays })
    }

    /// Decoded size of `epochs` epochs of every temporal column (variable-width
    /// columns estimated at 16 bytes per value).
    fn estimate_bytes(&self, entity_count: usize, epochs: usize) -> usize {
        self.columns.iter().map(|(_, dt)| dt.primitive_width().unwrap_or(16) * entity_count * epochs).sum()
    }
}

impl Dataset {
    /// Build a dataset from a manifest and its base file (SHD3, optionally whole-file gzipped).
    /// Streaming manifests have no base file: pass empty `base`.
    pub fn new(manifest_json: &str, base: &[u8]) -> Result<Self> {
        let m: Manifest = serde_json::from_str(manifest_json).context("parse manifest")?;
        let (schema, is_temporal) = manifest_layout(&m);
        let (start_ts, interval) = epoch_timing(manifest_json, &m);
        let streaming = m.is_streaming();
        if streaming && !base.is_empty() {
            bail!("streaming manifests have no base file (every shard is self-contained): pass empty base bytes");
        }

        let base = flex_format::common::maybe_gunzip(base)?;
        let idx = if streaming { None } else { Some(index_of(&base)?) };
        let n = idx.as_ref().map_or(0, |i| i.entity_count as usize);
        let mut sources = Vec::with_capacity(schema.fields().len());
        for (f, temporal) in schema.fields().iter().zip(is_temporal) {
            let name = f.name().as_str();
            sources.push(match name {
                "_entity_id" => Source::EntityId,
                "_epoch" => Source::Epoch,
                "_epoch_start" => Source::EpochStart,
                "_epoch_end" => Source::EpochEnd,
                _ if temporal => Source::Temporal,
                _ => match idx.as_ref().and_then(|i| i.columns.iter().find(|c| c.name == name && c.decompressed_len > 0)) {
                    Some(col) => Source::Static(nan_nulls(decode_column(&base, col, f.data_type(), n, n, None)?)),
                    None => Source::Missing,
                },
            });
        }

        Ok(Self {
            schema,
            decoder: ShardDecoder::new(&m),
            entity_count: n,
            streaming,
            dictionaries: HashMap::new(),
            merge_dictionaries: true,
            start_ts,
            interval,
            sources,
            entity_ids: Arc::new(UInt32Array::from_iter_values(0..n as u32)),
            shards: BTreeMap::new(),
        })
    }

    pub fn entity_count(&self) -> usize {
        self.entity_count
    }

    pub fn is_streaming(&self) -> bool {
        self.streaming
    }

    /// Whether streaming shards' string dictionaries are merged onto one per column at
    /// ingest (default: yes). Off keeps each shard's own dictionary (for comparison).
    pub fn set_merge_dictionaries(&mut self, merge: bool) {
        self.merge_dictionaries = merge;
    }

    /// Rows held by the shard at `key` (0 if none).
    pub fn shard_rows(&self, key: u64) -> usize {
        self.shards.get(&key).map_or(0, |s| s.epoch_count * s.entity_count)
    }

    /// Rows held by every resident shard.
    pub fn rows(&self) -> usize {
        self.shards.values().map(|s| s.epoch_count * s.entity_count).sum()
    }

    fn temporal_field(&self, name: &str) -> Result<&DataType> {
        self.schema
            .fields()
            .iter()
            .zip(&self.sources)
            .find(|(f, s)| f.name() == name && matches!(s, Source::Temporal))
            .map(|(f, _)| f.data_type())
            .ok_or_else(|| anyhow!("{name} is not a temporal column of this dataset"))
    }

    fn shard_entry(&mut self, first_epoch: u64, epoch_count: usize, entity_count: usize) -> Result<&mut Shard> {
        // Shards must not overlap, or a scan would return some epochs twice.
        let end = first_epoch + epoch_count as u64;
        let before = self.shards.range(..first_epoch).next_back().filter(|(&k, s)| k + s.epoch_count as u64 > first_epoch);
        let inside = self.shards.range(first_epoch + 1..end).next();
        if let Some((&k, _)) = before.or(inside) {
            bail!("epochs {first_epoch}..{end} overlap the resident shard at epoch {k}");
        }
        let shard = self.shards.entry(first_epoch).or_insert_with(|| Shard {
            epoch_count,
            entity_count,
            arrays: HashMap::new(),
            retain: 0,
            shared: HashSet::new(),
            last_used: AtomicU64::new(0),
        });
        if shard.epoch_count != epoch_count {
            bail!("shard at epoch {first_epoch} holds {} epochs, not {epoch_count}", shard.epoch_count);
        }
        if shard.entity_count != entity_count {
            bail!("shard at epoch {first_epoch} has {} entities, not {entity_count}", shard.entity_count);
        }
        Ok(shard)
    }

    /// Add a whole SHD3 shard (gzipped columns, inflated here). `first_epoch` is the
    /// shard's first global epoch; `window` keeps only local epochs `[from, from+count)`.
    /// Returns the key (first kept epoch) of the stored shard.
    pub fn add_shard(&mut self, bytes: &[u8], first_epoch: u64, window: Option<(usize, usize)>) -> Result<u64> {
        let decoded = self.decoder.decode(bytes, window)?;
        self.adopt_shard(first_epoch, decoded)
    }

    /// Take ownership of a shard decoded elsewhere (e.g. by a decode worker) whose
    /// file starts at global epoch `first_epoch`. Returns its key.
    ///
    /// Columns already resident are kept, not replaced: another consumer may hold
    /// views of them (two loaders racing on one window both decode it; the first wins).
    pub fn adopt_shard(&mut self, first_epoch: u64, d: DecodedShard) -> Result<u64> {
        if !self.streaming && d.entity_count != self.entity_count {
            bail!("shard has {} entities, base has {}", d.entity_count, self.entity_count);
        }
        let key = first_epoch + d.from as u64;
        let mut arrays = d.arrays;
        let mut shared = Vec::new();
        let mut grown = Vec::new();
        if self.streaming && self.merge_dictionaries {
            for (name, arr) in arrays.iter_mut() {
                if !is_string_dictionary(arr.data_type()) {
                    continue;
                }
                let dict = self.dictionaries.entry(name.clone()).or_insert_with(|| SharedDictionary::new(arr.data_type()));
                let before = dict.array.len();
                if let Some(merged) = dict.merge(arr)? {
                    *arr = merged;
                    shared.push(name.clone());
                    if dict.array.len() > before {
                        grown.push(name.clone());
                    }
                }
            }
        }
        // A grown dictionary is a new array: repoint every shard at it, so only one
        // copy of each column's dictionary is ever held.
        for name in &grown {
            let dict = &self.dictionaries[name];
            for s in self.shards.values_mut() {
                if s.shared.contains(name) {
                    if let Some(a) = s.arrays.get_mut(name) {
                        *a = dict.latest(a);
                    }
                }
            }
        }
        let shard = self.shard_entry(key, d.count, d.entity_count)?;
        for (name, arr) in arrays {
            if !shard.arrays.contains_key(&name) {
                if shared.contains(&name) {
                    shard.shared.insert(name.clone());
                }
                shard.arrays.insert(name, arr);
            }
        }
        Ok(key)
    }

    /// Decoded size of a shard of `epochs` epochs, for reserving room before decoding it.
    /// Streaming shards vary in size: estimated from the resident ones' bytes per epoch.
    pub fn estimate_shard_bytes(&self, epochs: usize) -> usize {
        if !self.streaming {
            return self.decoder.estimate_bytes(self.entity_count, epochs);
        }
        let (bytes, held) = self.shards.values().fold((0, 0), |(b, e), s| (b + s.bytes(), e + s.epoch_count));
        match held {
            0 => self.decoder.estimate_bytes(STREAMING_ENTITY_GUESS, epochs),
            _ => bytes / held * epochs,
        }
    }

    /// Add one temporal column for a run of epochs from raw little-endian bytes —
    /// e.g. a column JS already fetched (HTTP range) and decompressed. The bytes
    /// become the Arrow buffer without another copy. Returns bytes stored (0 if the
    /// column was already resident: it is kept, as views of it may be held).
    pub fn add_column(&mut self, first_epoch: u64, epoch_count: usize, name: &str, bytes: Vec<u8>) -> Result<usize> {
        let dt = self.temporal_field(name)?.clone();
        let entities = match self.streaming {
            false => self.entity_count,
            // A streaming shard's entity count comes from its first column.
            true => match self.shards.get(&first_epoch) {
                Some(s) => s.entity_count,
                None => bytes.len() / dt.primitive_width().unwrap_or(1).max(1) / epoch_count.max(1),
            },
        };
        let arr = primitive_from_bytes(&dt, bytes, epoch_count * entities).with_context(|| format!("column {name}"))?;
        let size = arr.get_array_memory_size();
        let arrays = &mut self.shard_entry(first_epoch, epoch_count, entities)?.arrays;
        if arrays.contains_key(name) {
            return Ok(0);
        }
        arrays.insert(name.to_string(), arr);
        Ok(size)
    }

    /// Whether the shard starting at `first_epoch` is resident (with `column`, if given).
    pub fn is_resident(&self, first_epoch: u64, column: Option<&str>) -> bool {
        self.shards.get(&first_epoch).is_some_and(|s| column.is_none_or(|c| s.arrays.contains_key(c)))
    }

    /// Bytes held by decoded column data (base + shards).
    pub fn data_bytes(&self) -> usize {
        let statics: usize = self
            .sources
            .iter()
            .map(|s| match s {
                Source::Static(a) => a.get_array_memory_size(),
                _ => 0,
            })
            .sum();
        let dictionaries: usize = self.dictionaries.values().map(|d| d.array.get_array_memory_size()).sum();
        statics + dictionaries + self.shards.values().map(Shard::bytes).sum::<usize>() + self.entity_ids.get_array_memory_size()
    }

    pub fn epoch_count(&self) -> usize {
        self.shards.values().map(|s| s.epoch_count).sum()
    }

    /// Zero-copy slice of a column. Static columns ignore the epoch range; temporal
    /// columns need `[from_epoch, from_epoch + count)` inside one resident shard.
    pub fn slice(&self, column: &str, from_epoch: Option<u64>, count: usize, clock: u64) -> Result<ColumnSlice<'_>> {
        let (arr, from, len) = self.stored(column, from_epoch, count, clock)?;
        column_slice(arr, from, len).ok_or_else(|| anyhow!("{column} ({}) cannot be viewed as a typed array", arr.data_type()))
    }

    /// The array holding `column` and the row range of `[from_epoch, from_epoch + count)`
    /// (static columns: every entity, `from_epoch` ignored).
    fn stored(&self, column: &str, from_epoch: Option<u64>, count: usize, clock: u64) -> Result<(&dyn Array, usize, usize)> {
        let i = self.schema.index_of(column).map_err(|_| anyhow!("no column {column}"))?;
        let n = self.entity_count;
        Ok(match (&self.sources[i], from_epoch) {
            (Source::Static(a), _) => (a.as_ref(), 0, n),
            (Source::EntityId, _) if !self.streaming => (self.entity_ids.as_ref(), 0, n),
            (Source::Temporal, Some(epoch)) => {
                let (&key, shard) = self
                    .shards
                    .range(..=epoch)
                    .next_back()
                    .filter(|(&k, s)| epoch + count as u64 <= k + s.epoch_count as u64)
                    .ok_or_else(|| anyhow!("epochs {epoch}..{} of {column} are not resident in one shard", epoch + count as u64))?;
                let a = shard.arrays.get(column).ok_or_else(|| anyhow!("{column} not loaded for shard at epoch {key}"))?;
                shard.last_used.store(clock, Ordering::Relaxed);
                let n = shard.entity_count;
                (a.as_ref(), (epoch - key) as usize * n, count * n)
            }
            (Source::Temporal, None) => bail!("{column} is stored per shard: pass an epoch"),
            _ => bail!("{column} has no stored data (virtual column)"),
        })
    }

    /// Dictionary values of a dictionary-encoded column. Static columns: omit `epoch`;
    /// columns stored per shard (all of a streaming dataset's) have a dictionary per shard.
    pub fn dictionary(&self, column: &str, epoch: Option<u64>) -> Result<Vec<String>> {
        let (arr, _, _) = self.stored(column, epoch, 1, 0)?;
        Ok(dictionary_values(arr).ok_or_else(|| anyhow!("{column} is not a string dictionary column"))?.iter().map(|v| v.unwrap_or_default().to_string()).collect())
    }

    /// A dictionary column's codes for `[epoch, epoch + count)` (a copy, widened to
    /// u32, nulls as `u32::MAX`) and its dictionary values.
    pub fn dictionary_codes(&self, column: &str, epoch: Option<u64>, count: usize, clock: u64) -> Result<(Vec<u32>, Vec<String>)> {
        let (arr, from, len) = self.stored(column, epoch, count, clock)?;
        let arr = arr.slice(from, len);
        let values = dictionary_values(arr.as_ref()).ok_or_else(|| anyhow!("{column} is not a string dictionary column"))?;
        // Keys widened to u32 (not `normalized_keys`, which panics on the empty
        // dictionary of an all-null column).
        let keys = cast(arr.as_any_dictionary().keys(), &DataType::UInt32)?;
        let keys = keys.as_primitive::<arrow::datatypes::UInt32Type>();
        let codes = (0..arr.len()).map(|i| if arr.is_null(i) { u32::MAX } else { keys.value(i) }).collect();
        Ok((codes, values.iter().map(|v| v.unwrap_or_default().to_string()).collect()))
    }

    fn column(&self, i: usize, key: u64, shard: &Shard, local: usize) -> Result<ScanCol, DataFusionError> {
        let n = shard.entity_count;
        let field = self.schema.field(i);
        let epoch = key + local as u64;
        let ts = (self.start_ts + epoch * self.interval) as i64;
        Ok(match &self.sources[i] {
            // Streaming shards number their own entities 0..n, as FlexDB does.
            Source::EntityId if self.streaming => ScanCol::EntityIds,
            Source::EntityId => ScanCol::Ready(self.entity_ids.clone()),
            Source::Static(a) => ScanCol::Ready(a.clone()),
            Source::Temporal => match shard.arrays.get(field.name()) {
                Some(a) if shard.shared.contains(field.name()) => {
                    // Point the codes at the dictionary as it is now, so every batch
                    // of the scan shares one dictionary array.
                    let a = self.dictionaries[field.name()].latest(a);
                    ScanCol::Ready(a.slice(local * n, n))
                }
                Some(a) => ScanCol::Ready(a.slice(local * n, n)),
                None => {
                    return Err(DataFusionError::Execution(format!(
                        "column {} is not loaded for epochs {key}..{} (load it into the store first)",
                        field.name(),
                        key + shard.epoch_count as u64 - 1
                    )))
                }
            },
            Source::Epoch => ScanCol::Epoch(epoch as u32),
            Source::EpochStart => ScanCol::Timestamp(ts),
            Source::EpochEnd => ScanCol::Timestamp(ts + self.interval as i64),
            Source::Missing => ScanCol::Null(field.data_type().clone()),
        })
    }
}

/// One projected column of one epoch's batch: shared/zero-copy data, or an epoch
/// constant that is only materialised when the batch is produced.
#[derive(Clone)]
enum ScanCol {
    Ready(ArrayRef),
    /// `0..rows` (a streaming shard's own entity numbering).
    EntityIds,
    Epoch(u32),
    Timestamp(i64),
    Null(DataType),
}

impl ScanCol {
    fn build(&self, rows: usize) -> ArrayRef {
        match self {
            ScanCol::Ready(a) => a.clone(),
            ScanCol::EntityIds => Arc::new(UInt32Array::from_iter_values(0..rows as u32)),
            ScanCol::Epoch(e) => Arc::new(UInt32Array::from_value(*e, rows)),
            ScanCol::Timestamp(ts) => Arc::new(TimestampSecondArray::from_value(*ts, rows).with_timezone("UTC")),
            ScanCol::Null(t) => new_null_array(t, rows),
        }
    }
}

/// Streams one batch per epoch, in ascending epoch order, from a plan captured at
/// scan time. Peak memory is one batch's epoch columns, not the whole range's.
#[derive(Debug)]
struct FlexScanExec {
    schema: SchemaRef,
    /// Per epoch: its row count and projected columns.
    epochs: Arc<Vec<(usize, Vec<ScanCol>)>>,
    props: PlanProperties,
}

impl std::fmt::Debug for ScanCol {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            ScanCol::Ready(_) => "Ready",
            ScanCol::EntityIds => "EntityIds",
            ScanCol::Epoch(_) => "Epoch",
            ScanCol::Timestamp(_) => "Timestamp",
            ScanCol::Null(_) => "Null",
        })
    }
}

impl DisplayAs for FlexScanExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        let rows: usize = self.epochs.iter().map(|(r, _)| r).sum();
        write!(f, "FlexScanExec: epochs={}, rows={rows}", self.epochs.len())
    }
}

impl ExecutionPlan for FlexScanExec {
    fn name(&self) -> &str {
        "FlexScanExec"
    }

    fn as_any(&self) -> &dyn Any {
        self
    }

    fn properties(&self) -> &PlanProperties {
        &self.props
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![]
    }

    fn with_new_children(self: Arc<Self>, _children: Vec<Arc<dyn ExecutionPlan>>) -> datafusion::error::Result<Arc<dyn ExecutionPlan>> {
        Ok(self)
    }

    fn execute(&self, _partition: usize, _context: Arc<TaskContext>) -> datafusion::error::Result<SendableRecordBatchStream> {
        let (schema, epochs) = (self.schema.clone(), self.epochs.clone());
        let batches = (0..epochs.len()).map(move |i| {
            let (rows, cols) = &epochs[i];
            let opts = RecordBatchOptions::new().with_row_count(Some(*rows));
            let cols = cols.iter().map(|c| c.build(*rows)).collect();
            Ok(RecordBatch::try_new_with_options(schema.clone(), cols, &opts)?)
        });
        Ok(Box::pin(RecordBatchStreamAdapter::new(self.schema.clone(), futures::stream::iter(batches))))
    }
}

/// DataFusion table over a store dataset. Stays registered while shards come and go.
pub struct FlexTable {
    schema: SchemaRef,
    dataset: Arc<RwLock<Dataset>>,
    clock: Arc<AtomicU64>,
}

impl FlexTable {
    pub fn new(dataset: Arc<RwLock<Dataset>>, clock: Arc<AtomicU64>) -> Self {
        let schema = dataset.read().unwrap().schema.clone();
        Self { schema, dataset, clock }
    }
}

impl std::fmt::Debug for FlexTable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FlexTable").finish_non_exhaustive()
    }
}

#[async_trait]
impl TableProvider for FlexTable {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    // Inexact: DataFusion still applies every filter; we only use them to skip epochs.
    fn supports_filters_pushdown(&self, filters: &[&Expr]) -> datafusion::error::Result<Vec<TableProviderFilterPushDown>> {
        Ok(vec![TableProviderFilterPushDown::Inexact; filters.len()])
    }

    async fn scan(
        &self,
        _state: &dyn Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        _limit: Option<usize>,
    ) -> datafusion::error::Result<Arc<dyn ExecutionPlan>> {
        let ds = self.dataset.read().map_err(|_| DataFusionError::Internal("dataset lock poisoned".into()))?;
        let range = extract_epoch_range(filters, ds.start_ts, ds.interval);
        let proj: Vec<usize> = projection.cloned().unwrap_or_else(|| (0..self.schema.fields().len()).collect());
        let schema = Arc::new(self.schema.project(&proj)?);
        let clock = self.clock.fetch_add(1, Ordering::Relaxed) + 1;
        let mut epochs = Vec::new();
        for (&key, shard) in &ds.shards {
            let mut used = false;
            for local in 0..shard.epoch_count {
                let epoch = key + local as u64;
                if range.as_ref().is_some_and(|r| epoch < r.min_epoch || epoch > r.max_epoch) {
                    continue;
                }
                let cols = proj.iter().map(|&i| ds.column(i, key, shard, local)).collect::<Result<Vec<_>, _>>()?;
                epochs.push((shard.entity_count, cols));
                used = true;
            }
            if used {
                shard.last_used.store(clock, Ordering::Relaxed);
            }
        }
        // One partition, epochs emitted in ascending order (BTreeMap), one epoch per
        // batch: every projected epoch column is sorted. Declaring it lets the planner
        // drop sorts and run GROUP BY time as a sorted (hash-free) aggregation.
        let orderings: Vec<LexOrdering> = schema
            .fields()
            .iter()
            .enumerate()
            .filter(|(_, f)| matches!(f.name().as_str(), "_epoch" | "_epoch_start" | "_epoch_end"))
            .map(|(i, f)| {
                LexOrdering::new(vec![PhysicalSortExpr {
                    expr: Arc::new(Column::new(f.name(), i)),
                    options: SortOptions { descending: false, nulls_first: false },
                }])
            })
            .collect();
        let props = PlanProperties::new(
            EquivalenceProperties::new_with_orderings(schema.clone(), &orderings),
            Partitioning::UnknownPartitioning(1),
            EmissionType::Incremental,
            Boundedness::Bounded,
        );
        Ok(Arc::new(FlexScanExec { schema, epochs: Arc::new(epochs), props }))
    }
}
