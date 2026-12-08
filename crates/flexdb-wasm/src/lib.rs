//! flexdb-wasm — FlexDB's SQL engine running in the browser.
//!
//! DataFusion 46 + `flex-format` compiled to wasm32, with FlexDB's own table
//! shape, epoch pruning and UDFs, so the same SQL runs here or on FlexDB.

pub mod arrow_table;
pub mod dict_group;
pub mod encode;
pub mod flex_table;
#[cfg(target_arch = "wasm64")]
mod random;
pub mod placement;
pub mod run_aggregate;
pub mod store;

use std::cell::Cell;
use std::collections::{BTreeMap, BTreeSet};
use std::io::Cursor;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use arrow::array::RecordBatch;
use arrow::ipc::reader::{FileReader, StreamReader};
use arrow::ipc::writer::StreamWriter;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::datasource::MemTable;
use datafusion::logical_expr::LogicalPlan;
use datafusion::execution::disk_manager::DiskManagerConfig;
use datafusion::execution::runtime_env::RuntimeEnvBuilder;
use datafusion::execution::SessionStateBuilder;
use datafusion::prelude::{SessionConfig, SessionContext};
use wasm_bindgen::prelude::*;

use arrow_table::{ArrowSet, ArrowTable};
use flex_table::{ColumnSlice, DecodedShard, FlexTable, ShardDecoder};
use dict_group::DictionaryGroupRule;
use run_aggregate::RunAggregateRule;
use store::FlexStore;

/// Working memory for query operators (hash tables, sorts, joins) on wasm32. With the
/// store's data budget this spends the 4 GiB address space, leaving ~256 MiB for the
/// module, allocator overhead and small untracked allocations.
pub const DEFAULT_QUERY_MEMORY_BYTES: usize = 512 << 20;

/// Session switches (each defaults on; hosts A/B them at runtime).
pub struct SessionOptions {
    /// Hash-free aggregation over time-sorted input (`RunAggregateRule`).
    pub run_aggregation: Arc<AtomicBool>,
    /// GROUP BY dictionary columns on their codes (`DictionaryGroupRule`).
    pub dictionary_grouping: Arc<AtomicBool>,
    /// Operator memory cap (see `new_session`).
    pub query_memory: Option<usize>,
}

impl Default for SessionOptions {
    fn default() -> Self {
        Self { run_aggregation: Arc::new(AtomicBool::new(true)), dictionary_grouping: Arc::new(AtomicBool::new(true)), query_memory: None }
    }
}

/// A session with FlexDB's UDFs and the run-aggregation rule (shared with the native bench).
///
/// `query_memory` caps operator memory. There is no disk to spill to in the browser,
/// so a query over the cap fails with "Resources exhausted" — exhausting wasm memory
/// instead would abort the module and lose every dataset.
pub fn new_session(target_partitions: usize, run_aggregation: Arc<AtomicBool>, query_memory: Option<usize>) -> SessionContext {
    new_session_with(target_partitions, SessionOptions { run_aggregation, query_memory, ..SessionOptions::default() })
}

/// `new_session` with every switch.
pub fn new_session_with(target_partitions: usize, opts: SessionOptions) -> SessionContext {
    let config = SessionConfig::new().with_target_partitions(target_partitions).with_information_schema(true);
    let mut runtime = RuntimeEnvBuilder::new();
    if let Some(bytes) = opts.query_memory {
        runtime = runtime.with_memory_limit(bytes, 1.0).with_disk_manager(DiskManagerConfig::Disabled);
    }
    let state = SessionStateBuilder::new()
        .with_config(config)
        .with_runtime_env(runtime.build_arc().expect("runtime env"))
        .with_default_features()
        // Before run aggregation: an aggregate regrouped on codes can still run hash-free.
        .with_physical_optimizer_rule(Arc::new(DictionaryGroupRule { enabled: opts.dictionary_grouping }))
        .with_physical_optimizer_rule(Arc::new(RunAggregateRule { enabled: opts.run_aggregation }))
        .build();
    let ctx = SessionContext::new_with_state(state);
    // Exactly the function set every FlexDB server session gets.
    flexdb::udfs::register_all_udfs(&ctx);
    ctx
}

fn js_err(e: impl std::fmt::Display) -> JsError {
    JsError::new(&e.to_string())
}

fn wasm_pages() -> usize {
    #[cfg(target_arch = "wasm32")]
    return core::arch::wasm32::memory_size(0);
    #[cfg(not(target_arch = "wasm32"))]
    0
}

/// This module's memory. In the threads build it is a shared `WebAssembly.Memory`:
/// hand it (and the compiled module) to decode workers, and read views from any thread.
/// (Not named `memory`: that is the module's memory export itself.)
#[wasm_bindgen(js_name = wasmMemory)]
pub fn wasm_memory() -> JsValue {
    wasm_bindgen::memory()
}

/// Decode a shard file on the calling thread (e.g. a decode worker) and return a
/// handle for `FlexEngine.adoptShard` on the engine's thread. With shared memory the
/// decoded arrays are adopted where they are, without a copy.
#[wasm_bindgen(js_name = decodeShard)]
pub fn decode_shard(
    manifest_json: &str,
    bytes: &[u8],
    window_from: Option<u32>,
    window_count: Option<u32>,
) -> Result<f64, JsError> {
    let window = window_from.map(|f| (f as usize, window_count.unwrap_or(u32::MAX) as usize));
    let decoded = ShardDecoder::from_manifest(manifest_json).and_then(|d| d.decode(bytes, window)).map_err(js_err)?;
    Ok(Box::into_raw(Box::new(decoded)) as usize as f64)
}

/// Encode typed-array columns as one SHD4 shard (the native writers' encoder; see
/// `encode`). `columns`: `[{ name, type, data, dictionary?, validity? }]` — `type` a flex
/// type name (`float32`, `u_int64`, `dict_string32`, …), `data` a typed array,
/// `dictionary` the strings a `dict_string`/`dict_string32` column's codes index (max
/// code = null), `validity` a `Uint8Array` of one byte per row (0 = null, e.g. a missing
/// sample; nonzero = valid) stored as the column's validity bitmap, any column type (a
/// float column's null slots are written as NaN).
/// `codec`: `auto` (default), `lz4`, `zstd` or `none`.
#[wasm_bindgen(js_name = encodeShard)]
pub fn encode_shard_js(
    columns: js_sys::Array,
    epoch_count: u32,
    entity_count: u32,
    codec: Option<String>,
) -> Result<Vec<u8>, JsError> {
    use js_sys::Reflect;
    let get = |o: &JsValue, k: &str| Reflect::get(o, &JsValue::from_str(k)).unwrap_or(JsValue::UNDEFINED);
    let mut cols = Vec::with_capacity(columns.length() as usize);
    for item in columns.iter() {
        let name = get(&item, "name").as_string().ok_or_else(|| JsError::new("column needs a string `name`"))?;
        let type_name = get(&item, "type")
            .as_string()
            .ok_or_else(|| JsError::new(&format!("column '{name}' needs a string `type`")))?;
        // A typed array's bytes (None when the field is absent).
        let typed_bytes = |field: &str| -> Result<Option<Vec<u8>>, JsError> {
            let v = get(&item, field);
            if v.is_undefined() || v.is_null() {
                return Ok(None);
            }
            let buffer = get(&v, "buffer");
            let offset = get(&v, "byteOffset").as_f64().unwrap_or(0.0) as u32;
            let length = get(&v, "byteLength")
                .as_f64()
                .ok_or_else(|| JsError::new(&format!("column '{name}': `{field}` must be a typed array")))?
                as u32;
            Ok(Some(js_sys::Uint8Array::new_with_byte_offset_and_length(&buffer, offset, length).to_vec()))
        };
        let bytes = typed_bytes("data")?.unwrap_or_default();
        let validity = typed_bytes("validity")?;
        let dict = get(&item, "dictionary");
        let dictionary = if js_sys::Array::is_array(&dict) {
            Some(js_sys::Array::from(&dict).iter().map(|v| v.as_string().unwrap_or_default()).collect())
        } else {
            None
        };
        cols.push(encode::EncodeColumn { name, type_name, bytes, dictionary, validity });
    }
    encode::encode_columns(&cols, epoch_count, entity_count, codec.as_deref()).map_err(js_err)
}

/// Free a decoded shard that won't be adopted.
#[wasm_bindgen(js_name = releaseDecoded)]
pub fn release_decoded(handle: f64) {
    // SAFETY: handles come from `decode_shard` and are consumed once (here or by adoptShard).
    drop(unsafe { Box::from_raw(handle as usize as *mut DecodedShard) });
}

/// A typed-array view over wasm memory.
///
/// SAFETY (for every caller): the slice lives in an Arc'd Arrow buffer owned by the
/// store. It stays valid until the shard is evicted (never while retained) and the
/// ArrayBuffer object stays attached until wasm memory grows — see `generation()`.
unsafe fn js_view(slice: ColumnSlice<'_>) -> JsValue {
    match slice {
        ColumnSlice::I8(v) => js_sys::Int8Array::view(v).into(),
        ColumnSlice::I16(v) => js_sys::Int16Array::view(v).into(),
        ColumnSlice::I32(v) => js_sys::Int32Array::view(v).into(),
        ColumnSlice::I64(v) => js_sys::BigInt64Array::view(v).into(),
        ColumnSlice::U8(v) => js_sys::Uint8Array::view(v).into(),
        ColumnSlice::U16(v) => js_sys::Uint16Array::view(v).into(),
        ColumnSlice::U32(v) => js_sys::Uint32Array::view(v).into(),
        ColumnSlice::U64(v) => js_sys::BigUint64Array::view(v).into(),
        ColumnSlice::F32(v) => js_sys::Float32Array::view(v).into(),
        ColumnSlice::F64(v) => js_sys::Float64Array::view(v).into(),
    }
}

/// FlexDB's SQL engine plus the page's FlexStore: one decoded copy of each dataset,
/// queried with SQL and read by renderers through zero-copy views.
#[wasm_bindgen]
pub struct FlexEngine {
    ctx: SessionContext,
    rt: tokio::runtime::Runtime,
    run_aggregation: Arc<AtomicBool>,
    dictionary_grouping: Arc<AtomicBool>,
    store: FlexStore,
    query_memory: usize,
    pages: Cell<usize>,
    generation: Cell<u32>,
}

#[wasm_bindgen]
impl FlexEngine {
    /// `budget` caps the store's decoded data (default 3.25 GiB); `query_memory` caps
    /// query operators (default 512 MiB). Together they should stay under 4 GiB.
    #[wasm_bindgen(constructor)]
    pub fn new(budget: Option<f64>, query_memory: Option<f64>) -> Result<FlexEngine, JsError> {
        console_error_panic_hook::set_once();
        // One partition: no parallelism is available in a single wasm thread, and it
        // keeps DataFusion from inserting repartition/merge operators.
        let run_aggregation = Arc::new(AtomicBool::new(true));
        let dictionary_grouping = Arc::new(AtomicBool::new(true));
        let query_memory = query_memory.map_or(DEFAULT_QUERY_MEMORY_BYTES, |b| b as usize);
        let ctx = new_session_with(
            1,
            SessionOptions {
                run_aggregation: run_aggregation.clone(),
                dictionary_grouping: dictionary_grouping.clone(),
                query_memory: Some(query_memory),
            },
        );
        // Queries run to completion on a current-thread runtime: execution over
        // in-memory tables is pure CPU, so block_on never has to wait on I/O.
        let rt = tokio::runtime::Builder::new_current_thread().build().map_err(js_err)?;
        Ok(FlexEngine {
            ctx,
            rt,
            run_aggregation,
            dictionary_grouping,
            store: budget.map_or_else(FlexStore::default, |b| FlexStore::new(b as usize)),
            query_memory,
            pages: Cell::new(wasm_pages()),
            generation: Cell::new(0),
        })
    }

    /// Enable/disable hash-free aggregation over time-sorted input (on by default).
    #[wasm_bindgen(js_name = setRunAggregation)]
    pub fn set_run_aggregation(&self, enabled: bool) {
        self.run_aggregation.store(enabled, Ordering::Relaxed);
    }

    /// Enable/disable GROUP BY on string-dictionary codes (on by default).
    #[wasm_bindgen(js_name = setDictionaryGrouping)]
    pub fn set_dictionary_grouping(&self, enabled: bool) {
        self.dictionary_grouping.store(enabled, Ordering::Relaxed);
    }

    // ── Datasets ────────────────────────────────────────────────────────────

    /// Open (or replace) a dataset from its manifest JSON and base file bytes, and
    /// register it as a SQL table of the same name.
    ///
    /// A qualified name (`schema.table`, as FlexDB lists namespaced tables) registers
    /// under that schema, created if needed, so FlexDB's SQL runs unchanged. Streaming
    /// manifests have no base file: pass empty `base`, then add each self-contained shard.
    #[wasm_bindgen(js_name = openDataset)]
    pub fn open_dataset(&mut self, name: &str, manifest_json: &str, base: &[u8]) -> Result<(), JsError> {
        let ds = self.store.open(name, manifest_json, base).map_err(js_err)?;
        let _ = self.ctx.deregister_table(name);
        self.ensure_schema(name)?;
        self.ctx.register_table(name, Arc::new(FlexTable::new(ds, self.store.clock.clone()))).map_err(js_err)?;
        Ok(())
    }

    /// Open a dataset unless one of that name is already open (then leave it, and its
    /// shards and holds, untouched). Returns whether it opened one. Lets several
    /// consumers of one table — a globe layer, dashboard panels — share it safely.
    #[wasm_bindgen(js_name = ensureDataset)]
    pub fn ensure_dataset(&mut self, name: &str, manifest_json: &str, base: &[u8]) -> Result<bool, JsError> {
        if self.store.get(name).is_ok() {
            return Ok(false);
        }
        self.open_dataset(name, manifest_json, base)?;
        Ok(true)
    }

    /// Alias of `openDataset`.
    #[wasm_bindgen(js_name = createFlexTable)]
    pub fn create_flex_table(&mut self, name: &str, manifest_json: &str, base: &[u8]) -> Result<(), JsError> {
        self.open_dataset(name, manifest_json, base)
    }

    /// Close a dataset (flex or Arrow), freeing its memory and dropping its SQL table.
    #[wasm_bindgen(js_name = closeDataset)]
    pub fn close_dataset(&mut self, name: &str) -> bool {
        let _ = self.ctx.deregister_table(name);
        self.store.close(name)
    }

    // ── Arrow datasets ──────────────────────────────────────────────────────

    /// Store Arrow IPC bytes (e.g. a FlexDB `/query` result) as dataset `name` in the
    /// FlexStore and register it as a SQL table: counted in the budget and `stats()`,
    /// evictable when unretained. The bytes become the arrays' buffer (no copy beyond
    /// the one into wasm). Replaces an Arrow dataset of that name; refuses a flex
    /// dataset's name, or data the budget can't hold (then the existing dataset and
    /// the cache are left as they were). Returns rows stored.
    #[wasm_bindgen(js_name = openArrowDataset)]
    pub fn open_arrow_dataset(&mut self, name: &str, bytes: Vec<u8>, retain: Option<bool>) -> Result<u32, JsError> {
        let set = ArrowSet::from_ipc(bytes).map_err(js_err)?;
        let rows = set.rows();
        let set = self.store.open_arrow(name, set, retain.unwrap_or(false)).map_err(js_err)?;
        let _ = self.ctx.deregister_table(name);
        self.ensure_schema(name)?;
        self.ctx.register_table(name, Arc::new(ArrowTable::new(name, set, self.store.clock.clone()))).map_err(js_err)?;
        Ok(rows as u32)
    }

    /// Append Arrow IPC bytes with the same columns to Arrow dataset `name` (e.g. a
    /// live tick's new minutes). Queries see them at once. Returns rows added. A payload
    /// that doesn't decode, has other columns or can't fit is refused, evicting nothing.
    #[wasm_bindgen(js_name = appendArrow)]
    pub fn append_arrow(&mut self, name: &str, bytes: Vec<u8>) -> Result<u32, JsError> {
        Ok(self.store.append_arrow(name, bytes).map_err(js_err)? as u32)
    }

    /// Keep only the rows of Arrow dataset `name` with `from <= column < to` (e.g. drop
    /// minutes that left a sliding window). Returns rows removed.
    #[wasm_bindgen(js_name = trimArrow)]
    pub fn trim_arrow(&mut self, name: &str, column: &str, from: f64, to: f64) -> Result<u32, JsError> {
        let set = self.store.get_arrow(name).map_err(js_err)?;
        let removed = set.write().unwrap().trim(column, from, to).map_err(js_err)?;
        Ok(removed as u32)
    }

    /// Hold an Arrow dataset so it is never evicted. Returns the number of holders.
    #[wasm_bindgen(js_name = retainArrowDataset)]
    pub fn retain_arrow_dataset(&self, name: &str) -> Result<u32, JsError> {
        self.store.retain_arrow(name).map_err(js_err)
    }

    /// Drop a hold on an Arrow dataset; it may then be evicted when over budget.
    #[wasm_bindgen(js_name = releaseArrowDataset)]
    pub fn release_arrow_dataset(&mut self, name: &str) -> Result<u32, JsError> {
        self.store.release_arrow(name).map_err(js_err)
    }

    /// Reserve budget for a shard of `epoch_count` epochs about to be decoded by a
    /// decode worker, evicting if needed. Returns the bytes reserved, for `adoptShard`
    /// or `endIngest`. Errors, evicting nothing, if the budget can't hold it.
    #[wasm_bindgen(js_name = beginIngest)]
    pub fn begin_ingest(&mut self, name: &str, epoch_count: u32) -> Result<f64, JsError> {
        let bytes = self.store.get(name).map_err(js_err)?.read().unwrap().estimate_shard_bytes(epoch_count as usize);
        if !self.store.begin_ingest(bytes) {
            return Err(js_err(format!("FlexStore budget exhausted: cannot reserve {} MB for {name}", bytes >> 20)));
        }
        Ok(bytes as f64)
    }

    /// Release a `beginIngest` reservation whose shard won't be adopted.
    #[wasm_bindgen(js_name = endIngest)]
    pub fn end_ingest(&mut self, reserved: f64) {
        self.store.end_ingest(reserved as usize);
    }

    /// Adopt a shard decoded by `decodeShard` (on any thread) into dataset `name`;
    /// `first_epoch` is the shard file's first global epoch, `reserved` what
    /// `beginIngest` returned. `retain` holds it in the same step, so nothing can evict
    /// it before the caller does. Consumes the handle, even on error. Returns rows added.
    #[wasm_bindgen(js_name = adoptShard)]
    pub fn adopt_shard(
        &mut self,
        name: &str,
        handle: f64,
        first_epoch: u32,
        reserved: f64,
        retain: Option<bool>,
    ) -> Result<u32, JsError> {
        // SAFETY: handles come from `decode_shard` and are consumed once.
        let decoded = *unsafe { Box::from_raw(handle as usize as *mut DecodedShard) };
        self.store.end_ingest(reserved as usize);
        let ds = self.store.get(name).map_err(js_err)?;
        let (key, rows) = {
            let mut ds = ds.write().unwrap();
            let key = ds.adopt_shard(first_epoch as u64, decoded).map_err(js_err)?;
            if retain == Some(true) {
                ds.shards.get_mut(&key).unwrap().retain += 1;
            }
            (key, ds.shard_rows(key))
        };
        self.store.after_load(name, key);
        Ok(rows as u32)
    }

    /// Whether a shard of `epoch_count` epochs of dataset `name` fits the budget
    /// without evicting anything (for optional work such as look-ahead prefetch).
    #[wasm_bindgen(js_name = fitsShard)]
    pub fn fits_shard(&self, name: &str, epoch_count: u32) -> Result<bool, JsError> {
        let bytes = self.store.get(name).map_err(js_err)?.read().unwrap().estimate_shard_bytes(epoch_count as usize);
        Ok(self.store.fits(bytes))
    }

    /// Add a whole SHD3 shard (inflated in wasm). `first_epoch` is the shard's first
    /// global epoch; `window_from`/`window_count` keep only part of it. Returns rows added.
    #[wasm_bindgen(js_name = addShard)]
    pub fn add_shard(
        &mut self,
        name: &str,
        bytes: &[u8],
        first_epoch: u32,
        window_from: Option<u32>,
        window_count: Option<u32>,
    ) -> Result<u32, JsError> {
        let window = window_from.map(|f| (f as usize, window_count.unwrap_or(u32::MAX) as usize));
        let ds = self.store.get(name).map_err(js_err)?;
        let (key, rows) = {
            let mut ds = ds.write().unwrap();
            let key = ds.add_shard(bytes, first_epoch as u64, window).map_err(js_err)?;
            (key, ds.shard_rows(key))
        };
        self.store.after_load(name, key);
        Ok(rows as u32)
    }

    /// Add one temporal column for epochs `[first_epoch, first_epoch + epoch_count)`
    /// from raw little-endian bytes (e.g. fetched with an HTTP range request and
    /// decompressed in JS). The bytes become the column's buffer without another
    /// copy. Returns bytes stored.
    #[wasm_bindgen(js_name = addColumn)]
    pub fn add_column(&mut self, name: &str, first_epoch: u32, epoch_count: u32, column: &str, bytes: Vec<u8>) -> Result<f64, JsError> {
        let ds = self.store.get(name).map_err(js_err)?;
        let stored = ds.write().unwrap().add_column(first_epoch as u64, epoch_count as usize, column, bytes).map_err(js_err)?;
        self.store.after_load(name, first_epoch as u64);
        Ok(stored as f64)
    }

    /// Whether the shard starting at `first_epoch` is resident (holding `column`, if given).
    #[wasm_bindgen(js_name = isResident)]
    pub fn is_resident(&self, name: &str, first_epoch: u32, column: Option<String>) -> bool {
        self.store.get(name).is_ok_and(|ds| ds.read().unwrap().is_resident(first_epoch as u64, column.as_deref()))
    }

    /// Hold a shard so it is never evicted. Returns the number of holders.
    #[wasm_bindgen(js_name = retainShard)]
    pub fn retain_shard(&self, name: &str, first_epoch: u32) -> Result<u32, JsError> {
        self.store.retain(name, first_epoch as u64).map_err(js_err)
    }

    /// Drop a hold; the shard may then be evicted when over budget. Returns holders left.
    #[wasm_bindgen(js_name = releaseShard)]
    pub fn release_shard(&mut self, name: &str, first_epoch: u32) -> Result<u32, JsError> {
        self.store.release(name, first_epoch as u64).map_err(js_err)
    }

    // ── Memory ──────────────────────────────────────────────────────────────

    /// Budget for decoded data, in bytes. Unretained shards beyond it are evicted
    /// least-recently-used first.
    #[wasm_bindgen(js_name = setBudget)]
    pub fn set_budget(&mut self, bytes: f64) {
        self.store.set_budget(bytes as usize);
    }

    /// Evict unretained shards until `bytes` more fit the budget; returns whether they
    /// do. Evicts nothing if they can't be made to fit, so this is not a way to flush
    /// the cache. Call before handing the store a large column: exhausting wasm memory aborts
    /// the module, so callers should refuse to load rather than overcommit.
    #[wasm_bindgen(js_name = makeRoom)]
    pub fn make_room(&mut self, bytes: f64) -> bool {
        self.store.make_room(bytes as usize)
    }

    /// Whether `bytes` more fit the budget without evicting anything (for optional
    /// work such as prefetch, which should not displace cached data).
    pub fn fits(&self, bytes: f64) -> bool {
        self.store.fits(bytes as usize)
    }

    /// Grow wasm memory once, up front, by `bytes` and return the space to the
    /// allocator. Later allocations reuse it, so memory does not grow (and views do
    /// not detach) until usage exceeds it. Untouched pages are not committed by the OS.
    ///
    /// Returns the bytes actually reserved: it stops, rather than aborting, at the
    /// 4 GiB wasm32 limit. Blocks are at most 1 GiB (an allocation is capped at 2 GiB).
    pub fn reserve(&self, bytes: f64) -> f64 {
        let mut want = bytes as usize;
        let mut blocks: Vec<Vec<u8>> = Vec::new();
        let mut got = 0usize;
        while want > 0 {
            let size = want.min(1 << 30);
            let mut block = Vec::<u8>::new();
            if block.try_reserve_exact(size).is_err() {
                if size <= 16 << 20 {
                    break;
                }
                want = size / 2; // near the limit: retry smaller
                continue;
            }
            got += size;
            want -= size;
            blocks.push(std::hint::black_box(block));
        }
        drop(blocks);
        got as f64
    }

    /// Changes whenever wasm memory has grown since the last call. Typed-array views
    /// created before a change are detached: re-acquire them.
    pub fn generation(&self) -> u32 {
        let pages = wasm_pages();
        if pages != self.pages.get() {
            self.pages.set(pages);
            self.generation.set(self.generation.get() + 1);
        }
        self.generation.get()
    }

    /// Store statistics as JSON: bytes, budget, high-water mark, evictions, per-dataset
    /// shards, and the wasm memory size.
    pub fn stats(&self) -> String {
        let mut s = self.store.stats();
        s["memoryBytes"] = (wasm_pages() * 65536).into();
        let pool = &self.ctx.runtime_env().memory_pool;
        s["queryMemory"] = serde_json::json!({ "reserved": pool.reserved(), "limit": self.query_memory });
        s["generation"] = self.generation().into();
        s.to_string()
    }

    /// `{ name: { rows, epochs, dataBytes } }` for every dataset.
    pub fn tables(&self) -> String {
        let stats = self.store.stats();
        let m: serde_json::Map<String, serde_json::Value> = stats["datasets"]
            .as_object()
            .map(|d| {
                d.iter()
                    .map(|(k, v)| (k.clone(), serde_json::json!({ "rows": v["rows"], "epochs": v["epochs"], "dataBytes": v["bytes"] })))
                    .collect()
            })
            .unwrap_or_default();
        serde_json::Value::Object(m).to_string()
    }

    /// Current size of the wasm linear memory in bytes.
    #[wasm_bindgen(js_name = memoryBytes)]
    pub fn memory_bytes(&self) -> f64 {
        (wasm_pages() * 65536) as f64
    }

    // ── Zero-copy views ─────────────────────────────────────────────────────

    /// Typed-array view of a column, straight over wasm memory (no copy). Static
    /// columns: omit `epoch`. Temporal columns: one epoch. Dictionary columns give
    /// their `Uint32Array` codes (see `dictionary`). Valid until the shard is evicted
    /// (retain it) or `generation()` changes.
    pub fn view(&self, name: &str, column: &str, epoch: Option<u32>) -> Result<JsValue, JsError> {
        self.view_range(name, column, epoch, 1)
    }

    /// Like `view`, for `count` consecutive epochs inside one resident shard.
    #[wasm_bindgen(js_name = viewRange)]
    pub fn view_range(&self, name: &str, column: &str, first_epoch: Option<u32>, count: u32) -> Result<JsValue, JsError> {
        let ds = self.store.get(name).map_err(js_err)?;
        let ds = ds.read().unwrap();
        let slice = ds.slice(column, first_epoch.map(u64::from), count as usize, self.store.tick()).map_err(js_err)?;
        // SAFETY: see `js_view`.
        Ok(unsafe { js_view(slice) })
    }

    /// `{ column: view }` for several columns over `count` epochs from `first_epoch`
    /// (static columns: omit it) — one call instead of one per column, for renderers
    /// taking a whole shard. Columns that are absent, not loaded, or not viewable as a
    /// typed array (lists, booleans) are left out. Same validity rules as `view`.
    #[wasm_bindgen(js_name = viewColumns)]
    pub fn view_columns(&self, name: &str, columns: Vec<String>, first_epoch: Option<u32>, count: u32) -> Result<js_sys::Object, JsError> {
        let ds = self.store.get(name).map_err(js_err)?;
        let ds = ds.read().unwrap();
        let clock = self.store.tick();
        let out = js_sys::Object::new();
        for column in &columns {
            if let Ok(slice) = ds.slice(column, first_epoch.map(u64::from), count as usize, clock) {
                // SAFETY: see `js_view`.
                let view = unsafe { js_view(slice) };
                js_sys::Reflect::set(&out, &column.into(), &view).map_err(|_| js_err("viewColumns"))?;
            }
        }
        Ok(out)
    }

    /// Dictionary values of a dictionary-encoded column (index with `view` codes).
    /// Static columns: omit `epoch`. Columns stored per shard (every column of a
    /// streaming dataset) have one dictionary per shard: pass an epoch inside it.
    pub fn dictionary(&self, name: &str, column: &str, epoch: Option<u32>) -> Result<js_sys::Array, JsError> {
        let ds = self.store.get(name).map_err(js_err)?;
        let values = ds.read().unwrap().dictionary(column, epoch.map(u64::from)).map_err(js_err)?;
        Ok(values.into_iter().map(JsValue::from).collect())
    }

    /// `{ codes: Uint32Array, values: string[] }` for `count` epochs of a dictionary
    /// column: a copy of its codes (nulls as 0xFFFFFFFF, which `view` cannot show)
    /// and the dictionary they index. For callers that remap codes anyway.
    #[wasm_bindgen(js_name = dictionaryCodes)]
    pub fn dictionary_codes(&self, name: &str, column: &str, first_epoch: Option<u32>, count: Option<u32>) -> Result<JsValue, JsError> {
        let ds = self.store.get(name).map_err(js_err)?;
        let ds = ds.read().unwrap();
        let (codes, values) = ds
            .dictionary_codes(column, first_epoch.map(u64::from), count.unwrap_or(1) as usize, self.store.tick())
            .map_err(js_err)?;
        let out = js_sys::Object::new();
        js_sys::Reflect::set(&out, &"codes".into(), &js_sys::Uint32Array::from(codes.as_slice())).map_err(|_| js_err("dictionaryCodes"))?;
        let values: js_sys::Array = values.into_iter().map(JsValue::from).collect();
        js_sys::Reflect::set(&out, &"values".into(), &values).map_err(|_| js_err("dictionaryCodes"))?;
        Ok(out.into())
    }

    /// Rows per epoch of the shard holding `epoch`: the dataset's entity count, or a
    /// streaming shard's own. 0 if no shard holds it.
    #[wasm_bindgen(js_name = entityCount)]
    pub fn entity_count(&self, name: &str, epoch: Option<u32>) -> Result<u32, JsError> {
        let ds = self.store.get(name).map_err(js_err)?;
        let ds = ds.read().unwrap();
        Ok(match epoch {
            Some(e) => ds.shards.range(..=e as u64).next_back().filter(|(&k, s)| (e as u64) < k + s.epoch_count as u64).map_or(0, |(_, s)| s.entity_count),
            None => ds.entity_count(),
        } as u32)
    }

    /// Float32 view of one epoch of a temporal column (kept for existing callers; prefer `view`).
    #[wasm_bindgen(js_name = temporalF32View)]
    pub fn temporal_f32_view(&self, name: &str, column: &str, epoch: u32) -> Result<js_sys::Float32Array, JsError> {
        self.view(name, column, Some(epoch))?.dyn_into().map_err(|_| js_err(format!("{name}.{column} is not float32")))
    }

    // ── SQL ─────────────────────────────────────────────────────────────────

    /// Register Arrow IPC bytes (stream or file format — what FlexDB's /query returns)
    /// as a session table outside the store (no budget, never evicted). For data the
    /// page keeps, prefer `openArrowDataset`.
    #[wasm_bindgen(js_name = registerArrowIpc)]
    pub fn register_arrow_ipc(&mut self, name: &str, bytes: &[u8]) -> Result<u32, JsError> {
        let (schema, batches) = read_ipc(bytes).map_err(js_err)?;
        let rows = batches.iter().map(RecordBatch::num_rows).sum::<usize>();
        let _ = self.ctx.deregister_table(name);
        self.ensure_schema(name)?;
        self.ctx.register_table(name, Arc::new(MemTable::try_new(schema, vec![batches]).map_err(js_err)?)).map_err(js_err)?;
        Ok(rows as u32)
    }

    /// Run SQL; returns the result as Arrow IPC stream bytes (decode with apache-arrow's tableFromIPC).
    /// An empty result still carries its columns (from the plan's schema).
    pub fn query(&self, sql: &str) -> Result<Vec<u8>, JsError> {
        let (planned, batches) = self.collect_with_schema(sql)?;
        let schema = batches.first().map_or(planned, |b| b.schema());
        let mut out = Vec::new();
        {
            let mut w = StreamWriter::try_new(&mut out, &schema).map_err(js_err)?;
            for b in &batches {
                w.write(b).map_err(js_err)?;
            }
            w.finish().map_err(js_err)?;
        }
        Ok(out)
    }

    /// Run SQL; returns `{ rows, columns, data }` JSON with at most `max_rows` rows of data.
    #[wasm_bindgen(js_name = queryJson)]
    pub fn query_json(&self, sql: &str, max_rows: u32) -> Result<String, JsError> {
        let (schema, batches) = self.collect_with_schema(sql)?;
        let total: usize = batches.iter().map(RecordBatch::num_rows).sum();
        let columns: Vec<String> = schema.fields().iter().map(|f| f.name().clone()).collect();
        let mut limited = Vec::new();
        let mut left = max_rows as usize;
        for b in &batches {
            if left == 0 {
                break;
            }
            let take = left.min(b.num_rows());
            limited.push(b.slice(0, take));
            left -= take;
        }
        let mut w = arrow::json::ArrayWriter::new(Vec::new());
        w.write_batches(&limited.iter().collect::<Vec<_>>()).map_err(js_err)?;
        w.finish().map_err(js_err)?;
        let data = String::from_utf8(w.into_inner()).map_err(js_err)?;
        let data = if data.is_empty() { "[]".to_string() } else { data };
        Ok(format!(r#"{{"rows":{total},"columns":{},"data":{data}}}"#, serde_json::to_string(&columns).map_err(js_err)?))
    }

    /// Columns of each table a query references, as JSON `{ table: [column, ...] }`:
    /// what must be present for it to plan and run. Taken from the analyzed plan before
    /// optimization, so a column a CTE mentions but the result never uses still counts
    /// (binding needs it). Plans only; runs nothing.
    #[wasm_bindgen(js_name = columnsUsed)]
    pub fn columns_used(&self, sql: &str) -> Result<String, JsError> {
        let state = self.ctx.state();
        let plan = self.rt.block_on(state.create_logical_plan(sql)).map_err(js_err)?;
        let plan = state.analyzer().execute_and_check(plan, state.config_options(), |_, _| {}).map_err(js_err)?;
        // Table columns, the names (table or alias) their references are qualified by, and every reference.
        let mut tables: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
        let mut qualifier: BTreeMap<String, String> = BTreeMap::new();
        let mut refs: Vec<(Option<String>, String)> = Vec::new();
        plan.apply_with_subqueries(|node| {
            match node {
                LogicalPlan::TableScan(scan) => {
                    let table = scan.table_name.table().to_string();
                    let fields = scan.source.schema().fields().iter().map(|f| f.name().clone()).collect();
                    tables.insert(table.clone(), fields);
                    qualifier.insert(table.clone(), table);
                }
                LogicalPlan::SubqueryAlias(alias) => {
                    if let LogicalPlan::TableScan(scan) = alias.input.as_ref() {
                        qualifier.insert(alias.alias.table().to_string(), scan.table_name.table().to_string());
                    }
                }
                _ => {}
            }
            for expr in node.expressions() {
                refs.extend(expr.column_refs().into_iter().map(|c| (c.relation.as_ref().map(|r| r.table().to_string()), c.name.clone())));
            }
            Ok(TreeNodeRecursion::Continue)
        })
        .map_err(js_err)?;
        let mut used: BTreeMap<&str, BTreeSet<&str>> = tables.keys().map(|t| (t.as_str(), BTreeSet::new())).collect();
        for (rel, name) in &refs {
            let owners: Vec<&String> = match rel {
                Some(q) => qualifier.get(q).into_iter().collect(),
                None => tables.keys().collect(), // unqualified: any table with that column
            };
            for table in owners {
                if tables[table].contains(name) {
                    used.get_mut(table.as_str()).unwrap().insert(name);
                }
            }
        }
        serde_json::to_string(&used).map_err(js_err)
    }

    /// Whether filtering `sql`'s output with `predicate` (a SQL boolean expression over
    /// its columns) selects the same rows as injecting the predicate at its tables'
    /// scans, as FlexDB dashboards do. JSON `{ local, scans: [{ table, applicable,
    /// pushed }], reason? }`. Plans only; runs nothing — schema-only tables suffice.
    #[wasm_bindgen(js_name = filterPlacement)]
    pub fn filter_placement(&self, sql: &str, predicate: &str) -> Result<String, JsError> {
        let placement = self.rt.block_on(placement::filter_placement(&self.ctx, sql, predicate)).map_err(js_err)?;
        serde_json::to_string(&placement).map_err(js_err)
    }

    /// Physical plan for a query (shows epoch pruning and pushed projections).
    pub fn explain(&self, sql: &str) -> Result<String, JsError> {
        let batches = self.collect(&format!("EXPLAIN {sql}"))?;
        Ok(arrow::util::pretty::pretty_format_batches(&batches).map_err(js_err)?.to_string())
    }
}

impl FlexEngine {
    /// Create the schema a qualified table name refers to, if it doesn't exist yet.
    fn ensure_schema(&self, name: &str) -> Result<(), JsError> {
        let table = datafusion::sql::TableReference::from(name);
        let Some(schema) = table.schema() else { return Ok(()) };
        let catalog_name = table.catalog().map(str::to_string).unwrap_or_else(|| self.ctx.state().config_options().catalog.default_catalog.clone());
        let catalog = self.ctx.catalog(&catalog_name).ok_or_else(|| js_err(format!("no catalog {catalog_name}")))?;
        if catalog.schema(schema).is_none() {
            catalog.register_schema(schema, Arc::new(datafusion::catalog::MemorySchemaProvider::new())).map_err(js_err)?;
        }
        Ok(())
    }

    fn collect(&self, sql: &str) -> Result<Vec<RecordBatch>, JsError> {
        Ok(self.collect_with_schema(sql)?.1)
    }

    fn collect_with_schema(&self, sql: &str) -> Result<(arrow::datatypes::SchemaRef, Vec<RecordBatch>), JsError> {
        self.rt.block_on(async {
            let df = self.ctx.sql(sql).await.map_err(js_err)?;
            let schema = Arc::new(df.schema().as_arrow().clone());
            Ok((schema, df.collect().await.map_err(js_err)?))
        })
    }
}

fn read_ipc(bytes: &[u8]) -> anyhow::Result<(arrow::datatypes::SchemaRef, Vec<RecordBatch>)> {
    if bytes.starts_with(b"ARROW1") {
        let r = FileReader::try_new(Cursor::new(bytes), None)?;
        let schema = r.schema();
        return Ok((schema, r.collect::<Result<_, _>>()?));
    }
    let r = StreamReader::try_new(Cursor::new(bytes), None)?;
    let schema = r.schema();
    Ok((schema, r.collect::<Result<_, _>>()?))
}
