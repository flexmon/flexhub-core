//! Array Collect stage — build Arrow `ListArray` columns by collecting scalar
//! values from multiple records that share a composite key as they arrive.
//!
//! Unlike the other array stages (`array_project`, `array_aggregate`, …) which
//! operate on arrays that already exist in the batch, `array_collect` *constructs*
//! arrays from scratch. It groups incoming records by a composite key, appends
//! each record's nominated scalar column(s) into typed `ListArray`s, and emits
//! the collected arrays in one of three modes:
//!
//! - **batch**     — group the rows of a single `StageBatch` by key and emit one row
//!                   per distinct key, in first-appearance order. Stateless: nothing
//!                   survives the call, so it is deterministic and replayable. This is
//!                   the mode for "one message fanned out by `json_unnest` → one row".
//! - **trigger**   — collect per key until a trigger column is non-null/non-zero,
//!                   then emit one row with the accumulated arrays and reset state.
//! - **tumbling**  — collect over a fixed time window per key; emit at window close.
//! - **sliding**   — append on every record; keep only values within `window_size`
//!                   of the current record; emit one output row per input record.
//!
//! Two output shapes:
//!
//! - **columns** (default) — one `List<T>` column per `collect` entry. Flows through
//!   `bq_sink` as N parallel BigQuery REPEATED columns.
//! - **struct** — one `List<Struct<..>>` column named by `output:`, landing as a single
//!   BigQuery `ARRAY<STRUCT<..>>`. **BigQuery only** — the MFB/GCS *Flex encoder and the
//!   Avro loopback cannot represent a record inside an array, so declaring the column on
//!   those sinks is rejected at config validation rather than silently degraded.
//!
//! Reuses the keyed-state + TTL pattern from `stateful_pivot.rs` and the
//! `ListBuilder` output pattern from `array_aggregate.rs`.

use anyhow::{anyhow, Result};
use arrow::array::*;
use arrow::buffer::OffsetBuffer;
use arrow::datatypes::{DataType, Field, Fields, Schema, TimeUnit};
use arrow::record_batch::RecordBatch;
use async_trait::async_trait;
use dashmap::DashMap;
use serde::{Deserialize, Serialize};
use dashmap::mapref::entry::Entry as DashEntry;
use std::collections::hash_map::Entry;
use std::collections::HashMap;
use std::sync::Arc;
use tracing::{info, warn};

use crate::engine::stage::{Stage, StageBatch, StageContext};
use crate::engine::stages::row_key::{self, concat_rows, encode_key};

// ─── Configuration types (deserialized from YAML) ───

/// One collected column: read `source`, append into a `ListArray` named `output`
/// with element type `type`. See [`CollectType::from_str`] for the accepted names.
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct ArrayCollectSpec {
    /// Source scalar column to collect.
    pub source: String,
    /// Output `ListArray` column name.
    pub output: String,
    /// Element type. See [`CollectType::from_str`] for the accepted names.
    #[serde(rename = "type")]
    pub elem_type: String,
}

/// Element type of a collected `ListArray`.
///
/// One variant per element type `encode_shard_v3` can write
/// (`flex-format/src/encode_shard_v3.rs:467-480`, `:699`, `:783`), so any
/// repeated column the format supports can be produced here. The stage used to
/// offer only string/i32/i64/f64; a `boolean` column was rejected outright at
/// config parse, and the obvious workaround — declaring it `i64` — read every
/// value as null because the reader's downcast chain did not cover
/// `BooleanArray`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CollectType {
    Str,
    Bool,
    I8,
    I16,
    I32,
    I64,
    U8,
    U16,
    U32,
    U64,
    F32,
    F64,
    TsS,
    TsMs,
    TsUs,
    TsNs,
}

/// How a `CollectType` is held in memory while accumulating.
///
/// Values are buffered in the widest lossless form for their family and
/// narrowed once, at emit time, by an Arrow cast. Sixteen element types
/// therefore need five buffer variants rather than sixteen, and the narrowing
/// rule lives in exactly one place.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Storage {
    Str,
    Bool,
    I64,
    U64,
    F64,
}

impl CollectType {
    /// Accepted `type:` names.
    ///
    /// These mirror `flex_format::schema::type_string_to_arrow`'s `list_*` arms
    /// with the `list_` prefix dropped, so a `type: uint32` here and a
    /// `list_uint32` in the output column declaration name the same thing.
    pub fn from_str(s: &str) -> Option<Self> {
        match s.to_lowercase().as_str() {
            "string" | "str" | "utf8" => Some(CollectType::Str),
            "bool" | "boolean" => Some(CollectType::Bool),
            "i8" | "int8" => Some(CollectType::I8),
            "i16" | "int16" => Some(CollectType::I16),
            "i32" | "int32" => Some(CollectType::I32),
            "i64" | "int64" | "int" => Some(CollectType::I64),
            "u8" | "uint8" => Some(CollectType::U8),
            "u16" | "uint16" => Some(CollectType::U16),
            "u32" | "uint32" => Some(CollectType::U32),
            "u64" | "uint64" => Some(CollectType::U64),
            "f32" | "float32" => Some(CollectType::F32),
            "f64" | "float64" | "float" | "double" => Some(CollectType::F64),
            "timestamp_s" | "ts_s" => Some(CollectType::TsS),
            "timestamp_ms" | "ts_ms" => Some(CollectType::TsMs),
            "timestamp_us" | "ts_us" => Some(CollectType::TsUs),
            "timestamp_ns" | "ts_ns" => Some(CollectType::TsNs),
            _ => None,
        }
    }

    /// Every accepted name, for the config error message.
    pub const ACCEPTED: &'static str = "string|bool|i8|i16|i32|i64|u8|u16|u32|u64|\
                                        f32|f64|timestamp_s|timestamp_ms|timestamp_us|timestamp_ns";

    /// Arrow type of one list element.
    ///
    /// Timestamps carry `UTC` to match `type_string_to_arrow("list_timestamp_*")`.
    /// A bare unit with no timezone is a *different* Arrow type, and the manifest
    /// compares whole types — a mismatch here would make the reader treat the
    /// column as absent.
    fn arrow_type(&self) -> DataType {
        match self {
            CollectType::Str => DataType::Utf8,
            CollectType::Bool => DataType::Boolean,
            CollectType::I8 => DataType::Int8,
            CollectType::I16 => DataType::Int16,
            CollectType::I32 => DataType::Int32,
            CollectType::I64 => DataType::Int64,
            CollectType::U8 => DataType::UInt8,
            CollectType::U16 => DataType::UInt16,
            CollectType::U32 => DataType::UInt32,
            CollectType::U64 => DataType::UInt64,
            CollectType::F32 => DataType::Float32,
            CollectType::F64 => DataType::Float64,
            CollectType::TsS => DataType::Timestamp(TimeUnit::Second, Some("UTC".into())),
            CollectType::TsMs => DataType::Timestamp(TimeUnit::Millisecond, Some("UTC".into())),
            CollectType::TsUs => DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            CollectType::TsNs => DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into())),
        }
    }

    fn storage(&self) -> Storage {
        match self {
            CollectType::Str => Storage::Str,
            CollectType::Bool => Storage::Bool,
            CollectType::I8 | CollectType::I16 | CollectType::I32 | CollectType::I64 => Storage::I64,
            CollectType::U8 | CollectType::U16 | CollectType::U32 | CollectType::U64 => Storage::U64,
            CollectType::F32 | CollectType::F64 => Storage::F64,
            // Ticks are buffered as i64 and cast to the declared unit at emit.
            CollectType::TsS | CollectType::TsMs | CollectType::TsUs | CollectType::TsNs => {
                Storage::I64
            }
        }
    }

    /// Tick unit for the timestamp variants, so a `Timestamp` source column can be
    /// rescaled into the declared unit on read rather than reinterpreted.
    fn ts_unit(&self) -> Option<TimeUnit> {
        match self {
            CollectType::TsS => Some(TimeUnit::Second),
            CollectType::TsMs => Some(TimeUnit::Millisecond),
            CollectType::TsUs => Some(TimeUnit::Microsecond),
            CollectType::TsNs => Some(TimeUnit::Nanosecond),
            _ => None,
        }
    }
}

/// Collection mode.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CollectMode {
    /// Group the rows of one `StageBatch` by key; emit one row per distinct key at
    /// the end of the batch. Uses no cross-batch state at all.
    Batch,
    Trigger,
    Tumbling,
    Sliding,
}

impl CollectMode {
    pub fn from_str(s: &str) -> Option<Self> {
        match s.to_lowercase().as_str() {
            "batch" => Some(CollectMode::Batch),
            "trigger" => Some(CollectMode::Trigger),
            "tumbling" | "tumble" => Some(CollectMode::Tumbling),
            "sliding" | "slide" => Some(CollectMode::Sliding),
            _ => None,
        }
    }
}

/// Shape of the emitted collection.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CollectShape {
    /// One `List<T>` column per `collect` entry (default; byte-identical to the
    /// original behaviour).
    Columns,
    /// One `List<Struct<..>>` column named by `output:`. BigQuery only.
    Struct,
}

impl CollectShape {
    pub fn from_str(s: &str) -> Option<Self> {
        match s.to_lowercase().as_str() {
            "columns" | "column" => Some(CollectShape::Columns),
            "struct" | "record" => Some(CollectShape::Struct),
            _ => None,
        }
    }
}

/// Internal (parsed) collect spec — element type resolved to an enum.
#[derive(Debug, Clone)]
pub struct CollectSpec {
    pub source: String,
    pub output: String,
    pub elem_type: CollectType,
}

/// Parse a duration string (`"300s"`, `"5m"`, `"1h"`, `"500ms"`, or a bare integer
/// treated as seconds) into milliseconds.
pub fn parse_duration_ms(s: &str) -> Result<i64> {
    let s = s.trim();
    if s.is_empty() {
        return Err(anyhow!("array_collect: empty window_size"));
    }
    let (num, mult): (&str, i64) = if let Some(n) = s.strip_suffix("ms") {
        (n, 1)
    } else if let Some(n) = s.strip_suffix('s') {
        (n, 1_000)
    } else if let Some(n) = s.strip_suffix('m') {
        (n, 60_000)
    } else if let Some(n) = s.strip_suffix('h') {
        (n, 3_600_000)
    } else {
        (s, 1_000) // bare number → seconds
    };
    let val: i64 = num
        .trim()
        .parse()
        .map_err(|_| anyhow!("array_collect: invalid window_size '{}'", s))?;
    if val <= 0 {
        return Err(anyhow!("array_collect: window_size must be positive, got '{}'", s));
    }
    Ok(val * mult)
}

// ─── State representation ───

// Key and carry values are held as one-row Arrow arrays of the ORIGINAL column
// type (see `engine::stages::row_key`). The previous `KeyScalar` enum recognised
// only Utf8/Int32/Int64/Float64 and degraded everything else to a null string,
// which silently collapsed Timestamp and Dictionary (`enum32`) keys into a single
// group and rewrote carried columns as Utf8 on the way out.

/// A growable buffer of collected values for one output column, held in the
/// [`Storage`] form of its declared [`CollectType`].
#[derive(Debug, Clone)]
enum ColVec {
    Str(Vec<Option<String>>),
    Bool(Vec<Option<bool>>),
    I64(Vec<Option<i64>>),
    U64(Vec<Option<u64>>),
    F64(Vec<Option<f64>>),
}

/// Apply `$f` to whichever inner `Vec` this `ColVec` holds. The five arms are
/// mechanically identical, and writing them out five times per method is how
/// the old four-variant version grew an arm-per-type in six places.
macro_rules! with_vec {
    ($self:expr, $v:ident => $f:expr) => {
        match $self {
            ColVec::Str($v) => $f,
            ColVec::Bool($v) => $f,
            ColVec::I64($v) => $f,
            ColVec::U64($v) => $f,
            ColVec::F64($v) => $f,
        }
    };
}

impl ColVec {
    fn new(t: CollectType) -> Self {
        match t.storage() {
            Storage::Str => ColVec::Str(Vec::new()),
            Storage::Bool => ColVec::Bool(Vec::new()),
            Storage::I64 => ColVec::I64(Vec::new()),
            Storage::U64 => ColVec::U64(Vec::new()),
            Storage::F64 => ColVec::F64(Vec::new()),
        }
    }

    fn len(&self) -> usize {
        with_vec!(self, v => v.len())
    }

    /// Read a scalar from `col` at `row` (with light coercion) and append it.
    ///
    /// `elem_type` is needed only by the timestamp variants, which rescale a
    /// `Timestamp` source's ticks into the declared unit — reinterpreting
    /// milliseconds as seconds would silently shift every value by 1000×.
    fn push_from(&mut self, col: &Arc<dyn Array>, row: usize, elem_type: CollectType) {
        match self {
            ColVec::Str(v) => v.push(read_string(col, row)),
            ColVec::Bool(v) => v.push(read_bool(col, row)),
            ColVec::I64(v) => v.push(match elem_type.ts_unit() {
                Some(unit) => read_ts(col, row, unit),
                None => read_i64(col, row),
            }),
            ColVec::U64(v) => v.push(read_u64(col, row)),
            ColVec::F64(v) => v.push(read_f64(col, row)),
        }
    }

    /// Drop the oldest `n` values.
    fn drop_front(&mut self, n: usize) {
        if n == 0 {
            return;
        }
        with_vec!(self, v => { v.drain(0..n.min(v.len())); })
    }

    /// Retain only the items whose corresponding `keep[i]` is true.
    fn retain_mask(&mut self, keep: &[bool]) {
        let mut i = 0;
        with_vec!(self, v => v.retain(|_| { let k = keep[i]; i += 1; k }))
    }

    /// Reset to an empty vector of the same type.
    fn clear(&mut self) {
        with_vec!(self, v => v.clear())
    }
}

/// Per-key accumulation state.
#[derive(Debug)]
pub struct CollectEntry {
    /// Key column values (for output rows), captured at creation as one-row
    /// arrays of the original Arrow type.
    key_vals: Vec<ArrayRef>,
    /// Carried scalar columns, overwritten on every append — "last value wins",
    /// matching `window_assign`'s `last` aggregate. Empty when no `carry:` is configured.
    carry_vals: Vec<ArrayRef>,
    /// One growable vector per collect spec.
    cols: Vec<ColVec>,
    /// Per-item timestamps (sliding mode only), parallel to each `cols` vector.
    ts: Vec<i64>,
    /// Current window start (tumbling mode only).
    window_start: i64,
    /// Last epoch this key was touched (for TTL eviction).
    last_seen_epoch: i64,
}

impl CollectEntry {
    fn new(specs: &[CollectSpec], key_vals: Vec<ArrayRef>, n_carry: usize, epoch: i64) -> Self {
        CollectEntry {
            key_vals,
            // Filled by the `read_carry` that every mode performs immediately
            // after touching an entry, before the entry can ever be emitted.
            carry_vals: Vec::with_capacity(n_carry),
            cols: specs.iter().map(|s| ColVec::new(s.elem_type)).collect(),
            ts: Vec::new(),
            window_start: 0,
            last_seen_epoch: epoch,
        }
    }

    /// Refresh the carried scalars from the record that is being appended.
    fn read_carry(&mut self, carry_cols: &[row_key::KeyColumn], row: usize) -> Result<()> {
        self.carry_vals.clear();
        for c in carry_cols {
            self.carry_vals.push(c.one_row(row)?);
        }
        Ok(())
    }

    fn item_count(&self) -> usize {
        self.cols.first().map(|c| c.len()).unwrap_or(0)
    }

    /// Cap the number of items to `max_items`, dropping the oldest.
    fn cap(&mut self, max_items: usize, has_ts: bool) {
        if max_items == 0 {
            return;
        }
        let len = self.item_count();
        if len > max_items {
            let excess = len - max_items;
            for c in &mut self.cols {
                c.drop_front(excess);
            }
            if has_ts && self.ts.len() >= excess {
                self.ts.drain(0..excess);
            }
        }
    }

    /// Evict items whose timestamp is older than `cutoff` (sliding mode).
    fn evict_before(&mut self, cutoff: i64) {
        if self.ts.is_empty() {
            return;
        }
        let keep: Vec<bool> = self.ts.iter().map(|&t| t >= cutoff).collect();
        if keep.iter().all(|&k| k) {
            return;
        }
        for c in &mut self.cols {
            c.retain_mask(&keep);
        }
        let mut i = 0;
        self.ts.retain(|_| { let k = keep[i]; i += 1; k });
    }

    /// Reset collected values (keep key + window bookkeeping handled by caller).
    fn reset_values(&mut self) {
        for c in &mut self.cols {
            c.clear();
        }
        self.ts.clear();
    }

    /// Snapshot the current arrays into an emit row (clone; state untouched).
    fn snapshot(&self) -> EmitRow {
        EmitRow {
            key_vals: self.key_vals.clone(),
            carry_vals: self.carry_vals.clone(),
            cols: self.cols.clone(),
        }
    }

    /// Consume the entry into an emit row. Used by `batch` mode, whose state is
    /// call-local and never reused — so there is nothing to clone.
    fn into_row(self) -> EmitRow {
        EmitRow {
            key_vals: self.key_vals,
            carry_vals: self.carry_vals,
            cols: self.cols,
        }
    }
}

/// One emitted output row: scalar key columns, carried scalars, then one collected
/// array per spec. Column order is fixed at `key` → `carry` → `collect`: `bq_sink`
/// numbers proto fields by column index, so a reordering silently misassigns data.
struct EmitRow {
    key_vals: Vec<ArrayRef>,
    carry_vals: Vec<ArrayRef>,
    cols: Vec<ColVec>,
}

impl EmitRow {
    fn item_count(&self) -> usize {
        self.cols.first().map(|c| c.len()).unwrap_or(0)
    }
}

// ─── Scalar readers (light coercion) ───

/// A numeric value in its widest lossless form. `U` is separate from `I` so a
/// `u64` above `i64::MAX` survives the trip.
#[derive(Debug, Clone, Copy)]
enum Num {
    I(i64),
    U(u64),
    F(f64),
}

/// Read `col[row]` as a number, whatever Arrow numeric type it is.
///
/// One chain covering every numeric width, rather than the three partial chains
/// this file used to have (`Int64`/`Int32`/`Float64` only). Those silently
/// returned `None` — i.e. a null element — for an `Int8`, `UInt32`, `Float32`
/// or `Boolean` source, which is how a boolean column read back as all-nulls.
/// `Timestamp` yields its raw ticks; use [`read_ts`] when the declared type is
/// a timestamp and the units need reconciling.
fn read_num(col: &Arc<dyn Array>, row: usize) -> Option<Num> {
    if col.is_null(row) {
        return None;
    }
    let any = col.as_any();
    macro_rules! try_as {
        ($($arr:ty => $wrap:expr),* $(,)?) => {
            $(if let Some(a) = any.downcast_ref::<$arr>() {
                #[allow(clippy::redundant_closure_call)]
                return Some(($wrap)(a.value(row)));
            })*
        };
    }
    try_as!(
        Int8Array => |v: i8| Num::I(v as i64),
        Int16Array => |v: i16| Num::I(v as i64),
        Int32Array => |v: i32| Num::I(v as i64),
        Int64Array => |v: i64| Num::I(v),
        UInt8Array => |v: u8| Num::U(v as u64),
        UInt16Array => |v: u16| Num::U(v as u64),
        UInt32Array => |v: u32| Num::U(v as u64),
        UInt64Array => |v: u64| Num::U(v),
        Float32Array => |v: f32| Num::F(v as f64),
        Float64Array => |v: f64| Num::F(v),
        TimestampSecondArray => |v: i64| Num::I(v),
        TimestampMillisecondArray => |v: i64| Num::I(v),
        TimestampMicrosecondArray => |v: i64| Num::I(v),
        TimestampNanosecondArray => |v: i64| Num::I(v),
        Date32Array => |v: i32| Num::I(v as i64),
        Date64Array => |v: i64| Num::I(v),
    );
    // A boolean is numerically 1/0 — the same coercion every other numeric pair
    // here already gets.
    if let Some(a) = any.downcast_ref::<BooleanArray>() {
        return Some(Num::I(a.value(row) as i64));
    }
    None
}

fn read_string(col: &Arc<dyn Array>, row: usize) -> Option<String> {
    if col.is_null(row) {
        return None;
    }
    if let Some(a) = col.as_any().downcast_ref::<StringArray>() {
        return Some(a.value(row).to_string());
    }
    if let Some(a) = col.as_any().downcast_ref::<BooleanArray>() {
        return Some(a.value(row).to_string());
    }
    match read_num(col, row)? {
        Num::I(v) => Some(v.to_string()),
        Num::U(v) => Some(v.to_string()),
        Num::F(v) => Some(v.to_string()),
    }
}

fn read_i64(col: &Arc<dyn Array>, row: usize) -> Option<i64> {
    match read_num(col, row)? {
        Num::I(v) => Some(v),
        Num::U(v) => Some(v as i64),
        Num::F(v) => Some(v as i64),
    }
}

fn read_u64(col: &Arc<dyn Array>, row: usize) -> Option<u64> {
    match read_num(col, row)? {
        Num::U(v) => Some(v),
        // A negative value has no unsigned representation. Null is the honest
        // answer; wrapping it to a huge positive would look like real data.
        Num::I(v) => u64::try_from(v).ok(),
        Num::F(v) if v >= 0.0 => Some(v as u64),
        Num::F(_) => None,
    }
}

fn read_f64(col: &Arc<dyn Array>, row: usize) -> Option<f64> {
    match read_num(col, row)? {
        Num::F(v) => Some(v),
        Num::I(v) => Some(v as f64),
        Num::U(v) => Some(v as f64),
    }
}

fn read_bool(col: &Arc<dyn Array>, row: usize) -> Option<bool> {
    if col.is_null(row) {
        return None;
    }
    if let Some(a) = col.as_any().downcast_ref::<BooleanArray>() {
        return Some(a.value(row));
    }
    if let Some(a) = col.as_any().downcast_ref::<StringArray>() {
        // Only unambiguous spellings. Anything else is null rather than a
        // guess: a wrong guess here is indistinguishable from measured data
        // downstream.
        return match a.value(row).trim().to_ascii_lowercase().as_str() {
            "true" | "t" | "1" | "yes" => Some(true),
            "false" | "f" | "0" | "no" => Some(false),
            _ => None,
        };
    }
    match read_num(col, row)? {
        Num::I(v) => Some(v != 0),
        Num::U(v) => Some(v != 0),
        Num::F(v) => Some(v != 0.0),
    }
}

/// Read `col[row]` as timestamp ticks in `target` units.
///
/// A `Timestamp` source is rescaled from its own unit; an integer source is
/// taken as already being in `target` units. Without the rescale, collecting a
/// `Timestamp(Millisecond)` column as `timestamp_s` would record milliseconds
/// in a seconds column — every value off by 1000×, with no error anywhere.
fn read_ts(col: &Arc<dyn Array>, row: usize, target: TimeUnit) -> Option<i64> {
    let ticks = read_i64(col, row)?;
    let source = match col.data_type() {
        DataType::Timestamp(u, _) => *u,
        _ => return Some(ticks),
    };
    fn per_second(u: TimeUnit) -> i64 {
        match u {
            TimeUnit::Second => 1,
            TimeUnit::Millisecond => 1_000,
            TimeUnit::Microsecond => 1_000_000,
            TimeUnit::Nanosecond => 1_000_000_000,
        }
    }
    let (from, to) = (per_second(source), per_second(target));
    if from == to {
        Some(ticks)
    } else if to > from {
        ticks.checked_mul(to / from)
    } else {
        Some(ticks / (from / to))
    }
}

/// Is `col[row]` a firing trigger? Non-null and, for numeric types, non-zero;
/// for strings, non-empty.
fn is_trigger(col: &Arc<dyn Array>, row: usize) -> bool {
    if col.is_null(row) {
        return false;
    }
    if let Some(a) = col.as_any().downcast_ref::<Float64Array>() {
        a.value(row) != 0.0
    } else if let Some(a) = col.as_any().downcast_ref::<Int64Array>() {
        a.value(row) != 0
    } else if let Some(a) = col.as_any().downcast_ref::<Int32Array>() {
        a.value(row) != 0
    } else if let Some(a) = col.as_any().downcast_ref::<BooleanArray>() {
        a.value(row)
    } else if let Some(a) = col.as_any().downcast_ref::<StringArray>() {
        !a.value(row).is_empty()
    } else {
        // Any other non-null type counts as a firing trigger.
        true
    }
}

// ─── The stage ───

pub struct ArrayCollectStage {
    pub mode: CollectMode,
    pub key_columns: Vec<String>,
    /// Scalar columns carried through to the output, one value per emitted row
    /// (last value seen for that key wins).
    pub carry_columns: Vec<String>,
    pub specs: Vec<CollectSpec>,
    /// Output shape: N parallel list columns, or one list-of-struct column.
    pub shape: CollectShape,
    /// Name of the single output column under `shape: struct`.
    pub output: Option<String>,
    /// Trigger column (mode = trigger).
    pub emit_on: Option<String>,
    /// Window size in milliseconds (tumbling / sliding).
    pub window_ms: i64,
    /// Timestamp column for window/eviction math (required for sliding).
    pub timestamp_field: Option<String>,
    /// Optional cap on array length per key.
    pub max_items: Option<usize>,
    /// Idle-key state TTL in seconds.
    pub state_ttl: i64,
    /// Optional sub-table guard. `None` applies the stage to every batch;
    /// `Some(name)` passes non-matching sub-tables straight through, the way
    /// `lag`, `state_enrich` and the other table-aware stages already do.
    pub table: Option<String>,
    /// Per-key accumulation state.
    pub state: Arc<DashMap<String, CollectEntry>>,
}

impl ArrayCollectStage {
    /// Build one output `RecordBatch` from the accumulated emit rows.
    /// Requires `rows` to be non-empty.
    ///
    /// Column order is fixed: `key` → `carry` → collected. `bq_sink` numbers proto
    /// fields by column index, so reordering here silently misassigns data downstream.
    fn build_output(
        &self,
        rows: &[EmitRow],
        epoch: i64,
        table_name: Option<String>,
    ) -> Result<StageBatch> {
        let n_cols = self.key_columns.len() + self.carry_columns.len() + self.specs.len();
        let mut fields: Vec<Field> = Vec::with_capacity(n_cols);
        let mut arrays: Vec<Arc<dyn Array>> = Vec::with_capacity(n_cols);

        // 1. Key columns (scalar). Rebuilt by concatenating the stored one-row
        //    arrays, so the output column keeps the input column's exact Arrow
        //    type rather than the widened type used for grouping.
        for (ki, name) in self.key_columns.iter().enumerate() {
            let parts = pick_row_arrays(rows, |r| &r.key_vals, ki, name, "key")?;
            let arr = concat_rows(&parts)?;
            fields.push(Field::new(name, arr.data_type().clone(), true));
            arrays.push(arr);
        }

        // 2. Carried columns (scalar, last value wins).
        for (ci, name) in self.carry_columns.iter().enumerate() {
            let parts = pick_row_arrays(rows, |r| &r.carry_vals, ci, name, "carry")?;
            let arr = concat_rows(&parts)?;
            fields.push(Field::new(name, arr.data_type().clone(), true));
            arrays.push(arr);
        }

        // 3. Collected values — N list columns, or one list-of-struct column.
        match self.shape {
            CollectShape::Columns => {
                for (ci, spec) in self.specs.iter().enumerate() {
                    let arr = build_list_column(rows, ci, spec.elem_type);
                    fields.push(Field::new(
                        &spec.output,
                        DataType::List(Arc::new(Field::new(
                            "item",
                            spec.elem_type.arrow_type(),
                            true,
                        ))),
                        true,
                    ));
                    arrays.push(arr);
                }
            }
            CollectShape::Struct => {
                let name = self.output.as_ref().ok_or_else(|| {
                    anyhow!("array_collect: shape 'struct' requires an 'output' column name")
                })?;
                let (arr, dt) = build_struct_list_column(rows, &self.specs);
                fields.push(Field::new(name, dt, true));
                arrays.push(arr);
            }
        }

        let batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays)
            .map_err(|e| anyhow!("array_collect: failed to build output batch: {}", e))?;
        Ok(StageBatch { table_name, batch, epoch })
    }
}

/// Gather the `ci`th stored one-row array from every emit row, ready for
/// `concat_rows`.
///
/// Every mode calls `read_carry` immediately after touching an entry and before
/// that entry can be emitted, so a short vector here means a genuine internal
/// bug. Report it rather than panicking on the index.
fn pick_row_arrays<'a, F>(
    rows: &'a [EmitRow],
    pick: F,
    ci: usize,
    col_name: &str,
    kind: &str,
) -> Result<Vec<ArrayRef>>
where
    F: Fn(&'a EmitRow) -> &'a Vec<ArrayRef>,
{
    let mut parts = Vec::with_capacity(rows.len());
    for r in rows {
        let vals = pick(r);
        let a = vals.get(ci).ok_or_else(|| {
            anyhow!(
                "array_collect: internal error — emit row is missing {} column '{}' \
                 (have {} of {})",
                kind,
                col_name,
                vals.len(),
                ci + 1
            )
        })?;
        parts.push(a.clone());
    }
    Ok(parts)
}

/// Narrow `arr` to `target`, or keep it as-is if the cast is not possible.
///
/// Values are accumulated in the widest form for their family and narrowed once,
/// here. Arrow's safe cast turns an out-of-range value into null rather than
/// wrapping it — a `300` collected as `u8` reads as null, not as `44`. The
/// warning fires when that happens so a mis-declared width is visible instead of
/// looking like missing data.
fn cast_or_keep(arr: Arc<dyn Array>, target: &DataType) -> Arc<dyn Array> {
    if arr.data_type() == target {
        return arr;
    }
    let before = arr.null_count();
    match arrow::compute::cast(&arr, target) {
        Ok(out) => {
            if out.null_count() > before {
                warn_once_narrowing(arr.data_type(), target);
            }
            out
        }
        Err(e) => {
            warn!(
                from = ?arr.data_type(),
                to = ?target,
                error = %e,
                "array_collect: cannot narrow to the declared type — emitting the wider type. \
                 The manifest declares the narrow type, so the reader will see a mismatch."
            );
            arr
        }
    }
}

/// Warn once per (from, to) pair. Narrowing happens once per emitted batch, so an
/// unthrottled warning would fire every window forever.
fn warn_once_narrowing(from: &DataType, to: &DataType) {
    use std::collections::HashSet;
    use std::sync::{Mutex, OnceLock};
    static SEEN: OnceLock<Mutex<HashSet<String>>> = OnceLock::new();

    let tag = format!("{from:?}->{to:?}");
    let seen = SEEN.get_or_init(|| Mutex::new(HashSet::new()));
    if let Ok(mut g) = seen.lock() {
        if !g.insert(tag) {
            return;
        }
    }
    warn!(
        from = ?from,
        to = ?to,
        "array_collect: value out of range for the declared type — narrowed to null. \
         Widen the declared type, or the values are not what the config expects."
    );
}

/// Build a `ListArray` column from `rows[*].cols[ci]` — one list per row.
///
/// The list is built in the buffer's storage type and then narrowed once to the
/// declared element type, so all sixteen element types share five code paths.
fn build_list_column(rows: &[EmitRow], ci: usize, elem_type: CollectType) -> Arc<dyn Array> {
    macro_rules! build {
        ($builder:expr, $variant:path, $push:expr) => {{
            let mut b = ListBuilder::new($builder);
            for r in rows {
                if let $variant(v) = &r.cols[ci] {
                    for x in v {
                        match x {
                            Some(val) => $push(b.values(), val),
                            None => b.values().append_null(),
                        }
                    }
                }
                b.append(true);
            }
            Arc::new(b.finish()) as Arc<dyn Array>
        }};
    }

    let built = match elem_type.storage() {
        Storage::Str => build!(StringBuilder::new(), ColVec::Str, |b: &mut StringBuilder,
                                                                   v: &String| {
            b.append_value(v)
        }),
        Storage::Bool => build!(BooleanBuilder::new(), ColVec::Bool, |b: &mut BooleanBuilder,
                                                                      v: &bool| {
            b.append_value(*v)
        }),
        Storage::I64 => build!(Int64Builder::new(), ColVec::I64, |b: &mut Int64Builder,
                                                                  v: &i64| {
            b.append_value(*v)
        }),
        Storage::U64 => build!(UInt64Builder::new(), ColVec::U64, |b: &mut UInt64Builder,
                                                                   v: &u64| {
            b.append_value(*v)
        }),
        Storage::F64 => build!(Float64Builder::new(), ColVec::F64, |b: &mut Float64Builder,
                                                                    v: &f64| {
            b.append_value(*v)
        }),
    };

    let target = DataType::List(Arc::new(Field::new("item", elem_type.arrow_type(), true)));
    cast_or_keep(built, &target)
}

/// Build one `List<Struct<..>>` column: element `i` of row `r`'s list is the struct
/// `{ spec[0].output: cols[0][i], spec[1].output: cols[1][i], .. }`.
///
/// This is the shape BigQuery lands as `ARRAY<STRUCT<..>>` — a single repeated
/// column rather than N parallel arrays the reader has to zip back together.
/// Returns (array, type).
fn build_struct_list_column(rows: &[EmitRow], specs: &[CollectSpec]) -> (Arc<dyn Array>, DataType) {
    // Per-row element count. Every spec pushes once per input record, so the
    // vectors are the same length; `build_flat_child` pads defensively anyway so a
    // future divergence cannot produce a struct whose children disagree in length.
    let counts: Vec<usize> = rows.iter().map(|r| r.item_count()).collect();
    let total: usize = counts.iter().sum();

    let struct_fields: Fields = specs
        .iter()
        .map(|s| Arc::new(Field::new(&s.output, s.elem_type.arrow_type(), true)))
        .collect::<Vec<_>>()
        .into();

    let children: Vec<Arc<dyn Array>> = specs
        .iter()
        .enumerate()
        .map(|(ci, spec)| build_flat_child(rows, ci, spec.elem_type, &counts, total))
        .collect();

    let struct_arr = StructArray::new(struct_fields.clone(), children, None);

    let mut offsets: Vec<i32> = Vec::with_capacity(counts.len() + 1);
    let mut acc: i32 = 0;
    offsets.push(0);
    for c in &counts {
        acc += *c as i32;
        offsets.push(acc);
    }

    // The item field is deliberately NOT nullable: a record element is always
    // present even when every field inside it is null. That is what makes `struct`
    // immune to the REPEATED-null-skipping problem that afflicts `shape: columns`
    // (protobuf has no null representation for a repeated element, so a null there
    // shortens the array and breaks `WITH OFFSET` alignment).
    let item_field = Arc::new(Field::new("item", DataType::Struct(struct_fields), false));
    let list = ListArray::new(
        item_field.clone(),
        OffsetBuffer::new(offsets.into()),
        Arc::new(struct_arr),
        None,
    );
    (Arc::new(list), DataType::List(item_field))
}

/// Flatten `rows[*].cols[ci]` into a single array of `total` values, contributing
/// exactly `counts[r]` values for row `r` (padding with nulls if that row's vector
/// is short). This is the struct child; the list offsets carve it back into rows.
fn build_flat_child(
    rows: &[EmitRow],
    ci: usize,
    elem_type: CollectType,
    counts: &[usize],
    total: usize,
) -> Arc<dyn Array> {
    macro_rules! flatten {
        ($builder:expr, $variant:path, $push:expr) => {{
            let mut b = $builder;
            for (r, row) in rows.iter().enumerate() {
                let n = counts[r];
                let mut written = 0usize;
                if let $variant(v) = &row.cols[ci] {
                    for x in v.iter().take(n) {
                        match x {
                            Some(val) => $push(&mut b, val),
                            None => b.append_null(),
                        }
                        written += 1;
                    }
                }
                for _ in written..n {
                    b.append_null();
                }
            }
            Arc::new(b.finish()) as Arc<dyn Array>
        }};
    }

    let built = match elem_type.storage() {
        Storage::Str => flatten!(
            StringBuilder::with_capacity(total, total * 16),
            ColVec::Str,
            |b: &mut StringBuilder, v: &String| b.append_value(v)
        ),
        Storage::Bool => flatten!(
            BooleanBuilder::with_capacity(total),
            ColVec::Bool,
            |b: &mut BooleanBuilder, v: &bool| b.append_value(*v)
        ),
        Storage::I64 => flatten!(
            Int64Builder::with_capacity(total),
            ColVec::I64,
            |b: &mut Int64Builder, v: &i64| b.append_value(*v)
        ),
        Storage::U64 => flatten!(
            UInt64Builder::with_capacity(total),
            ColVec::U64,
            |b: &mut UInt64Builder, v: &u64| b.append_value(*v)
        ),
        Storage::F64 => flatten!(
            Float64Builder::with_capacity(total),
            ColVec::F64,
            |b: &mut Float64Builder, v: &f64| b.append_value(*v)
        ),
    };

    cast_or_keep(built, &elem_type.arrow_type())
}

/// Log a pass-through once per (table, reason) so a six-sub-table pipeline does
/// not emit a warning per batch forever.
fn warn_once_passthrough(input: &StageBatch, reason: &str) {
    use std::collections::HashSet;
    use std::sync::{Mutex, OnceLock};
    static SEEN: OnceLock<Mutex<HashSet<String>>> = OnceLock::new();

    let table = input.table_name.as_deref().unwrap_or("<default>");
    let tag = format!("{table}/{reason}");
    let seen = SEEN.get_or_init(|| Mutex::new(HashSet::new()));
    if let Ok(mut g) = seen.lock() {
        if !g.insert(tag) {
            return;
        }
    }
    warn!(
        table = %table,
        reason = %reason,
        "array_collect: {} column absent from this table, passing batch through",
        reason
    );
}

#[async_trait]
impl Stage for ArrayCollectStage {
    async fn process(&self, input: StageBatch, _ctx: &StageContext) -> Result<Vec<StageBatch>> {
        // Only process batches matching the target sub-table, if one is named.
        // Mirrors the guard `lag`, `map_extract` and `state_enrich` already have.
        if let Some(ref target) = self.table {
            if input.table_name.as_deref() != Some(target.as_str()) {
                return Ok(vec![input]);
            }
        }

        let batch = &input.batch;
        let schema = batch.schema();
        let num_rows = batch.num_rows();
        let epoch = input.epoch;

        if num_rows == 0 {
            return Ok(vec![]);
        }

        // Resolve key columns. A missing column means this named sub-table is
        // not the one we collect from — pass it through so sibling sinks keep
        // receiving data, matching what `collect[].source` already does below.
        // A present-but-ungroupable column is still a hard error: that is a
        // config bug, and the old code answered it by silently collapsing every
        // row into one null-keyed group.
        let Some(key_cols) = row_key::try_resolve_key_columns(batch, &self.key_columns)
            .map_err(|e| anyhow!("array_collect: key: {:#}", e))?
        else {
            warn_once_passthrough(&input, "key");
            return Ok(vec![input]);
        };

        // Resolve carry columns, on the same terms. Before this, a `carry:`
        // column present in only one sub-table hard-errored on every other one,
        // taking down their sinks.
        let Some(carry_cols) = row_key::try_resolve_key_columns(batch, &self.carry_columns)
            .map_err(|e| anyhow!("array_collect: carry: {:#}", e))?
        else {
            warn_once_passthrough(&input, "carry");
            return Ok(vec![input]);
        };
        let n_carry = carry_cols.len();

        // Resolve source columns. Missing source → pass through unchanged (warn once).
        let mut src_indices: Vec<usize> = Vec::with_capacity(self.specs.len());
        for spec in &self.specs {
            match schema.index_of(&spec.source) {
                Ok(idx) => src_indices.push(idx),
                Err(_) => {
                    warn!(
                        source = %spec.source,
                        "array_collect: source column not found, passing batch through"
                    );
                    return Ok(vec![input]);
                }
            }
        }

        // Resolve trigger / timestamp columns.
        let emit_idx = match self.mode {
            CollectMode::Trigger => {
                let name = self
                    .emit_on
                    .as_ref()
                    .ok_or_else(|| anyhow!("array_collect: trigger mode requires emit_on"))?;
                Some(
                    schema
                        .index_of(name)
                        .map_err(|_| anyhow!("array_collect: emit_on column '{}' not found", name))?,
                )
            }
            _ => None,
        };

        let ts_idx: Option<usize> = match &self.timestamp_field {
            Some(name) => Some(
                schema
                    .index_of(name)
                    .map_err(|_| anyhow!("array_collect: timestamp_field '{}' not found", name))?,
            ),
            None => {
                if self.mode == CollectMode::Sliding {
                    return Err(anyhow!("array_collect: sliding mode requires timestamp_field"));
                }
                None
            }
        };

        let max_items = self.max_items.unwrap_or(0);
        let mut emits: Vec<EmitRow> = Vec::new();
        let mut key_buf = String::with_capacity(128);

        // `batch` mode state: call-local, discarded when this call returns. The
        // parallel Vec preserves first-appearance order — HashMap iteration order is
        // unspecified, and the output row order must be deterministic and replayable.
        let mut batch_state: HashMap<String, CollectEntry> = HashMap::new();
        let mut batch_order: Vec<String> = Vec::new();

        // Capture the key columns of `row` as one-row arrays. Only called when a
        // key is seen for the first time, so the per-row cost of the common
        // repeated-key case is just `encode_key`.
        let capture_key = |row: usize| -> Result<Vec<ArrayRef>> {
            key_cols.iter().map(|c| c.one_row(row)).collect()
        };

        for row in 0..num_rows {
            // Build the composite state key.
            key_buf.clear();
            encode_key(&key_cols, row, &mut key_buf);

            match self.mode {
                CollectMode::Batch => {
                    let entry = match batch_state.entry(key_buf.clone()) {
                        Entry::Occupied(e) => e.into_mut(),
                        Entry::Vacant(e) => {
                            batch_order.push(key_buf.clone());
                            let key_vals = capture_key(row)?;
                            e.insert(CollectEntry::new(&self.specs, key_vals, n_carry, epoch))
                        }
                    };
                    entry.read_carry(&carry_cols, row)?;
                    for (ci, &si) in src_indices.iter().enumerate() {
                        entry.cols[ci].push_from(batch.column(si), row, self.specs[ci].elem_type);
                    }
                    entry.cap(max_items, false);
                }

                CollectMode::Trigger => {
                    let mut entry = match self.state.entry(key_buf.clone()) {
                        DashEntry::Occupied(e) => e.into_ref(),
                        DashEntry::Vacant(e) => {
                            let key_vals = capture_key(row)?;
                            e.insert(CollectEntry::new(&self.specs, key_vals, n_carry, epoch))
                        }
                    };
                    entry.last_seen_epoch = epoch;
                    entry.read_carry(&carry_cols, row)?;
                    for (ci, &si) in src_indices.iter().enumerate() {
                        entry.cols[ci].push_from(batch.column(si), row, self.specs[ci].elem_type);
                    }
                    entry.cap(max_items, false);

                    let fired = emit_idx
                        .map(|idx| is_trigger(batch.column(idx), row))
                        .unwrap_or(false);
                    if fired {
                        emits.push(entry.snapshot());
                        drop(entry);
                        self.state.remove(&key_buf);
                    }
                }

                CollectMode::Tumbling => {
                    let ts = ts_idx
                        .and_then(|idx| read_i64(batch.column(idx), row))
                        .unwrap_or(epoch);
                    let ws = if self.window_ms > 0 {
                        (ts / self.window_ms) * self.window_ms
                    } else {
                        0
                    };
                    let mut entry = match self.state.entry(key_buf.clone()) {
                        DashEntry::Occupied(e) => e.into_ref(),
                        DashEntry::Vacant(e) => {
                            let key_vals = capture_key(row)?;
                            let mut fresh =
                                CollectEntry::new(&self.specs, key_vals, n_carry, epoch);
                            fresh.window_start = ws;
                            e.insert(fresh)
                        }
                    };
                    entry.last_seen_epoch = epoch;

                    // Window rolled over → emit the previous window and reset.
                    if ws != entry.window_start && entry.item_count() > 0 {
                        emits.push(entry.snapshot());
                        entry.reset_values();
                    }
                    entry.window_start = ws;

                    entry.read_carry(&carry_cols, row)?;
                    for (ci, &si) in src_indices.iter().enumerate() {
                        entry.cols[ci].push_from(batch.column(si), row, self.specs[ci].elem_type);
                    }
                    entry.cap(max_items, false);
                }

                CollectMode::Sliding => {
                    let ts = ts_idx
                        .and_then(|idx| read_i64(batch.column(idx), row))
                        .unwrap_or(epoch);
                    let mut entry = match self.state.entry(key_buf.clone()) {
                        DashEntry::Occupied(e) => e.into_ref(),
                        DashEntry::Vacant(e) => {
                            let key_vals = capture_key(row)?;
                            e.insert(CollectEntry::new(&self.specs, key_vals, n_carry, epoch))
                        }
                    };
                    entry.last_seen_epoch = epoch;

                    entry.read_carry(&carry_cols, row)?;
                    for (ci, &si) in src_indices.iter().enumerate() {
                        entry.cols[ci].push_from(batch.column(si), row, self.specs[ci].elem_type);
                    }
                    entry.ts.push(ts);

                    // Evict values older than window_size relative to the current record.
                    if self.window_ms > 0 {
                        entry.evict_before(ts - self.window_ms + 1);
                    }
                    entry.cap(max_items, true);

                    emits.push(entry.snapshot());
                }
            }
        }

        // `batch` mode emits once per distinct key at the end of the call, in
        // first-appearance order.
        if self.mode == CollectMode::Batch {
            emits.reserve(batch_order.len());
            for k in &batch_order {
                if let Some(entry) = batch_state.remove(k) {
                    emits.push(entry.into_row());
                }
            }
        }

        if emits.is_empty() {
            return Ok(vec![]);
        }

        info!(
            mode = ?self.mode,
            input_rows = num_rows,
            emitted = emits.len(),
            state_entries = self.state.len(),
            "array_collect batch summary"
        );

        let out = self.build_output(&emits, epoch, input.table_name.clone())?;
        Ok(vec![out])
    }

    fn name(&self) -> &str {
        "array_collect"
    }

    fn evict_state(&self, flushed_epoch: i64) {
        // `batch` mode keeps no cross-call state, so there is nothing to evict.
        if self.mode == CollectMode::Batch || self.state_ttl <= 0 {
            return;
        }
        let cutoff = flushed_epoch - self.state_ttl;

        // `Stage::evict_state` returns `()`, so a partially filled entry that ages
        // out cannot be emitted — its rows are silently dropped. Until
        // `Stage::flush_state` exists (patch notes Defect 0d), count and warn so the
        // loss is at least visible in the logs rather than invisible in the data.
        let mut discarded_entries = 0usize;
        let mut discarded_items = 0usize;
        self.state.retain(|_, entry| {
            if entry.last_seen_epoch >= cutoff {
                return true;
            }
            let n = entry.item_count();
            if n > 0 {
                discarded_entries += 1;
                discarded_items += n;
            }
            false
        });
        if discarded_entries > 0 {
            warn!(
                mode = ?self.mode,
                discarded_entries,
                discarded_items,
                state_ttl = self.state_ttl,
                "array_collect: TTL-evicted non-empty keys; their collected items were \
                 never emitted (a stage cannot emit out of band — see Stage::flush_state)"
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{Float64Array, Int32Array, Int64Array, ListArray, StringArray};
    use arrow::datatypes::{DataType, Field, Schema};
    use arrow::record_batch::RecordBatch;
    use std::sync::Arc;

    fn ctx() -> StageContext {
        StageContext::test_default()
    }

    fn spec(source: &str, output: &str, t: CollectType) -> CollectSpec {
        CollectSpec {
            source: source.into(),
            output: output.into(),
            elem_type: t,
        }
    }

    /// Extract row `r` of a ListArray as a Vec<String> for string element columns.
    fn list_strings(col: &Arc<dyn Array>, r: usize) -> Vec<String> {
        let la = col.as_any().downcast_ref::<ListArray>().unwrap();
        let vals = la.value(r);
        let sa = vals.as_any().downcast_ref::<StringArray>().unwrap();
        (0..sa.len()).map(|i| sa.value(i).to_string()).collect()
    }

    fn list_i64(col: &Arc<dyn Array>, r: usize) -> Vec<i64> {
        let la = col.as_any().downcast_ref::<ListArray>().unwrap();
        let vals = la.value(r);
        let a = vals.as_any().downcast_ref::<Int64Array>().unwrap();
        (0..a.len()).map(|i| a.value(i)).collect()
    }

    fn list_f64(col: &Arc<dyn Array>, r: usize) -> Vec<f64> {
        let la = col.as_any().downcast_ref::<ListArray>().unwrap();
        let vals = la.value(r);
        let a = vals.as_any().downcast_ref::<Float64Array>().unwrap();
        (0..a.len()).map(|i| a.value(i)).collect()
    }

    fn list_i32(col: &Arc<dyn Array>, r: usize) -> Vec<i32> {
        let la = col.as_any().downcast_ref::<ListArray>().unwrap();
        let vals = la.value(r);
        let a = vals.as_any().downcast_ref::<Int32Array>().unwrap();
        (0..a.len()).map(|i| a.value(i)).collect()
    }

    // ── Mode 1: trigger ──

    #[tokio::test]
    async fn test_trigger_collects_and_emits_on_trigger() {
        let stage = ArrayCollectStage {
            mode: CollectMode::Trigger,
            carry_columns: vec![],
            shape: CollectShape::Columns,
            output: None,
            key_columns: vec!["bsid".into()],
            specs: vec![
                spec("code_pt", "code_pts", CollectType::Str),
                spec("bbframes", "bbframes_list", CollectType::I64),
            ],
            emit_on: Some("done".into()),
            window_ms: 0,
            timestamp_field: None,
            max_items: None,
            state_ttl: 600,
            table: None,
            state: Arc::new(DashMap::new()),
        };

        // Three rows, same key. Trigger fires on the third.
        let schema = Arc::new(Schema::new(vec![
            Field::new("bsid", DataType::Utf8, false),
            Field::new("code_pt", DataType::Utf8, true),
            Field::new("bbframes", DataType::Int64, true),
            Field::new("done", DataType::Int64, true),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(vec!["b1", "b1", "b1"])),
                Arc::new(StringArray::from(vec!["qpsk", "8psk", "16apsk"])),
                Arc::new(Int64Array::from(vec![10i64, 20, 30])),
                Arc::new(Int64Array::from(vec![None, None, Some(1)])),
            ],
        )
        .unwrap();

        let out = stage
            .process(StageBatch::new(batch, 1000), &ctx())
            .await
            .unwrap();
        assert_eq!(out.len(), 1);
        let b = &out[0].batch;
        assert_eq!(b.num_rows(), 1);

        let bsid = b.column_by_name("bsid").unwrap();
        assert_eq!(
            bsid.as_any().downcast_ref::<StringArray>().unwrap().value(0),
            "b1"
        );
        assert_eq!(
            list_strings(b.column_by_name("code_pts").unwrap(), 0),
            vec!["qpsk", "8psk", "16apsk"]
        );
        assert_eq!(
            list_i64(b.column_by_name("bbframes_list").unwrap(), 0),
            vec![10, 20, 30]
        );

        // State was reset after the trigger.
        assert!(stage.state.is_empty());
    }

    #[tokio::test]
    async fn test_trigger_no_fire_no_emit() {
        let stage = ArrayCollectStage {
            mode: CollectMode::Trigger,
            carry_columns: vec![],
            shape: CollectShape::Columns,
            output: None,
            key_columns: vec!["k".into()],
            specs: vec![spec("v", "vs", CollectType::I64)],
            emit_on: Some("done".into()),
            window_ms: 0,
            timestamp_field: None,
            max_items: None,
            state_ttl: 600,
            table: None,
            state: Arc::new(DashMap::new()),
        };
        let schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Utf8, false),
            Field::new("v", DataType::Int64, true),
            Field::new("done", DataType::Int64, true),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(vec!["a", "a"])),
                Arc::new(Int64Array::from(vec![1i64, 2])),
                Arc::new(Int64Array::from(vec![None::<i64>, None])),
            ],
        )
        .unwrap();
        let out = stage
            .process(StageBatch::new(batch, 1), &ctx())
            .await
            .unwrap();
        assert!(out.is_empty());
        // Values retained in state.
        // State keys are length-prefixed by `row_key::encode_key` (see that module):
        // a single Utf8 key "a" encodes as `1:a|`.
        assert_eq!(stage.state.get("1:a|").unwrap().item_count(), 2);
    }

    // ── Mode 2: tumbling ──

    #[tokio::test]
    async fn test_tumbling_emits_on_window_close() {
        let stage = ArrayCollectStage {
            mode: CollectMode::Tumbling,
            carry_columns: vec![],
            shape: CollectShape::Columns,
            output: None,
            key_columns: vec!["k".into()],
            specs: vec![spec("sinr", "sinr_history", CollectType::F64)],
            emit_on: None,
            window_ms: 300_000, // 5 min
            timestamp_field: Some("ts".into()),
            max_items: None,
            state_ttl: 600,
            table: None,
            state: Arc::new(DashMap::new()),
        };
        // Two records in window [0,300000), one in [300000,600000).
        // The third record closes the first window → one emit.
        let schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Utf8, false),
            Field::new("sinr", DataType::Float64, true),
            Field::new("ts", DataType::Int64, true),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(vec!["a", "a", "a"])),
                Arc::new(Float64Array::from(vec![1.0, 2.0, 3.0])),
                Arc::new(Int64Array::from(vec![1000i64, 2000, 350_000])),
            ],
        )
        .unwrap();
        let out = stage
            .process(StageBatch::new(batch, 1), &ctx())
            .await
            .unwrap();
        assert_eq!(out.len(), 1);
        let b = &out[0].batch;
        assert_eq!(b.num_rows(), 1);
        assert_eq!(
            list_f64(b.column_by_name("sinr_history").unwrap(), 0),
            vec![1.0, 2.0]
        );
        // The new window holds the third value.
        assert_eq!(stage.state.get("1:a|").unwrap().item_count(), 1);
    }

    // ── Mode 3: sliding ──

    #[tokio::test]
    async fn test_sliding_emits_per_record_and_evicts() {
        let stage = ArrayCollectStage {
            mode: CollectMode::Sliding,
            carry_columns: vec![],
            shape: CollectShape::Columns,
            output: None,
            key_columns: vec!["k".into()],
            specs: vec![spec("sinr", "sinr_history", CollectType::F64)],
            emit_on: None,
            window_ms: 300_000, // 5 min
            timestamp_field: Some("ts".into()),
            max_items: None,
            state_ttl: 600,
            table: None,
            state: Arc::new(DashMap::new()),
        };
        let schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Utf8, false),
            Field::new("sinr", DataType::Float64, true),
            Field::new("ts", DataType::Int64, true),
        ]));
        // ts: 0, 100000, 400000. At the third record, the first (ts=0) is older
        // than 400000-300000+1 = 100001 → evicted; the second (100000) is < 100001
        // → also evicted. Only the current value remains.
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(vec!["a", "a", "a"])),
                Arc::new(Float64Array::from(vec![1.0, 2.0, 3.0])),
                Arc::new(Int64Array::from(vec![0i64, 100_000, 400_000])),
            ],
        )
        .unwrap();
        let out = stage
            .process(StageBatch::new(batch, 1), &ctx())
            .await
            .unwrap();
        assert_eq!(out.len(), 1);
        let b = &out[0].batch;
        // One output row per input record.
        assert_eq!(b.num_rows(), 3);
        let hist = b.column_by_name("sinr_history").unwrap();
        assert_eq!(list_f64(hist, 0), vec![1.0]);
        assert_eq!(list_f64(hist, 1), vec![1.0, 2.0]);
        assert_eq!(list_f64(hist, 2), vec![3.0]);
    }

    // ── max_items ──

    #[tokio::test]
    async fn test_max_items_drops_oldest() {
        let stage = ArrayCollectStage {
            mode: CollectMode::Sliding,
            carry_columns: vec![],
            shape: CollectShape::Columns,
            output: None,
            key_columns: vec!["k".into()],
            specs: vec![spec("v", "vs", CollectType::I64)],
            emit_on: None,
            window_ms: 1_000_000,
            timestamp_field: Some("ts".into()),
            max_items: Some(2),
            state_ttl: 600,
            table: None,
            state: Arc::new(DashMap::new()),
        };
        let schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Utf8, false),
            Field::new("v", DataType::Int64, true),
            Field::new("ts", DataType::Int64, true),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(vec!["a", "a", "a"])),
                Arc::new(Int64Array::from(vec![1i64, 2, 3])),
                Arc::new(Int64Array::from(vec![1i64, 2, 3])),
            ],
        )
        .unwrap();
        let out = stage
            .process(StageBatch::new(batch, 1), &ctx())
            .await
            .unwrap();
        let b = &out[0].batch;
        // Third emit is capped to the two most recent values.
        assert_eq!(list_i64(b.column_by_name("vs").unwrap(), 2), vec![2, 3]);
    }

    // ── TTL eviction ──

    #[tokio::test]
    async fn test_ttl_evicts_idle_keys() {
        let stage = ArrayCollectStage {
            mode: CollectMode::Trigger,
            carry_columns: vec![],
            shape: CollectShape::Columns,
            output: None,
            key_columns: vec!["k".into()],
            specs: vec![spec("v", "vs", CollectType::I64)],
            emit_on: Some("done".into()),
            window_ms: 0,
            timestamp_field: None,
            max_items: None,
            state_ttl: 100,
            table: None,
            state: Arc::new(DashMap::new()),
        };
        let schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Utf8, false),
            Field::new("v", DataType::Int64, true),
            Field::new("done", DataType::Int64, true),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(vec!["a"])),
                Arc::new(Int64Array::from(vec![1i64])),
                Arc::new(Int64Array::from(vec![None::<i64>])),
            ],
        )
        .unwrap();
        stage
            .process(StageBatch::new(batch, 1000), &ctx())
            .await
            .unwrap();
        assert_eq!(stage.state.len(), 1);
        // Evict at an epoch well past last_seen (1000) + ttl (100).
        stage.evict_state(2000);
        assert!(stage.state.is_empty());
    }

    // ── all four element types ──

    #[tokio::test]
    async fn test_all_element_types() {
        let stage = ArrayCollectStage {
            mode: CollectMode::Trigger,
            carry_columns: vec![],
            shape: CollectShape::Columns,
            output: None,
            key_columns: vec!["k".into()],
            specs: vec![
                spec("s", "s_list", CollectType::Str),
                spec("a", "a_list", CollectType::I32),
                spec("b", "b_list", CollectType::I64),
                spec("c", "c_list", CollectType::F64),
            ],
            emit_on: Some("done".into()),
            window_ms: 0,
            timestamp_field: None,
            max_items: None,
            state_ttl: 600,
            table: None,
            state: Arc::new(DashMap::new()),
        };
        let schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Utf8, false),
            Field::new("s", DataType::Utf8, true),
            Field::new("a", DataType::Int32, true),
            Field::new("b", DataType::Int64, true),
            Field::new("c", DataType::Float64, true),
            Field::new("done", DataType::Int64, true),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(vec!["k1", "k1"])),
                Arc::new(StringArray::from(vec!["x", "y"])),
                Arc::new(Int32Array::from(vec![1i32, 2])),
                Arc::new(Int64Array::from(vec![10i64, 20])),
                Arc::new(Float64Array::from(vec![1.5, 2.5])),
                Arc::new(Int64Array::from(vec![None, Some(1)])),
            ],
        )
        .unwrap();
        let out = stage
            .process(StageBatch::new(batch, 1), &ctx())
            .await
            .unwrap();
        let b = &out[0].batch;
        assert_eq!(list_strings(b.column_by_name("s_list").unwrap(), 0), vec!["x", "y"]);
        assert_eq!(list_i32(b.column_by_name("a_list").unwrap(), 0), vec![1, 2]);
        assert_eq!(list_i64(b.column_by_name("b_list").unwrap(), 0), vec![10, 20]);
        assert_eq!(list_f64(b.column_by_name("c_list").unwrap(), 0), vec![1.5, 2.5]);
    }

    // ── Mode 0: batch ──

    /// Helper: a `mode: batch` stage over `(bsid, record_ts)` collecting the three
    /// `fl_mod_info` members, in the shape the motivating pipeline uses.
    fn batch_stage(
        carry: Vec<String>,
        shape: CollectShape,
        output: Option<String>,
    ) -> ArrayCollectStage {
        ArrayCollectStage {
            mode: CollectMode::Batch,
            carry_columns: carry,
            shape,
            output,
            key_columns: vec!["bsid".into(), "record_ts".into()],
            specs: vec![
                spec("fl_code_pt", "fl_mod_code_pts", CollectType::Str),
                spec("total_fl_bbframes", "total_fl_bbframes_list", CollectType::I64),
                spec("total_fl_bbframes_delta", "total_fl_bbframes_diffs", CollectType::I64),
            ],
            emit_on: None,
            window_ms: 0,
            timestamp_field: None,
            max_items: None,
            state_ttl: 0,
            table: None,
            state: Arc::new(DashMap::new()),
        }
    }

    /// A carry column absent from this sub-table must pass the batch through,
    /// not kill it. This is what protects sibling downstream outputs.
    #[tokio::test]
    async fn missing_carry_column_passes_batch_through() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("bsid", DataType::Utf8, true),
            Field::new("code_pt", DataType::Utf8, true),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(vec!["a", "a"])),
                Arc::new(StringArray::from(vec!["p", "q"])),
            ],
        )
        .unwrap();

        let stage = ArrayCollectStage {
            mode: CollectMode::Batch,
            key_columns: vec!["bsid".into()],
            // Exists only in a sibling sub-table.
            carry_columns: vec!["total_rl_bytes_granted".into()],
            specs: vec![spec("code_pt", "code_pts", CollectType::Str)],
            shape: CollectShape::Columns,
            output: None,
            emit_on: None,
            window_ms: 0,
            timestamp_field: None,
            max_items: None,
            state_ttl: 600,
            table: None,
            state: Arc::new(DashMap::new()),
        };

        let out = stage
            .process(StageBatch::new(batch.clone(), 0), &ctx())
            .await
            .expect("must not error");

        assert_eq!(out.len(), 1);
        assert_eq!(
            out[0].batch.num_rows(),
            2,
            "batch must pass through untouched, all rows intact"
        );
        assert_eq!(out[0].batch.schema(), batch.schema());
    }

    /// Same for a missing key column — the sibling table simply is not ours.
    #[tokio::test]
    async fn missing_key_column_passes_batch_through() {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "code_pt",
            DataType::Utf8,
            true,
        )]));
        let batch =
            RecordBatch::try_new(schema, vec![Arc::new(StringArray::from(vec!["p", "q"]))])
                .unwrap();

        let stage = ArrayCollectStage {
            mode: CollectMode::Batch,
            key_columns: vec!["bsid".into()],
            carry_columns: vec![],
            specs: vec![spec("code_pt", "code_pts", CollectType::Str)],
            shape: CollectShape::Columns,
            output: None,
            emit_on: None,
            window_ms: 0,
            timestamp_field: None,
            max_items: None,
            state_ttl: 600,
            table: None,
            state: Arc::new(DashMap::new()),
        };

        let out = stage
            .process(StageBatch::new(batch, 0), &ctx())
            .await
            .expect("must not error");
        assert_eq!(out[0].batch.num_rows(), 2);
    }

    /// An unsupported key TYPE is still a hard error — that is data corruption,
    /// not a "this sub-table isn't mine" signal.
    #[tokio::test]
    async fn unsupported_key_type_still_errors() {
        use arrow::datatypes::Int32Type;
        let list = arrow::array::ListArray::from_iter_primitive::<Int32Type, _, _>(vec![
            Some(vec![Some(1)]),
            Some(vec![Some(2)]),
        ]);
        let schema = Arc::new(Schema::new(vec![
            Field::new("bsid", list.data_type().clone(), true),
            Field::new("code_pt", DataType::Utf8, true),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(list),
                Arc::new(StringArray::from(vec!["p", "q"])),
            ],
        )
        .unwrap();

        let stage = ArrayCollectStage {
            mode: CollectMode::Batch,
            key_columns: vec!["bsid".into()],
            carry_columns: vec![],
            specs: vec![spec("code_pt", "code_pts", CollectType::Str)],
            shape: CollectShape::Columns,
            output: None,
            emit_on: None,
            window_ms: 0,
            timestamp_field: None,
            max_items: None,
            state_ttl: 600,
            table: None,
            state: Arc::new(DashMap::new()),
        };

        assert!(stage
            .process(StageBatch::new(batch, 0), &ctx())
            .await
            .is_err());
    }

    /// With `table:` set, a non-matching batch passes through before any column
    /// resolution happens at all.
    #[tokio::test]
    async fn table_guard_skips_other_sub_tables() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("bsid", DataType::Utf8, true),
            Field::new("code_pt", DataType::Utf8, true),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(vec!["a", "a"])),
                Arc::new(StringArray::from(vec!["p", "q"])),
            ],
        )
        .unwrap();

        let stage = ArrayCollectStage {
            mode: CollectMode::Batch,
            key_columns: vec!["bsid".into()],
            carry_columns: vec![],
            specs: vec![spec("code_pt", "code_pts", CollectType::Str)],
            shape: CollectShape::Columns,
            output: None,
            emit_on: None,
            window_ms: 0,
            timestamp_field: None,
            max_items: None,
            state_ttl: 600,
            table: Some("fl_code_pt".into()),
            state: Arc::new(DashMap::new()),
        };

        let out = stage
            .process(StageBatch::named("rl_sym_rate", batch, 0), &ctx())
            .await
            .unwrap();
        assert_eq!(out[0].batch.num_rows(), 2, "not our table, untouched");
        assert_eq!(out[0].table_name.as_deref(), Some("rl_sym_rate"));
    }

    /// Regression: a Timestamp key column must produce one group per distinct
    /// timestamp. Before the row_key fix, `KeyScalar::read` fell through to
    /// `Str(None)` and every row collapsed into one group.
    #[tokio::test]
    async fn batch_mode_groups_on_timestamp_key() {
        use arrow::array::TimestampMillisecondArray;
        use arrow::datatypes::TimeUnit;

        let schema = Arc::new(Schema::new(vec![
            Field::new("bsid", DataType::Utf8, true),
            Field::new(
                "record_ts",
                DataType::Timestamp(TimeUnit::Millisecond, None),
                true,
            ),
            Field::new("code_pt", DataType::Utf8, true),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(vec!["a", "a", "a", "a"])),
                Arc::new(TimestampMillisecondArray::from(vec![10i64, 10, 20, 20])),
                Arc::new(StringArray::from(vec!["p", "q", "r", "s"])),
            ],
        )
        .unwrap();

        let stage = ArrayCollectStage {
            mode: CollectMode::Batch,
            key_columns: vec!["bsid".into(), "record_ts".into()],
            carry_columns: vec![],
            specs: vec![spec("code_pt", "code_pts", CollectType::Str)],
            shape: CollectShape::Columns,
            output: None,
            emit_on: None,
            window_ms: 0,
            timestamp_field: None,
            max_items: None,
            state_ttl: 600,
            table: None,
            state: Arc::new(DashMap::new()),
        };

        let out = stage
            .process(StageBatch::new(batch, 0), &ctx())
            .await
            .unwrap();

        assert_eq!(out.len(), 1);
        let b = &out[0].batch;
        assert_eq!(b.num_rows(), 2, "two distinct timestamps => two groups");

        // The key column must still be a Timestamp, not widened to Int64.
        assert_eq!(
            b.schema().field(1).data_type(),
            &DataType::Timestamp(TimeUnit::Millisecond, None)
        );
    }

    /// Regression: `enum32` decodes to Dictionary(Int32, Utf8) and must group.
    #[tokio::test]
    async fn batch_mode_groups_on_dictionary_key() {
        use arrow::array::DictionaryArray;
        use arrow::datatypes::Int32Type;

        let dict: DictionaryArray<Int32Type> = vec!["bs-a", "bs-a", "bs-b"].into_iter().collect();
        let schema = Arc::new(Schema::new(vec![
            Field::new("bs_id", dict.data_type().clone(), true),
            Field::new("code_pt", DataType::Utf8, true),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(dict),
                Arc::new(StringArray::from(vec!["p", "q", "r"])),
            ],
        )
        .unwrap();

        let stage = ArrayCollectStage {
            mode: CollectMode::Batch,
            key_columns: vec!["bs_id".into()],
            carry_columns: vec![],
            specs: vec![spec("code_pt", "code_pts", CollectType::Str)],
            shape: CollectShape::Columns,
            output: None,
            emit_on: None,
            window_ms: 0,
            timestamp_field: None,
            max_items: None,
            state_ttl: 600,
            table: None,
            state: Arc::new(DashMap::new()),
        };

        let out = stage
            .process(StageBatch::new(batch, 0), &ctx())
            .await
            .unwrap();
        assert_eq!(out[0].batch.num_rows(), 2);
    }

    /// A carried column must keep its own type rather than being flattened into
    /// one of the four old `KeyScalar` variants.
    #[tokio::test]
    async fn carry_preserves_column_type() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("bsid", DataType::Utf8, true),
            Field::new("mobile_terminal", DataType::Boolean, true),
            Field::new("code_pt", DataType::Utf8, true),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(vec!["a", "a"])),
                Arc::new(BooleanArray::from(vec![true, true])),
                Arc::new(StringArray::from(vec!["p", "q"])),
            ],
        )
        .unwrap();

        let stage = ArrayCollectStage {
            mode: CollectMode::Batch,
            key_columns: vec!["bsid".into()],
            carry_columns: vec!["mobile_terminal".into()],
            specs: vec![spec("code_pt", "code_pts", CollectType::Str)],
            shape: CollectShape::Columns,
            output: None,
            emit_on: None,
            window_ms: 0,
            timestamp_field: None,
            max_items: None,
            state_ttl: 600,
            table: None,
            state: Arc::new(DashMap::new()),
        };

        let out = stage
            .process(StageBatch::new(batch, 0), &ctx())
            .await
            .unwrap();
        let b = &out[0].batch;
        assert_eq!(b.schema().field(1).name(), "mobile_terminal");
        assert_eq!(b.schema().field(1).data_type(), &DataType::Boolean);
    }

    /// The regression the whole feature exists for: N unnested rows sharing one
    /// `(bsid, record_ts)` must produce ONE row with N-element arrays. Under
    /// `mode: trigger, emit_on: record_ts` this used to yield N rows of 1 element.
    #[tokio::test]
    async fn test_batch_five_rows_one_key_yields_one_row() {
        let stage = batch_stage(vec![], CollectShape::Columns, None);
        let schema = Arc::new(Schema::new(vec![
            Field::new("bsid", DataType::Utf8, false),
            Field::new("record_ts", DataType::Int64, false),
            Field::new("fl_code_pt", DataType::Utf8, true),
            Field::new("total_fl_bbframes", DataType::Int64, true),
            Field::new("total_fl_bbframes_delta", DataType::Int64, true),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(vec!["b1"; 5])),
                Arc::new(Int64Array::from(vec![100i64; 5])),
                Arc::new(StringArray::from(vec!["a", "b", "c", "d", "e"])),
                Arc::new(Int64Array::from(vec![1i64, 2, 3, 4, 5])),
                Arc::new(Int64Array::from(vec![10i64, 20, 30, 40, 50])),
            ],
        )
        .unwrap();

        let out = stage.process(StageBatch::new(batch, 1), &ctx()).await.unwrap();
        assert_eq!(out.len(), 1);
        let b = &out[0].batch;
        assert_eq!(b.num_rows(), 1, "5 rows of one key must collapse to 1 output row");
        assert_eq!(
            list_strings(b.column_by_name("fl_mod_code_pts").unwrap(), 0),
            vec!["a", "b", "c", "d", "e"]
        );
        assert_eq!(
            list_i64(b.column_by_name("total_fl_bbframes_list").unwrap(), 0),
            vec![1, 2, 3, 4, 5]
        );
        // Stateless: nothing survives the call.
        assert!(stage.state.is_empty());
    }

    /// Two keys × three rows → two rows, each with three-element arrays.
    #[tokio::test]
    async fn test_batch_two_keys() {
        let stage = batch_stage(vec![], CollectShape::Columns, None);
        let schema = Arc::new(Schema::new(vec![
            Field::new("bsid", DataType::Utf8, false),
            Field::new("record_ts", DataType::Int64, false),
            Field::new("fl_code_pt", DataType::Utf8, true),
            Field::new("total_fl_bbframes", DataType::Int64, true),
            Field::new("total_fl_bbframes_delta", DataType::Int64, true),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(vec!["b1", "b1", "b1", "b2", "b2", "b2"])),
                Arc::new(Int64Array::from(vec![100i64, 100, 100, 100, 100, 100])),
                Arc::new(StringArray::from(vec!["a", "b", "c", "d", "e", "f"])),
                Arc::new(Int64Array::from(vec![1i64, 2, 3, 4, 5, 6])),
                Arc::new(Int64Array::from(vec![0i64; 6])),
            ],
        )
        .unwrap();

        let out = stage.process(StageBatch::new(batch, 1), &ctx()).await.unwrap();
        let b = &out[0].batch;
        assert_eq!(b.num_rows(), 2);
        let bsid = b.column_by_name("bsid").unwrap();
        let bsid = bsid.as_any().downcast_ref::<StringArray>().unwrap();
        assert_eq!((bsid.value(0), bsid.value(1)), ("b1", "b2"));
        assert_eq!(
            list_strings(b.column_by_name("fl_mod_code_pts").unwrap(), 0),
            vec!["a", "b", "c"]
        );
        assert_eq!(
            list_strings(b.column_by_name("fl_mod_code_pts").unwrap(), 1),
            vec!["d", "e", "f"]
        );
    }

    /// Output row order is first appearance, not map order. Asserted with three
    /// interleaved keys: `HashMap` iteration order is unspecified, and `bq_sink`
    /// numbers proto fields by column index, so nondeterminism misassigns data.
    #[tokio::test]
    async fn test_batch_first_appearance_order_with_interleaved_keys() {
        let stage = batch_stage(vec![], CollectShape::Columns, None);
        let schema = Arc::new(Schema::new(vec![
            Field::new("bsid", DataType::Utf8, false),
            Field::new("record_ts", DataType::Int64, false),
            Field::new("fl_code_pt", DataType::Utf8, true),
            Field::new("total_fl_bbframes", DataType::Int64, true),
            Field::new("total_fl_bbframes_delta", DataType::Int64, true),
        ]));
        // Appearance order: zulu, alpha, mike — deliberately not sorted, and
        // interleaved so a per-key grouping cannot accidentally preserve it.
        let keys = vec!["zulu", "alpha", "mike", "alpha", "zulu", "mike", "alpha"];
        let n = keys.len();
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(keys)),
                Arc::new(Int64Array::from(vec![100i64; n])),
                Arc::new(StringArray::from(vec!["x"; n])),
                Arc::new(Int64Array::from(vec![1i64; n])),
                Arc::new(Int64Array::from(vec![0i64; n])),
            ],
        )
        .unwrap();

        let out = stage.process(StageBatch::new(batch, 1), &ctx()).await.unwrap();
        let b = &out[0].batch;
        assert_eq!(b.num_rows(), 3);
        let bsid = b.column_by_name("bsid").unwrap();
        let bsid = bsid.as_any().downcast_ref::<StringArray>().unwrap();
        let got: Vec<&str> = (0..3).map(|i| bsid.value(i)).collect();
        assert_eq!(got, vec!["zulu", "alpha", "mike"]);
        // Counts follow the key, not the position.
        assert_eq!(list_i64(b.column_by_name("total_fl_bbframes_list").unwrap(), 0).len(), 2);
        assert_eq!(list_i64(b.column_by_name("total_fl_bbframes_list").unwrap(), 1).len(), 3);
        assert_eq!(list_i64(b.column_by_name("total_fl_bbframes_list").unwrap(), 2).len(), 2);
    }

    // ── carry ──

    /// A carried scalar lands as one value per emitted row, positioned between the
    /// key columns and the collected arrays.
    #[tokio::test]
    async fn test_carry_scalar_column_order_and_last_value_wins() {
        let stage = batch_stage(vec!["beam_id".into()], CollectShape::Columns, None);
        let schema = Arc::new(Schema::new(vec![
            Field::new("bsid", DataType::Utf8, false),
            Field::new("record_ts", DataType::Int64, false),
            Field::new("beam_id", DataType::Utf8, true),
            Field::new("fl_code_pt", DataType::Utf8, true),
            Field::new("total_fl_bbframes", DataType::Int64, true),
            Field::new("total_fl_bbframes_delta", DataType::Int64, true),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(vec!["b1", "b1"])),
                Arc::new(Int64Array::from(vec![100i64, 100])),
                // Same key, differing carry: last value wins.
                Arc::new(StringArray::from(vec!["b41", "b42"])),
                Arc::new(StringArray::from(vec!["a", "b"])),
                Arc::new(Int64Array::from(vec![1i64, 2])),
                Arc::new(Int64Array::from(vec![0i64, 0])),
            ],
        )
        .unwrap();

        let out = stage.process(StageBatch::new(batch, 1), &ctx()).await.unwrap();
        let b = &out[0].batch;
        assert_eq!(b.num_rows(), 1);
        // key → carry → collect.
        let schema = b.schema();
        let names: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
        assert_eq!(
            names,
            vec![
                "bsid",
                "record_ts",
                "beam_id",
                "fl_mod_code_pts",
                "total_fl_bbframes_list",
                "total_fl_bbframes_diffs",
            ]
        );
        let beam = b.column_by_name("beam_id").unwrap();
        assert_eq!(
            beam.as_any().downcast_ref::<StringArray>().unwrap().value(0),
            "b42"
        );
    }

    // ── shape: struct ──

    /// The golden case from the feature guide: one `smts.macd.metrics` message whose
    /// `fl_code_pt[]` holds two code points must land as FOUR columns, the last a
    /// single `ARRAY<STRUCT<..>>` — not three parallel arrays the reader has to zip.
    #[tokio::test]
    async fn test_struct_shape_golden_four_columns() {
        let stage = batch_stage(
            vec!["beam_id".into()],
            CollectShape::Struct,
            Some("fl_mod_info".into()),
        );
        let schema = Arc::new(Schema::new(vec![
            Field::new("bsid", DataType::Utf8, false),
            Field::new("record_ts", DataType::Int64, false),
            Field::new("beam_id", DataType::Utf8, true),
            Field::new("fl_code_pt", DataType::Utf8, true),
            Field::new("total_fl_bbframes", DataType::Int64, true),
            Field::new("total_fl_bbframes_delta", DataType::Int64, true),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(vec!["00a0bc01053c", "00a0bc01053c"])),
                Arc::new(Int64Array::from(vec![1678221300831i64, 1678221300831])),
                Arc::new(StringArray::from(vec!["b42", "b42"])),
                Arc::new(StringArray::from(vec!["flm-qpsk-2-3", "flm-qpsk-3-4"])),
                Arc::new(Int64Array::from(vec![254398138i64, 224919332])),
                Arc::new(Int64Array::from(vec![1203i64, 980])),
            ],
        )
        .unwrap();

        let out = stage.process(StageBatch::new(batch, 1), &ctx()).await.unwrap();
        let b = &out[0].batch;
        assert_eq!(b.num_rows(), 1);

        let schema = b.schema();
        let names: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
        assert_eq!(names, vec!["bsid", "record_ts", "beam_id", "fl_mod_info"]);

        // The collected column is List<Struct<..>>, and the item field is
        // non-nullable — a record element is always present.
        let col = b.column_by_name("fl_mod_info").unwrap();
        let item = match b.schema().field_with_name("fl_mod_info").unwrap().data_type() {
            DataType::List(f) => f.clone(),
            other => panic!("expected List, got {:?}", other),
        };
        assert!(!item.is_nullable());
        let sub = match item.data_type() {
            DataType::Struct(fs) => fs.clone(),
            other => panic!("expected Struct item, got {:?}", other),
        };
        let sub_names: Vec<&str> = sub.iter().map(|f| f.name().as_str()).collect();
        assert_eq!(
            sub_names,
            vec!["fl_mod_code_pts", "total_fl_bbframes_list", "total_fl_bbframes_diffs"]
        );

        let la = col.as_any().downcast_ref::<ListArray>().unwrap();
        let elems = la.value(0);
        let sa = elems.as_any().downcast_ref::<StructArray>().unwrap();
        assert_eq!(sa.len(), 2);
        let cp = sa.column(0).as_any().downcast_ref::<StringArray>().unwrap();
        let tot = sa.column(1).as_any().downcast_ref::<Int64Array>().unwrap();
        let dif = sa.column(2).as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!((cp.value(0), tot.value(0), dif.value(0)), ("flm-qpsk-2-3", 254398138, 1203));
        assert_eq!((cp.value(1), tot.value(1), dif.value(1)), ("flm-qpsk-3-4", 224919332, 980));
    }

    /// A null field inside a present record stays a present record with a null field
    /// — the property that makes `struct` immune to REPEATED null-skipping.
    #[tokio::test]
    async fn test_struct_shape_null_field_keeps_the_record() {
        let stage = batch_stage(vec![], CollectShape::Struct, Some("info".into()));
        let schema = Arc::new(Schema::new(vec![
            Field::new("bsid", DataType::Utf8, false),
            Field::new("record_ts", DataType::Int64, false),
            Field::new("fl_code_pt", DataType::Utf8, true),
            Field::new("total_fl_bbframes", DataType::Int64, true),
            Field::new("total_fl_bbframes_delta", DataType::Int64, true),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(vec!["b1", "b1", "b1"])),
                Arc::new(Int64Array::from(vec![1i64, 1, 1])),
                Arc::new(StringArray::from(vec![Some("a"), None, Some("c")])),
                Arc::new(Int64Array::from(vec![Some(1i64), Some(2), None])),
                Arc::new(Int64Array::from(vec![0i64, 0, 0])),
            ],
        )
        .unwrap();

        let out = stage.process(StageBatch::new(batch, 1), &ctx()).await.unwrap();
        let b = &out[0].batch;
        let col = b.column_by_name("info").unwrap();
        let la = col.as_any().downcast_ref::<ListArray>().unwrap();
        let elems = la.value(0);
        let sa = elems.as_any().downcast_ref::<StructArray>().unwrap();
        // Three records in, three records out — the nulls did not shorten the array.
        assert_eq!(sa.len(), 3);
        let cp = sa.column(0).as_any().downcast_ref::<StringArray>().unwrap();
        assert!(cp.is_null(1));
        let tot = sa.column(1).as_any().downcast_ref::<Int64Array>().unwrap();
        assert!(tot.is_null(2));
    }

    /// An empty batch produces no output at all (rather than a zero-row struct
    /// column, which `RecordBatch::try_new` would accept but BigQuery would not).
    #[tokio::test]
    async fn test_struct_shape_empty_batch() {
        let stage = batch_stage(vec![], CollectShape::Struct, Some("info".into()));
        let schema = Arc::new(Schema::new(vec![
            Field::new("bsid", DataType::Utf8, false),
            Field::new("record_ts", DataType::Int64, false),
            Field::new("fl_code_pt", DataType::Utf8, true),
            Field::new("total_fl_bbframes", DataType::Int64, true),
            Field::new("total_fl_bbframes_delta", DataType::Int64, true),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(Vec::<&str>::new())),
                Arc::new(Int64Array::from(Vec::<i64>::new())),
                Arc::new(StringArray::from(Vec::<&str>::new())),
                Arc::new(Int64Array::from(Vec::<i64>::new())),
                Arc::new(Int64Array::from(Vec::<i64>::new())),
            ],
        )
        .unwrap();
        let out = stage.process(StageBatch::new(batch, 1), &ctx()).await.unwrap();
        assert!(out.is_empty());
    }

    // ── duration parsing ──

    #[test]
    fn test_parse_duration() {
        assert_eq!(parse_duration_ms("300s").unwrap(), 300_000);
        assert_eq!(parse_duration_ms("5m").unwrap(), 300_000);
        assert_eq!(parse_duration_ms("1h").unwrap(), 3_600_000);
        assert_eq!(parse_duration_ms("500ms").unwrap(), 500);
        assert_eq!(parse_duration_ms("60").unwrap(), 60_000);
        assert!(parse_duration_ms("0s").is_err());
        assert!(parse_duration_ms("abc").is_err());
    }

    // ─── Full element-type coverage ──────────────────────────────────────────
    //
    // `CollectType` used to offer four types. `boolean` was rejected at config
    // parse, and the workaround — declaring the column `i64` — produced a list
    // of nulls, because the reader's downcast chain covered only Int64/Int32/
    // Float64. Same for every unsigned and narrow-integer source.
    //
    // These tests pin all sixteen element types the shard encoder can write.

    /// Build a one-key stage in `batch` mode over the given specs.
    fn typed_stage(specs: Vec<CollectSpec>) -> ArrayCollectStage {
        ArrayCollectStage {
            mode: CollectMode::Batch,
            key_columns: vec!["k".into()],
            carry_columns: vec![],
            specs,
            shape: CollectShape::Columns,
            output: None,
            emit_on: None,
            window_ms: 0,
            timestamp_field: None,
            max_items: None,
            state_ttl: 600,
            table: None,
            state: Arc::new(DashMap::new()),
        }
    }

    /// Element `DataType` of a `List` column in the emitted batch.
    fn elem_type_of(b: &RecordBatch, name: &str) -> DataType {
        match b.schema().field_with_name(name).unwrap().data_type() {
            DataType::List(f) => f.data_type().clone(),
            other => panic!("{name} is {other:?}, not a List"),
        }
    }

    /// Every declared element type must reach the output as that exact Arrow
    /// type, carrying its values — not as a list of nulls, and not degraded to
    /// the widest type it was buffered in.
    #[tokio::test]
    async fn test_every_element_type_produces_its_declared_arrow_type() {
        use CollectType::*;
        let all = [
            ("bool", Bool, DataType::Boolean),
            ("i8", I8, DataType::Int8),
            ("i16", I16, DataType::Int16),
            ("i32", I32, DataType::Int32),
            ("i64", I64, DataType::Int64),
            ("u8", U8, DataType::UInt8),
            ("u16", U16, DataType::UInt16),
            ("u32", U32, DataType::UInt32),
            ("u64", U64, DataType::UInt64),
            ("f32", F32, DataType::Float32),
            ("f64", F64, DataType::Float64),
            ("str", Str, DataType::Utf8),
            ("ts_s", TsS, DataType::Timestamp(TimeUnit::Second, Some("UTC".into()))),
            ("ts_ms", TsMs, DataType::Timestamp(TimeUnit::Millisecond, Some("UTC".into()))),
            ("ts_us", TsUs, DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()))),
            ("ts_ns", TsNs, DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into()))),
        ];

        // One Int64 source column feeds every numeric/timestamp type, so the test
        // also covers cross-width coercion; `bool` and `str` get native sources.
        let stage = typed_stage(
            all.iter()
                .map(|(n, t, _)| {
                    let src = match t {
                        Bool => "src_bool",
                        Str => "src_str",
                        _ => "src_num",
                    };
                    spec(src, &format!("{n}_list"), *t)
                })
                .collect(),
        );

        let schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Utf8, false),
            Field::new("src_num", DataType::Int64, true),
            Field::new("src_bool", DataType::Boolean, true),
            Field::new("src_str", DataType::Utf8, true),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(vec!["k1", "k1"])),
                Arc::new(Int64Array::from(vec![7i64, 9])),
                Arc::new(BooleanArray::from(vec![true, false])),
                Arc::new(StringArray::from(vec!["a", "b"])),
            ],
        )
        .unwrap();

        let out = stage.process(StageBatch::new(batch, 1), &ctx()).await.unwrap();
        let b = &out[0].batch;

        for (n, _, want) in &all {
            let col = format!("{n}_list");
            assert_eq!(&elem_type_of(b, &col), want, "{col} element type");
            let la = b.column_by_name(&col).unwrap().as_any().downcast_ref::<ListArray>().unwrap();
            let vals = la.value(0);
            assert_eq!(vals.len(), 2, "{col} must hold both collected values");
            assert_eq!(
                vals.null_count(),
                0,
                "{col} collected nulls — the source value was not readable as this type"
            );
        }
    }

    /// Boolean, unsigned and timestamp lists must survive the shard write, not
    /// just the Arrow batch. The merged-GCS list bug was invisible upstream of
    /// the encoder, so element types are worth pinning at the decoded shard.
    #[tokio::test]
    async fn test_new_element_types_survive_the_shard_round_trip() {
        use crate::sink::flex_encoder;
        use flex_format::encode::ColumnTypeSpec;
        use CollectType::*;

        let stage = typed_stage(vec![
            spec("src_bool", "flags", Bool),
            spec("src_num", "counts", U32),
            spec("src_num", "stamps", TsMs),
        ]);
        let schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Utf8, false),
            Field::new("src_num", DataType::Int64, true),
            Field::new("src_bool", DataType::Boolean, true),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(vec!["k1", "k1"])),
                Arc::new(Int64Array::from(vec![1_700_000_000_000i64, 1_700_000_060_000])),
                Arc::new(BooleanArray::from(vec![true, false])),
            ],
        )
        .unwrap();

        let emitted = &stage.process(StageBatch::new(batch, 1), &ctx()).await.unwrap()[0].batch;

        let declared: Vec<ColumnTypeSpec> = [
            ("k", "string"),
            ("flags", "list_boolean"),
            ("counts", "list_uint32"),
            ("stamps", "list_timestamp_ms"),
        ]
        .iter()
        .map(|(n, t)| ColumnTypeSpec {
            name: n.to_string(),
            col_type: t.to_string(),
            source: None,
        })
        .collect();

        let encoded = flex_encoder::encode_record_batch(emitted, Some(&declared)).unwrap();
        let names: Vec<String> =
            emitted.schema().fields().iter().map(|f| f.name().clone()).collect();
        let data = flex_format::mfb::read_mfb_base_with_names(&encoded, Some(&names)).unwrap();
        let rb = flex_format::mfb::mfb_to_record_batch(&data, 0, 0, None, 0, 1, None, None).unwrap();

        assert_eq!(elem_type_of(&rb, "flags"), DataType::Boolean);
        assert_eq!(elem_type_of(&rb, "counts"), DataType::UInt32);
        assert!(matches!(
            elem_type_of(&rb, "stamps"),
            DataType::Timestamp(TimeUnit::Millisecond, _)
        ));

        let flags = rb.column_by_name("flags").unwrap();
        let flags = flags.as_any().downcast_ref::<ListArray>().unwrap().value(0);
        let flags = flags.as_any().downcast_ref::<BooleanArray>().unwrap();
        assert!(flags.value(0) && !flags.value(1), "boolean values must survive the shard");
    }

    /// A boolean key column used to fall through `KeyScalar::read`'s downcast
    /// chain to `Str(None)`, which writes nothing into the composite key — so
    /// `true` and `false` merged into a single group and their arrays were
    /// concatenated. Two distinct keys must stay two rows.
    #[tokio::test]
    async fn test_boolean_key_column_does_not_collapse_groups() {
        let mut stage = typed_stage(vec![spec("v", "v_list", CollectType::I64)]);
        stage.key_columns = vec!["flag".into()];

        let schema = Arc::new(Schema::new(vec![
            Field::new("flag", DataType::Boolean, false),
            Field::new("v", DataType::Int64, true),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(BooleanArray::from(vec![true, false, true])),
                Arc::new(Int64Array::from(vec![1i64, 2, 3])),
            ],
        )
        .unwrap();

        let out = stage.process(StageBatch::new(batch, 1), &ctx()).await.unwrap();
        let b = &out[0].batch;
        assert_eq!(b.num_rows(), 2, "true and false are two groups, not one");

        let flags = b.column_by_name("flag").unwrap();
        assert_eq!(
            flags.data_type(),
            &DataType::Boolean,
            "the key column must keep its source type"
        );
        let flags = flags.as_any().downcast_ref::<BooleanArray>().unwrap();
        assert!(flags.value(0), "first-appearance order: true came first");
        assert_eq!(list_i64(b.column_by_name("v_list").unwrap(), 0), vec![1, 3]);
        assert_eq!(list_i64(b.column_by_name("v_list").unwrap(), 1), vec![2]);
    }

    /// A value too large for the declared width becomes null, not a wrapped
    /// value. `300 as u8` is `44`, which is indistinguishable from real data.
    #[tokio::test]
    async fn test_out_of_range_narrows_to_null_not_a_wrapped_value() {
        let stage = typed_stage(vec![spec("v", "v_list", CollectType::U8)]);
        let schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Utf8, false),
            Field::new("v", DataType::Int64, true),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(vec!["k1", "k1"])),
                Arc::new(Int64Array::from(vec![7i64, 300])),
            ],
        )
        .unwrap();

        let out = stage.process(StageBatch::new(batch, 1), &ctx()).await.unwrap();
        let col = out[0].batch.column_by_name("v_list").unwrap();
        let vals = col.as_any().downcast_ref::<ListArray>().unwrap().value(0);
        let vals = vals.as_any().downcast_ref::<UInt8Array>().unwrap();
        assert_eq!(vals.value(0), 7);
        assert!(vals.is_null(1), "300 does not fit in u8 — null, never 44");
    }

    /// Collecting a `Timestamp(Millisecond)` source as `timestamp_s` must rescale
    /// the ticks. Reinterpreting them would put milliseconds in a seconds column
    /// and shift every value by 1000×, with nothing to signal it.
    #[tokio::test]
    async fn test_timestamp_source_is_rescaled_to_the_declared_unit() {
        let stage = typed_stage(vec![spec("t", "t_list", CollectType::TsS)]);
        let schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Utf8, false),
            Field::new("t", DataType::Timestamp(TimeUnit::Millisecond, None), true),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(vec!["k1"])),
                Arc::new(TimestampMillisecondArray::from(vec![1_700_000_000_000i64])),
            ],
        )
        .unwrap();

        let out = stage.process(StageBatch::new(batch, 1), &ctx()).await.unwrap();
        let col = out[0].batch.column_by_name("t_list").unwrap();
        let vals = col.as_any().downcast_ref::<ListArray>().unwrap().value(0);
        let vals = vals.as_any().downcast_ref::<TimestampSecondArray>().unwrap();
        assert_eq!(vals.value(0), 1_700_000_000, "millis must be rescaled to seconds");
    }

    /// `u64` above `i64::MAX` is why unsigned values get their own buffer rather
    /// than riding along in the signed one.
    #[tokio::test]
    async fn test_u64_above_i64_max_survives() {
        let stage = typed_stage(vec![spec("v", "v_list", CollectType::U64)]);
        let big = u64::MAX - 1;
        let schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Utf8, false),
            Field::new("v", DataType::UInt64, true),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(vec!["k1"])),
                Arc::new(UInt64Array::from(vec![big])),
            ],
        )
        .unwrap();

        let out = stage.process(StageBatch::new(batch, 1), &ctx()).await.unwrap();
        let col = out[0].batch.column_by_name("v_list").unwrap();
        let vals = col.as_any().downcast_ref::<ListArray>().unwrap().value(0);
        let vals = vals.as_any().downcast_ref::<UInt64Array>().unwrap();
        assert_eq!(vals.value(0), big);
    }

    /// Every name the docs and pipelines use must parse, and an unknown one must
    /// still be rejected rather than silently defaulting.
    #[test]
    fn test_collect_type_names() {
        for (name, want) in [
            ("boolean", CollectType::Bool),
            ("bool", CollectType::Bool),
            ("uint32", CollectType::U32),
            ("u32", CollectType::U32),
            ("int8", CollectType::I8),
            ("float32", CollectType::F32),
            ("timestamp_ms", CollectType::TsMs),
            // Pre-existing spellings must keep working.
            ("string", CollectType::Str),
            ("int", CollectType::I64),
            ("double", CollectType::F64),
            ("i32", CollectType::I32),
        ] {
            assert_eq!(CollectType::from_str(name), Some(want), "{name}");
        }
        assert_eq!(CollectType::from_str("decimal"), None);
        assert_eq!(CollectType::from_str(""), None);
    }
}
