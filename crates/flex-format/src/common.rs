//! Shared constants, types, and helpers for *Flex formats.

use std::io::Read;
use flate2::read::GzDecoder;

pub fn gunzip(buf: &[u8]) -> anyhow::Result<Vec<u8>> {
    let mut decoder = GzDecoder::new(buf);
    let mut decompressed = Vec::new();
    decoder.read_to_end(&mut decompressed)?;
    Ok(decompressed)
}

/// Decompress a buffer ONLY if it has a gzip header (`0x1f 0x8b`).
/// SHD2 `.shard` files have per-column gzip but the file itself is NOT
/// gzipped — they start with raw `SHD2` magic. Legacy base files
/// (`.mfb.gz`, `.gfb.gz`, `.h3f.gz`) are full-file gzipped.
pub fn maybe_gunzip<'a>(buf: &'a [u8]) -> anyhow::Result<std::borrow::Cow<'a, [u8]>> {
    if buf.len() >= 2 && buf[0] == 0x1f && buf[1] == 0x8b {
        Ok(std::borrow::Cow::Owned(gunzip(buf)?))
    } else {
        Ok(std::borrow::Cow::Borrowed(buf))
    }
}

/// FNV-1a hash (32-bit). Used for column names and entity IDs.
pub fn fnv1a_hash(s: &str) -> u32 {
    let mut hash = 2166136261u32;
    for &byte in s.as_bytes() {
        hash ^= byte as u32;
        hash = hash.wrapping_mul(16777619u32);
    }
    hash
}

use std::sync::Arc;

use arrow::array::*;
use arrow::datatypes::DataType;
use byteorder::{LittleEndian, ByteOrder};

/// *Flex column type codes (shared across H3F, GFB, MFB).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum FlexType {
    Float32 = 1,
    Float64 = 2,
    Int32 = 3,
    Uint32 = 4,
    Boolean = 5,
    Enum16 = 6,
    Uint8 = 7,
    Int8 = 8,
    Uint16 = 9,
    Int16 = 0x0A,
    // Extended types (added for FlexStream encoders)
    Int64 = 0x0B,
    TimestampS = 0x0C,  // epoch seconds, stored as i64
    Uint64 = 0x0D,
    Enum32 = 14,
    DictListFloat16 = 15, // Dictionary of FixedSizeList(Float16)
    // ── Repeated (list/array) variants — GFB list parity with SHD3 ──
    ListInt8 = 0x20,
    ListInt16 = 0x21,
    ListInt32 = 0x22,
    ListInt64 = 0x23,
    ListUInt8 = 0x24,
    ListUInt16 = 0x25,
    ListUInt32 = 0x26,
    ListUInt64 = 0x27,
    ListFloat32 = 0x28,
    ListFloat64 = 0x29,
    ListBoolean = 0x2A,
    ListString = 0x2B,
    ListTimestampS = 0x2C,
    ListTimestampMs = 0x2D,
    ListTimestampUs = 0x2E,
    ListTimestampNs = 0x2F,
    // ── GeoArrow geometry variants ──
    Polygon = 0x30,
    MultiPolygon = 0x31,
    /// A `List<Struct<..>>` column, reassembled from shredded member columns.
    ///
    /// In-memory tag only — the member `Fields` travel in a sidecar
    /// (`MfbData::struct_fields`, `FlexBaseData::struct_fields`) so that
    /// `FlexType` stays `Copy`, which `is_list(self)` and 30-odd call sites
    /// depend on.
    ///
    /// `0xFF` is deliberately out of band rather than the next free code: this
    /// variant is absent from `from_u8`, so it can never be read from a shard,
    /// and the sentinel discriminant means an accidental `as u8` cannot
    /// impersonate a real type either. SHD3 stores struct columns as their
    /// shredded members plus a `struct_groups` header entry, never as a type
    /// code.
    ListStruct = 0xFF,
}

impl FlexType {
    pub fn from_u8(v: u8) -> Option<Self> {
        match v {
            1 => Some(Self::Float32),
            2 => Some(Self::Float64),
            3 => Some(Self::Int32),
            4 => Some(Self::Uint32),
            5 => Some(Self::Boolean),
            6 => Some(Self::Enum16),
            7 => Some(Self::Uint8),
            8 => Some(Self::Int8),
            9 => Some(Self::Uint16),
            0x0A => Some(Self::Int16),
            0x0B => Some(Self::Int64),
            0x0C => Some(Self::TimestampS),
            0x0D => Some(Self::Uint64),
            14 => Some(Self::Enum32),
            15 => Some(Self::DictListFloat16),
            0x20 => Some(Self::ListInt8),
            0x21 => Some(Self::ListInt16),
            0x22 => Some(Self::ListInt32),
            0x23 => Some(Self::ListInt64),
            0x24 => Some(Self::ListUInt8),
            0x25 => Some(Self::ListUInt16),
            0x26 => Some(Self::ListUInt32),
            0x27 => Some(Self::ListUInt64),
            0x28 => Some(Self::ListFloat32),
            0x29 => Some(Self::ListFloat64),
            0x2A => Some(Self::ListBoolean),
            0x2B => Some(Self::ListString),
            0x2C => Some(Self::ListTimestampS),
            0x2D => Some(Self::ListTimestampMs),
            0x2E => Some(Self::ListTimestampUs),
            0x2F => Some(Self::ListTimestampNs),
            0x30 => Some(Self::Polygon),
            0x31 => Some(Self::MultiPolygon),
            _ => None,
        }
    }

    pub fn from_type_str(s: &str) -> Self {
        match s.to_lowercase().as_str() {
            "float32" | "f32" => Self::Float32,
            "float64" | "f64" => Self::Float64,
            "int32" | "i32" => Self::Int32,
            "uint32" | "u32" => Self::Uint32,
            "boolean" | "bool" => Self::Boolean,
            "enum16" | "dict_str" | "dict_string" | "string" | "utf8" => Self::Enum16,
            "uint8" | "u8" => Self::Uint8,
            "int8" | "i8" => Self::Int8,
            "uint16" | "u16" => Self::Uint16,
            "int16" | "i16" => Self::Int16,
            "int64" | "i64" => Self::Int64,
            "timestamps" | "timestamp_s" => Self::TimestampS,
            "uint64" | "u64" => Self::Uint64,
            "enum32" | "dict_string32" | "enum_binary" => Self::Enum32,
            "dictlistfloat16" | "dict_list_float16" => Self::DictListFloat16,
            "list_int8" | "int8[]" | "i8[]" => Self::ListInt8,
            "list_int16" | "int16[]" | "i16[]" => Self::ListInt16,
            "list_int32" | "int32[]" | "i32[]" => Self::ListInt32,
            "list_int64" | "int64[]" | "i64[]" => Self::ListInt64,
            "list_uint8" | "uint8[]" | "u8[]" => Self::ListUInt8,
            "list_uint16" | "uint16[]" | "u16[]" => Self::ListUInt16,
            "list_uint32" | "uint32[]" | "u32[]" => Self::ListUInt32,
            "list_uint64" | "uint64[]" | "u64[]" => Self::ListUInt64,
            "list_float32" | "float32[]" | "f32[]" => Self::ListFloat32,
            "list_float64" | "float64[]" | "f64[]" => Self::ListFloat64,
            "list_boolean" | "list_bool" | "bool[]" => Self::ListBoolean,
            "list_string" | "string[]" | "utf8[]" => Self::ListString,
            "list_timestamp_s" => Self::ListTimestampS,
            "list_timestamp_ms" => Self::ListTimestampMs,
            "list_timestamp_us" => Self::ListTimestampUs,
            "list_timestamp_ns" => Self::ListTimestampNs,
            "polygon" => Self::Polygon,
            "multi_polygon" | "multipolygon" => Self::MultiPolygon,
            _ => {
                tracing::warn!("Unknown flex type string: '{}', defaulting to Float32", s);
                Self::Float32
            }
        }
    }

    /// Size of one element in bytes.
    pub fn byte_size(self) -> usize {
        match self {
            Self::Float32 | Self::Int32 | Self::Uint32 | Self::Enum32 | Self::DictListFloat16 => 4,
            Self::Float64 | Self::Int64 | Self::TimestampS | Self::Uint64 => 8,
            Self::Enum16 | Self::Uint16 | Self::Int16 => 2,
            Self::Uint8 | Self::Int8 => 1,
            Self::Boolean => 1,
            Self::ListInt8 | Self::ListInt16 | Self::ListInt32 | Self::ListInt64
            | Self::ListUInt8 | Self::ListUInt16 | Self::ListUInt32 | Self::ListUInt64
            | Self::ListFloat32 | Self::ListFloat64 | Self::ListBoolean | Self::ListString
            | Self::ListTimestampS | Self::ListTimestampMs | Self::ListTimestampUs | Self::ListTimestampNs
            | Self::Polygon | Self::MultiPolygon | Self::ListStruct => 0,
        }
    }

    /// Whether this type is a dictionary-encoded enum.
    pub fn is_enum(self) -> bool {
        matches!(self, Self::Enum16 | Self::Enum32 | Self::DictListFloat16)
    }

    /// Whether this type is a repeated/list column.
    pub fn is_list(self) -> bool {
        matches!(
            self,
            Self::ListInt8 | Self::ListInt16 | Self::ListInt32 | Self::ListInt64
                | Self::ListUInt8 | Self::ListUInt16 | Self::ListUInt32 | Self::ListUInt64
                | Self::ListFloat32 | Self::ListFloat64 | Self::ListBoolean | Self::ListString
                | Self::ListTimestampS | Self::ListTimestampMs | Self::ListTimestampUs | Self::ListTimestampNs
        )
    }

    /// True for the nested GeoArrow geometry variants.
    ///
    /// Deliberately not folded into [`Self::is_list`]: a flat list has a fixed
    /// element width and can be byte-sliced, geometry cannot. Callers meaning
    /// "variable-width, do not byte-slice" must test both.
    pub fn is_geometry(self) -> bool {
        matches!(self, Self::Polygon | Self::MultiPolygon)
    }
}

/// A column definition parsed from a *Flex schema section.
#[derive(Debug, Clone)]
pub struct ColumnDef {
    pub name: String,
    pub flex_type: FlexType,
    pub temporal: bool,
}

/// Decoded columnar data for a single column.
#[derive(Debug, Clone)]
pub enum ColumnData {
    Float32(Vec<f32>),
    Float64(Vec<f64>),
    Int32(Vec<i32>),
    Int64(Vec<i64>),
    Uint32(Vec<u32>),
    Uint8(Vec<u8>),
    Uint16(Vec<u16>),
    Int8(Vec<i8>),
    Int16(Vec<i16>),
    Boolean(Vec<bool>),
    Uint64(Vec<u64>),
}

/// MFB flag constants (MFB uses different flag positions than GFB).
#[allow(dead_code)]
pub const MFB_HAS_TEMPORAL: u16 = 0x01;
pub const MFB_HAS_DICTIONARY: u16 = 0x04;
pub const MFB_HAS_ENTITY_IDS: u16 = 0x08;

/// GFB v2 flag constants.
#[allow(dead_code)]
pub const GFB_HAS_TEMPORAL: u16 = 0x04;
pub const GFB_HAS_DICTIONARY: u16 = 0x10;
pub const GFB_GEOM_IS_TEMPORAL: u16 = 0x20;
pub const GFB_HAS_ALTITUDE: u16 = 0x40;
pub const GFB_HAS_ENTITY_IDS: u16 = 0x80;

// ═══════════════════════════════════════════════════════════
// Virtual epoch columns — shared across ALL Flex formats
// ═══════════════════════════════════════════════════════════

/// Standard virtual column names. Any field with these names is virtual
/// (derived at query time, never stored in shard data).
pub const VIRTUAL_COL_NAMES: &[&str] = &["_epoch", "_epoch_start", "_epoch_end"];

/// The schema fields for virtual epoch columns.
///
/// Identical across ALL formats (GFB, H3F, MFB):
///   _epoch      : UInt32
///   _epoch_start: Timestamp(Second, UTC)
///   _epoch_end  : Timestamp(Second, UTC)
///
/// These are ALWAYS the last 3 fields in any Flex schema.
pub fn virtual_epoch_schema_fields() -> Vec<arrow::datatypes::Field> {
    use arrow::datatypes::{DataType, Field, TimeUnit};
    vec![
        Field::new("_epoch", DataType::UInt32, false),
        Field::new("_epoch_start", DataType::Timestamp(TimeUnit::Second, Some("UTC".into())), false),
        Field::new("_epoch_end", DataType::Timestamp(TimeUnit::Second, Some("UTC".into())), false),
    ]
}

/// Create the virtual epoch Arrow arrays for ANY Flex format.
/// Returns [_epoch, _epoch_start, _epoch_end] arrays.
///
/// All formats use the same types:
///   _epoch      : UInt32Array
///   _epoch_start: TimestampSecondArray (UTC)
///   _epoch_end  : TimestampSecondArray (UTC)
pub fn virtual_epoch_arrays(
    epoch: u32,
    row_count: usize,
    start_timestamp: u64,
    epoch_interval: u64,
) -> Vec<Arc<dyn Array>> {
    use arrow::array::{UInt32Array, TimestampSecondArray};
    let ts_start = (start_timestamp + (epoch as u64) * epoch_interval) as i64;
    let ts_end = ts_start + epoch_interval as i64;
    vec![
        Arc::new(UInt32Array::from(vec![epoch; row_count])),
        Arc::new(TimestampSecondArray::from(vec![ts_start; row_count]).with_timezone("UTC")),
        Arc::new(TimestampSecondArray::from(vec![ts_end; row_count]).with_timezone("UTC")),
    ]
}

/// Convert a FlexType to Arrow DataType.
///
/// Inject temporal columns from manifest column definitions into a schema.
///
/// Shared across all *Flex formats (GFB, MFB, H3F). Each format passes a
/// `skip_names` set of column names to exclude (e.g. GFB skips geometry names,
/// H3F skips "h3_cell_id").
///
/// Columns are added to `schema` only if:
/// 1. They are temporal (`temporal == true`)
/// 2. Their name is not in `skip_names`
/// 3. They don't already exist in `schema`
pub fn inject_temporal_columns(
    schema: &mut Vec<ColumnDef>,
    columns: &[(String, String, bool)],
    skip_names: &[&str],
) {
    for (name, type_str, temporal) in columns {
        if !*temporal { continue; }
        if skip_names.contains(&name.as_str()) { continue; }
        if schema.iter().any(|c| &c.name == name) { continue; }
        schema.push(ColumnDef {
            name: name.clone(),
            flex_type: FlexType::from_type_str(type_str),
            temporal: true,
        });
    }
}

/// Build Arrow schema fields for static + temporal columns from a ColumnDef schema.
///
/// Shared across all *Flex formats. Each format prepends its own identity fields
/// (e.g. `_entity_id`, `h3_cell_id`, `longitude`/`latitude`) before calling this.
///
/// The returned fields follow the standard order:
/// 1. Static columns (temporal == false), skipping `skip_names` and `entity_key`
/// 2. Temporal columns (temporal == true)
/// 3. Virtual epoch columns (_epoch, _epoch_start, _epoch_end)
///
/// `entity_key_name` is excluded from static columns because it's handled
/// separately as an identity field by the format.
pub fn flex_schema_to_arrow_fields(
    schema: &[ColumnDef],
    entity_key_name: Option<&str>,
    skip_names: &[&str],
) -> Vec<arrow::datatypes::Field> {
    let empty = std::collections::HashMap::new();
    flex_schema_to_arrow_fields_with_structs(schema, entity_key_name, skip_names, &empty)
}

/// As [`flex_schema_to_arrow_fields`], but resolves `FlexType::ListStruct`
/// columns from `struct_fields`, keyed by logical column name.
///
/// Separate from the three-argument form so that every existing caller keeps
/// its exact behaviour: with an empty map this is the original function.
pub fn flex_schema_to_arrow_fields_with_structs(
    schema: &[ColumnDef],
    entity_key_name: Option<&str>,
    skip_names: &[&str],
    struct_fields: &std::collections::HashMap<String, arrow::datatypes::Fields>,
) -> Vec<arrow::datatypes::Field> {
    use arrow::datatypes::Field;

    let dt_for = |col: &ColumnDef| -> DataType {
        if col.flex_type == FlexType::ListStruct {
            if let Some(fields) = struct_fields.get(&col.name) {
                return DataType::List(Arc::new(Field::new(
                    "item",
                    DataType::Struct(fields.clone()),
                    false,
                )));
            }
        }
        arrow_data_type(col.flex_type)
    };

    let mut fields = Vec::new();

    // Static columns
    for col in schema {
        if col.temporal { continue; }
        if let Some(ek) = entity_key_name {
            if col.name == ek { continue; }
        }
        if skip_names.contains(&col.name.as_str()) { continue; }
        fields.push(Field::new(&col.name, dt_for(col), true));
    }

    // Temporal columns
    for col in schema {
        if !col.temporal { continue; }
        fields.push(Field::new(&col.name, dt_for(col), true));
    }

    // Virtual epoch columns — ALWAYS LAST 3
    fields.extend(virtual_epoch_schema_fields());

    fields
}

/// Convert a FlexType to Arrow DataType.
pub fn arrow_data_type(ft: FlexType) -> DataType {
    match ft {
        FlexType::ListInt8 => DataType::List(Arc::new(arrow::datatypes::Field::new("item", DataType::Int8, true))),
        FlexType::ListInt16 => DataType::List(Arc::new(arrow::datatypes::Field::new("item", DataType::Int16, true))),
        FlexType::ListInt32 => DataType::List(Arc::new(arrow::datatypes::Field::new("item", DataType::Int32, true))),
        FlexType::ListInt64 => DataType::List(Arc::new(arrow::datatypes::Field::new("item", DataType::Int64, true))),
        FlexType::ListUInt8 => DataType::List(Arc::new(arrow::datatypes::Field::new("item", DataType::UInt8, true))),
        FlexType::ListUInt16 => DataType::List(Arc::new(arrow::datatypes::Field::new("item", DataType::UInt16, true))),
        FlexType::ListUInt32 => DataType::List(Arc::new(arrow::datatypes::Field::new("item", DataType::UInt32, true))),
        FlexType::ListUInt64 => DataType::List(Arc::new(arrow::datatypes::Field::new("item", DataType::UInt64, true))),
        FlexType::ListFloat32 => DataType::List(Arc::new(arrow::datatypes::Field::new("item", DataType::Float32, true))),
        FlexType::ListFloat64 => DataType::List(Arc::new(arrow::datatypes::Field::new("item", DataType::Float64, true))),
        FlexType::ListBoolean => DataType::List(Arc::new(arrow::datatypes::Field::new("item", DataType::Boolean, true))),
        FlexType::ListString => DataType::List(Arc::new(arrow::datatypes::Field::new("item", DataType::Utf8, true))),
        FlexType::ListTimestampS => DataType::List(Arc::new(arrow::datatypes::Field::new("item", DataType::Timestamp(arrow::datatypes::TimeUnit::Second, Some("UTC".into())), true))),
        FlexType::ListTimestampMs => DataType::List(Arc::new(arrow::datatypes::Field::new("item", DataType::Timestamp(arrow::datatypes::TimeUnit::Millisecond, Some("UTC".into())), true))),
        FlexType::ListTimestampUs => DataType::List(Arc::new(arrow::datatypes::Field::new("item", DataType::Timestamp(arrow::datatypes::TimeUnit::Microsecond, Some("UTC".into())), true))),
        FlexType::ListTimestampNs => DataType::List(Arc::new(arrow::datatypes::Field::new("item", DataType::Timestamp(arrow::datatypes::TimeUnit::Nanosecond, Some("UTC".into())), true))),
        // A struct column's real type cannot be derived from the tag alone —
        // the member Fields live in a sidecar. Null is a deliberately loud
        // sentinel: RecordBatch::try_new rejects it, so a caller that skipped
        // flex_schema_to_arrow_fields_with_structs fails immediately rather
        // than serving a plausible-looking wrong type.
        FlexType::ListStruct => DataType::Null,
        FlexType::Float32 => DataType::Float32,
        FlexType::Float64 => DataType::Float64,
        FlexType::Int32 => DataType::Int32,
        FlexType::Int64 => DataType::Int64,
        FlexType::Uint64 => DataType::UInt64,
        FlexType::Uint32 => DataType::UInt32,
        FlexType::Uint8 => DataType::UInt8,
        FlexType::Int8 => DataType::Int8,
        FlexType::Uint16 => DataType::UInt16,
        FlexType::Int16 => DataType::Int16,
        FlexType::Boolean => DataType::Boolean,
        FlexType::Enum16 => DataType::Dictionary(Box::new(DataType::UInt16), Box::new(DataType::Utf8)),
        FlexType::Enum32 => DataType::Dictionary(Box::new(DataType::UInt32), Box::new(DataType::Utf8)),
        FlexType::DictListFloat16 => DataType::Dictionary(Box::new(DataType::UInt32), Box::new(DataType::FixedSizeList(Arc::new(arrow::datatypes::Field::new("item", DataType::Float16, true)), 384))),
        FlexType::TimestampS => DataType::Timestamp(arrow::datatypes::TimeUnit::Second, Some("UTC".into())),
        // Built in `geometry.rs` and nowhere else — a divergent child field name
        // here would silently empty the column in the provider reconcile path.
        FlexType::Polygon => crate::geometry::polygon_arrow_type(),
        FlexType::MultiPolygon => crate::geometry::multi_polygon_arrow_type(),
    }
}

/// **THE SINGLE PATH** for harmonizing an Arrow array to a declared DataType.
///
/// Every encoder, decoder, and provider MUST use this function when an array's
/// type might not match the expected type. This handles:
///
/// 1. **No-op** — types already match
/// 2. **Timestamp timezone re-label** — `Timestamp(Second, None)` → `Timestamp(Second, Some("UTC"))`
///    (Avro produces no-tz timestamps, but manifests declare UTC)
/// 3. **Arrow compute::cast** — numeric widening/narrowing (e.g., Float64 → Float32)
/// 4. **String→numeric parsing** — Avro edge cases where strings arrive for numeric columns
///
/// Returns the harmonized array, or an error if the cast is impossible.
pub fn harmonize_array(
    array: &Arc<dyn Array>,
    target: &DataType,
) -> anyhow::Result<Arc<dyn Array>> {
    let actual = array.data_type();

    // 1. Exact match — fast path
    if actual == target {
        return Ok(Arc::clone(array));
    }

    // 2. Timestamp timezone re-label (same time unit, different tz metadata)
    if let (DataType::Timestamp(src_unit, _), DataType::Timestamp(tgt_unit, _)) = (actual, target) {
        if src_unit == tgt_unit {
            let data = array.to_data().into_builder()
                .data_type(target.clone())
                .build()?;
            return Ok(arrow::array::make_array(data));
        }
    }

    // 3. String→Dictionary encoding or numeric fallback
    if matches!(actual, DataType::Utf8 | DataType::LargeUtf8) {
        if matches!(target, DataType::Dictionary(_, _)) {
            return arrow::compute::cast(array.as_ref(), target)
                .map_err(|e| anyhow::anyhow!("String to Dictionary cast failed: {}", e));
        }

        if let Some(str_arr) = array.as_any().downcast_ref::<StringArray>() {
            return string_to_target(str_arr, target);
        }
    }

    // 4. Dictionary→Dictionary — re-encode with different index type.
    //    Required when a shard stores DictString32 (UInt32 indices) but the
    //    manifest/FlexSchema declares "string" which maps to UInt16 indices.
    //    Arrow compute::cast handles all Dictionary→Dictionary conversions natively.
    if matches!(actual, DataType::Dictionary(_, _)) && matches!(target, DataType::Dictionary(_, _)) {
        return arrow::compute::cast(array.as_ref(), target)
            .map_err(|e| anyhow::anyhow!("Dictionary→Dictionary cast failed: {}", e));
    }

    // 5. General Arrow compute cast fallback — handles widening/narrowing and
    //    other type pairs supported natively (Int32→Int64, UInt32→Float32, etc.).
    if let Ok(cast_arr) = arrow::compute::cast(array.as_ref(), target) {
        return Ok(cast_arr);
    }

    anyhow::bail!(
        "harmonize_array: no cast path {:?} → {:?}",
        actual, target
    )
}

/// Manual string→target conversion for Avro edge cases.
fn string_to_target(arr: &StringArray, target: &DataType) -> anyhow::Result<Arc<dyn Array>> {
    let len = arr.len();
    macro_rules! parse_col {
        ($rust_type:ty, $arr_type:ty) => {{
            let v: Vec<Option<$rust_type>> = (0..len).map(|i| {
                if arr.is_null(i) { None }
                else { arr.value(i).trim().parse::<$rust_type>().ok() }
            }).collect();
            Ok(Arc::new(<$arr_type>::from(v)) as Arc<dyn Array>)
        }};
    }
    match target {
        DataType::Int32 => parse_col!(i32, Int32Array),
        DataType::Int64 => parse_col!(i64, Int64Array),
        DataType::UInt32 => parse_col!(u32, UInt32Array),
        DataType::UInt64 => parse_col!(u64, UInt64Array),
        DataType::Float32 => parse_col!(f32, Float32Array),
        DataType::Float64 => parse_col!(f64, Float64Array),
        _ => anyhow::bail!("No string→{:?} conversion available", target),
    }
}

/// Defense-in-depth: harmonize all arrays to match the target schema.
/// Called before RecordBatch::try_new to prevent panics from type mismatches.
/// Delegates to `harmonize_array` for each column.
pub fn reconcile_batch_types(arrays: &mut [Arc<dyn Array>], schema: &arrow::datatypes::Schema) {
    for i in 0..arrays.len().min(schema.fields().len()) {
        let expected = schema.field(i).data_type();
        if arrays[i].data_type() != expected {
            match harmonize_array(&arrays[i], expected) {
                Ok(harmonized) => {
                    tracing::debug!(
                        col = i, name = schema.field(i).name().as_str(),
                        from = ?arrays[i].data_type(), to = ?expected,
                        "Harmonized batch column type to match schema"
                    );
                    arrays[i] = harmonized;
                }
                Err(e) => {
                    tracing::warn!(
                        col = i, name = schema.field(i).name().as_str(),
                        from = ?arrays[i].data_type(), to = ?expected, error = %e,
                        "Failed to harmonize batch column type"
                    );
                }
            }
        }
    }
}

/// Resolve a column name from its hash using provided candidates or a default.
pub fn resolve_column_name(hash: u32, candidates: Option<&[String]>, default: String) -> String {
    if let Some(names) = candidates {
        for name in names {
            if fnv1a_hash(name) == hash {
                return name.clone();
            }
        }
    }
    default
}

/// Convert column data to Arrow array (single allocation, no per-epoch overhead).
/// Simple version without type context — use `column_data_slice_to_arrow` when
/// FlexType information is available (e.g. for TimestampS / Enum resolution).
pub fn column_data_to_arrow(col: &ColumnData) -> Arc<dyn Array> {
    match col {
        ColumnData::Float32(v) => Arc::new(Float32Array::from_iter_values(v.iter().copied())),
        ColumnData::Float64(v) => Arc::new(Float64Array::from_iter_values(v.iter().copied())),
        ColumnData::Int32(v) => Arc::new(Int32Array::from_iter_values(v.iter().copied())),
        ColumnData::Int64(v) => Arc::new(Int64Array::from_iter_values(v.iter().copied())),
        ColumnData::Uint32(v) => Arc::new(UInt32Array::from_iter_values(v.iter().copied())),
        ColumnData::Uint8(v) => Arc::new(UInt8Array::from_iter_values(v.iter().copied())),
        ColumnData::Uint16(v) => Arc::new(UInt16Array::from_iter_values(v.iter().copied())),
        ColumnData::Int8(v) => Arc::new(Int8Array::from_iter_values(v.iter().copied())),
        ColumnData::Int16(v) => Arc::new(Int16Array::from_iter_values(v.iter().copied())),
        ColumnData::Boolean(v) => Arc::new(BooleanArray::from(v.clone())),
        ColumnData::Uint64(v) => Arc::new(UInt64Array::from_iter_values(v.iter().copied())),
    }
}

/// Convert raw bytes from a shard into an Arrow array for a temporal column.
/// **CENTRALIZED**: Handles all *Flex types and fixes TimestampS bug.
pub fn column_bytes_to_arrow(bytes: &[u8], flex_type: &FlexType, count: usize, dictionary: &[String]) -> Arc<dyn Array> {
    match flex_type {
        FlexType::DictListFloat16 => unimplemented!("DictListFloat16 from bytes"),
        // Struct columns are never byte-sliced: they arrive already regrouped
        // from their member list columns (see `struct_group::regroup_structs`).
        FlexType::ListStruct => unimplemented!("ListStruct from bytes"),
        FlexType::Float32 => {
            let n = count.min(bytes.len() / 4);
            let mut v = vec![0.0f32; n];
            LittleEndian::read_f32_into(&bytes[..n * 4], &mut v);
            Arc::new(Float32Array::from(v))
        }
        FlexType::Float64 => {
            let n = count.min(bytes.len() / 8);
            let mut v = vec![0.0f64; n];
            LittleEndian::read_f64_into(&bytes[..n * 8], &mut v);
            Arc::new(Float64Array::from(v))
        }
        FlexType::Int32 => {
            let n = count.min(bytes.len() / 4);
            let mut v = vec![0i32; n];
            LittleEndian::read_i32_into(&bytes[..n * 4], &mut v);
            Arc::new(Int32Array::from(v))
        }
        FlexType::Uint32 => {
            let n = count.min(bytes.len() / 4);
            let mut v = vec![0u32; n];
            LittleEndian::read_u32_into(&bytes[..n * 4], &mut v);
            Arc::new(UInt32Array::from(v))
        }
        FlexType::Enum16 => {
            let n = count.min(bytes.len() / 2);
            let mut v = vec![0u16; n];
            LittleEndian::read_u16_into(&bytes[..n * 2], &mut v);
            let mut dict_vals = dictionary.to_vec();
            if dict_vals.is_empty() { dict_vals.push(String::new()); }
            for idx in v.iter_mut() {
                if (*idx as usize) >= dict_vals.len() { *idx = 0; }
            }
            let dict = StringArray::from(dict_vals);
            let indices = UInt16Array::from(v);
            Arc::new(arrow::array::DictionaryArray::<arrow::datatypes::UInt16Type>::try_new(indices, Arc::new(dict)).unwrap())
        }
        FlexType::Uint8 => {
            let n = count.min(bytes.len());
            Arc::new(UInt8Array::from(bytes[..n].to_vec()))
        }
        FlexType::Int8 => {
            let n = count.min(bytes.len());
            // Safe transmute via arrow conversion
            let v: Vec<i8> = bytes[..n].iter().map(|&b| b as i8).collect();
            Arc::new(Int8Array::from(v))
        }
        FlexType::Uint16 => {
            let n = count.min(bytes.len() / 2);
            let mut v = vec![0u16; n];
            LittleEndian::read_u16_into(&bytes[..n * 2], &mut v);
            Arc::new(UInt16Array::from(v))
        }
        FlexType::Int16 => {
            let n = count.min(bytes.len() / 2);
            let mut v = vec![0i16; n];
            LittleEndian::read_i16_into(&bytes[..n * 2], &mut v);
            Arc::new(Int16Array::from(v))
        }
        FlexType::Boolean => {
            // SHD2 v2 bit-packed format (1 bit per bool, rounded up to bytes)
            let byte_count = (count + 7) / 8;
            let n = byte_count.min(bytes.len());
            let mut v = Vec::with_capacity(count);
            for i in 0..count {
                let byte_idx = i / 8;
                if byte_idx < n {
                    let bit_idx = i % 8;
                    v.push((bytes[byte_idx] & (1 << bit_idx)) != 0);
                } else {
                    v.push(false);
                }
            }
            Arc::new(BooleanArray::from(v))
        }
        FlexType::Int64 | FlexType::Uint64 => {
            let n = count.min(bytes.len() / 8);
            let mut v = vec![0i64; n];
            LittleEndian::read_i64_into(&bytes[..n * 8], &mut v);
            Arc::new(Int64Array::from(v))
        }
        FlexType::TimestampS => {
            let n = count.min(bytes.len() / 8);
            let mut v = vec![0i64; n];
            LittleEndian::read_i64_into(&bytes[..n * 8], &mut v);
            Arc::new(TimestampSecondArray::from(v).with_timezone("UTC"))
        }
        FlexType::Enum32 => {
            // Per-column dictionary with u32 indices (>65k terms)
            let n = count.min(bytes.len() / 4);
            let mut v = vec![0u32; n];
            LittleEndian::read_u32_into(&bytes[..n * 4], &mut v);
            let mut dict_vals = dictionary.to_vec();
            if dict_vals.is_empty() { dict_vals.push(String::new()); }
            for idx in v.iter_mut() {
                if (*idx as usize) >= dict_vals.len() { *idx = 0; }
            }
            let dict = StringArray::from(dict_vals);
            let indices = UInt32Array::from(v);
            Arc::new(arrow::array::DictionaryArray::<arrow::datatypes::UInt32Type>::try_new(indices, Arc::new(dict)).unwrap())
        }
        FlexType::ListInt8 | FlexType::ListInt16 | FlexType::ListInt32 | FlexType::ListInt64
        | FlexType::ListUInt8 | FlexType::ListUInt16 | FlexType::ListUInt32 | FlexType::ListUInt64
        | FlexType::ListFloat32 | FlexType::ListFloat64 | FlexType::ListBoolean | FlexType::ListString
        | FlexType::ListTimestampS | FlexType::ListTimestampMs | FlexType::ListTimestampUs | FlexType::ListTimestampNs
        | FlexType::Polygon | FlexType::MultiPolygon
            => unimplemented!("list and geometry types are not decoded via the byte-slice path (column_bytes_to_arrow)"),
    }
}

/// Create a zero-filled Arrow array of the appropriate type.
/// **CENTRALIZED**: Handles all *Flex types and fixes TimestampS bug.
pub fn zero_array(flex_type: &FlexType, count: usize) -> Arc<dyn Array> {
    match flex_type {
        FlexType::DictListFloat16 => unimplemented!("DictListFloat16 zero_array"),
        // arrow_data_type returns Null for this tag, so build the zero array
        // directly rather than inheriting the sentinel.
        FlexType::ListStruct => arrow::array::new_null_array(&DataType::Null, count),
        FlexType::Float32 => Arc::new(Float32Array::from(vec![0.0f32; count])),
        FlexType::Float64 => Arc::new(Float64Array::from(vec![0.0f64; count])),
        FlexType::Int32 => Arc::new(Int32Array::from(vec![0i32; count])),
        FlexType::Uint32 => Arc::new(UInt32Array::from(vec![0u32; count])),
        FlexType::Enum16 => {
            let dict = StringArray::from(vec![""]);
            let indices = UInt16Array::from(vec![0u16; count]);
            Arc::new(arrow::array::DictionaryArray::<arrow::datatypes::UInt16Type>::try_new(indices, Arc::new(dict)).unwrap())
        }
        FlexType::Uint8 => Arc::new(UInt8Array::from(vec![0u8; count])),
        FlexType::Int8 => Arc::new(Int8Array::from(vec![0i8; count])),
        FlexType::Uint16 => Arc::new(UInt16Array::from(vec![0u16; count])),
        FlexType::Int16 => Arc::new(Int16Array::from(vec![0i16; count])),
        FlexType::Boolean => Arc::new(BooleanArray::from(vec![false; count])),
        FlexType::Int64 | FlexType::Uint64 => Arc::new(Int64Array::from(vec![0i64; count])),
        FlexType::TimestampS => Arc::new(TimestampSecondArray::from(vec![0i64; count]).with_timezone("UTC")),
        FlexType::Enum32 => {
            let dict = StringArray::from(vec![""]);
            let indices = UInt32Array::from(vec![0u32; count]);
            Arc::new(arrow::array::DictionaryArray::<arrow::datatypes::UInt32Type>::try_new(indices, Arc::new(dict)).unwrap())
        }
        FlexType::ListInt8 | FlexType::ListInt16 | FlexType::ListInt32 | FlexType::ListInt64
        | FlexType::ListUInt8 | FlexType::ListUInt16 | FlexType::ListUInt32 | FlexType::ListUInt64
        | FlexType::ListFloat32 | FlexType::ListFloat64 | FlexType::ListBoolean | FlexType::ListString
        | FlexType::ListTimestampS | FlexType::ListTimestampMs | FlexType::ListTimestampUs | FlexType::ListTimestampNs
            => arrow::array::new_null_array(&arrow_data_type(*flex_type), count),
        FlexType::Polygon | FlexType::MultiPolygon
            => arrow::array::new_null_array(&arrow_data_type(*flex_type), count),
    }
}

/// Centralized column data slice → Arrow array conversion.
///
/// **THIS IS THE SINGLE SOURCE OF TRUTH** for converting ColumnData to Arrow arrays.
/// All format decoders (GFB, MFB, H3F) should call this function instead of
/// implementing their own match blocks.
///
/// Handles:
/// - `FlexType::TimestampS` → `TimestampSecondArray` (not `Int64Array`)
/// - `FlexType::Enum16/Enum8/Enum32` → `StringArray` via dictionary lookup
/// - All other types → matching Arrow primitive arrays
pub fn column_data_slice_to_arrow(
    col_data: &ColumnData,
    start: usize,
    end: usize,
    col_def: Option<&ColumnDef>,
    dictionary: &[String],
) -> Arc<dyn Array> {
    match col_data {
        ColumnData::Float32(v) => {
            if start < v.len() {
                let end = end.min(v.len());
                Arc::new(Float32Array::from(v[start..end].to_vec()))
            } else {
                zero_array(&col_def.unwrap().flex_type, end - start)
            }
        }
        ColumnData::Float64(v) => {
            if start < v.len() {
                let end = end.min(v.len());
                Arc::new(Float64Array::from(v[start..end].to_vec()))
            } else {
                zero_array(&col_def.unwrap().flex_type, end - start)
            }
        }
        ColumnData::Int32(v) => {
            if start < v.len() {
                let end = end.min(v.len());
                Arc::new(Int32Array::from(v[start..end].to_vec()))
            } else {
                zero_array(&col_def.unwrap().flex_type, end - start)
            }
        }
        ColumnData::Uint32(v) => {
            if start < v.len() {
                let end = end.min(v.len());
                Arc::new(UInt32Array::from(v[start..end].to_vec()))
            } else {
                zero_array(&col_def.unwrap().flex_type, end - start)
            }
        }
        ColumnData::Uint16(v) => {
            if start < v.len() {
                let end = end.min(v.len());
                if col_def.map_or(false, |c| c.flex_type.is_enum()) {
                    let mut dict_vals = dictionary.to_vec();
                    if dict_vals.is_empty() { dict_vals.push(String::new()); }
                    let mut indices = v[start..end].to_vec();
                    for idx in indices.iter_mut() {
                        if (*idx as usize) >= dict_vals.len() { *idx = 0; }
                    }
                    let dict = StringArray::from(dict_vals);
                    let indices_arr = UInt16Array::from(indices);
                    Arc::new(arrow::array::DictionaryArray::<arrow::datatypes::UInt16Type>::try_new(indices_arr, Arc::new(dict)).unwrap())
                } else {
                    Arc::new(UInt16Array::from(v[start..end].to_vec()))
                }
            } else {
                zero_array(&col_def.unwrap().flex_type, end - start)
            }
        }
        ColumnData::Uint8(v) => {
            if start < v.len() {
                let end = end.min(v.len());
                Arc::new(UInt8Array::from(v[start..end].to_vec()))
            } else {
                zero_array(&col_def.unwrap().flex_type, end - start)
            }
        }
        ColumnData::Int8(v) => {
            if start < v.len() {
                let end = end.min(v.len());
                Arc::new(Int8Array::from(v[start..end].to_vec()))
            } else {
                zero_array(&col_def.unwrap().flex_type, end - start)
            }
        }
        ColumnData::Int16(v) => {
            if start < v.len() {
                let end = end.min(v.len());
                Arc::new(Int16Array::from(v[start..end].to_vec()))
            } else {
                zero_array(&col_def.unwrap().flex_type, end - start)
            }
        }
        ColumnData::Boolean(v) => {
            if start < v.len() {
                let end = end.min(v.len());
                Arc::new(BooleanArray::from(v[start..end].to_vec()))
            } else {
                zero_array(&col_def.unwrap().flex_type, end - start)
            }
        }
        ColumnData::Uint64(v) => {
            if start < v.len() {
                let end = end.min(v.len());
                Arc::new(UInt64Array::from(v[start..end].to_vec()))
            } else {
                zero_array(&col_def.unwrap().flex_type, end - start)
            }
        }
        ColumnData::Int64(v) => {
            if start < v.len() {
                let end = end.min(v.len());
                if col_def.map_or(false, |c| c.flex_type == FlexType::TimestampS) {
                    Arc::new(arrow::array::TimestampSecondArray::from(v[start..end].to_vec()).with_timezone("UTC"))
                } else {
                    Arc::new(Int64Array::from(v[start..end].to_vec()))
                }
            } else {
                zero_array(&col_def.unwrap().flex_type, end - start)
            }
        }
    }
}

/// Build a pre-materialized Arrow array for a static column, resolving
/// dictionary enums to strings. Called once at load time — the returned
/// `Arc` is shared across all epochs (zero per-epoch allocation).
pub fn prebuild_static_array(
    col_def: &ColumnDef,
    col_data: &ColumnData,
    dictionary: &[String],
) -> Arc<dyn Array> {
    column_data_slice_to_arrow(col_data, 0, col_data.len(), Some(col_def), dictionary)
}

impl ColumnData {
    /// Number of elements in this column.
    pub fn len(&self) -> usize {
        match self {
            ColumnData::Float32(v) => v.len(),
            ColumnData::Float64(v) => v.len(),
            ColumnData::Int32(v) => v.len(),
            ColumnData::Int64(v) => v.len(),
            ColumnData::Uint32(v) => v.len(),
            ColumnData::Uint8(v) => v.len(),
            ColumnData::Uint16(v) => v.len(),
            ColumnData::Int8(v) => v.len(),
            ColumnData::Int16(v) => v.len(),
            ColumnData::Boolean(v) => v.len(),
            ColumnData::Uint64(v) => v.len(),
        }
    }
}

/// Read `count` elements of the given type from a cursor.
/// Uses bulk reads for performance — reads the entire column in one memcpy.
pub fn read_column_data(
    cursor: &mut std::io::Cursor<&[u8]>,
    flex_type: FlexType,
    count: usize,
) -> anyhow::Result<ColumnData> {
    let (data, _) = read_column_data_v2(cursor, flex_type, count)?;
    Ok(data)
}

/// Enhanced version of read_column_data for SHD2/v2 formats.
/// Supports inline dictionaries for Enum16 (DICT_STR) columns.
pub fn read_column_data_v2(
    cursor: &mut std::io::Cursor<&[u8]>,
    flex_type: FlexType,
    count: usize,
) -> anyhow::Result<(ColumnData, Option<Vec<String>>)> {
    let pos = cursor.position() as usize;
    let buf = cursor.get_ref();
    
    if flex_type == FlexType::Enum16 {
        // SHD2 DICT_STRING layout: 
        // 1. dict_count (u16)
        // 2. per entry: str_len (u16) + str_bytes
        // 3. u16 indices [count]
        
        let mut vpos = pos;
        anyhow::ensure!(vpos + 2 <= buf.len(), "DICT_STR header truncated");
        let dict_len = LittleEndian::read_u16(&buf[vpos..vpos+2]) as usize;
        vpos += 2;
        
        let mut dict = Vec::with_capacity(dict_len);
        for _ in 0..dict_len {
            anyhow::ensure!(vpos + 2 <= buf.len(), "DICT_STR entry truncated");
            let str_len = LittleEndian::read_u16(&buf[vpos..vpos+2]) as usize;
            vpos += 2;
            anyhow::ensure!(vpos + str_len <= buf.len(), "DICT_STR string overflow");
            let s = std::str::from_utf8(&buf[vpos..vpos + str_len])?.to_string();
            vpos += str_len;
            dict.push(s);
        }
        
        let byte_len = count * 2;
        anyhow::ensure!(vpos + byte_len <= buf.len(), "DICT_STR indices overflow");
        let mut indices = vec![0u16; count];
        LittleEndian::read_u16_into(&buf[vpos..vpos + byte_len], &mut indices);
        cursor.set_position((vpos + byte_len) as u64);
        
        Ok((ColumnData::Uint16(indices), Some(dict)))
    } else {
        // Fallback to standard reading for other types
        let pos = cursor.position() as usize;
        let buf = cursor.get_ref();
        match flex_type {
            FlexType::DictListFloat16 => unimplemented!("DictListFloat16 read_column"),
            FlexType::ListStruct => unimplemented!("ListStruct read_column"),
            FlexType::Enum16 => unreachable!("Handled above"),
            FlexType::Float32 => {
                let byte_len = count * 4;
                anyhow::ensure!(pos + byte_len <= buf.len(), "Float32 read overflows buffer");
                let mut v = vec![0.0f32; count];
                LittleEndian::read_f32_into(&buf[pos..pos + byte_len], &mut v);
                cursor.set_position((pos + byte_len) as u64);
                Ok((ColumnData::Float32(v), None))
            }
            FlexType::Float64 => {
                let byte_len = count * 8;
                anyhow::ensure!(pos + byte_len <= buf.len(), "Float64 read overflows buffer");
                let mut v = vec![0.0f64; count];
                LittleEndian::read_f64_into(&buf[pos..pos + byte_len], &mut v);
                cursor.set_position((pos + byte_len) as u64);
                Ok((ColumnData::Float64(v), None))
            }
            FlexType::Int32 => {
                let byte_len = count * 4;
                anyhow::ensure!(pos + byte_len <= buf.len(), "Int32 read overflows buffer");
                let mut v = vec![0i32; count];
                LittleEndian::read_i32_into(&buf[pos..pos + byte_len], &mut v);
                cursor.set_position((pos + byte_len) as u64);
                Ok((ColumnData::Int32(v), None))
            }
            FlexType::Uint32 => {
                let byte_len = count * 4;
                anyhow::ensure!(pos + byte_len <= buf.len(), "Uint32 read overflows buffer");
                let mut v = vec![0u32; count];
                LittleEndian::read_u32_into(&buf[pos..pos + byte_len], &mut v);
                cursor.set_position((pos + byte_len) as u64);
                Ok((ColumnData::Uint32(v), None))
            }
            FlexType::Uint16 | FlexType::Int16 => {
                let byte_len = count * 2;
                anyhow::ensure!(pos + byte_len <= buf.len(), "16-bit read overflows buffer");
                let mut v = vec![0u16; count];
                LittleEndian::read_u16_into(&buf[pos..pos + byte_len], &mut v);
                cursor.set_position((pos + byte_len) as u64);
                Ok((ColumnData::Uint16(v), None))
            }
            FlexType::Uint8 | FlexType::Boolean | FlexType::Int8 => {
                let byte_len = count;
                anyhow::ensure!(pos + byte_len <= buf.len(), "Uint8/Int8/Boolean read overflows buffer");
                let v = buf[pos..pos + byte_len].to_vec();
                cursor.set_position((pos + byte_len) as u64);
                Ok((ColumnData::Uint8(v), None))
            }
            FlexType::Int64 | FlexType::TimestampS => {
                let byte_len = count * 8;
                anyhow::ensure!(pos + byte_len <= buf.len(), "64-bit read overflows buffer");
                let mut v = vec![0i64; count];
                LittleEndian::read_i64_into(&buf[pos..pos + byte_len], &mut v);
                cursor.set_position((pos + byte_len) as u64);
                Ok((ColumnData::Int64(v), None))
            }
            FlexType::Uint64 => {
                let byte_len = count * 8;
                anyhow::ensure!(pos + byte_len <= buf.len(), "64-bit read overflows buffer");
                let mut v = vec![0u64; count];
                LittleEndian::read_u64_into(&buf[pos..pos + byte_len], &mut v);
                cursor.set_position((pos + byte_len) as u64);
                Ok((ColumnData::Uint64(v), None))
            }
            FlexType::Enum32 => {
                // Enum32 inline dictionary: u32 dict_count, per entry: u16 str_len + bytes, then u32 indices
                let mut vpos = pos;
                anyhow::ensure!(vpos + 4 <= buf.len(), "DICT_STR32 header truncated");
                let dict_len = LittleEndian::read_u32(&buf[vpos..vpos+4]) as usize;
                vpos += 4;

                let mut dict = Vec::with_capacity(dict_len);
                for _ in 0..dict_len {
                    anyhow::ensure!(vpos + 2 <= buf.len(), "DICT_STR32 entry truncated");
                    let str_len = LittleEndian::read_u16(&buf[vpos..vpos+2]) as usize;
                    vpos += 2;
                    anyhow::ensure!(vpos + str_len <= buf.len(), "DICT_STR32 string overflow");
                    let s = std::str::from_utf8(&buf[vpos..vpos + str_len])?.to_string();
                    vpos += str_len;
                    dict.push(s);
                }

                let byte_len = count * 4;
                anyhow::ensure!(vpos + byte_len <= buf.len(), "DICT_STR32 indices overflow");
                let mut indices = vec![0u32; count];
                LittleEndian::read_u32_into(&buf[vpos..vpos + byte_len], &mut indices);
                cursor.set_position((vpos + byte_len) as u64);

                Ok((ColumnData::Uint32(indices), Some(dict)))
            }
            FlexType::ListInt8 | FlexType::ListInt16 | FlexType::ListInt32 | FlexType::ListInt64
            | FlexType::ListUInt8 | FlexType::ListUInt16 | FlexType::ListUInt32 | FlexType::ListUInt64
            | FlexType::ListFloat32 | FlexType::ListFloat64 | FlexType::ListBoolean | FlexType::ListString
            | FlexType::ListTimestampS | FlexType::ListTimestampMs | FlexType::ListTimestampUs | FlexType::ListTimestampNs
            | FlexType::Polygon | FlexType::MultiPolygon
                => unimplemented!("list and geometry types are not decoded via read_column_data"),
        }
    }
}

#[allow(dead_code)]
fn read_column_data_legacy(
    cursor: &mut std::io::Cursor<&[u8]>,
    flex_type: FlexType,
    count: usize,
) -> anyhow::Result<ColumnData> {
    let pos = cursor.position() as usize;
    let buf = cursor.get_ref();
    match flex_type {
        FlexType::DictListFloat16 => unimplemented!("DictListFloat16 read_column_legacy"),
        FlexType::ListStruct => unimplemented!("ListStruct read_column_legacy"),
        FlexType::Float32 => {
            let byte_len = count * 4;
            anyhow::ensure!(pos + byte_len <= buf.len(), "Float32 read overflows buffer");
            let mut v = vec![0.0f32; count];
            LittleEndian::read_f32_into(&buf[pos..pos + byte_len], &mut v);
            cursor.set_position((pos + byte_len) as u64);
            Ok(ColumnData::Float32(v))
        }
        FlexType::Float64 => {
            let byte_len = count * 8;
            anyhow::ensure!(pos + byte_len <= buf.len(), "Float64 read overflows buffer");
            let mut v = vec![0.0f64; count];
            LittleEndian::read_f64_into(&buf[pos..pos + byte_len], &mut v);
            cursor.set_position((pos + byte_len) as u64);
            Ok(ColumnData::Float64(v))
        }
        FlexType::Int32 => {
            let byte_len = count * 4;
            anyhow::ensure!(pos + byte_len <= buf.len(), "Int32 read overflows buffer");
            let mut v = vec![0i32; count];
            LittleEndian::read_i32_into(&buf[pos..pos + byte_len], &mut v);
            cursor.set_position((pos + byte_len) as u64);
            Ok(ColumnData::Int32(v))
        }
        FlexType::Uint32 => {
            let byte_len = count * 4;
            anyhow::ensure!(pos + byte_len <= buf.len(), "Uint32 read overflows buffer");
            let mut v = vec![0u32; count];
            LittleEndian::read_u32_into(&buf[pos..pos + byte_len], &mut v);
            cursor.set_position((pos + byte_len) as u64);
            Ok(ColumnData::Uint32(v))
        }
        FlexType::Enum16 => {
            let byte_len = count * 2;
            anyhow::ensure!(pos + byte_len <= buf.len(), "Uint16 read overflows buffer");
            let mut v = vec![0u16; count];
            LittleEndian::read_u16_into(&buf[pos..pos + byte_len], &mut v);
            cursor.set_position((pos + byte_len) as u64);
            Ok(ColumnData::Uint16(v))
        }
        FlexType::Uint8 | FlexType::Boolean | FlexType::Int8 => {
            let byte_len = count;
            anyhow::ensure!(pos + byte_len <= buf.len(), "Uint8/Int8 read overflows buffer");
            let v = buf[pos..pos + byte_len].to_vec();
            cursor.set_position((pos + byte_len) as u64);
            Ok(ColumnData::Uint8(v))
        }
        FlexType::Uint16 | FlexType::Int16 => {
            let byte_len = count * 2;
            anyhow::ensure!(pos + byte_len <= buf.len(), "16-bit read overflows buffer");
            let mut v = vec![0u16; count];
            LittleEndian::read_u16_into(&buf[pos..pos + byte_len], &mut v);
            cursor.set_position((pos + byte_len) as u64);
            Ok(ColumnData::Uint16(v))
        }
        FlexType::Int64 | FlexType::TimestampS => {
            let byte_len = count * 8;
            anyhow::ensure!(pos + byte_len <= buf.len(), "64-bit read overflows buffer");
            let mut v = vec![0i64; count];
            LittleEndian::read_i64_into(&buf[pos..pos + byte_len], &mut v);
            cursor.set_position((pos + byte_len) as u64);
            Ok(ColumnData::Int64(v))
        }
        FlexType::Uint64 => {
            let byte_len = count * 8;
            anyhow::ensure!(pos + byte_len <= buf.len(), "64-bit read overflows buffer");
            let mut v = vec![0u64; count];
            LittleEndian::read_u64_into(&buf[pos..pos + byte_len], &mut v);
            cursor.set_position((pos + byte_len) as u64);
            Ok(ColumnData::Uint64(v))
        }
        FlexType::Enum32 => {
            let byte_len = count * 4;
            anyhow::ensure!(pos + byte_len <= buf.len(), "Enum32 read overflows buffer");
            let mut v = vec![0u32; count];
            LittleEndian::read_u32_into(&buf[pos..pos + byte_len], &mut v);
            cursor.set_position((pos + byte_len) as u64);
            Ok(ColumnData::Uint32(v))
        }
        FlexType::ListInt8 | FlexType::ListInt16 | FlexType::ListInt32 | FlexType::ListInt64
        | FlexType::ListUInt8 | FlexType::ListUInt16 | FlexType::ListUInt32 | FlexType::ListUInt64
        | FlexType::ListFloat32 | FlexType::ListFloat64 | FlexType::ListBoolean | FlexType::ListString
        | FlexType::ListTimestampS | FlexType::ListTimestampMs | FlexType::ListTimestampUs | FlexType::ListTimestampNs
        | FlexType::Polygon | FlexType::MultiPolygon
            => unimplemented!("list and geometry types are not decoded via read_column_data"),
    }
}

// ═══════════════════════════════════════════════════════════════════════

/// A map of column name hashes to their decompressed temporal data buffers.
/// Used for selectivefetching where only a subset of columns are loaded from a shard.
pub type ColumnMap = std::collections::HashMap<u32, Vec<u8>>;

/// Build an Arrow RecordBatch from a map of column buffers.
///
/// **CENTRALIZED**: This is the core logic for reconstructing a RecordBatch from
/// selectively fetched shard columns. It iterates over the expected schema fields,
/// looks up the data in the `ColumnMap` (by name hash), and converts it to Arrow.
/// Missing columns are filled with nulls.
pub fn build_record_batch_from_map(
    schema: &arrow::datatypes::SchemaRef,
    col_map: &ColumnMap,
    row_count: usize,
    dictionary: &[String],
    // Optional mapping from field name to its FlexType/temporal status
    // (useful if the schema fields themselves don't carry enough metadata)
    col_defs: &[ColumnDef],
) -> anyhow::Result<RecordBatch> {
    let mut arrays = Vec::with_capacity(schema.fields().len());

    for field in schema.fields() {
        let name_hash = fnv1a_hash(field.name());

        if let Some(bytes) = col_map.get(&name_hash) {
            // Find the FlexType for this column
            if let Some(def) = col_defs.iter().find(|d| d.name == *field.name()) {
                arrays.push(column_bytes_to_arrow(bytes, &def.flex_type, row_count, dictionary));
            } else {
                // Fallback: guess type from Arrow DataType (less precise for timestamps/enums)
                // In practice, col_defs should always be provided.
                return Err(anyhow::anyhow!("Column definition not found for {}", field.name()));
            }
        } else {
            // Column missing (pruned or not in shard) — fill with nulls
            arrays.push(arrow::array::new_null_array(field.data_type(), row_count));
        }
    }

    Ok(RecordBatch::try_new(schema.clone(), arrays)?)
}

#[cfg(test)]
mod harmony_tests {
    use super::*;
    use crate::encode::flex_type_code;
    use crate::schema::type_string_to_flex_type;
    use byteorder::WriteBytesExt;

    // ── All type strings the encoder recognizes ──
    // This is the single authoritative list. When you add a new type to
    // flex_type_code() in encode.rs, add it here too — the tests below
    // will catch any mismatch.
    const ALL_ENCODER_TYPE_STRINGS: &[&str] = &[
        "float32", "float",
        "float64", "double",
        "int32", "int",
        "uint32",
        "boolean", "bool",
        "string",   // encodes as Enum16 (0x06)
        "uint8",
        "int8",
        "uint16",
        "int16",
        "int64",
        "timestamp_s",
        "uint64",
    ];

    // ── All SHD2 type codes the encoder can produce ──
    // This maps each SHD2 type code to its Arrow DataType.
    // If encode_shard_v3::encode_column_raw gains a new branch, add it here.
    const ALL_SHD2_TYPE_CODES: &[(u8, &str)] = &[
        (0x01, "Float32"),
        (0x02, "Float64"),
        (0x03, "Int32"),
        (0x04, "UInt32"),
        (0x05, "Boolean"),
        (0x06, "DictString"),
        (0x07, "UInt8"),
        (0x08, "Int8"),
        (0x09, "UInt16"),
        (0x0A, "Int16"),
        (0x0B, "Int64"),
        (0x0C, "Timestamp"),
        (0x0D, "UInt64"),
    ];

    // ── All FlexType variants (excluding pure aliases like Uint32Alt) ──
    fn all_flex_types() -> Vec<FlexType> {
        vec![
            FlexType::Float32,
            FlexType::Float64,
            FlexType::Int32,
            FlexType::Uint32,
            FlexType::Enum16,
            FlexType::Uint8,
            FlexType::Int8,
            FlexType::Uint16,
            FlexType::Int16,
            FlexType::Boolean,
            FlexType::Int64,
            FlexType::TimestampS,
        ]
    }

    /// 1. Every type code the encoder writes must be decodable by FlexType::from_u8.
    ///    This is the most critical test — it catches the exact bug we hit with 0x0C.
    #[test]
    fn test_every_encoder_type_code_has_valid_flex_type() {
        for type_str in ALL_ENCODER_TYPE_STRINGS {
            let code = flex_type_code(type_str);
            // SHD2 type codes 0x05 (Boolean), 0x08 (Int8), 0x09 (UInt16),
            // 0x0A (Int16) don't have FlexType variants — they're SHD2-only.
            // But they MUST exist in ALL_SHD2_TYPE_CODES.
            let in_flex = FlexType::from_u8(code).is_some();
            let in_shd2 = ALL_SHD2_TYPE_CODES.iter().any(|&(c, _)| c == code);
            assert!(
                in_flex || in_shd2,
                "Encoder type string '{}' produces code 0x{:02X} which has no FlexType \
                 AND is not in ALL_SHD2_TYPE_CODES — add it somewhere!",
                type_str, code
            );
        }
    }

    /// 1b. Every SHD2 type code must be produced by at least one encoder type string.
    #[test]
    fn test_every_shd2_type_code_is_reachable() {
        for &(code, name) in ALL_SHD2_TYPE_CODES {
            let found = ALL_ENCODER_TYPE_STRINGS.iter()
                .any(|ts| flex_type_code(ts) == code);
            assert!(
                found,
                "SHD2 type code 0x{:02X} ({}) is not produced by any type string in \
                 ALL_ENCODER_TYPE_STRINGS — add a type string that maps to it!",
                code, name
            );
        }
    }

    /// 1c. Every type string in flex_type_code must also exist in type_string_to_arrow.
    ///     This ensures YAML type declarations produce valid Arrow schemas.
    #[test]
    fn test_every_encoder_type_string_has_arrow_mapping() {
        use crate::schema::type_string_to_arrow;
        use arrow::datatypes::DataType;

        for type_str in ALL_ENCODER_TYPE_STRINGS {
            let dt = type_string_to_arrow(type_str);
            // Verify it didn't silently default to Float32 for a type that
            // shouldn't be Float32
            if *type_str != "float32" && *type_str != "float" {
                assert_ne!(
                    dt, DataType::Float32,
                    "type_string_to_arrow('{}') defaulted to Float32 — add it to the match!",
                    type_str
                );
            }
        }
    }

    /// 2. Every FlexType can be written to bytes and read back via read_column_data.
    ///    Tests the full encoder → binary → decoder round-trip for each type.
    #[test]
    fn test_every_flex_type_round_trips_through_read_column_data() {
        let count = 5;
        for ft in all_flex_types() {
            let elem_size = ft.byte_size();
            let byte_len = count * elem_size;

            // Write test data
            let mut buf = Vec::with_capacity(byte_len);
            for i in 0..count {
                match ft {
                    FlexType::Float32 => buf.write_f32::<LittleEndian>(i as f32 + 0.5).unwrap(),
                    FlexType::Float64 => buf.write_f64::<LittleEndian>(i as f64 + 0.5).unwrap(),
                    FlexType::Int32 => buf.write_i32::<LittleEndian>(i as i32 * -1).unwrap(),
                    FlexType::Uint32 => buf.write_u32::<LittleEndian>(i as u32).unwrap(),
                    FlexType::Uint16 | FlexType::Int16 => buf.write_u16::<LittleEndian>(i as u16).unwrap(),
                    FlexType::Enum16 => {
                        // Needs SHD2 dict header: 0 dict entries
                        if i == 0 {
                            buf.write_u16::<LittleEndian>(0).unwrap();
                        }
                        buf.write_u16::<LittleEndian>(i as u16).unwrap();
                    },
                    FlexType::Uint8 | FlexType::Int8 | FlexType::Boolean => buf.push(i as u8),
                    FlexType::Int64 | FlexType::TimestampS | FlexType::Uint64 =>
                        buf.write_i64::<LittleEndian>(1_700_000_000i64 + i as i64).unwrap(),
                    FlexType::Enum32 => {
                        // Needs dict header: 0 dict entries (u32)
                        if i == 0 {
                            buf.write_u32::<LittleEndian>(0).unwrap();
                        }
                        buf.write_u32::<LittleEndian>(i as u32).unwrap();
                    },
                    FlexType::DictListFloat16 => unimplemented!(),
                    FlexType::ListInt8 | FlexType::ListInt16 | FlexType::ListInt32 | FlexType::ListInt64
                    | FlexType::ListUInt8 | FlexType::ListUInt16 | FlexType::ListUInt32 | FlexType::ListUInt64
                    | FlexType::ListFloat32 | FlexType::ListFloat64 | FlexType::ListBoolean | FlexType::ListString
                    | FlexType::ListTimestampS | FlexType::ListTimestampMs | FlexType::ListTimestampUs | FlexType::ListTimestampNs
                    | FlexType::Polygon | FlexType::MultiPolygon | FlexType::ListStruct
                        => unreachable!("list, geometry and struct types not in all_flex_types()"),
                }
            }

            // Read it back
            let mut cursor = std::io::Cursor::new(buf.as_slice());
            let result = read_column_data(&mut cursor, ft, count);
            assert!(
                result.is_ok(),
                "read_column_data failed for {:?}: {}",
                ft, result.err().unwrap()
            );

            let col_data = result.unwrap();
            assert_eq!(
                col_data.len(), count,
                "read_column_data returned wrong count for {:?}: expected {}, got {}",
                ft, count, col_data.len()
            );
        }
    }

    /// 3. Every FlexType maps to a valid Arrow DataType.
    #[test]
    fn test_every_flex_type_has_arrow_data_type() {
        for ft in all_flex_types() {
            let dt = arrow_data_type(ft);
            // Just verify it doesn't panic and returns something meaningful
            assert!(
                !format!("{:?}", dt).is_empty(),
                "arrow_data_type returned empty for {:?}", ft
            );
        }
    }

    /// 4. Every FlexType round-trips through read → column_data_to_arrow.
    #[test]
    fn test_every_flex_type_converts_to_arrow_array() {
        let count = 3;
        for ft in all_flex_types() {
            let elem_size = ft.byte_size();
            let mut byte_len = count * elem_size;
            if ft == FlexType::Enum16 {
                byte_len += 2; // dict header
            }

            let mut buf = vec![0u8; byte_len];
            // Write non-zero sentinel values
            match ft {
                FlexType::Float32 => {
                    for i in 0..count {
                        LittleEndian::write_f32(&mut buf[i*4..(i+1)*4], 42.0);
                    }
                }
                FlexType::Float64 => {
                    for i in 0..count {
                        LittleEndian::write_f64(&mut buf[i*8..(i+1)*8], 42.0);
                    }
                }
                FlexType::Int64 | FlexType::TimestampS => {
                    for i in 0..count {
                        LittleEndian::write_i64(&mut buf[i*8..(i+1)*8], 42);
                    }
                }
                _ => {} // zeros are fine for other types
            }

            let mut cursor = std::io::Cursor::new(buf.as_slice());
            // Fast-forward cursor past dict header for Enum16 writes (if any)
            let col_data = read_column_data(&mut cursor, ft, count).unwrap();
            let arrow_arr = column_data_to_arrow(&col_data);
            assert_eq!(
                arrow_arr.len(), count,
                "column_data_to_arrow returned wrong length for {:?}", ft
            );
        }
    }

    /// 5. type_string_to_flex_type (FlexSchema) stays in sync with flex_type_code (encoder).
    ///    Every YAML type string that the encoder maps to a code must also be mapped
    ///    correctly in FlexSchema.
    #[test]
    fn test_schema_type_mapping_consistent_with_encoder() {
        // Map of type_string → expected FlexType (primary encodings only)
        let primary_types: &[(&str, FlexType)] = &[
            ("float32", FlexType::Float32),
            ("float64", FlexType::Float64),
            ("int32", FlexType::Int32),
            ("uint32", FlexType::Uint32),
            ("string", FlexType::Enum16),
            ("uint8", FlexType::Uint8),
            ("int64", FlexType::Int64),
            ("timestamp_s", FlexType::TimestampS),
        ];

        for &(type_str, expected_ft) in primary_types {
            let encoder_code = flex_type_code(type_str);
            let decoded_ft = FlexType::from_u8(encoder_code).unwrap();
            assert_eq!(
                decoded_ft, expected_ft,
                "Type '{}': encoder code 0x{:02X} decodes to {:?}, expected {:?}",
                type_str, encoder_code, decoded_ft, expected_ft
            );

            let schema_ft = type_string_to_flex_type(type_str);
            assert_eq!(
                schema_ft, expected_ft,
                "Type '{}': FlexSchema maps to {:?}, but encoder maps to {:?}. \
                 Update type_string_to_flex_type() in schema.rs!",
                type_str, schema_ft, expected_ft
            );
        }
    }

    /// 6. FlexType::from_u8 round-trips through the repr(u8).
    ///    Ensures the enum discriminant matches the from_u8 mapping.
    #[test]
    fn test_flex_type_discriminant_matches_from_u8() {
        for ft in all_flex_types() {
            let code = ft as u8;
            let decoded = FlexType::from_u8(code);
            assert_eq!(
                decoded, Some(ft),
                "FlexType::{:?} has discriminant 0x{:02X} but from_u8(0x{:02X}) returns {:?}",
                ft, code, code, decoded
            );
        }
    }

    /// 7. byte_size is non-zero for all types and matches the Arrow DataType width.
    #[test]
    fn test_byte_size_consistent_with_arrow_type() {
        use arrow::datatypes::DataType;
        for ft in all_flex_types() {
            let bs = ft.byte_size();
            assert!(bs > 0, "byte_size for {:?} is 0", ft);

            let dt = arrow_data_type(ft);
            let expected = match dt {
                DataType::Float32 | DataType::Int32 | DataType::UInt32 => 4,
                DataType::Float64 | DataType::Int64 => 8,
                DataType::Timestamp(_, _) => 8,
                DataType::UInt16 => 2,
                DataType::UInt8 => 1,
                _ => bs, // for unknown, just accept
            };
            assert_eq!(
                bs, expected,
                "byte_size for {:?} is {} but Arrow type {:?} has width {}",
                ft, bs, dt, expected
            );
        }
    }

    /// 8. ColumnData::len matches read count for all types.
    #[test]
    fn test_column_data_len_matches_element_count() {
        let counts = [0, 1, 100];
        for &count in &counts {
            for ft in all_flex_types() {
                let mut byte_len = count * ft.byte_size();
                if ft == FlexType::Enum16 {
                    byte_len += 2; // dict header
                }
                let buf = vec![0u8; byte_len];
                let mut cursor = std::io::Cursor::new(buf.as_slice());
                let col_data = read_column_data(&mut cursor, ft, count).unwrap();
                assert_eq!(
                    col_data.len(), count,
                    "ColumnData::len for {:?} with {} elements returned {}",
                    ft, count, col_data.len()
                );
            }
        }
    }

    /// 9. SHD2 encoder type code for each Arrow type matches what we expect.
    ///    This test encodes a single-row Arrow column of each type and verifies
    ///    the type code returned by encode_column_raw.


    /// 10. harmonize_array: every data type passes through unchanged when already matching.
    ///     Also tests all known mismatch scenarios that have caused production bugs.
    #[test]
    fn test_harmonize_array_all_types() {
        use super::harmonize_array;
        use arrow::array::*;
        use arrow::datatypes::{DataType, TimeUnit};

        // ── Part A: Exact match — every type passes through unchanged ──
        let passthrough_cases: Vec<(&str, Arc<dyn Array>, DataType)> = vec![
            ("Float32",     Arc::new(Float32Array::from(vec![1.0f32])),     DataType::Float32),
            ("Float64",     Arc::new(Float64Array::from(vec![1.0f64])),     DataType::Float64),
            ("Int8",        Arc::new(Int8Array::from(vec![1i8])),           DataType::Int8),
            ("Int16",       Arc::new(Int16Array::from(vec![1i16])),         DataType::Int16),
            ("Int32",       Arc::new(Int32Array::from(vec![1i32])),         DataType::Int32),
            ("Int64",       Arc::new(Int64Array::from(vec![1i64])),         DataType::Int64),
            ("UInt8",       Arc::new(UInt8Array::from(vec![1u8])),          DataType::UInt8),
            ("UInt16",      Arc::new(UInt16Array::from(vec![1u16])),        DataType::UInt16),
            ("UInt32",      Arc::new(UInt32Array::from(vec![1u32])),        DataType::UInt32),
            ("UInt64",      Arc::new(UInt64Array::from(vec![1u64])),        DataType::UInt64),
            ("Boolean",     Arc::new(BooleanArray::from(vec![true])),       DataType::Boolean),
            ("Utf8",        Arc::new(StringArray::from(vec!["hello"])),     DataType::Utf8),
            ("Timestamp(s,UTC)", Arc::new(TimestampSecondArray::from(vec![1700000000i64]).with_timezone("UTC")),
                DataType::Timestamp(TimeUnit::Second, Some("UTC".into()))),
            ("Timestamp(ms,UTC)", Arc::new(TimestampMillisecondArray::from(vec![1700000000000i64]).with_timezone("UTC")),
                DataType::Timestamp(TimeUnit::Millisecond, Some("UTC".into()))),
        ];

        for (name, arr, target) in &passthrough_cases {
            let result = harmonize_array(arr, target)
                .unwrap_or_else(|e| panic!("passthrough failed for {}: {}", name, e));
            assert_eq!(
                result.data_type(), target,
                "{}: passthrough should preserve type exactly", name
            );
            assert_eq!(result.len(), arr.len(), "{}: length mismatch", name);
        }

        // ── Part B: Timestamp timezone re-label (the NDR bug) ──
        // Avro produces Timestamp(Second, None), manifest declares Timestamp(Second, Some("UTC"))
        let ts_none = Arc::new(TimestampSecondArray::from(vec![1700000000i64, 1700001000i64])) as Arc<dyn Array>;
        let ts_utc = DataType::Timestamp(TimeUnit::Second, Some("UTC".into()));
        let result = harmonize_array(&ts_none, &ts_utc).unwrap();
        assert_eq!(result.data_type(), &ts_utc, "Timestamp timezone must be re-labeled to UTC");
        let ts_arr = result.as_any().downcast_ref::<TimestampSecondArray>().unwrap();
        assert_eq!(ts_arr.value(0), 1700000000, "Timestamp value must be preserved");
        assert_eq!(ts_arr.value(1), 1700001000, "Timestamp value must be preserved");

        // Millisecond variant too
        let ts_ms_none = Arc::new(TimestampMillisecondArray::from(vec![1700000000000i64])) as Arc<dyn Array>;
        let ts_ms_utc = DataType::Timestamp(TimeUnit::Millisecond, Some("UTC".into()));
        let result = harmonize_array(&ts_ms_none, &ts_ms_utc).unwrap();
        assert_eq!(result.data_type(), &ts_ms_utc, "Timestamp(ms) timezone must be re-labeled");

        // ── Part C: Float64 → Float32 narrowing (the geometry bug) ──
        let f64_arr = Arc::new(Float64Array::from(vec![-122.4194, 37.7749])) as Arc<dyn Array>;
        let result = harmonize_array(&f64_arr, &DataType::Float32).unwrap(); 
        assert_eq!(result.data_type(), &DataType::Float32);

        // ── Part D: Numeric widening (Int32 → Int64, UInt32 → UInt64, etc.) ──
        let i32_arr = Arc::new(Int32Array::from(vec![42, -7])) as Arc<dyn Array>;
        let result = harmonize_array(&i32_arr, &DataType::Int64).unwrap();
        assert_eq!(result.data_type(), &DataType::Int64);
        let i64_arr = result.as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(i64_arr.value(0), 42);

        // ── Part E: String → numeric parsing (Avro edge case) ──
        let str_arr = Arc::new(StringArray::from(vec![Some("42"), Some("99"), None])) as Arc<dyn Array>;
        let result = harmonize_array(&str_arr, &DataType::Int32).unwrap();
        assert_eq!(result.data_type(), &DataType::Int32);
        let parsed = result.as_any().downcast_ref::<Int32Array>().unwrap();
        assert_eq!(parsed.value(0), 42);
        assert_eq!(parsed.value(1), 99);
        assert!(parsed.is_null(2));

        // String → Float64
        let str_f = Arc::new(StringArray::from(vec!["3.14"])) as Arc<dyn Array>;
        let result = harmonize_array(&str_f, &DataType::Float64).unwrap();
        let f = result.as_any().downcast_ref::<Float64Array>().unwrap();
        assert!((f.value(0) - 3.14).abs() < 0.001);
    }

    #[test]
    fn flex_type_list_variants_map_correctly() {
        use arrow::datatypes::{DataType, TimeUnit};
        assert!(FlexType::ListInt32.is_list());
        assert!(!FlexType::Int32.is_list());
        assert_eq!(FlexType::from_type_str("list_int32"), FlexType::ListInt32);
        assert_eq!(FlexType::from_type_str("string[]"), FlexType::ListString);
        assert_eq!(FlexType::from_u8(0x22), Some(FlexType::ListInt32));
        match arrow_data_type(FlexType::ListString) {
            DataType::List(f) => assert_eq!(f.data_type(), &DataType::Utf8),
            other => panic!("expected List(Utf8), got {:?}", other),
        }
        match arrow_data_type(FlexType::ListTimestampMs) {
            DataType::List(f) => assert!(matches!(f.data_type(), DataType::Timestamp(TimeUnit::Millisecond, _))),
            other => panic!("expected List(Timestamp(ms)), got {:?}", other),
        }
        // zero_array yields `count` null lists
        let z = zero_array(&FlexType::ListInt32, 3);
        assert_eq!(z.len(), 3);
        assert_eq!(z.null_count(), 3);
    }

    /// Regression test: Rust-style type shorthand aliases (i32, i64, f64, etc.)
    /// must map correctly. Previously "i32" fell through to the default Float32,
    /// causing FlexDB streaming datasets to silently return floats for integer columns.
    #[test]
    fn test_from_type_str_rust_shorthand_aliases() {
        // Shorthand → expected FlexType
        let cases: Vec<(&str, FlexType)> = vec![
            ("i8",  FlexType::Int8),
            ("i16", FlexType::Int16),
            ("i32", FlexType::Int32),
            ("i64", FlexType::Int64),
            ("u8",  FlexType::Uint8),
            ("u16", FlexType::Uint16),
            ("u32", FlexType::Uint32),
            ("u64", FlexType::Uint64),
            ("f32", FlexType::Float32),
            ("f64", FlexType::Float64),
            // Also verify the verbose names still work
            ("int32",   FlexType::Int32),
            ("int64",   FlexType::Int64),
            ("float32", FlexType::Float32),
            ("float64", FlexType::Float64),
            ("uint32",  FlexType::Uint32),
            ("uint64",  FlexType::Uint64),
            ("bool",    FlexType::Boolean),
            ("boolean", FlexType::Boolean),
            ("string",  FlexType::Enum16),
        ];

        for (input, expected) in &cases {
            let actual = FlexType::from_type_str(input);
            assert_eq!(
                actual, *expected,
                "from_type_str('{}') returned {:?}, expected {:?}",
                input, actual, expected,
            );
        }
    }
}
