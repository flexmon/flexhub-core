//! Shared *Flex encoding utilities — column encoding, dictionary encoding, compression.
//!
//! This module provides the common kernel used by all format-specific encoders
//! (encode_mfb, encode_gfb). Each format encoder imports these utilities and
//! writes its own format-specific header and layout.
//!
//! Config types (GeometryConfig, ColumnTypeSpec, PositionColumns) are also
//! defined here so both FlexStream and flex-format share a single source of truth.

use anyhow::{Context, Result};

use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use bytes::Bytes;
use serde::{Deserialize, Serialize};
use std::io::Write;
use std::sync::Arc;
use tracing::debug;

// ═══════════════════════════════════════════════════════════
//  Config types — shared between FlexStream and flex-format
// ═══════════════════════════════════════════════════════════

/// GFB geometry configuration — positions derived from existing columns.
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct GeometryConfig {
    /// Geometry type: "point" (only point supported initially).
    #[serde(rename = "type")]
    pub geom_type: String,
    /// Altitude enabled (3 floats per position: lon, lat, alt_feet).
    #[serde(default)]
    pub has_altitude: bool,
    /// Positions change per epoch (true for moving features like aircraft).
    #[serde(default)]
    pub geom_is_temporal: bool,
    /// Column names mapping to position data.
    pub position_columns: PositionColumns,
}

/// Maps output column names to lon/lat/alt position components.
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct PositionColumns {
    pub lon: String,
    pub lat: String,
    #[serde(default)]
    pub alt: Option<String>,
}

/// Column name + type specification for *Flex output.
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct ColumnTypeSpec {
    pub name: String,
    #[serde(rename = "type")]
    pub col_type: String,
    /// Source column name in the Arrow batch. When present, the encoder reads
    /// from `source` and writes the column under `name`. Use this to rename
    /// columns that join/stage processing cannot alias (e.g. array columns from
    /// join select).
    #[serde(default)]
    pub source: Option<String>,
}

// ═══════════════════════════════════════════════════════════
//  Format enum
// ═══════════════════════════════════════════════════════════

/// Output format for *Flex encoding.
#[derive(Debug, Clone, PartialEq)]
pub enum FlexFormat {
    Mfb,  // MetricFlex Binary
    H3f,  // H3Flex Binary
    Gfb,  // GeoFlex Binary
    Dgf,  // DGFlex Binary
}

pub use crate::encode_shard_v3::encode_shard_v3 as encode_flex_v3;

impl FlexFormat {
    pub fn from_str(s: &str) -> Self {
        match s.to_lowercase().as_str() {
            "mfb" | "metricflex" => FlexFormat::Mfb,
            "h3f" | "h3flex" => FlexFormat::H3f,
            "gfb" | "geoflex" => FlexFormat::Gfb,
            "dgf" | "dgflex" => FlexFormat::Dgf,
            _ => FlexFormat::Mfb, // default
        }
    }

    pub fn as_str(&self) -> &str {
        match self {
            FlexFormat::Mfb => "mfb",
            FlexFormat::H3f => "h3f",
            FlexFormat::Gfb => "gfb",
            FlexFormat::Dgf => "dgf",
        }
    }

    /// File extension of this format's shards: every *Flex format uses the shard
    /// format's extension (`ShardVersion::default().extension()`, i.e. "shd4").
    pub fn extension(&self) -> &str {
        ShardVersion::default().extension()
    }

    /// Whether this format supports multi-epoch transposition in streaming.
    pub fn is_multi_epoch(&self) -> bool {
        match self {
            FlexFormat::Gfb | FlexFormat::H3f | FlexFormat::Mfb | FlexFormat::Dgf => true,
        }
    }
}

// ═══════════════════════════════════════════════════════════
//  Column encoding
// ═══════════════════════════════════════════════════════════

/// Encode a single Arrow column to binary.
///
/// Writes null bitmap + typed data. Returns the type code.
/// Type codes follow the canonical FlexType enum:
///   0x01 = Float32, 0x02 = Float64, 0x03 = Int32, 0x04 = Uint32,
///   0x06 = Enum16 (DICT_STRING), 0x07 = Uint8, 0x08 = Enum8
pub fn encode_column(buffer: &mut Vec<u8>, col: &dyn arrow::array::Array) -> Result<u8> {
    // Write null bitmap — reuse Arrow's existing bitmap when available (zero rebuild).
    let num_rows = col.len();
    let bitmap_size = (num_rows + 7) / 8;
    if let Some(null_buf) = col.nulls() {
        // Arrow stores validity bitmap in the same bit-packed format — memcpy it.
        let src = null_buf.buffer().as_slice();
        let offset_bytes = null_buf.offset() / 8;
        if null_buf.offset() % 8 == 0 && offset_bytes + bitmap_size <= src.len() {
            // Aligned — direct slice copy
            buffer.extend_from_slice(&src[offset_bytes..offset_bytes + bitmap_size]);
        } else {
            // Unaligned or offset — rebuild (rare)
            let mut null_bitmap = vec![0u8; bitmap_size];
            for i in 0..num_rows {
                if !col.is_null(i) {
                    null_bitmap[i / 8] |= 1 << (i % 8);
                }
            }
            buffer.extend_from_slice(&null_bitmap);
        }
    } else {
        // No nulls — write all-ones bitmap (all valid)
        let mut all_valid = vec![0xFFu8; bitmap_size];
        // Mask trailing bits in the last byte
        if num_rows % 8 != 0 {
            all_valid[bitmap_size - 1] = (1u8 << (num_rows % 8)) - 1;
        }
        buffer.extend_from_slice(&all_valid);
    }

    let dt = col.data_type();
    let data = col.to_data();
    let offset = data.offset();

    // Primitives
    let primitive_spec = match dt {
        DataType::Float32 => Some((0x01, 4)),
        DataType::Float64 => Some((0x02, 8)),
        DataType::Int32 => Some((0x03, 4)),
        DataType::UInt32 => Some((0x04, 4)),
        DataType::Int64 => Some((0x0B, 8)),
        // Some missing primitives added for completeness if encountered
        DataType::UInt8 => Some((0x07, 1)),
        DataType::Int8 => Some((0x08, 1)),
        DataType::UInt16 => Some((0x09, 2)),
        DataType::Int16 => Some((0x0A, 2)),
        DataType::UInt64 => Some((0x0D, 8)),
        DataType::Timestamp(arrow::datatypes::TimeUnit::Second, _) => Some((0x0C, 8)),
        _ => None,
    };

    if let Some((code, width)) = primitive_spec {
        let buf = &data.buffers()[0];
        let start = offset * width;
        let end = start + num_rows * width;
        buffer.extend_from_slice(&buf.as_slice()[start..end]);
        return Ok(code);
    }

    if matches!(dt, DataType::Boolean) {
        let mut bool_bits = vec![0u8; bitmap_size];
        for i in 0..num_rows {
            if col.is_valid(i) {
                let bit_idx = offset + i;
                let byte = data.buffers()[0].as_slice()[bit_idx / 8];
                let is_set = (byte & (1 << (bit_idx % 8))) != 0;
                if is_set {
                    bool_bits[i / 8] |= 1 << (i % 8);
                }
            }
        }
        buffer.extend_from_slice(&bool_bits);
        return Ok(0x05); // BOOLEAN
    }

    if matches!(dt, DataType::Utf8) {
        let offsets = data.buffers()[0].typed_data::<i32>();
        let string_bytes = data.buffers()[1].as_slice();
        
        let mut dict: Vec<&[u8]> = Vec::new();
        let mut indices: Vec<u16> = Vec::with_capacity(num_rows);
        let mut dict_map: std::collections::HashMap<&[u8], u16> = std::collections::HashMap::new();

        for i in 0..num_rows {
            if data.is_null(i) {
                indices.push(u16::MAX);
            } else {
                let start = offsets[offset + i] as usize;
                let end = offsets[offset + i + 1] as usize;
                let val_bytes = &string_bytes[start..end];
                
                let idx = *dict_map.entry(val_bytes).or_insert_with(|| {
                    let idx = dict.len() as u16;
                    dict.push(val_bytes);
                    idx
                });
                indices.push(idx);
            }
        }

        buffer.write_all(&(dict.len() as u16).to_le_bytes())?;
        for bytes in &dict {
            buffer.write_all(&(bytes.len() as u16).to_le_bytes())?;
            buffer.write_all(bytes)?;
        }

        let idx_bytes = unsafe { std::slice::from_raw_parts(indices.as_ptr() as *const u8, indices.len() * 2) };
        buffer.extend_from_slice(idx_bytes);

        return Ok(0x06); // DICT_STRING
    }

    Ok(0xFF) // UNKNOWN
}

// ═══════════════════════════════════════════════════════════
//  Utilities
// ═══════════════════════════════════════════════════════════

/// FNV-1a hash for column name (fast, non-cryptographic).
pub fn hash_column_name(name: &str) -> u32 {
    let mut hash: u32 = 0x811c9dc5;
    for byte in name.bytes() {
        hash ^= byte as u32;
        hash = hash.wrapping_mul(0x01000193);
    }
    hash
}

/// Compress a buffer with gzip (fast level) and return as Bytes.
pub fn compress_gzip(buffer: Vec<u8>) -> Result<Bytes> {
    let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
    encoder.write_all(&buffer)?;
    let compressed = encoder.finish()?;
    debug!(
        original = buffer.len(),
        compressed = compressed.len(),
        ratio = format!("{:.1}x", buffer.len() as f64 / compressed.len() as f64),
        "Compressed *Flex output"
    );
    Ok(Bytes::from(compressed))
}

/// Map YAML type string to *Flex type code.
pub fn flex_type_code(type_str: &str) -> u8 {
    match type_str {
        "float32" | "float" => 0x01,
        "float64" | "double" => 0x02,
        "int32" | "int" => 0x03,
        "uint32" => 0x04,
        "boolean" | "bool" => 0x05,
        "string" => 0x06,      // DICT_STRING (Enum16)
        "uint8" => 0x07,
        "int8" => 0x08,
        "uint16" => 0x09,
        "int16" => 0x0A,
        "int64" => 0x0B,
        "timestamp_s" => 0x0C,
        "uint64" => 0x0D,
        "enum32" | "dict_string32" => 0x0E, // DictString32 (Enum32) — u32-indexed dictionary
        _ => panic!("Unknown column type '{}' - refusing to guess Flex type code!", type_str),
    }
}

/// Encode an Arrow RecordBatch into *Flex binary format.
///
/// If `declared_columns` is provided, the batch will be coerced to match the
/// declared types before encoding (pre-encode guardrail).
///
/// Writes one shard in the default format (SHD4), whose per-column spans allow
/// selective column fetching via HTTP Range Requests.
pub fn encode_record_batch(
    batch: &RecordBatch,
    declared_columns: Option<&[ColumnTypeSpec]>,
) -> Result<Bytes> {
    let coerced = if let Some(specs) = declared_columns {
        crate::coerce::coerce_batch_to_schema(batch, specs)?
    } else {
        batch.clone()
    };

    encode_shard(&coerced, 1, coerced.num_rows() as u32, ShardVersion::default())
}

/// The shard file format a writer produces: SHD4 (docs/architecture/formats/shd4.md).
/// `Shd3` remains for internal datasets still written in the older format; readers
/// accept both (they dispatch on the file's magic).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ShardVersion {
    Shd3,
    /// Arrow buffers with per-buffer LZ4/ZSTD.
    #[default]
    Shd4,
}

impl ShardVersion {
    /// `shd3` / `shd4` (also `3`, `4`, `v3`, `v4`), case-insensitive.
    pub fn parse(s: &str) -> Result<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "shd3" | "3" | "v3" => Ok(Self::Shd3),
            "shd4" | "4" | "v4" => Ok(Self::Shd4),
            other => anyhow::bail!("unknown shard format '{other}': expected shd3 or shd4"),
        }
    }

    /// File extension of shards in this format (`shd3` / `shd4`).
    pub fn extension(self) -> &'static str {
        match self {
            Self::Shd3 => "shd3",
            Self::Shd4 => "shd4",
        }
    }
}

/// Encode one shard (`epoch_count × entity_count` rows) in the given format. SHD4
/// uses the default codec policy (LZ4, or ZSTD where it is ≥30% smaller).
pub fn encode_shard(batch: &RecordBatch, epoch_count: u32, entity_count: u32, version: ShardVersion) -> Result<Bytes> {
    match version {
        ShardVersion::Shd3 => crate::encode_shard_v3::encode_shard_v3(batch, epoch_count, entity_count),
        ShardVersion::Shd4 => crate::shard_v4::encode_shard_v4(batch, epoch_count, entity_count, &crate::shard_v4::EncodeOptionsV4::default()),
    }
}

/// `encode_record_batch` in the given shard format.
pub fn encode_record_batch_as(
    batch: &RecordBatch,
    declared_columns: Option<&[ColumnTypeSpec]>,
    version: ShardVersion,
) -> Result<Bytes> {
    let coerced = match declared_columns {
        Some(specs) => crate::coerce::coerce_batch_to_schema(batch, specs)?,
        None => batch.clone(),
    };
    encode_shard(&coerced, 1, coerced.num_rows() as u32, version)
}

/// `encode_record_batch_as` for a one-epoch GFB shard: with `geometry`, the
/// position columns it names become the `longitude` / `latitude` [/ `altitude`]
/// columns GFB readers look up (`encode_transposer::with_gfb_positions`).
/// Without `geometry` (MFB, H3F, DGF) this is `encode_record_batch_as`.
pub fn encode_record_batch_with_geometry_as(
    batch: &RecordBatch,
    declared_columns: Option<&[ColumnTypeSpec]>,
    geometry: Option<&GeometryConfig>,
    version: ShardVersion,
) -> Result<Bytes> {
    let coerced = match declared_columns {
        Some(specs) => crate::coerce::coerce_batch_to_schema(batch, specs)?,
        None => batch.clone(),
    };
    let batch = match geometry {
        Some(geom) => crate::encode_transposer::with_gfb_positions(&coerced, geom)?,
        None => coerced,
    };
    encode_shard(&batch, 1, batch.num_rows() as u32, version)
}

/// Encode a RecordBatch as a one-epoch shard (the default format).
/// Used by checkpoint serialization.
pub fn encode_mfb_from_batch(batch: &RecordBatch) -> Result<Vec<u8>> {
    let bytes = encode_shard(batch, 1, batch.num_rows() as u32, ShardVersion::default())?;
    Ok(bytes.to_vec())
}

/// Decode a one-epoch shard back into an Arrow RecordBatch (any shard format).
/// Used by checkpoint restoration to rebuild window accumulator state.
pub fn decode_mfb_to_batch(data: &[u8]) -> Result<RecordBatch> {
    use crate::mfb;

    let mfb_data = mfb::read_mfb_base(data)
        .context("Failed to decode shard")?;

    // Types from the decoded arrays themselves: the legacy FlexType mapping has no
    // ms/us/ns timestamp units or struct columns, so rebuilding types from it made
    // batches with those columns fail.
    let fields: Vec<Field> = mfb_data
        .schema
        .iter()
        .zip(&mfb_data.prebuilt_static)
        .map(|(col, arr)| Field::new(&col.name, arr.data_type().clone(), true))
        .collect();

    let schema = Arc::new(Schema::new(fields));
    
    // Construct batch from prebuilt arrays
    let batch = RecordBatch::try_new(schema, mfb_data.prebuilt_static)
        .context("Failed to create RecordBatch from decoded MFB data")?;

    Ok(batch)
}

// ═══════════════════════════════════════════════════════════════════════
// Extension Harmonization Tests
//
// These tests ensure that every *Flex format uses the `.shd3` extension
// consistently across the encoder, pipeline filename construction, and
// manifest. If any format diverges, these tests will catch it.
// ═══════════════════════════════════════════════════════════════════════
#[cfg(test)]
mod extension_tests {
    use super::*;

    fn all_formats() -> Vec<FlexFormat> {
        vec![FlexFormat::Mfb, FlexFormat::Gfb, FlexFormat::H3f]
    }

    /// 1. All formats use the shard format's extension, ".shd4".
    #[test]
    fn test_all_formats_use_shard_extension() {
        for fmt in all_formats() {
            assert_eq!(
                fmt.extension(), "shd4",
                "FlexFormat::{:?} should use 'shd4' extension, got '{}'",
                fmt, fmt.extension()
            );
        }
    }

    /// 2. Pipeline filename construction always produces .shd4 files.
    #[test]
    fn test_pipeline_filename_construction() {
        for fmt in all_formats() {
            let ext = fmt.extension();

            assert_eq!(
                ext, "shd4",
                "Pipeline filename extension for {:?} should be 'shd4', got '{}'",
                fmt, ext
            );

            // Simulate full shard filename
            let filename = format!("test-pipeline-p0000-w1774114080-s0000.{}", ext);
            assert!(
                filename.ends_with(".shd4"),
                "Shard filename for {:?} should end with '.shd4', got '{}'",
                fmt, filename
            );
        }
    }

    /// 4. FlexFormat::from_str round-trips for all format strings.
    #[test]
    fn test_format_from_str_round_trip() {
        let cases = vec![
            ("mfb", FlexFormat::Mfb),
            ("gfb", FlexFormat::Gfb),
            ("h3f", FlexFormat::H3f),
        ];
        for (s, expected) in &cases {
            let fmt = FlexFormat::from_str(s);
            assert_eq!(
                fmt, *expected,
                "FlexFormat::from_str('{}') should be {:?}, got {:?}",
                s, expected, fmt
            );
        }
    }

    // ─────────────────────────────────────────────────────────────────
    //  DGF variant inline unit tests
    // ─────────────────────────────────────────────────────────────────

    #[test]
    fn flex_format_dgf_from_str_dgf() {
        assert_eq!(FlexFormat::from_str("dgf"), FlexFormat::Dgf);
    }

    #[test]
    fn flex_format_dgf_from_str_dgflex() {
        assert_eq!(FlexFormat::from_str("dgflex"), FlexFormat::Dgf);
    }

    #[test]
    fn flex_format_dgf_as_str() {
        assert_eq!(FlexFormat::Dgf.as_str(), "dgf");
    }

    #[test]
    fn flex_format_dgf_is_multi_epoch() {
        assert!(FlexFormat::Dgf.is_multi_epoch());
    }

    #[test]
    fn flex_format_dgf_extension() {
        assert_eq!(FlexFormat::Dgf.extension(), "shd4");
    }

    #[test]
    fn flex_format_dgf_not_equal_to_h3f() {
        assert_ne!(FlexFormat::Dgf, FlexFormat::H3f);
    }
}
