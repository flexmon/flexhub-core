//! SHD4 — the flex shard format (spec: docs/architecture/formats/shd4.md).
//!
//! * **Arrow-layout buffers.** Each column is stored as the buffers of its Arrow
//!   array — validity bitmap, offsets, values, children (a dictionary's values are
//!   its child) — so decoding is "point at the bytes" (stored raw) or "decompress
//!   into an aligned buffer" (compressed). Nothing is re-encoded.
//! * **Nulls kept.** A validity bitmap is stored whenever a node has nulls; a
//!   float column's null rows hold NaN in the values buffer.
//! * **Fast per-buffer codecs.** Every buffer starts on a 64-byte boundary and is
//!   stored raw, LZ4 (block) or ZSTD (frame, level 1). The default policy keeps
//!   LZ4 (fastest to decode) unless ZSTD is at least 30% smaller, and stores a
//!   buffer raw when neither saves 10%.
//!
//! ```text
//! "SHD4" | u32 LE header_len | header JSON | zero pad to 64 | data section
//! header:  { version: 4, epoch_count, entity_count, arrow_schema (base64 of the
//!            LZ4-compressed Arrow IPC Schema flatbuffer), arrow_schema_len,
//!            columns: [ColumnV4Header], bloom_filter?, bloom_fp_rate?, struct_groups? }
//! column:  { name, data_type, nullable, offset, length, node }
//!            data_type: the flex type name; offset/length: the column's span,
//!            relative to the data section (one range read fetches a column)
//! node:    { len, null_count, validity?, buffers[], children[] }  (Arrow ArrayData)
//! buffer:  [offset, len]  stored raw, or  [offset, len, codec, raw_len]  with codec
//!          1 = LZ4, 2 = ZSTD (offset relative to the column)
//! ```
//!
//! Columns may have different lengths (e.g. a per-entity id next to per-epoch values):
//! each node records its own `len`.
//!
//! Each flex type is stored as one fixed Arrow type (the encoder casts to it, keeping
//! nulls), recorded in the header's Arrow schema.

use std::sync::Arc;

use anyhow::{anyhow, bail, ensure, Context, Result};
use arrow::array::{make_array, Array, ArrayRef, ListArray};
use arrow::buffer::{BooleanBuffer, Buffer, MutableBuffer, NullBuffer};
use arrow::compute::cast;
use arrow::datatypes::{DataType, Field, FieldRef, Schema, SchemaRef};
use arrow::record_batch::RecordBatch;
use arrow_data::{ArrayData, ArrayDataBuilder};
use bytes::Bytes;
use serde::{Deserialize, Serialize};

use crate::decode_shard_v3::{decode_column_to_arrow, AsyncShardReader};
use crate::encode_shard_v3::{encode_column_raw, shred_members, struct_list_members};
use crate::shard_v3_types::*;

pub const SHARD_V4_MAGIC: &[u8; 4] = b"SHD4";
/// Alignment of the data section and of every buffer in it.
pub const ALIGN: usize = 64;

const fn align_up(n: usize) -> usize {
    (n + ALIGN - 1) / ALIGN * ALIGN
}

/// How one buffer is stored.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Codec {
    None,
    /// LZ4 block format (no frame, no size prefix); `raw_len` gives the output size.
    Lz4,
    /// ZSTD frame.
    Zstd,
}

/// A stored buffer: `len` bytes at `offset` (relative to its column) that decode
/// to `raw_len` bytes. Serialized compactly as `[offset, len]` (raw) or
/// `[offset, len, codec, raw_len]`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BufV4 {
    pub offset: u64,
    pub len: u64,
    pub raw_len: u64,
    pub codec: Codec,
}

impl Serialize for BufV4 {
    fn serialize<S: serde::Serializer>(&self, s: S) -> std::result::Result<S::Ok, S::Error> {
        match self.codec {
            Codec::None => [self.offset, self.len].serialize(s),
            Codec::Lz4 => [self.offset, self.len, 1, self.raw_len].serialize(s),
            Codec::Zstd => [self.offset, self.len, 2, self.raw_len].serialize(s),
        }
    }
}

impl<'de> Deserialize<'de> for BufV4 {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> std::result::Result<Self, D::Error> {
        let v: Vec<u64> = Vec::deserialize(d)?;
        match v.as_slice() {
            [offset, len] => Ok(BufV4 { offset: *offset, len: *len, raw_len: *len, codec: Codec::None }),
            [offset, len, codec, raw_len] => Ok(BufV4 {
                offset: *offset,
                len: *len,
                raw_len: *raw_len,
                codec: match codec {
                    1 => Codec::Lz4,
                    2 => Codec::Zstd,
                    c => return Err(serde::de::Error::custom(format!("unknown SHD4 codec {c}"))),
                },
            }),
            _ => Err(serde::de::Error::custom("SHD4 buffer must be [offset, len] or [offset, len, codec, raw_len]")),
        }
    }
}

/// One Arrow `ArrayData` node: its own buffers, then its children's.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct NodeV4 {
    pub len: u64,
    #[serde(default, skip_serializing_if = "is_zero")]
    pub null_count: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub validity: Option<BufV4>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub buffers: Vec<BufV4>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub children: Vec<NodeV4>,
}

fn is_zero(n: &u64) -> bool {
    *n == 0
}

impl NodeV4 {
    /// Decoded size of this node and its children.
    pub fn raw_bytes(&self) -> u64 {
        self.validity.iter().chain(&self.buffers).map(|b| b.raw_len).sum::<u64>()
            + self.children.iter().map(NodeV4::raw_bytes).sum::<u64>()
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ColumnV4Header {
    pub name: String,
    pub data_type: FlexDataType,
    pub nullable: bool,
    pub offset: u64,
    pub length: u64,
    pub node: NodeV4,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ShardV4Header {
    pub version: u32,
    pub epoch_count: u32,
    pub entity_count: u32,
    pub arrow_schema: String,
    pub arrow_schema_len: u64,
    pub columns: Vec<ColumnV4Header>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bloom_filter: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bloom_fp_rate: Option<f64>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub struct_groups: Vec<StructGroup>,
}

/// What a v4 column needs to decode: its Arrow field and buffer tree.
#[derive(Debug, Clone)]
pub struct ColumnV4 {
    pub field: FieldRef,
    pub node: NodeV4,
}

// ── Codecs ──────────────────────────────────────────────────────────────────

/// Which codec the encoder uses per buffer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CodecPolicy {
    /// LZ4 unless ZSTD is ≥30% smaller; raw when neither saves 10%. Fast decode at
    /// about gzip's size (see docs/architecture/formats/shd4.md).
    Auto,
    None,
    Lz4,
    Zstd,
}

#[derive(Debug, Clone, Copy)]
pub struct EncodeOptionsV4 {
    pub codec: CodecPolicy,
    pub zstd_level: i32,
}

impl Default for EncodeOptionsV4 {
    fn default() -> Self {
        Self { codec: CodecPolicy::Auto, zstd_level: 1 }
    }
}

/// Buffers smaller than this are stored raw: compression can't pay for itself.
const MIN_COMPRESS: usize = 64;

#[cfg(feature = "codec-c")]
mod codec_impl {
    use anyhow::{ensure, Result};

    pub fn lz4_compress(raw: &[u8]) -> Result<Vec<u8>> {
        Ok(lz4::block::compress(raw, None, false)?)
    }
    pub fn lz4_decompress(src: &[u8], out: &mut [u8]) -> Result<()> {
        let n = lz4::block::decompress_to_buffer(src, Some(out.len() as i32), out)?;
        ensure!(n == out.len(), "lz4: decoded {n} bytes, expected {}", out.len());
        Ok(())
    }
    pub fn zstd_compress(raw: &[u8], level: i32) -> Result<Option<Vec<u8>>> {
        Ok(Some(zstd::bulk::compress(raw, level)?))
    }
    pub fn zstd_decompress(src: &[u8], out: &mut [u8]) -> Result<()> {
        let n = zstd::bulk::Decompressor::new()?.decompress_to_buffer(src, out)?;
        ensure!(n == out.len(), "zstd: decoded {n} bytes, expected {}", out.len());
        Ok(())
    }
}

#[cfg(not(feature = "codec-c"))]
mod codec_impl {
    //! Pure-Rust codecs (for targets without a C toolchain, e.g. wasm32 today).
    //! Decoding reads every SHD4 file; encoding never chooses ZSTD.
    use anyhow::{anyhow, ensure, Result};

    pub fn lz4_compress(raw: &[u8]) -> Result<Vec<u8>> {
        Ok(lz4_flex::block::compress(raw))
    }
    pub fn lz4_decompress(src: &[u8], out: &mut [u8]) -> Result<()> {
        let n = lz4_flex::block::decompress_into(src, out).map_err(|e| anyhow!("lz4: {e}"))?;
        ensure!(n == out.len(), "lz4: decoded {n} bytes, expected {}", out.len());
        Ok(())
    }
    pub fn zstd_compress(_raw: &[u8], _level: i32) -> Result<Option<Vec<u8>>> {
        Ok(None)
    }
    pub fn zstd_decompress(src: &[u8], out: &mut [u8]) -> Result<()> {
        let mut dec = ruzstd::decoding::FrameDecoder::new();
        let n = dec.decode_all(src, out).map_err(|e| anyhow!("zstd: {e}"))?;
        ensure!(n == out.len(), "zstd: decoded {n} bytes, expected {}", out.len());
        Ok(())
    }
}

use codec_impl::*;

/// Pick a codec for one buffer and return its stored bytes.
fn compress(raw: &[u8], opts: &EncodeOptionsV4) -> Result<(Codec, Vec<u8>)> {
    let keep_if_smaller = |codec, stored: Vec<u8>| {
        if (stored.len() as f64) < 0.9 * raw.len() as f64 {
            (codec, stored)
        } else {
            (Codec::None, raw.to_vec())
        }
    };
    if raw.len() < MIN_COMPRESS || opts.codec == CodecPolicy::None {
        return Ok((Codec::None, raw.to_vec()));
    }
    Ok(match opts.codec {
        CodecPolicy::None => unreachable!(),
        CodecPolicy::Lz4 => keep_if_smaller(Codec::Lz4, lz4_compress(raw)?),
        CodecPolicy::Zstd => match zstd_compress(raw, opts.zstd_level)? {
            Some(z) => keep_if_smaller(Codec::Zstd, z),
            None => keep_if_smaller(Codec::Lz4, lz4_compress(raw)?),
        },
        CodecPolicy::Auto => {
            let l = lz4_compress(raw)?;
            match zstd_compress(raw, opts.zstd_level)? {
                Some(z) if (z.len() as f64) <= 0.7 * l.len() as f64 => keep_if_smaller(Codec::Zstd, z),
                _ => keep_if_smaller(Codec::Lz4, l),
            }
        }
    })
}

// ── Encoding ────────────────────────────────────────────────────────────────

/// Cast a column to the fixed Arrow type of its flex type (keeping nulls), and
/// name that flex type.
fn canonical(col: &ArrayRef) -> Result<(FlexDataType, ArrayRef)> {
    let n = col.len().min(1);
    let probe = col.slice(0, n);
    let mut raw = Vec::new();
    let (flex_type, _) = encode_column_raw(&mut raw, probe.as_ref(), n)?;
    let target = decode_column_to_arrow(flex_type, &raw, n)?.data_type().clone();
    let arr = match (col.data_type(), &target) {
        (have, want) if have == want => col.clone(),
        // Timestamps are stored as their raw values and read back labelled UTC:
        // relabel, don't convert.
        (DataType::Timestamp(a, _), DataType::Timestamp(b, _)) if a == b => {
            make_array(col.to_data().into_builder().data_type(target.clone()).build()?)
        }
        _ => cast(col, &target).with_context(|| format!("cast {} to {target}", col.data_type()))?,
    };
    Ok((flex_type, arr))
}

/// Whether any node (or a list's first offset) starts past zero — i.e. the array
/// is a slice whose buffers carry bytes outside it.
fn is_sliced(d: &ArrayData) -> bool {
    let first_offset_nonzero = match d.data_type() {
        DataType::List(_) | DataType::Map(_, _) | DataType::Utf8 | DataType::Binary => {
            d.len() > 0 && d.buffers()[0].typed_data::<i32>()[0] != 0
        }
        DataType::LargeList(_) | DataType::LargeUtf8 | DataType::LargeBinary => {
            d.len() > 0 && d.buffers()[0].typed_data::<i64>()[0] != 0
        }
        _ => false,
    };
    d.offset() != 0 || first_offset_nonzero || d.child_data().iter().any(is_sliced)
}

/// Copy a sliced array into fresh buffers starting at zero.
fn unslice(arr: ArrayRef) -> Result<ArrayRef> {
    if !is_sliced(&arr.to_data()) {
        return Ok(arr);
    }
    let indices = arrow::array::UInt32Array::from_iter_values(0..arr.len() as u32);
    Ok(arrow::compute::take(arr.as_ref(), &indices, None)?)
}

/// Write NaN into the value slots of a float column's null rows (validity is
/// unchanged), so a reader that looks at the values buffer alone (a zero-copy
/// typed-array view) sees "no data" rather than whatever the slot held.
fn nan_in_null_slots(arr: ArrayRef) -> ArrayRef {
    use arrow::array::{AsArray, Float32Array, Float64Array};
    use arrow::datatypes::{Float32Type, Float64Type};
    if arr.null_count() == 0 {
        return arr;
    }
    match arr.data_type() {
        DataType::Float32 => {
            let a = arr.as_primitive::<Float32Type>();
            let values: Vec<f32> = a.iter().map(|v| v.unwrap_or(f32::NAN)).collect();
            Arc::new(Float32Array::new(values.into(), a.nulls().cloned()))
        }
        DataType::Float64 => {
            let a = arr.as_primitive::<Float64Type>();
            let values: Vec<f64> = a.iter().map(|v| v.unwrap_or(f64::NAN)).collect();
            Arc::new(Float64Array::new(values.into(), a.nulls().cloned()))
        }
        _ => arr,
    }
}

/// Bytes of each of a node's buffers that belong to it (builders may over-allocate).
fn used_lens(d: &ArrayData) -> Vec<usize> {
    let n = d.len();
    let have: Vec<usize> = d.buffers().iter().map(|b| b.len()).collect();
    let want: Vec<usize> = match d.data_type() {
        DataType::Boolean => vec![n.div_ceil(8)],
        DataType::Utf8 | DataType::Binary => {
            let end = if n > 0 { d.buffers()[0].typed_data::<i32>()[n] as usize } else { 0 };
            vec![(n + 1) * 4, end]
        }
        DataType::LargeUtf8 | DataType::LargeBinary => {
            let end = if n > 0 { d.buffers()[0].typed_data::<i64>()[n] as usize } else { 0 };
            vec![(n + 1) * 8, end]
        }
        DataType::List(_) | DataType::Map(_, _) => vec![(n + 1) * 4],
        DataType::LargeList(_) => vec![(n + 1) * 8],
        DataType::Dictionary(k, _) => vec![n * k.primitive_width().unwrap_or(4)],
        dt => match dt.primitive_width() {
            Some(w) => vec![n * w],
            None => have.clone(),
        },
    };
    have.iter().zip(want.iter().chain(std::iter::repeat(&usize::MAX))).map(|(&h, &w)| h.min(w)).collect()
}

struct Writer<'a> {
    data: Vec<u8>,
    opts: &'a EncodeOptionsV4,
}

impl Writer<'_> {
    fn buffer(&mut self, column_start: usize, raw: &[u8]) -> Result<BufV4> {
        let (codec, stored) = compress(raw, self.opts)?;
        self.data.resize(align_up(self.data.len()), 0);
        let offset = (self.data.len() - column_start) as u64;
        self.data.extend_from_slice(&stored);
        Ok(BufV4 { offset, len: stored.len() as u64, raw_len: raw.len() as u64, codec })
    }

    fn node(&mut self, column_start: usize, d: &ArrayData) -> Result<NodeV4> {
        let validity = match d.nulls().filter(|n| n.null_count() > 0) {
            Some(nulls) => {
                let bits = nulls.inner().sliced(); // bit offset 0
                Some(self.buffer(column_start, &bits.as_slice()[..d.len().div_ceil(8)])?)
            }
            None => None,
        };
        let buffers = d
            .buffers()
            .iter()
            .zip(used_lens(d))
            .map(|(b, n)| self.buffer(column_start, &b.as_slice()[..n]))
            .collect::<Result<_>>()?;
        let children = d.child_data().iter().map(|c| self.node(column_start, c)).collect::<Result<_>>()?;
        Ok(NodeV4 { len: d.len() as u64, null_count: d.null_count() as u64, validity, buffers, children })
    }
}

/// A column to encode: name, array, nullable. Columns may differ in length.
pub type ColumnInput = (String, ArrayRef, bool);

/// Encode a batch as SHD4 (see the module docs).
pub fn encode_shard_v4(batch: &RecordBatch, epoch_count: u32, entity_count: u32, opts: &EncodeOptionsV4) -> Result<Bytes> {
    encode(&batch_columns(batch), epoch_count, entity_count, None, opts)
}

/// Encode columns of possibly different lengths (e.g. a per-entity id beside
/// per-epoch values), which a `RecordBatch` can't hold.
pub fn encode_shard_v4_columns(
    columns: &[ColumnInput],
    epoch_count: u32,
    entity_count: u32,
    bloom: Option<(&[u8], f64)>,
    opts: &EncodeOptionsV4,
) -> Result<Bytes> {
    encode(columns, epoch_count, entity_count, bloom, opts)
}

fn batch_columns(batch: &RecordBatch) -> Vec<ColumnInput> {
    batch
        .schema()
        .fields()
        .iter()
        .zip(batch.columns())
        .map(|(f, c)| (f.name().clone(), c.clone(), f.is_nullable()))
        .collect()
}

/// [`encode_shard_v4`] with an embedded Bloom filter (base64 in the header).
pub fn encode_shard_v4_with_bloom(
    batch: &RecordBatch,
    epoch_count: u32,
    entity_count: u32,
    bloom_bytes: &[u8],
    bloom_fp_rate: f64,
    opts: &EncodeOptionsV4,
) -> Result<Bytes> {
    encode(&batch_columns(batch), epoch_count, entity_count, Some((bloom_bytes, bloom_fp_rate)), opts)
}

fn encode(
    input: &[ColumnInput],
    epoch_count: u32,
    entity_count: u32,
    bloom: Option<(&[u8], f64)>,
    opts: &EncodeOptionsV4,
) -> Result<Bytes> {
    use base64::{engine::general_purpose::STANDARD, Engine as _};

    // Physical columns: List<Struct> shredded into one column per member, everything
    // else canonical.
    let mut physical: Vec<(String, FlexDataType, bool, ArrayRef)> = Vec::new();
    let mut struct_groups = Vec::new();
    for (field_name, col, nullable) in input {
        if let Some(members) = struct_list_members(col.data_type()) {
            let list = col
                .as_any()
                .downcast_ref::<ListArray>()
                .ok_or_else(|| anyhow!("column '{field_name}' is List<Struct> but not a ListArray"))?;
            let mut names = Vec::new();
            for (name, arr) in shred_members(field_name, list, members)? {
                let (flex_type, arr) = canonical(&arr)?;
                names.push(name.clone());
                physical.push((name, flex_type, true, arr));
            }
            struct_groups.push(StructGroup { name: field_name.clone(), members: names });
        } else {
            let (flex_type, arr) = canonical(col)?;
            physical.push((field_name.clone(), flex_type, *nullable, arr));
        }
    }
    let mut seen = std::collections::HashSet::new();
    for (name, ..) in &physical {
        ensure!(seen.insert(name.as_str()), "duplicate physical column name '{name}'");
    }

    let schema = Schema::new(
        physical.iter().map(|(name, _, nullable, arr)| Field::new(name, arr.data_type().clone(), *nullable)).collect::<Vec<_>>(),
    );
    let mut w = Writer { data: Vec::new(), opts };
    let mut columns = Vec::with_capacity(physical.len());
    for (name, flex_type, nullable, arr) in physical {
        let arr = nan_in_null_slots(unslice(arr)?);
        w.data.resize(align_up(w.data.len()), 0);
        let start = w.data.len();
        let node = w.node(start, &arr.to_data())?;
        columns.push(ColumnV4Header {
            name,
            data_type: flex_type,
            nullable,
            offset: start as u64,
            length: (w.data.len() - start) as u64,
            node,
        });
    }

    let schema_fb = arrow::ipc::convert::IpcSchemaEncoder::new().schema_to_fb(&schema);
    let schema_fb = schema_fb.finished_data();
    let header = ShardV4Header {
        version: 4,
        epoch_count,
        entity_count,
        arrow_schema: STANDARD.encode(lz4_compress(schema_fb)?),
        arrow_schema_len: schema_fb.len() as u64,
        columns,
        bloom_filter: bloom.map(|(b, _)| STANDARD.encode(b)),
        bloom_fp_rate: bloom.map(|(_, fp)| fp),
        struct_groups,
    };
    let json = serde_json::to_vec(&header)?;
    let data_start = align_up(8 + json.len());
    let mut out = Vec::with_capacity(data_start + w.data.len());
    out.extend_from_slice(SHARD_V4_MAGIC);
    out.extend_from_slice(&(json.len() as u32).to_le_bytes());
    out.extend_from_slice(&json);
    out.resize(data_start, 0);
    out.extend_from_slice(&w.data);
    Ok(Bytes::from(out))
}

// ── Decoding ────────────────────────────────────────────────────────────────

/// Parse an SHD4 header from the bytes after the 8-byte preamble.
pub fn parse_header(json: &[u8]) -> Result<(ShardV4Header, SchemaRef)> {
    use base64::{engine::general_purpose::STANDARD, Engine as _};
    let header: ShardV4Header = serde_json::from_slice(json).context("parse SHD4 header")?;
    ensure!(header.version == 4, "unsupported SHD4 header version {}", header.version);
    let packed = STANDARD.decode(&header.arrow_schema).context("SHD4 arrow_schema base64")?;
    let mut fb = vec![0u8; header.arrow_schema_len as usize];
    lz4_decompress(&packed, &mut fb).context("SHD4 arrow_schema")?;
    let schema = arrow::ipc::root_as_schema(&fb).map_err(|e| anyhow!("SHD4 arrow_schema: {e}"))?;
    let schema = Arc::new(arrow::ipc::convert::fb_to_schema(schema));
    ensure!(schema.fields().len() == header.columns.len(), "SHD4: schema has {} fields for {} columns", schema.fields().len(), header.columns.len());
    Ok((header, schema))
}

/// The shard index (the reader-side [`crate::shard::ShardIndex`]) from a parsed header.
pub fn index_from_header(header: ShardV4Header, schema: &SchemaRef, header_len: usize) -> ShardV3Index {
    let data_start = align_up(8 + header_len) as u64;
    let columns = header
        .columns
        .into_iter()
        .zip(schema.fields().iter())
        .map(|(c, field)| ShardV3ColumnInfo {
            decompressed_len: c.node.raw_bytes().min(u32::MAX as u64) as u32,
            name: c.name,
            data_type: c.data_type,
            nullable: c.nullable,
            offset: data_start + c.offset,
            compressed_len: c.length as u32,
            v4: Some(Arc::new(ColumnV4 { field: field.clone(), node: c.node })),
        })
        .collect();
    ShardV3Index {
        version: 4,
        epoch_count: header.epoch_count,
        entity_count: header.entity_count,
        header_size: data_start as usize,
        columns,
        struct_groups: header.struct_groups,
    }
}

/// Read an SHD4 index (the 8-byte preamble already read and checked).
pub async fn read_index(reader: &dyn AsyncShardReader, path: &str, preamble: &[u8]) -> Result<ShardV3Index> {
    let json_len = u32::from_le_bytes(preamble[4..8].try_into()?) as usize;
    let json = reader.read_range(path, 8, json_len as u64).await?;
    ensure!(json.len() == json_len, "SHD4 header truncated");
    let (header, schema) = parse_header(&json)?;
    Ok(index_from_header(header, &schema, json_len))
}

/// Decode a column from its span (`compressed_len` bytes at `offset`). Compressed
/// buffers decompress into aligned buffers. Raw buffers are zero-copy slices of
/// `span` when the whole column is stored raw; otherwise they are copied too, so the
/// decoded array doesn't keep the column's compressed bytes alive.
pub fn decode_column(col: &ColumnV4, span: &Buffer) -> Result<ArrayRef> {
    let copy_raw = !all_raw(&col.node);
    Ok(make_array(build(col.field.data_type(), &col.node, span, copy_raw)?))
}

fn all_raw(node: &NodeV4) -> bool {
    node.validity.iter().chain(&node.buffers).all(|b| b.codec == Codec::None) && node.children.iter().all(all_raw)
}

fn buffer(b: &BufV4, span: &Buffer, copy_raw: bool) -> Result<Buffer> {
    let (start, len, raw) = (b.offset as usize, b.len as usize, b.raw_len as usize);
    ensure!(start + len <= span.len(), "SHD4 buffer {start}+{len} past the column's {} bytes", span.len());
    let src = &span.as_slice()[start..start + len];
    Ok(match b.codec {
        Codec::None => {
            ensure!(len == raw, "SHD4 raw buffer: {len} stored bytes, {raw} expected");
            if copy_raw {
                Buffer::from(src)
            } else {
                span.slice_with_length(start, len)
            }
        }
        Codec::Lz4 | Codec::Zstd => {
            let mut out = MutableBuffer::from_len_zeroed(raw);
            if b.codec == Codec::Lz4 {
                lz4_decompress(src, out.as_slice_mut())?;
            } else {
                zstd_decompress(src, out.as_slice_mut())?;
            }
            out.into()
        }
    })
}

fn child_types(dt: &DataType) -> Vec<DataType> {
    match dt {
        DataType::List(f) | DataType::LargeList(f) | DataType::FixedSizeList(f, _) | DataType::Map(f, _) => {
            vec![f.data_type().clone()]
        }
        DataType::Struct(fields) => fields.iter().map(|f| f.data_type().clone()).collect(),
        DataType::Dictionary(_, values) => vec![(**values).clone()],
        _ => vec![],
    }
}

fn build(dt: &DataType, node: &NodeV4, span: &Buffer, copy_raw: bool) -> Result<ArrayData> {
    let len = node.len as usize;
    let nulls = match &node.validity {
        Some(b) => Some(NullBuffer::new(BooleanBuffer::new(buffer(b, span, copy_raw)?, 0, len))),
        None => None,
    };
    let buffers = node.buffers.iter().map(|b| buffer(b, span, copy_raw)).collect::<Result<Vec<_>>>()?;
    let types = child_types(dt);
    if types.len() != node.children.len() {
        bail!("SHD4: {dt} has {} children, node has {}", types.len(), node.children.len());
    }
    let children = types.iter().zip(&node.children).map(|(t, c)| build(t, c, span, copy_raw)).collect::<Result<Vec<_>>>()?;
    let data = ArrayDataBuilder::new(dt.clone())
        .len(len)
        .nulls(nulls)
        .buffers(buffers)
        .child_data(children)
        .align_buffers(true)
        .build()
        .with_context(|| format!("SHD4: rebuild {dt}"))?;
    Ok(data)
}
