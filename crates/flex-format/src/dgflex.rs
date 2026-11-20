//! DGF (DGFlex Binary) reader.
//!
//! Decodes .dgf base files into tabular data with cell IDs, static columns,
//! and temporal shard support. Skips GPU mesh data (mesh lives in external DGM1 files).
//! Pre-builds static column arrays and cell ID arrays at load time.
//!
//! Mirrors h3flex.rs exactly — the only difference is the identity column name:
//! `_dg_cell_id` instead of `h3_cell_id`.

use std::sync::Arc;

use arrow::array::*;
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use arrow::record_batch::RecordBatch;
use byteorder::{ByteOrder, LittleEndian, ReadBytesExt};

pub use crate::common::gunzip;
use crate::common::{ColumnData, ColumnDef, FlexType, arrow_data_type};

// ═══════════════════════════════════════════════════════════
//  Header and data structures
// ═══════════════════════════════════════════════════════════

#[allow(dead_code)]
#[derive(Debug, Clone)]
pub struct DgfHeader {
    pub version: u16,
    pub cell_count: u32,
    pub col_count: u16,
    pub flags: u16,
    pub epoch_count: u16,
    pub epoch_interval: u32,
    pub row_count: u32,
}

/// Decoded DGF base data with pre-built Arrow arrays.
pub struct DgfData {
    pub header: DgfHeader,
    pub schema: Vec<ColumnDef>,
    #[allow(dead_code)]
    pub dictionary: Vec<String>,
    /// DG cell IDs as raw u64 (not strings — saves memory)
    #[allow(dead_code)]
    pub cell_ids_raw: Vec<u64>,
    /// For row-level DGF: maps each row → cell index
    #[allow(dead_code)]
    pub cell_index: Option<Vec<u32>>,
    pub is_row_level: bool,
    /// Number of data rows (cell count in cell-level mode, row count in row-level mode)
    pub data_count: usize,
    pub static_columns: Vec<(String, ColumnData)>,
    pub temporal_columns: Vec<(String, ColumnData)>,
    /// Pre-built cell ID array — shared zero-copy across all epoch batch constructions
    pub prebuilt_cell_ids: Arc<UInt64Array>,
    /// Pre-built static column Arrow arrays — shared zero-copy
    pub prebuilt_static: Vec<Arc<dyn Array>>,
}

impl std::fmt::Debug for DgfData {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DgfData")
            .field("header", &self.header)
            .field("data_count", &self.data_count)
            .field("is_row_level", &self.is_row_level)
            .field("static_columns", &self.static_columns.len())
            .field("temporal_columns", &self.temporal_columns.len())
            .finish()
    }
}

// ═══════════════════════════════════════════════════════════
//  Base file reading
// ═══════════════════════════════════════════════════════════

/// Read the DGF base file — all columns.
pub fn read_dgf_base(buf: &[u8]) -> anyhow::Result<DgfData> {
    read_dgf_inner(buf, None)
}

/// Read the DGF base file with column pruning.
/// Only decodes static columns whose names appear in `projected_columns`.
/// `_dg_cell_id` is always force-included regardless of the projection list.
pub fn read_dgf_base_projected(buf: &[u8], projected_columns: &[String]) -> anyhow::Result<DgfData> {
    read_dgf_inner(buf, Some(projected_columns))
}

fn read_dgf_inner(buf: &[u8], projected_columns: Option<&[String]>) -> anyhow::Result<DgfData> {
    // Transparently decompress gzip-wrapped files (.dgf.gz)
    let decompressed;
    let buf = if buf.len() >= 2 && buf[0] == 0x1f && buf[1] == 0x8b {
        decompressed = crate::common::gunzip(buf)?;
        decompressed.as_ref()
    } else {
        buf
    };

    anyhow::ensure!(buf.len() >= 4, "DGF too short");
    let magic = &buf[0..4];

    let mut names = projected_columns.map(|s| s.to_vec());
    if let Some(ref mut n) = names {
        if !n.contains(&"_dg_cell_id".to_string()) {
            n.push("_dg_cell_id".to_string());
        }
    }

    if magic == b"SHD4" || magic == b"SHD3" || magic == b"SHD2" {
        return read_dgf_shd3(buf, names.as_deref());
    }
    anyhow::bail!("Invalid DGF magic: {:?}. Only SHD4/SHD3/SHD2 supported.", magic);
}

fn read_dgf_shd3(buf: &[u8], names: Option<&[String]>) -> anyhow::Result<DgfData> {
    let base = crate::base_reader::read_flex_base_shd3(buf, names)?;

    let mut schema_cols = Vec::new();
    let static_columns = Vec::new();
    let mut cell_ids_raw = Vec::new();
    let mut dictionary = Vec::new();
    let mut prebuilt_static = Vec::new();

    if let Some(dg_arr) = base.arrays.get("_dg_cell_id") {
        let u64_arr = arrow::array::UInt64Array::from(dg_arr.to_data());
        cell_ids_raw = u64_arr.values().to_vec();
    }

    for col_cfg in &base.schema_columns {
        let name = &col_cfg.name;
        if name == "_dg_cell_id" {
            continue;
        }
        // If a projection was applied, skip columns that weren't requested.
        // (They won't be in base.arrays either; skipping avoids spurious zero-fills.)
        if let Some(ref ns) = names {
            if !ns.contains(name) {
                continue;
            }
        }

        let flex_type = match col_cfg.data_type {
            crate::shard_v3_types::FlexDataType::Float32 => FlexType::Float32,
            crate::shard_v3_types::FlexDataType::Float64 => FlexType::Float64,
            crate::shard_v3_types::FlexDataType::Int8 => FlexType::Int8,
            crate::shard_v3_types::FlexDataType::Int16 => FlexType::Int16,
            crate::shard_v3_types::FlexDataType::Int32 => FlexType::Int32,
            crate::shard_v3_types::FlexDataType::Int64 => FlexType::Int64,
            crate::shard_v3_types::FlexDataType::UInt8 => FlexType::Uint8,
            crate::shard_v3_types::FlexDataType::UInt16 => FlexType::Uint16,
            crate::shard_v3_types::FlexDataType::UInt32 => FlexType::Uint32,
            crate::shard_v3_types::FlexDataType::UInt64 => FlexType::Uint64,
            crate::shard_v3_types::FlexDataType::Boolean => FlexType::Boolean,
            crate::shard_v3_types::FlexDataType::Utf8 => FlexType::Enum16,
            crate::shard_v3_types::FlexDataType::DictString => FlexType::Enum16,
            crate::shard_v3_types::FlexDataType::DictString32 => FlexType::Enum32,
            crate::shard_v3_types::FlexDataType::TimestampS => FlexType::TimestampS,
            crate::shard_v3_types::FlexDataType::TimestampMs => FlexType::TimestampS,
            crate::shard_v3_types::FlexDataType::TimestampUs => FlexType::TimestampS,
            crate::shard_v3_types::FlexDataType::TimestampNs => FlexType::TimestampS,
            crate::shard_v3_types::FlexDataType::DictListFloat16 => FlexType::DictListFloat16,
            crate::shard_v3_types::FlexDataType::ListInt8 => FlexType::ListInt8,
            crate::shard_v3_types::FlexDataType::ListInt16 => FlexType::ListInt16,
            crate::shard_v3_types::FlexDataType::ListInt32 => FlexType::ListInt32,
            crate::shard_v3_types::FlexDataType::ListInt64 => FlexType::ListInt64,
            crate::shard_v3_types::FlexDataType::ListUInt8 => FlexType::ListUInt8,
            crate::shard_v3_types::FlexDataType::ListUInt16 => FlexType::ListUInt16,
            crate::shard_v3_types::FlexDataType::ListUInt32 => FlexType::ListUInt32,
            crate::shard_v3_types::FlexDataType::ListUInt64 => FlexType::ListUInt64,
            crate::shard_v3_types::FlexDataType::ListFloat32 => FlexType::ListFloat32,
            crate::shard_v3_types::FlexDataType::ListFloat64 => FlexType::ListFloat64,
            crate::shard_v3_types::FlexDataType::ListBoolean => FlexType::ListBoolean,
            crate::shard_v3_types::FlexDataType::ListString => FlexType::ListString,
            crate::shard_v3_types::FlexDataType::ListTimestampS => FlexType::ListTimestampS,
            crate::shard_v3_types::FlexDataType::ListTimestampMs => FlexType::ListTimestampMs,
            crate::shard_v3_types::FlexDataType::ListTimestampUs => FlexType::ListTimestampUs,
            crate::shard_v3_types::FlexDataType::ListTimestampNs => FlexType::ListTimestampNs,
            crate::shard_v3_types::FlexDataType::Polygon => crate::common::FlexType::Polygon,
            crate::shard_v3_types::FlexDataType::MultiPolygon => crate::common::FlexType::MultiPolygon,
            // Unknown (forward-compat) columns can't be represented — skip.
            crate::shard_v3_types::FlexDataType::Unknown => continue,
        };

        if let Some(arr) = base.arrays.get(name) {
            // A zero-length array in a non-empty dataset is a temporal stub — the column
            // exists in the SHD3 schema header but has no data (decompressed_len == 0).
            // Real data lives in shard files. Mark it temporal so dgf_to_record_batch
            // null-fills it when no shard is loaded, and uses shard data when provided.
            let is_temporal_stub = arr.len() == 0 && base.entity_count > 0;
            if is_temporal_stub {
                schema_cols.push(ColumnDef { name: name.clone(), flex_type: flex_type.clone(), temporal: true });
                continue; // not in prebuilt_static — shard data provides this column
            }

            schema_cols.push(ColumnDef { name: name.clone(), flex_type: flex_type.clone(), temporal: false });
            prebuilt_static.push(arr.clone());

            if col_cfg.data_type == crate::shard_v3_types::FlexDataType::DictString {
                let data = arr.to_data();
                if let Some(values_data) = data.child_data().get(0) {
                    let offsets = values_data.buffers()[0].typed_data::<i32>();
                    let bytes = values_data.buffers()[1].as_slice();
                    let dict_len = values_data.len();

                    let mut dict = Vec::with_capacity(dict_len);
                    for i in 0..dict_len {
                        let start = offsets[i] as usize;
                        let end = offsets[i + 1] as usize;
                        let s = std::str::from_utf8(&bytes[start..end]).unwrap_or("");
                        dict.push(s.to_string());
                    }
                    if dictionary.is_empty() {
                        dictionary = dict;
                    }
                }
            }
        } else {
            let zero = crate::common::zero_array(&flex_type, base.entity_count);
            prebuilt_static.push(zero);
        }
    }

    // Second pass: null-fill any projected columns that weren't in the SHD3 schema at all.
    if let Some(ref ns) = names {
        for requested_name in ns.iter() {
            if requested_name.as_str() == "_dg_cell_id" { continue; }
            if schema_cols.iter().any(|c| c.name == *requested_name) { continue; }
            // Truly absent from the file — null array of Float32 as placeholder
            schema_cols.push(ColumnDef {
                name: requested_name.clone(),
                flex_type: FlexType::Float32,
                temporal: false,
            });
            prebuilt_static.push(
                arrow::array::new_null_array(&arrow::datatypes::DataType::Float32, base.entity_count)
            );
        }
    }

    let prebuilt_cell_ids = Arc::new(UInt64Array::from(cell_ids_raw.clone()));

    let header = DgfHeader {
        version: 3,
        cell_count: base.entity_count as u32,
        col_count: base.schema_columns.len() as u16,
        flags: 0,
        epoch_count: base.epoch_count as u16,
        epoch_interval: 0,
        row_count: base.entity_count as u32,
    };

    Ok(DgfData {
        header,
        schema: schema_cols,
        dictionary,
        cell_ids_raw,
        cell_index: None,
        is_row_level: false,
        data_count: base.entity_count,
        static_columns,
        temporal_columns: Vec::new(),
        prebuilt_cell_ids,
        prebuilt_static,
    })
}

// ═══════════════════════════════════════════════════════════
//  Schema construction
// ═══════════════════════════════════════════════════════════

/// Build Arrow schema from DGF data.
///
/// Field order contract (cross-format invariant):
///   1. `_dg_cell_id` — UInt64, non-nullable, always first
///   2. Static attribute columns in schema order
///   3. Temporal attribute columns in schema order
///   4. `_epoch` — UInt32 (virtual, always third-to-last)
///   5. `_epoch_start` — Timestamp(Second, UTC) (virtual, always second-to-last)
///   6. `_epoch_end` — Timestamp(Second, UTC) (virtual, always last)
pub fn dgf_arrow_schema(data: &DgfData) -> SchemaRef {
    let mut fields = Vec::new();

    // DGF identity field: _dg_cell_id. Native UInt64, non-nullable.
    fields.push(Field::new("_dg_cell_id", DataType::UInt64, false));

    // Static + temporal columns + virtual epoch columns (via shared helper)
    fields.extend(crate::common::flex_schema_to_arrow_fields(&data.schema, None, &[]));

    Arc::new(Schema::new(fields))
}

// ═══════════════════════════════════════════════════════════
//  DgfData impl — manifest skeleton and temporal injection
// ═══════════════════════════════════════════════════════════

impl DgfData {
    /// Inject temporal columns from manifest descriptions.
    /// - If a column is already in the schema but marked static (e.g. null-filled by the
    ///   second-pass in the base reader for a projected column absent from the file),
    ///   this corrects it to temporal and removes it from prebuilt_static so it is
    ///   not treated as a static column during batch assembly.
    /// - Columns not yet in the schema are added normally.
    /// Skips `_dg_cell_id` — it is the identity column, not an attribute.
    pub fn inject_temporal_columns(&mut self, columns: &[(String, String, bool)]) {
        // Step 1: fix any columns that were incorrectly inserted as static by the
        // null-fill second pass in read_dgf_shd3 (projected but absent from base file).
        let mut any_corrected = false;
        for (name, _, temporal) in columns {
            if !temporal || name.as_str() == "_dg_cell_id" { continue; }
            if let Some(col) = self.schema.iter_mut().find(|c| c.name == *name) {
                if !col.temporal {
                    col.temporal = true;
                    any_corrected = true;
                }
            }
        }
        // Rebuild prebuilt_static to only include columns still marked static.
        // The original prebuilt_static maps 1:1 to schema columns in order.
        if any_corrected {
            let mut new_prebuilt = Vec::new();
            let mut arr_idx = 0;
            for col in &self.schema {
                if arr_idx >= self.prebuilt_static.len() { break; }
                if col.temporal {
                    arr_idx += 1; // skip the null-fill entry for this now-temporal column
                } else {
                    new_prebuilt.push(self.prebuilt_static[arr_idx].clone());
                    arr_idx += 1;
                }
            }
            self.prebuilt_static = new_prebuilt;
        }

        // Step 2: add any temporal columns not yet in the schema at all.
        crate::common::inject_temporal_columns(&mut self.schema, columns, &["_dg_cell_id"]);
    }

    /// Build a metadata-only DgfData skeleton from manifest columns for streaming datasets.
    /// Skips `_dg_cell_id`. All other columns are marked temporal: true.
    /// Returns zero-data DgfData with data_count = 0.
    pub fn from_manifest_skeleton(columns: &[(String, String, bool)]) -> Self {
        let mut schema = Vec::new();
        for (name, type_str, _temporal) in columns {
            if name == "_dg_cell_id" { continue; }
            schema.push(ColumnDef {
                name: name.clone(),
                flex_type: FlexType::from_type_str(type_str),
                temporal: true,
            });
        }

        Self {
            header: DgfHeader {
                version: 2,
                cell_count: 0,
                col_count: schema.len() as u16,
                flags: 0,
                epoch_count: 0,
                epoch_interval: 0,
                row_count: 0,
            },
            schema,
            dictionary: Vec::new(),
            cell_ids_raw: Vec::new(),
            cell_index: None,
            is_row_level: false,
            data_count: 0,
            static_columns: Vec::new(),
            temporal_columns: Vec::new(),
            prebuilt_cell_ids: Arc::new(UInt64Array::from(vec![0u64; 0])),
            prebuilt_static: Vec::new(),
        }
    }
}

// ═══════════════════════════════════════════════════════════
//  Epoch batch assembly
// ═══════════════════════════════════════════════════════════

/// Build an Arrow RecordBatch for one epoch of DGF data.
/// Uses pre-built static arrays (zero per-epoch allocation for static cols).
///
/// `temporal_values` — external shard data for N temporal attributes:
///   - `Some(&[("attr_name", Arc<dyn Array>), ...])` → use external shard values
///   - `None` → use embedded temporal columns from the base file
pub fn dgf_to_record_batch(
    data: &DgfData,
    epoch: u32,
    local_epoch: usize,
    temporal_values: Option<&[(&str, Arc<dyn Array>)]>,
    start_timestamp: u64,
    epoch_interval: u64,
    override_schema: Option<SchemaRef>,
) -> anyhow::Result<RecordBatch> {
    dgf_to_record_batch_with_count(
        data, epoch, local_epoch, temporal_values, start_timestamp, epoch_interval, override_schema, None,
    )
}

/// As [`dgf_to_record_batch`], with the shard's entity count stated by the caller.
///
/// A streaming shard holds `epoch_count × N` rows, epoch-major (row `e·N + i`),
/// and its entity order is its own. `data_count` is that file's `N` (the SHD4
/// header's `entity_count`, or column length / `epoch_count`); pass it whenever
/// the shard may hold more than one epoch. `None` keeps the legacy inference,
/// which is only right for single-epoch files.
pub fn dgf_to_record_batch_with_count(
    data: &DgfData,
    epoch: u32,
    local_epoch: usize,
    temporal_values: Option<&[(&str, Arc<dyn Array>)]>,
    start_timestamp: u64,
    epoch_interval: u64,
    override_schema: Option<SchemaRef>,
    data_count: Option<usize>,
) -> anyhow::Result<RecordBatch> {
    let dc = if let Some(n) = data_count {
        n
    } else if data.data_count == 0 {
        // Stream inference fallback (single-epoch files only): infer entity count from first temporal array
        temporal_values
            .and_then(|t| t.first().map(|(_, arr)| arr.len()))
            .unwrap_or(0)
            / std::cmp::max(1, local_epoch + 1)
    } else {
        data.data_count
    };
    let schema = override_schema.unwrap_or_else(|| dgf_arrow_schema(data));
    let mut arrays: Vec<Arc<dyn Array>> = Vec::new();

    // _dg_cell_id — pre-built, or mapped from shard if streaming
    if data.prebuilt_cell_ids.len() == dc {
        arrays.push(data.prebuilt_cell_ids.clone() as Arc<dyn Array>);
    } else {
        let mut casted = false;
        let mut debug_len = 0;
        let debug_dc = dc;
        if let Some(attr_values) = temporal_values {
            if let Some((_, values)) = attr_values.iter().find(|(name, _)| *name == "_dg_cell_id") {
                debug_len = values.len();
                if values.len() == dc {
                    arrays.push(values.slice(0, dc));
                    casted = true;
                } else {
                    let start = local_epoch * dc;
                    if start < values.len() {
                        let end = (start + dc).min(values.len());
                        arrays.push(values.slice(start, end - start));
                        casted = true;
                    }
                }
            }
        }
        if !casted {
            // Streaming inference or row-level mode: no cell IDs available at this epoch.
            // Use a zero-filled placeholder so batch assembly can proceed.
            // Callers that need real cell IDs must include "_dg_cell_id" in temporal_values.
            arrays.push(Arc::new(UInt64Array::from(vec![0u64; dc])) as Arc<dyn Array>);
        }
    }

    // Static columns — pre-built, just Arc clone (zero allocation)
    for prebuilt in &data.prebuilt_static {
        arrays.push(prebuilt.clone());
    }

    // Temporal columns — iterate schema-declared temporal cols in order
    if let Some(attr_values) = temporal_values {
        for col in &data.schema {
            if !col.temporal { continue; }
            if let Some((_, values)) = attr_values.iter().find(|(name, _)| *name == col.name) {
                let start = local_epoch * dc;
                if start < values.len() {
                    let end = (start + dc).min(values.len());
                    arrays.push(values.slice(start, end - start));
                } else {
                    arrays.push(arrow::array::new_null_array(&arrow_data_type(col.flex_type), dc));
                }
            } else {
                // Attribute not in shard data — fill with NULLs (not an error)
                arrays.push(arrow::array::new_null_array(&arrow_data_type(col.flex_type), dc));
            }
        }
    } else {
        // Embedded temporals from base file
        for col in &data.schema {
            if !col.temporal { continue; }
            if let Some((_, col_data)) = data.temporal_columns.iter().find(|(n, _)| n == &col.name) {
                let start = local_epoch * dc;
                let end = start + dc;
                arrays.push(crate::common::column_data_slice_to_arrow(
                    col_data, start, end, Some(col), &data.dictionary,
                ));
            } else {
                arrays.push(arrow::array::new_null_array(&arrow_data_type(col.flex_type.clone()), dc));
            }
        }
    }

    // Virtual epoch columns — ALWAYS LAST 3 (cross-format invariant)
    arrays.extend(crate::common::virtual_epoch_arrays(epoch, dc, start_timestamp, epoch_interval));

    // Defense-in-depth: cast any arrays whose type doesn't match the schema
    crate::common::reconcile_batch_types(&mut arrays, &schema);

    Ok(RecordBatch::try_new(schema, arrays)?)
}

// ═══════════════════════════════════════════════════════════
//  Temporal shard encoding schemes — decoders
// ═══════════════════════════════════════════════════════════

/// Decode RLE-encoded temporal shard.
/// RLE format: pairs of (value: f32, count: u16) until we reach total elements.
pub fn decode_rle_shard(buf: &[u8], expected_count: usize) -> Vec<f32> {
    let mut values = Vec::with_capacity(expected_count);
    let mut cursor = std::io::Cursor::new(buf);

    while values.len() < expected_count {
        let val = match cursor.read_f32::<LittleEndian>() {
            Ok(v) => v,
            Err(_) => break,
        };
        let count = match cursor.read_u16::<LittleEndian>() {
            Ok(c) => c as usize,
            Err(_) => break,
        };
        for _ in 0..count {
            values.push(val);
            if values.len() >= expected_count { break; }
        }
    }

    values
}

/// Decode a combined-shard binary file containing multiple temporal attributes.
///
/// **Binary format:**
/// ```text
/// u8                attr_count       — number of temporal attributes
/// u32[attr_count]   block_sizes      — byte size of each attribute's RLE block
/// bytes[block_sizes[0]]              — RLE block for attribute 0
/// bytes[block_sizes[1]]              — RLE block for attribute 1
/// ...
/// ```
///
/// Each attribute block uses per-cell RLE encoding:
/// ```text
/// u32               active_cells     — number of cells with non-zero data
/// For each active cell:
///   u32             cell_idx         — cell index
///   u16             run_count        — number of (runLen, value) pairs
///   For each run:
///     u16           run_len
///     f32           value
/// ```
///
/// Returns `Vec<(String, Arc<Float32Array>)>` — one dense epoch-major array per attribute.
pub fn decode_combined_rle_shard(
    buf: &[u8],
    attr_names: &[String],
    epoch_count: usize,
    cell_count: usize,
) -> Vec<(String, Arc<Float32Array>)> {
    if buf.is_empty() {
        return attr_names
            .iter()
            .map(|n| (n.clone(), Arc::new(Float32Array::from(Vec::<f32>::new()))))
            .collect();
    }

    let mut offset = 0;

    let attr_count = buf[offset] as usize;
    offset += 1;

    let mut block_sizes = Vec::with_capacity(attr_count);
    for _ in 0..attr_count {
        if offset + 4 > buf.len() { break; }
        let size = LittleEndian::read_u32(&buf[offset..offset + 4]) as usize;
        offset += 4;
        block_sizes.push(size);
    }

    let mut results = Vec::with_capacity(attr_count);
    for i in 0..attr_count {
        let block_size = block_sizes.get(i).copied().unwrap_or(0);
        let block_end = (offset + block_size).min(buf.len());
        let block = &buf[offset..block_end];
        offset = block_end;

        let name = if i < attr_names.len() {
            attr_names[i].clone()
        } else {
            format!("attr_{}", i)
        };

        let dense = decode_per_cell_rle_block(block, epoch_count, cell_count);
        results.push((name, Arc::new(Float32Array::from(dense))));
    }

    results
}

/// Decode a single per-cell RLE block into a dense epoch-major array.
///
/// Format: `u32 active_cells`, then for each cell:
///   `u32 cell_idx`, `u16 run_count`, then runs of `(u16 run_len, f32 value)`
fn decode_per_cell_rle_block(buf: &[u8], epoch_count: usize, cell_count: usize) -> Vec<f32> {
    let total = epoch_count * cell_count;
    let mut dense = vec![0.0f32; total];

    if buf.len() < 4 { return dense; }

    let mut cursor = std::io::Cursor::new(buf);
    let active_cells = match cursor.read_u32::<LittleEndian>() {
        Ok(v) => v as usize,
        Err(_) => return dense,
    };

    for _ in 0..active_cells {
        let cell_idx = match cursor.read_u32::<LittleEndian>() {
            Ok(v) => v as usize,
            Err(_) => break,
        };
        let run_count = match cursor.read_u16::<LittleEndian>() {
            Ok(v) => v as usize,
            Err(_) => break,
        };

        let mut epoch = 0usize;
        for _ in 0..run_count {
            let run_len = match cursor.read_u16::<LittleEndian>() {
                Ok(v) => v as usize,
                Err(_) => break,
            };
            let value = match cursor.read_f32::<LittleEndian>() {
                Ok(v) => v,
                Err(_) => break,
            };
            for _ in 0..run_len {
                if epoch >= epoch_count { break; }
                if cell_idx < cell_count {
                    dense[epoch * cell_count + cell_idx] = value;
                }
                epoch += 1;
            }
        }
    }

    dense
}
