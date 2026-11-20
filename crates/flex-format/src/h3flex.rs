//! H3F (H3Flex Binary) reader.
//!
//! Decodes .h3f base files into tabular data with cell IDs, static columns,
//! and temporal shard support. Skips GPU mesh data.
//! Pre-builds static column arrays and cell ID arrays at load time.

use std::sync::Arc;

use arrow::array::*;
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use arrow::record_batch::RecordBatch;
use byteorder::{ByteOrder, LittleEndian, ReadBytesExt};

pub use crate::common::gunzip;
use crate::common::{ColumnData, ColumnDef, FlexType, arrow_data_type};

#[allow(dead_code)]
#[derive(Debug, Clone)]
pub struct H3fHeader {
    pub version: u16,
    pub cell_count: u32,
    pub col_count: u16,
    pub flags: u16,
    pub epoch_count: u16,
    pub epoch_interval: u32,
    pub mesh_vertex_count: u32,
    pub mesh_index_count: u32,
    pub row_count: u32,
}

/// Decoded H3F base data with pre-built Arrow arrays.
pub struct H3fData {
    pub header: H3fHeader,
    pub schema: Vec<ColumnDef>,
    #[allow(dead_code)]
    pub dictionary: Vec<String>,
    /// H3 cell IDs as raw u64 (not strings — saves 8× memory)
    #[allow(dead_code)]
    pub cell_ids_raw: Vec<u64>,
    /// For row-level H3F: maps each row → cell index
    #[allow(dead_code)]
    pub cell_index: Option<Vec<u32>>,
    pub is_row_level: bool,
    /// Number of data rows (rowCount for row-level, cellCount otherwise)
    pub data_count: usize,
    pub static_columns: Vec<(String, ColumnData)>,
    pub temporal_columns: Vec<(String, ColumnData)>,
    // ─── Pre-built Arrow arrays ───
    /// Pre-built cell ID array (zero-copy uint64 bindings natively matching SHD3 chunks)
    pub prebuilt_cell_ids: Arc<UInt64Array>,
    /// Pre-built static column arrays
    pub prebuilt_static: Vec<Arc<dyn Array>>,
}

// Manual Debug
impl std::fmt::Debug for H3fData {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("H3fData")
            .field("header", &self.header)
            .field("data_count", &self.data_count)
            .field("is_row_level", &self.is_row_level)
            .field("static_columns", &self.static_columns.len())
            .field("temporal_columns", &self.temporal_columns.len())
            .finish()
    }
}

/// Read the H3F base file with column pruning.
/// Only decodes static columns whose names appear in `projected_columns`.
/// Cell IDs (`h3_cell_id`) and temporal columns are always included.
pub fn read_h3f_base_projected(buf: &[u8], projected_columns: &[String]) -> anyhow::Result<H3fData> {
    read_h3f_base_inner(buf, Some(projected_columns))
}

/// Read the H3F base file.
pub fn read_h3f_base(buf: &[u8]) -> anyhow::Result<H3fData> {
    read_h3f_base_inner(buf, None)
}

fn read_h3f_base_inner(buf: &[u8], projected_columns: Option<&[String]>) -> anyhow::Result<H3fData> {
    anyhow::ensure!(buf.len() >= 4, "H3F too short");
    let magic = &buf[0..4];
    
    let mut names = projected_columns.map(|s| s.to_vec());
    if let Some(ref mut n) = names {
        if !n.contains(&"h3_cell_id".to_string()) {
            n.push("h3_cell_id".to_string());
        }
    }

    if magic == b"SHD4" || magic == b"SHD3" || magic == b"SHD2" {
        return read_h3f_shd2(buf, names.as_deref());
    }
    anyhow::bail!("Invalid H3F magic: {:?}. Only SHD4/SHD3/SHD2 supported.", magic);
}

fn read_h3f_shd2(buf: &[u8], names: Option<&[String]>) -> anyhow::Result<H3fData> {
    let base = crate::base_reader::read_flex_base_shd3(buf, names)?;

    let mut schema_cols = Vec::new();
    let static_columns = Vec::new(); // legacy
    let mut cell_ids_raw = Vec::new();
    let mut dictionary = Vec::new();
    let mut prebuilt_static = Vec::new();

    if let Some(h3_arr) = base.arrays.get("h3_cell_id") {
        let u64_arr = arrow::array::UInt64Array::from(h3_arr.to_data());
        cell_ids_raw = u64_arr.values().to_vec();
    }

    for col_cfg in &base.schema_columns {
        let name = &col_cfg.name;
        if name == "h3_cell_id" {
            continue;
        }

        let flex_type = match col_cfg.data_type {
            crate::shard_v3_types::FlexDataType::Float32 => crate::common::FlexType::Float32,
            crate::shard_v3_types::FlexDataType::Float64 => crate::common::FlexType::Float64,
            crate::shard_v3_types::FlexDataType::Int8 => crate::common::FlexType::Int8,
            crate::shard_v3_types::FlexDataType::Int16 => crate::common::FlexType::Int16,
            crate::shard_v3_types::FlexDataType::Int32 => crate::common::FlexType::Int32,
            crate::shard_v3_types::FlexDataType::Int64 => crate::common::FlexType::Int64,
            crate::shard_v3_types::FlexDataType::UInt8 => crate::common::FlexType::Uint8,
            crate::shard_v3_types::FlexDataType::UInt16 => crate::common::FlexType::Uint16,
            crate::shard_v3_types::FlexDataType::UInt32 => crate::common::FlexType::Uint32,
            crate::shard_v3_types::FlexDataType::UInt64 => crate::common::FlexType::Uint64,
            crate::shard_v3_types::FlexDataType::Boolean => crate::common::FlexType::Boolean,
            crate::shard_v3_types::FlexDataType::Utf8 => crate::common::FlexType::Enum16,
            crate::shard_v3_types::FlexDataType::DictString => crate::common::FlexType::Enum16,
            crate::shard_v3_types::FlexDataType::DictString32 => crate::common::FlexType::Enum32,
            crate::shard_v3_types::FlexDataType::TimestampS => crate::common::FlexType::TimestampS,
            crate::shard_v3_types::FlexDataType::TimestampMs => crate::common::FlexType::TimestampS,
            crate::shard_v3_types::FlexDataType::TimestampUs => crate::common::FlexType::TimestampS,
            crate::shard_v3_types::FlexDataType::TimestampNs => crate::common::FlexType::TimestampS,
            crate::shard_v3_types::FlexDataType::DictListFloat16 => crate::common::FlexType::DictListFloat16,
            crate::shard_v3_types::FlexDataType::ListInt8 => crate::common::FlexType::ListInt8,
            crate::shard_v3_types::FlexDataType::ListInt16 => crate::common::FlexType::ListInt16,
            crate::shard_v3_types::FlexDataType::ListInt32 => crate::common::FlexType::ListInt32,
            crate::shard_v3_types::FlexDataType::ListInt64 => crate::common::FlexType::ListInt64,
            crate::shard_v3_types::FlexDataType::ListUInt8 => crate::common::FlexType::ListUInt8,
            crate::shard_v3_types::FlexDataType::ListUInt16 => crate::common::FlexType::ListUInt16,
            crate::shard_v3_types::FlexDataType::ListUInt32 => crate::common::FlexType::ListUInt32,
            crate::shard_v3_types::FlexDataType::ListUInt64 => crate::common::FlexType::ListUInt64,
            crate::shard_v3_types::FlexDataType::ListFloat32 => crate::common::FlexType::ListFloat32,
            crate::shard_v3_types::FlexDataType::ListFloat64 => crate::common::FlexType::ListFloat64,
            crate::shard_v3_types::FlexDataType::ListBoolean => crate::common::FlexType::ListBoolean,
            crate::shard_v3_types::FlexDataType::ListString => crate::common::FlexType::ListString,
            crate::shard_v3_types::FlexDataType::ListTimestampS => crate::common::FlexType::ListTimestampS,
            crate::shard_v3_types::FlexDataType::ListTimestampMs => crate::common::FlexType::ListTimestampMs,
            crate::shard_v3_types::FlexDataType::ListTimestampUs => crate::common::FlexType::ListTimestampUs,
            crate::shard_v3_types::FlexDataType::ListTimestampNs => crate::common::FlexType::ListTimestampNs,
            crate::shard_v3_types::FlexDataType::Polygon => crate::common::FlexType::Polygon,
            crate::shard_v3_types::FlexDataType::MultiPolygon => crate::common::FlexType::MultiPolygon,
            // Unknown (forward-compat) columns can't be represented — skip.
            crate::shard_v3_types::FlexDataType::Unknown => continue,
        };

        schema_cols.push(ColumnDef { name: name.clone(), flex_type: flex_type.clone(), temporal: false });

        if let Some(arr) = base.arrays.get(name) {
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

    let prebuilt_cell_ids = Arc::new(UInt64Array::from(
        cell_ids_raw.clone()
    ));

    let header = H3fHeader {
        version: 3,
        cell_count: base.entity_count as u32,
        col_count: base.schema_columns.len() as u16,
        flags: 0,
        epoch_count: base.epoch_count as u16,
        epoch_interval: 0,
        mesh_vertex_count: 0,
        mesh_index_count: 0,
        row_count: base.entity_count as u32,
    };

    Ok(H3fData {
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

/// Build Arrow schema from H3F data.
impl H3fData {
    /// Inject temporal columns from manifest descriptions.
    /// Only adds columns that aren't already present in the base schema.
    pub fn inject_temporal_columns(&mut self, columns: &[(String, String, bool)]) {
        crate::common::inject_temporal_columns(&mut self.schema, columns, &["h3_cell_id"]);
    }

    /// Build a metadata-only H3fData skeleton from manifest columns for streaming datasets.
    pub fn from_manifest_skeleton(
        columns: &[(String, String, bool)],
    ) -> Self {
        let mut schema = Vec::new();
        for (name, type_str, _temporal) in columns {
            if name == "h3_cell_id" { continue; }
            schema.push(ColumnDef {
                name: name.clone(),
                flex_type: FlexType::from_type_str(type_str),
                temporal: true, // Streaming shards contain all columns, none are base static
            });
        }
        
        Self {
            header: H3fHeader {
                version: 2, cell_count: 0, col_count: schema.len() as u16, flags: 0,
                epoch_count: 0, epoch_interval: 0, mesh_vertex_count: 0, mesh_index_count: 0, row_count: 0,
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

pub fn h3f_arrow_schema(data: &H3fData) -> SchemaRef {
    let mut fields = Vec::new();

    // H3F identity field: h3_cell_id. Native UInt64 directly from streaming arrays.
    fields.push(Field::new("h3_cell_id", DataType::UInt64, true));

    // Shared: static columns + temporal columns + virtual epoch columns
    fields.extend(crate::common::flex_schema_to_arrow_fields(
        &data.schema,
        None,
        &[],
    ));

    Arc::new(Schema::new(fields))
}

/// Rows of epoch `local_epoch` from a shard column: the whole array when it
/// holds one row per entity (`n` rows), else rows `local_epoch·n .. +n` of an
/// epoch-major column. `None` when the column doesn't cover that epoch.
fn epoch_slice(values: &Arc<dyn Array>, local_epoch: usize, n: usize) -> Option<Arc<dyn Array>> {
    if values.len() == n {
        return Some(values.clone());
    }
    let start = local_epoch * n;
    (start + n <= values.len()).then(|| values.slice(start, n))
}

/// Build Arrow RecordBatch for one epoch of H3F data.
/// Uses pre-built static arrays (zero per-epoch allocation for static cols).
///
/// `temporal_values` — external shard data for N temporal attributes:
///   - `Some(&[("attr_name", &[f32]), ...])` → use external shard values (1..N attributes)
///   - `None` → use embedded temporal columns from the base file
pub fn h3f_to_record_batch(
    data: &H3fData,
    epoch: u32,
    local_epoch: usize,
    temporal_values: Option<&[(&str, Arc<dyn Array>)]>,
    start_timestamp: u64,
    epoch_interval: u64,
    override_schema: Option<SchemaRef>,
) -> anyhow::Result<RecordBatch> {
    h3f_to_record_batch_with_count(
        data, epoch, local_epoch, temporal_values, start_timestamp, epoch_interval, override_schema, None,
    )
}

/// As [`h3f_to_record_batch`], with the shard's entity count stated by the caller.
///
/// A streaming shard holds `epoch_count × N` rows, epoch-major (row `e·N + i`),
/// and its entity order is its own. `data_count` is that file's `N` (the SHD4
/// header's `entity_count`, or column length / `epoch_count`); pass it whenever
/// the shard may hold more than one epoch. `None` keeps the legacy inference,
/// which is only right for single-epoch files.
pub fn h3f_to_record_batch_with_count(
    data: &H3fData,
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
        // Stream inference fallback (single-epoch files only)
        temporal_values.and_then(|t| t.first().map(|(_, arr)| arr.len())).unwrap_or(0) / std::cmp::max(1, local_epoch + 1)
    } else {
        data.data_count
    };
    let schema = override_schema.unwrap_or_else(|| h3f_arrow_schema(data));
    let mut arrays: Vec<Arc<dyn Array>> = Vec::new();

    // h3_cell_id — pre-built, or mapped from shard if streaming
    if data.prebuilt_cell_ids.len() == dc {
        arrays.push(data.prebuilt_cell_ids.clone() as Arc<dyn Array>);
    } else {
        // Try streaming dynamic cast (either static or temporal)
        let mut casted = false;
        let mut debug_len = 0;
        let debug_dc = dc;
        if let Some(attr_values) = temporal_values {
            if let Some((_, values)) = attr_values.iter().find(|(name, _)| *name == "h3_cell_id") {
                debug_len = values.len();
                if values.len() == dc {
                    // Static column (1 row per cell total)
                    arrays.push(values.slice(0, dc));
                    casted = true;
                } else {
                    // Temporal column (N rows per cell)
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
            anyhow::bail!("Missing or invalid h3_cell_id array in streaming shard. h3_index can NEVER be null. (dc={}, values.len={}, local_epoch={})", debug_dc, debug_len, local_epoch);
        }
    }

    // Static columns — a static stored in the shard wins (its rows follow this
    // file's entity order); otherwise the pre-built base-file array (Arc clone).
    let mut prebuilt = data.prebuilt_static.iter();
    for col in data.schema.iter().filter(|c| !c.temporal) {
        let base = prebuilt.next();
        let from_shard = temporal_values
            .and_then(|tv| tv.iter().find(|(name, _)| *name == col.name))
            .and_then(|(_, values)| epoch_slice(values, local_epoch, dc));
        if let Some(arr) = from_shard {
            arrays.push(arr);
        } else if let Some(arr) = base.filter(|a| a.len() == dc) {
            arrays.push(arr.clone());
        } else {
            arrays.push(arrow::array::new_null_array(&arrow_data_type(col.flex_type), dc));
        }
    }

    // Temporal columns — iterate schema-declared temporal cols in order,
    // matching either external shard values or embedded base-file data.
    if let Some(attr_values) = temporal_values {
        // External shards: match each schema temporal column by name
        for col in &data.schema {
            if !col.temporal { continue; }
            if let Some((_, values)) = attr_values.iter().find(|(name, _)| *name == col.name) {
                let start = local_epoch * dc;
                if start < values.len() {
                    let end = (start + dc).min(values.len());
                    let len = end - start;
                    arrays.push(values.slice(start, len));
                } else {
                    arrays.push(arrow::array::new_null_array(&arrow_data_type(col.flex_type), dc));
                }
            } else {
                // Attribute not in shard data — fill with NULLs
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

    // Virtual epoch columns — ALWAYS LAST 3
    arrays.extend(crate::common::virtual_epoch_arrays(epoch, dc, start_timestamp, epoch_interval));

    // Defense-in-depth: cast any arrays whose type doesn't match the schema
    crate::common::reconcile_batch_types(&mut arrays, &schema);

    Ok(RecordBatch::try_new(schema, arrays)?)
}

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
///     u16           run_len          — number of consecutive epochs with this value
///     f32           value            — the value
/// ```
///
/// Returns `Vec<Vec<f32>>` — one dense `Vec<f32>` per attribute (epoch-major: `epoch * cell_count + cell_idx`).
pub fn decode_combined_rle_shard(
    buf: &[u8],
    attr_names: &[String],
    epoch_count: usize,
    cell_count: usize,
) -> Vec<(String, Arc<arrow::array::Float32Array>)> {
    if buf.is_empty() {
        return attr_names.iter().map(|n| (n.clone(), Arc::new(arrow::array::Float32Array::from(Vec::<f32>::new())))).collect();
    }

    let mut offset = 0;

    // Header: attribute count
    let attr_count = buf[offset] as usize;
    offset += 1;

    // Block sizes
    let mut block_sizes = Vec::with_capacity(attr_count);
    for _ in 0..attr_count {
        if offset + 4 > buf.len() { break; }
        let size = LittleEndian::read_u32(&buf[offset..offset + 4]) as usize;
        offset += 4;
        block_sizes.push(size);
    }

    // Decode each attribute block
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
        results.push((name, Arc::new(arrow::array::Float32Array::from(dense))));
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

