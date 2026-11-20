use std::sync::Arc;
use async_trait::async_trait;
use anyhow::{Result, ensure};
use byteorder::{LittleEndian, ByteOrder};
use arrow::array::*;
use arrow::buffer::{Buffer, NullBuffer, OffsetBuffer, ScalarBuffer};
use arrow::datatypes::{DataType, Field};
use tracing::warn;

use crate::shard_v3_types::*;

/// Generic async reader for SHD3 data.
#[async_trait]
pub trait AsyncShardReader: Send + Sync {
    async fn read_range(&self, path: &str, offset: u64, len: u64) -> Result<Vec<u8>>;
}

/// Read and parse the index of a SHD3 or SHD4 shard.
pub async fn read_shard_index(
    reader: &dyn AsyncShardReader,
    path: &str,
) -> Result<ShardV3Index> {
    // 1. Read static header part (8 bytes: MAGIC + json_len)
    let header_bytes = reader.read_range(path, 0, 8).await?;
    ensure!(header_bytes.len() == 8, "SHD3 header truncated");
    if &header_bytes[0..4] == crate::shard_v4::SHARD_V4_MAGIC {
        return crate::shard_v4::read_index(reader, path, &header_bytes).await;
    }
    ensure!(&header_bytes[0..4] == SHARD_V3_MAGIC, "Invalid SHD3 magic");

    let json_len = LittleEndian::read_u32(&header_bytes[4..8]) as u64;

    // 2. Read the JSON block
    let json_bytes = reader.read_range(path, 8, json_len).await?;
    let schema: ShardV3Schema = serde_json::from_slice(&json_bytes)
        .map_err(|e| anyhow::anyhow!("Failed to parse SHD3 JSON schema: {}", e))?;

    // 3. Compute absolute byte offsets
    let mut columns = Vec::with_capacity(schema.columns.len());
    let mut current_offset = 8 + json_len;

    for col in schema.columns {
        columns.push(ShardV3ColumnInfo {
            name: col.name,
            data_type: col.data_type,
            nullable: col.nullable,
            offset: current_offset,
            compressed_len: col.compressed_len,
            decompressed_len: col.decompressed_len,
            v4: None,
        });
        current_offset += col.compressed_len as u64;
    }

    Ok(ShardV3Index {
        version: 3,
        epoch_count: schema.epoch_count,
        entity_count: schema.entity_count,
        header_size: (8 + json_len) as usize,
        columns,
        struct_groups: schema.struct_groups,
    })
}

/// Load a single column from a SHD3 shard selectively using an already-parsed index.
///
/// Skips header and schema JSON range reads entirely.
pub async fn load_column_selective_with_index(
    reader: &dyn AsyncShardReader,
    path: &str,
    wanted_hash: u32,
    index: &ShardV3Index,
) -> Result<Option<Arc<dyn Array>>> {
    let col = match index.columns.iter().find(|c| crate::common::fnv1a_hash(&c.name) == wanted_hash) {
        Some(c) => c,
        None => return Ok(None),
    };

    let payload = reader.read_range(path, col.offset, col.compressed_len as u64).await?;
    let row_count = index.entity_count as usize * index.epoch_count.max(1) as usize;
    Ok(Some(decode_column_payload(col, payload, row_count)?))
}

/// Load a single column from a SHD3 shard selectively (typed).
pub async fn load_column_selective(
    reader: &dyn AsyncShardReader,
    path: &str,
    wanted_hash: u32,
) -> Result<Option<Arc<dyn Array>>> {
    let index = read_shard_index(reader, path).await?;
    load_column_selective_with_index(reader, path, wanted_hash, &index).await
}

/// Load multiple columns selectively using an already-parsed index.
///
/// Handles `List<Struct>` columns transparently: if a caller requests the hash
/// of a logical struct column name (e.g. `rl_sym_rate`) and the shard's
/// `struct_groups` declares that group, the member columns are loaded and
/// regrouped into a single `List<Struct>` array keyed by the logical name hash.
pub async fn load_columns_selective_with_index(
    reader: &dyn AsyncShardReader,
    path: &str,
    wanted_hashes: &[u32],
    index: &ShardV3Index,
) -> Result<std::collections::HashMap<u32, Arc<dyn Array>>> {
    // Expand wanted_hashes: for each requested struct group, add member hashes.
    let mut expanded_hashes: Vec<u32> = wanted_hashes.to_vec();
    let mut struct_groups_to_regroup: Vec<&crate::shard_v3_types::StructGroup> = Vec::new();
    for group in &index.struct_groups {
        let logical_hash = crate::common::fnv1a_hash(&group.name);
        if wanted_hashes.contains(&logical_hash) {
            for member in &group.members {
                expanded_hashes.push(crate::common::fnv1a_hash(member));
            }
            struct_groups_to_regroup.push(group);
        }
    }

    // Load all physical columns (scalars + struct members).
    let row_count = index.entity_count as usize * index.epoch_count.max(1) as usize;
    let mut name_to_array: std::collections::HashMap<String, Arc<dyn Array>> =
        std::collections::HashMap::new();
    let mut results: std::collections::HashMap<u32, Arc<dyn Array>> =
        std::collections::HashMap::new();

    for col in &index.columns {
        let name_hash = crate::common::fnv1a_hash(&col.name);
        if expanded_hashes.contains(&name_hash) {
            let payload = reader.read_range(path, col.offset, col.compressed_len as u64).await?;
            let array = decode_column_payload(col, payload, row_count)?;
            if wanted_hashes.contains(&name_hash) {
                results.insert(name_hash, array.clone());
            }
            name_to_array.insert(col.name.clone(), array);
        }
    }

    // Regroup struct members → List<Struct> and insert under the logical name hash.
    if !struct_groups_to_regroup.is_empty() {
        let owned: Vec<crate::shard_v3_types::StructGroup> =
            struct_groups_to_regroup.iter().map(|g| (*g).clone()).collect();
        crate::struct_group::regroup_structs(&mut name_to_array, &owned)?;
        for group in &struct_groups_to_regroup {
            if let Some(regrouped) = name_to_array.remove(&group.name) {
                results.insert(crate::common::fnv1a_hash(&group.name), regrouped);
            }
        }
    }

    Ok(results)
}

pub async fn load_columns_selective(
    reader: &dyn AsyncShardReader,
    path: &str,
    wanted_hashes: &[u32],
) -> Result<std::collections::HashMap<u32, Arc<dyn Array>>> {
    let index = read_shard_index(reader, path).await?;
    load_columns_selective_with_index(reader, path, wanted_hashes, &index).await
}

/// Decode a column from the bytes at its `offset..offset + compressed_len`, for
/// either format (SHD3: one gzip stream; SHD4: Arrow buffers, decoded without copies
/// where stored raw).
pub fn decode_column_payload(col: &ShardV3ColumnInfo, payload: Vec<u8>, row_count: usize) -> Result<Arc<dyn Array>> {
    match &col.v4 {
        Some(v4) => crate::shard_v4::decode_column(v4, &Buffer::from_vec(payload)),
        None => decode_column_to_arrow_from_gz(col.data_type, &payload, col.decompressed_len as usize, row_count),
    }
}

pub fn decode_column_to_arrow_from_gz(flex_type: FlexDataType, compressed_gz: &[u8], decompressed_len: usize, row_count: usize) -> Result<Arc<dyn Array>> {
    use flate2::read::GzDecoder;
    use std::io::Read;

    let mut decoder = GzDecoder::new(compressed_gz);
    let mut decompressed = Vec::with_capacity(decompressed_len);

    if compressed_gz.is_empty() {
        // Edge case: empty column
        return decode_column_to_arrow(flex_type, &[], row_count);
    }

    decoder.read_to_end(&mut decompressed)?;
    ensure!(decompressed.len() == decompressed_len, "Gzip decompression size mismatch");

    decode_column_to_arrow(flex_type, &decompressed, row_count)
}

pub fn decode_column_to_arrow(flex_type: FlexDataType, raw: &[u8], row_count: usize) -> Result<Arc<dyn Array>> {
    let array: Arc<dyn Array> = match flex_type {
        FlexDataType::Float32 => {
            let count = raw.len() / 4;
            let mut v = vec![0.0f32; count];
            LittleEndian::read_f32_into(&raw[..count * 4], &mut v);
            Arc::new(Float32Array::from(v))
        }
        FlexDataType::Float64 => {
            let count = raw.len() / 8;
            let mut v = vec![0.0f64; count];
            LittleEndian::read_f64_into(&raw[..count * 8], &mut v);
            Arc::new(Float64Array::from(v))
        }
        FlexDataType::Int32 => {
            let count = raw.len() / 4;
            let mut v = vec![0i32; count];
            LittleEndian::read_i32_into(&raw[..count * 4], &mut v);
            Arc::new(Int32Array::from(v))
        }
        FlexDataType::UInt32 => {
            let count = raw.len() / 4;
            let mut v = vec![0u32; count];
            LittleEndian::read_u32_into(&raw[..count * 4], &mut v);
            Arc::new(UInt32Array::from(v))
        }
        FlexDataType::Boolean => {
            let mut bools: Vec<bool> = Vec::with_capacity(row_count);
            for i in 0..row_count {
                let byte_idx = i / 8;
                let bit_idx = i % 8;
                if byte_idx < raw.len() {
                    bools.push((raw[byte_idx] >> bit_idx) & 1 == 1);
                } else {
                    bools.push(false);
                }
            }
            Arc::new(BooleanArray::from(bools))
        }
        FlexDataType::DictString => {
            decode_dict_string_column(raw).map(|arr| Arc::new(arr) as Arc<dyn Array>)?
        }
        FlexDataType::DictString32 => {
            decode_dict_string32_column(raw).map(|arr| Arc::new(arr) as Arc<dyn Array>)?
        }
        FlexDataType::DictListFloat16 => {
            decode_dict_list_float16_column(raw).map(|arr| Arc::new(arr) as Arc<dyn Array>)?
        }
        FlexDataType::Utf8 => {
            anyhow::bail!("Utf8 fallback not supported in standard decoder; use DictString");
        }
        FlexDataType::UInt8 => {
            Arc::new(UInt8Array::from(raw.to_vec()))
        }
        FlexDataType::Int8 => {
            let v: Vec<i8> = raw.iter().map(|&b| b as i8).collect();
            Arc::new(Int8Array::from(v))
        }
        FlexDataType::UInt16 => {
            let count = raw.len() / 2;
            let mut v = vec![0u16; count];
            for i in 0..count {
                v[i] = LittleEndian::read_u16(&raw[i*2..i*2+2]);
            }
            Arc::new(UInt16Array::from(v))
        }
        FlexDataType::Int16 => {
            let count = raw.len() / 2;
            let mut v = vec![0i16; count];
            for i in 0..count {
                v[i] = LittleEndian::read_i16(&raw[i*2..i*2+2]);
            }
            Arc::new(Int16Array::from(v))
        }
        FlexDataType::Int64 => {
            let count = raw.len() / 8;
            let mut v = vec![0i64; count];
            LittleEndian::read_i64_into(&raw[..count * 8], &mut v);
            Arc::new(Int64Array::from(v))
        }
        FlexDataType::TimestampS => {
            let count = raw.len() / 8;
            let mut v = vec![0i64; count];
            LittleEndian::read_i64_into(&raw[..count * 8], &mut v);
            Arc::new(TimestampSecondArray::from(v).with_timezone("UTC"))
        }
        FlexDataType::TimestampMs => {
            let count = raw.len() / 8;
            let mut v = vec![0i64; count];
            LittleEndian::read_i64_into(&raw[..count * 8], &mut v);
            Arc::new(TimestampMillisecondArray::from(v).with_timezone("UTC"))
        }
        FlexDataType::TimestampUs => {
            let count = raw.len() / 8;
            let mut v = vec![0i64; count];
            LittleEndian::read_i64_into(&raw[..count * 8], &mut v);
            Arc::new(TimestampMicrosecondArray::from(v).with_timezone("UTC"))
        }
        FlexDataType::TimestampNs => {
            let count = raw.len() / 8;
            let mut v = vec![0i64; count];
            LittleEndian::read_i64_into(&raw[..count * 8], &mut v);
            Arc::new(TimestampNanosecondArray::from(v).with_timezone("UTC"))
        }
        FlexDataType::UInt64 => {
            let count = raw.len() / 8;
            let mut v = vec![0u64; count];
            LittleEndian::read_u64_into(&raw[..count * 8], &mut v);
            Arc::new(UInt64Array::from(v))
        }
        FlexDataType::ListInt8 => decode_list_primitive(raw, row_count, DataType::Int8, 1, |b| {
            Arc::new(Int8Array::from(b.iter().map(|&x| x as i8).collect::<Vec<_>>()))
        })?,
        FlexDataType::ListInt16 => decode_list_primitive(raw, row_count, DataType::Int16, 2, |b| {
            let count = b.len() / 2;
            let mut v = vec![0i16; count];
            LittleEndian::read_i16_into(&b[..count * 2], &mut v);
            Arc::new(Int16Array::from(v))
        })?,
        FlexDataType::ListInt32 => decode_list_primitive(raw, row_count, DataType::Int32, 4, |b| {
            let count = b.len() / 4;
            let mut v = vec![0i32; count];
            LittleEndian::read_i32_into(&b[..count * 4], &mut v);
            Arc::new(Int32Array::from(v))
        })?,
        FlexDataType::ListInt64 => decode_list_primitive(raw, row_count, DataType::Int64, 8, |b| {
            let count = b.len() / 8;
            let mut v = vec![0i64; count];
            LittleEndian::read_i64_into(&b[..count * 8], &mut v);
            Arc::new(Int64Array::from(v))
        })?,
        FlexDataType::ListUInt8 => decode_list_primitive(raw, row_count, DataType::UInt8, 1, |b| {
            Arc::new(UInt8Array::from(b.to_vec()))
        })?,
        FlexDataType::ListUInt16 => decode_list_primitive(raw, row_count, DataType::UInt16, 2, |b| {
            let count = b.len() / 2;
            let mut v = vec![0u16; count];
            LittleEndian::read_u16_into(&b[..count * 2], &mut v);
            Arc::new(UInt16Array::from(v))
        })?,
        FlexDataType::ListUInt32 => decode_list_primitive(raw, row_count, DataType::UInt32, 4, |b| {
            let count = b.len() / 4;
            let mut v = vec![0u32; count];
            LittleEndian::read_u32_into(&b[..count * 4], &mut v);
            Arc::new(UInt32Array::from(v))
        })?,
        FlexDataType::ListUInt64 => decode_list_primitive(raw, row_count, DataType::UInt64, 8, |b| {
            let count = b.len() / 8;
            let mut v = vec![0u64; count];
            LittleEndian::read_u64_into(&b[..count * 8], &mut v);
            Arc::new(UInt64Array::from(v))
        })?,
        FlexDataType::ListFloat32 => decode_list_primitive(raw, row_count, DataType::Float32, 4, |b| {
            let count = b.len() / 4;
            let mut v = vec![0.0f32; count];
            LittleEndian::read_f32_into(&b[..count * 4], &mut v);
            Arc::new(Float32Array::from(v))
        })?,
        FlexDataType::ListFloat64 => decode_list_primitive(raw, row_count, DataType::Float64, 8, |b| {
            let count = b.len() / 8;
            let mut v = vec![0.0f64; count];
            LittleEndian::read_f64_into(&b[..count * 8], &mut v);
            Arc::new(Float64Array::from(v))
        })?,
        FlexDataType::ListTimestampS => decode_list_primitive(
            raw, row_count, DataType::Timestamp(arrow::datatypes::TimeUnit::Second, Some("UTC".into())), 8, |b| {
                let count = b.len() / 8;
                let mut v = vec![0i64; count];
                LittleEndian::read_i64_into(&b[..count * 8], &mut v);
                Arc::new(TimestampSecondArray::from(v).with_timezone("UTC"))
            })?,
        FlexDataType::ListTimestampMs => decode_list_primitive(
            raw, row_count, DataType::Timestamp(arrow::datatypes::TimeUnit::Millisecond, Some("UTC".into())), 8, |b| {
                let count = b.len() / 8;
                let mut v = vec![0i64; count];
                LittleEndian::read_i64_into(&b[..count * 8], &mut v);
                Arc::new(TimestampMillisecondArray::from(v).with_timezone("UTC"))
            })?,
        FlexDataType::ListTimestampUs => decode_list_primitive(
            raw, row_count, DataType::Timestamp(arrow::datatypes::TimeUnit::Microsecond, Some("UTC".into())), 8, |b| {
                let count = b.len() / 8;
                let mut v = vec![0i64; count];
                LittleEndian::read_i64_into(&b[..count * 8], &mut v);
                Arc::new(TimestampMicrosecondArray::from(v).with_timezone("UTC"))
            })?,
        FlexDataType::ListTimestampNs => decode_list_primitive(
            raw, row_count, DataType::Timestamp(arrow::datatypes::TimeUnit::Nanosecond, Some("UTC".into())), 8, |b| {
                let count = b.len() / 8;
                let mut v = vec![0i64; count];
                LittleEndian::read_i64_into(&b[..count * 8], &mut v);
                Arc::new(TimestampNanosecondArray::from(v).with_timezone("UTC"))
            })?,
        FlexDataType::ListBoolean => decode_list_boolean(raw, row_count)?,
        FlexDataType::ListString => decode_list_string(raw, row_count)?,
        FlexDataType::Polygon => decode_polygon(raw, row_count)?,
        FlexDataType::MultiPolygon => decode_multi_polygon(raw, row_count)?,
        FlexDataType::Unknown => {
            warn!(row_count, "SHD3 decoder encountered Unknown column type; returning null array");
            arrow::array::new_null_array(&DataType::Null, row_count)
        }
    };

    // Safety crop — parity with v2
    if array.len() > row_count {
        Ok(array.slice(0, row_count))
    } else {
        Ok(array)
    }
}

/// JS-parity Dictionary string decoder: `[dict_count(u16)] [u16 len + utf8 bytes]... [u16 indices...]`
fn decode_dict_string_column(raw: &[u8]) -> Result<arrow::array::DictionaryArray<arrow::datatypes::UInt16Type>> {
    use arrow::array::{StringArray, UInt16Array, UInt16Builder};
    if raw.len() < 2 {
        return Ok(arrow::array::DictionaryArray::try_new(
            UInt16Array::from(Vec::<u16>::new()),
            Arc::new(StringArray::from(Vec::<&str>::new())),
        ).unwrap());
    }

    let dict_count = LittleEndian::read_u16(&raw[0..2]) as usize;
    let mut pos = 2;
    let mut dict_values = Vec::with_capacity(dict_count);

    for _ in 0..dict_count {
        ensure!(pos + 2 <= raw.len(), "Truncated dict string length");
        let s_len = LittleEndian::read_u16(&raw[pos..pos+2]) as usize;
        pos += 2;
        ensure!(pos + s_len <= raw.len(), "Truncated dict string data");
        let s = std::str::from_utf8(&raw[pos..pos+s_len])?;
        dict_values.push(s);
        pos += s_len;
    }
    let remaining_bytes = raw.len() - pos;
    let index_count = remaining_bytes / 2;
    // Ensure exactly multiple of 2
    let index_bytes = &raw[pos..pos + (index_count * 2)];
    
    let dict_arr = StringArray::from(dict_values);
    let mut indices = vec![0u16; index_count];
    LittleEndian::read_u16_into(index_bytes, &mut indices);
    
    // Map u16::MAX back to NULL
    let mut index_builder = UInt16Builder::with_capacity(index_count);
    for &idx in &indices {
        if idx == u16::MAX {
            index_builder.append_null();
        } else {
            // Guard against out of bounds indices which manifest as panic inside try_new
            if (idx as usize) >= dict_count {
                index_builder.append_value(0); // map invalid to first dict entry
            } else {
                index_builder.append_value(idx);
            }
        }
    }
    let indices_arr = index_builder.finish();
    
    Ok(arrow::array::DictionaryArray::try_new(indices_arr, Arc::new(dict_arr)).unwrap())
}

/// JS-parity Dictionary string 32 decoder: `[dict_count(u32)] [dict_offsets(u32)...] [utf8 characters...] [u32 indices...]`
fn decode_dict_string32_column(raw: &[u8]) -> Result<arrow::array::DictionaryArray<arrow::datatypes::UInt32Type>> {
    use arrow::array::{StringArray, UInt32Array, UInt32Builder};
    if raw.len() < 4 {
        return Ok(arrow::array::DictionaryArray::try_new(
            UInt32Array::from(Vec::<u32>::new()),
            Arc::new(StringArray::from(Vec::<&str>::new())),
        ).unwrap());
    }

    let dict_count = LittleEndian::read_u32(&raw[0..4]) as usize;
    let mut pos = 4;
    
    // Read offsets
    let offsets_count = dict_count + 1;
    let mut offsets = vec![0u32; offsets_count];
    ensure!(pos + offsets_count * 4 <= raw.len(), "Truncated dict offsets");
    LittleEndian::read_u32_into(&raw[pos..pos + offsets_count * 4], &mut offsets);
    pos += offsets_count * 4;
    
    // Read strings
    let chars_len = offsets[dict_count] as usize;
    ensure!(pos + chars_len <= raw.len(), "Truncated dict chars array");
    let chars_raw = &raw[pos..pos + chars_len];
    pos += chars_len;
    
    let mut dict_values = Vec::with_capacity(dict_count);
    for i in 0..dict_count {
        let start = offsets[i] as usize;
        let end = offsets[i + 1] as usize;
        let s = std::str::from_utf8(&chars_raw[start..end])?;
        dict_values.push(s);
    }
    let remaining_bytes = raw.len() - pos;
    let index_count = remaining_bytes / 4;
    // Ensure exactly multiple of 4
    let index_bytes = &raw[pos..pos + (index_count * 4)];
    
    let dict_arr = StringArray::from(dict_values);
    let mut indices = vec![0u32; index_count];
    LittleEndian::read_u32_into(index_bytes, &mut indices);
    
    // Map u32::MAX back to NULL
    let mut index_builder = UInt32Builder::with_capacity(index_count);
    for &idx in &indices {
        if idx == u32::MAX {
            index_builder.append_null();
        } else {
            if (idx as usize) >= dict_count {
                index_builder.append_value(0);
            } else {
                index_builder.append_value(idx);
            }
        }
    }
    let indices_arr = index_builder.finish();
    
    Ok(arrow::array::DictionaryArray::try_new(indices_arr, Arc::new(dict_arr)).unwrap())
}

/// JS-parity Dictionary ListFloat16 32 decoder: `[dict_count(u32)] [f16 floats...] [u32 indices...]`
fn decode_dict_list_float16_column(raw: &[u8]) -> Result<arrow::array::DictionaryArray<arrow::datatypes::UInt32Type>> {
    use arrow::array::{FixedSizeListBuilder, PrimitiveBuilder, UInt32Builder};
    use arrow::datatypes::Float16Type;

    if raw.len() < 4 {
        anyhow::bail!("Truncated DictListFloat16");
    }

    let dict_count = LittleEndian::read_u32(&raw[0..4]) as usize;
    let mut pos = 4;
    
    let f16_byte_len = dict_count * 384 * 2;
    ensure!(pos + f16_byte_len <= raw.len(), "Truncated Dictionary Vector floats");
    let f16_bytes = &raw[pos..pos + f16_byte_len];
    pos += f16_byte_len;
    
    let f16_values: Vec<half::f16> = f16_bytes.chunks_exact(2)
        .map(|b| half::f16::from_le_bytes([b[0], b[1]]))
        .collect();
    let f16_slice = f16_values.as_slice();
    
    let item_builder = PrimitiveBuilder::<Float16Type>::new();
    let mut list_builder = FixedSizeListBuilder::new(item_builder, 384);
    
    for i in 0..dict_count {
        let chunk = &f16_slice[i * 384..(i + 1) * 384];
        list_builder.values().append_slice(chunk);
        list_builder.append(true); 
    }
    let list_array = Arc::new(list_builder.finish());
    
    let remaining_bytes = raw.len() - pos;
    let index_count = remaining_bytes / 4;
    let index_bytes = &raw[pos..pos + index_count * 4];
    
    let mut indices = vec![0u32; index_count];
    LittleEndian::read_u32_into(index_bytes, &mut indices);
    
    let mut index_builder = UInt32Builder::with_capacity(index_count);
    for &idx in &indices {
        if idx == u32::MAX {
            index_builder.append_null();
        } else {
            if (idx as usize) >= dict_count {
                index_builder.append_value(0);
            } else {
                index_builder.append_value(idx);
            }
        }
    }
    let indices_arr = index_builder.finish();
    
    Ok(arrow::array::DictionaryArray::try_new(indices_arr, list_array).unwrap())
}

// ═══════════════════════════════════════════════════════════
//  List / repeated-column decoders
// ═══════════════════════════════════════════════════════════

/// Parse `[len: u32 LE][bitmap: bytes]`. Returns (Option<NullBuffer>, bytes consumed).
fn read_validity_bitmap(raw: &[u8], expected_count: usize) -> Result<(Option<NullBuffer>, usize)> {
    ensure!(raw.len() >= 4, "SHD3 list block: truncated validity-bitmap length");
    let bitmap_len = LittleEndian::read_u32(&raw[0..4]) as usize;
    if bitmap_len == 0 {
        return Ok((None, 4));
    }
    ensure!(4 + bitmap_len <= raw.len(), "SHD3 list block: truncated validity bitmap");
    let expected_size = (expected_count + 7) / 8;
    ensure!(
        bitmap_len == expected_size,
        "SHD3 validity bitmap length {} does not match expected {} bytes for {} entries",
        bitmap_len, expected_size, expected_count
    );
    let bits = Buffer::from(&raw[4..4 + bitmap_len]);
    let null_buf = NullBuffer::new(arrow::buffer::BooleanBuffer::new(bits, 0, expected_count));
    Ok((Some(null_buf), 4 + bitmap_len))
}

/// Decode a primitive (fixed-width) list column into an Arrow `ListArray`.
fn decode_list_primitive(
    raw: &[u8],
    row_count: usize,
    elem_dt: DataType,
    width: usize,
    decode_values: impl FnOnce(&[u8]) -> Arc<dyn Array>,
) -> Result<Arc<dyn Array>> {
    let mut pos = 0usize;

    let (list_nulls, consumed) = read_validity_bitmap(&raw[pos..], row_count)?;
    pos += consumed;

    let off_bytes_len = (row_count + 1) * 4;
    ensure!(pos + off_bytes_len <= raw.len(), "SHD3 list: truncated offsets");
    let mut offsets_vec = vec![0i32; row_count + 1];
    LittleEndian::read_i32_into(&raw[pos..pos + off_bytes_len], &mut offsets_vec);
    pos += off_bytes_len;

    let total_values = *offsets_vec.last().unwrap() as usize;

    let (values_nulls, consumed) = read_validity_bitmap(&raw[pos..], total_values)?;
    pos += consumed;

    let values_bytes_len = total_values * width;
    ensure!(pos + values_bytes_len <= raw.len(), "SHD3 list: truncated values block");
    let raw_values = decode_values(&raw[pos..pos + values_bytes_len]);

    let values_arr: Arc<dyn Array> = if let Some(nb) = values_nulls {
        let data = raw_values.to_data();
        let new_data = data
            .into_builder()
            .nulls(Some(nb))
            .build()
            .map_err(|e| anyhow::anyhow!("Failed to attach values nulls: {}", e))?;
        arrow::array::make_array(new_data)
    } else {
        raw_values
    };

    let offsets_buf = OffsetBuffer::new(ScalarBuffer::from(offsets_vec));
    let field = Arc::new(Field::new("item", elem_dt, true));
    Ok(Arc::new(ListArray::new(field, offsets_buf, values_arr, list_nulls)))
}

// ═══════════════════════════════════════════════════════════
//  GeoArrow geometry decoders
// ═══════════════════════════════════════════════════════════

/// Read one nesting level written by `write_list_level`.
fn read_list_level(
    raw: &[u8],
    pos: &mut usize,
    count: usize,
) -> Result<(Option<NullBuffer>, Vec<i32>)> {
    let (nulls, consumed) = read_validity_bitmap(&raw[*pos..], count)?;
    *pos += consumed;

    let n = (count + 1) * 4;
    ensure!(*pos + n <= raw.len(), "SHD3 geometry: truncated offsets");
    let mut offsets = vec![0i32; count + 1];
    LittleEndian::read_i32_into(&raw[*pos..*pos + n], &mut offsets);
    *pos += n;

    Ok((nulls, offsets))
}

/// Read the innermost `FixedSizeList<f64, 2>` level.
fn read_coord_level(raw: &[u8], pos: &mut usize, count: usize) -> Result<Arc<dyn Array>> {
    let (nulls, consumed) = read_validity_bitmap(&raw[*pos..], count)?;
    *pos += consumed;

    let n = count * 16;
    ensure!(*pos + n <= raw.len(), "SHD3 geometry: truncated coordinates");
    let mut vals = vec![0f64; count * 2];
    LittleEndian::read_f64_into(&raw[*pos..*pos + n], &mut vals);
    *pos += n;

    Ok(Arc::new(arrow::array::FixedSizeListArray::new(
        Arc::new(Field::new("xy", DataType::Float64, false)),
        2,
        Arc::new(arrow::array::Float64Array::from(vals)) as Arc<dyn Array>,
        nulls,
    )))
}

/// Decode a GeoArrow polygon column.
fn decode_polygon(raw: &[u8], row_count: usize) -> Result<Arc<dyn Array>> {
    let mut pos = 0usize;

    let (row_nulls, ring_offsets) = read_list_level(raw, &mut pos, row_count)?;
    let total_rings = *ring_offsets.last().unwrap() as usize;

    let (ring_nulls, coord_offsets) = read_list_level(raw, &mut pos, total_rings)?;
    let total_coords = *coord_offsets.last().unwrap() as usize;

    let coords = read_coord_level(raw, &mut pos, total_coords)?;

    let rings = ListArray::new(
        Arc::new(Field::new("vertices", crate::geometry::coord_type(), true)),
        OffsetBuffer::new(ScalarBuffer::from(coord_offsets)),
        coords,
        ring_nulls,
    );

    Ok(Arc::new(ListArray::new(
        Arc::new(Field::new("rings", crate::geometry::ring_type(), true)),
        OffsetBuffer::new(ScalarBuffer::from(ring_offsets)),
        Arc::new(rings) as Arc<dyn Array>,
        row_nulls,
    )))
}

/// Decode a GeoArrow multipolygon column.
fn decode_multi_polygon(raw: &[u8], row_count: usize) -> Result<Arc<dyn Array>> {
    let mut pos = 0usize;

    let (row_nulls, poly_offsets) = read_list_level(raw, &mut pos, row_count)?;
    let total_polys = *poly_offsets.last().unwrap() as usize;

    let (poly_nulls, ring_offsets) = read_list_level(raw, &mut pos, total_polys)?;
    let total_rings = *ring_offsets.last().unwrap() as usize;

    let (ring_nulls, coord_offsets) = read_list_level(raw, &mut pos, total_rings)?;
    let total_coords = *coord_offsets.last().unwrap() as usize;

    let coords = read_coord_level(raw, &mut pos, total_coords)?;

    let rings = ListArray::new(
        Arc::new(Field::new("vertices", crate::geometry::coord_type(), true)),
        OffsetBuffer::new(ScalarBuffer::from(coord_offsets)),
        coords,
        ring_nulls,
    );
    let polys = ListArray::new(
        Arc::new(Field::new("rings", crate::geometry::ring_type(), true)),
        OffsetBuffer::new(ScalarBuffer::from(ring_offsets)),
        Arc::new(rings) as Arc<dyn Array>,
        poly_nulls,
    );

    Ok(Arc::new(ListArray::new(
        Arc::new(Field::new("polygons", crate::geometry::polygon_arrow_type(), true)),
        OffsetBuffer::new(ScalarBuffer::from(poly_offsets)),
        Arc::new(polys) as Arc<dyn Array>,
        row_nulls,
    )))
}

/// Decode a boolean list column (values are bit-packed, 1 bit per element).
fn decode_list_boolean(raw: &[u8], row_count: usize) -> Result<Arc<dyn Array>> {
    let mut pos = 0usize;

    let (list_nulls, consumed) = read_validity_bitmap(&raw[pos..], row_count)?;
    pos += consumed;

    let off_bytes_len = (row_count + 1) * 4;
    ensure!(pos + off_bytes_len <= raw.len(), "SHD3 list<bool>: truncated offsets");
    let mut offsets_vec = vec![0i32; row_count + 1];
    LittleEndian::read_i32_into(&raw[pos..pos + off_bytes_len], &mut offsets_vec);
    pos += off_bytes_len;

    let total_values = *offsets_vec.last().unwrap() as usize;

    let (values_nulls, consumed) = read_validity_bitmap(&raw[pos..], total_values)?;
    pos += consumed;

    let values_bitmap_len = (total_values + 7) / 8;
    ensure!(pos + values_bitmap_len <= raw.len(), "SHD3 list<bool>: truncated values bitmap");
    let value_bits = &raw[pos..pos + values_bitmap_len];

    let mut bools: Vec<Option<bool>> = Vec::with_capacity(total_values);
    for i in 0..total_values {
        let is_set = (value_bits[i / 8] >> (i % 8)) & 1 == 1;
        match &values_nulls {
            Some(nb) if !nb.is_valid(i) => bools.push(None),
            _ => bools.push(Some(is_set)),
        }
    }
    let values_arr: Arc<dyn Array> = Arc::new(BooleanArray::from(bools));

    let offsets_buf = OffsetBuffer::new(ScalarBuffer::from(offsets_vec));
    let field = Arc::new(Field::new("item", DataType::Boolean, true));
    Ok(Arc::new(ListArray::new(field, offsets_buf, values_arr, list_nulls)))
}

/// Decode a `list<string>` column. Layout:
/// `[list-validity][dict_count u32][dict_offsets u32×(n+1)][dict_chars][list_offsets i32×(rows+1)][string_indices u32×total]`
/// `u32::MAX` in `string_indices` marks a null element.
fn decode_list_string(raw: &[u8], row_count: usize) -> Result<Arc<dyn Array>> {
    let mut pos = 0usize;

    let (list_nulls, consumed) = read_validity_bitmap(&raw[pos..], row_count)?;
    pos += consumed;

    ensure!(pos + 4 <= raw.len(), "SHD3 list<string>: truncated dict_count");
    let dict_count = LittleEndian::read_u32(&raw[pos..pos + 4]) as usize;
    pos += 4;

    let dict_offsets_len = (dict_count + 1) * 4;
    ensure!(pos + dict_offsets_len <= raw.len(), "SHD3 list<string>: truncated dict_offsets");
    let mut dict_offsets = vec![0u32; dict_count + 1];
    LittleEndian::read_u32_into(&raw[pos..pos + dict_offsets_len], &mut dict_offsets);
    pos += dict_offsets_len;

    let chars_len = *dict_offsets.last().unwrap() as usize;
    ensure!(pos + chars_len <= raw.len(), "SHD3 list<string>: truncated dict_chars");
    let dict_chars = &raw[pos..pos + chars_len];
    pos += chars_len;

    let mut dict_strs: Vec<&str> = Vec::with_capacity(dict_count);
    for i in 0..dict_count {
        let s = std::str::from_utf8(&dict_chars[dict_offsets[i] as usize..dict_offsets[i + 1] as usize])?;
        dict_strs.push(s);
    }

    let off_bytes_len = (row_count + 1) * 4;
    ensure!(pos + off_bytes_len <= raw.len(), "SHD3 list<string>: truncated list_offsets");
    let mut list_offsets = vec![0i32; row_count + 1];
    LittleEndian::read_i32_into(&raw[pos..pos + off_bytes_len], &mut list_offsets);
    pos += off_bytes_len;

    let total_values = *list_offsets.last().unwrap() as usize;

    let idx_bytes_len = total_values * 4;
    ensure!(pos + idx_bytes_len <= raw.len(), "SHD3 list<string>: truncated string_indices");
    let mut indices = vec![0u32; total_values];
    LittleEndian::read_u32_into(&raw[pos..pos + idx_bytes_len], &mut indices);

    let mut sb = StringBuilder::new();
    for &idx in &indices {
        if idx == u32::MAX {
            sb.append_null();
        } else {
            let i = idx as usize;
            if i >= dict_count {
                anyhow::bail!("SHD3 list<string>: index {} out of dict range {}", i, dict_count);
            }
            sb.append_value(dict_strs[i]);
        }
    }
    let values_arr: Arc<dyn Array> = Arc::new(sb.finish());

    let offsets_buf = OffsetBuffer::new(ScalarBuffer::from(list_offsets));
    let field = Arc::new(Field::new("item", DataType::Utf8, true));
    Ok(Arc::new(ListArray::new(field, offsets_buf, values_arr, list_nulls)))
}
