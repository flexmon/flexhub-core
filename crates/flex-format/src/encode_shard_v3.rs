use anyhow::Result;
use arrow::array::*;
use arrow::record_batch::RecordBatch;
use bytes::Bytes;
use std::io::Write;
use std::sync::Arc;
use tracing::debug;

use crate::shard_v3_types::*;

/// One column, encoded and compressed, awaiting header assembly.
pub(crate) struct EncodedColumn {
    pub name: String,
    pub data_type: FlexDataType,
    pub nullable: bool,
    pub raw_len: u32,
    pub compressed: Vec<u8>,
}

/// Encode and gzip every column of `batch`.
///
/// Shared by `encode_shard_v3` and `encode_shard_v3_with_bloom`, which differ
/// only in the header they wrap around these bytes.
pub(crate) fn encode_columns(
    batch: &RecordBatch,
    num_rows: usize,
) -> Result<(Vec<EncodedColumn>, Vec<StructGroup>)> {
    use flate2::write::GzEncoder;
    use flate2::Compression;

    let schema = batch.schema();
    let mut encoded_columns: Vec<EncodedColumn> = Vec::with_capacity(schema.fields().len());
    let mut struct_groups: Vec<StructGroup> = Vec::new();

    for (col_idx, field) in schema.fields().iter().enumerate() {
        let col = batch.column(col_idx);
        let name = field.name().clone();

        if let Some(members) = struct_list_members(field.data_type()) {
            let list = col.as_any().downcast_ref::<ListArray>().ok_or_else(|| {
                anyhow::anyhow!("column '{name}' is List<Struct> but did not downcast to ListArray")
            })?;
            let group = shred_struct_list(&mut encoded_columns, &name, list, members, num_rows)?;
            struct_groups.push(group);
            continue;
        }

        let mut encoder = GzEncoder::new(Vec::new(), Compression::fast());
        let (data_type, raw_len) = encode_column_raw(&mut encoder, col.as_ref(), num_rows)?;
        let compressed = encoder.finish()?;

        encoded_columns.push(EncodedColumn {
            name,
            data_type,
            nullable: field.is_nullable(),
            raw_len: raw_len as u32,
            compressed,
        });
    }

    // Shredding invents physical names (`{parent}.{member}`), so it can in
    // principle land on a name the batch already uses. SHD3 addresses columns
    // by name, so a duplicate would make one of the two unreadable.
    //
    // Note this checks for an actual collision rather than banning '.' in
    // column names outright: a dotted name is legal and pre-dates this feature,
    // and reassembly reads `struct_groups.members` rather than re-deriving the
    // dotted spelling. Only the clash is a problem.
    if !struct_groups.is_empty() {
        let mut seen = std::collections::HashSet::with_capacity(encoded_columns.len());
        for col in &encoded_columns {
            anyhow::ensure!(
                seen.insert(col.name.as_str()),
                "duplicate physical column name '{}': shredding a List<Struct> produced a \
                 member column that collides with another column in the batch",
                col.name
            );
        }
    }

    Ok((encoded_columns, struct_groups))
}

/// The struct fields of a `List<Struct<..>>` column, or `None` for any other type.
pub(crate) fn struct_list_members(dt: &arrow::datatypes::DataType) -> Option<&arrow::datatypes::Fields> {
    use arrow::datatypes::DataType;
    match dt {
        DataType::List(item) => match item.data_type() {
            DataType::Struct(fields) => Some(fields),
            _ => None,
        },
        _ => None,
    }
}

/// Shred one `List<Struct<..>>` into one `List<T>` array per struct field, named
/// `{parent}.{member}`.
///
/// Every member shares the parent's offsets and list-level validity, so each
/// shredded column is an ordinary `List<T>` that the existing encoders handle.
/// That is the whole trick: no new binary layout, and an old reader sees N
/// well-formed list columns rather than an unrecognized type. Shared by SHD3 and SHD4.
pub(crate) fn shred_members(
    parent: &str,
    list: &ListArray,
    members: &arrow::datatypes::Fields,
) -> Result<Vec<(String, ArrayRef)>> {
    let structs = list
        .values()
        .as_any()
        .downcast_ref::<StructArray>()
        .ok_or_else(|| anyhow::anyhow!("column '{parent}': List child is not a StructArray"))?;

    // A NULL struct *element* has no home in a shredded layout: each member
    // column carries only its own validity, so the struct-level mask would be
    // silently dropped. Refuse rather than corrupt. `array_collect` never
    // produces one (it builds the child with `None` validity and a
    // non-nullable `item`), and BigQuery arrays cannot contain NULL elements.
    anyhow::ensure!(
        structs.nulls().is_none(),
        "column '{parent}' has a nullable struct element; SHD3 cannot represent a NULL \
         struct inside an array"
    );

    let mut out = Vec::with_capacity(members.len());
    for (i, member) in members.iter().enumerate() {
        anyhow::ensure!(
            !matches!(
                member.data_type(),
                arrow::datatypes::DataType::List(_)
                    | arrow::datatypes::DataType::LargeList(_)
                    | arrow::datatypes::DataType::FixedSizeList(_, _)
                    | arrow::datatypes::DataType::Struct(_)
            ),
            "column '{parent}': struct member '{}' has nested type {:?}; SHD3 shredding \
             supports only members that are themselves encodable as a flat list",
            member.name(),
            member.data_type()
        );

        // Rebuild the member as a standalone List<T> over the parent's offsets.
        let member_list = ListArray::new(
            Arc::new(arrow::datatypes::Field::new("item", member.data_type().clone(), true)),
            list.offsets().clone(),
            structs.column(i).clone(),
            list.nulls().cloned(),
        );
        out.push((format!("{parent}.{}", member.name()), Arc::new(member_list) as ArrayRef));
    }
    Ok(out)
}

/// Shred one `List<Struct<..>>` (see [`shred_members`]) and gzip each member.
fn shred_struct_list(
    out: &mut Vec<EncodedColumn>,
    parent: &str,
    list: &ListArray,
    members: &arrow::datatypes::Fields,
    num_rows: usize,
) -> Result<StructGroup> {
    use flate2::write::GzEncoder;
    use flate2::Compression;

    let mut member_names = Vec::with_capacity(members.len());
    for (physical, member_list) in shred_members(parent, list, members)? {
        let mut encoder = GzEncoder::new(Vec::new(), Compression::fast());
        let (data_type, raw_len) = encode_column_raw(&mut encoder, member_list.as_ref(), num_rows)?;
        let compressed = encoder.finish()?;

        out.push(EncodedColumn {
            name: physical.clone(),
            data_type,
            nullable: true,
            raw_len: raw_len as u32,
            compressed,
        });
        member_names.push(physical);
    }

    Ok(StructGroup {
        name: parent.to_string(),
        members: member_names,
    })
}

/// Build the header column list from encoded columns.
pub(crate) fn schema_cols_from(encoded: &[EncodedColumn]) -> Vec<ShardColumnConfig> {
    encoded
        .iter()
        .map(|col| ShardColumnConfig {
            name: col.name.clone(),
            data_type: col.data_type,
            nullable: col.nullable,
            compressed_len: col.compressed.len() as u32,
            decompressed_len: col.raw_len,
        })
        .collect()
}

/// Encode an Arrow RecordBatch into shard V3 format (SHD3).
///
/// SHD3 layout:
/// `[SHD3 magic: 4 bytes]`
/// `[JSON length: 4 bytes (LE u32)]`
/// `[JSON UTF-8 Schema Block]`
/// `[Column 0 gzipped bytes]`
/// `[Column 1 gzipped bytes]`...
///
/// Offsets are inferred sequentially from the JSON schema `compressed_len` fields.
pub fn encode_shard_v3(batch: &RecordBatch, epoch_count: u32, entity_count: u32) -> Result<Bytes> {
    let num_rows = batch.num_rows() as u32;

    if num_rows != epoch_count * entity_count && epoch_count > 1 {
        debug!(rows = num_rows, epochs = epoch_count, entities = entity_count, "SHD3 encoder: rows doesn't match epochs * entities");
    }

    let (encoded_columns, struct_groups) = encode_columns(batch, num_rows as usize)?;
    let schema_cols = schema_cols_from(&encoded_columns);

    let schema_json = ShardV3Schema {
        epoch_count,
        entity_count,
        columns: schema_cols,
        bloom_filter: None,
        bloom_fp_rate: None,
        struct_groups,
    };

    let json_string = serde_json::to_string(&schema_json)?;
    let json_bytes = json_string.as_bytes();

    let total_size = 8 + json_bytes.len() + encoded_columns.iter().map(|c| c.compressed.len()).sum::<usize>();
    let mut buffer = Vec::with_capacity(total_size);

    buffer.write_all(SHARD_V3_MAGIC)?;
    buffer.write_all(&(json_bytes.len() as u32).to_le_bytes())?;
    buffer.write_all(json_bytes)?;

    for col in &encoded_columns {
        buffer.extend_from_slice(&col.compressed);
    }

    debug_assert_eq!(buffer.len(), total_size);

    Ok(Bytes::from(buffer))
}

/// Encode an Arrow RecordBatch into SHD3 with an embedded Bloom filter.
///
/// Same as `encode_shard_v3` but includes a base64-encoded Bloom filter
/// in the JSON header for per-shard message token membership.
pub fn encode_shard_v3_with_bloom(
    batch: &RecordBatch,
    epoch_count: u32,
    entity_count: u32,
    bloom_bytes: &[u8],
    bloom_fp_rate: f64,
) -> Result<Bytes> {
    use base64::{Engine as _, engine::general_purpose::STANDARD};

    let num_rows = batch.num_rows() as u32;

    let (encoded_columns, struct_groups) = encode_columns(batch, num_rows as usize)?;
    let schema_cols = schema_cols_from(&encoded_columns);

    let bloom_b64 = STANDARD.encode(bloom_bytes);

    let schema_json = ShardV3Schema {
        epoch_count,
        entity_count,
        columns: schema_cols,
        bloom_filter: Some(bloom_b64),
        bloom_fp_rate: Some(bloom_fp_rate),
        struct_groups,
    };

    let json_string = serde_json::to_string(&schema_json)?;
    let json_bytes = json_string.as_bytes();

    let total_size = 8 + json_bytes.len() + encoded_columns.iter().map(|c| c.compressed.len()).sum::<usize>();
    let mut buffer = Vec::with_capacity(total_size);

    buffer.write_all(SHARD_V3_MAGIC)?;
    buffer.write_all(&(json_bytes.len() as u32).to_le_bytes())?;
    buffer.write_all(json_bytes)?;

    for col in &encoded_columns {
        buffer.extend_from_slice(&col.compressed);
    }

    debug_assert_eq!(buffer.len(), total_size);

    Ok(Bytes::from(buffer))
}

pub(crate) fn encode_column_raw(writer: &mut dyn std::io::Write, col: &dyn arrow::array::Array, num_rows: usize) -> Result<(FlexDataType, usize)> {
    use arrow::datatypes::{DataType, TimeUnit};
    
    let dt = col.data_type();
    let data = col.to_data();
    let offset = data.offset();

    // 1. Primitives (Unified zero-copy buffer slicing)
    let primitive_spec = match dt {
        DataType::Float32 => Some((FlexDataType::Float32, 4)),
        DataType::Float64 => Some((FlexDataType::Float64, 8)),
        DataType::Int8 => Some((FlexDataType::Int8, 1)),
        DataType::UInt8 => Some((FlexDataType::UInt8, 1)),
        DataType::Int16 => Some((FlexDataType::Int16, 2)),
        DataType::UInt16 => Some((FlexDataType::UInt16, 2)),
        DataType::Int32 => Some((FlexDataType::Int32, 4)),
        DataType::UInt32 => Some((FlexDataType::UInt32, 4)),
        DataType::Int64 => Some((FlexDataType::Int64, 8)),
        DataType::UInt64 => Some((FlexDataType::UInt64, 8)),
        DataType::Timestamp(TimeUnit::Second, _) => Some((FlexDataType::TimestampS, 8)),
        DataType::Timestamp(TimeUnit::Millisecond, _) => Some((FlexDataType::TimestampMs, 8)),
        DataType::Timestamp(TimeUnit::Microsecond, _) => Some((FlexDataType::TimestampUs, 8)),
        DataType::Timestamp(TimeUnit::Nanosecond, _) => Some((FlexDataType::TimestampNs, 8)),
        _ => None,
    };

    if let Some((flex_type, width)) = primitive_spec {
        let buf = &data.buffers()[0];
        let start = offset * width;
        let end = start + num_rows * width;
        let bytes = &buf.as_slice()[start..end];
        writer.write_all(bytes)?;
        return Ok((flex_type, bytes.len()));
    }

    // 2. Boolean (extracting bitmask directly)
    if matches!(dt, DataType::Boolean) {
        let bitmap_size = (num_rows + 7) / 8;
        let mut bool_bits = vec![0u8; bitmap_size];
        for i in 0..num_rows {
            // Nulls count as false natively natively bypassing checking
            if col.is_valid(i) {
                // Determine true bit from buffer manually
                let bit_idx = offset + i;
                let byte = data.buffers()[0].as_slice()[bit_idx / 8];
                let is_set = (byte & (1 << (bit_idx % 8))) != 0;
                if is_set {
                    bool_bits[i / 8] |= 1 << (i % 8);
                }
            }
        }
        writer.write_all(&bool_bits)?;
        return Ok((FlexDataType::Boolean, bool_bits.len()));
    }

    // 3. Dictionary(UInt16, Utf8) -> DictString
    if let DataType::Dictionary(key_type, value_type) = dt {
        if **key_type == DataType::UInt16 && **value_type == DataType::Utf8 {
            let dict_array = col.as_any().downcast_ref::<arrow::array::DictionaryArray<arrow::datatypes::UInt16Type>>().unwrap();
            let string_array = dict_array.values().as_any().downcast_ref::<arrow::array::StringArray>().unwrap();
            let keys = dict_array.keys();
            
            let dict_len = string_array.len();
            let mut raw_len = 0;
            let dict_cnt = dict_len as u16;
            writer.write_all(&dict_cnt.to_le_bytes())?;
            raw_len += 2;

            for i in 0..dict_len {
                let bytes = string_array.value(i).as_bytes();
                writer.write_all(&(bytes.len() as u16).to_le_bytes())?;
                writer.write_all(bytes)?;
                raw_len += 2 + bytes.len();
            }

            for i in 0..num_rows {
                if dict_array.is_null(i) {
                    writer.write_all(&u16::MAX.to_le_bytes())?;
                } else {
                    let key = keys.value(i);
                    writer.write_all(&key.to_le_bytes())?;
                }
            }
            raw_len += num_rows * 2;
            return Ok((FlexDataType::DictString, raw_len));
        }
        
        if **key_type == DataType::UInt32 && **value_type == DataType::Utf8 {
            let dict_array = col.as_any().downcast_ref::<arrow::array::DictionaryArray<arrow::datatypes::UInt32Type>>().unwrap();
            let string_array = dict_array.values().as_any().downcast_ref::<arrow::array::StringArray>().unwrap();
            let keys = dict_array.keys();
            
            let dict_len = string_array.len();

            let mut raw_len = 0;
            let dict_cnt = dict_len as u32;
            writer.write_all(&dict_cnt.to_le_bytes())?;
            raw_len += 4;

            let mut out_offsets = Vec::with_capacity(dict_len + 1);
            let mut current_offset = 0u32;
            out_offsets.push(0u32);

            for i in 0..dict_len {
                let bytes = string_array.value(i).as_bytes();
                current_offset += bytes.len() as u32;
                out_offsets.push(current_offset);
            }

            for &off in &out_offsets {
                writer.write_all(&off.to_le_bytes())?;
            }
            raw_len += out_offsets.len() * 4;

            for i in 0..dict_len {
                let bytes = string_array.value(i).as_bytes();
                writer.write_all(bytes)?;
                raw_len += bytes.len();
            }

            for i in 0..num_rows {
                if dict_array.is_null(i) {
                    writer.write_all(&u32::MAX.to_le_bytes())?;
                } else {
                    let key = keys.value(i);
                    writer.write_all(&key.to_le_bytes())?;
                }
            }
            raw_len += num_rows * 4;
            return Ok((FlexDataType::DictString32, raw_len));
        }
    }
    
    // 4. Utf8 -> natively mapped as DictString32 uniquely to avoid 16-bit truncations
    if matches!(dt, DataType::Utf8) {
        let offsets = data.buffers()[0].typed_data::<i32>();
        let string_bytes = data.buffers()[1].as_slice();
        
        let mut dict: Vec<&[u8]> = Vec::new();
        let mut indices: Vec<u32> = Vec::with_capacity(num_rows);
        let mut dict_map: std::collections::HashMap<&[u8], u32> = std::collections::HashMap::new();

        for i in 0..num_rows {
            if data.is_null(i) {
                indices.push(u32::MAX);
            } else {
                let start = offsets[offset + i] as usize;
                let end = offsets[offset + i + 1] as usize;
                let val_bytes = &string_bytes[start..end];
                
                let idx = *dict_map.entry(val_bytes).or_insert_with(|| {
                    let idx = dict.len() as u32;
                    dict.push(val_bytes);
                    idx
                });
                indices.push(idx);
            }
        }

        let dict_len = dict.len();
        let mut raw_len = 0;
        let dict_cnt = dict_len as u32;
        writer.write_all(&dict_cnt.to_le_bytes())?;
        raw_len += 4;

        let mut out_offsets = Vec::with_capacity(dict_len + 1);
        let mut current_offset = 0u32;
        out_offsets.push(0u32);

        for bytes in &dict {
            current_offset += bytes.len() as u32;
            out_offsets.push(current_offset);
        }

        for &off in &out_offsets {
            writer.write_all(&off.to_le_bytes())?;
        }
        raw_len += out_offsets.len() * 4;

        for bytes in &dict {
            writer.write_all(bytes)?;
            raw_len += bytes.len();
        }

        let idx_bytes = unsafe { std::slice::from_raw_parts(indices.as_ptr() as *const u8, indices.len() * 4) };
        writer.write_all(idx_bytes)?;
        raw_len += idx_bytes.len();

        return Ok((FlexDataType::DictString32, raw_len));
    }

    // 5. Dictionary(UInt32, FixedSizeList(Float16, 384)) -> DictListFloat16
    if let DataType::Dictionary(key_type, value_type) = dt {
        if **key_type == DataType::UInt32 {
            if let DataType::FixedSizeList(field, 384) = &**value_type {
                if *field.data_type() == DataType::Float16 {
                    let dict_array = col.as_any().downcast_ref::<arrow::array::DictionaryArray<arrow::datatypes::UInt32Type>>().unwrap();
                    let list_array = dict_array.values().as_any().downcast_ref::<arrow::array::FixedSizeListArray>().unwrap();
                    let keys = dict_array.keys();
                    
                    let dict_len = list_array.len();
                    let dict_cnt = dict_len as u32;
                    let mut raw_len = 0;
                    writer.write_all(&dict_cnt.to_le_bytes())?;
                    raw_len += 4;
                    
                    let target_values = list_array.values();
                    let f16_array = target_values.as_any().downcast_ref::<arrow::array::PrimitiveArray<arrow::datatypes::Float16Type>>().unwrap();
                    let f16_bytes = unsafe { std::slice::from_raw_parts(f16_array.values().as_ptr() as *const u8, f16_array.values().len() * 2) };
                    writer.write_all(f16_bytes)?;
                    raw_len += f16_bytes.len();
                    
                    let mut indices: Vec<u32> = Vec::with_capacity(num_rows);
                    for i in 0..num_rows {
                        if dict_array.is_null(i) {
                            indices.push(u32::MAX);
                        } else {
                            indices.push(keys.value(i));
                        }
                    }
                    
                    let idx_bytes = unsafe { std::slice::from_raw_parts(indices.as_ptr() as *const u8, indices.len() * 4) };
                    writer.write_all(idx_bytes)?;
                    raw_len += idx_bytes.len();
                    
                    return Ok((FlexDataType::DictListFloat16, raw_len));
                }
            }
        }
    }

    // 6a. GeoArrow geometry — nested lists, dispatched on the exact type so a
    // plain List<List<...>> that is not geometry still reaches the error below.
    if *dt == crate::geometry::polygon_arrow_type() {
        let list_array = col
            .as_any()
            .downcast_ref::<ListArray>()
            .ok_or_else(|| anyhow::anyhow!("polygon column failed to downcast to ListArray"))?;
        return encode_polygon(writer, list_array, num_rows);
    }
    if *dt == crate::geometry::multi_polygon_arrow_type() {
        let list_array = col
            .as_any()
            .downcast_ref::<ListArray>()
            .ok_or_else(|| anyhow::anyhow!("multipolygon column failed to downcast to ListArray"))?;
        return encode_multi_polygon(writer, list_array, num_rows);
    }

    // 6. List<T> — repeated columns
    if let DataType::List(field) = dt {
        let list_array = col
            .as_any()
            .downcast_ref::<ListArray>()
            .ok_or_else(|| anyhow::anyhow!("List column failed to downcast to ListArray"))?;
        return encode_list_column(writer, list_array, field.data_type(), num_rows);
    }
    if matches!(dt, DataType::LargeList(_)) {
        anyhow::bail!("Unsupported DataType for encode_shard_v3: LargeList (i64 offsets) — use List (i32 offsets)");
    }
    if matches!(dt, DataType::FixedSizeList(_, _)) {
        anyhow::bail!("Unsupported DataType for encode_shard_v3: FixedSizeList — use List");
    }

    anyhow::bail!("Unsupported DataType for encode_shard_v3: {:?}", dt);
}

// ═══════════════════════════════════════════════════════════
//  List / repeated-column encoders
// ═══════════════════════════════════════════════════════════

/// Encode a `List<T>` column. Returns the SHD3 type and the total bytes written.
fn encode_list_column(
    writer: &mut dyn std::io::Write,
    arr: &ListArray,
    elem_dt: &arrow::datatypes::DataType,
    num_rows: usize,
) -> Result<(FlexDataType, usize)> {
    use arrow::datatypes::{DataType, TimeUnit};
    let offsets = arr.value_offsets();
    debug_assert!(offsets.len() >= num_rows + 1);
    let start = offsets[0] as usize;
    let end = offsets[num_rows] as usize;
    let values_slice = arr.values().slice(start, end - start);

    match elem_dt {
        DataType::Int8 => encode_list_primitive(writer, arr, &values_slice, num_rows, FlexDataType::ListInt8, 1),
        DataType::Int16 => encode_list_primitive(writer, arr, &values_slice, num_rows, FlexDataType::ListInt16, 2),
        DataType::Int32 => encode_list_primitive(writer, arr, &values_slice, num_rows, FlexDataType::ListInt32, 4),
        DataType::Int64 => encode_list_primitive(writer, arr, &values_slice, num_rows, FlexDataType::ListInt64, 8),
        DataType::UInt8 => encode_list_primitive(writer, arr, &values_slice, num_rows, FlexDataType::ListUInt8, 1),
        DataType::UInt16 => encode_list_primitive(writer, arr, &values_slice, num_rows, FlexDataType::ListUInt16, 2),
        DataType::UInt32 => encode_list_primitive(writer, arr, &values_slice, num_rows, FlexDataType::ListUInt32, 4),
        DataType::UInt64 => encode_list_primitive(writer, arr, &values_slice, num_rows, FlexDataType::ListUInt64, 8),
        DataType::Float32 => encode_list_primitive(writer, arr, &values_slice, num_rows, FlexDataType::ListFloat32, 4),
        DataType::Float64 => encode_list_primitive(writer, arr, &values_slice, num_rows, FlexDataType::ListFloat64, 8),
        DataType::Timestamp(TimeUnit::Second, _) => encode_list_primitive(writer, arr, &values_slice, num_rows, FlexDataType::ListTimestampS, 8),
        DataType::Timestamp(TimeUnit::Millisecond, _) => encode_list_primitive(writer, arr, &values_slice, num_rows, FlexDataType::ListTimestampMs, 8),
        DataType::Timestamp(TimeUnit::Microsecond, _) => encode_list_primitive(writer, arr, &values_slice, num_rows, FlexDataType::ListTimestampUs, 8),
        DataType::Timestamp(TimeUnit::Nanosecond, _) => encode_list_primitive(writer, arr, &values_slice, num_rows, FlexDataType::ListTimestampNs, 8),
        DataType::Boolean => encode_list_boolean(writer, arr, &values_slice, num_rows),
        DataType::Utf8 => encode_list_string(writer, arr, &values_slice, num_rows),
        other => anyhow::bail!("Unsupported list element type for SHD3: {:?}", other),
    }
}

/// Encode a primitive (fixed-width) list column.
/// Layout: `[list-validity][i32 offsets, normalized][values-validity][values: raw LE]`.
fn encode_list_primitive(
    writer: &mut dyn std::io::Write,
    arr: &ListArray,
    values_slice: &ArrayRef,
    num_rows: usize,
    flex_type: FlexDataType,
    width: usize,
) -> Result<(FlexDataType, usize)> {
    let mut total = 0usize;

    // List-level validity
    total += write_validity_bitmap(writer, arr.nulls(), num_rows)?;

    // Offsets — normalized so offsets[0] == 0
    let raw_offsets = arr.value_offsets();
    let base = raw_offsets[0];
    let offsets_buf: Vec<i32> = raw_offsets[..=num_rows].iter().map(|&o| o - base).collect();
    let off_bytes = unsafe {
        std::slice::from_raw_parts(offsets_buf.as_ptr() as *const u8, offsets_buf.len() * 4)
    };
    writer.write_all(off_bytes)?;
    total += off_bytes.len();

    // Values-level validity
    let total_values = values_slice.len();
    total += write_validity_bitmap(writer, values_slice.nulls(), total_values)?;

    // Values — raw underlying buffer, sliced by offset
    let data = values_slice.to_data();
    let off = data.offset();
    let buf = &data.buffers()[0];
    let start = off * width;
    let end = start + total_values * width;
    let bytes = &buf.as_slice()[start..end];
    writer.write_all(bytes)?;
    total += bytes.len();

    Ok((flex_type, total))
}

// ═══════════════════════════════════════════════════════════
//  GeoArrow geometry encoders
// ═══════════════════════════════════════════════════════════

/// Write one nesting level: `[validity][i32 offsets, normalized to 0]`.
///
/// `lo`/`hi` is the range of this level selected by its parent. Returns the
/// bytes written plus the child range the next level down must use, so a
/// sliced array cannot leak a wrong base offset into a deeper level.
fn write_list_level(
    writer: &mut dyn std::io::Write,
    arr: &ListArray,
    lo: usize,
    hi: usize,
) -> Result<(usize, usize, usize)> {
    let count = hi - lo;
    let mut total = 0usize;

    let nulls = arr.nulls().map(|n| n.slice(lo, count));
    total += write_validity_bitmap(writer, nulls.as_ref(), count)?;

    let raw = arr.value_offsets();
    let base = raw[lo];
    let offsets: Vec<i32> = raw[lo..=hi].iter().map(|&o| o - base).collect();
    let bytes =
        unsafe { std::slice::from_raw_parts(offsets.as_ptr() as *const u8, offsets.len() * 4) };
    writer.write_all(bytes)?;
    total += bytes.len();

    Ok((total, raw[lo] as usize, raw[hi] as usize))
}

/// Write the innermost `FixedSizeList<f64, 2>` level: `[validity][f64 LE pairs]`.
///
/// Coordinates are copied through the typed accessor rather than memcpy'd out
/// of the child buffer. A `FixedSizeListArray`'s child is not pre-sliced by the
/// parent's own offset, and getting that wrong shifts every coordinate silently.
/// Boundary tables are reference data — a few thousand rings at most — so the
/// copy is not worth the risk.
fn write_coord_level(
    writer: &mut dyn std::io::Write,
    arr: &FixedSizeListArray,
    lo: usize,
    hi: usize,
) -> Result<usize> {
    let count = hi - lo;
    let mut total = 0usize;

    let nulls = arr.nulls().map(|n| n.slice(lo, count));
    total += write_validity_bitmap(writer, nulls.as_ref(), count)?;

    let mut buf = Vec::with_capacity(count * 16);
    for i in lo..hi {
        let pair = arr.value(i);
        let xy = pair
            .as_any()
            .downcast_ref::<arrow::array::Float64Array>()
            .ok_or_else(|| anyhow::anyhow!("geometry: coordinates are not Float64"))?;
        anyhow::ensure!(xy.len() == 2, "geometry: coordinate is not an (x, y) pair");
        buf.extend_from_slice(&xy.value(0).to_le_bytes());
        buf.extend_from_slice(&xy.value(1).to_le_bytes());
    }
    writer.write_all(&buf)?;
    total += buf.len();

    Ok(total)
}

/// Descend one `List` level, returning the child as a `ListArray`.
fn list_child<'a>(arr: &'a ListArray, what: &str) -> Result<&'a ListArray> {
    arr.values()
        .as_any()
        .downcast_ref::<ListArray>()
        .ok_or_else(|| anyhow::anyhow!("geometry: {what} level is not a List"))
}

/// Descend to the innermost coordinate level.
fn coord_child<'a>(arr: &'a ListArray) -> Result<&'a FixedSizeListArray> {
    arr.values()
        .as_any()
        .downcast_ref::<FixedSizeListArray>()
        .ok_or_else(|| anyhow::anyhow!("geometry: coordinate level is not a FixedSizeList"))
}

/// Encode a GeoArrow polygon column: `List<List<FixedSizeList<f64, 2>>>`.
fn encode_polygon(
    writer: &mut dyn std::io::Write,
    arr: &ListArray,
    num_rows: usize,
) -> Result<(FlexDataType, usize)> {
    let mut total = 0usize;

    let (n, ring_lo, ring_hi) = write_list_level(writer, arr, 0, num_rows)?;
    total += n;

    let rings = list_child(arr, "ring")?;
    let (n, coord_lo, coord_hi) = write_list_level(writer, rings, ring_lo, ring_hi)?;
    total += n;

    total += write_coord_level(writer, coord_child(rings)?, coord_lo, coord_hi)?;

    Ok((FlexDataType::Polygon, total))
}

/// Encode a GeoArrow multipolygon column:
/// `List<List<List<FixedSizeList<f64, 2>>>>`.
fn encode_multi_polygon(
    writer: &mut dyn std::io::Write,
    arr: &ListArray,
    num_rows: usize,
) -> Result<(FlexDataType, usize)> {
    let mut total = 0usize;

    let (n, poly_lo, poly_hi) = write_list_level(writer, arr, 0, num_rows)?;
    total += n;

    let polys = list_child(arr, "polygon")?;
    let (n, ring_lo, ring_hi) = write_list_level(writer, polys, poly_lo, poly_hi)?;
    total += n;

    let rings = list_child(polys, "ring")?;
    let (n, coord_lo, coord_hi) = write_list_level(writer, rings, ring_lo, ring_hi)?;
    total += n;

    total += write_coord_level(writer, coord_child(rings)?, coord_lo, coord_hi)?;

    Ok((FlexDataType::MultiPolygon, total))
}

/// Encode a boolean list column. Values are bit-packed (1 bit per element).
fn encode_list_boolean(
    writer: &mut dyn std::io::Write,
    arr: &ListArray,
    values_slice: &ArrayRef,
    num_rows: usize,
) -> Result<(FlexDataType, usize)> {
    let mut total = 0usize;

    // List-level validity
    total += write_validity_bitmap(writer, arr.nulls(), num_rows)?;

    // Offsets, normalized to start at 0
    let raw_offsets = arr.value_offsets();
    let base = raw_offsets[0];
    let offsets_buf: Vec<i32> = raw_offsets[..=num_rows].iter().map(|&o| o - base).collect();
    let off_bytes = unsafe {
        std::slice::from_raw_parts(offsets_buf.as_ptr() as *const u8, offsets_buf.len() * 4)
    };
    writer.write_all(off_bytes)?;
    total += off_bytes.len();

    // Values-level validity
    let total_values = values_slice.len();
    total += write_validity_bitmap(writer, values_slice.nulls(), total_values)?;

    // Values bit-packed
    let bools = values_slice
        .as_any()
        .downcast_ref::<BooleanArray>()
        .ok_or_else(|| anyhow::anyhow!("list<bool> values failed to downcast to BooleanArray"))?;
    let bitmap_size = (total_values + 7) / 8;
    let mut bits = vec![0u8; bitmap_size];
    for i in 0..total_values {
        if bools.is_valid(i) && bools.value(i) {
            bits[i / 8] |= 1 << (i % 8);
        }
    }
    writer.write_all(&bits)?;
    total += bits.len();

    Ok((FlexDataType::ListBoolean, total))
}

/// Encode a `list<string>` column. Strings are dictionary-encoded across all
/// values. Layout:
/// `[list-validity][dict_count u32][dict_offsets u32×(n+1)][dict_chars][list_offsets i32×(rows+1)][string_indices u32×total]`.
/// `u32::MAX` in `string_indices` marks a null element.
fn encode_list_string(
    writer: &mut dyn std::io::Write,
    arr: &ListArray,
    values_slice: &ArrayRef,
    num_rows: usize,
) -> Result<(FlexDataType, usize)> {
    let mut total = 0usize;

    // List-level validity
    total += write_validity_bitmap(writer, arr.nulls(), num_rows)?;

    // Dictionary-encode strings across all values.
    let strs = values_slice
        .as_any()
        .downcast_ref::<StringArray>()
        .ok_or_else(|| anyhow::anyhow!("list<string> values failed to downcast to StringArray"))?;
    let total_values = strs.len();

    let mut dict: Vec<&[u8]> = Vec::new();
    let mut dict_map: std::collections::HashMap<&[u8], u32> = std::collections::HashMap::new();
    let mut indices: Vec<u32> = Vec::with_capacity(total_values);

    for i in 0..total_values {
        if strs.is_null(i) {
            indices.push(u32::MAX);
        } else {
            let bytes = strs.value(i).as_bytes();
            let idx = *dict_map.entry(bytes).or_insert_with(|| {
                let idx = dict.len() as u32;
                dict.push(bytes);
                idx
            });
            indices.push(idx);
        }
    }

    // dict_count: u32
    let dict_len = dict.len();
    writer.write_all(&(dict_len as u32).to_le_bytes())?;
    total += 4;

    // dict_offsets: u32 × (dict_count + 1)
    let mut dict_offsets: Vec<u32> = Vec::with_capacity(dict_len + 1);
    let mut cursor = 0u32;
    dict_offsets.push(0);
    for bytes in &dict {
        cursor += bytes.len() as u32;
        dict_offsets.push(cursor);
    }
    for &off in &dict_offsets {
        writer.write_all(&off.to_le_bytes())?;
    }
    total += dict_offsets.len() * 4;

    // dict_chars: UTF-8 bytes
    for bytes in &dict {
        writer.write_all(bytes)?;
        total += bytes.len();
    }

    // list_offsets: i32 × (row_count + 1), normalized to start at 0
    let raw_offsets = arr.value_offsets();
    let base = raw_offsets[0];
    let offsets_buf: Vec<i32> = raw_offsets[..=num_rows].iter().map(|&o| o - base).collect();
    let off_bytes = unsafe {
        std::slice::from_raw_parts(offsets_buf.as_ptr() as *const u8, offsets_buf.len() * 4)
    };
    writer.write_all(off_bytes)?;
    total += off_bytes.len();

    // string_indices: u32 × total_values
    let idx_bytes = unsafe {
        std::slice::from_raw_parts(indices.as_ptr() as *const u8, indices.len() * 4)
    };
    writer.write_all(idx_bytes)?;
    total += idx_bytes.len();

    Ok((FlexDataType::ListString, total))
}

/// Write `[len: u32 LE][bitmap: bytes]`. Returns total bytes written
/// (always at least 4). When the array has no nulls, writes length = 0.
fn write_validity_bitmap(
    writer: &mut dyn std::io::Write,
    nulls: Option<&arrow::buffer::NullBuffer>,
    row_count: usize,
) -> Result<usize> {
    match nulls {
        Some(nb) if nb.null_count() > 0 => {
            let bitmap_size = (row_count + 7) / 8;
            let mut bitmap = vec![0u8; bitmap_size];
            for i in 0..row_count {
                if nb.is_valid(i) {
                    bitmap[i / 8] |= 1 << (i % 8);
                }
            }
            writer.write_all(&(bitmap_size as u32).to_le_bytes())?;
            writer.write_all(&bitmap)?;
            Ok(4 + bitmap_size)
        }
        _ => {
            writer.write_all(&0u32.to_le_bytes())?;
            Ok(4)
        }
    }
}
