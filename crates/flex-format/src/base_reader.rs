use std::sync::Arc;
use std::collections::HashMap;
use byteorder::{LittleEndian, ByteOrder};
use anyhow::{Result, ensure};
use arrow::array::Array;

use crate::shard_v3_types::*;
use crate::decode_shard_v3::decode_column_to_arrow_from_gz;

/// Output of a synchronous flex base decode.
pub struct FlexBaseData {
    pub epoch_count: usize,
    pub entity_count: usize,
    pub arrays: HashMap<String, Arc<dyn Array>>,
    pub schema_columns: Vec<ShardColumnConfig>,
    /// Shredded struct columns declared by the shard header. Empty for every
    /// shard written before struct support.
    pub struct_groups: Vec<StructGroup>,
    /// Struct member fields per regrouped logical column.
    pub struct_fields: Vec<(String, arrow::datatypes::Fields)>,
}

/// Synchronously load a whole shard (typically a local base file) into memory,
/// optionally projecting columns. Reads any shard format, selected by its magic.
pub fn read_flex_base(buf: &[u8], names: Option<&[String]>) -> Result<FlexBaseData> {
    read_flex_base_shd3(buf, names)
}

/// [`read_flex_base`] under its historical name (it reads SHD4 as well as SHD3).
pub fn read_flex_base_shd3(buf: &[u8], names: Option<&[String]>) -> Result<FlexBaseData> {
    ensure!(buf.len() >= 8, "SHD3 too short");
    if &buf[0..4] == crate::shard_v4::SHARD_V4_MAGIC {
        return read_flex_base_shd4(buf, names);
    }
    ensure!(&buf[0..4] == SHARD_V3_MAGIC, "Invalid SHD3 magic");

    let json_len = LittleEndian::read_u32(&buf[4..8]) as usize;
    ensure!(buf.len() >= 8 + json_len, "SHD3 truncated header");

    let json_bytes = &buf[8..8 + json_len];
    let schema: ShardV3Schema = serde_json::from_slice(json_bytes)
        .map_err(|e| anyhow::anyhow!("Failed to parse SHD3 JSON schema: {}", e))?;

    let mut arrays = HashMap::new();
    let mut current_offset = 8 + json_len;

    for col in &schema.columns {
        ensure!(buf.len() >= current_offset + col.compressed_len as usize, "SHD3 column truncated");
        
        let is_wanted = match names {
            Some(n) => n.contains(&col.name) ||
                       // A caller projects the *logical* struct column ("metrics"),
                       // but the shard stores its members ("metrics.sym_rate").
                       // Pull in every member of a requested group, so selective
                       // reads can still reassemble it.
                       member_of_requested_group(&col.name, &schema.struct_groups, n) ||
                       col.name == "longitude" || col.name == "latitude" || col.name == "altitude" ||
                       col.name == "h3_index" || col.name == "entity_id", // always fetch system fields
            None => true,
        };

        if is_wanted {
            let compressed = &buf[current_offset..current_offset + col.compressed_len as usize];
            let array = decode_column_to_arrow_from_gz(
                col.data_type,
                compressed, 
                col.decompressed_len as usize, 
                schema.entity_count as usize
            )?;
            arrays.insert(col.name.clone(), array);
        }
        
        current_offset += col.compressed_len as usize;
    }

    // No-op for any shard that declares no groups, i.e. everything written
    // before struct support.
    let struct_fields = crate::struct_group::regroup_structs(&mut arrays, &schema.struct_groups)?;

    Ok(FlexBaseData {
        epoch_count: schema.epoch_count as usize,
        entity_count: schema.entity_count as usize,
        arrays,
        schema_columns: schema.columns,
        struct_groups: schema.struct_groups,
        struct_fields,
    })
}

/// [`read_flex_base_shd3`] for SHD4: same projection rules, same output.
fn read_flex_base_shd4(buf: &[u8], names: Option<&[String]>) -> Result<FlexBaseData> {
    let json_len = LittleEndian::read_u32(&buf[4..8]) as usize;
    ensure!(buf.len() >= 8 + json_len, "SHD4 truncated header");
    let (header, schema) = crate::shard_v4::parse_header(&buf[8..8 + json_len])?;
    let (epoch_count, entity_count, groups) = (header.epoch_count, header.entity_count, header.struct_groups.clone());
    let index = crate::shard_v4::index_from_header(header, &schema, json_len);

    let mut arrays = HashMap::new();
    let mut schema_columns = Vec::with_capacity(index.columns.len());
    for col in &index.columns {
        schema_columns.push(ShardColumnConfig {
            name: col.name.clone(),
            data_type: col.data_type,
            nullable: col.nullable,
            compressed_len: col.compressed_len,
            decompressed_len: col.decompressed_len,
        });
        let is_wanted = match names {
            Some(n) => n.contains(&col.name)
                || member_of_requested_group(&col.name, &groups, n)
                || matches!(col.name.as_str(), "longitude" | "latitude" | "altitude" | "h3_index" | "entity_id"),
            None => true,
        };
        if is_wanted {
            let (start, len) = (col.offset as usize, col.compressed_len as usize);
            ensure!(buf.len() >= start + len, "SHD4 column {} truncated", col.name);
            let span = arrow::buffer::Buffer::from(&buf[start..start + len]);
            let v4 = col.v4.as_ref().expect("SHD4 index column");
            arrays.insert(col.name.clone(), crate::shard_v4::decode_column(v4, &span)?);
        }
    }

    let struct_fields = crate::struct_group::regroup_structs(&mut arrays, &groups)?;
    Ok(FlexBaseData {
        epoch_count: epoch_count as usize,
        entity_count: entity_count as usize,
        arrays,
        schema_columns,
        struct_groups: groups,
        struct_fields,
    })
}

/// True when `col` is a shredded member of a group whose *logical* name was
/// requested. Lets a projection name the struct column without knowing how it
/// is spelled on disk.
fn member_of_requested_group(col: &str, groups: &[StructGroup], requested: &[String]) -> bool {
    groups.iter().any(|g| {
        g.members.iter().any(|m| m == col) && requested.iter().any(|r| r == &g.name)
    })
}
