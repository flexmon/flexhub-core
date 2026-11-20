//! MFB (MetricFlex Binary) reader.
//!
//! Decodes .mfb and sharded .mfb.gz + .bin.gz files into Arrow RecordBatches.
//! Pre-builds static column arrays at load time for zero per-epoch allocation.

use std::sync::Arc;

use arrow::array::*;
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use arrow::record_batch::RecordBatch;
use byteorder::{ByteOrder, LittleEndian};
use tracing::info;

pub use crate::common::gunzip;
use crate::common::{ColumnData, ColumnDef, FlexType, arrow_data_type};

#[allow(dead_code)]
#[derive(Debug, Clone)]
pub struct MfbHeader {
    pub version: u16,
    pub entity_count: u32,
    pub col_count: u16,
    pub flags: u16,
    pub epoch_count: u16,
    pub epoch_interval: u32,
}

/// Decoded MFB data — base (static) + optional temporal columns.
/// Static columns and entity IDs are pre-built as Arrow arrays at load time
/// and shared via Arc across all epoch batches (zero per-epoch allocation).
pub struct MfbData {
    pub header: MfbHeader,
    pub schema: Vec<ColumnDef>,
    #[allow(dead_code)]
    pub dictionary: Vec<String>,
    pub entity_key_name: Option<String>,
    pub entity_key_type: Option<crate::common::FlexType>,
    #[allow(dead_code)]
    pub entity_ids: Option<Vec<u32>>,
    /// Static column data, keyed by column name
    pub static_columns: Vec<(String, ColumnData)>,
    /// Temporal column data (epoch-major), keyed by column name
    pub temporal_columns: Vec<(String, ColumnData)>,
    // ─── Pre-built Arrow arrays (built once, shared across epochs) ───
    /// Pre-built entity ID array
    pub prebuilt_entity_ids: Option<Arc<dyn Array>>,
    /// Pre-built static column arrays (dictionary-resolved for enums)
    pub prebuilt_static: Vec<Arc<dyn Array>>,
    /// Member fields of each `FlexType::ListStruct` column, keyed by column
    /// name. Empty for every shard written before struct support — a
    /// `ListStruct` entry in `schema` is meaningless without its sidecar here.
    pub struct_fields: std::collections::HashMap<String, arrow::datatypes::Fields>,
}

// Manual Debug because Arc<dyn Array> doesn't impl Debug nicely
impl std::fmt::Debug for MfbData {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MfbData")
            .field("header", &self.header)
            .field("entity_key_name", &self.entity_key_name)
            .field("static_columns", &self.static_columns.len())
            .field("temporal_columns", &self.temporal_columns.len())
            .finish()
    }
}

impl MfbData {
    /// Inject temporal columns from manifest descriptions.
    pub fn inject_temporal_columns(&mut self, columns: &[(String, String, bool)]) {
        crate::common::inject_temporal_columns(&mut self.schema, columns, &[]);
    }

    /// Create a minimal MfbData from a FlexSchema (for streaming/lazy discovery).
    /// All columns are treated as temporal since streaming datasets have no base file.
    pub fn from_schema(
        schema_contract: &crate::schema::FlexSchema,
        entity_count: u32,
        epoch_count: u32,
        epoch_interval: u32,
    ) -> Self {
        let entity_key = schema_contract.entity_key.as_ref().map(|k| k.name.as_str());
        let schema: Vec<ColumnDef> = schema_contract.all_columns().iter().map(|c| {
            ColumnDef {
                name: c.name.clone(),
                flex_type: FlexType::from_type_str(&c.col_type),
                // Preserve the manifest's temporal flag so the schema field order
                // (static before temporal) matches the batch array order.
                // For streaming datasets, the shard data is read by hash so both
                // static and temporal columns are resolved from the same hash map.
                // The entity key is an identity field (sliced per epoch), never a
                // temporal data column, so it isn't emitted twice.
                temporal: c.temporal && entity_key != Some(c.name.as_str()),
            }
        }).collect();

        Self {
            header: MfbHeader {
                version: 2,
                entity_count,
                col_count: schema.len() as u16,
                flags: 0,
                epoch_count: epoch_count as u16,
                epoch_interval,
            },
            schema,
            dictionary: vec![],
            entity_key_name: schema_contract.entity_key.as_ref().map(|k| k.name.clone()),
            entity_key_type: schema_contract.entity_key.as_ref().map(|k| crate::common::FlexType::from_type_str(&k.key_type)),
            entity_ids: None,
            static_columns: vec![],
            temporal_columns: vec![],
            prebuilt_entity_ids: None,
            prebuilt_static: vec![],
            // A manifest describes logical columns only; nothing is shredded.
            struct_fields: Default::default(),
        }
    }
}

pub fn mfb_arrow_schema(data: &MfbData) -> SchemaRef {
    let mut fields = Vec::new();

    // MFB identity fields: entity_id + optional entity key
    fields.push(Field::new("_entity_id", DataType::UInt32, false));
    if let (Some(ref key_name), Some(ref key_type)) = (&data.entity_key_name, &data.entity_key_type) {
        fields.push(Field::new(key_name, crate::common::arrow_data_type(*key_type), true));
    }

    // Shared: static columns + temporal columns + virtual epoch columns
    fields.extend(crate::common::flex_schema_to_arrow_fields_with_structs(
        &data.schema,
        data.entity_key_name.as_deref(),
        &[],
        &data.struct_fields,
    ));

    Arc::new(Schema::new(fields))
}

pub fn read_mfb_base(buf: &[u8]) -> anyhow::Result<MfbData> {
    read_mfb_base_with_names(buf, None)
}

pub fn read_mfb_base_with_names(buf: &[u8], names: Option<&[String]>) -> anyhow::Result<MfbData> {
    let base = crate::base_reader::read_flex_base_shd3(buf, names)?;

    let mut schema_cols = Vec::new();
    let mut prebuilt_static = Vec::new();
    let mut dictionary = Vec::new();

    // Empty unless the shard declares struct groups, i.e. for everything
    // written before struct support.
    let struct_fields: std::collections::HashMap<String, arrow::datatypes::Fields> =
        base.struct_fields.iter().cloned().collect();

    for col_cfg in &base.schema_columns {
        let name = &col_cfg.name;

        // A shredded struct is stored as N member columns but is ONE logical
        // column. The reader has already reassembled it, so emit the logical
        // column where the first member sits — keeping the surrounding column
        // order intact — and drop the remaining members.
        if let Some(group) = base
            .struct_groups
            .iter()
            .find(|g| g.members.iter().any(|m| m == name))
        {
            if group.members.first() != Some(name) {
                continue;
            }
            schema_cols.push(ColumnDef {
                name: group.name.clone(),
                flex_type: crate::common::FlexType::ListStruct,
                temporal: false,
            });
            // Absent when a projection skipped the group entirely; the null
            // placeholder keeps prebuilt_static aligned with schema_cols.
            let arr = base.arrays.get(&group.name).cloned().unwrap_or_else(|| {
                crate::common::zero_array(&crate::common::FlexType::ListStruct, base.entity_count)
            });
            prebuilt_static.push(arr);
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

        schema_cols.push(ColumnDef {
            name: name.clone(),
            flex_type: flex_type.clone(),
            temporal: false,
        });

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

    let header = MfbHeader {
        version: 3,
        entity_count: base.entity_count as u32,
        col_count: base.schema_columns.len() as u16,
        flags: 0,
        epoch_count: base.epoch_count as u16,
        epoch_interval: 0, 
    };

    let mut prebuilt_entity_ids = None;
    if let Some(eid_arr) = base.arrays.get("entity_id") {
        prebuilt_entity_ids = Some(eid_arr.clone());
    }

    Ok(MfbData {
        header,
        schema: schema_cols,
        dictionary,
        entity_key_name: None,
        entity_key_type: None,
        entity_ids: None,
        static_columns: Vec::new(),
        temporal_columns: Vec::new(),
        prebuilt_entity_ids,
        prebuilt_static,
        struct_fields,
    })
}



/// Read a raw temporal shard (.bin.gz) as a Float32 array.
/// Shard is raw epoch-major data: epochCount × entityCount values.
/// Uses bulk read for performance (millions of floats per shard).
pub fn read_temporal_shard_f32(buf: &[u8]) -> Vec<f32> {
    let count = buf.len() / 4;
    let mut values = vec![0.0f32; count];
    LittleEndian::read_f32_into(&buf[..count * 4], &mut values);
    values
}

/// Convert MFB data into an Arrow schema.


/// Build an Arrow RecordBatch from MFB data for a specific epoch range.
/// Uses pre-built static column arrays (Arc clone = free, zero allocation).
/// If the data is sharded, `temporal_data` can be passed in from a shard file.
/// `entity_count_override` — for streaming datasets where header.entity_count is 0,
/// pass the actual row count derived from shard array lengths.
/// `local_epoch` — epoch index for slicing temporal arrays (0-based within shard).
///   `epoch` is used for virtual columns (global epoch number).
pub fn mfb_to_record_batch(
    data: &MfbData,
    epoch: u32,
    local_epoch: usize,
    temporal_values: Option<&std::collections::HashMap<u32, Arc<dyn Array>>>,
    start_timestamp: u64,
    epoch_interval: u64,
    entity_count_override: Option<usize>,
    override_schema: Option<SchemaRef>,
) -> anyhow::Result<RecordBatch> {
    // Monolithic bounds check
    if temporal_values.is_none() && epoch >= data.header.epoch_count.into() {
        anyhow::bail!("Epoch index out of bounds (monolithic): {} >= {}", epoch, data.header.epoch_count);
    }

    // For streaming datasets (entity_count=0 in header), use the override from shard data.
    let ec = entity_count_override.unwrap_or(data.header.entity_count as usize);
    // Use the provider's manifest-derived schema when available (single source of truth).
    // Fall back to shard-derived schema for backward compatibility.
    let schema = override_schema.unwrap_or_else(|| mfb_arrow_schema(data));
    let mut arrays: Vec<Arc<dyn Array>> = Vec::new();

    // Entity IDs — pre-built, just Arc clone
    if let Some(ref prebuilt) = data.prebuilt_entity_ids {
        arrays.push(prebuilt.clone());
    } else {
        // Synthesize 0..N entity IDs if missing (common in streaming/lazy datasets)
        arrays.push(Arc::new(UInt32Array::from((0..ec as u32).collect::<Vec<_>>())));
    }

    if let Some(ref key_name) = data.entity_key_name {
        let mut pushed = false;
        if let Some(m) = temporal_values {
            let hash = crate::common::fnv1a_hash(key_name);
            if let Some(values) = m.get(&hash) {
                let start = local_epoch * ec;
                if start < values.len() {
                    let end = (start + ec).min(values.len());
                    arrays.push(values.slice(start, end - start));
                    pushed = true;
                }
            }
        }
        if !pushed {
            arrays.push(arrow::array::new_null_array(&DataType::Utf8, ec));
        }
    }

    // Static columns — pre-built at load time, just Arc clone
    if !data.prebuilt_static.is_empty() {
        for prebuilt in &data.prebuilt_static {
            arrays.push(prebuilt.clone());
        }
    } else if let Some(ref m) = temporal_values {
        // Streaming datasets: no prebuilt statics, but static column data
        // is in the shard hash map. Look up by hash to maintain schema order.
        for col in &data.schema {
            if col.temporal { continue; }
            if data.entity_key_name.as_deref() == Some(&col.name) { continue; }
            let hash = crate::common::fnv1a_hash(&col.name);
            if let Some(values) = m.get(&hash) {
                let start = local_epoch * ec;
                if start < values.len() {
                    let end = (start + ec).min(values.len());
                    arrays.push(values.slice(start, end - start));
                } else {
                    arrays.push(arrow::array::new_null_array(&arrow_data_type(col.flex_type), ec));
                }
            } else {
                arrays.push(arrow::array::new_null_array(&arrow_data_type(col.flex_type), ec));
            }
        }
    }

    // Temporal columns (either from shards or inline)
    for col in &data.schema {
        if !col.temporal { continue; }

        let col_name = &col.name;
        if let Some(ref m) = temporal_values {
            // From external SHD2 shard data — typed arrays (not just Float32)
            // Use local_epoch (0-based offset within the shard) for slicing.
            let hash = crate::common::fnv1a_hash(col_name);
            if let Some(values) = m.get(&hash) {
                let start = local_epoch * ec;
                let end = start + ec;
                if start < values.len() {
                    let end = end.min(values.len());
                    let len = end - start;
                    arrays.push(values.slice(start, len));
                } else {
                    // Epoch out of bounds for this shard's data
                    arrays.push(arrow::array::new_null_array(&arrow_data_type(col.flex_type), ec));
                }
            } else {
                // Return nulls if column is missing from shard
                arrays.push(arrow::array::new_null_array(&arrow_data_type(col.flex_type), ec));
            }
        } else {
            // From inline temporal data (monolithic MFB)
            if let Some((_, col_data)) = data.temporal_columns.iter().find(|(n, _)| n == col_name) {
                let start = (epoch as usize) * ec;
                let end = start + ec;
                arrays.push(crate::common::column_data_slice_to_arrow(
                    col_data, start, end, Some(col), &data.dictionary,
                ));
            } else {
                arrays.push(arrow::array::new_null_array(&arrow_data_type(col.flex_type), ec));
            }
        }
    }

    // Virtual epoch columns — ALWAYS LAST 3 (use global epoch for timestamps)
    arrays.extend(crate::common::virtual_epoch_arrays(epoch, ec, start_timestamp, epoch_interval));

    // Cast any arrays whose type doesn't match the schema (defense in depth).
    // This handles the case where old shard data has different types than the manifest.
    for i in 0..arrays.len() {
        let expected = schema.field(i).data_type();
        let actual = arrays[i].data_type();
        if expected != actual {
            match arrow::compute::cast(&arrays[i], expected) {
                Ok(casted) => {
                    info!("BATCH_COL {} '{}': cast {:?} → {:?}", i, schema.field(i).name(), actual, expected);
                    arrays[i] = casted;
                }
                Err(e) => {
                    info!("BATCH_COL {} '{}': cast failed {:?} → {:?}: {}", i, schema.field(i).name(), actual, expected, e);
                }
            }
        }
    }

    Ok(RecordBatch::try_new(schema, arrays)?)
}
