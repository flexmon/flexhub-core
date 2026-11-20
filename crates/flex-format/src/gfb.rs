//! GFB (GeoFlex Binary) reader.
//!
//! Decodes .gfb base files into tabular data with positions, static columns,
//! and temporal shard support. Supports both GFB v1 (48-byte header) and
//! GFB v2 (64-byte header with section index).
//! Pre-builds static column arrays and entity IDs at load time.

use std::sync::Arc;

use arrow::array::*;
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use arrow::record_batch::RecordBatch;
use byteorder::{ByteOrder, LittleEndian};

pub use crate::common::gunzip;
use crate::common::{ColumnData, ColumnDef, FlexType, GFB_HAS_ALTITUDE};


#[allow(dead_code)]
#[derive(Debug, Clone)]
pub struct GfbHeader {
    pub version: u16,
    pub flags: u16,
    pub feature_count: u32,
    pub geom_type: u8,
    pub epoch_count: u16,
    pub epoch_interval: u32,
    pub col_count: u16,
    pub has_altitude: bool,
    pub geom_is_temporal: bool,
    pub floats_per_pos: u8,
}

/// Decoded GFB base data with pre-built Arrow arrays.
pub struct GfbData {
    pub header: GfbHeader,
    pub schema: Vec<ColumnDef>,
    #[allow(dead_code)]
    pub dictionary: Vec<String>,
    pub data_count: usize,
    pub static_columns: Vec<(String, ColumnData)>,
    pub temporal_columns: Vec<(String, ColumnData)>,
    /// Static positions (lon, lat [, alt]) for non-temporal-geometry
    pub static_positions: Option<Vec<f32>>,
    /// Temporal positions: epoch-major flat [lon, lat, (alt), ...] for temporal-geometry
    pub temporal_positions: Option<Vec<f32>>,
    pub floats_per_pos: usize,
    // ─── Complex Geometry Offsets ───
    /// Per-feature vertex/point offsets for multi_point(2), line(3): length = featureCount + 1
    #[allow(dead_code)]
    pub vertex_offsets: Option<Vec<u32>>,
    /// Per-feature → ring offsets for polygon(5): length = featureCount + 1
    #[allow(dead_code)]
    pub feature_offsets: Option<Vec<u32>>,
    /// Per-ring → vertex offsets for polygon(5), multi_polygon(6): length = totalRings + 1
    #[allow(dead_code)]
    pub ring_offsets: Option<Vec<u32>>,
    /// Per-feature → polygon offsets for multi_polygon(6): length = featureCount + 1
    #[allow(dead_code)]
    pub polygon_offsets: Option<Vec<u32>>,
    /// Pre-computed triangle indices for polygon(5), multi_polygon(6)
    #[allow(dead_code)]
    pub triangles: Option<Vec<u32>>,
    /// Total vertex count for complex geometries (derived from offsets)
    pub total_vertices: usize,
    // ─── Entity IDs ───
    /// Entity key column name (e.g., "macaddress")
    pub entity_key_name: Option<String>,
    /// Dictionary-resolved entity ID strings per feature
    #[allow(dead_code)]
    pub entity_id_strings: Option<Vec<String>>,
    // ─── Pre-built Arrow arrays ───
    /// Pre-built entity IDs (0..N), shared across epochs
    pub prebuilt_entity_ids: Arc<UInt32Array>,
    /// Pre-built entity key column (resolved strings)
    pub prebuilt_entity_key: Option<Arc<StringArray>>,
    /// Pre-built static column arrays
    pub prebuilt_static: std::collections::HashMap<String, Arc<dyn Array>>,
    /// Whether this is GFB v2 (affects shard column layout: packed vs padded)
    #[allow(dead_code)]
    pub is_v2: bool,
}

// Manual Debug
impl std::fmt::Debug for GfbData {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GfbData")
            .field("header", &self.header)
            .field("data_count", &self.data_count)
            .field("entity_key_name", &self.entity_key_name)
            .field("static_columns", &self.static_columns.len())
            .finish()
    }
}

/// Read the GFB base file with column pruning.
/// Only decodes static columns whose names appear in `projected_columns`.
pub fn read_gfb_base_projected(_buf: &[u8], _projected_columns: &[String]) -> anyhow::Result<GfbData> {
    anyhow::bail!("read_gfb_base_projected is no longer supported. Use SHD2 selective fetching.")
}

/// Read the GFB base file, dispatching on magic.
pub fn read_gfb_base(buf: &[u8]) -> anyhow::Result<GfbData> {
    read_gfb_base_with_names(buf, None)
}

pub fn read_gfb_base_with_names(buf: &[u8], names: Option<&[String]>) -> anyhow::Result<GfbData> {
    anyhow::ensure!(buf.len() >= 4, "GFB too short");
    let magic = &buf[0..4];
    if magic == b"GFB2" || magic == b"SHD2" || magic == b"SHD3" || magic == b"SHD4" {
        return read_gfb_base_v2_inner(buf, names);
    }
    anyhow::bail!("Invalid GFB magic: {:?}. Only GFB2/SHD2/SHD3/SHD4 supported.", magic);
}



// ═══════════════════════════════════════════════════════════
/// Read only the metadata (header, schema, dictionary, entity IDs) from a GFB v2 file.
/// Does not load any static or temporal column data.
pub fn read_gfb_v2_metadata(buf: &[u8]) -> anyhow::Result<GfbData> {
    read_gfb_base_v2_inner(buf, Some(&[])) // empty projection = no data columns
}

/// Read GFB v2 base file. Only supports SHD2 (columnar columnar).
fn read_gfb_base_v2_inner(buf: &[u8], names: Option<&[String]>) -> anyhow::Result<GfbData> {
    anyhow::ensure!(buf.len() >= 16, "GFB v2 too short");

    let magic = &buf[0..4];
    let is_shd2_or_v3 = magic == b"SHD2" || magic == b"SHD3" || magic == b"SHD4";

    if is_shd2_or_v3 {
        return read_gfb_v2_shd2(buf, names);
    }

    anyhow::bail!("Invalid GFB magic: {:?}. Only SHD2/SHD3/SHD4 supported.", magic);
}

// ═══════════════════════════════════════════════════════════
// Arrow schema and RecordBatch builders
// ═══════════════════════════════════════════════════════════

/// Build Arrow schema from GFB data.
impl GfbData {
    /// Inject temporal columns from manifest descriptions.
    pub fn inject_temporal_columns(&mut self, columns: &[(String, String, bool)]) {
        // GFB-specific: detect altitude from manifest
        if columns.iter().any(|(name, _, _)| name == "altitude") {
            self.header.has_altitude = true;
        }
        // Skip geometry columns (handled as first-class GFB fields)
        crate::common::inject_temporal_columns(
            &mut self.schema, columns, &["longitude", "latitude", "altitude"],
        );
    }

    /// Build a metadata-only GfbData from manifest column definitions.
    ///
    /// Used by the streaming provider: no base file is loaded. The skeleton
    /// carries the correct schema (with temporal flags) and entity_key info
    /// so that `gfb_arrow_schema()` and `gfb_to_record_batch()` produce
    /// the right column layout. `data_count = 0` — each shard reads its own
    /// feature count from the SHD2 header at query time.
    pub fn from_manifest_skeleton(
        columns: &[(String, String, bool)],  // (name, type_str, temporal)
        entity_key_name: Option<String>,
        has_altitude: bool,
    ) -> Self {
        let geom_names = ["longitude", "latitude", "altitude"];
        let mut schema = Vec::new();

        for (name, type_str, temporal) in columns {
            // Skip geometry columns — they're first-class fields, not schema columns
            if geom_names.contains(&name.as_str()) { continue; }
            // NOTE: Do NOT skip entity_key here. The entity key is a normal column
            // stored in the SHD3 shard with a hash key. If we skip it from schema,
            // the ArrayMap lookup in gfb_to_record_batch falls through to the
            // empty-string fallback. Keep it in schema so it is resolved from the map.
            schema.push(ColumnDef {
                name: name.clone(),
                flex_type: FlexType::from_type_str(type_str),
                temporal: *temporal,
            });
        }

        let fpp = if has_altitude { 3 } else { 2 };

        GfbData {
            header: GfbHeader {
                version: 2,
                flags: if has_altitude { GFB_HAS_ALTITUDE } else { 0 },
                feature_count: 0,
                geom_type: 1,
                epoch_count: 0,
                epoch_interval: 0,
                col_count: schema.len() as u16,
                has_altitude,
                geom_is_temporal: true,
                floats_per_pos: fpp as u8,
            },
            schema,
            dictionary: Vec::new(),
            data_count: 0,
            static_columns: Vec::new(),
            temporal_columns: Vec::new(),
            static_positions: None,
            temporal_positions: None,
            floats_per_pos: fpp,
            vertex_offsets: None,
            feature_offsets: None,
            ring_offsets: None,
            polygon_offsets: None,
            triangles: None,
            total_vertices: 0,
            entity_key_name,
            entity_id_strings: None,
            prebuilt_entity_ids: Arc::new(UInt32Array::from(Vec::<u32>::new())),
            prebuilt_entity_key: None,
            prebuilt_static: std::collections::HashMap::new(),
            is_v2: true,
        }
    }
}

pub fn gfb_arrow_schema(data: &GfbData) -> SchemaRef {
    let mut fields = Vec::new();

    // GFB identity fields: entity_id + optional entity key
    fields.push(Field::new("_entity_id", DataType::UInt32, false));
    if let Some(ref key_name) = data.entity_key_name {
        // Entity keys are always encoded as DictString32 (enum32) in the shard.
        // Declaring Utf8 here causes a type mismatch with the decoded Dictionary array
        // which silently produces empty strings via the reconcile fallback. Use the
        // same Dictionary type the shard decoder actually produces.
        let key_dt = DataType::Dictionary(
            Box::new(DataType::UInt32),
            Box::new(DataType::Utf8),
        );
        fields.push(Field::new(key_name, key_dt, true));
    }

    // GFB geometry fields: longitude, latitude, [altitude]
    fields.push(Field::new("longitude", DataType::Float32, true));
    fields.push(Field::new("latitude", DataType::Float32, true));
    if data.header.has_altitude {
        fields.push(Field::new("altitude", DataType::Float32, true));
    }

    // Shared: static columns + temporal columns + virtual epoch columns
    // Skip geometry column names (already handled above as dedicated fields)
    fields.extend(crate::common::flex_schema_to_arrow_fields(
        &data.schema,
        data.entity_key_name.as_deref(),
        &["longitude", "latitude", "altitude"],
    ));

    Arc::new(Schema::new(fields))
}



/// Input source for temporal data in `gfb_to_record_batch`.
pub enum GfbTemporalInput<'a> {
    /// No temporal data (metadata probe, base-file-only).
    None,
    /// Raw shard bytes (v1 legacy: positions + temporal columns packed).
    RawShard { buf: &'a [u8], shard_epoch_count: usize },
    /// Selectively-fetched v2 shard columns (main FlexDB path).
    ColumnMap { map: &'a crate::common::ColumnMap },
    /// SHD3 streaming decoder path (natively pre-parsed Arrow arrays).
    ArrayMap { map: &'a std::collections::HashMap<u32, Arc<dyn Array>> },
}

/// Rows of one epoch from a shard column in an ArrayMap.
///
/// A multi-epoch shard stores every column epoch-major across all epochs
/// (`epoch_count × dc` rows) — including static columns and the entity key,
/// whose values repeat per epoch, because an SHD3 batch has one row count.
/// Single-epoch shards store `dc` rows. Return the `dc` rows for `local_epoch`
/// in the first case and the array unchanged in the second, so every column of
/// the per-epoch batch has the same length.
fn epoch_rows(arr: &Arc<dyn Array>, local_epoch: usize, dc: usize) -> anyhow::Result<Arc<dyn Array>> {
    if arr.len() <= dc {
        return Ok(arr.clone());
    }
    let start = local_epoch * dc;
    anyhow::ensure!(
        start + dc <= arr.len(),
        "GFB shard column has {} rows; epoch {} of {} entities needs rows {}..{}",
        arr.len(), local_epoch, dc, start, start + dc
    );
    Ok(arr.slice(start, dc))
}

/// Build Arrow RecordBatch for one epoch from GFB data.
///
/// Unified function — replaces the former `gfb_to_record_batch`,
/// `gfb_to_record_batch_fast`, and `gfb_to_record_batch_from_map`.
pub fn gfb_to_record_batch(
    data: &GfbData,
    epoch: u32,
    local_epoch: usize,
    temporal_input: GfbTemporalInput<'_>,
    start_timestamp: u64,
    epoch_interval: u64,
    override_schema: Option<SchemaRef>,
    data_count_override: Option<usize>,
) -> anyhow::Result<RecordBatch> {
    let dc = data_count_override.unwrap_or(data.data_count);
    let schema = override_schema.unwrap_or_else(|| gfb_arrow_schema(data));
    let mut arrays: Vec<Arc<dyn Array>> = Vec::new();
    let fpp = data.floats_per_pos;

    // ── 1. Entity IDs — pre-built or generated on-the-fly for streaming skeleton ──
    if data.prebuilt_entity_ids.len() == dc {
        arrays.push(data.prebuilt_entity_ids.clone() as Arc<dyn Array>);
    } else {
        // Streaming skeleton: generate 0..dc entity IDs
        arrays.push(Arc::new(UInt32Array::from((0..dc as u32).collect::<Vec<u32>>())));
    }

    // Entity key column (if present bounds)
    if let Some(ref key_name) = data.entity_key_name {
        let mut from_map = None;
        if let GfbTemporalInput::ArrayMap { map } = &temporal_input {
            let hash = crate::common::fnv1a_hash(key_name);
            from_map = map.get(&hash).cloned();
        }

        if let Some(arr) = from_map {
            arrays.push(epoch_rows(&arr, local_epoch, dc)?);
        } else if let Some(ref prebuilt) = data.prebuilt_entity_key {
            if prebuilt.len() == dc {
                arrays.push(prebuilt.clone() as Arc<dyn Array>);
            } else {
                // Size mismatch (e.g. streaming update): fill with empty strings
                arrays.push(Arc::new(StringArray::from(vec![""; dc])));
            }
        } else {
            // Streaming skeleton: fill with empty strings
            arrays.push(Arc::new(StringArray::from(vec![""; dc])));
        }
    }

    // ── 2. Positions ──
    match &temporal_input {
        GfbTemporalInput::ArrayMap { map } => {
            let geom_names: [&str; 3] = ["longitude", "latitude", "altitude"];
            for &name in &geom_names {
                if name == "altitude" && !data.header.has_altitude { continue; }
                let hash = crate::common::fnv1a_hash(name);
                if let Some(arr) = map.get(&hash) {
                    let start = local_epoch * dc;
                    if start < arr.len() {
                        let end = (start + dc).min(arr.len());
                        arrays.push(arr.slice(start, end - start));
                    } else {
                        arrays.push(Arc::new(Float32Array::from(vec![0.0f32; dc])));
                    }
                } else if let Some(ref pos) = data.static_positions {
                    let idx = if name == "longitude" { 0 } else if name == "latitude" { 1 } else { 2 };
                    let mut v = Vec::with_capacity(dc);
                    for i in 0..dc { v.push(pos[i * fpp + idx]); }
                    arrays.push(Arc::new(Float32Array::from(v)));
                } else {
                    arrays.push(Arc::new(Float32Array::from(vec![0.0f32; dc])));
                }
            }
        }
        GfbTemporalInput::ColumnMap { map } => {
            // v2 selective fetch: read geometry from map
            let geom_names: [&str; 3] = ["longitude", "latitude", "altitude"];
            for &name in &geom_names {
                if name == "altitude" && !data.header.has_altitude { continue; }
                let hash = crate::common::fnv1a_hash(name);
                if let Some(bytes) = map.get(&hash) {
                    let elem_size = 4;
                    let epoch_byte_off = local_epoch * dc * elem_size;
                    if epoch_byte_off + dc * elem_size <= bytes.len() {
                        let slice = &bytes[epoch_byte_off..epoch_byte_off + dc * elem_size];
                        let mut v = vec![0.0f32; dc];
                        LittleEndian::read_f32_into(slice, &mut v);
                        arrays.push(Arc::new(Float32Array::from(v)));
                    } else {
                        arrays.push(Arc::new(Float32Array::from(vec![0.0f32; dc])));
                    }
                } else if let Some(ref pos) = data.static_positions {
                    let idx = if name == "longitude" { 0 } else if name == "latitude" { 1 } else { 2 };
                    let mut v = Vec::with_capacity(dc);
                    for i in 0..dc { v.push(pos[i * fpp + idx]); }
                    arrays.push(Arc::new(Float32Array::from(v)));
                } else {
                    arrays.push(Arc::new(Float32Array::from(vec![0.0f32; dc])));
                }
            }
        }
        GfbTemporalInput::RawShard { buf, shard_epoch_count } => {
            if data.header.geom_is_temporal {
                let geom_floats = shard_epoch_count * dc * fpp;
                let shard_floats = buf.len() / 4;
                let pos_offset = local_epoch * dc * fpp;

                if geom_floats <= shard_floats && pos_offset + dc * fpp <= geom_floats {
                    let byte_end = geom_floats * 4;
                    let mut all_pos = vec![0.0f32; geom_floats];
                    LittleEndian::read_f32_into(&buf[..byte_end], &mut all_pos);

                    let mut lons = Vec::with_capacity(dc);
                    let mut lats = Vec::with_capacity(dc);
                    let mut alts = if data.header.has_altitude { Some(Vec::with_capacity(dc)) } else { None };
                    for i in 0..dc {
                        lons.push(all_pos[pos_offset + i * fpp]);
                        lats.push(all_pos[pos_offset + i * fpp + 1]);
                        if let Some(ref mut a) = alts { a.push(all_pos[pos_offset + i * fpp + 2]); }
                    }
                    arrays.push(Arc::new(Float32Array::from(lons)));
                    arrays.push(Arc::new(Float32Array::from(lats)));
                    if let Some(a) = alts { arrays.push(Arc::new(Float32Array::from(a))); }
                } else {
                    emit_zero_positions(&mut arrays, dc, data.header.has_altitude);
                }
            } else {
                emit_static_or_zero_positions(&mut arrays, data, dc, fpp);
            }
        }
        GfbTemporalInput::None => {
            emit_static_or_zero_positions(&mut arrays, data, dc, fpp);
        }
    }

    // ── 3 & 4. Data columns (static + temporal) ──
    //
    // ColumnMap: SHD2 shards contain ALL columns in one map. Read every
    //   non-geometry schema column from the map regardless of temporal flag.
    //   This handles both standard shards (where base prebuilt_static exists
    //   but ColumnMap also has the data) and streaming skeletons (where
    //   prebuilt_static is empty).
    //
    // RawShard/None: legacy paths — static columns come from prebuilt_static,
    //   temporal columns come from inline data or shard bytes.
    match &temporal_input {
        GfbTemporalInput::ArrayMap { map } => {
            let geom_names: [&str; 3] = ["longitude", "latitude", "altitude"];
            let ek = data.entity_key_name.as_deref();

            // Static columns — pre-built at load time, lookup exactly by schema ordering
            for col in &data.schema {
                if col.temporal { continue; }
                if geom_names.contains(&col.name.as_str()) { continue; }
                if ek == Some(col.name.as_str()) { continue; }
                
                let hash = crate::common::fnv1a_hash(&col.name);
                if let Some(arr) = map.get(&hash) {
                    arrays.push(epoch_rows(arr, local_epoch, dc)?);
                } else if let Some(arr) = data.prebuilt_static.get(&col.name) {
                    arrays.push(arr.clone());
                } else {
                    // Fallback to zero array if missing
                    arrays.push(crate::common::zero_array(&col.flex_type, dc));
                }
            }

            for col in &data.schema {
                if !col.temporal { continue; }
                if geom_names.contains(&col.name.as_str()) { continue; }
                let hash = crate::common::fnv1a_hash(&col.name);
                if let Some(values) = map.get(&hash) {
                    let start = local_epoch * dc;
                    if start < values.len() {
                        let end = (start + dc).min(values.len());
                        arrays.push(values.slice(start, end - start));
                    } else {
                        arrays.push(crate::common::zero_array(&col.flex_type, dc));
                    }
                } else {
                    arrays.push(crate::common::zero_array(&col.flex_type, dc));
                }
            }
            tracing::debug!("ArrayMap lengths: total_so_far={}, prebuilt={}, temporal_cols={}",
                arrays.len(), data.prebuilt_static.len(), data.schema.iter().filter(|c| c.temporal && !geom_names.contains(&c.name.as_str())).count());
        }
        GfbTemporalInput::ColumnMap { map } => {
            let geom_names: [&str; 3] = ["longitude", "latitude", "altitude"];
            let ek = data.entity_key_name.as_deref();

            // Static columns — pre-built at load time, lookup exactly by schema ordering
            for col in &data.schema {
                if col.temporal { continue; }
                if geom_names.contains(&col.name.as_str()) { continue; }
                if ek == Some(col.name.as_str()) { continue; }
                
                if let Some(arr) = data.prebuilt_static.get(&col.name) {
                    arrays.push(arr.clone());
                } else {
                    arrays.push(crate::common::zero_array(&col.flex_type, dc));
                }
            }

            // Then temporal cols
            for col in &data.schema {
                if !col.temporal { continue; }
                if geom_names.contains(&col.name.as_str()) { continue; }
                if col.flex_type.is_list() || col.flex_type.is_geometry() {
                    // Legacy byte-sliced temporal path can't represent lists or
                    // nested geometry — both have byte_size() == 0, so slicing
                    // would yield garbage rather than a null column.
                    arrays.push(crate::common::zero_array(&col.flex_type, dc));
                    continue;
                }
                let hash = crate::common::fnv1a_hash(&col.name);
                if let Some(bytes) = map.get(&hash) {
                    let elem_size = col.flex_type.byte_size();
                    // Temporal: epoch-sliced
                    let epoch_byte_off = local_epoch * dc * elem_size;
                    if epoch_byte_off + dc * elem_size <= bytes.len() {
                        let slice = &bytes[epoch_byte_off..epoch_byte_off + dc * elem_size];
                        arrays.push(crate::common::column_bytes_to_arrow(slice, &col.flex_type, dc, &data.dictionary));
                    } else {
                        arrays.push(crate::common::zero_array(&col.flex_type, dc));
                    }
                } else {
                    arrays.push(crate::common::zero_array(&col.flex_type, dc));
                }
            }
        }
        GfbTemporalInput::RawShard { buf, shard_epoch_count } => {
            let geom_names: [&str; 3] = ["longitude", "latitude", "altitude"];
            let ek = data.entity_key_name.as_deref();

            // ── 3. Static columns — pre-built, just Arc clone ──
            for col in &data.schema {
                if col.temporal { continue; }
                if geom_names.contains(&col.name.as_str()) { continue; }
                if ek == Some(col.name.as_str()) { continue; }
                if let Some(arr) = data.prebuilt_static.get(&col.name) {
                    arrays.push(arr.clone());
                } else {
                    arrays.push(crate::common::zero_array(&col.flex_type, dc));
                }
            }
            // ── 4. Temporal columns from raw shard ──
            let geom_floats = if data.header.geom_is_temporal { shard_epoch_count * dc * fpp } else { 0 };
            let geom_byte_count = geom_floats * 4;
            let mut attr_byte_off = geom_byte_count;

            for col in data.schema.iter().filter(|c| c.temporal) {
                if col.flex_type.is_list() || col.flex_type.is_geometry() {
                    arrays.push(crate::common::zero_array(&col.flex_type, dc));
                    continue;
                }
                let elem_size = col.flex_type.byte_size();
                let col_shard_bytes = shard_epoch_count * dc * elem_size;
                let epoch_byte_off = local_epoch * dc * elem_size;

                if attr_byte_off + col_shard_bytes <= buf.len() {
                    let col_start = attr_byte_off + epoch_byte_off;
                    let col_end = col_start + dc * elem_size;
                    let slice = &buf[col_start..col_end.min(buf.len())];
                    arrays.push(crate::common::column_bytes_to_arrow(slice, &col.flex_type, dc, &data.dictionary));
                } else {
                    arrays.push(crate::common::zero_array(&col.flex_type, dc));
                }
                attr_byte_off += col_shard_bytes;
            }
        }
        GfbTemporalInput::None => {
            let geom_names: [&str; 3] = ["longitude", "latitude", "altitude"];
            let ek = data.entity_key_name.as_deref();

            // ── 3. Static columns — pre-built, just Arc clone ──
            for col in &data.schema {
                if col.temporal { continue; }
                if geom_names.contains(&col.name.as_str()) { continue; }
                if ek == Some(col.name.as_str()) { continue; }
                if let Some(arr) = data.prebuilt_static.get(&col.name) {
                    arrays.push(arr.clone());
                } else {
                    arrays.push(crate::common::zero_array(&col.flex_type, dc));
                }
            }
            // ── 4. From inline temporal data (base file) ──
            for col in data.schema.iter().filter(|c| c.temporal) {
                if let Some((_, col_data)) = data.temporal_columns.iter().find(|(n, _)| n == &col.name) {
                    let start = (epoch as usize) * dc;
                    let end = (start + dc).min(col_data.len());
                    arrays.push(crate::common::column_data_slice_to_arrow(
                        col_data, start, end, Some(col), &data.dictionary,
                    ));
                    arrays.push(arrow::array::new_null_array(&crate::common::arrow_data_type(col.flex_type.clone()), dc));
                }
            }
        }
    }

    // ── 5. Virtual epoch columns — ALWAYS LAST 3 ──
    arrays.extend(crate::common::virtual_epoch_arrays(epoch, dc, start_timestamp, epoch_interval));

    tracing::debug!("GFB BATCH TRACE: pushed {} arrays for schema of size {}", arrays.len(), schema.fields().len());
    tracing::debug!("GFB prebuilt: {}, schema temporal: {}", data.prebuilt_static.len(), data.schema.iter().filter(|c| c.temporal).count());

    // Defense-in-depth: cast any arrays whose type doesn't match the schema
    crate::common::reconcile_batch_types(&mut arrays, &schema);
    
    if arrays.len() != schema.fields().len() {
        tracing::error!("GFB SCHEMA MISMATCH! Arrays: {}, Fields: {}. Schema: {:#?}", arrays.len(), schema.fields().len(), schema.fields());
    }
    for (i, arr) in arrays.iter().enumerate() {
        if i < schema.fields().len() {
            if arr.len() != dc {
                tracing::error!("GFB ARRAY LENGTH MISMATCH! Field {} has len {} but expected dc {}", schema.field(i).name(), arr.len(), dc);
            }
        }
    }
    
    match RecordBatch::try_new(schema, arrays) {
        Ok(rb) => Ok(rb),
        Err(e) => {
            tracing::error!("RecordBatch try_new FAILED: {}", e);
            Err(e.into())
        }
    }
}

/// Emit static positions from GfbData or zeros.
fn emit_static_or_zero_positions(arrays: &mut Vec<Arc<dyn Array>>, data: &GfbData, dc: usize, fpp: usize) {
    if let Some(ref pos) = data.static_positions {
        let mut lons = Vec::with_capacity(dc);
        let mut lats = Vec::with_capacity(dc);
        let mut alts = if data.header.has_altitude { Some(Vec::with_capacity(dc)) } else { None };
        for i in 0..dc {
            lons.push(pos[i * fpp]);
            lats.push(pos[i * fpp + 1]);
            if let Some(ref mut a) = alts { a.push(pos[i * fpp + 2]); }
        }
        arrays.push(Arc::new(Float32Array::from(lons)));
        arrays.push(Arc::new(Float32Array::from(lats)));
        if let Some(a) = alts { arrays.push(Arc::new(Float32Array::from(a))); }
    } else if let Some(ref temp_pos) = data.temporal_positions {
        // Temporal geometry from inline temporal_positions
        let mut lons = Vec::with_capacity(dc);
        let mut lats = Vec::with_capacity(dc);
        let mut alts = if data.header.has_altitude { Some(Vec::with_capacity(dc)) } else { None };
        for i in 0..dc {
            let idx = i * fpp;
            if idx + fpp <= temp_pos.len() {
                lons.push(temp_pos[idx]);
                lats.push(temp_pos[idx + 1]);
                if let Some(ref mut a) = alts { a.push(temp_pos[idx + 2]); }
            } else {
                lons.push(0.0);
                lats.push(0.0);
                if let Some(ref mut a) = alts { a.push(0.0); }
            }
        }
        arrays.push(Arc::new(Float32Array::from(lons)));
        arrays.push(Arc::new(Float32Array::from(lats)));
        if let Some(a) = alts { arrays.push(Arc::new(Float32Array::from(a))); }
    } else {
        emit_zero_positions(arrays, dc, data.header.has_altitude);
    }
}

/// Emit zero-filled position arrays.
fn emit_zero_positions(arrays: &mut Vec<Arc<dyn Array>>, dc: usize, has_altitude: bool) {
    arrays.push(Arc::new(Float32Array::from(vec![0.0f32; dc])));
    arrays.push(Arc::new(Float32Array::from(vec![0.0f32; dc])));
    if has_altitude {
        arrays.push(Arc::new(Float32Array::from(vec![0.0f32; dc])));
    }
}

fn read_gfb_v2_shd2(buf: &[u8], names: Option<&[String]>) -> anyhow::Result<GfbData> {
    let base = crate::base_reader::read_flex_base_shd3(buf, names)?;

    let mut schema_cols = Vec::new();
    let static_columns_data = Vec::new(); // legacy
    let mut prebuilt_static = std::collections::HashMap::new();

    // Check for geometry in the parsed arrays
    let has_longitude = base.arrays.contains_key("longitude");
    let has_latitude = base.arrays.contains_key("latitude");
    let has_altitude = base.arrays.contains_key("altitude");
    
    anyhow::ensure!(has_longitude && has_latitude, "GFB SHD3 must contain longitude and latitude");

    let mut static_lon = None;
    let mut static_lat = None;
    let mut static_alt = None;

    if let Some(lon_arr) = base.arrays.get("longitude") {
        // Natively wrap ArrayData ensuring absolute zero-copy structures inherently without downcast Any matching
        let lon_f32 = arrow::array::Float32Array::from(lon_arr.to_data());
        static_lon = Some(lon_f32.values().to_vec());
    }
    if let Some(lat_arr) = base.arrays.get("latitude") {
        let lat_f32 = arrow::array::Float32Array::from(lat_arr.to_data());
        static_lat = Some(lat_f32.values().to_vec());
    }
    if let Some(alt_arr) = base.arrays.get("altitude") {
        let alt_f32 = arrow::array::Float32Array::from(alt_arr.to_data());
        static_alt = Some(alt_f32.values().to_vec());
    }

    let mut dictionary = Vec::new(); // MFB/GFB dictionary exported to JS via Python
    
    for col_cfg in &base.schema_columns {
        let name = &col_cfg.name;
        // Skip geometry columns
        if name == "longitude" || name == "latitude" || name == "altitude" || name == "entity_id" {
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

        schema_cols.push(crate::common::ColumnDef {
            name: name.clone(),
            flex_type: flex_type.clone(),
            temporal: false, // SHD3 base files are static by definition
        });

        if let Some(arr) = base.arrays.get(name) {
            prebuilt_static.insert(name.clone(), arr.clone());
            
            // Extract dictionary if it's a DictionaryArray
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
            // Missing array, construct empty
            let zero = crate::common::zero_array(&flex_type, base.entity_count);
            prebuilt_static.insert(name.clone(), zero);
        }
    }

    // Interleave positions
    let mut static_positions = None;
    if let (Some(lon), Some(lat)) = (&static_lon, &static_lat) {
        if lon.len() >= base.entity_count && lat.len() >= base.entity_count {
            let fpp = if has_altitude { 3 } else { 2 };
            let mut pos_merged = vec![0.0f32; base.entity_count * fpp];
            for i in 0..base.entity_count {
                pos_merged[i * fpp] = lon[i];
                pos_merged[i * fpp + 1] = lat[i];
                if has_altitude {
                    if let Some(ref alt) = static_alt {
                        if alt.len() >= base.entity_count {
                            pos_merged[i * fpp + 2] = alt[i];
                        }
                    }
                }
            }
            static_positions = Some(pos_merged);
        }
    }

    let header = GfbHeader {
        version: 3,
        flags: if has_altitude { crate::common::GFB_HAS_ALTITUDE } else { 0 },
        feature_count: base.entity_count as u32,
        geom_type: 1, // point
        epoch_count: 0,
        epoch_interval: 0,
        col_count: base.schema_columns.len() as u16,
        has_altitude,
        geom_is_temporal: false,
        floats_per_pos: if has_altitude { 3 } else { 2 },
    };

    let fpp = if has_altitude { 3 } else { 2 };

    let mut prebuilt_entity_ids = Arc::new(arrow::array::UInt32Array::from((0..base.entity_count as u32).collect::<Vec<u32>>()));
    if let Some(eid_arr) = base.arrays.get("entity_id") {
        if let Some(u32_arr) = eid_arr.as_any().downcast_ref::<arrow::array::UInt32Array>() {
            prebuilt_entity_ids = Arc::new(u32_arr.clone());
        }
    }

    Ok(GfbData {
        header,
        schema: schema_cols,
        dictionary,
        data_count: base.entity_count,
        static_columns: static_columns_data,
        temporal_columns: Vec::new(),
        static_positions,
        temporal_positions: None,
        floats_per_pos: fpp,
        vertex_offsets: None,
        feature_offsets: None,
        ring_offsets: None,
        polygon_offsets: None,
        triangles: None,
        total_vertices: base.entity_count,
        entity_key_name: None,
        entity_id_strings: None,
        prebuilt_entity_ids,
        prebuilt_entity_key: None,
        prebuilt_static,
        is_v2: true, // Legacy flag for FlexStream compat
    })
}




#[cfg(test)]
mod epoch_rows_tests {
    use super::epoch_rows;
    use arrow::array::{Array, StringArray};
    use std::sync::Arc;

    #[test]
    fn slices_multi_epoch_columns_and_passes_single_epoch_through() {
        // Multi-epoch entity key: 3 epochs × 2 entities, epoch-major.
        let multi: Arc<dyn Array> = Arc::new(StringArray::from(vec!["a", "b", "a", "b", "a", "b"]));
        let e1 = epoch_rows(&multi, 1, 2).unwrap();
        assert_eq!(e1.len(), 2);
        let e1 = e1.as_any().downcast_ref::<StringArray>().unwrap();
        assert_eq!((e1.value(0), e1.value(1)), ("a", "b"));
        // Single-epoch column: unchanged regardless of local_epoch.
        let single: Arc<dyn Array> = Arc::new(StringArray::from(vec!["a", "b"]));
        assert_eq!(epoch_rows(&single, 0, 2).unwrap().len(), 2);
    }

    #[test]
    fn epoch_past_the_column_is_an_error_not_epoch_zero() {
        let multi: Arc<dyn Array> = Arc::new(StringArray::from(vec!["a", "b", "a", "b"]));
        assert!(epoch_rows(&multi, 2, 2).is_err());
    }
}
