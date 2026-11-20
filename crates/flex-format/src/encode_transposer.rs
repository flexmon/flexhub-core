//! Shared utility for transposing per-epoch batches into one epoch-major columnar shard.
//! Enables multi-epoch sharding for all *Flex formats.

use anyhow::{Result, bail};
use arrow::array::*;
use arrow::record_batch::RecordBatch;
use std::collections::HashMap;
use std::sync::Arc;
use arrow::datatypes::{DataType, Field};
use bytes::Bytes;

use crate::schema::{FlexSchema, type_string_to_arrow};
use crate::encode::FlexFormat;

/// GFB position column names, as written to SHD3 and looked up by readers.
pub const GFB_LON: &str = "longitude";
pub const GFB_LAT: &str = "latitude";
pub const GFB_ALT: &str = "altitude";

/// Cache for transposer state (e.g. last known positions for GFB).
#[derive(Debug, Default, Clone)]
pub struct TransposerCache {
    /// GFB-specific: entity_key -> (lon, lat, alt)
    pub last_known_positions: HashMap<String, (f32, f32, f32)>,
}

/// Transpose and encode a series of epoch batches into one shard (the default format).
pub fn encode_multi_epoch_shard(
    epoch_batches: &[RecordBatch],
    schema: &FlexSchema,
    cache: &mut TransposerCache,
) -> Result<Bytes> {
    encode_multi_epoch_shard_as(epoch_batches, schema, cache, crate::encode::ShardVersion::default())
}

/// `encode_multi_epoch_shard` in the given shard format.
pub fn encode_multi_epoch_shard_as(
    epoch_batches: &[RecordBatch],
    schema: &FlexSchema,
    cache: &mut TransposerCache,
    version: crate::encode::ShardVersion,
) -> Result<Bytes> {
    let transposed = transpose_batches(epoch_batches, schema, cache)?;
    let epoch_count = epoch_batches.len() as u32;
    let entity_count = (transposed.num_rows() as u32) / epoch_count;
    crate::encode::encode_shard(&transposed, epoch_count, entity_count, version)
}

/// Transpose a series of epoch batches into a single epoch-major RecordBatch.
/// 
/// Epoch-major layout (row `j·N + i`):
///   [E1-T1, E2-T1, ..., EN-T1, E1-T2, E2-T2, ..., EN-T2, ...]
///   where Ei is the i-th entity and Tj is the j-th epoch.
pub fn transpose_batches(
    epoch_batches: &[RecordBatch],
    schema: &FlexSchema,
    cache: &mut TransposerCache,
) -> Result<RecordBatch> {
    let epoch_count = epoch_batches.len();
    if epoch_count == 0 {
        bail!("Transposer: no epoch batches provided");
    }

    // 1. Identify entity key column
    let entity_key_name = schema.entity_key.as_ref().map(|ek| ek.name.as_str())
        .or_else(|| match schema.format {
            FlexFormat::H3f => Some("h3_cell_id"),
            FlexFormat::Dgf => Some("_dg_cell_id"),
            _ => None,
        });

    let entity_key_col = entity_key_name.ok_or_else(|| {
        anyhow::anyhow!("Transposer: format {:?} requires an entity key for multi-epoch transposition", schema.format)
    })?;

    // The entity key may arrive dictionary-encoded (a declared enum32 column is
    // coerced to Dictionary<UInt32, Utf8> before encoding — the type required
    // once a key exceeds 65,535 distinct values). Normalise it to Utf8 so the
    // registry and lookups below read one representation. Data columns are
    // built from the original batches (same rows), so a key that is also a
    // data column — H3F `h3_cell_id` / DGF `_dg_cell_id`, uint64 — keeps its
    // declared type.
    let original = epoch_batches;
    let normalised = utf8_entity_key(epoch_batches, entity_key_col)?;
    let epoch_batches: &[RecordBatch] = &normalised;

    // 2. Build global entity registry (consistent order across all columns)
    let mut entity_order: Vec<String> = Vec::new();
    let mut entity_set: HashMap<String, usize> = HashMap::new();

    for batch in epoch_batches {
        let key_idx = batch.schema().index_of(entity_key_col)
            .map_err(|_| anyhow::anyhow!("entity_key '{}' not found in batch", entity_key_col))?;
        let key_col = batch.column(key_idx);
        if key_col.data_type() != &DataType::Utf8 {
            anyhow::bail!("entity_key '{}' must be StringArray", entity_key_col);
        }
        let key_arr = StringArray::from(key_col.to_data());
            
        for i in 0..key_arr.len() {
            if !key_arr.is_null(i) {
                let key = key_arr.value(i);
                if !entity_set.contains_key(key) {
                    entity_set.insert(key.to_string(), entity_order.len());
                    entity_order.push(key.to_string());
                }
            }
        }
    }

    let entity_count = entity_order.len();
    let total_rows = epoch_count * entity_count;

    let mut fields = Vec::new();
    let mut columns: Vec<Arc<dyn Array>> = Vec::new();

    // 3. Handle GFB structural positions (lon/lat/alt) with carry-over
    if schema.format == FlexFormat::Gfb {
        let geom = schema.geometry.as_ref().ok_or_else(|| anyhow::anyhow!("GFB requires geometry config"))?;

        let mut lons = vec![0.0f32; total_rows];
        let mut lats = vec![0.0f32; total_rows];
        let mut alts = vec![0.0f32; total_rows];
        let mut known = vec![false; total_rows];

        // Observed positions.
        for (e, batch) in epoch_batches.iter().enumerate() {
            if batch.num_rows() == 0 { continue; }
            let key_col = batch.column(batch.schema().index_of(entity_key_col)?);
            let key_arr = StringArray::from(key_col.to_data());
            let lon_arr = as_f32_array(batch, &geom.position_columns.lon)?;
            let lat_arr = as_f32_array(batch, &geom.position_columns.lat)?;
            let alt_arr = if let Some(ref a) = geom.position_columns.alt {
                Some(as_f32_array(batch, a)?)
            } else {
                None
            };

            for row in 0..batch.num_rows() {
                if key_arr.is_null(row) { continue; }
                if let Some(&eidx) = entity_set.get(key_arr.value(row)) {
                    let off = e * entity_count + eidx;
                    lons[off] = lon_arr.value(row);
                    lats[off] = lat_arr.value(row);
                    if let Some(ref a) = alt_arr { alts[off] = a.value(row); }
                    known[off] = true;
                }
            }
        }

        // Carry-over for epochs where an entity reported nothing, so it holds
        // position instead of jumping to (0, 0):
        //   - forward-fill from the entity's previous epoch in this shard, seeded
        //     with its last known position from earlier shards (the cache);
        //   - leading epochs with no earlier position anywhere are back-filled
        //     from the entity's first observed epoch in this shard.
        for (key, &idx) in &entity_set {
            let mut last = cache.last_known_positions.get(key).copied();
            let mut first_known: Option<usize> = None;
            for e in 0..epoch_count {
                let off = e * entity_count + idx;
                if known[off] {
                    last = Some((lons[off], lats[off], alts[off]));
                    first_known.get_or_insert(e);
                } else if let Some((lon, lat, alt)) = last {
                    lons[off] = lon;
                    lats[off] = lat;
                    alts[off] = alt;
                }
            }
            if cache.last_known_positions.get(key).is_none() {
                if let Some(f) = first_known {
                    let src = f * entity_count + idx;
                    let (lon, lat, alt) = (lons[src], lats[src], alts[src]);
                    for e in 0..f {
                        let off = e * entity_count + idx;
                        lons[off] = lon;
                        lats[off] = lat;
                        alts[off] = alt;
                    }
                }
            }
            if let Some(pos) = last {
                cache.last_known_positions.insert(key.clone(), pos);
            }
        }

        // Position columns carry the names every GFB reader looks up:
        // flex-format's own reader (FlexDB) matches `longitude`/`latitude`/
        // `altitude` exactly; WebGPU renderers also accept `_`-prefixed names.
        fields.push(Field::new(GFB_LON, DataType::Float32, false));
        columns.push(Arc::new(Float32Array::from(lons)));
        fields.push(Field::new(GFB_LAT, DataType::Float32, false));
        columns.push(Arc::new(Float32Array::from(lats)));
        if geom.has_altitude {
            fields.push(Field::new(GFB_ALT, DataType::Float32, false));
            columns.push(Arc::new(Float32Array::from(alts)));
        }

        // Entity key: one value per (epoch, entity) in the same epoch-major
        // order as every other column, so readers can resolve each position to
        // its entity (used for picking and FlexDB's entity_key column).
        let mut key_builder = StringBuilder::with_capacity(total_rows, total_rows * 16);
        for _ in 0..epoch_count {
            for key in &entity_order {
                key_builder.append_value(key);
            }
        }
        fields.push(Field::new(entity_key_col, DataType::Utf8, false));
        columns.push(Arc::new(key_builder.finish()));
    }

    // 4. Build data columns (Static + Temporal)
    
    // Static row map: map entity key -> (most recent epoch_idx, row_idx)
    // We walk backwards to find the "latest" static value within this shard
    let mut static_row_map = HashMap::new();
    for (b_idx, batch) in epoch_batches.iter().enumerate().rev() {
        let key_col = batch.column(batch.schema().index_of(entity_key_col)?);
        let key_arr = StringArray::from(key_col.to_data());
        for row in 0..batch.num_rows() {
            static_row_map.entry(key_arr.value(row).to_string()).or_insert((b_idx, row));
        }
    }

    // Temporal lookup map: (epoch_idx, entity_key) -> row_idx
    // Optimized for temporal column build loop
    let mut temporal_lookup: Vec<HashMap<String, usize>> = vec![HashMap::new(); epoch_count];
    for (e, batch) in epoch_batches.iter().enumerate() {
        let key_col = batch.column(batch.schema().index_of(entity_key_col)?);
        let key_arr = StringArray::from(key_col.to_data());
        for row in 0..batch.num_rows() {
            temporal_lookup[e].insert(key_arr.value(row).to_string(), row);
        }
    }

    let all_cols = schema.all_columns();
    let structural = schema.structural_column_names();

    for col in all_cols {
        // Skip structural columns (already handled positions or identity columns added later by encoder)
        if structural.contains(&col.name) { continue; }

        let (field, array) = if !col.temporal {
            // Static column: used row map
            build_transposed_column(
                &col.name,
                &col.col_type,
                total_rows,
                epoch_count,
                 &entity_order,
                original,
                &|_, key| static_row_map.get(key).copied()
            )?
        } else {
            // Temporal column: use temporal lookup
            build_transposed_column(
                &col.name,
                &col.col_type,
                total_rows,
                epoch_count,
                &entity_order,
                original,
                &|e, key| temporal_lookup[e].get(key).map(|&r| (e, r))
            )?
        };

        fields.push(field);
        columns.push(array);
    }

    let out_schema = Arc::new(arrow::datatypes::Schema::new(fields));
    RecordBatch::try_new(out_schema, columns).map_err(Into::into)
}

/// Helper for transposition loop.
fn build_transposed_column(
    col_name: &str,
    col_type: &str,
    total_len: usize,
    epoch_count: usize,
    entity_order: &[String],
    epoch_batches: &[RecordBatch],
    row_map: &dyn Fn(usize, &str) -> Option<(usize, usize)>,
) -> Result<(Field, Arc<dyn Array>)> {
    let dt = type_string_to_arrow(col_type);

    macro_rules! build_num_col {
        ($b_type:ty, $arr_type:ty) => {{
            // Construct concrete typed arrays ONCE per epoch batch
            let typed_arrays: Vec<Option<$arr_type>> = epoch_batches.iter().map(|batch| {
                if let Ok(c_idx) = batch.schema().index_of(col_name) {
                    Some(<$arr_type>::from(batch.column(c_idx).to_data()))
                } else {
                    None
                }
            }).collect();

            let mut builder = <$b_type>::with_capacity(total_len);
            for e in 0..epoch_count {
                for key in entity_order {
                    if let Some((b_idx, row)) = row_map(e, key) {
                        if let Some(a) = &typed_arrays[b_idx] {
                            if a.is_null(row) {
                                builder.append_null();
                            } else {
                                builder.append_value(a.value(row));
                            }
                        } else { builder.append_null(); }
                    } else { builder.append_null(); }
                }
            }
            let finished: Arc<dyn Array> = Arc::new(builder.finish());
            let arr = crate::common::harmonize_array(&finished, &dt)?;
            Ok((Field::new(col_name, dt, true), arr))
        }};
    }

    match dt {
        DataType::Float32 => build_num_col!(Float32Builder, Float32Array),
        DataType::Float64 => build_num_col!(Float64Builder, Float64Array),
        DataType::Int32 => build_num_col!(Int32Builder, Int32Array),
        DataType::Int64 => build_num_col!(Int64Builder, Int64Array),
        DataType::UInt32 => build_num_col!(UInt32Builder, UInt32Array),
        DataType::UInt64 => build_num_col!(UInt64Builder, UInt64Array),
        DataType::UInt16 => build_num_col!(UInt16Builder, UInt16Array),
        DataType::UInt8 => build_num_col!(UInt8Builder, UInt8Array),
        DataType::Int16 => build_num_col!(Int16Builder, Int16Array),
        DataType::Int8 => build_num_col!(Int8Builder, Int8Array),
        DataType::Boolean => build_num_col!(BooleanBuilder, BooleanArray),
        DataType::Timestamp(arrow::datatypes::TimeUnit::Second, _) => build_num_col!(TimestampSecondBuilder, TimestampSecondArray),
        DataType::Timestamp(arrow::datatypes::TimeUnit::Millisecond, _) => build_num_col!(TimestampMillisecondBuilder, TimestampMillisecondArray),
        _ => { // String
            // Pre-process and cast the string arrays per-batch ONCE outside the loop
            let pre_casted: Vec<Option<Arc<dyn Array>>> = epoch_batches.iter().map(|batch| {
                if let Ok(c_idx) = batch.schema().index_of(col_name) {
                    Some(arrow::compute::cast(batch.column(c_idx), &DataType::Utf8).unwrap())
                } else {
                    None
                }
            }).collect();
            
            // Extract typed slice references, safely pinned by the `pre_casted` Arcs
            let typed_arrays: Vec<Option<&StringArray>> = pre_casted.iter().map(|opt| {
                opt.as_ref().map(|col| col.as_any().downcast_ref::<StringArray>().unwrap())
            }).collect();

            let mut builder = StringBuilder::with_capacity(total_len, total_len * 16);
            for e in 0..epoch_count {
                for key in entity_order {
                    if let Some((b_idx, row)) = row_map(e, key) {
                        if let Some(a) = typed_arrays[b_idx] {
                            if a.is_null(row) {
                                builder.append_null();
                            } else {
                                builder.append_value(a.value(row));
                            }
                        } else { builder.append_null(); }
                    } else { builder.append_null(); }
                }
            }
            let finished: Arc<dyn Array> = Arc::new(builder.finish());
            let arr = crate::common::harmonize_array(&finished, &dt)?;
            Ok((Field::new(col_name, dt, true), arr))
        }
    }
}

/// Return the batches with the entity-key column cast to Utf8 (from a
/// dictionary or large-utf8 encoding). Other columns are shared, not copied.
fn utf8_entity_key(batches: &[RecordBatch], key: &str) -> Result<Vec<RecordBatch>> {
    batches.iter().map(|batch| {
        let idx = batch.schema().index_of(key)
            .map_err(|_| anyhow::anyhow!("entity_key '{}' not found in batch", key))?;
        let col = batch.column(idx);
        if col.data_type() == &DataType::Utf8 {
            return Ok(batch.clone());
        }
        let cast = arrow::compute::cast(col, &DataType::Utf8)
            .map_err(|e| anyhow::anyhow!("entity_key '{}' ({:?}) cannot be read as strings: {}", key, col.data_type(), e))?;
        let mut columns = batch.columns().to_vec();
        columns[idx] = cast;
        let mut fields: Vec<Field> = batch.schema().fields().iter().map(|f| f.as_ref().clone()).collect();
        fields[idx] = Field::new(key, DataType::Utf8, fields[idx].is_nullable());
        Ok(RecordBatch::try_new(Arc::new(arrow::datatypes::Schema::new(fields)), columns)?)
    }).collect()
}

fn as_f32_array(batch: &RecordBatch, col_name: &str) -> Result<Arc<Float32Array>> {
    let idx = batch.schema().index_of(col_name)?;
    let col = batch.column(idx);
    if col.data_type() == &DataType::Float32 {
        let f32a = Float32Array::from(col.to_data());
        return Ok(Arc::new(f32a));
    }
    if col.data_type() == &DataType::Float64 {
        let casted = arrow::compute::cast(col, &DataType::Float32)?;
        let f32a = Float32Array::from(casted.to_data());
        return Ok(Arc::new(f32a));
    }
    bail!("GFB geometry column '{}' must be float32 or float64, got {:?}", col_name, col.data_type());
}

/// Add GFB's position columns to a one-epoch batch: `longitude`, `latitude`
/// and, with `has_altitude`, `altitude` — Float32, read from
/// `geom.position_columns` (Float32 or Float64). They carry the names every
/// GFB reader looks up; without them the file has no geometry and readers
/// see every position as (0, 0).
///
/// Rows keep their order and every other column is kept. A null position stays
/// null (its value slot is zeroed). A column already named like a position
/// column is replaced. Multi-epoch shards get their positions from
/// `transpose_batches` instead.
pub fn with_gfb_positions(batch: &RecordBatch, geom: &crate::encode::GeometryConfig) -> Result<RecordBatch> {
    let pc = &geom.position_columns;
    let mut positions: Vec<(&str, Float32Array)> = vec![
        (GFB_LON, position_f32(batch, &pc.lon)?),
        (GFB_LAT, position_f32(batch, &pc.lat)?),
    ];
    if geom.has_altitude {
        let alt = match pc.alt.as_deref() {
            Some(a) => position_f32(batch, a)?,
            // Altitude declared without a source column: ground level, as the
            // multi-epoch path writes.
            None => Float32Array::from(vec![0.0f32; batch.num_rows()]),
        };
        positions.push((GFB_ALT, alt));
    }

    let schema = batch.schema();
    let mut fields: Vec<Field> = schema.fields().iter().map(|f| f.as_ref().clone()).collect();
    let mut columns: Vec<ArrayRef> = batch.columns().to_vec();
    for (name, arr) in positions {
        let field = Field::new(name, DataType::Float32, arr.null_count() > 0);
        let arr: ArrayRef = Arc::new(arr);
        match schema.index_of(name) {
            Ok(i) => { fields[i] = field; columns[i] = arr; }
            Err(_) => { fields.push(field); columns.push(arr); }
        }
    }
    Ok(RecordBatch::try_new(Arc::new(arrow::datatypes::Schema::new(fields)), columns)?)
}

/// A GFB position column as Float32, nulls kept with zeroed value slots (a
/// cast leaves whatever the source buffer held under a null).
fn position_f32(batch: &RecordBatch, col_name: &str) -> Result<Float32Array> {
    if batch.schema().index_of(col_name).is_err() {
        bail!("GFB geometry: position column '{}' not found in batch", col_name);
    }
    let arr = as_f32_array(batch, col_name)?;
    if arr.null_count() == 0 {
        return Ok((*arr).clone());
    }
    let values: Vec<f32> = (0..arr.len()).map(|i| if arr.is_null(i) { 0.0 } else { arr.value(i) }).collect();
    Ok(Float32Array::new(values.into(), arr.nulls().cloned()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::encode::{ColumnTypeSpec, GeometryConfig, PositionColumns};
    use arrow::datatypes::Schema;

    fn spec(name: &str, t: &str) -> ColumnTypeSpec {
        ColumnTypeSpec { name: name.into(), col_type: t.into(), source: None }
    }

    /// GFB schema shaped like a FlexStream geo job: entity key `id`, positions
    /// `lon`/`lat`/`alt` (feet), one static and one temporal data column.
    fn gfb_schema() -> FlexSchema {
        let geom = GeometryConfig {
            geom_type: "point".into(),
            has_altitude: true,
            geom_is_temporal: true,
            position_columns: PositionColumns { lon: "lon".into(), lat: "lat".into(), alt: Some("alt".into()) },
        };
        FlexSchema::from_output_config(
            "gfb",
            &[spec("model", "enum32")],
            &[spec("speed", "float64")],
            Some("id"),
            Some(&geom),
        )
    }

    /// One epoch's rows: (id, lon, lat, alt, model, speed).
    fn epoch(rows: &[(&str, f64, f64, f64, &str, f64)]) -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Utf8, false),
            Field::new("lon", DataType::Float64, false),
            Field::new("lat", DataType::Float64, false),
            Field::new("alt", DataType::Float64, false),
            Field::new("model", DataType::Utf8, false),
            Field::new("speed", DataType::Float64, false),
        ]));
        RecordBatch::try_new(schema, vec![
            Arc::new(StringArray::from(rows.iter().map(|r| r.0).collect::<Vec<_>>())),
            Arc::new(Float64Array::from(rows.iter().map(|r| r.1).collect::<Vec<_>>())),
            Arc::new(Float64Array::from(rows.iter().map(|r| r.2).collect::<Vec<_>>())),
            Arc::new(Float64Array::from(rows.iter().map(|r| r.3).collect::<Vec<_>>())),
            Arc::new(StringArray::from(rows.iter().map(|r| r.4).collect::<Vec<_>>())),
            Arc::new(Float64Array::from(rows.iter().map(|r| r.5).collect::<Vec<_>>())),
        ]).unwrap()
    }

    fn f32_col<'a>(b: &'a RecordBatch, name: &str) -> &'a Float32Array {
        b.column(b.schema().index_of(name).unwrap()).as_any().downcast_ref::<Float32Array>().unwrap()
    }

    fn pos(b: &RecordBatch, entity_count: usize, e: usize, idx: usize) -> (f32, f32, f32) {
        let off = e * entity_count + idx;
        (f32_col(b, GFB_LON).value(off), f32_col(b, GFB_LAT).value(off), f32_col(b, GFB_ALT).value(off))
    }

    #[test]
    fn gfb_layout_names_entity_key_and_row_count() {
        let batches = vec![
            epoch(&[("a", -100.0, 40.0, 10_000.0, "m1", 250.0), ("b", -90.0, 35.0, 12_000.0, "m2", 260.0)]),
            epoch(&[("a", -100.1, 40.1, 10_010.0, "m1", 251.0), ("b", -90.1, 35.1, 12_010.0, "m2", 261.0)]),
        ];
        let mut cache = TransposerCache::default();
        let out = transpose_batches(&batches, &gfb_schema(), &mut cache).unwrap();

        assert_eq!(out.num_rows(), 4, "epochs × entities");
        let names: Vec<_> = out.schema().fields().iter().map(|f| f.name().clone()).collect();
        for n in [GFB_LON, GFB_LAT, GFB_ALT, "id", "model", "speed"] {
            assert!(names.contains(&n.to_string()), "missing column {n}: {names:?}");
        }
        assert!(!names.iter().any(|n| n.starts_with('_')), "no _-prefixed position columns: {names:?}");

        // Entity key repeats in epoch-major order: [a, b, a, b].
        let ids = out.column(out.schema().index_of("id").unwrap()).as_any().downcast_ref::<StringArray>().unwrap();
        assert_eq!((0..4).map(|i| ids.value(i)).collect::<Vec<_>>(), vec!["a", "b", "a", "b"]);
        assert_eq!(pos(&out, 2, 1, 0), (-100.1, 40.1, 10_010.0));
    }

    #[test]
    fn missing_epoch_holds_previous_position() {
        // `a` reports in epochs 0 and 2 but not 1.
        let batches = vec![
            epoch(&[("a", -100.0, 40.0, 10_000.0, "m1", 250.0), ("b", -90.0, 35.0, 12_000.0, "m2", 260.0)]),
            epoch(&[("b", -90.1, 35.1, 12_010.0, "m2", 261.0)]),
            epoch(&[("a", -100.2, 40.2, 10_020.0, "m1", 252.0), ("b", -90.2, 35.2, 12_020.0, "m2", 262.0)]),
        ];
        let mut cache = TransposerCache::default();
        let out = transpose_batches(&batches, &gfb_schema(), &mut cache).unwrap();
        assert_eq!(pos(&out, 2, 1, 0), (-100.0, 40.0, 10_000.0), "epoch 1 holds epoch 0's position");
        // The temporal attribute is null where the entity did not report.
        let speed = out.column(out.schema().index_of("speed").unwrap());
        assert!(speed.is_null(2), "speed for `a` at epoch 1 is null, not carried");
    }

    #[test]
    fn entity_first_seen_mid_shard_is_backfilled_not_zero() {
        // `b` first appears in epoch 1 and has no cached position.
        let batches = vec![
            epoch(&[("a", -100.0, 40.0, 10_000.0, "m1", 250.0)]),
            epoch(&[("a", -100.1, 40.1, 10_010.0, "m1", 251.0), ("b", -90.1, 35.1, 12_010.0, "m2", 261.0)]),
        ];
        let mut cache = TransposerCache::default();
        let out = transpose_batches(&batches, &gfb_schema(), &mut cache).unwrap();
        // Entity order is first-seen: a = 0, b = 1.
        assert_eq!(pos(&out, 2, 0, 1), (-90.1, 35.1, 12_010.0), "epoch 0 back-filled from b's first report");
    }

    #[test]
    fn cache_seeds_leading_gap_and_carries_last_position_forward() {
        let schema = gfb_schema();
        let mut cache = TransposerCache::default();
        // Shard 1: `a` ends at (-100.5, 40.5).
        let s1 = vec![epoch(&[("a", -100.5, 40.5, 10_050.0, "m1", 250.0), ("b", -90.0, 35.0, 12_000.0, "m2", 260.0)])];
        transpose_batches(&s1, &schema, &mut cache).unwrap();
        assert_eq!(cache.last_known_positions.get("a"), Some(&(-100.5, 40.5, 10_050.0)));

        // Shard 2: `a` is missing from epoch 0, reports in epoch 1.
        let s2 = vec![
            epoch(&[("b", -90.1, 35.1, 12_010.0, "m2", 261.0)]),
            epoch(&[("b", -90.2, 35.2, 12_020.0, "m2", 262.0), ("a", -100.7, 40.7, 10_070.0, "m1", 252.0)]),
        ];
        let out = transpose_batches(&s2, &schema, &mut cache).unwrap();
        // Order in shard 2: b = 0, a = 1. Epoch 0 of `a` uses the cached position.
        assert_eq!(pos(&out, 2, 0, 1), (-100.5, 40.5, 10_050.0));
        assert_eq!(cache.last_known_positions.get("a"), Some(&(-100.7, 40.7, 10_070.0)));
    }

    /// A dictionary-encoded entity key (an enum32 column after coercion) is
    /// accepted and written as the same entity order.
    #[test]
    fn dictionary_entity_key_is_accepted() {
        let plain = epoch(&[("a", -100.0, 40.0, 10_000.0, "m1", 250.0), ("b", -90.0, 35.0, 12_000.0, "m2", 260.0)]);
        let key_idx = plain.schema().index_of("id").unwrap();
        let dict = arrow::compute::cast(plain.column(key_idx),
            &DataType::Dictionary(Box::new(DataType::UInt32), Box::new(DataType::Utf8))).unwrap();
        let mut cols = plain.columns().to_vec();
        cols[key_idx] = dict.clone();
        let mut fields: Vec<Field> = plain.schema().fields().iter().map(|f| f.as_ref().clone()).collect();
        fields[key_idx] = Field::new("id", dict.data_type().clone(), false);
        let batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), cols).unwrap();

        let mut cache = TransposerCache::default();
        let out = transpose_batches(&[batch], &gfb_schema(), &mut cache).unwrap();
        let ids = out.column(out.schema().index_of("id").unwrap()).as_any().downcast_ref::<StringArray>().unwrap();
        assert_eq!((ids.value(0), ids.value(1)), ("a", "b"));
        assert_eq!(pos(&out, 2, 0, 1), (-90.0, 35.0, 12_000.0));
    }

    #[test]
    fn multi_epoch_shard_encodes_epoch_and_entity_counts() {
        let batches = vec![
            epoch(&[("a", -100.0, 40.0, 10_000.0, "m1", 250.0), ("b", -90.0, 35.0, 12_000.0, "m2", 260.0)]),
            RecordBatch::new_empty(epoch(&[]).schema()),   // an epoch with no reports
            epoch(&[("a", -100.2, 40.2, 10_020.0, "m1", 252.0)]),
        ];
        let mut cache = TransposerCache::default();
        let bytes = encode_multi_epoch_shard(&batches, &gfb_schema(), &mut cache).unwrap();
        // SHD4: magic "SHD4" | u32 LE header length | JSON header.
        assert_eq!(&bytes[0..4], b"SHD4");
        let len = u32::from_le_bytes(bytes[4..8].try_into().unwrap()) as usize;
        let (header, _) = crate::shard_v4::parse_header(&bytes[8..8 + len]).unwrap();
        assert_eq!(header.epoch_count, 3);
        assert_eq!(header.entity_count, 2);
        let cols: Vec<_> = header.columns.iter().map(|c| c.name.as_str()).collect();
        assert!(cols.contains(&GFB_LON) && cols.contains(&"id"), "columns: {cols:?}");
    }

    /// DGF keys on `_dg_cell_id` (no entity key in the schema needed) and keeps
    /// it UInt64, repeated per epoch, with a null where a cell is silent.
    #[test]
    fn dgf_keeps_cell_id_uint64() {
        let schema = FlexSchema::from_output_config(
            "dgf", &[spec("_dg_cell_id", "uint64")], &[spec("pressure", "float32")], None, None,
        );
        let cells = |ids: &[u64], vals: &[f32]| RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("_dg_cell_id", DataType::UInt64, false),
                Field::new("pressure", DataType::Float32, true),
            ])),
            vec![Arc::new(UInt64Array::from(ids.to_vec())), Arc::new(Float32Array::from(vals.to_vec()))],
        ).unwrap();
        let batches = vec![cells(&[7, 9], &[1.0, 2.0]), cells(&[9], &[3.0])];
        let out = transpose_batches(&batches, &schema, &mut TransposerCache::default()).unwrap();
        let ids = out.column(out.schema().index_of("_dg_cell_id").unwrap());
        assert_eq!(ids.data_type(), &DataType::UInt64);
        let ids = ids.as_any().downcast_ref::<UInt64Array>().unwrap();
        assert_eq!(ids.values().to_vec(), vec![7, 9, 7, 9], "epoch-major, repeated per epoch");
        let p = f32_col(&out, "pressure");
        assert!(p.is_null(2), "cell 7 is silent in epoch 1");
        assert_eq!(p.value(3), 3.0);
    }
}
