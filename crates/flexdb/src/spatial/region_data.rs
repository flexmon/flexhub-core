//! Phase 1 region-boundary storage.
//!
//! Three lookup tables, each landed as an MFB *static snapshot* — a base file
//! and a manifest, no shards. `mfb_provider` supports this shape directly
//! (see the `pruned_shards.is_empty() && base_data.is_none()` guard); it is how
//! PyFlex snapshots are already stored.
//!
//! This module knows nothing about geometry. `region_import` does the polyfill
//! and hands over plain cell lists.

use std::fs::{File, create_dir_all};
use std::io::Write;
use std::path::Path;
use std::sync::Arc;

use anyhow::{Result, bail};
use arrow::array::{
    ArrayRef, FixedSizeListArray, Float64Array, ListArray, StringDictionaryBuilder,
    TimestampSecondArray, UInt8Array, UInt64Array,
};
use arrow::buffer::{OffsetBuffer, ScalarBuffer};
use arrow::datatypes::{DataType, Field, Schema, TimeUnit, UInt16Type};
use arrow::record_batch::RecordBatch;
use flate2::Compression;
use flate2::write::GzEncoder;
use flex_format::shard::{encode_shard, ShardVersion};
use flex_format::geometry::{
    coord_type, multi_polygon_arrow_type, multi_polygon_field, polygon_arrow_type, ring_type,
};
use serde_json::{Value, json};

/// End of the validity window for a set that has not been superseded:
/// 9999-12-31T23:59:59Z, in Unix seconds.
///
/// A sentinel rather than a SQL NULL: `t < valid_to` covers both cases, where a
/// nullable column would need `valid_to IS NULL OR t < valid_to`. It also keeps
/// region data written by older internal builds readable, whose shard format
/// read a null `valid_to` back as 0 (an open-ended set would look like it
/// expired in 1970 — the misattribution `valid_to` exists to prevent).
pub const OPEN_ENDED: i64 = 253_402_300_799;

/// One row of `region_sets`: a named, versioned collection of regions.
#[derive(Debug)]
pub struct RegionSet {
    pub set_id: String,
    pub name: String,
    pub source: String,
    /// H3 resolution the set's cells were generated at. One per set — see
    /// Wrinkle 1 in the spec.
    pub resolution: u8,
    /// Unix seconds. A beam-plan revision is a new set, not a mutation.
    pub valid_from: i64,
    /// `None` means open-ended, and is stored as [`OPEN_ENDED`].
    pub valid_to: Option<i64>,
}

/// One row of `regions`: a named region within a set.
#[derive(Debug)]
pub struct Region {
    pub set_id: String,
    pub region_id: String,
    pub name: String,
}

/// One region's cell coverage. Flattened to one row per cell on write.
#[derive(Debug)]
pub struct RegionCells {
    pub set_id: String,
    pub region_id: String,
    pub cells: Vec<u64>,
}

/// One region's canonical boundary geometry.
///
/// Always a `MultiPolygon`, even for a single-ring region: `region_import`
/// normalises every GeoJSON areal geometry into one, so storing a single type
/// keeps readers from branching.
#[derive(Debug)]
pub struct RegionGeometry {
    pub set_id: String,
    pub region_id: String,
    pub geometry: geo::MultiPolygon<f64>,
}

/// Low-cardinality strings must be dictionary-encoded: `type_string_to_arrow`
/// maps both `"utf8"` and `"dict_string"` to `Dictionary(UInt16, Utf8)`, so a
/// plain `StringArray` would encode as `FlexDataType::Utf8` and disagree with
/// whatever the manifest declares.
fn dict_column(values: impl Iterator<Item = String>, len: usize) -> ArrayRef {
    let mut b = StringDictionaryBuilder::<UInt16Type>::with_capacity(len, len, len * 8);
    for v in values {
        b.append_value(v);
    }
    Arc::new(b.finish())
}

fn dict_field(name: &str) -> Field {
    Field::new(
        name,
        DataType::Dictionary(Box::new(DataType::UInt16), Box::new(DataType::Utf8)),
        false,
    )
}

fn utc_ts() -> DataType {
    DataType::Timestamp(TimeUnit::Second, Some("UTC".into()))
}

pub fn region_sets_batch(sets: &[RegionSet]) -> Result<RecordBatch> {
    let n = sets.len();
    let schema = Arc::new(Schema::new(vec![
        dict_field("set_id"),
        dict_field("name"),
        dict_field("source"),
        Field::new("resolution", DataType::UInt8, false),
        Field::new("valid_from", utc_ts(), false),
        // Not nullable: see OPEN_ENDED.
        Field::new("valid_to", utc_ts(), false),
    ]));

    let valid_from =
        TimestampSecondArray::from(sets.iter().map(|s| s.valid_from).collect::<Vec<_>>())
            .with_timezone("UTC");
    let valid_to = TimestampSecondArray::from(
        sets.iter().map(|s| s.valid_to.unwrap_or(OPEN_ENDED)).collect::<Vec<_>>(),
    )
    .with_timezone("UTC");

    Ok(RecordBatch::try_new(
        schema,
        vec![
            dict_column(sets.iter().map(|s| s.set_id.clone()), n),
            dict_column(sets.iter().map(|s| s.name.clone()), n),
            dict_column(sets.iter().map(|s| s.source.clone()), n),
            Arc::new(UInt8Array::from(
                sets.iter().map(|s| s.resolution).collect::<Vec<_>>(),
            )) as ArrayRef,
            Arc::new(valid_from) as ArrayRef,
            Arc::new(valid_to) as ArrayRef,
        ],
    )?)
}

pub fn regions_batch(regions: &[Region]) -> Result<RecordBatch> {
    let n = regions.len();
    let schema = Arc::new(Schema::new(vec![
        dict_field("set_id"),
        dict_field("region_id"),
        dict_field("name"),
    ]));

    Ok(RecordBatch::try_new(
        schema,
        vec![
            dict_column(regions.iter().map(|r| r.set_id.clone()), n),
            dict_column(regions.iter().map(|r| r.region_id.clone()), n),
            dict_column(regions.iter().map(|r| r.name.clone()), n),
        ],
    )?)
}

pub fn region_cells_batch(entries: &[RegionCells]) -> Result<RecordBatch> {
    let total: usize = entries.iter().map(|e| e.cells.len()).sum();
    if total == 0 {
        bail!("region_cells_batch: no cells — refusing to write an empty region table");
    }

    let mut set_ids = Vec::with_capacity(total);
    let mut region_ids = Vec::with_capacity(total);
    let mut cells = Vec::with_capacity(total);
    for e in entries {
        for &c in &e.cells {
            set_ids.push(e.set_id.clone());
            region_ids.push(e.region_id.clone());
            cells.push(c);
        }
    }

    let schema = Arc::new(Schema::new(vec![
        dict_field("set_id"),
        dict_field("region_id"),
        Field::new("cell", DataType::UInt64, false),
    ]));

    Ok(RecordBatch::try_new(
        schema,
        vec![
            dict_column(set_ids.into_iter(), total),
            dict_column(region_ids.into_iter(), total),
            Arc::new(UInt64Array::from(cells)) as ArrayRef,
        ],
    )?)
}

/// Build the `region_geometry` batch: GeoArrow multipolygons, one row per region.
pub fn region_geometry_batch(entries: &[RegionGeometry]) -> Result<RecordBatch> {
    let n = entries.len();
    if n == 0 {
        bail!("region_geometry_batch: no regions — refusing to write an empty geometry table");
    }

    let mut coords: Vec<f64> = Vec::new();
    let mut ring_offsets: Vec<i32> = vec![0];
    let mut poly_offsets: Vec<i32> = vec![0];
    let mut row_offsets: Vec<i32> = vec![0];

    for e in entries {
        for poly in &e.geometry {
            // Exterior first, then interiors: the GeoArrow ring order.
            for ring in std::iter::once(poly.exterior()).chain(poly.interiors()) {
                for c in ring.coords() {
                    coords.push(c.x);
                    coords.push(c.y);
                }
                ring_offsets.push((coords.len() / 2) as i32);
            }
            poly_offsets.push((ring_offsets.len() - 1) as i32);
        }
        row_offsets.push((poly_offsets.len() - 1) as i32);
    }

    let xy = FixedSizeListArray::new(
        Arc::new(Field::new("xy", DataType::Float64, false)),
        2,
        Arc::new(Float64Array::from(coords)) as ArrayRef,
        None,
    );
    let rings = ListArray::new(
        Arc::new(Field::new("vertices", coord_type(), true)),
        OffsetBuffer::new(ScalarBuffer::from(ring_offsets)),
        Arc::new(xy) as ArrayRef,
        None,
    );
    let polys = ListArray::new(
        Arc::new(Field::new("rings", ring_type(), true)),
        OffsetBuffer::new(ScalarBuffer::from(poly_offsets)),
        Arc::new(rings) as ArrayRef,
        None,
    );
    let geometry = ListArray::new(
        Arc::new(Field::new("polygons", polygon_arrow_type(), true)),
        OffsetBuffer::new(ScalarBuffer::from(row_offsets)),
        Arc::new(polys) as ArrayRef,
        None,
    );

    let schema = Arc::new(Schema::new(vec![
        dict_field("set_id"),
        dict_field("region_id"),
        multi_polygon_field("geometry"),
    ]));

    Ok(RecordBatch::try_new(
        schema,
        vec![
            dict_column(entries.iter().map(|e| e.set_id.clone()), n),
            dict_column(entries.iter().map(|e| e.region_id.clone()), n),
            Arc::new(geometry) as ArrayRef,
        ],
    )?)
}

/// The manifest type string for an Arrow type, per `type_string_to_arrow`.
/// Deliberately tiny — only the types these four tables use.
fn manifest_type(dt: &DataType) -> Result<&'static str> {
    Ok(match dt {
        DataType::UInt8 => "uint8",
        DataType::UInt64 => "uint64",
        DataType::Timestamp(TimeUnit::Second, _) => "timestamp_s",
        DataType::Dictionary(k, v) if **k == DataType::UInt16 && **v == DataType::Utf8 => {
            "dict_string"
        }
        // A guard arm, not a pattern: the type is built by a function call.
        other if *other == multi_polygon_arrow_type() => "multi_polygon",
        other => bail!("region tables have no manifest type string for {other:?}"),
    })
}

/// Write `batch` as an MFB static snapshot: `<name>_base.mfb.gz` plus
/// `<name>.manifest.json`, no shards.
///
/// `entity_count` is the row count. The SHD3 header's `epoch_count` is **1**,
/// not 0, even though the manifest declares no epochs: with no shards the
/// provider serves the table from base data alone and asks for epoch 0
/// (`mfb_provider.rs:472`), and `mfb_to_record_batch` bounds-checks that
/// against the *header* — a header saying 0 epochs rejects epoch 0 and the
/// table reads as an error rather than as rows. Multi-file PyFlex snapshots
/// never hit this because `discover_static_shards` synthesises shard entries
/// with `epoch_count: 1`; a single-file snapshot has to say so itself.
pub fn write_static_mfb(dir: &Path, name: &str, batch: &RecordBatch) -> Result<()> {
    create_dir_all(dir)?;
    let rows = batch.num_rows() as u32;

    let encoded = encode_shard(batch, 1, rows, ShardVersion::default())?;
    let base_name = format!("{name}_base.mfb.gz");
    let mut enc = GzEncoder::new(File::create(dir.join(&base_name))?, Compression::default());
    enc.write_all(&encoded)?;
    enc.finish()?;

    let mut columns: Vec<Value> = Vec::with_capacity(batch.num_columns());
    for f in batch.schema().fields() {
        columns.push(json!({
            "name": f.name(),
            "type": manifest_type(f.data_type())?,
            "temporal": false,
        }));
    }

    let manifest = json!({
        "format": "mfb-v2-sharded",
        "version": 2,
        "base": base_name,
        "entityCount": rows,
        "epochCount": 0,
        "epochInterval": 0,
        "columns": columns,
    });

    File::create(dir.join(format!("{name}.manifest.json")))?
        .write_all(manifest.to_string().as_bytes())?;

    tracing::info!("wrote region table '{name}': {rows} rows -> {}", dir.display());
    Ok(())
}
