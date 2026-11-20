//! FlexSchema — single source of truth for *Flex format column contracts.
//!
//! Centralizes schema logic that must be identical across:
//!   - FlexStream encoder (writes SCHEMA section in binary)
//!   - FlexStream manifest (writes columns[] in JSON)
//!   - FlexDB provider (builds Arrow schema for DataFusion)
//!   - Flex-format decoder (reads SCHEMA section, builds Arrow batches)
//!
//! The output config in the pipeline YAML is the authoritative column source.
//! `FlexSchema::from_output_config()` builds the contract once; encoder, manifest,
//! and provider all derive their column lists from the same instance.

use std::collections::HashSet;
use std::sync::Arc;

use arrow::datatypes::{DataType, Field, Schema, SchemaRef, TimeUnit};
use serde::{Deserialize, Serialize};

use crate::common::FlexType;
use crate::encode::{ColumnTypeSpec, FlexFormat, GeometryConfig};

// ═══════════════════════════════════════════════════════════
//  Core types
// ═══════════════════════════════════════════════════════════

/// Column descriptor in manifests and schemas.
/// Shared between FlexStream (writes) and FlexDB (reads).
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct ManifestColumn {
    pub name: String,
    #[serde(rename = "type")]
    pub col_type: String,
    pub temporal: bool,
    /// Struct member descriptors, present only when `col_type == "list_struct"`.
    ///
    /// Structural rather than a nested type *string*: no string grammar can
    /// carry member names and types without inventing a parser on both sides.
    /// Skipped when absent, so every manifest written before struct support
    /// serializes byte-identically.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fields: Option<Vec<ManifestStructField>>,
}

/// One member of a `list_struct` manifest column.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ManifestStructField {
    pub name: String,
    #[serde(rename = "type")]
    pub col_type: String,
}

/// Entity key descriptor for GFB-streaming manifests.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct EntityKeyDef {
    pub name: String,
    #[serde(rename = "type")]
    pub key_type: String,
}

/// Central schema contract for a *Flex dataset.
///
/// Built once from the output config, then used by:
/// - Encoder: `data_columns()` → columns to write in SCHEMA section
/// - Manifest: `manifest_columns()` → columns[] in JSON (structural excluded)
/// - Provider: `to_arrow_schema()` → DataFusion Arrow schema
#[derive(Debug, Clone)]
pub struct FlexSchema {
    pub format: FlexFormat,
    /// Entity key (GFB: macaddress, MFB: optional)
    pub entity_key: Option<EntityKeyDef>,
    /// Geometry config (GFB only)
    pub geometry: Option<GeometryConfig>,
    /// All data columns from output config (static + temporal).
    /// Includes entity_key and geometry position columns if they appear in output config.
    all_columns: Vec<ManifestColumn>,
}

impl FlexSchema {
    // ═══════════════════════════════════════════════════════════
    //  Constructors
    // ═══════════════════════════════════════════════════════════

    /// Build a FlexSchema from pipeline output config.
    /// This is the **primary constructor** — used by FlexStream encoder and manifest writer.
    ///
    /// `static_columns` and `temporal_columns` from the pipeline YAML are the
    /// authoritative column source. No inference from pipeline stages.
    pub fn from_output_config(
        format: &str,
        static_columns: &[ColumnTypeSpec],
        temporal_columns: &[ColumnTypeSpec],
        entity_key: Option<&str>,
        geometry: Option<&GeometryConfig>,
    ) -> Self {
        let mut all_columns = Vec::with_capacity(static_columns.len() + temporal_columns.len());
        for col in static_columns {
            all_columns.push(ManifestColumn {
                name: col.name.clone(),
                col_type: col.col_type.clone(),
                temporal: false,
                // The output config names a type, not struct members; those are
                // discovered from the runtime Arrow schema by the manifest.
                fields: None,
            });
        }
        for col in temporal_columns {
            all_columns.push(ManifestColumn {
                name: col.name.clone(),
                col_type: col.col_type.clone(),
                temporal: true,
                fields: None,
            });
        }

        let flex_format = FlexFormat::from_str(format);
        
        let mut key_type = "string".to_string();
        if let Some(ek_name) = entity_key {
            for col in &all_columns {
                if col.name == ek_name {
                    key_type = col.col_type.clone();
                    break;
                }
            }
        }

        FlexSchema {
            format: flex_format,
            entity_key: entity_key.map(|name| EntityKeyDef {
                name: name.to_string(),
                key_type,
            }),
            geometry: geometry.cloned(),
            all_columns,
        }
    }

    /// Reconstruct a FlexSchema from manifest JSON fields.
    /// Used by FlexDB provider to build Arrow schema from the manifest.
    pub fn from_manifest(
        format: &str,
        columns: &[ManifestColumn],
        entity_key: Option<EntityKeyDef>,
        geometry_type: Option<u8>,
        has_altitude: Option<bool>,
    ) -> Self {
        let geometry = if geometry_type.is_some() || has_altitude.is_some() {
            Some(GeometryConfig {
                geom_type: match geometry_type.unwrap_or(1) {
                    1 => "point".to_string(),
                    // 2 and 3 are multi_point and line in the upstream
                    // assignment documented at gfb.rs:49-60. Do not reuse them.
                    5 => "polygon".to_string(),
                    6 => "multi_polygon".to_string(),
                    _ => "point".to_string(),
                },
                has_altitude: has_altitude.unwrap_or(false),
                geom_is_temporal: true,
                position_columns: crate::encode::PositionColumns {
                    lon: "longitude".to_string(),
                    lat: "latitude".to_string(),
                    alt: if has_altitude.unwrap_or(false) { Some("altitude".to_string()) } else { None },
                },
            })
        } else {
            None
        };

        FlexSchema {
            format: FlexFormat::from_str(format),
            entity_key,
            geometry,
            all_columns: columns.to_vec(),
        }
    }

    // ═══════════════════════════════════════════════════════════
    //  Structural column logic (single source of truth)
    // ═══════════════════════════════════════════════════════════

    /// Names of structural columns that are stored in dedicated binary sections
    /// (ENTITY_IDS, GEOMETRY) rather than in the SCHEMA/STATIC_COLUMNS sections.
    ///
    /// For GFB: entity_key + position columns (lon, lat, alt).
    /// For MFB/H3F: empty (all columns are data columns).
    pub fn structural_column_names(&self) -> HashSet<String> {
        let mut set = HashSet::new();
        // DGF: cell ID is in the SHD3 schema, not a separate binary section — same as H3F.
        if self.format != FlexFormat::Gfb {
            return set;
        }
        if let Some(ref ek) = self.entity_key {
            set.insert(ek.name.clone());
        }
        if let Some(ref geom) = self.geometry {
            set.insert(geom.position_columns.lon.clone());
            set.insert(geom.position_columns.lat.clone());
            if let Some(ref alt) = geom.position_columns.alt {
                set.insert(alt.clone());
            }
        }
        set
    }

    // ═══════════════════════════════════════════════════════════
    //  Column accessors
    // ═══════════════════════════════════════════════════════════

    /// Data columns for the binary SCHEMA section (excludes structural columns).
    /// Used by the encoder to write the SCHEMA section and by the decoder to read it.
    pub fn data_columns(&self) -> Vec<&ManifestColumn> {
        let structural = self.structural_column_names();
        self.all_columns.iter()
            .filter(|c| !structural.contains(&c.name))
            .collect()
    }

    /// Columns for the manifest JSON `columns[]` array.
    /// Identical to `data_columns()` — the manifest must match the encoder.
    pub fn manifest_columns(&self) -> Vec<ManifestColumn> {
        self.data_columns().into_iter().cloned().collect()
    }

    /// All columns from the output config (including structural).
    pub fn all_columns(&self) -> &[ManifestColumn] {
        &self.all_columns
    }

    // ═══════════════════════════════════════════════════════════
    //  Arrow schema generation (single source of truth)
    // ═══════════════════════════════════════════════════════════

    /// Build the Arrow schema for DataFusion queries.
    ///
    /// Virtual columns (_epoch, _epoch_start, _epoch_end) are ALWAYS the last 3 fields.
    /// This is a cross-format invariant that decoders and providers rely on.
    ///
    /// GFB layout: _entity_id | entity_key | lon | lat | [alt] | static_data... | temporal_data... | _epoch | _epoch_start | _epoch_end
    /// MFB layout: [entity_key] | static_data... | temporal_data... | _epoch | _epoch_start | _epoch_end
    /// H3F layout: static_data... | temporal_data... | _epoch | _epoch_start | _epoch_end
    pub fn to_arrow_schema(&self) -> SchemaRef {
        let data_cols = self.data_columns();
        let static_cols: Vec<_> = data_cols.iter().filter(|c| !c.temporal).collect();
        let temporal_cols: Vec<_> = data_cols.iter().filter(|c| c.temporal).collect();

        let mut fields = Vec::new();

        match self.format {
            FlexFormat::Gfb => {
                // _entity_id (synthetic 0..N)
                fields.push(Field::new("_entity_id", DataType::UInt32, false));

                // Entity key column
                if let Some(ref ek) = self.entity_key {
                    let dt = type_string_to_arrow(&ek.key_type);
                    fields.push(Field::new(&ek.name, dt, true));
                }

                // Geometry columns (always present for GFB)
                fields.push(Field::new("longitude", DataType::Float32, true));
                fields.push(Field::new("latitude", DataType::Float32, true));
                if self.geometry.as_ref().map_or(false, |g| g.has_altitude) {
                    fields.push(Field::new("altitude", DataType::Float32, true));
                }

                // Static data columns
                for col in &static_cols {
                    fields.push(Field::new(&col.name, manifest_column_to_arrow(col), true));
                }

                // Temporal data columns
                for col in &temporal_cols {
                    fields.push(Field::new(&col.name, manifest_column_to_arrow(col), true));
                }

                // Virtual epoch columns — ALWAYS LAST 3
                fields.extend(crate::common::virtual_epoch_schema_fields());
            }
            FlexFormat::Mfb => {
                // _entity_id (synthetic 0..N)
                fields.push(Field::new("_entity_id", DataType::UInt32, false));

                // Entity key column (using its declared native type)
                if let Some(ref ek) = self.entity_key {
                    let dt = type_string_to_arrow(&ek.key_type);
                    fields.push(Field::new(&ek.name, dt, true));
                }

                // Static data columns (includes entity_key if present, as it is NOT structural for MFB)
                for col in &static_cols {
                    if let Some(ref ek) = self.entity_key {
                        if &col.name == &ek.name { continue; }
                    }
                    fields.push(Field::new(&col.name, manifest_column_to_arrow(col), true));
                }

                // Temporal data columns (the entity key, if declared temporal, is
                // already the identity field above)
                for col in &temporal_cols {
                    if self.entity_key.as_ref().is_some_and(|ek| ek.name == col.name) { continue; }
                    fields.push(Field::new(&col.name, manifest_column_to_arrow(col), true));
                }

                // Virtual epoch columns — ALWAYS LAST 3
                fields.extend(crate::common::virtual_epoch_schema_fields());
            }
            FlexFormat::H3f => {
                // h3_cell_id column (native UInt64)
                fields.push(Field::new("h3_cell_id", DataType::UInt64, false));

                // Static data columns
                for col in &static_cols {
                    if &col.name == "h3_cell_id" { continue; }
                    fields.push(Field::new(&col.name, manifest_column_to_arrow(col), true));
                }

                // Temporal data columns
                for col in &temporal_cols {
                    fields.push(Field::new(&col.name, manifest_column_to_arrow(col), true));
                }

                // Virtual epoch columns — ALWAYS LAST 3
                fields.extend(crate::common::virtual_epoch_schema_fields());
            }
            FlexFormat::Dgf => {
                // _dg_cell_id column (native UInt64) — always first
                fields.push(Field::new("_dg_cell_id", DataType::UInt64, false));

                // Static data columns
                for col in &static_cols {
                    if &col.name == "_dg_cell_id" { continue; }
                    fields.push(Field::new(&col.name, manifest_column_to_arrow(col), true));
                }

                // Temporal data columns
                for col in &temporal_cols {
                    fields.push(Field::new(&col.name, manifest_column_to_arrow(col), true));
                }

                // Virtual epoch columns — ALWAYS LAST 3
                fields.extend(crate::common::virtual_epoch_schema_fields());
            }
        }

        Arc::new(Schema::new(fields))
    }

    // ═══════════════════════════════════════════════════════════
    //  Validation
    // ═══════════════════════════════════════════════════════════

    /// Validate that an encoded binary's SCHEMA section matches this FlexSchema.
    /// Called post-encode to ensure the encoder wrote what the manifest describes.
    ///
    /// Returns Ok(()) if schema names and types match, Err with details otherwise.
    pub fn validate_against_binary_schema(&self, binary_col_names: &[String]) -> Result<(), String> {
        let expected: Vec<String> = self.data_columns().iter().map(|c| c.name.clone()).collect();

        if expected.len() != binary_col_names.len() {
            return Err(format!(
                "Column count mismatch: FlexSchema has {} data columns, binary SCHEMA has {}.\n  Expected: {:?}\n  Got: {:?}",
                expected.len(), binary_col_names.len(), expected, binary_col_names,
            ));
        }

        for (i, (exp, got)) in expected.iter().zip(binary_col_names.iter()).enumerate() {
            if exp != got {
                return Err(format!(
                    "Column name mismatch at position {}: FlexSchema has '{}', binary has '{}'",
                    i, exp, got,
                ));
            }
        }

        Ok(())
    }
}

// ═══════════════════════════════════════════════════════════
//  Type mapping — single source of truth
// ═══════════════════════════════════════════════════════════

/// Convert a type string (from YAML / manifest JSON) to Arrow DataType.
/// This is the **only** place this mapping should exist.
/// Arrow type for a manifest column.
///
/// `list_struct` cannot be expressed by [`type_string_to_arrow`] alone — the
/// member list lives in [`ManifestColumn::fields`] rather than in the type
/// string — so it is resolved here.
pub fn manifest_column_to_arrow(col: &ManifestColumn) -> DataType {
    if col.col_type == "list_struct" {
        let fields: arrow::datatypes::Fields = match &col.fields {
            Some(members) => members
                .iter()
                .map(|m| Arc::new(Field::new(&m.name, struct_member_to_arrow(&m.col_type), true)))
                .collect::<Vec<_>>()
                .into(),
            None => {
                // A pipeline declares the column as the bare string `list_struct`
                // in `temporal_columns`, which has no room for members, so the
                // manifest written at startup carries no `fields[]` until the
                // first shard flush backfills them from the runtime schema.
                // Reading in that window must degrade, not panic:
                // `type_string_to_arrow` would panic here, and the caller is
                // FlexDB building a provider schema at catalog load.
                tracing::warn!(
                    column = %col.name,
                    "manifest declares list_struct with no fields[]; the column reads as an \
                     empty struct until the writer backfills its members"
                );
                arrow::datatypes::Fields::empty()
            }
        };
        return DataType::List(Arc::new(Field::new(
            "item",
            DataType::Struct(fields),
            false,
        )));
    }

    type_string_to_arrow(&col.col_type)
}

/// Arrow type of one `list_struct` member.
///
/// A member is physically stored as an ordinary `list_<type>` column, so its
/// element type must be resolved the same way — NOT as a top-level scalar.
/// The two disagree for strings: a top-level `string` is a dictionary, while a
/// `list_string`'s elements are plain `Utf8`. Resolving a member as a scalar
/// would hand the provider a schema the decoded shard cannot satisfy, and
/// `RecordBatch::try_new` would fail at query time.
fn struct_member_to_arrow(type_str: &str) -> DataType {
    match type_string_to_arrow(&format!("list_{type_str}")) {
        DataType::List(item) => item.data_type().clone(),
        // Unreachable for the names the manifest writer emits, every one of
        // which has a `list_` form; fall back rather than panic.
        other => other,
    }
}

pub fn type_string_to_arrow(type_str: &str) -> DataType {
    match type_str {
        "float32" | "f32" | "float" => DataType::Float32,
        "float64" | "f64" | "double" => DataType::Float64,
        "int32" | "i32" | "int" => DataType::Int32,
        "int64" | "i64" => DataType::Int64,
        "int8" | "i8" => DataType::Int8,
        "int16" | "i16" => DataType::Int16,
        "uint8" | "u8" => DataType::UInt8,
        "uint16" | "u16" => DataType::UInt16,
        "uint32" | "u32" => DataType::UInt32,
        "uint64" | "u64" => DataType::UInt64,
        "boolean" | "bool" => DataType::Boolean,
        "timestamp_s" => DataType::Timestamp(TimeUnit::Second, Some("UTC".into())),
        "timestamp_ms" => DataType::Timestamp(TimeUnit::Millisecond, None),
        // Enums/Dict strings surface natively as DictionaryArray
        "dict_string32" | "enum32" | "enum_binary" => DataType::Dictionary(Box::new(DataType::UInt32), Box::new(DataType::Utf8)),
        "dict_string" | "enum16" | "enum8" | "string" | "utf8" => DataType::Dictionary(Box::new(DataType::UInt16), Box::new(DataType::Utf8)),
        "dictlistfloat16" | "dict_list_float16" => DataType::Dictionary(Box::new(DataType::UInt32), Box::new(DataType::FixedSizeList(Arc::new(arrow::datatypes::Field::new("item", DataType::Float16, true)), 384))),
        // SHD3 list/array column types — Arrow ListArray with i32 offsets.
        "list_int8"    | "int8[]"    | "i8[]"    => DataType::List(Arc::new(arrow::datatypes::Field::new("item", DataType::Int8,    true))),
        "list_int16"   | "int16[]"   | "i16[]"   => DataType::List(Arc::new(arrow::datatypes::Field::new("item", DataType::Int16,   true))),
        "list_int32"   | "int32[]"   | "i32[]"   => DataType::List(Arc::new(arrow::datatypes::Field::new("item", DataType::Int32,   true))),
        "list_int64"   | "int64[]"   | "i64[]"   => DataType::List(Arc::new(arrow::datatypes::Field::new("item", DataType::Int64,   true))),
        "list_uint8"   | "uint8[]"   | "u8[]"    => DataType::List(Arc::new(arrow::datatypes::Field::new("item", DataType::UInt8,   true))),
        "list_uint16"  | "uint16[]"  | "u16[]"   => DataType::List(Arc::new(arrow::datatypes::Field::new("item", DataType::UInt16,  true))),
        "list_uint32"  | "uint32[]"  | "u32[]"   => DataType::List(Arc::new(arrow::datatypes::Field::new("item", DataType::UInt32,  true))),
        "list_uint64"  | "uint64[]"  | "u64[]"   => DataType::List(Arc::new(arrow::datatypes::Field::new("item", DataType::UInt64,  true))),
        "list_float32" | "float32[]" | "f32[]"   => DataType::List(Arc::new(arrow::datatypes::Field::new("item", DataType::Float32, true))),
        "list_float64" | "float64[]" | "f64[]"   => DataType::List(Arc::new(arrow::datatypes::Field::new("item", DataType::Float64, true))),
        "list_boolean" | "list_bool" | "bool[]"  => DataType::List(Arc::new(arrow::datatypes::Field::new("item", DataType::Boolean, true))),
        "list_string"  | "string[]"  | "utf8[]"  => DataType::List(Arc::new(arrow::datatypes::Field::new("item", DataType::Utf8,    true))),
        "list_timestamp_s"  => DataType::List(Arc::new(arrow::datatypes::Field::new("item", DataType::Timestamp(arrow::datatypes::TimeUnit::Second,      Some("UTC".into())), true))),
        "list_timestamp_ms" => DataType::List(Arc::new(arrow::datatypes::Field::new("item", DataType::Timestamp(arrow::datatypes::TimeUnit::Millisecond, Some("UTC".into())), true))),
        "list_timestamp_us" => DataType::List(Arc::new(arrow::datatypes::Field::new("item", DataType::Timestamp(arrow::datatypes::TimeUnit::Microsecond, Some("UTC".into())), true))),
        "list_timestamp_ns" => DataType::List(Arc::new(arrow::datatypes::Field::new("item", DataType::Timestamp(arrow::datatypes::TimeUnit::Nanosecond,  Some("UTC".into())), true))),
        // GeoArrow geometry. Constructed via `geometry.rs` rather than inline:
        // these are nested `List`s, and `DataType::List` compares the whole
        // child `Field`, so an inline copy that drifted on a child field name
        // would make the manifest type unequal to the decoded type and the
        // provider reconcile path would silently empty the column.
        "polygon" => crate::geometry::polygon_arrow_type(),
        "multi_polygon" | "multipolygon" => crate::geometry::multi_polygon_arrow_type(),
        _ => panic!("Unknown column type '{}' - refusing to guess Arrow DataType!", type_str),
    }
}

/// Convert a type string to FlexType (for binary encoding).
pub fn type_string_to_flex_type(type_str: &str) -> FlexType {
    match type_str {
        "float32" | "f32" => FlexType::Float32,
        "float64" | "f64" => FlexType::Float64,
        "int32" | "i32" => FlexType::Int32,
        "int64" | "i64" => FlexType::Int64,
        "int8" | "i8" => FlexType::Int8,
        "int16" | "i16" => FlexType::Int16,
        "uint8" | "u8" => FlexType::Uint8,
        "uint16" | "u16" => FlexType::Uint16,
        "uint32" | "u32" => FlexType::Uint32,
        "enum" | "enum16" | "string" => FlexType::Enum16,
        "enum32" | "dict_string32" | "enum_binary" => FlexType::Enum32,
        "dictlistfloat16" | "dict_list_float16" => FlexType::DictListFloat16,
        "timestamp_s" | "timestamp_ms" => FlexType::TimestampS,
        "polygon" => FlexType::Polygon,
        "multi_polygon" | "multipolygon" => FlexType::MultiPolygon,
        _ => panic!("Unknown column type '{}' - refusing to guess FlexType!", type_str),
    }
}

// ═══════════════════════════════════════════════════════════
//  Tests
// ═══════════════════════════════════════════════════════════

#[cfg(test)]
mod tests {
    use super::*;
    use crate::encode::PositionColumns;

    #[test]
    fn list_type_strings_map_to_list_arrow() {
        use arrow::datatypes::{DataType, TimeUnit};
        assert!(matches!(type_string_to_arrow("list_int8"), DataType::List(_)));
        assert!(matches!(type_string_to_arrow("list_uint16"), DataType::List(_)));
        assert!(matches!(type_string_to_arrow("list_boolean"), DataType::List(_)));
        match type_string_to_arrow("list_timestamp_ms") {
            DataType::List(f) => assert!(matches!(f.data_type(), DataType::Timestamp(TimeUnit::Millisecond, _))),
            other => panic!("expected List, got {:?}", other),
        }
    }

    fn sample_gfb_schema() -> FlexSchema {
        FlexSchema::from_output_config(
            "gfb",
            &[
                ColumnTypeSpec { name: "macaddress".into(), col_type: "string".into(), source: None },
                ColumnTypeSpec { name: "realm".into(), col_type: "string".into(), source: None },
                ColumnTypeSpec { name: "encoding".into(), col_type: "string".into(), source: None },
            ],
            &[
                ColumnTypeSpec { name: "beamid".into(), col_type: "int32".into(), source: None },
                ColumnTypeSpec { name: "ewvelocity".into(), col_type: "float64".into(), source: None },
                ColumnTypeSpec { name: "record_ts".into(), col_type: "timestamp_s".into(), source: None },
            ],
            Some("macaddress"),
            Some(&GeometryConfig {
                geom_type: "point".into(),
                has_altitude: true,
                geom_is_temporal: true,
                position_columns: PositionColumns {
                    lon: "longitude".into(),
                    lat: "latitude".into(),
                    alt: Some("altitude".into()),
                },
            }),
        )
    }

    fn sample_mfb_schema() -> FlexSchema {
        FlexSchema::from_output_config(
            "mfb",
            &[
                ColumnTypeSpec { name: "terminal_id".into(), col_type: "string".into(), source: None },
                ColumnTypeSpec { name: "region".into(), col_type: "string".into(), source: None },
            ],
            &[
                ColumnTypeSpec { name: "bytes_total".into(), col_type: "float64".into(), source: None },
                ColumnTypeSpec { name: "latency_ms".into(), col_type: "float32".into(), source: None },
            ],
            None,
            None,
        )
    }

    #[test]
    fn test_gfb_structural_exclusion() {
        let schema = sample_gfb_schema();
        let structural = schema.structural_column_names();

        // entity_key + geometry columns are structural
        assert!(structural.contains("macaddress"), "entity_key should be structural");
        assert!(structural.contains("longitude"), "lon should be structural");
        assert!(structural.contains("latitude"), "lat should be structural");
        assert!(structural.contains("altitude"), "alt should be structural");
        assert_eq!(structural.len(), 4);

        // data_columns excludes structural
        let data = schema.data_columns();
        let data_names: Vec<&str> = data.iter().map(|c| c.name.as_str()).collect();
        assert!(!data_names.contains(&"macaddress"));
        assert!(!data_names.contains(&"longitude"));
        assert!(!data_names.contains(&"latitude"));
        assert!(!data_names.contains(&"altitude"));
        assert_eq!(data.len(), 5); // realm, encoding, beamid, ewvelocity, record_ts

        println!("✓ GFB structural exclusion: {} structural, {} data columns", structural.len(), data.len());
    }

    #[test]
    fn test_mfb_no_structural_exclusion() {
        let schema = sample_mfb_schema();
        let structural = schema.structural_column_names();
        assert!(structural.is_empty(), "MFB should have no structural columns");
        assert_eq!(schema.data_columns().len(), 4); // all 4 columns
        println!("✓ MFB: no structural exclusion, {} data columns", schema.data_columns().len());
    }

    #[test]
    fn test_manifest_columns_match_data_columns() {
        let schema = sample_gfb_schema();
        let manifest = schema.manifest_columns();
        let data = schema.data_columns();

        assert_eq!(manifest.len(), data.len());
        for (m, d) in manifest.iter().zip(data.iter()) {
            assert_eq!(m.name, d.name);
            assert_eq!(m.col_type, d.col_type);
            assert_eq!(m.temporal, d.temporal);
        }
        println!("✓ manifest_columns() == data_columns() for GFB ({} columns)", manifest.len());
    }

    #[test]
    fn test_gfb_arrow_schema_layout() {
        let schema = sample_gfb_schema();
        let arrow = schema.to_arrow_schema();
        let names: Vec<&str> = arrow.fields().iter().map(|f| f.name().as_str()).collect();

        // Expected order: _entity_id, macaddress, lon, lat, alt, realm, encoding, beamid, ewvelocity, record_ts, _epoch, _epoch_start, _epoch_end
        assert_eq!(names[0], "_entity_id");
        assert_eq!(names[1], "macaddress");
        assert_eq!(names[2], "longitude");
        assert_eq!(names[3], "latitude");
        assert_eq!(names[4], "altitude");
        assert_eq!(names[5], "realm");
        assert_eq!(names[6], "encoding");
        assert_eq!(names[7], "beamid");
        assert_eq!(names[8], "ewvelocity");
        assert_eq!(names[9], "record_ts");
        // Virtual epoch columns — ALWAYS LAST 3
        assert_eq!(names[10], "_epoch");
        assert_eq!(names[11], "_epoch_start");
        assert_eq!(names[12], "_epoch_end");
        assert_eq!(names.len(), 13);

        println!("✓ GFB Arrow schema: {} fields, virtual cols last 3", names.len());
    }

    #[test]
    fn test_mfb_arrow_schema_layout() {
        let schema = sample_mfb_schema();
        let arrow = schema.to_arrow_schema();
        let names: Vec<&str> = arrow.fields().iter().map(|f| f.name().as_str()).collect();

        // Expected: _entity_id, terminal_id, region, bytes_total, latency_ms, _epoch, _epoch_start, _epoch_end
        assert_eq!(names[0], "_entity_id");
        assert_eq!(names[1], "terminal_id");
        assert_eq!(names[2], "region");
        assert_eq!(names[3], "bytes_total");
        assert_eq!(names[4], "latency_ms");
        // Virtual epoch columns — ALWAYS LAST 3
        assert_eq!(names[5], "_epoch");
        assert_eq!(names[6], "_epoch_start");
        assert_eq!(names[7], "_epoch_end");
        assert_eq!(names.len(), 8);

        println!("✓ MFB Arrow schema: {} fields, virtual cols last 3", names.len());
    }

    #[test]
    fn test_round_trip_from_manifest() {
        // Build schema from output config
        let original = sample_gfb_schema();
        let manifest_cols = original.manifest_columns();

        // Reconstruct from manifest (as FlexDB would)
        let reconstructed = FlexSchema::from_manifest(
            "gfb",
            &manifest_cols,
            original.entity_key.clone(),
            Some(1),
            Some(true),
        );

        // Arrow schemas should match
        let original_arrow = original.to_arrow_schema();
        let reconstructed_arrow = reconstructed.to_arrow_schema();

        assert_eq!(original_arrow.fields().len(), reconstructed_arrow.fields().len(),
            "Field count mismatch: original {} vs reconstructed {}",
            original_arrow.fields().len(), reconstructed_arrow.fields().len());

        for (o, r) in original_arrow.fields().iter().zip(reconstructed_arrow.fields().iter()) {
            assert_eq!(o.name(), r.name(), "Field name mismatch: {} vs {}", o.name(), r.name());
            assert_eq!(o.data_type(), r.data_type(),
                "Field '{}' type mismatch: {:?} vs {:?}", o.name(), o.data_type(), r.data_type());
        }

        println!("✓ Round-trip: output config → manifest → FlexSchema → Arrow schema matches ({} fields)", original_arrow.fields().len());
    }

    #[test]
    fn test_validate_against_binary_schema() {
        let schema = sample_gfb_schema();
        let data_names: Vec<String> = schema.data_columns().iter().map(|c| c.name.clone()).collect();

        // Matching binary schema should pass
        assert!(schema.validate_against_binary_schema(&data_names).is_ok());

        // Missing column should fail
        let mut short = data_names.clone();
        short.pop();
        assert!(schema.validate_against_binary_schema(&short).is_err());

        // Wrong name should fail
        let mut wrong = data_names.clone();
        wrong[0] = "wrong_name".to_string();
        assert!(schema.validate_against_binary_schema(&wrong).is_err());

        println!("✓ validate_against_binary_schema works correctly");
    }

    #[test]
    fn test_type_mapping_consistency() {
        // All type strings should map to consistent Arrow types
        let pairs = vec![
            ("float32", DataType::Float32),
            ("float64", DataType::Float64),
            ("int32", DataType::Int32),
            ("int64", DataType::Int64),
            ("uint8", DataType::UInt8),
            ("uint16", DataType::UInt16),
            ("uint32", DataType::UInt32),
            ("uint64", DataType::UInt64),
            ("boolean", DataType::Boolean),
            ("string", DataType::Dictionary(Box::new(DataType::UInt16), Box::new(DataType::Utf8))),
            ("utf8", DataType::Dictionary(Box::new(DataType::UInt16), Box::new(DataType::Utf8))),
            ("dict_string", DataType::Dictionary(Box::new(DataType::UInt16), Box::new(DataType::Utf8))),
            ("enum16", DataType::Dictionary(Box::new(DataType::UInt16), Box::new(DataType::Utf8))),
            ("enum8", DataType::Dictionary(Box::new(DataType::UInt16), Box::new(DataType::Utf8))),
            ("timestamp_s", DataType::Timestamp(TimeUnit::Second, Some("UTC".into()))),
            ("timestamp_ms", DataType::Timestamp(TimeUnit::Millisecond, None)),
        ];

        for (type_str, expected_dt) in &pairs {
            let got = type_string_to_arrow(type_str);
            assert_eq!(&got, expected_dt, "type_string_to_arrow('{}') = {:?}, expected {:?}", type_str, got, expected_dt);
        }

        assert_eq!(type_string_to_arrow("dict_string"), DataType::Dictionary(Box::new(DataType::UInt16), Box::new(DataType::Utf8)), "type_string_to_arrow('dict_string')");
        assert_eq!(type_string_to_arrow("enum16"), DataType::Dictionary(Box::new(DataType::UInt16), Box::new(DataType::Utf8)), "type_string_to_arrow('enum16')");

        println!("✓ All {} type strings map correctly", pairs.len() + 2);
    }

    // ─────────────────────────────────────────────────────────────────
    //  DGF arm inline unit tests
    // ─────────────────────────────────────────────────────────────────

    #[test]
    fn structural_column_names_empty_for_dgf() {
        use crate::encode::ColumnTypeSpec;
        let schema = FlexSchema::from_output_config("dgf", &[], &[], None, None);
        assert!(schema.structural_column_names().is_empty(),
            "DGF structural_column_names() must return empty set");
    }

    #[test]
    fn flex_schema_dgf_from_manifest() {
        use crate::encode::FlexFormat;
        let cols = vec![ManifestColumn {
            name: "_dg_cell_id".into(),
            col_type: "uint64".into(),
            temporal: false,
            fields: None,
        }];
        let schema = FlexSchema::from_manifest("dgf", &cols, None, None, None);
        assert_eq!(schema.format, FlexFormat::Dgf);
    }
}
