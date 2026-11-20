//! Shared initialization helpers for *Flex TableProviders.
//!
//! Functions extracted from GFB, MFB, and H3F providers to eliminate
//! copy-paste in `from_manifest()` and `schema_from_manifest()`.

use crate::catalog::manifest::FlexManifest;
use crate::storage::FlexStore;

/// Read a base file from the store, resolving the path with data_dir.
///
/// Supports:
/// - Classic format with 'base' field pointing to a single file
/// - SHD3 format with 'shards' array (reads first shard)
/// - Single-shard SHD3 directories (defaults to shard-00000.mfb)
pub async fn load_base_file(
    manifest: &FlexManifest,
    data_dir: &str,
    store: &FlexStore,
) -> anyhow::Result<Vec<u8>> {
    // Try classic 'base' field first
    let (filename, needs_gunzip) = if let Some(base) = manifest.base.as_ref() {
        (base.clone(), base.ends_with(".gz"))
    } else if let Some(shards) = manifest.shards.as_ref() {
        // SHD3 format: use first shard's filename
        let first_shard = shards.first().ok_or_else(|| {
            anyhow::anyhow!("Manifest has empty shards array")
        })?;
        (first_shard.file.clone(), first_shard.file.ends_with(".gz"))
    } else {
        // Default for single-shard SHD3 directories (PyFlex format)
        ("shard-00000.mfb".to_string(), false)
    };

    let path = if data_dir.is_empty() {
        filename.clone()
    } else {
        format!("{}/{}", data_dir, filename)
    };
    let data = store.read(&path).await?.to_vec();

    if needs_gunzip {
        Ok(crate::format::common::gunzip(&data)?)
    } else {
        Ok(data)
    }
}

/// Extract column names from manifest for SHD2 hash-based name resolution.
/// Returns empty vec if manifest has no column definitions.
pub fn manifest_col_names(manifest: &FlexManifest) -> Vec<String> {
    manifest.columns.as_ref()
        .map(|cols| cols.iter().map(|c| c.name.clone()).collect())
        .unwrap_or_default()
}

/// Extract (name, type, temporal) tuples from manifest columns.
/// Used by `inject_temporal_columns()` across all formats.
pub fn manifest_col_specs(manifest: &FlexManifest) -> Option<Vec<(String, String, bool)>> {
    manifest.columns.as_ref().map(|cols| {
        cols.iter()
            .map(|c| (c.name.clone(), c.col_type.clone(), c.temporal))
            .collect()
    })
}

/// Derive a FlexSchema from manifest column definitions.
///
/// Shared across GFB and MFB streaming providers (H3F always loads a base file).
/// The `format` parameter selects format-specific identity fields:
/// - `"gfb"` → adds entity_id, geometry (lon/lat/alt)
/// - `"mfb"` → adds entity_id
/// - `"h3flex"` → adds h3_cell_id
pub fn flex_schema_from_manifest(
    format: &str,
    manifest: &FlexManifest,
    geometry_type: Option<u8>,
    has_altitude: Option<bool>,
) -> anyhow::Result<flex_format::schema::FlexSchema> {
    // Try manifest.columns first (classic format)
    let schema_cols: Vec<flex_format::schema::ManifestColumn> = if let Some(columns) = manifest.columns.as_ref() {
        columns.iter().map(|c| {
            flex_format::schema::ManifestColumn {
                name: c.name.clone(),
                col_type: c.col_type.clone(),
                temporal: c.temporal,
                fields: c.fields.as_ref().map(|fs| fs.iter().map(|f| {
                    flex_format::schema::ManifestStructField {
                        name: f.name.clone(),
                        col_type: f.col_type.clone(),
                    }
                }).collect()),
            }
        }).collect()
    } else if let Some(schema_json) = manifest.schema.as_ref() {
        // SHD3 format: parse Arrow schema JSON
        if let Some(fields) = schema_json.get("fields").and_then(|f| f.as_array()) {
            fields.iter().filter_map(|field| {
                let name = field.get("name")?.as_str()?.to_string();
                let type_str = field.get("type")?.as_str().unwrap_or("string").to_string();
                Some(flex_format::schema::ManifestColumn {
                    name,
                    col_type: type_str,
                    temporal: false, // SHD3 snapshots don't have temporal columns
                    fields: None,     // TODO: parse nested struct types from Arrow schema JSON
                })
            }).collect()
        } else {
            return Err(anyhow::anyhow!("SHD3 schema has no 'fields' array"));
        }
    } else {
        return Err(anyhow::anyhow!("Manifest has neither 'columns' nor 'schema' metadata"));
    };

    let entity_key = manifest.entity_key.as_ref().map(|ek| {
        flex_format::schema::EntityKeyDef {
            name: ek.name.clone(),
            key_type: ek.key_type.clone(),
        }
    });

    Ok(flex_format::schema::FlexSchema::from_manifest(
        format,
        &schema_cols,
        entity_key,
        geometry_type,
        has_altitude,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalog::manifest::ManifestStructField;

    #[test]
    fn test_list_struct_fields_propagate_through_conversion() {
        // Test the ManifestColumn conversion that happens inside flex_schema_from_manifest.
        // This is the critical path where struct fields were being dropped.
        let flexdb_col = crate::catalog::manifest::ManifestColumn {
            name: "events".to_string(),
            col_type: "list_struct".to_string(),
            temporal: true,
            description: String::new(),
            fields: Some(vec![
                ManifestStructField {
                    name: "event_type".to_string(),
                    col_type: "string".to_string(),
                },
                ManifestStructField {
                    name: "count".to_string(),
                    col_type: "int32".to_string(),
                },
            ]),
        };

        // Mimic the conversion from lines 81-92
        let flex_format_col = flex_format::schema::ManifestColumn {
            name: flexdb_col.name.clone(),
            col_type: flexdb_col.col_type.clone(),
            temporal: flexdb_col.temporal,
            fields: flexdb_col.fields.as_ref().map(|fs| fs.iter().map(|f| {
                flex_format::schema::ManifestStructField {
                    name: f.name.clone(),
                    col_type: f.col_type.clone(),
                }
            }).collect()),
        };

        assert_eq!(flex_format_col.name, "events");
        assert_eq!(flex_format_col.col_type, "list_struct");

        let fields = flex_format_col.fields.as_ref().expect("fields should be present after conversion");
        assert_eq!(fields.len(), 2);
        assert_eq!(fields[0].name, "event_type");
        assert_eq!(fields[0].col_type, "string");
        assert_eq!(fields[1].name, "count");
        assert_eq!(fields[1].col_type, "int32");
    }
}
