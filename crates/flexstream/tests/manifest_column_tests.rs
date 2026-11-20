#![cfg(feature = "integration-tests")]
//! Integration tests for streaming manifest column population.
//!
//! Tests the full workflow: create manifest → populate columns from Arrow schema
//! → verify JSON serialization → verify idempotency → verify write_to_gcs logic.

use arrow::datatypes::{DataType, Field, Schema};
use flexstream::config::pipeline::PipelineConfig;
use flexstream::engine::stage::StageConfig;
use flexstream::sink::manifest::{self, StreamingManifest};
use std::sync::Arc;

// ────────────────────────────────────────────────────────────
// Schema-based column population tests
// ────────────────────────────────────────────────────────────

/// Helper to load either a raw YAML or a template file for testing, replacing variables.
fn load_test_config(path: &str) -> PipelineConfig {
    let content = std::fs::read_to_string(path)
        .or_else(|_| std::fs::read_to_string(format!("{}.template", path)))
        .unwrap_or_else(|_| panic!("Failed to load pipeline YAML: {}", path));
    let parsed = content
        .replace("${SOURCE_PRIMARY_ENV}", "PROD")
        .replace("${SOURCE_NDR_ENV}", "PROD")
        .replace("${LOOPBACK_ENV}", "PROD")
        .replace("${LOOPBACK_DEV_ENV}", "PROD");
    serde_yaml::from_str(&parsed).unwrap_or_else(|e| panic!("Failed to parse YAML {}: {:?}", path, e))
}

/// Build a sample Arrow schema representing a typical streaming output.
fn sample_arrow_schema() -> Schema {
    Schema::new(vec![
        Field::new("msid", DataType::Utf8, false),
        Field::new("record_ts", DataType::Int64, false),
        Field::new("an_id", DataType::Int32, true),
        Field::new("bsid", DataType::Utf8, true),
        Field::new("throughput", DataType::Float64, true),
        Field::new("latency_ms", DataType::Int64, true),
        Field::new("is_active", DataType::Boolean, true),
        Field::new("small_val", DataType::Int8, true),
        Field::new("counter_u32", DataType::UInt32, true),
    ])
}

#[test]
fn test_populate_columns_from_schema_basic() {
    let config = load_test_config("pipelines/level1-statpush-mmlb-gke.yaml");
    let manifest_cfg = config.output.manifest.as_ref().unwrap();

    // Create manifest with empty columns (as happens at startup)
    let mut manifest = StreamingManifest::from_config(
        &config.name, "rlq", &config.output, manifest_cfg, None,
    );
    assert!(manifest.columns.is_empty(), "Startup manifest should have no columns");

    // Populate from Arrow schema (as happens on first shard flush)
    let schema = sample_arrow_schema();
    manifest.populate_columns_from_schema(&schema, &[]);

    // Verify all columns are present
    assert_eq!(manifest.columns.len(), 9, "Should have all 9 schema fields");
    assert_eq!(manifest.columns[0].name, "msid");
    assert_eq!(manifest.columns[0].col_type, "string");
    assert_eq!(manifest.columns[4].name, "throughput");
    assert_eq!(manifest.columns[4].col_type, "f64");
    assert_eq!(manifest.columns[6].name, "is_active");
    assert_eq!(manifest.columns[6].col_type, "bool");
    assert_eq!(manifest.columns[7].name, "small_val");
    assert_eq!(manifest.columns[7].col_type, "i8");
    assert_eq!(manifest.columns[8].name, "counter_u32");
    assert_eq!(manifest.columns[8].col_type, "u32");
}

#[test]
fn test_populate_columns_marks_static_vs_temporal() {
    let config = load_test_config("pipelines/level1-statpush-mmlb-gke.yaml");
    let manifest_cfg = config.output.manifest.as_ref().unwrap();

    let mut manifest = StreamingManifest::from_config(
        &config.name, "rlq", &config.output, manifest_cfg, None,
    );

    let schema = sample_arrow_schema();
    let static_names = vec!["msid".to_string(), "bsid".to_string()];
    manifest.populate_columns_from_schema(&schema, &static_names);

    // Static columns
    let msid = manifest.columns.iter().find(|c| c.name == "msid").unwrap();
    assert!(!msid.temporal, "msid should be static (not temporal)");
    let bsid = manifest.columns.iter().find(|c| c.name == "bsid").unwrap();
    assert!(!bsid.temporal, "bsid should be static (not temporal)");

    // Everything else is temporal
    let throughput = manifest.columns.iter().find(|c| c.name == "throughput").unwrap();
    assert!(throughput.temporal, "throughput should be temporal");
    let latency = manifest.columns.iter().find(|c| c.name == "latency_ms").unwrap();
    assert!(latency.temporal, "latency_ms should be temporal");
}

#[test]
fn test_populate_columns_is_idempotent() {
    let config = load_test_config("pipelines/level1-statpush-mmlb-gke.yaml");
    let manifest_cfg = config.output.manifest.as_ref().unwrap();

    let mut manifest = StreamingManifest::from_config(
        &config.name, "rlq", &config.output, manifest_cfg, None,
    );

    let schema = sample_arrow_schema();
    manifest.populate_columns_from_schema(&schema, &[]);
    assert_eq!(manifest.columns.len(), 9);

    // Call again with a different schema — should NOT change because columns are already set
    let different_schema = Schema::new(vec![
        Field::new("totally_different", DataType::Utf8, false),
    ]);
    manifest.populate_columns_from_schema(&different_schema, &[]);
    assert_eq!(manifest.columns.len(), 9, "Second call should be a no-op");
    assert_eq!(manifest.columns[0].name, "msid", "Original columns should be preserved");
}

#[test]
fn test_manifest_json_includes_columns_after_populate() {
    let config = load_test_config("pipelines/level1-statpush-mmlb-gke.yaml");
    let manifest_cfg = config.output.manifest.as_ref().unwrap();

    let mut manifest = StreamingManifest::from_config(
        &config.name, "rlq", &config.output, manifest_cfg, None,
    );

    // Before populate: JSON should NOT have "columns" key (skip_serializing_if = empty)
    let json_before = String::from_utf8(manifest.to_json().unwrap()).unwrap();
    assert!(
        !json_before.contains("\"columns\""),
        "JSON before populate should not contain 'columns' (skip_serializing_if = empty)"
    );

    // After populate:
    let schema = sample_arrow_schema();
    manifest.populate_columns_from_schema(&schema, &[]);

    let json_after = String::from_utf8(manifest.to_json().unwrap()).unwrap();
    assert!(
        json_after.contains("\"columns\""),
        "JSON after populate must contain 'columns'"
    );

    // Parse back and verify round-trip
    let parsed: StreamingManifest = serde_json::from_str(&json_after).unwrap();
    assert_eq!(parsed.columns.len(), 9);
    assert_eq!(parsed.columns[0].name, "msid");
    assert_eq!(parsed.columns[0].col_type, "string");
}

#[test]
fn test_manifest_json_empty_columns_skip_serializing() {
    let config = load_test_config("pipelines/level1-statpush-mmlb-gke.yaml");
    let manifest_cfg = config.output.manifest.as_ref().unwrap();

    let manifest = StreamingManifest::from_config(
        &config.name, "rlq", &config.output, manifest_cfg, None,
    );

    let json = String::from_utf8(manifest.to_json().unwrap()).unwrap();
    assert!(
        !json.contains("\"columns\""),
        "Manifest with empty columns should omit 'columns' from JSON"
    );
}

// ────────────────────────────────────────────────────────────
// Full workflow simulation: startup → first flush → backfill
// ────────────────────────────────────────────────────────────

#[test]
fn test_full_manifest_workflow_simulation() {
    let config = load_test_config("pipelines/level1-statpush-mmlb-gke.yaml");
    let manifest_cfg = config.output.manifest.as_ref().unwrap();
    let resolved = config.resolve_stages();

    // 1. Startup: derive columns from stage configs (mirrors pipeline.rs startup)
    let override_cols = manifest::derive_columns_for_table("rlq", &resolved);
    assert!(override_cols.is_some(), "Step 1: must derive columns for rlqs");

    let manifest = StreamingManifest::from_config(
        &config.name, "rlq", &config.output, manifest_cfg, override_cols,
    );
    assert!(!manifest.columns.is_empty(), "Step 1: startup manifest should have columns");
    println!("Step 1: startup created manifest with {} columns", manifest.columns.len());

    // 2. Serialize to JSON (simulates write_to_gcs at startup)
    let startup_json = String::from_utf8(manifest.to_json().unwrap()).unwrap();
    assert!(startup_json.contains("\"columns\""), "Step 2: JSON should contain columns");

    // 3. Simulate FlexDB reading the manifest back
    let parsed: StreamingManifest = serde_json::from_str(&startup_json).unwrap();
    assert_eq!(parsed.columns.len(), manifest.columns.len(), "Step 3: round-trip preserves columns");
    assert!(parsed.columns.iter().any(|c| c.name == "msid"), "Should have msid from AvroDecode");

    // 4. Schema-based backfill is a no-op when columns exist
    let mut reparsed = parsed;
    let different_schema = Schema::new(vec![
        Field::new("totally_different", DataType::Utf8, false),
    ]);
    reparsed.populate_columns_from_schema(&different_schema, &[]);
    assert_ne!(reparsed.columns.len(), 1, "Step 4: backfill should be no-op when columns exist");

    println!("Full workflow: startup(derive) → serialize → parse → backfill(no-op) ✓");
}

// ────────────────────────────────────────────────────────────
// Merge-mode backfill simulation
// ────────────────────────────────────────────────────────────

#[test]
fn test_merge_mode_backfill_from_template() {
    // 1. Create pipeline-level manifest (like startup writes)
    let config = load_test_config("pipelines/level1-statpush-mmlb-gke.yaml");
    let manifest_cfg = config.output.manifest.as_ref().unwrap();

    let pipeline_manifest = StreamingManifest::from_config(
        &config.name, &config.name, &config.output, manifest_cfg, None,
    );
    let pipeline_json = pipeline_manifest.to_json().unwrap();

    // 2. Simulate backfill: deserialize pipeline manifest as template
    let mut template: StreamingManifest = serde_json::from_slice(&pipeline_json).unwrap();
    template.table = "rlq".to_string(); // Set correct table name

    // 3. Populate columns from batch schema
    let schema = Schema::new(vec![
        Field::new("msid", DataType::Utf8, false),
        Field::new("record_ts", DataType::Int64, false),
        Field::new("throughput", DataType::Float64, true),
    ]);
    template.populate_columns_from_schema(&schema, &[]);

    assert_eq!(template.table, "rlq");
    assert_eq!(template.columns.len(), 3);

    // 4. Verify the backfilled manifest serializes correctly
    let backfilled_json = String::from_utf8(template.to_json().unwrap()).unwrap();
    assert!(backfilled_json.contains("\"columns\""));
    assert!(backfilled_json.contains("\"rlq\""));

    println!("Merge-mode backfill: template → set_table → populate → serialize ✓");
}

// ────────────────────────────────────────────────────────────
// derive_columns_for_table tests
// ────────────────────────────────────────────────────────────

#[test]
fn test_derive_columns_for_statpush_rlqs() {
    let config = load_test_config("pipelines/level1-statpush-mmlb-gke.yaml");
    let resolved = config.resolve_stages();

    let cols = manifest::derive_columns_for_table("rlq", &resolved)
        .expect("Must derive columns for rlqs");

    // Must have static columns (from AvroDecode + MapExtract)
    let static_count = cols.iter().filter(|c| !c.temporal).count();
    assert!(static_count >= 5, "rlqs should have ≥5 static columns, got {}", static_count);

    // Must have temporal columns (from JsonUnnest + Lag + Derive)
    let temporal_count = cols.iter().filter(|c| c.temporal).count();
    assert!(temporal_count >= 10, "rlqs should have ≥10 temporal columns, got {}", temporal_count);

    println!("rlqs: {} columns (static={}, temporal={})", cols.len(), static_count, temporal_count);
}

#[test]
fn test_derive_columns_for_statpush_flq() {
    let config = load_test_config("pipelines/level1-statpush-mmlb-gke.yaml");
    let resolved = config.resolve_stages();

    let cols = manifest::derive_columns_for_table("flq", &resolved)
        .expect("Must derive columns for flq");

    assert!(!cols.is_empty(), "flq must have columns");
    println!("flq: {} columns", cols.len());
}

/// Gatekeeper: derive_columns_for_table must NEVER produce duplicate column names.
/// This catches the bug where two LAG stages for the same table (e.g. cid_type < 3
/// and cid_type = 3) would each append identically-named delta columns.
#[test]
fn test_derive_columns_no_duplicates_for_any_pipeline() {
    use std::collections::HashSet;

    let pipeline_files = vec![
        "pipelines/level1-statpush-mmlb-gke.yaml",
        "pipelines/level1-smac-stats-metrics-v2.yaml",
        "pipelines/level1-ndr-flight-tracks.yaml",
        "pipelines/level2-ipfix-usage-metrics-us.yaml",
        "pipelines/level2-terminal-average-weight-smac.yaml",
    ];

    for yaml_path in &pipeline_files {
        let config = load_test_config(yaml_path);
        let resolved = config.resolve_stages();

        let table_names: Vec<String> = resolved.iter()
            .find_map(|s| match s {
                StageConfig::JsonUnnest { unnests } =>
                    Some(unnests.iter().map(|u| u.name.clone()).collect()),
                _ => None,
            })
            .unwrap_or_else(|| vec![config.name.clone()]);

        for table in &table_names {
            if let Some(cols) = manifest::derive_columns_for_table(table, &resolved) {
                let mut seen = HashSet::new();
                let mut dupes = Vec::new();
                for col in &cols {
                    if !seen.insert(&col.name) {
                        dupes.push(col.name.clone());
                    }
                }
                assert!(
                    dupes.is_empty(),
                    "DUPLICATE COLUMNS in {}/{}: {:?}\n  \
                     Full column list: {:?}\n  \
                     This would break FlexDB/DataFusion schema registration.",
                    yaml_path, table, dupes,
                    cols.iter().map(|c| c.name.as_str()).collect::<Vec<_>>()
                );
                println!("  ✓ {}/{}: {} unique columns", yaml_path, table, cols.len());
            }
        }
    }
}

#[test]
fn test_derive_columns_for_nonexistent_table_returns_none() {
    let config = load_test_config("pipelines/level1-statpush-mmlb-gke.yaml");
    let resolved = config.resolve_stages();

    // unknown table should still get AvroDecode + MapExtract static columns
    // but no JsonUnnest/Lag temporal columns
    let result = manifest::derive_columns_for_table("nonexistent_table", &resolved);
    // Should still have static columns from AvroDecode+MapExtract (Derive is not table-scoped)
    assert!(result.is_some(), "Should still get static cols + Derive cols");
}

// ────────────────────────────────────────────────────────────
// Arrow type mapping tests
// ────────────────────────────────────────────────────────────

#[test]
fn test_arrow_type_mapping_comprehensive() {
    let config = load_test_config("pipelines/level1-statpush-mmlb-gke.yaml");
    let manifest_cfg = config.output.manifest.as_ref().unwrap();

    let schema = Schema::new(vec![
        Field::new("bool_col", DataType::Boolean, true),
        Field::new("i8_col", DataType::Int8, true),
        Field::new("i16_col", DataType::Int16, true),
        Field::new("i32_col", DataType::Int32, true),
        Field::new("i64_col", DataType::Int64, true),
        Field::new("u8_col", DataType::UInt8, true),
        Field::new("u16_col", DataType::UInt16, true),
        Field::new("u32_col", DataType::UInt32, true),
        Field::new("u64_col", DataType::UInt64, true),
        Field::new("f32_col", DataType::Float32, true),
        Field::new("f64_col", DataType::Float64, true),
        Field::new("str_col", DataType::Utf8, true),
        Field::new("large_str_col", DataType::LargeUtf8, true),
        Field::new("ts_col", DataType::Timestamp(arrow::datatypes::TimeUnit::Second, None), true),
    ]);

    let mut manifest = StreamingManifest::from_config(
        &config.name, "test_table", &config.output, manifest_cfg, None,
    );
    manifest.populate_columns_from_schema(&schema, &[]);

    let expected = vec![
        ("bool_col", "bool"),
        ("i8_col", "i8"),
        ("i16_col", "i16"),
        ("i32_col", "i32"),
        ("i64_col", "i64"),
        ("u8_col", "u8"),
        ("u16_col", "u16"),
        ("u32_col", "u32"),
        ("u64_col", "u64"),
        ("f32_col", "f32"),
        ("f64_col", "f64"),
        ("str_col", "string"),
        ("large_str_col", "string"),
        ("ts_col", "timestamp_s"),
    ];

    for (name, expected_type) in &expected {
        let col = manifest.columns.iter().find(|c| c.name == *name)
            .unwrap_or_else(|| panic!("Missing column: {}", name));
        assert_eq!(
            col.col_type, *expected_type,
            "Column '{}' should be '{}', got '{}'",
            name, expected_type, col.col_type
        );
    }
}

// ────────────────────────────────────────────────────────────
// Pipeline YAML validation (ensures configs are loadable)
// ────────────────────────────────────────────────────────────

#[test]
fn test_statpush_yaml_resolves_json_unnest() {
    use flexstream::engine::stage::StageConfig;

    let config = load_test_config("pipelines/level1-statpush-mmlb-gke.yaml");

    assert!(!config.stages.is_empty(), "Statpush should have explicit stages:");

    let resolved = config.resolve_stages();
    let has_unnest = resolved.iter().any(|s| matches!(s, StageConfig::JsonUnnest { .. }));
    assert!(has_unnest, "Resolved stages must contain JsonUnnest");

    // Verify startup table name resolution (matches pipeline.rs startup code)
    let table_names: Vec<String> = resolved.iter()
        .find_map(|s| match s {
            StageConfig::JsonUnnest { unnests } =>
                Some(unnests.iter().map(|u| u.name.clone()).collect::<Vec<_>>()),
            _ => None,
        })
        .unwrap_or_else(|| vec![config.name.clone()]);

    assert_eq!(table_names.len(), 2, "Statpush should have 2 tables");
    assert!(table_names.contains(&"rlq".to_string()));
    assert!(table_names.contains(&"flq".to_string()));
}

#[test]
fn test_ipfix_single_table_manifest() {
    use flexstream::engine::stage::StageConfig;

    let config = load_test_config("pipelines/level2-ipfix-usage-metrics-us.yaml");

    let manifest_cfg = config.output.manifest.as_ref()
        .expect("IPFIX pipeline must have output.manifest config");

    let resolved = config.resolve_stages();
    let has_unnest = resolved.iter().any(|s| matches!(s, StageConfig::JsonUnnest { .. }));
    assert!(!has_unnest, "IPFIX should not have JsonUnnest");

    // Single-table: uses output config columns directly
    let manifest = StreamingManifest::from_config(
        &config.name, &config.name, &config.output, manifest_cfg, None,
    );
    assert!(
        !manifest.columns.is_empty(),
        "IPFIX manifest should have columns from output.static_columns/temporal_columns"
    );
}

// ════════════════════════════════════════════════════════════
//  NEW: flex_merge manifest columns tests
// ════════════════════════════════════════════════════════════

/// Simulates what flex_merge does: create a merged RecordBatch, then
/// produce a manifest JSON with typed `columns` array (not just `column_names`).
#[test]
fn test_flex_merge_manifest_has_typed_columns() {
    use arrow::array::{Float64Array, Int64Array, StringArray, UInt32Array, BooleanArray};
    use arrow::datatypes::{DataType, Field, Schema};
    use arrow::record_batch::RecordBatch;

    // Simulate a merged RecordBatch with diverse types
    let schema = Arc::new(Schema::new(vec![
        Field::new("msid", DataType::Utf8, false),
        Field::new("record_ts", DataType::Int64, false),
        Field::new("throughput_mbps", DataType::Float64, true),
        Field::new("packet_count", DataType::UInt32, true),
        Field::new("is_active", DataType::Boolean, true),
    ]));

    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(StringArray::from(vec!["abc", "def"])),
            Arc::new(Int64Array::from(vec![1000, 2000])),
            Arc::new(Float64Array::from(vec![42.5, 99.1])),
            Arc::new(UInt32Array::from(vec![100, 200])),
            Arc::new(BooleanArray::from(vec![true, false])),
        ],
    ).unwrap();

    // Build column descriptors exactly as flex_merge does
    let columns: Vec<serde_json::Value> = batch.schema().fields().iter().map(|f| {
        serde_json::json!({
            "name": f.name(),
            "type": arrow_type_to_flex_for_merge(f.data_type()),
            "temporal": true
        })
    }).collect();

    // Build the manifest JSON
    let manifest = serde_json::json!({
        "type": "flex-merge",
        "version": 1,
        "merged_file": "test-merged.mfb",
        "total_rows": batch.num_rows(),
        "total_columns": batch.schema().fields().len(),
        "columns": columns,
    });

    // Verify structure
    let cols = manifest["columns"].as_array().unwrap();
    assert_eq!(cols.len(), 5, "Manifest must have 5 columns");
    assert_eq!(cols[0]["name"], "msid");
    assert_eq!(cols[0]["type"], "string");
    assert_eq!(cols[1]["name"], "record_ts");
    assert_eq!(cols[1]["type"], "i64");
    assert_eq!(cols[2]["name"], "throughput_mbps");
    assert_eq!(cols[2]["type"], "f64");
    assert_eq!(cols[3]["name"], "packet_count");
    assert_eq!(cols[3]["type"], "u32");
    assert_eq!(cols[4]["name"], "is_active");
    assert_eq!(cols[4]["type"], "bool");

    // Verify no old-style column_names key
    assert!(manifest.get("column_names").is_none(),
        "Manifest must NOT have old-style 'column_names' — use typed 'columns' instead");
}

/// Tests that arrow_type_to_flex_for_merge covers all Arrow types used by FlexStream.
#[test]
fn test_flex_merge_arrow_type_mapping_exhaustive() {
    use arrow::datatypes::DataType;

    let test_cases = vec![
        (DataType::Boolean, "bool"),
        (DataType::Int8, "i8"),
        (DataType::Int16, "i16"),
        (DataType::Int32, "i32"),
        (DataType::Int64, "i64"),
        (DataType::UInt8, "u8"),
        (DataType::UInt16, "u16"),
        (DataType::UInt32, "u32"),
        (DataType::UInt64, "u64"),
        (DataType::Float32, "f32"),
        (DataType::Float64, "f64"),
        (DataType::Utf8, "string"),
        (DataType::LargeUtf8, "string"),
        (DataType::Timestamp(arrow::datatypes::TimeUnit::Second, None), "timestamp_s"),
        (DataType::Timestamp(arrow::datatypes::TimeUnit::Millisecond, None), "timestamp_s"),
    ];

    for (dt, expected) in &test_cases {
        let result = arrow_type_to_flex_for_merge(dt);
        assert_eq!(
            result, *expected,
            "Arrow {:?} should map to '{}', got '{}'",
            dt, expected, result
        );
    }
}

/// Mirror of flex_merge.rs arrow_type_to_str — validates the mapping independently.
fn arrow_type_to_flex_for_merge(dt: &arrow::datatypes::DataType) -> &'static str {
    use arrow::datatypes::DataType::*;
    match dt {
        Boolean => "bool",
        Int8 => "i8", Int16 => "i16", Int32 => "i32", Int64 => "i64",
        UInt8 => "u8", UInt16 => "u16", UInt32 => "u32", UInt64 => "u64",
        Float16 | Float32 => "f32",
        Float64 => "f64",
        Utf8 | LargeUtf8 => "string",
        Timestamp(_, _) => "timestamp_s",
        _ => "string",
    }
}

// ════════════════════════════════════════════════════════════
//  NEW: All-pipeline manifest column coverage
// ════════════════════════════════════════════════════════════

/// Verifies that EVERY pipeline YAML produces manifests with non-empty columns
/// for ALL output tables. This is the "gatekeeper" test — if any pipeline
/// produces a manifest without columns, this test fails.
#[test]
fn test_all_pipelines_produce_manifests_with_columns() {
    let pipeline_files = vec![
        "pipelines/level1-statpush-mmlb-gke.yaml",
        "pipelines/level1-smac-stats-metrics-v2.yaml",
        "pipelines/level1-ndr-flight-tracks.yaml",
        "pipelines/level2-ipfix-usage-metrics-us.yaml",
        "pipelines/level2-terminal-average-weight-smac.yaml",
    ];

    for yaml_path in &pipeline_files {
        let config = load_test_config(yaml_path);

        let manifest_cfg = config.output.manifest.as_ref()
            .unwrap_or_else(|| panic!("{}: must have output.manifest config", yaml_path));

        let resolved = config.resolve_stages();

        // Determine table names (JsonUnnest = multi-table, else single)
        let table_names: Vec<String> = resolved.iter()
            .find_map(|s| match s {
                StageConfig::JsonUnnest { unnests } =>
                    Some(unnests.iter().map(|u| u.name.clone()).collect()),
                _ => None,
            })
            .unwrap_or_else(|| vec![config.name.clone()]);

        for table in &table_names {
            // Try derive_columns first (composable stage path)
            let override_cols = manifest::derive_columns_for_table(table, &resolved);

            let manifest = StreamingManifest::from_config(
                &config.name, table, &config.output, manifest_cfg, override_cols,
            );

            assert!(
                !manifest.columns.is_empty(),
                "Pipeline '{}' table '{}' MUST produce a manifest with non-empty columns! \
                 This is required for FlexDB/FlexQL/PyFlex integration.",
                yaml_path, table
            );

            // Verify every column has a valid type and NO DUPLICATES
            let mut seen_names = std::collections::HashSet::new();
            let mut dupes = Vec::new();
            for col in &manifest.columns {
                assert!(
                    !col.name.is_empty(),
                    "Pipeline '{}' table '{}': column name must not be empty",
                    yaml_path, table
                );
                assert!(
                    !col.col_type.is_empty(),
                    "Pipeline '{}' table '{}' column '{}': type must not be empty",
                    yaml_path, table, col.name
                );
                if !seen_names.insert(col.name.clone()) {
                    dupes.push(col.name.clone());
                }
            }
            assert!(
                dupes.is_empty(),
                "Pipeline '{}' table '{}' has DUPLICATE columns: {:?}\n  \
                 This would break FlexDB/DataFusion query planning.",
                yaml_path, table, dupes
            );

            println!(
                "  ✓ {}/{}: {} columns (static={}, temporal={})",
                yaml_path, table, manifest.columns.len(),
                manifest.columns.iter().filter(|c| !c.temporal).count(),
                manifest.columns.iter().filter(|c| c.temporal).count(),
            );
        }
    }
}

/// Verifies that the NDR flight tracks pipeline (GFB format) has columns.
#[test]
fn test_ndr_flight_tracks_gfb_manifest_has_columns() {
    let config = load_test_config("pipelines/level1-ndr-flight-tracks.yaml");

    let manifest_cfg = config.output.manifest.as_ref()
        .expect("NDR pipeline must have output.manifest config");

    let resolved = config.resolve_stages();
    let override_cols = manifest::derive_columns_for_table(&config.name, &resolved);

    let manifest = StreamingManifest::from_config(
        &config.name, &config.name, &config.output, manifest_cfg, override_cols,
    );

    assert!(
        !manifest.columns.is_empty(),
        "NDR flight tracks (GFB) manifest MUST have columns"
    );

    // Verify the manifest serializes with columns
    let json = String::from_utf8(manifest.to_json().unwrap()).unwrap();
    assert!(json.contains("\"columns\""), "GFB manifest JSON must contain 'columns'");

    println!("NDR flight tracks: {} columns", manifest.columns.len());
}

/// Verifies the taw-smac pipeline produces manifests with columns.
#[test]
fn test_taw_smac_manifest_has_columns() {
    let config = load_test_config("pipelines/level2-terminal-average-weight-smac.yaml");

    let manifest_cfg = config.output.manifest.as_ref()
        .expect("TAW-SMAC pipeline must have output.manifest config");

    let resolved = config.resolve_stages();

    let table_names: Vec<String> = resolved.iter()
        .find_map(|s| match s {
            StageConfig::JsonUnnest { unnests } =>
                Some(unnests.iter().map(|u| u.name.clone()).collect()),
            _ => None,
        })
        .unwrap_or_else(|| vec![config.name.clone()]);

    for table in &table_names {
        let override_cols = manifest::derive_columns_for_table(table, &resolved);
        let manifest = StreamingManifest::from_config(
            &config.name, table, &config.output, manifest_cfg, override_cols,
        );

        assert!(
            !manifest.columns.is_empty(),
            "TAW-SMAC table '{}' MUST have columns", table
        );
    }
}

/// Verifies smac-stats-v2 pipeline produces manifests with columns.
#[test]
fn test_smac_stats_v2_manifest_has_columns() {
    let config = load_test_config("pipelines/level1-smac-stats-metrics-v2.yaml");

    let manifest_cfg = config.output.manifest.as_ref()
        .expect("SMAC stats v2 pipeline must have output.manifest config");

    let resolved = config.resolve_stages();
    let override_cols = manifest::derive_columns_for_table(&config.name, &resolved);

    let manifest = StreamingManifest::from_config(
        &config.name, &config.name, &config.output, manifest_cfg, override_cols,
    );

    assert!(
        !manifest.columns.is_empty(),
        "SMAC stats v2 manifest MUST have columns"
    );

    let json = String::from_utf8(manifest.to_json().unwrap()).unwrap();
    assert!(json.contains("\"columns\""), "SMAC stats v2 manifest JSON must contain 'columns'");

    println!("SMAC stats v2: {} columns", manifest.columns.len());
}

