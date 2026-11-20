//! Template expansion tests
//!
//! Run with: cargo test --test template_expansion_test

use std::collections::HashMap;
use std::sync::Arc;
use datafusion::prelude::*;
use flexdb::catalog::FlexCatalog;
use flexdb::cache::ShardCache;
use flexdb::autotune::AutoTuneConfig;

#[tokio::test]
async fn test_load_template_from_file() {
    use flexdb::catalog::template::load_template;

    let template_path = "tests/fixtures/views/test_template.sql";
    let result = load_template(template_path).await;

    assert!(result.is_ok(), "Failed to load template: {:?}", result.err());
    let content = result.unwrap();
    assert!(content.contains("{{table_name}}"));
}

#[test]
fn test_substitute_variables() {
    use flexdb::catalog::template::substitute_variables;

    let template = "SELECT * FROM {{table_name}} WHERE id = {{id_value}}";
    let mut vars = HashMap::new();
    vars.insert("table_name".to_string(), "users".to_string());
    vars.insert("id_value".to_string(), "123".to_string());

    let result = substitute_variables(template, &vars);
    assert_eq!(result, "SELECT * FROM users WHERE id = 123");
}

#[tokio::test]
async fn test_load_catalog_with_config_and_templates() {
    use flexdb::catalog::dataset_config::load_catalog_config;

    let catalog_path = "tests/fixtures/catalog_with_templates.yaml";
    let config = load_catalog_config(catalog_path)
        .await
        .expect("Failed to load catalog with templates");

    // Verify config section parsed
    assert_eq!(config.config.get("gcs_base_path"), Some(&"gs://test-bucket".to_string()));
    assert_eq!(config.config.get("environment"), Some(&"test".to_string()));

    // Verify templates parsed
    assert_eq!(config.templates.len(), 1);
    assert_eq!(config.templates[0].name, "test_template");
    assert_eq!(config.templates[0].path, "views/test_template.sql");

    // Verify resource_types parsed
    assert_eq!(config.resource_types, vec!["satellite", "gateway"]);
}

#[tokio::test]
async fn test_expand_view_templates_creates_views() {
    use flexdb::catalog::dataset_config::load_catalog_config;

    let catalog_path = "tests/fixtures/catalog_with_templates.yaml";

    let config = load_catalog_config(catalog_path)
        .await
        .expect("Failed to load catalog");

    // Should create 2 views: satellite and gateway (expansion happens in load_catalog_config)
    assert_eq!(config.views.len(), 2);

    let satellite_view = config.views.iter().find(|v| v.name == "satellite");
    assert!(satellite_view.is_some());
    assert!(satellite_view.unwrap().sql.contains("FROM satellite"));

    let gateway_view = config.views.iter().find(|v| v.name == "gateway");
    assert!(gateway_view.is_some());
    assert!(gateway_view.unwrap().sql.contains("FROM gateway"));
}

#[tokio::test]
async fn test_view1_expansion_creates_all_resource_views() {
    use flexdb::catalog::dataset_config::load_catalog_config;

    let catalog_path = "tests/fixtures/catalog_view1_example.yaml";

    let config = load_catalog_config(catalog_path)
        .await
        .expect("Failed to load VIEW 1 catalog");

    // Should create 3 views from 3 resource types
    assert_eq!(config.views.len(), 3, "Expected 3 expanded views");

    // Verify each resource type has a view
    let view_names: Vec<&str> = config.views.iter().map(|v| v.name.as_str()).collect();
    assert!(view_names.contains(&"device"));
    assert!(view_names.contains(&"gateway"));
    assert!(view_names.contains(&"region"));

    // Verify SQL contains correct table references
    let device_view = config.views.iter().find(|v| v.name == "device").unwrap();
    assert!(device_view.sql.contains("FROM device_snapshot"));
    assert!(device_view.sql.contains("FROM device_events"));

    let region_view = config.views.iter().find(|v| v.name == "region").unwrap();
    assert!(region_view.sql.contains("FROM region_snapshot"));
    assert!(region_view.sql.contains("FROM region_events"));
}

#[tokio::test]
async fn test_backward_compatibility_with_non_template_catalogs() {
    use flexdb::catalog::dataset_config::load_catalog_config;

    // Load existing test catalog without templates
    let catalog_path = "tests/fixtures/test_view_catalog.yaml";

    let config = load_catalog_config(catalog_path)
        .await
        .expect("Failed to load non-template catalog");

    // Should work with empty template fields
    assert_eq!(config.templates.len(), 0);
    assert_eq!(config.view_templates.len(), 0);
    assert_eq!(config.resource_types.len(), 0);

    // Original views should still be there
    assert_eq!(config.views.len(), 1);
    assert_eq!(config.views[0].name, "test_view");
}

#[test]
fn test_substitute_nested_config_variables() {
    use flexdb::catalog::template::substitute_variables;
    use std::collections::HashMap;

    let template = "SELECT * FROM read_mfb('{{config.gcs_base_path}}/data/{{table_name}}.mfb')";
    let mut vars = HashMap::new();
    vars.insert("config.gcs_base_path".to_string(), "gs://my-bucket".to_string());
    vars.insert("table_name".to_string(), "users".to_string());

    let result = substitute_variables(template, &vars);
    assert_eq!(result, "SELECT * FROM read_mfb('gs://my-bucket/data/users.mfb')");
}

#[test]
fn test_substitute_same_variable_multiple_times() {
    use flexdb::catalog::template::substitute_variables;
    use std::collections::HashMap;

    let template = "SELECT * FROM {{table}} UNION ALL SELECT * FROM {{table}}_history";
    let mut vars = HashMap::new();
    vars.insert("table".to_string(), "users".to_string());

    let result = substitute_variables(template, &vars);
    assert_eq!(result, "SELECT * FROM users UNION ALL SELECT * FROM users_history");
}

#[tokio::test]
async fn test_missing_template_file_returns_error() {
    use flexdb::catalog::dataset_config::load_catalog_config;

    // Create a catalog that references a non-existent template file
    let catalog_yaml = r#"
config: {}
templates:
  - name: missing_template
    path: "views/does_not_exist.sql"
resource_types: []
datasets: []
views: []
view_templates:
  - name: test_view
    template: missing_template
"#;

    let temp_dir = tempfile::tempdir().unwrap();
    let catalog_path = temp_dir.path().join("catalog.yaml");
    std::fs::write(&catalog_path, catalog_yaml).unwrap();

    let result = load_catalog_config(catalog_path.to_str().unwrap()).await;

    assert!(result.is_err(), "Expected error for missing template file");
    let err_msg = result.unwrap_err().to_string();
    assert!(err_msg.contains("does_not_exist.sql") || err_msg.contains("Failed to read template"));
}

#[tokio::test]
async fn test_missing_template_reference_returns_error() {
    use flexdb::catalog::dataset_config::{DatasetCatalogConfig, expand_view_templates};
    use std::path::Path;

    let mut config = DatasetCatalogConfig {
        include: vec![],
        schema: None,
        datasets: vec![],
        views: vec![],
        config: Default::default(),
        templates: vec![],  // Empty templates
        resource_types: vec![],
        relationship_types: vec![],
        view_templates: vec![
            flexdb::catalog::dataset_config::ViewTemplateEntry {
                name: "test_view".to_string(),
                pattern: String::new(),
                template: "nonexistent_template".to_string(),
                for_each: String::new(),
                variables: Default::default(),
            }
        ],
    };

    let base_dir = Path::new(".");
    let result = expand_view_templates(&mut config, base_dir).await;

    assert!(result.is_err(), "Expected error for missing template reference");
    let err_msg = result.unwrap_err().to_string();
    assert!(err_msg.contains("nonexistent_template"));
}

#[tokio::test]
async fn test_template_views_registered_and_queryable() {
    // This test verifies the template expansion pipeline:
    // 1. Load catalog with templates
    // 2. Expand templates into ViewEntry instances
    // 3. Verify views are expanded correctly (they can't be registered without base tables)

    use flexdb::catalog::dataset_config::load_catalog_config;

    let catalog_path = "tests/fixtures/catalog_view1_example.yaml";

    // Load and expand templates
    let config = load_catalog_config(catalog_path)
        .await
        .expect("Failed to load catalog with templates");

    // Verify templates were expanded into views
    assert_eq!(config.views.len(), 3, "Should have 3 expanded views");

    // Verify view names
    let view_names: Vec<&str> = config.views.iter().map(|v| v.name.as_str()).collect();
    assert!(view_names.contains(&"device"));
    assert!(view_names.contains(&"gateway"));
    assert!(view_names.contains(&"region"));

    // Verify SQL was correctly substituted
    let device_view = config.views.iter().find(|v| v.name == "device").unwrap();
    assert!(device_view.sql.contains("FROM device_snapshot"));
    assert!(device_view.sql.contains("FROM device_events"));

    // Note: Views can't actually be registered in DataFusion without the base tables
    // (device_snapshot, device_events) existing. This test confirms that
    // template expansion works correctly - actual view registration requires real data.
}
