//! Integration tests for catalog `include:` support.
//!
//! Verifies that a top-level catalog can reference other catalog files
//! (local, relative or absolute) and that FlexDB merges them at load time:
//!   - merge of multiple includes + parent extras
//!   - parent overrides an included dataset (name conflict)
//!   - later include wins over earlier on conflict
//!   - relative include paths resolve against the parent's directory
//!   - circular includes are detected (no hang / stack overflow)
//!   - a catalog without `include:` loads exactly as before
//!
//! These live in `tests/` (compiled against the normal lib build) rather than
//! as `#[cfg(test)]` unit tests, because the lib's test target currently has
//! unrelated pre-existing breakage in other fixtures.
//!
//! Run: cargo test --test catalog_include_test

use std::io::Write;
use std::path::Path;

use flexdb::catalog::dataset_config::{catalog_source_fingerprint, load_catalog_config};

/// Write `body` to `dir/name` (creating parent dirs) and return its path.
fn write(dir: &Path, name: &str, body: &str) -> String {
    let p = dir.join(name);
    std::fs::create_dir_all(p.parent().unwrap()).unwrap();
    std::fs::File::create(&p).unwrap().write_all(body.as_bytes()).unwrap();
    p.to_string_lossy().to_string()
}

#[tokio::test]
async fn no_include_is_backwards_compatible() {
    let tmp = tempfile::tempdir().unwrap();
    let root = write(tmp.path(), "c.yaml",
        "datasets:\n  - name: a\n    path: gs://b/a\n    format: mfb\n");
    let cfg = load_catalog_config(&root).await.unwrap();
    assert_eq!(cfg.datasets.len(), 1);
    assert_eq!(cfg.datasets[0].name, "a");
}

#[tokio::test]
async fn merges_two_includes_with_parent_extras() {
    let tmp = tempfile::tempdir().unwrap();
    write(tmp.path(), "child1.yaml",
        "datasets:\n  - name: a\n    path: gs://b/a\n    format: mfb\n");
    write(tmp.path(), "child2.yaml",
        "datasets:\n  - name: b\n    path: gs://b/b\n    format: mfb\nviews:\n  - name: v\n    sql: SELECT 1\n");
    let root = write(tmp.path(), "root.yaml",
        "include:\n  - child1.yaml\n  - child2.yaml\ndatasets:\n  - name: c\n    path: gs://b/c\n    format: mfb\n");
    let cfg = load_catalog_config(&root).await.unwrap();
    let names: Vec<_> = cfg.datasets.iter().map(|d| d.name.clone()).collect();
    assert_eq!(cfg.datasets.len(), 3, "got {:?}", names);
    assert!(names.contains(&"a".to_string()));
    assert!(names.contains(&"b".to_string()));
    assert!(names.contains(&"c".to_string()));
    assert_eq!(cfg.views.len(), 1);
    assert_eq!(cfg.views[0].name, "v");
}

#[tokio::test]
async fn parent_overrides_included_dataset() {
    let tmp = tempfile::tempdir().unwrap();
    write(tmp.path(), "child.yaml",
        "datasets:\n  - name: a\n    path: gs://child/a\n    format: mfb\n");
    let root = write(tmp.path(), "root.yaml",
        "include:\n  - child.yaml\ndatasets:\n  - name: a\n    path: gs://parent/a\n    format: gfb\n");
    let cfg = load_catalog_config(&root).await.unwrap();
    assert_eq!(cfg.datasets.len(), 1);
    assert_eq!(cfg.datasets[0].path, "gs://parent/a");
    assert_eq!(cfg.datasets[0].format, "gfb");
}

#[tokio::test]
async fn later_include_wins_on_conflict() {
    let tmp = tempfile::tempdir().unwrap();
    write(tmp.path(), "c1.yaml",
        "datasets:\n  - name: a\n    path: gs://one/a\n    format: mfb\n");
    write(tmp.path(), "c2.yaml",
        "datasets:\n  - name: a\n    path: gs://two/a\n    format: mfb\n");
    let root = write(tmp.path(), "root.yaml", "include:\n  - c1.yaml\n  - c2.yaml\n");
    let cfg = load_catalog_config(&root).await.unwrap();
    assert_eq!(cfg.datasets.len(), 1);
    assert_eq!(cfg.datasets[0].path, "gs://two/a");
}

#[tokio::test]
async fn resolves_relative_subdir_include() {
    let tmp = tempfile::tempdir().unwrap();
    write(tmp.path(), "parts/child.yaml",
        "datasets:\n  - name: a\n    path: gs://b/a\n    format: mfb\n");
    let root = write(tmp.path(), "root.yaml", "include:\n  - parts/child.yaml\n");
    let cfg = load_catalog_config(&root).await.unwrap();
    assert_eq!(cfg.datasets.len(), 1);
    assert_eq!(cfg.datasets[0].name, "a");
}

#[tokio::test]
async fn fingerprint_is_stable_and_change_sensitive() {
    let tmp = tempfile::tempdir().unwrap();
    write(tmp.path(), "child.yaml",
        "datasets:\n  - name: a\n    path: gs://b/a\n    format: mfb\n");
    let root = write(tmp.path(), "root.yaml",
        "include:\n  - child.yaml\ndatasets:\n  - name: c\n    path: gs://b/c\n    format: mfb\n");

    // Stable: same files → same fingerprint across calls.
    let fp1 = catalog_source_fingerprint(&root).await.unwrap();
    let fp2 = catalog_source_fingerprint(&root).await.unwrap();
    assert_eq!(fp1, fp2, "fingerprint must be stable for unchanged files");

    // Editing the ROOT file changes the fingerprint.
    write(tmp.path(), "root.yaml",
        "include:\n  - child.yaml\ndatasets:\n  - name: c\n    path: gs://b/c2\n    format: mfb\n");
    let fp_root = catalog_source_fingerprint(&root).await.unwrap();
    assert_ne!(fp1, fp_root, "editing the root catalog must change the fingerprint");

    // Editing an INCLUDED file changes the fingerprint (includes are tracked).
    write(tmp.path(), "child.yaml",
        "datasets:\n  - name: a\n    path: gs://b/a-NEW\n    format: mfb\n");
    let fp_child = catalog_source_fingerprint(&root).await.unwrap();
    assert_ne!(fp_root, fp_child, "editing an included catalog must change the fingerprint");
}

#[tokio::test]
async fn fingerprint_tracks_added_include() {
    let tmp = tempfile::tempdir().unwrap();
    write(tmp.path(), "child.yaml",
        "datasets:\n  - name: a\n    path: gs://b/a\n    format: mfb\n");
    let root = write(tmp.path(), "root.yaml",
        "datasets:\n  - name: c\n    path: gs://b/c\n    format: mfb\n");
    let before = catalog_source_fingerprint(&root).await.unwrap();

    // Add an include line → fingerprint must change.
    write(tmp.path(), "root.yaml",
        "include:\n  - child.yaml\ndatasets:\n  - name: c\n    path: gs://b/c\n    format: mfb\n");
    let after = catalog_source_fingerprint(&root).await.unwrap();
    assert_ne!(before, after, "adding an include must change the fingerprint");
}

#[tokio::test]
async fn detects_circular_includes() {
    let tmp = tempfile::tempdir().unwrap();
    let a = tmp.path().join("a.yaml");
    let b = tmp.path().join("b.yaml");
    std::fs::write(&a, format!("include:\n  - {}\n", b.to_string_lossy())).unwrap();
    std::fs::write(&b, format!("include:\n  - {}\n", a.to_string_lossy())).unwrap();
    let err = load_catalog_config(a.to_str().unwrap()).await
        .err().expect("circular include should error");
    assert!(err.to_string().contains("circular"), "unexpected error: {}", err);
}
