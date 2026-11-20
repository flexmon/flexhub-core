//! Integration and scenario tests for FlexStream checkpoint system.
//!
//! Tests cover the complete checkpoint lifecycle using local filesystem
//! (no GCS credentials needed). Validates:
//! - Tier 1: Boundary snapshot write + recovery
//! - Tier 2: SIGTERM snapshot with MFB window state write + recovery
//! - Checkpoint age expiry
//! - Latest pointer overwrites
//! - Planned restart zero data loss (accumulated windows survive)
//! - Crash recovery (boundary snapshot only, at most 1 window loss)
//! - LAG delta continuity across restart
//! - Cold start (no checkpoint)
//! - GCS path placeholder resolution

use std::collections::HashMap;
use std::sync::Arc;

use flexstream::config::pipeline::CheckpointConfig;
use flexstream::engine::aggregator::{
    GroupKey,
};
use flexstream::engine::window::{SharedWindowStore, WindowKey};
use flexstream::sink::gcs_writer::GcsWriter;
use flexstream::state::checkpoint::{CheckpointWriter, LatestPointer};
use flexstream::state::recovery;
use flexstream::transform::lag::LagEntry;

// ─── Test Helpers ───

/// Create a test checkpoint environment with local filesystem writer.
async fn test_env(name: &str) -> (CheckpointWriter, Arc<GcsWriter>, tempfile::TempDir) {
    let dir = tempfile::tempdir().expect("Failed to create tempdir");
    let gcs = Arc::new(
        GcsWriter::new(dir.path().to_str().unwrap())
            .await
            .expect("Failed to create local GcsWriter"),
    );
    let writer = CheckpointWriter::new(name, "", gcs.clone());
    (writer, gcs, dir)
}

/// Build a SharedWindowStore and populate it with known window state.
fn make_populated_store(
    n_aggs: usize,
    windows: &[(i64, i64, Vec<(&str, Vec<f64>)>)],
) -> Arc<SharedWindowStore> {
    let store = Arc::new(SharedWindowStore::new(0, 100, n_aggs, 30));
    for (start, end, groups) in windows {
        let wk = WindowKey::new(*start, *end);
        let state = store.get_or_create_window(wk).unwrap();
        for (key_str, values) in groups {
            let key = GroupKey::new(key_str.split('\x00').map(String::from).collect());
            state.accumulate(key, values, None);
        }
    }
    store
}

/// Build mock LAG snapshots.
fn make_lag_snapshots(entries: &[(&str, &[(&str, &[i64], i64)])]) -> HashMap<String, Vec<(String, LagEntry)>> {
    let mut map = HashMap::new();
    for (lag_key, entities) in entries {
        let vec: Vec<(String, LagEntry)> = entities
            .iter()
            .map(|(entity, values, epoch)| {
                (entity.to_string(), LagEntry {
                    values: values.to_vec(),
                    last_seen_epoch: *epoch,
                })
            })
            .collect();
        map.insert(lag_key.to_string(), vec);
    }
    map
}

/// Build mock GFB cache.
fn make_gfb_cache(entries: &[(&str, f32, f32, f32)]) -> HashMap<String, (f32, f32, f32)> {
    entries.iter().map(|(k, lon, lat, alt)| (k.to_string(), (*lon, *lat, *alt))).collect()
}

// ═══════════════════════════════════════════════════════════════
// Integration Tests — Full Checkpoint Lifecycle
// ═══════════════════════════════════════════════════════════════

#[tokio::test]
async fn test_boundary_checkpoint_write_and_recover() {
    let (mut writer, gcs, _dir) = test_env("test-boundary").await;

    let lag = make_lag_snapshots(&[
        ("octets", &[
            ("router-1", &[100, 200, 300], 1000),
            ("router-2", &[500, 600], 900),
        ]),
        ("packets", &[
            ("router-1", &[10, 20], 1000),
        ]),
    ]);
    let gfb = make_gfb_cache(&[
        ("aircraft-N123", 37.77, -122.42, 10668.0),
        ("aircraft-N456", -33.87, 151.21, 0.0),
    ]);
    let offsets = vec![(0, 12345i64), (1, 67890)];
    // Two topics sharing partition 0 (union job) must both survive.
    let topic_offsets = vec![
        ("primary".to_string(), 0, 12345i64),
        ("primary".to_string(), 1, 67890),
        ("union".to_string(), 0, 21_025_065_709),
    ];

    // Write boundary checkpoint
    writer.write_boundary_snapshot(1000, &lag, &gfb, &offsets, &topic_offsets, None)
        .await
        .expect("write_boundary_snapshot failed");

    // Recover
    let recovered = recovery::try_recover(&gcs, "", 1, None)
        .await
        .expect("try_recover failed")
        .expect("Should find checkpoint");

    // Verify tier
    assert_eq!(recovered.tier, "boundary");
    assert!(!recovered.windows_restored, "Boundary snapshot should not restore windows");

    // Verify LAG state
    assert_eq!(recovered.lag_snapshots.len(), 2);
    let octets = recovered.lag_snapshots.get("octets").unwrap();
    assert_eq!(octets.len(), 2);
    let r1 = octets.iter().find(|(k, _)| k == "router-1").unwrap();
    assert_eq!(r1.1.values, vec![100, 200, 300]);
    assert_eq!(r1.1.last_seen_epoch, 1000);

    // Verify GFB cache
    assert_eq!(recovered.gfb_cache.len(), 2);
    let n123 = recovered.gfb_cache.get("aircraft-N123").unwrap();
    assert!((n123.0 - 37.77).abs() < 0.01);

    // Verify Kafka offsets
    assert_eq!(recovered.kafka_offsets, vec![(0, 12345), (1, 67890)]);
    assert_eq!(recovered.kafka_topic_offsets, topic_offsets);
}

#[tokio::test]
async fn test_sigterm_checkpoint_write_and_recover_with_window_state() {
    let (writer, gcs, _dir) = test_env("test-sigterm").await;

    // Create window store with 2 windows, 3 groups, 2 agg columns
    let store = make_populated_store(2, &[
        (1000, 1060, vec![
            ("carrier_a", vec![100.0, 50.0]),
            ("carrier_b", vec![200.0, 75.0]),
        ]),
        (1060, 1120, vec![
            ("carrier_a", vec![300.0, 100.0]),
            ("carrier_c", vec![400.0, 125.0]),
            ("carrier_d", vec![500.0, 150.0]),
        ]),
    ]);

    let lag = make_lag_snapshots(&[("delta_bytes", &[("r1", &[999], 1060)])]);
    let gfb = make_gfb_cache(&[]);
    let offsets = vec![(0, 55555i64)];

    // Snapshot windows (non-draining)
    let window_state = store.snapshot_windows();
    assert_eq!(window_state.len(), 2);

    // Write SIGTERM checkpoint
    writer.write_sigterm_snapshot(&lag, &gfb, &offsets, &[], Some(&window_state), 1, "sigterm", "rollout_restart", None)
        .await
        .expect("write_sigterm_snapshot failed");

    // Verify windows still intact after snapshot (non-draining)
    assert_eq!(store.open_count(), 2, "Snapshot should NOT drain windows");

    // Recover into a fresh store
    let restore_store = Arc::new(SharedWindowStore::new(0, 100, 2, 30));
    let recovered = recovery::try_recover(&gcs, "", 1, Some(&restore_store))
        .await
        .expect("try_recover failed")
        .expect("Should find checkpoint");

    assert_eq!(recovered.tier, "sigterm");
    assert!(recovered.windows_restored, "SIGTERM should restore windows");
    assert_eq!(recovered.shutdown_cause.as_deref(), Some("sigterm"));
    assert_eq!(recovered.shutdown_trigger.as_deref(), Some("rollout_restart"));

    // Verify window state restored
    assert_eq!(restore_store.open_count(), 2, "Should have 2 restored windows");

    // Verify groups in each window
    let restored_windows = restore_store.snapshot_windows();
    let total_groups: usize = restored_windows.iter().map(|(_, s)| s.group_count()).sum();
    assert_eq!(total_groups, 5, "Should have 5 total groups across both windows");
}

#[tokio::test]
async fn test_checkpoint_age_expiry() {
    let (mut writer, gcs, dir) = test_env("test-age").await;

    let lag = make_lag_snapshots(&[("x", &[("e1", &[1], 100)])]);
    let gfb: HashMap<String, (f32, f32, f32)> = HashMap::new();
    let offsets = vec![(0, 1i64)];

    writer.write_boundary_snapshot(100, &lag, &gfb, &offsets, &[], None).await.unwrap();

    // Modify latest.json to have an old timestamp (3 hours ago)
    let latest_path = dir.path().join("latest.json");
    let old_ts = (chrono::Utc::now() - chrono::Duration::hours(3)).to_rfc3339();
    let latest = LatestPointer {
        meta_path: "boundary/meta-100.json".to_string(),
        timestamp: old_ts,
        tier: "boundary".to_string(),
    };
    std::fs::write(&latest_path, serde_json::to_vec(&latest).unwrap()).unwrap();

    // max_age_hours=1 → should expire
    let result = recovery::try_recover(&gcs, "", 1, None).await.unwrap();
    assert!(result.is_none(), "Checkpoint should be expired (3h > 1h max)");

    // max_age_hours=4 → should still be valid
    let result = recovery::try_recover(&gcs, "", 4, None).await.unwrap();
    assert!(result.is_some(), "Checkpoint should be valid (3h < 4h max)");
}

#[tokio::test]
async fn test_latest_pointer_overwrites() {
    let (mut writer, gcs, _dir) = test_env("test-overwrite").await;

    let lag = make_lag_snapshots(&[("x", &[("e1", &[100], 1000)])]);
    let gfb: HashMap<String, (f32, f32, f32)> = HashMap::new();

    // Write boundary at epoch 1000
    writer.write_boundary_snapshot(1000, &lag, &gfb, &[(0, 100)], &[], None).await.unwrap();

    // Write boundary at epoch 2000 with different LAG values
    let lag2 = make_lag_snapshots(&[("x", &[("e1", &[200], 2000)])]);
    writer.write_boundary_snapshot(2000, &lag2, &gfb, &[(0, 200)], &[], None).await.unwrap();

    // Recover should get the LATEST (epoch 2000)
    let recovered = recovery::try_recover(&gcs, "", 1, None).await.unwrap().unwrap();
    let entries = recovered.lag_snapshots.get("x").unwrap();
    let e1 = entries.iter().find(|(k, _)| k == "e1").unwrap();
    assert_eq!(e1.1.values, vec![200], "Should recover latest checkpoint, not oldest");
    assert_eq!(recovered.kafka_offsets, vec![(0, 200)]);
}

// ═══════════════════════════════════════════════════════════════
// Scenario Tests — Failure Mode Validation
// ═══════════════════════════════════════════════════════════════

#[tokio::test]
async fn test_scenario_a_planned_restart_zero_data_loss() {
    // Simulates: SIGTERM → checkpoint → restart → resume accumulation
    let (writer, gcs, _dir) = test_env("test-restart").await;

    // Phase 1: Accumulate 6 records across 2 groups in a 60s hop window
    let store = make_populated_store(2, &[
        (1000, 1060, vec![
            ("group_x", vec![10.0, 1.0]), // sum=10, sum=1
            ("group_y", vec![20.0, 2.0]), // sum=20, sum=2
        ]),
    ]);

    // Accumulate more records into same window
    {
        let wk = WindowKey::new(1000, 1060);
        let state = store.get_or_create_window(wk).unwrap();
        state.accumulate(GroupKey::new(vec!["group_x".into()]), &[30.0, 3.0], None);
        state.accumulate(GroupKey::new(vec!["group_x".into()]), &[40.0, 4.0], None);
        state.accumulate(GroupKey::new(vec!["group_y".into()]), &[50.0, 5.0], None);
        state.accumulate(GroupKey::new(vec!["group_y".into()]), &[60.0, 6.0], None);
    }

    // Verify pre-checkpoint accumulator state
    {
        let snapshot = store.snapshot_windows();
        let (_, state) = &snapshot[0];
        let group_x = state.groups.iter().find(|e| e.key().compact_str().contains("group_x")).unwrap();
        // group_x: 10 + 30 + 40 = 80 (sum of first agg column)
        assert_eq!(group_x.value().columns[0].sum, 80.0);
    }

    // Phase 2: SIGTERM → write checkpoint
    let lag = make_lag_snapshots(&[("delta", &[("r1", &[500], 1000)])]);
    let gfb: HashMap<String, (f32, f32, f32)> = HashMap::new();
    let window_state = store.snapshot_windows();
    writer.write_sigterm_snapshot(&lag, &gfb, &[(0, 999)], &[], Some(&window_state), 1, "sigterm", "gke_maintenance", None).await.unwrap();

    // Phase 3: Simulate restart — create fresh store, recover
    let restore_store = Arc::new(SharedWindowStore::new(0, 100, 2, 30));
    let recovered = recovery::try_recover(&gcs, "", 1, Some(&restore_store)).await.unwrap().unwrap();
    assert!(recovered.windows_restored);

    // Phase 4: Resume accumulation — add MORE records to restored window
    {
        let wk = WindowKey::new(1000, 1060);
        let state = restore_store.get_or_create_window(wk).unwrap();
        state.accumulate(GroupKey::new(vec!["group_x".into()]), &[100.0, 10.0], None);
        state.accumulate(GroupKey::new(vec!["group_y".into()]), &[200.0, 20.0], None);
    }

    // Phase 5: Verify — accumulators should contain BOTH pre- and post-restart records
    let final_snapshot = restore_store.snapshot_windows();
    let (_, final_state) = &final_snapshot[0];

    let group_x = final_state.groups.iter()
        .find(|e| e.key().compact_str().contains("group_x"))
        .expect("group_x should exist after recovery");
    // group_x sum: 80.0 (restored) + 100.0 (new) = 180.0
    assert!(
        (group_x.value().columns[0].sum - 180.0).abs() < 0.001,
        "group_x sum should be 180 (80 restored + 100 new), got {}",
        group_x.value().columns[0].sum
    );

    let group_y = final_state.groups.iter()
        .find(|e| e.key().compact_str().contains("group_y"))
        .expect("group_y should exist after recovery");
    // group_y sum: 130.0 (20+50+60 restored) + 200.0 (new) = 330.0
    assert!(
        (group_y.value().columns[0].sum - 330.0).abs() < 0.001,
        "group_y sum should be 330 (130 restored + 200 new), got {}",
        group_y.value().columns[0].sum
    );
}

#[tokio::test]
async fn test_scenario_b_crash_recovery_boundary_only() {
    // Simulates: crash happens AFTER a boundary snapshot but BEFORE SIGTERM
    let (mut writer, gcs, _dir) = test_env("test-crash").await;

    // Phase 1: Write boundary checkpoint at window flush (T=1000)
    let lag = make_lag_snapshots(&[("octets", &[
        ("router-1", &[100], 1000),
        ("router-2", &[200], 1000),
    ])]);
    let gfb = make_gfb_cache(&[("aircraft-1", 10.0, 20.0, 30.0)]);
    writer.write_boundary_snapshot(1000, &lag, &gfb, &[(0, 5000)], &[], None).await.unwrap();

    // Phase 2: More records arrive (window T=1060→1120) — then CRASH (no checkpoint)
    // This state is lost by design (Tier 1 only covers up to last boundary)

    // Phase 3: Restart — recover from boundary snapshot
    let recovered = recovery::try_recover(&gcs, "", 1, None).await.unwrap().unwrap();

    assert_eq!(recovered.tier, "boundary");
    assert!(!recovered.windows_restored, "Boundary checkpoint should NOT restore windows");

    // LAG state recovered from T=1000
    let octets = recovered.lag_snapshots.get("octets").unwrap();
    assert_eq!(octets.len(), 2);
    let r1 = octets.iter().find(|(k, _)| k == "router-1").unwrap();
    assert_eq!(r1.1.values, vec![100]);

    // GFB cache recovered
    assert_eq!(recovered.gfb_cache.len(), 1);

    // Kafka offset recovered → consumer can seek to resume
    assert_eq!(recovered.kafka_offsets, vec![(0, 5000)]);
}

#[tokio::test]
async fn test_scenario_c_lag_delta_continuity() {
    // THE most critical correctness test:
    // Proves that LAG baselines survive restart, producing correct deltas.
    let (mut writer, gcs, _dir) = test_env("test-lag-continuity").await;

    // Phase 1: Entity "router-1" has counter=1000 at T=1
    // LAG state stores last_value=1000
    let lag = make_lag_snapshots(&[("octet_counter", &[
        ("router-1", &[1000], 100),
    ])]);
    let gfb: HashMap<String, (f32, f32, f32)> = HashMap::new();
    writer.write_boundary_snapshot(100, &lag, &gfb, &[(0, 500)], &[], None).await.unwrap();

    // Phase 2: Restart (crash or planned — doesn't matter for LAG)
    let recovered = recovery::try_recover(&gcs, "", 1, None).await.unwrap().unwrap();

    // Phase 3: Next record arrives: router-1 counter=1500
    // Correct delta = 1500 - 1000 = 500
    // WITHOUT checkpoint: delta would be 1500 (no baseline → wrong!)
    let entries = recovered.lag_snapshots.get("octet_counter").unwrap();
    let r1 = entries.iter().find(|(k, _)| k == "router-1").unwrap();
    let last_value = r1.1.values[0]; // restored baseline

    let new_counter = 1500i64;
    let delta = new_counter - last_value;

    assert_eq!(delta, 500, "Delta should be 500 (1500 - 1000 restored baseline), not {}", delta);
    assert_ne!(delta, new_counter, "Delta should NOT equal raw counter (that means baseline was lost)");
}

#[tokio::test]
async fn test_scenario_d_cold_start_no_checkpoint() {
    let dir = tempfile::tempdir().unwrap();
    let gcs = Arc::new(GcsWriter::new(dir.path().to_str().unwrap()).await.unwrap());

    // No checkpoint written — should return None
    let result = recovery::try_recover(&gcs, "", 1, None).await.unwrap();
    assert!(result.is_none(), "Cold start should return None");
}

// ═══════════════════════════════════════════════════════════════
// Config Tests
// ═══════════════════════════════════════════════════════════════

#[test]
fn test_gcs_path_placeholder_resolution() {
    let cfg = CheckpointConfig {
        enabled: true,
        gcs_path: "gs://ckpt-{pipeline}/state".to_string(),
        max_age_hours: 1,
        boundary_snapshots: true,
        window_state: true,
    };
    assert_eq!(
        cfg.resolved_gcs_path("ipfix-metrics"),
        "gs://ckpt-ipfix-metrics/state"
    );
    assert_eq!(
        cfg.resolved_gcs_path("ndr-events"),
        "gs://ckpt-ndr-events/state"
    );
}

#[test]
fn test_gcs_path_no_placeholder() {
    let cfg = CheckpointConfig {
        enabled: true,
        gcs_path: "gs://shared-checkpoint-bucket/all".to_string(),
        max_age_hours: 2,
        boundary_snapshots: true,
        window_state: false,
    };
    assert_eq!(
        cfg.resolved_gcs_path("any-pipeline"),
        "gs://shared-checkpoint-bucket/all",
        "Without placeholder, path should be unchanged"
    );
}

#[test]
fn test_checkpoint_config_yaml_deserialization() {
    let yaml = r#"
enabled: true
gcs_path: "gs://my-bucket/{pipeline}/checkpoints"
max_age_hours: 2
boundary_snapshots: true
window_state: true
"#;
    let cfg: CheckpointConfig = serde_yaml::from_str(yaml).expect("YAML parse failed");
    assert!(cfg.enabled);
    assert_eq!(cfg.gcs_path, "gs://my-bucket/{pipeline}/checkpoints");
    assert_eq!(cfg.max_age_hours, 2);
    assert!(cfg.boundary_snapshots);
    assert!(cfg.window_state);
}

#[test]
fn test_checkpoint_config_yaml_defaults() {
    // Minimal config — only required field is gcs_path
    let yaml = r#"
gcs_path: "gs://bucket/path"
"#;
    let cfg: CheckpointConfig = serde_yaml::from_str(yaml).expect("YAML parse failed");
    assert!(cfg.enabled, "enabled should default to true");
    assert_eq!(cfg.max_age_hours, 1, "max_age_hours should default to 1");
    assert!(cfg.boundary_snapshots, "boundary_snapshots should default to true");
    assert!(cfg.window_state, "window_state should default to true");
}
