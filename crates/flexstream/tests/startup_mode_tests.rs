/// Tests for the StartupMode enum and its mapping onto the Kafka consumer config.
///
/// They verify:
///   A. Serde deserialization of StartupMode in SourceConfig
///   B. StartupMode maps to the right auto.offset.reset and the consumer config
///      builder wires it correctly
///   C. Crash-recovery guard correctly discards/keeps offsets by enum variant
///   D. All pipeline YAMLs still parse after the change

use flexstream::config::pipeline::{PipelineConfig, SourceConfig, StartupMode};
use flexstream_kafka_client::{
    build_consumer_config, KafkaConnectionConfig, KafkaConsumerConfig,
};

// ─── Helpers ─────────────────────────────────────────────────────────────────

fn minimal_source_yaml(startup_mode: &str) -> String {
    format!(
        r#"
type: kafka
env: PROD
topic_id: "abc123"
topic_name: "test.topic"
consumer_group: "test-group"
startup_mode: {startup_mode}
"#
    )
}

fn minimal_source_yaml_no_startup_mode() -> &'static str {
    r#"
type: kafka
env: PROD
topic_id: "abc123"
topic_name: "test.topic"
consumer_group: "test-group"
"#
}

// ─── Group A: Serde Deserialization ──────────────────────────────────────────

#[test]
fn test_startup_mode_deserializes_latest_offset() {
    let cfg: SourceConfig = serde_yaml::from_str(&minimal_source_yaml("latest-offset"))
        .expect("YAML should parse");
    assert_eq!(cfg.startup_mode, StartupMode::LatestOffset);
}

#[test]
fn test_startup_mode_deserializes_earliest_offset() {
    let cfg: SourceConfig = serde_yaml::from_str(&minimal_source_yaml("earliest-offset"))
        .expect("YAML should parse");
    assert_eq!(cfg.startup_mode, StartupMode::EarliestOffset);
}

#[test]
fn test_startup_mode_default_is_latest_offset() {
    let cfg: SourceConfig = serde_yaml::from_str(minimal_source_yaml_no_startup_mode())
        .expect("YAML should parse");
    assert_eq!(
        cfg.startup_mode,
        StartupMode::LatestOffset,
        "Default startup_mode must be LatestOffset"
    );
}

#[test]
fn test_startup_mode_rejects_invalid_value() {
    let result: Result<SourceConfig, _> =
        serde_yaml::from_str(&minimal_source_yaml("foobar"));
    assert!(
        result.is_err(),
        "startup_mode: foobar must be rejected by serde — only 'earliest-offset' and 'latest-offset' are valid"
    );
}

#[test]
fn test_startup_mode_rejects_resume() {
    // "resume" was a valid startup_mode string in the old String-based API.
    // After the enum refactor it must be rejected.
    let result: Result<SourceConfig, _> =
        serde_yaml::from_str(&minimal_source_yaml("resume"));
    assert!(
        result.is_err(),
        "startup_mode: resume must be rejected — use 'latest-offset' instead"
    );
}

#[test]
fn test_startup_mode_serializes_to_kebab_case() {
    let latest = serde_yaml::to_string(&StartupMode::LatestOffset).unwrap();
    assert!(
        latest.contains("latest-offset"),
        "LatestOffset should serialize as 'latest-offset', got: {latest}"
    );

    let earliest = serde_yaml::to_string(&StartupMode::EarliestOffset).unwrap();
    assert!(
        earliest.contains("earliest-offset"),
        "EarliestOffset should serialize as 'earliest-offset', got: {earliest}"
    );

    // Roundtrip
    let rt: StartupMode = serde_yaml::from_str(&latest).unwrap();
    assert_eq!(rt, StartupMode::LatestOffset);
    let rt: StartupMode = serde_yaml::from_str(&earliest).unwrap();
    assert_eq!(rt, StartupMode::EarliestOffset);
}

// ─── Group B: StartupMode → Consumer Config ──────────────────────────────────

/// Build a consumer config the way the source path does: derive
/// `auto.offset.reset` from the StartupMode, then let the shared builder wire it.
fn consumer_config_for(mode: StartupMode) -> rdkafka::config::ClientConfig {
    let conn = KafkaConnectionConfig {
        bootstrap_servers: "localhost:9092".into(),
        ..Default::default()
    };
    let consumer = KafkaConsumerConfig {
        group_id: "test-group".into(),
        auto_offset_reset: mode.auto_offset_reset().to_string(),
        ..Default::default()
    };
    build_consumer_config(&conn, &consumer)
}

#[test]
fn test_startup_mode_latest_maps_to_latest() {
    assert_eq!(StartupMode::LatestOffset.auto_offset_reset(), "latest");
}

#[test]
fn test_startup_mode_earliest_maps_to_earliest() {
    assert_eq!(StartupMode::EarliestOffset.auto_offset_reset(), "earliest");
}

#[test]
fn test_consumer_config_latest_enables_auto_commit() {
    let cfg = consumer_config_for(StartupMode::LatestOffset);
    assert_eq!(
        cfg.get("enable.auto.commit"),
        Some("true"),
        "enable.auto.commit must be 'true' for LatestOffset"
    );
}

#[test]
fn test_consumer_config_earliest_enables_auto_commit() {
    let cfg = consumer_config_for(StartupMode::EarliestOffset);
    assert_eq!(
        cfg.get("enable.auto.commit"),
        Some("true"),
        "enable.auto.commit must always be 'true'"
    );
}

#[test]
fn test_consumer_config_latest_sets_auto_offset_reset_latest() {
    let cfg = consumer_config_for(StartupMode::LatestOffset);
    assert_eq!(
        cfg.get("auto.offset.reset"),
        Some("latest"),
        "auto.offset.reset must be 'latest' for LatestOffset"
    );
}

#[test]
fn test_consumer_config_earliest_sets_auto_offset_reset_earliest() {
    let cfg = consumer_config_for(StartupMode::EarliestOffset);
    assert_eq!(
        cfg.get("auto.offset.reset"),
        Some("earliest"),
        "auto.offset.reset must be 'earliest' for EarliestOffset"
    );
}

// ─── Group C: Crash Recovery Guard ───────────────────────────────────────────
//
// The crash-safety guard logic lives in pipeline.rs where it's not easily
// unit-testable in isolation. These tests exercise the same boolean logic
// that the guard implements, to verify the enum comparison works correctly.

fn crash_guard_should_discard(startup_mode: StartupMode, shutdown_cause: Option<&str>) -> bool {
    // Mirror of pipeline.rs logic:
    //   let is_latest_mode = startup_mode == StartupMode::LatestOffset;
    //   let was_crash = shutdown_cause.is_none();
    //   if is_latest_mode && was_crash { discard }
    let is_latest_mode = startup_mode == StartupMode::LatestOffset;
    let was_crash = shutdown_cause.is_none();
    is_latest_mode && was_crash
}

#[test]
fn test_crash_checkpoint_latest_mode_discards_offsets() {
    // Crash (no shutdown_cause) + LatestOffset → discard stale offsets, start fresh
    assert!(
        crash_guard_should_discard(StartupMode::LatestOffset, None),
        "Crash + LatestOffset must discard checkpoint offsets and seek to end"
    );
}

#[test]
fn test_crash_checkpoint_earliest_mode_keeps_offsets() {
    // Crash + EarliestOffset → keep offsets (data continuity matters more)
    assert!(
        !crash_guard_should_discard(StartupMode::EarliestOffset, None),
        "Crash + EarliestOffset must keep checkpoint offsets for data continuity"
    );
}

#[test]
fn test_sigterm_checkpoint_latest_mode_keeps_offsets() {
    // Clean SIGTERM shutdown → always use checkpoint offsets regardless of mode
    assert!(
        !crash_guard_should_discard(StartupMode::LatestOffset, Some("sigterm")),
        "Clean SIGTERM + LatestOffset must use checkpoint offsets"
    );
}

#[test]
fn test_sigterm_checkpoint_earliest_mode_keeps_offsets() {
    assert!(
        !crash_guard_should_discard(StartupMode::EarliestOffset, Some("sigterm")),
        "Clean SIGTERM + EarliestOffset must use checkpoint offsets"
    );
}

// ─── Group D: Integration — all pipeline YAMLs parse ─────────────────────────

#[test]
#[ignore = "requires pipelines/ from rtdp-flexstream-pipelines alongside flexhub"]
fn test_all_pipeline_yamls_parse_with_new_config() {
    let pipeline_dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("pipelines");
    let mut parsed = 0usize;
    let mut failed: Vec<String> = Vec::new();

    for entry in std::fs::read_dir(&pipeline_dir).expect("pipelines/ dir must exist") {
        let entry = entry.unwrap();
        let path = entry.path();
        if path.extension().and_then(|e| e.to_str()) != Some("yaml") {
            continue;
        }
        let yaml = std::fs::read_to_string(&path).unwrap();
        match serde_yaml::from_str::<PipelineConfig>(&yaml) {
            Ok(_) => parsed += 1,
            Err(e) => failed.push(format!("{}: {e}", path.file_name().unwrap().to_string_lossy())),
        }
    }

    assert!(
        failed.is_empty(),
        "Pipeline YAMLs failed to parse with new StartupMode config:\n{}",
        failed.join("\n")
    );
    assert!(parsed > 0, "At least one pipeline YAML must be found and parsed");
}
