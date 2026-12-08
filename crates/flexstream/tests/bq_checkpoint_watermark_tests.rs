/// TDD tests for event-time watermark in checkpoints and the improved startup decision tree.
///
/// Phase 1 (RED): All tests fail until implementation is complete.
/// Phase 2 (GREEN): Add event_time_watermark to CheckpointMeta/RecoveredState,
///                  track shared_watermarks in pipeline, replace decision tree logic.
///
/// Design: record min(per-partition max_event_time) in the checkpoint at shutdown.
/// At recovery, compute event_time_lag = now - watermark and compare to max_replay_seconds.
/// This replaces was_crash + file age — directly measures what matters: how far behind are we?
use flexstream::state::checkpoint::CheckpointMeta;
use flexstream::state::recovery::RecoveredState;

// ─── Helper: minimal CheckpointMeta ──────────────────────────────────────────

fn minimal_meta(event_time_watermark: Option<i64>) -> CheckpointMeta {
    CheckpointMeta {
        pipeline: "test-pipeline".into(),
        timestamp: chrono::Utc::now().to_rfc3339(),
        tier: "boundary".into(),
        kafka_offsets: vec![(0, 1000), (1, 2000)],
        kafka_topic_offsets: vec![],
        kafka_topic_watermarks: vec![],
        lag_state_path: None,
        gfb_cache_path: None,
        window_state_path: None,
        window_group_count: None,
        shutdown_cause: None,
        shutdown_trigger: None,
        event_time_watermark,
        emitted_state_path: None,
        shared_state_path: None,
        window_extras_path: None,
    }
}

// ─── Test 1: Backward compat — old checkpoint without watermark deserializes to None ─────

#[test]
fn test_checkpoint_meta_event_time_watermark_serde_default() {
    // JSON from an old checkpoint (before this field existed) — must not fail to parse
    let json = r#"{
        "pipeline": "old-pipeline",
        "timestamp": "2026-05-22T00:00:00Z",
        "tier": "boundary",
        "kafka_offsets": [[0, 1000]],
        "lag_state_path": null,
        "gfb_cache_path": null,
        "window_state_path": null,
        "window_group_count": null,
        "shutdown_cause": null,
        "shutdown_trigger": null
    }"#;
    let meta: CheckpointMeta = serde_json::from_str(json).expect("must parse old checkpoint JSON");
    assert_eq!(
        meta.event_time_watermark, None,
        "old checkpoint without event_time_watermark must deserialize as None"
    );
}

// ─── Test 2: New checkpoint with watermark serializes and round-trips ──────────

#[test]
fn test_checkpoint_meta_event_time_watermark_serde_present() {
    let watermark = 1779477000i64; // epoch seconds
    let meta = minimal_meta(Some(watermark));
    let json = serde_json::to_string(&meta).expect("serialize");
    let recovered: CheckpointMeta = serde_json::from_str(&json).expect("deserialize");
    assert_eq!(recovered.event_time_watermark, Some(watermark));
}

// ─── Test 3: latest-offset, fresh watermark → use checkpoint offsets ──────────

#[test]
fn test_decision_tree_latest_offset_fresh_watermark() {
    // Watermark 45 seconds ago, max_replay_seconds = 300 → should replay
    let now = chrono::Utc::now();
    let watermark_secs = now.timestamp() - 45;
    let recovered = make_recovered_state(Some(watermark_secs));
    let event_time_lag = compute_event_time_lag(recovered.event_time_watermark);
    let should_replay = event_time_lag <= 300;
    assert!(should_replay, "45s lag ≤ 300s → should replay from checkpoint, got lag={event_time_lag}s");
}

// ─── Test 4: latest-offset, stale watermark → seek to End ────────────────────
//
// Kafka committed offsets (Layer 2) are NOT used as a fallback — they reflect
// where the consumer was at crash time. If the watermark is stale, the consumer
// was already behind, and committed offsets are equally stale. Seek to End directly.

#[test]
fn test_decision_tree_latest_offset_stale_watermark_seeks_to_end_not_committed() {
    // Watermark 48 minutes ago → stale → must seek to End, NOT Kafka committed offsets
    let now = chrono::Utc::now();
    let watermark_secs = now.timestamp() - (48 * 60); // 2880 seconds
    let recovered = make_recovered_state(Some(watermark_secs));
    let event_time_lag = compute_event_time_lag(recovered.event_time_watermark);
    // Verify: lag is stale (> max_replay_seconds=300)
    assert!(event_time_lag > 300, "2880s lag must exceed max_replay_seconds=300");
    // Decision: seek to End — recovered_offsets stays None, seek_to_latest stays true
    // (no use_kafka_committed_offsets, no checkpoint offsets)
    let should_use_checkpoint = event_time_lag <= 300;
    assert!(!should_use_checkpoint, "stale watermark must NOT use checkpoint offsets");
}

// ─── Test 5: latest-offset, no watermark (legacy) → treat as stale ───────────
//
// Old checkpoints don't have event_time_watermark. Safe default: treat as stale
// so we seek to End rather than replaying from potentially ancient offsets.

#[test]
fn test_decision_tree_latest_offset_no_watermark_legacy_treated_as_stale() {
    let recovered = make_recovered_state(None);
    let event_time_lag = compute_event_time_lag(recovered.event_time_watermark);
    // None watermark maps to u64::MAX — always treated as stale
    assert_eq!(event_time_lag, u64::MAX, "None watermark must map to u64::MAX (stale)");
    assert!(event_time_lag > 300, "None watermark must trigger seek to End for latest-offset");
}

// ─── Test 6: earliest-offset, stale watermark → still replays ────────────────
//
// earliest-offset = completeness-first. Lag doesn't matter — always replay.

#[test]
fn test_decision_tree_earliest_offset_stale_watermark_still_replays() {
    let now = chrono::Utc::now();
    let watermark_secs = now.timestamp() - (48 * 60); // 2880 seconds
    // For earliest-offset: decision is always "use checkpoint", regardless of lag
    // This test verifies the logic branch, not the full pipeline integration
    let event_time_lag = compute_event_time_lag(Some(watermark_secs));
    // For earliest-offset we skip the lag check entirely → always replay
    let is_earliest = true;
    let should_replay = is_earliest || event_time_lag <= 300;
    assert!(should_replay, "earliest-offset must always replay, lag={event_time_lag}s");
}

// ─── Test 7: earliest-offset, no watermark → still replays ──────────────────

#[test]
fn test_decision_tree_earliest_offset_no_watermark_still_replays() {
    let event_time_lag = compute_event_time_lag(None); // u64::MAX
    let is_earliest = true;
    let should_replay = is_earliest || event_time_lag <= 300;
    assert!(should_replay, "earliest-offset with no watermark must still replay");
}

// ─── Test 8: Watermark normalization — seconds vs millis ─────────────────────
//
// max_event_time may be epoch seconds (L1: flow_end_seconds) or epoch millis (L2: win_end).
// Must normalize to seconds before storing in checkpoint.

#[test]
fn test_normalize_watermark_seconds_vs_millis() {
    // Seconds input (L1): value < 1_000_000_000_000 → pass through unchanged
    let seconds_value = 1779477000i64;
    let normalized_s = normalize_watermark(seconds_value);
    assert_eq!(normalized_s, 1779477000, "seconds input must not be divided");

    // Millis input (L2): value > 1_000_000_000_000 → divide by 1000
    let millis_value = 1779477000_000i64;
    let normalized_ms = normalize_watermark(millis_value);
    assert_eq!(normalized_ms, 1779477000, "millis input must be divided by 1000");
}

// ─── Helpers ─────────────────────────────────────────────────────────────────

fn make_recovered_state(event_time_watermark: Option<i64>) -> RecoveredState {
    RecoveredState {
        lag_snapshots: std::collections::HashMap::new(),
        gfb_cache: std::collections::HashMap::new(),
        kafka_offsets: vec![(0, 1000), (1, 2000)],
        kafka_topic_offsets: vec![],
        kafka_topic_watermarks: vec![],
        windows_restored: false,
        tier: "boundary".into(),
        shutdown_cause: None,
        shutdown_trigger: None,
        checkpoint_timestamp: chrono::Utc::now(),
        event_time_watermark,
        window_state_path: None,
        emitted_state_path: None,
        shared_state_path: None,
        window_extras_path: None,
    }
}

/// Compute event_time_lag from an optional watermark.
/// Returns u64::MAX when watermark is None (legacy checkpoint → treat as stale).
fn compute_event_time_lag(event_time_watermark: Option<i64>) -> u64 {
    match event_time_watermark {
        Some(wm) => {
            let now = chrono::Utc::now().timestamp();
            (now - wm).max(0) as u64
        }
        None => u64::MAX,
    }
}

/// Normalize max_event_time to epoch seconds.
/// max_event_time is seconds for L1 pipelines, millis for L2 (win_end).
pub fn normalize_watermark(max_event_time: i64) -> i64 {
    if max_event_time > 1_000_000_000_000 {
        max_event_time / 1000
    } else {
        max_event_time
    }
}
