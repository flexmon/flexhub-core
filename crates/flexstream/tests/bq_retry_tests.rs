/// TDD tests for BQ throttle retry with exponential backoff + jitter.
///
/// Phase 1 (RED): All tests fail until implementation is complete.
/// Phase 2 (GREEN): Add is_transient_bq_error() + backoff_with_jitter() to bq_writer.rs.
///
/// Design: detect transient BQ server-side errors and retry with exponential backoff
/// instead of immediately marking the chunk as permanently failed and dropping rows.
use flexstream::sink::bq_writer::{backoff_with_jitter, is_transient_bq_error};

// ─── Test 1: Throttle error strings are detected as transient ────────────────

#[test]
fn test_is_transient_bq_error_detects_throttle() {
    // Exact string from prod logs
    let err = r#"code: 'The service is currently unavailable', message: "Request 'AppendRows' from role 'cloud-dataengine-globalrouting' throttled: Task is overloaded (memory-protection) go/tr-t.""#;
    assert!(is_transient_bq_error(err), "throttled error must be classified as transient");

    // Just the keyword
    assert!(is_transient_bq_error("throttled: some reason"), "bare 'throttled' must be transient");
}

// ─── Test 2: Unavailable error strings are detected as transient ──────────────

#[test]
fn test_is_transient_bq_error_detects_unavailable() {
    let err = "The service is currently unavailable";
    assert!(is_transient_bq_error(err), "unavailable error must be classified as transient");
}

// ─── Test 3: Permanent errors are NOT classified as transient ─────────────────

#[test]
fn test_is_transient_bq_error_rejects_permanent() {
    let schema_err = r#"code: 'Client specified an invalid argument', message: "Expect a user schema to be passed in Entity""#;
    assert!(!is_transient_bq_error(schema_err), "schema error must NOT be transient");

    let perm_err = "Permission denied on table";
    assert!(!is_transient_bq_error(perm_err), "permission error must NOT be transient");

    let schema_mismatch = "Schema mismatch: field 'x' has incompatible type";
    assert!(!is_transient_bq_error(schema_mismatch), "schema mismatch must NOT be transient");
}

// ─── Test 4: VPC-SC errors are NOT handled by this detector ──────────────────
//
// VPC-SC errors already have their own retry path in send_chunk().
// They must NOT match is_transient_bq_error() to avoid double-handling.

#[test]
fn test_is_transient_bq_error_vpc_sc_not_matched() {
    let vpc_sc = "vpcServiceControls: request prohibited by organization policy";
    assert!(!is_transient_bq_error(vpc_sc), "VPC-SC must NOT match transient detector — has its own retry path");

    let vpc_sc2 = "prohibited by organization";
    assert!(!is_transient_bq_error(vpc_sc2), "VPC-SC (prohibited) must NOT match transient detector");
}

// ─── Test 5: Backoff values are in the correct ranges ────────────────────────
//
// Base: 1s × 2^(attempt-1), capped at 8s. Jitter: +0..500ms.
// attempt=1 → 1000..1499ms
// attempt=2 → 2000..2499ms
// attempt=3 → 4000..4499ms
// attempt=4 → 8000..8499ms  (cap kicks in)
// attempt=5 → 8000..8499ms  (still capped)

#[test]
fn test_exponential_backoff_with_jitter_values() {
    // Run many samples to account for jitter randomness
    for _ in 0..50 {
        let d1 = backoff_with_jitter(1).as_millis();
        assert!((1000..1500).contains(&d1), "attempt=1 must be 1000-1499ms, got {d1}");

        let d2 = backoff_with_jitter(2).as_millis();
        assert!((2000..2500).contains(&d2), "attempt=2 must be 2000-2499ms, got {d2}");

        let d3 = backoff_with_jitter(3).as_millis();
        assert!((4000..4500).contains(&d3), "attempt=3 must be 4000-4499ms, got {d3}");

        let d4 = backoff_with_jitter(4).as_millis();
        assert!((8000..8500).contains(&d4), "attempt=4 must be 8000-8499ms (capped), got {d4}");
    }
}

// ─── Test 6: Backoff cap — attempts beyond 4 never exceed 8500ms ─────────────

#[test]
fn test_exponential_backoff_cap() {
    for attempt in [5u32, 10, 100] {
        for _ in 0..20 {
            let d = backoff_with_jitter(attempt).as_millis();
            assert!(d < 8500, "attempt={attempt} must be capped below 8500ms, got {d}");
            assert!(d >= 8000, "attempt={attempt} base must still be 8000ms, got {d}");
        }
    }
}
