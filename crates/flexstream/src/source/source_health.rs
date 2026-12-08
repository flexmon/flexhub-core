//! Per-source consumer health for the `/healthz` stuck check (CPENG-1372).
//!
//! On 2026-11-22 two prod consumers stopped receiving messages while their
//! topics kept advancing. The pods stayed Running for ~25 h because nothing
//! looked at consumer progress per source: the old job-wide check read a
//! timestamp nothing ever wrote. Every Kafka consumer now owns a
//! [`SourceHealth`]; `/healthz` fails when any of them is stuck so Kubernetes
//! restarts the pod.
//!
//! A source is **stuck** when one of these holds:
//! - its consumer task exited or hit a fatal librdkafka error;
//! - it has had no partitions assigned for longer than the threshold;
//! - it is assigned, not blocked on backpressure, has received nothing for
//!   longer than the threshold, **and** the broker reports unread messages
//!   for it (`fetch_watermarks` high watermark > consumer position);
//! - it is idle and the broker query itself has been failing for longer than
//!   the threshold. librdkafka 2.12+ can drop every known broker and stop
//!   re-bootstrapping after a Metadata response that lists no brokers
//!   (confluentinc/librdkafka#5301, unfixed as of 2.16.0); the consumer then
//!   sits idle with no errors until the process restarts.
//!
//! The unread check asks the broker directly (ListOffsets). librdkafka's
//! statistics are not used for this: their `hi_offset` comes from the
//! consumer's own fetch responses, so it freezes in exactly the stall we want
//! to detect and a stalled source would look like a quiet topic.
//!
//! Healthy, busy sources pay nothing extra: progress is stamped once per flush
//! tick, and the broker is only queried for a source that has been idle for
//! [`UNREAD_CHECK_AFTER_IDLE_SECS`], at most every [`UNREAD_CHECK_INTERVAL_SECS`].

use std::sync::atomic::{AtomicI64, AtomicU8, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

/// Default seconds without progress before a source counts as stuck. A
/// liveness restart lands about threshold + 70-80 s after the last message
/// (unread check ≤ 5 s, 3 failed probes × 15 s, container restart and
/// checkpoint load ~20-30 s). That must stay below the default
/// `max_replay_seconds` (300) so the restart replays from the checkpoint
/// instead of seeking to End: 180 → ~255 s. (240 → ~315 s would seek to End and leave a gap.)
pub const DEFAULT_STUCK_THRESHOLD_SECS: i64 = 180;
/// Start asking the broker for unread messages after this much idle time.
pub const UNREAD_CHECK_AFTER_IDLE_SECS: i64 = 60;
/// Minimum seconds between broker queries for one idle source.
pub const UNREAD_CHECK_INTERVAL_SECS: i64 = 60;
/// An unread count older than this is ignored (treated as unknown).
pub const UNREAD_MAX_AGE_SECS: i64 = 180;

const STATE_RUNNING: u8 = 0;
const STATE_EXITED: u8 = 1;
const STATE_FATAL: u8 = 2;
const STATE_FINISHED: u8 = 3;

/// Whether a stuck source fails `/healthz`. `STUCK_THRESHOLD_SECS=0` turns the
/// restart off (an operator escape for a job that restarts in a loop); the
/// `flexstream_source_*` gauges keep reporting with the default threshold.
pub fn liveness_enabled() -> bool {
    liveness_enabled_from(std::env::var("STUCK_THRESHOLD_SECS").ok().as_deref())
}

fn liveness_enabled_from(v: Option<&str>) -> bool {
    !matches!(v.map(str::trim), Some("0"))
}

/// Stuck threshold from `STUCK_THRESHOLD_SECS`, default [`DEFAULT_STUCK_THRESHOLD_SECS`].
/// `0` (liveness off) and invalid values use the default, so the gauges still work.
pub fn stuck_threshold_secs() -> i64 {
    std::env::var("STUCK_THRESHOLD_SECS")
        .ok()
        .and_then(|v| v.parse::<i64>().ok())
        .filter(|v| *v > 0)
        .unwrap_or(DEFAULT_STUCK_THRESHOLD_SECS)
}

pub fn now_secs() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

/// Lifecycle state of a source's consumer task.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SourceState {
    Running,
    /// The consumer loop ended (stream ended, channel closed, error).
    Exited(String),
    /// librdkafka reported a fatal error (e.g. FencedInstanceId); the consumer is unusable.
    Fatal(String),
    /// All partitions reached their stop offset (bounded backfill, CPENG-1375).
    Finished,
}

/// Progress and state of one Kafka source. Shared between the consumer task
/// (writer) and the health server (reader); all fields are lock-free except
/// the exit reason, which is written once.
pub struct SourceHealth {
    /// Metric label: "0" for the primary, "1".. for union sources, "join:<alias>" for join sources.
    pub source_label: String,
    pub topic: String,
    started_at: AtomicI64,
    /// Last time the consumer received at least one message (0 = never).
    last_message_at: AtomicI64,
    /// Non-zero while the consumer is blocked sending into a full channel.
    blocked_since: AtomicI64,
    assigned_partitions: AtomicI64,
    /// When the assignment last became empty (0 while assigned).
    unassigned_since: AtomicI64,
    /// Sum over assigned partitions of (high watermark - position); -1 = unknown.
    unread_messages: AtomicI64,
    unread_checked_at: AtomicI64,
    /// When the broker unread query started failing (0 = last query succeeded).
    unread_failing_since: AtomicI64,
    state: AtomicU8,
    reason: Mutex<String>,
}

impl SourceHealth {
    pub fn new(source_label: impl Into<String>, topic: impl Into<String>) -> Self {
        let now = now_secs();
        Self {
            source_label: source_label.into(),
            topic: topic.into(),
            started_at: AtomicI64::new(now),
            last_message_at: AtomicI64::new(0),
            blocked_since: AtomicI64::new(0),
            assigned_partitions: AtomicI64::new(0),
            unassigned_since: AtomicI64::new(now),
            unread_messages: AtomicI64::new(-1),
            unread_checked_at: AtomicI64::new(0),
            unread_failing_since: AtomicI64::new(0),
            state: AtomicU8::new(STATE_RUNNING),
            reason: Mutex::new(String::new()),
        }
    }

    pub fn record_messages(&self, now: i64) {
        self.last_message_at.store(now, Ordering::Relaxed);
    }

    pub fn send_blocked(&self, now: i64) {
        self.blocked_since.store(now, Ordering::Relaxed);
    }

    pub fn send_unblocked(&self) {
        self.blocked_since.store(0, Ordering::Relaxed);
    }

    pub fn set_assignment(&self, partitions: usize, now: i64) {
        let prev = self.assigned_partitions.swap(partitions as i64, Ordering::Relaxed);
        if partitions == 0 {
            if prev != 0 || self.unassigned_since.load(Ordering::Relaxed) == 0 {
                self.unassigned_since.store(now, Ordering::Relaxed);
            }
        } else {
            self.unassigned_since.store(0, Ordering::Relaxed);
        }
    }

    pub fn set_unread(&self, unread: i64, now: i64) {
        self.unread_messages.store(unread, Ordering::Relaxed);
        self.unread_checked_at.store(now, Ordering::Relaxed);
        self.unread_failing_since.store(0, Ordering::Relaxed);
    }

    /// The broker query failed for every partition it was attempted on.
    pub fn set_unread_failed(&self, now: i64) {
        self.unread_messages.store(-1, Ordering::Relaxed);
        self.unread_checked_at.store(now, Ordering::Relaxed);
        let _ = self.unread_failing_since.compare_exchange(0, now, Ordering::Relaxed, Ordering::Relaxed);
    }

    /// Seconds since the last message (or since start if none yet).
    pub fn idle_secs(&self, now: i64) -> i64 {
        let last = self.last_message_at.load(Ordering::Relaxed)
            .max(self.started_at.load(Ordering::Relaxed));
        (now - last).max(0)
    }

    /// Whether the consumer should query the broker for unread messages now.
    pub fn unread_check_due(&self, now: i64) -> bool {
        self.idle_secs(now) >= UNREAD_CHECK_AFTER_IDLE_SECS
            && now - self.unread_checked_at.load(Ordering::Relaxed) >= UNREAD_CHECK_INTERVAL_SECS
    }

    pub fn mark_exited(&self, reason: impl Into<String>) {
        self.set_terminal(STATE_EXITED, reason.into());
    }

    pub fn mark_fatal(&self, reason: impl Into<String>) {
        self.set_terminal(STATE_FATAL, reason.into());
    }

    pub fn mark_finished(&self) {
        self.state.store(STATE_FINISHED, Ordering::Relaxed);
    }

    fn set_terminal(&self, state: u8, reason: String) {
        // Keep the first terminal state: a fatal error is followed by the loop exiting.
        if self.state.compare_exchange(STATE_RUNNING, state, Ordering::Relaxed, Ordering::Relaxed).is_ok() {
            if let Ok(mut r) = self.reason.lock() {
                *r = reason;
            }
        }
    }

    pub fn snapshot(&self, now: i64) -> HealthSnapshot {
        let reason = self.reason.lock().map(|r| r.clone()).unwrap_or_default();
        let state = match self.state.load(Ordering::Relaxed) {
            STATE_EXITED => SourceState::Exited(reason),
            STATE_FATAL => SourceState::Fatal(reason),
            STATE_FINISHED => SourceState::Finished,
            _ => SourceState::Running,
        };
        let unassigned_since = self.unassigned_since.load(Ordering::Relaxed);
        let checked_at = self.unread_checked_at.load(Ordering::Relaxed);
        let unread = self.unread_messages.load(Ordering::Relaxed);
        let failing_since = self.unread_failing_since.load(Ordering::Relaxed);
        HealthSnapshot {
            state,
            idle_secs: self.idle_secs(now),
            blocked: self.blocked_since.load(Ordering::Relaxed) != 0,
            assigned_partitions: self.assigned_partitions.load(Ordering::Relaxed),
            unassigned_secs: if unassigned_since == 0 { 0 } else { (now - unassigned_since).max(0) },
            unread_messages: if checked_at > 0 && now - checked_at <= UNREAD_MAX_AGE_SECS { unread } else { -1 },
            broker_failing_secs: if failing_since == 0 { 0 } else { (now - failing_since).max(0) },
        }
    }
}

/// Point-in-time view of a [`SourceHealth`], evaluated by [`stuck_reason`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HealthSnapshot {
    pub state: SourceState,
    pub idle_secs: i64,
    pub blocked: bool,
    pub assigned_partitions: i64,
    pub unassigned_secs: i64,
    /// -1 = unknown or stale.
    pub unread_messages: i64,
    /// Seconds the broker unread query has been failing (0 = last one succeeded).
    pub broker_failing_secs: i64,
}

/// Returns why the source is stuck, or `None` if it is healthy.
pub fn stuck_reason(s: &HealthSnapshot, threshold_secs: i64) -> Option<String> {
    match &s.state {
        SourceState::Exited(r) => return Some(format!("consumer exited: {r}")),
        SourceState::Fatal(r) => return Some(format!("fatal Kafka error: {r}")),
        SourceState::Finished => return None,
        SourceState::Running => {}
    }
    if s.blocked {
        // Backpressure: the pipeline is slow, the consumer is not stalled.
        return None;
    }
    if s.assigned_partitions == 0 {
        return if s.unassigned_secs > threshold_secs {
            Some(format!("no partitions assigned for {}s", s.unassigned_secs))
        } else {
            None
        };
    }
    if s.idle_secs > threshold_secs && s.unread_messages > 0 {
        return Some(format!(
            "no messages for {}s while the broker has {} unread",
            s.idle_secs, s.unread_messages
        ));
    }
    if s.idle_secs > threshold_secs && s.broker_failing_secs > threshold_secs {
        return Some(format!(
            "no messages for {}s and the broker unread query has failed for {}s (broker unreachable)",
            s.idle_secs, s.broker_failing_secs
        ));
    }
    None
}

/// All sources of the pipeline, read by `/healthz` and `/metrics`.
#[derive(Default)]
pub struct SourceHealthRegistry {
    sources: Mutex<Vec<Arc<SourceHealth>>>,
}

impl SourceHealthRegistry {
    pub fn register(&self, source_label: impl Into<String>, topic: impl Into<String>) -> Arc<SourceHealth> {
        let h = Arc::new(SourceHealth::new(source_label, topic));
        if let Ok(mut v) = self.sources.lock() {
            v.push(h.clone());
        }
        h
    }

    pub fn all(&self) -> Vec<Arc<SourceHealth>> {
        self.sources.lock().map(|v| v.clone()).unwrap_or_default()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn snap() -> HealthSnapshot {
        HealthSnapshot {
            state: SourceState::Running,
            idle_secs: 0,
            blocked: false,
            assigned_partitions: 1,
            unassigned_secs: 0,
            unread_messages: -1,
            broker_failing_secs: 0,
        }
    }

    #[test]
    fn busy_source_is_healthy() {
        assert_eq!(stuck_reason(&snap(), 240), None);
    }

    #[test]
    fn idle_with_unread_is_stuck() {
        let s = HealthSnapshot { idle_secs: 300, unread_messages: 5_000, ..snap() };
        assert!(stuck_reason(&s, 240).unwrap().contains("unread"));
    }

    #[test]
    fn idle_quiet_topic_is_healthy() {
        let s = HealthSnapshot { idle_secs: 3_600, unread_messages: 0, ..snap() };
        assert_eq!(stuck_reason(&s, 240), None);
    }

    #[test]
    fn idle_with_unknown_unread_is_healthy() {
        let s = HealthSnapshot { idle_secs: 3_600, unread_messages: -1, ..snap() };
        assert_eq!(stuck_reason(&s, 240), None);
    }

    #[test]
    fn idle_with_broker_unreachable_is_stuck() {
        // librdkafka#5301: brokers decommissioned, every query fails.
        let s = HealthSnapshot { idle_secs: 300, broker_failing_secs: 250, ..snap() };
        assert!(stuck_reason(&s, 240).unwrap().contains("unreachable"));
        let s = HealthSnapshot { idle_secs: 300, broker_failing_secs: 100, ..snap() };
        assert_eq!(stuck_reason(&s, 240), None);
    }

    #[test]
    fn broker_failure_clears_on_success() {
        let h = SourceHealth::new("0", "t");
        let now = now_secs();
        h.set_unread_failed(now - 300);
        h.set_unread_failed(now - 60);
        assert_eq!(h.snapshot(now).broker_failing_secs, 300);
        h.set_unread(0, now);
        assert_eq!(h.snapshot(now).broker_failing_secs, 0);
    }

    #[test]
    fn idle_below_threshold_is_healthy() {
        let s = HealthSnapshot { idle_secs: 200, unread_messages: 5_000, ..snap() };
        assert_eq!(stuck_reason(&s, 240), None);
    }

    #[test]
    fn backpressure_is_healthy() {
        let s = HealthSnapshot { idle_secs: 900, unread_messages: 1_000_000, blocked: true, ..snap() };
        assert_eq!(stuck_reason(&s, 240), None);
    }

    #[test]
    fn unassigned_too_long_is_stuck() {
        let s = HealthSnapshot { assigned_partitions: 0, unassigned_secs: 300, ..snap() };
        assert!(stuck_reason(&s, 240).unwrap().contains("no partitions"));
        let s = HealthSnapshot { assigned_partitions: 0, unassigned_secs: 100, ..snap() };
        assert_eq!(stuck_reason(&s, 240), None);
    }

    #[test]
    fn exited_and_fatal_are_stuck_finished_is_healthy() {
        let s = HealthSnapshot { state: SourceState::Exited("stream ended".into()), ..snap() };
        assert!(stuck_reason(&s, 240).unwrap().contains("exited"));
        let s = HealthSnapshot { state: SourceState::Fatal("fenced".into()), ..snap() };
        assert!(stuck_reason(&s, 240).unwrap().contains("fatal"));
        let s = HealthSnapshot { state: SourceState::Finished, idle_secs: 9_999, unread_messages: 9, ..snap() };
        assert_eq!(stuck_reason(&s, 240), None);
    }

    #[test]
    fn first_terminal_state_wins() {
        let h = SourceHealth::new("7", "t");
        h.mark_fatal("fenced");
        h.mark_exited("loop ended");
        assert_eq!(h.snapshot(now_secs()).state, SourceState::Fatal("fenced".into()));
    }

    #[test]
    fn stale_unread_reads_as_unknown() {
        let h = SourceHealth::new("0", "t");
        let now = now_secs();
        h.set_unread(10, now - UNREAD_MAX_AGE_SECS - 1);
        assert_eq!(h.snapshot(now).unread_messages, -1);
        h.set_unread(10, now);
        assert_eq!(h.snapshot(now).unread_messages, 10);
    }

    #[test]
    fn assignment_tracks_unassigned_time() {
        let h = SourceHealth::new("0", "t");
        let now = now_secs();
        h.set_assignment(1, now);
        assert_eq!(h.snapshot(now).unassigned_secs, 0);
        h.set_assignment(0, now - 50);
        assert_eq!(h.snapshot(now).unassigned_secs, 50);
    }

    #[test]
    fn liveness_off_switch() {
        assert!(liveness_enabled_from(None));
        assert!(liveness_enabled_from(Some("180")));
        assert!(liveness_enabled_from(Some("")));
        assert!(!liveness_enabled_from(Some("0")));
        assert!(!liveness_enabled_from(Some(" 0 ")));
    }
}
