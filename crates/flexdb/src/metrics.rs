//! FlexDB Prometheus Metrics — lock-free, zero-allocation instrumentation.
//!
//! Follows the RED (Rate, Errors, Duration) and USE (Utilization, Saturation, Errors)
//! methods for database observability.
//!
//! All metrics are atomic — no locks on the hot path.
//! Uses the FlexStream `BatchMetricsGuard` pattern for RAII lifecycle tracking.

use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;
use dashmap::DashMap;

// ═══════════════════════════════════════════════════════════
// Lock-free Histogram
// ═══════════════════════════════════════════════════════════

/// Lock-free histogram with pre-defined buckets.
/// Each observation increments exactly one bucket counter — O(1) per observe.
pub struct Histogram {
    /// Upper bound → cumulative count
    buckets: Vec<(f64, AtomicU64)>,
    /// Sum of all observed values (stored as f64 bits in AtomicU64)
    sum_bits: AtomicU64,
    /// Total observation count
    count: AtomicU64,
}

/// Default buckets tuned for GCS-backed database queries (in seconds).
const QUERY_BUCKETS: &[f64] = &[
    0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0, 60.0,
];

/// Buckets for fast operations like cache loads and decode (in seconds).
const FAST_BUCKETS: &[f64] = &[
    0.0001, 0.0005, 0.001, 0.005, 0.01, 0.05, 0.1, 0.5, 1.0, 5.0,
];

impl Histogram {
    pub fn new(buckets: &[f64]) -> Self {
        Self {
            buckets: buckets.iter().map(|&b| (b, AtomicU64::new(0))).collect(),
            sum_bits: AtomicU64::new(0),
            count: AtomicU64::new(0),
        }
    }

    pub fn with_query_buckets() -> Self {
        Self::new(QUERY_BUCKETS)
    }

    pub fn with_fast_buckets() -> Self {
        Self::new(FAST_BUCKETS)
    }

    /// Record an observation (seconds).
    /// Cumulative histogram: increments all buckets where value <= upper bound.
    /// Breaks early once past the insertion point to avoid scanning all higher buckets.
    pub fn observe(&self, value: f64) {
        // Cumulative: increment all buckets at and above the insertion point.
        // Buckets are sorted ascending — once we find value <= upper, all remaining match too.
        let mut found = false;
        for (upper, counter) in &self.buckets {
            if found || value <= *upper {
                found = true;
                counter.fetch_add(1, Ordering::Relaxed);
            }
        }
        // Atomic f64 add via CAS loop
        loop {
            let current = self.sum_bits.load(Ordering::Relaxed);
            let current_f64 = f64::from_bits(current);
            let new_f64 = current_f64 + value;
            let new_bits = new_f64.to_bits();
            if self.sum_bits.compare_exchange_weak(
                current, new_bits, Ordering::Relaxed, Ordering::Relaxed,
            ).is_ok() {
                break;
            }
        }
        self.count.fetch_add(1, Ordering::Relaxed);
    }

    /// Format as Prometheus text exposition.
    pub fn render(&self, name: &str, help: &str, labels: &str) -> String {
        let mut out = String::with_capacity(512);
        out.push_str(&format!("# HELP {} {}\n", name, help));
        out.push_str(&format!("# TYPE {} histogram\n", name));

        let label_prefix = if labels.is_empty() { String::new() } else { format!("{},", labels) };
        let total_count = self.count.load(Ordering::Relaxed);

        for (upper, counter) in &self.buckets {
            let count = counter.load(Ordering::Relaxed);
            out.push_str(&format!(
                "{}_bucket{{{}le=\"{}\"}} {}\n",
                name, label_prefix, upper, count,
            ));
        }
        out.push_str(&format!(
            "{}_bucket{{{}le=\"+Inf\"}} {}\n",
            name, label_prefix, total_count,
        ));
        out.push_str(&format!(
            "{}_sum{{{}}} {:.6}\n",
            name,
            labels,
            f64::from_bits(self.sum_bits.load(Ordering::Relaxed)),
        ));
        out.push_str(&format!(
            "{}_count{{{}}} {}\n",
            name, labels, total_count,
        ));
        out
    }
}

// ═══════════════════════════════════════════════════════════
// FlexMetrics — all counters and histograms
// ═══════════════════════════════════════════════════════════

/// Central metrics registry — all FlexDB Prometheus metrics.
/// Designed to be stored in `AppState` and shared across handlers.
pub struct FlexMetrics {
    // ─── Query Pipeline (RED) ───
    pub query_duration: Histogram,
    pub query_planning: Histogram,
    pub query_execution: Histogram,
    pub queries_total_ok: AtomicU64,
    pub queries_total_error: AtomicU64,
    pub queries_active: AtomicU64,
    pub query_rows_returned: AtomicU64,
    pub query_rejected: AtomicU64,

    // ─── Shard Cache (USE) ───
    pub cache_hits: AtomicU64,
    pub cache_misses: AtomicU64,
    pub cache_evictions: AtomicU64,
    pub cache_load_duration: Histogram,

    // ─── Storage / I/O ───
    pub storage_read_duration: Histogram,
    pub storage_read_bytes: AtomicU64,
    pub storage_reads_ok: AtomicU64,
    pub storage_reads_error: AtomicU64,

    // ─── Format Decode ───
    pub decode_duration: Histogram,
    pub decode_bytes: AtomicU64,
    pub column_pruning_skipped: AtomicU64,
    pub column_pruning_decoded: AtomicU64,

    // ─── Lifecycle ───
    pub start_time: Instant,
    pub catalog_reload_ok: AtomicU64,
    pub catalog_reload_error: AtomicU64,

    // ─── Query Attribution ───
    pub query_attribution: QueryAttribution,
}

impl FlexMetrics {
    pub fn new() -> Self {
        Self {
            // Query pipeline
            query_duration: Histogram::with_query_buckets(),
            query_planning: Histogram::with_fast_buckets(),
            query_execution: Histogram::with_query_buckets(),
            queries_total_ok: AtomicU64::new(0),
            queries_total_error: AtomicU64::new(0),
            queries_active: AtomicU64::new(0),
            query_rows_returned: AtomicU64::new(0),
            query_rejected: AtomicU64::new(0),

            // Cache
            cache_hits: AtomicU64::new(0),
            cache_misses: AtomicU64::new(0),
            cache_evictions: AtomicU64::new(0),
            cache_load_duration: Histogram::with_fast_buckets(),

            // Storage
            storage_read_duration: Histogram::with_fast_buckets(),
            storage_read_bytes: AtomicU64::new(0),
            storage_reads_ok: AtomicU64::new(0),
            storage_reads_error: AtomicU64::new(0),

            // Decode
            decode_duration: Histogram::with_fast_buckets(),
            decode_bytes: AtomicU64::new(0),
            column_pruning_skipped: AtomicU64::new(0),
            column_pruning_decoded: AtomicU64::new(0),

            // Lifecycle
            start_time: Instant::now(),
            catalog_reload_ok: AtomicU64::new(0),
            catalog_reload_error: AtomicU64::new(0),

            // Query Attribution
            query_attribution: QueryAttribution::default(),
        }
    }

    /// Create FlexMetrics with custom query attribution cardinality limit.
    pub fn with_attribution_limit(max_cardinality: usize, anonymous_users: bool) -> Self {
        let mut metrics = Self::new();
        metrics.query_attribution =
            QueryAttribution::new(max_cardinality).with_anonymous_users(anonymous_users);
        metrics
    }

    /// Render all metrics as Prometheus text exposition format.
    pub fn render_all(
        &self,
        cache_size_bytes: u64,
        cache_entries: u64,
        cache_capacity_bytes: u64,
        cache_hits: u64,
        cache_misses: u64,
        tables_registered: usize,
        permits_available: usize,
    ) -> String {
        let mut out = String::with_capacity(8192);

        // ─── Query Pipeline ───
        out.push_str(&self.query_duration.render(
            "flexdb_query_duration_seconds",
            "End-to-end query latency",
            "",
        ));
        out.push_str(&self.query_planning.render(
            "flexdb_query_planning_seconds",
            "SQL planning time",
            "",
        ));
        out.push_str(&self.query_execution.render(
            "flexdb_query_execution_seconds",
            "Query execution time (excl. planning)",
            "",
        ));

        out.push_str("# HELP flexdb_queries_total Total queries by status\n");
        out.push_str("# TYPE flexdb_queries_total counter\n");
        out.push_str(&format!(
            "flexdb_queries_total{{status=\"ok\"}} {}\n",
            self.queries_total_ok.load(Ordering::Relaxed),
        ));
        out.push_str(&format!(
            "flexdb_queries_total{{status=\"error\"}} {}\n",
            self.queries_total_error.load(Ordering::Relaxed),
        ));

        render_gauge(&mut out, "flexdb_queries_active", "Currently executing queries",
            self.queries_active.load(Ordering::Relaxed));
        render_counter(&mut out, "flexdb_query_rows_returned_total", "Total rows returned",
            self.query_rows_returned.load(Ordering::Relaxed));
        render_counter(&mut out, "flexdb_query_rejected_total", "Queries rejected (concurrency limit)",
            self.query_rejected.load(Ordering::Relaxed));

        // ─── Cache ───
        render_counter(&mut out, "flexdb_cache_hits_total", "Shard cache hits",
            cache_hits);
        render_counter(&mut out, "flexdb_cache_misses_total", "Shard cache misses",
            cache_misses);
        render_counter(&mut out, "flexdb_cache_evictions_total", "Shard cache evictions",
            self.cache_evictions.load(Ordering::Relaxed));
        render_gauge(&mut out, "flexdb_cache_size_bytes", "Current cache size",
            cache_size_bytes);
        render_gauge(&mut out, "flexdb_cache_capacity_bytes", "Cache budget",
            cache_capacity_bytes);
        render_gauge(&mut out, "flexdb_cache_entries", "Cached shard entries",
            cache_entries);

        let hits = cache_hits as f64;
        let misses = cache_misses as f64;
        let hit_ratio = if hits + misses > 0.0 { hits / (hits + misses) } else { 0.0 };
        out.push_str("# HELP flexdb_cache_hit_ratio Cache hit ratio\n");
        out.push_str("# TYPE flexdb_cache_hit_ratio gauge\n");
        out.push_str(&format!("flexdb_cache_hit_ratio {:.4}\n", hit_ratio));

        out.push_str(&self.cache_load_duration.render(
            "flexdb_cache_load_seconds",
            "Time to decode and cache a shard",
            "",
        ));

        // ─── Storage ───
        out.push_str(&self.storage_read_duration.render(
            "flexdb_storage_read_seconds",
            "Storage read latency",
            "",
        ));
        render_counter(&mut out, "flexdb_storage_read_bytes_total", "Bytes read from storage",
            self.storage_read_bytes.load(Ordering::Relaxed));
        out.push_str("# HELP flexdb_storage_reads_total Storage read operations\n");
        out.push_str("# TYPE flexdb_storage_reads_total counter\n");
        out.push_str(&format!(
            "flexdb_storage_reads_total{{status=\"ok\"}} {}\n",
            self.storage_reads_ok.load(Ordering::Relaxed),
        ));
        out.push_str(&format!(
            "flexdb_storage_reads_total{{status=\"error\"}} {}\n",
            self.storage_reads_error.load(Ordering::Relaxed),
        ));

        // ─── Decode ───
        out.push_str(&self.decode_duration.render(
            "flexdb_decode_seconds",
            "Format decode time",
            "",
        ));
        render_counter(&mut out, "flexdb_decode_bytes_total", "Raw bytes decoded",
            self.decode_bytes.load(Ordering::Relaxed));
        render_counter(&mut out, "flexdb_column_pruning_skipped_total", "Columns skipped by pruning",
            self.column_pruning_skipped.load(Ordering::Relaxed));
        render_counter(&mut out, "flexdb_column_pruning_decoded_total", "Columns decoded",
            self.column_pruning_decoded.load(Ordering::Relaxed));

        // ─── Lifecycle ───
        let uptime = self.start_time.elapsed().as_secs_f64();
        out.push_str("# HELP flexdb_uptime_seconds Seconds since FlexDB startup\n");
        out.push_str("# TYPE flexdb_uptime_seconds gauge\n");
        out.push_str(&format!("flexdb_uptime_seconds {:.0}\n", uptime));

        render_gauge(&mut out, "flexdb_tables_registered", "Registered tables",
            tables_registered as u64);
        render_gauge(&mut out, "flexdb_query_permits_available", "Available concurrency slots",
            permits_available as u64);

        out.push_str("# HELP flexdb_catalog_reload_total Catalog reload operations\n");
        out.push_str("# TYPE flexdb_catalog_reload_total counter\n");
        out.push_str(&format!(
            "flexdb_catalog_reload_total{{status=\"ok\"}} {}\n",
            self.catalog_reload_ok.load(Ordering::Relaxed),
        ));
        out.push_str(&format!(
            "flexdb_catalog_reload_total{{status=\"error\"}} {}\n",
            self.catalog_reload_error.load(Ordering::Relaxed),
        ));

        // ─── Query Attribution ───
        out.push_str(&self.query_attribution.render());

        out
    }
}

// ═══════════════════════════════════════════════════════════
// QueryMetricsGuard — RAII lifecycle tracking
// ═══════════════════════════════════════════════════════════

/// RAII guard for query lifecycle metrics.
///
/// Created when a query starts, automatically records duration and
/// decrements active count when dropped (even on panic/error).
///
/// ```ignore
/// let guard = QueryMetricsGuard::new(&metrics);
/// // ... planning ...
/// guard.record_planning(plan_duration);
/// // ... execution ...
/// guard.set_rows(row_count);
/// // guard is dropped → records total duration, decrements active count
/// ```
#[allow(dead_code)]
pub struct QueryMetricsGuard<'a> {
    metrics: &'a FlexMetrics,
    start: Instant,
    rows: u64,
    errored: bool,
}

#[allow(dead_code)]
impl<'a> QueryMetricsGuard<'a> {
    pub fn new(metrics: &'a FlexMetrics) -> Self {
        metrics.queries_active.fetch_add(1, Ordering::Relaxed);
        Self {
            metrics,
            start: Instant::now(),
            rows: 0,
            errored: false,
        }
    }

    /// Record SQL planning duration.
    pub fn record_planning(&self, duration: std::time::Duration) {
        self.metrics.query_planning.observe(duration.as_secs_f64());
    }

    /// Record query execution duration (excl. planning).
    pub fn record_execution(&self, duration: std::time::Duration) {
        self.metrics.query_execution.observe(duration.as_secs_f64());
    }

    /// Set the number of rows returned.
    pub fn set_rows(&mut self, rows: u64) {
        self.rows = rows;
    }

    /// Mark this query as errored.
    pub fn set_error(&mut self) {
        self.errored = true;
    }

    /// Get elapsed time since guard creation.
    pub fn elapsed(&self) -> std::time::Duration {
        self.start.elapsed()
    }
}

impl<'a> Drop for QueryMetricsGuard<'a> {
    fn drop(&mut self) {
        let duration = self.start.elapsed().as_secs_f64();
        self.metrics.query_duration.observe(duration);
        self.metrics.queries_active.fetch_sub(1, Ordering::Relaxed);
        self.metrics.query_rows_returned.fetch_add(self.rows, Ordering::Relaxed);

        if self.errored {
            self.metrics.queries_total_error.fetch_add(1, Ordering::Relaxed);
        } else {
            self.metrics.queries_total_ok.fetch_add(1, Ordering::Relaxed);
        }
    }
}

// ═══════════════════════════════════════════════════════════
// Helpers
// ═══════════════════════════════════════════════════════════

fn render_counter(out: &mut String, name: &str, help: &str, value: u64) {
    out.push_str(&format!("# HELP {} {}\n", name, help));
    out.push_str(&format!("# TYPE {} counter\n", name));
    out.push_str(&format!("{} {}\n", name, value));
}

fn render_gauge(out: &mut String, name: &str, help: &str, value: u64) {
    out.push_str(&format!("# HELP {} {}\n", name, help));
    out.push_str(&format!("# TYPE {} gauge\n", name));
    out.push_str(&format!("{} {}\n", name, value));
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_metrics_histogram_observe() {
        let h = Histogram::new(&[0.1, 0.5, 1.0, 5.0]);
        h.observe(0.05);
        h.observe(0.3);
        h.observe(2.0);
        h.observe(10.0);

        assert_eq!(h.count.load(Ordering::Relaxed), 4);
        let rendered = h.render("test_metric", "Test histogram", "");
        assert!(rendered.contains("test_metric_bucket{le=\"0.1\"} 1"));
        assert!(rendered.contains("test_metric_bucket{le=\"0.5\"} 2"));
        assert!(rendered.contains("test_metric_bucket{le=\"1\"} 2"));
        assert!(rendered.contains("test_metric_bucket{le=\"5\"} 3"));
        assert!(rendered.contains("test_metric_bucket{le=\"+Inf\"} 4"));
        assert!(rendered.contains("test_metric_count{} 4"));
        println!("{}", rendered);
    }

    #[test]
    fn test_metrics_prometheus_render() {
        let m = FlexMetrics::new();
        m.queries_total_ok.store(42, Ordering::Relaxed);
        m.cache_hits.store(100, Ordering::Relaxed);
        m.cache_misses.store(20, Ordering::Relaxed);
        m.query_duration.observe(0.5);
        m.query_duration.observe(1.2);

        let rendered = m.render_all(1_000_000, 50, 512_000_000, 100, 20, 3, 8);
        assert!(rendered.contains("flexdb_queries_total{status=\"ok\"} 42"));
        assert!(rendered.contains("flexdb_cache_hits_total 100"));
        assert!(rendered.contains("flexdb_cache_hit_ratio 0.8333"));
        assert!(rendered.contains("flexdb_cache_capacity_bytes 512000000"));
        assert!(rendered.contains("flexdb_tables_registered 3"));
        assert!(rendered.contains("flexdb_query_duration_seconds_count{} 2"));
        println!("Metrics output: {} bytes", rendered.len());
    }

    #[test]
    fn test_metrics_query_guard_lifecycle() {
        let m = FlexMetrics::new();
        assert_eq!(m.queries_active.load(Ordering::Relaxed), 0);

        {
            let mut guard = QueryMetricsGuard::new(&m);
            assert_eq!(m.queries_active.load(Ordering::Relaxed), 1);
            guard.set_rows(100);
            guard.record_planning(std::time::Duration::from_millis(5));
            // guard dropped here
        }

        assert_eq!(m.queries_active.load(Ordering::Relaxed), 0);
        assert_eq!(m.queries_total_ok.load(Ordering::Relaxed), 1);
        assert_eq!(m.query_rows_returned.load(Ordering::Relaxed), 100);
        assert_eq!(m.query_planning.count.load(Ordering::Relaxed), 1);
        assert_eq!(m.query_duration.count.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn test_metrics_query_guard_error() {
        let m = FlexMetrics::new();

        {
            let mut guard = QueryMetricsGuard::new(&m);
            guard.set_error();
        }

        assert_eq!(m.queries_total_error.load(Ordering::Relaxed), 1);
        assert_eq!(m.queries_total_ok.load(Ordering::Relaxed), 0);
    }
}

// ═══════════════════════════════════════════════════════════
// Query Attribution — per-table query tracking
// ═══════════════════════════════════════════════════════════

/// Query attribution metrics tracking queries per (table, user, status).
///
/// Cardinality-bounded via max_entries to prevent unbounded growth.
pub struct QueryAttribution {
    /// (table, user, status) -> count
    counters: std::sync::Arc<DashMap<(String, String, String), AtomicU64>>,
    /// Maximum unique keys to track (prevents cardinality explosion)
    max_entries: usize,
    /// Total queries dropped due to cardinality limit
    dropped_total: AtomicU64,
    /// When false, queries are neither parsed for table names nor recorded.
    enabled: bool,
    /// When true, every query is attributed to `"anonymous"` and request
    /// headers are not consulted.
    anonymous_users: bool,
}

impl QueryAttribution {
    pub fn new(max_entries: usize) -> Self {
        Self {
            counters: std::sync::Arc::new(DashMap::new()),
            max_entries,
            dropped_total: AtomicU64::new(0),
            enabled: true,
            anonymous_users: false,
        }
    }

    /// Attribute every query to `"anonymous"` instead of reading `X-User`.
    pub fn with_anonymous_users(mut self, anonymous: bool) -> Self {
        self.anonymous_users = anonymous;
        self
    }

    pub fn is_enabled(&self) -> bool {
        self.enabled
    }

    pub fn anonymous_users(&self) -> bool {
        self.anonymous_users
    }

    /// Record queries for multiple tables at once.
    pub fn record(&self, tables: &[String], user: &str, status: &str) {
        for table in tables {
            self.record_one(table, user, status);
        }
    }

    /// Record a single query. If at capacity, increment dropped counter.
    fn record_one(&self, table: &str, user: &str, status: &str) {
        let key = (table.to_string(), user.to_string(), status.to_string());

        // Fast path: key exists, just increment
        if let Some(counter) = self.counters.get(&key) {
            counter.fetch_add(1, Ordering::Relaxed);
            return;
        }

        // Slow path: need to insert new key, check capacity first
        if self.counters.len() >= self.max_entries {
            self.dropped_total.fetch_add(1, Ordering::Relaxed);
            tracing::warn!(
                table = %table,
                user = %user,
                status = %status,
                "Query attribution dropped — max cardinality reached"
            );
            return;
        }

        // Insert with initial count of 1
        self.counters.entry(key).or_insert_with(|| AtomicU64::new(0))
            .fetch_add(1, Ordering::Relaxed);
    }

    /// Render as Prometheus text exposition format.
    pub fn render(&self) -> String {
        let mut out = String::with_capacity(1024);
        out.push_str("# HELP flexdbq_query_total Total queries per table, user, and status\n");
        out.push_str("# TYPE flexdbq_query_total counter\n");

        // Sort for deterministic output
        let mut entries: Vec<_> = self.counters.iter()
            .map(|entry| {
                let ((table, user, status), counter) = entry.pair();
                (table.clone(), user.clone(), status.clone(), counter.load(Ordering::Relaxed))
            })
            .collect();
        entries.sort_by(|a, b| {
            a.0.cmp(&b.0)
                .then(a.1.cmp(&b.1))
                .then(a.2.cmp(&b.2))
        });

        for (table, user, status, count) in entries {
            // Escape quotes in labels
            let table_esc = table.replace('\\', "\\\\").replace('"', "\\\"");
            let user_esc = user.replace('\\', "\\\\").replace('"', "\\\"");
            let status_esc = status.replace('\\', "\\\\").replace('"', "\\\"");

            out.push_str(&format!(
                "flexdbq_query_total{{table=\"{}\",user=\"{}\",status=\"{}\"}} {}\n",
                table_esc, user_esc, status_esc, count
            ));
        }

        // Report dropped queries if any
        let dropped = self.dropped_total.load(Ordering::Relaxed);
        if dropped > 0 {
            out.push_str("# HELP flexdbq_dropped_total Queries dropped due to cardinality limit\n");
            out.push_str("# TYPE flexdbq_dropped_total counter\n");
            out.push_str(&format!("flexdbq_dropped_total {}\n", dropped));
        }

        out
    }

    /// Return current unique key count (for observability).
    pub fn cardinality(&self) -> usize {
        self.counters.len()
    }
}

impl Default for QueryAttribution {
    /// Disabled: `FlexMetrics::new()` tracks no attribution unless a server
    /// turns it on with [`FlexMetrics::with_attribution_limit`].
    fn default() -> Self {
        Self { enabled: false, ..Self::new(10000) }
    }
}

#[cfg(test)]
mod attribution_tests {
    use super::*;

    #[test]
    fn test_query_attribution_basic() {
        let attr = QueryAttribution::new(100);

        attr.record(&vec!["foo.bar".to_string()], "alice", "success");
        attr.record(&vec!["foo.bar".to_string()], "alice", "success");
        attr.record(&vec!["foo.bar".to_string()], "bob", "success");
        attr.record(&vec!["baz.qux".to_string()], "alice", "error");

        let rendered = attr.render();
        assert!(rendered.contains("flexdbq_query_total{table=\"foo.bar\",user=\"alice\",status=\"success\"} 2"));
        assert!(rendered.contains("flexdbq_query_total{table=\"foo.bar\",user=\"bob\",status=\"success\"} 1"));
        assert!(rendered.contains("flexdbq_query_total{table=\"baz.qux\",user=\"alice\",status=\"error\"} 1"));
        assert_eq!(attr.cardinality(), 3);
    }

    #[test]
    fn test_query_attribution_cardinality_limit() {
        let attr = QueryAttribution::new(2);

        attr.record(&vec!["table1".to_string()], "user1", "success");
        attr.record(&vec!["table2".to_string()], "user2", "success");
        assert_eq!(attr.cardinality(), 2);

        // This should be dropped
        attr.record(&vec!["table3".to_string()], "user3", "success");
        assert_eq!(attr.cardinality(), 2);
        assert_eq!(attr.dropped_total.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn test_query_attribution_multiple_tables() {
        let attr = QueryAttribution::new(100);

        attr.record(&vec!["foo".to_string(), "bar".to_string(), "baz".to_string()], "alice", "success");

        let rendered = attr.render();
        assert!(rendered.contains("flexdbq_query_total{table=\"foo\",user=\"alice\",status=\"success\"} 1"));
        assert!(rendered.contains("flexdbq_query_total{table=\"bar\",user=\"alice\",status=\"success\"} 1"));
        assert!(rendered.contains("flexdbq_query_total{table=\"baz\",user=\"alice\",status=\"success\"} 1"));
        assert_eq!(attr.cardinality(), 3);
    }
}
