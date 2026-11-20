//! FlexDB Auto-Tuner — zero-knob configuration derived from the runtime environment.
//!
//! Reads K8s cgroup limits (memory, CPU) and catalog metadata to compute
//! optimal cache size, query concurrency, and DataFusion execution parameters.
//! Falls back to system info when cgroup limits aren't available (e.g., macOS dev).
//!
//! **Philosophy**: The only tuning knob is the K8s resource limit.
//! Want more cache? Give the pod more memory. Want more concurrency? Give it more CPU.

use std::path::Path;

/// Auto-tuned configuration derived from the runtime environment.
#[derive(Debug, Clone)]
pub struct AutoTuneConfig {
    // ─── Resource detection ───
    /// Detected memory limit in bytes (from cgroup or system)
    pub memory_limit_bytes: u64,
    /// Detected CPU cores (from cgroup quota or system)
    pub cpu_cores: f64,
    /// Source of memory limit detection
    pub memory_source: ResourceSource,
    /// Source of CPU limit detection
    pub cpu_source: ResourceSource,

    // ─── Derived configuration ───
    /// Shard cache budget in MB (60% of memory)
    pub cache_mb: u64,
    /// Max concurrent queries (2× CPU cores, min 2)
    pub max_queries: usize,
    /// DataFusion target_partitions (= CPU cores, min 1)
    pub target_partitions: usize,
    /// Shards fetched (and held decoded) concurrently per scan partition.
    /// Bounds scan memory; deep prefetch hides object-store latency.
    pub shard_prefetch: usize,
    /// DataFusion batch_size
    pub batch_size: usize,
    /// Reserved memory for query execution in MB (40% of memory)
    pub query_memory_mb: u64,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum ResourceSource {
    /// Read from cgroup v2 (/sys/fs/cgroup/)
    CgroupV2,
    /// Read from cgroup v1 (/sys/fs/cgroup/memory/)
    CgroupV1,
    /// Env var override (FLEXDB_CACHE_MB / FLEXDB_MAX_CONCURRENT_QUERIES)
    EnvVar,
    /// Fallback to system info (num_cpus, sysinfo)
    System,
}

impl std::fmt::Display for ResourceSource {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ResourceSource::CgroupV2 => write!(f, "cgroup-v2"),
            ResourceSource::CgroupV1 => write!(f, "cgroup-v1"),
            ResourceSource::EnvVar => write!(f, "env-var"),
            ResourceSource::System => write!(f, "system"),
        }
    }
}

/// Memory/cache split ratio: 60% cache, 40% query execution + OS overhead
const CACHE_MEMORY_RATIO: f64 = 0.60;

/// Query concurrency multiplier: 2× CPU cores (I/O-bound workload)
const QUERY_CONCURRENCY_MULTIPLIER: f64 = 2.0;

/// Default batch size for DataFusion
const DEFAULT_BATCH_SIZE: usize = 8192;

/// Minimum cache size in MB (even on small pods)
const MIN_CACHE_MB: u64 = 64;

/// Minimum concurrent queries
const MIN_QUERIES: usize = 2;

/// Per-query memory budget in MB — each concurrent query reserves this much
/// for shard decompression + Arrow batch allocation + DataFusion working memory.
const PER_QUERY_MEMORY_BUDGET_MB: u64 = 512;

impl AutoTuneConfig {
    /// Detect resources and compute optimal configuration.
    ///
    /// Priority: env var override → cgroup limits → system defaults.
    pub fn detect() -> Self {
        let (memory_limit_bytes, memory_source) = detect_memory_limit();
        let (cpu_cores, cpu_source) = detect_cpu_cores();

        // Check for env var overrides (escape hatch for manual tuning)
        let (cache_mb, memory_source) = if let Ok(val) = std::env::var("FLEXDB_CACHE_MB") {
            if let Ok(mb) = val.parse::<u64>() {
                (mb, ResourceSource::EnvVar)
            } else {
                (compute_cache_mb(memory_limit_bytes), memory_source)
            }
        } else {
            (compute_cache_mb(memory_limit_bytes), memory_source)
        };

        let (max_queries, cpu_source) = if let Ok(val) = std::env::var("FLEXDB_MAX_CONCURRENT_QUERIES") {
            if let Ok(n) = val.parse::<usize>() {
                (n, ResourceSource::EnvVar)
            } else {
                (compute_max_queries(cpu_cores), cpu_source)
            }
        } else {
            (compute_max_queries(cpu_cores), cpu_source)
        };

        let target_partitions = (cpu_cores.ceil() as usize).max(1);
        let shard_prefetch = parse_shard_prefetch(std::env::var("FLEXDB_SHARD_PREFETCH").ok().as_deref());
        let batch_size = DEFAULT_BATCH_SIZE;
        let query_memory_mb = ((memory_limit_bytes as f64 * (1.0 - CACHE_MEMORY_RATIO)) as u64) / (1024 * 1024);

        // Cap max_queries by available query memory:
        // Each concurrent query needs ~512MB headroom for shard decode + Arrow batches.
        // This prevents OOM under heavy concurrent load — FlexDB returns 503 instead of crashing.
        let memory_based_max = (query_memory_mb / PER_QUERY_MEMORY_BUDGET_MB) as usize;
        let max_queries = max_queries.min(memory_based_max).max(MIN_QUERIES);

        AutoTuneConfig {
            memory_limit_bytes,
            cpu_cores,
            memory_source,
            cpu_source,
            cache_mb,
            max_queries,
            target_partitions,
            shard_prefetch,
            batch_size,
            query_memory_mb,
        }
    }

    /// Log the auto-tune configuration as a startup banner.
    pub fn log_banner(&self) {
        let mem_mb = self.memory_limit_bytes / (1024 * 1024);
        tracing::info!("╔══════════════════════════════════════════════╗");
        tracing::info!("║         FlexDB Auto-Tune                    ║");
        tracing::info!("╠══════════════════════════════════════════════╣");
        tracing::info!("║  Memory:  {:>6} MB  (source: {:>9})     ║", mem_mb, self.memory_source);
        tracing::info!("║  CPU:     {:>6.1} cores (source: {:>9})    ║", self.cpu_cores, self.cpu_source);
        tracing::info!("╠══════════════════════════════════════════════╣");
        tracing::info!("║  Cache:   {:>6} MB  ({:.0}% of memory)       ║", self.cache_mb, CACHE_MEMORY_RATIO * 100.0);
        tracing::info!("║  Query $: {:>6} MB  ({:.0}% of memory)       ║", self.query_memory_mb, (1.0 - CACHE_MEMORY_RATIO) * 100.0);
        tracing::info!("║  Max Q:   {:>6}     (min({}×CPU, mem/{})   ║", self.max_queries, QUERY_CONCURRENCY_MULTIPLIER as u32, PER_QUERY_MEMORY_BUDGET_MB);
        tracing::info!("║  Parts:   {:>6}     (= CPU cores)          ║", self.target_partitions);
        tracing::info!("║  Prefetch:{:>6}     shards per partition   ║", self.shard_prefetch);
        tracing::info!("║  Batch:   {:>6}                             ║", self.batch_size);
        tracing::info!("╚══════════════════════════════════════════════╝");
    }

    /// Format as Prometheus metrics lines.
    pub fn prometheus_metrics(&self) -> String {
        let mut out = String::new();
        out.push_str(&format!(
            "flexdb_autotune_memory_limit_bytes {}\n",
            self.memory_limit_bytes
        ));
        out.push_str(&format!(
            "flexdb_autotune_cpu_cores {:.1}\n",
            self.cpu_cores
        ));
        out.push_str(&format!(
            "flexdb_autotune_cache_mb {}\n",
            self.cache_mb
        ));
        out.push_str(&format!(
            "flexdb_autotune_max_queries {}\n",
            self.max_queries
        ));
        out.push_str(&format!(
            "flexdb_autotune_target_partitions {}\n",
            self.target_partitions
        ));
        out.push_str(&format!(
            "flexdb_autotune_shard_prefetch {}\n",
            self.shard_prefetch
        ));
        out.push_str(&format!(
            "flexdb_autotune_batch_size {}\n",
            self.batch_size
        ));
        out
    }
}

fn compute_cache_mb(memory_bytes: u64) -> u64 {
    let mb = ((memory_bytes as f64 * CACHE_MEMORY_RATIO) as u64) / (1024 * 1024);
    mb.max(MIN_CACHE_MB)
}

/// Shard prefetch depth: `FLEXDB_SHARD_PREFETCH` when set to a positive
/// integer, else the default (64) that hides object-store latency. Lower it
/// where memory is tight or shards are on local disk: each in-flight shard is
/// held decoded, so scan memory grows with prefetch × decoded shard size.
fn parse_shard_prefetch(val: Option<&str>) -> usize {
    val.and_then(|v| v.trim().parse::<usize>().ok())
        .filter(|&n| n > 0)
        .unwrap_or(crate::provider::shard_pipeline::DEFAULT_SHARD_PREFETCH)
}

fn compute_max_queries(cpu_cores: f64) -> usize {
    ((cpu_cores * QUERY_CONCURRENCY_MULTIPLIER).ceil() as usize).max(MIN_QUERIES)
}

// ─── Resource Detection ───

/// Detect memory limit from cgroup v2/v1 or fall back to system info.
fn detect_memory_limit() -> (u64, ResourceSource) {
    // cgroup v2: /sys/fs/cgroup/memory.max
    if let Some(bytes) = read_cgroup_file_u64("/sys/fs/cgroup/memory.max") {
        return (bytes, ResourceSource::CgroupV2);
    }

    // cgroup v1: /sys/fs/cgroup/memory/memory.limit_in_bytes
    if let Some(bytes) = read_cgroup_file_u64("/sys/fs/cgroup/memory/memory.limit_in_bytes") {
        // cgroup v1 reports a very large number when unlimited
        if bytes < (1u64 << 62) {
            return (bytes, ResourceSource::CgroupV1);
        }
    }

    // Fallback: system physical memory
    let sys_mem = system_memory_bytes();
    (sys_mem, ResourceSource::System)
}

/// Detect CPU cores from cgroup v2/v1 or fall back to system info.
fn detect_cpu_cores() -> (f64, ResourceSource) {
    // cgroup v2: /sys/fs/cgroup/cpu.max
    // Format: "$MAX $PERIOD" (e.g., "200000 100000" = 2.0 cores)
    if let Some(cores) = read_cgroup_cpu_quota_v2("/sys/fs/cgroup/cpu.max") {
        return (cores, ResourceSource::CgroupV2);
    }

    // cgroup v1: /sys/fs/cgroup/cpu/cpu.cfs_quota_us + cpu.cfs_period_us
    if let (Some(quota), Some(period)) = (
        read_cgroup_file_u64("/sys/fs/cgroup/cpu/cpu.cfs_quota_us"),
        read_cgroup_file_u64("/sys/fs/cgroup/cpu/cpu.cfs_period_us"),
    ) {
        if quota > 0 && period > 0 {
            return (quota as f64 / period as f64, ResourceSource::CgroupV1);
        }
    }

    // Fallback: system CPU count
    let cores = std::thread::available_parallelism()
        .map(|n| n.get() as f64)
        .unwrap_or(4.0);
    (cores, ResourceSource::System)
}

/// Read a file containing a single u64 value (cgroup interface).
/// Returns None if the file doesn't exist or contains "max" (unlimited).
fn read_cgroup_file_u64(path: &str) -> Option<u64> {
    let content = std::fs::read_to_string(Path::new(path)).ok()?;
    let trimmed = content.trim();
    if trimmed == "max" || trimmed == "-1" {
        return None; // Unlimited
    }
    trimmed.parse::<u64>().ok()
}

/// Read cgroup v2 cpu.max format: "$MAX $PERIOD"
fn read_cgroup_cpu_quota_v2(path: &str) -> Option<f64> {
    let content = std::fs::read_to_string(Path::new(path)).ok()?;
    let parts: Vec<&str> = content.trim().split_whitespace().collect();
    if parts.len() != 2 || parts[0] == "max" {
        return None;
    }
    let max: f64 = parts[0].parse().ok()?;
    let period: f64 = parts[1].parse().ok()?;
    if period <= 0.0 { return None; }
    Some(max / period)
}

/// Get system physical memory in bytes (cross-platform fallback).
fn system_memory_bytes() -> u64 {
    // On Linux: /proc/meminfo
    #[cfg(target_os = "linux")]
    {
        if let Ok(content) = std::fs::read_to_string("/proc/meminfo") {
            for line in content.lines() {
                if line.starts_with("MemTotal:") {
                    let parts: Vec<&str> = line.split_whitespace().collect();
                    if parts.len() >= 2 {
                        if let Ok(kb) = parts[1].parse::<u64>() {
                            return kb * 1024;
                        }
                    }
                }
            }
        }
    }

    // On macOS: sysctl hw.memsize
    #[cfg(target_os = "macos")]
    {
        use std::process::Command;
        if let Ok(output) = Command::new("sysctl").arg("-n").arg("hw.memsize").output() {
            if let Ok(s) = std::str::from_utf8(&output.stdout) {
                if let Ok(bytes) = s.trim().parse::<u64>() {
                    return bytes;
                }
            }
        }
    }

    // Ultimate fallback: assume 2GB
    2 * 1024 * 1024 * 1024
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_autotune_detect_from_system() {
        let config = AutoTuneConfig::detect();

        // Should have reasonable values
        assert!(config.memory_limit_bytes > 0, "Memory should be detected");
        assert!(config.cpu_cores > 0.0, "CPU should be detected");
        assert!(config.cache_mb >= MIN_CACHE_MB, "Cache should be at least {}MB", MIN_CACHE_MB);
        assert!(config.max_queries >= MIN_QUERIES, "Max queries should be at least {}", MIN_QUERIES);
        assert!(config.target_partitions >= 1, "Partitions should be at least 1");

        println!("AutoTune detected:");
        println!("  Memory: {} MB ({})", config.memory_limit_bytes / (1024*1024), config.memory_source);
        println!("  CPU:    {:.1} cores ({})", config.cpu_cores, config.cpu_source);
        println!("  Cache:  {} MB", config.cache_mb);
        println!("  Max Q:  {}", config.max_queries);
        println!("  Parts:  {}", config.target_partitions);
    }

    #[test]
    fn test_autotune_compute_cache_mb() {
        // 2GB → 60% → 1228 MB
        assert_eq!(compute_cache_mb(2 * 1024 * 1024 * 1024), 1228);
        // 512MB → 60% → 307 MB
        assert_eq!(compute_cache_mb(512 * 1024 * 1024), 307);
        // Very small → clamp to minimum
        assert_eq!(compute_cache_mb(32 * 1024 * 1024), MIN_CACHE_MB);
    }

    #[test]
    fn test_autotune_parse_shard_prefetch() {
        assert_eq!(parse_shard_prefetch(None), 64);
        assert_eq!(parse_shard_prefetch(Some("4")), 4);
        assert_eq!(parse_shard_prefetch(Some(" 2 ")), 2);
        assert_eq!(parse_shard_prefetch(Some("0")), 64, "zero falls back to the default");
        assert_eq!(parse_shard_prefetch(Some("abc")), 64);
    }

    #[test]
    fn test_autotune_compute_max_queries() {
        assert_eq!(compute_max_queries(4.0), 8);  // 4 × 2 = 8 (before memory cap)
        assert_eq!(compute_max_queries(2.0), 4);  // 2 × 2 = 4
        assert_eq!(compute_max_queries(0.5), 2);  // 0.5 × 2 = 1 → min 2
    }
}
