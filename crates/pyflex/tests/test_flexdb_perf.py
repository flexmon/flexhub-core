#!/usr/bin/env python3
"""
FlexDB Performance Test Suite
═══════════════════════════════════════════════════════════

Measures FlexDB throughput, latency percentiles, and cache behavior
under configurable concurrent load.

Usage:
  # Default: 10 concurrent workers, 3 rounds
  FLEXDB_ENDPOINT=http://flexdb.example.com:8090 \
    python tests/test_flexdb_perf.py

  # Custom concurrency and rounds
  FLEXDB_ENDPOINT=http://... python tests/test_flexdb_perf.py --concurrency 20 --rounds 5

  # Specific test phase only
  FLEXDB_ENDPOINT=http://... python tests/test_flexdb_perf.py --phase cache
  FLEXDB_ENDPOINT=http://... python tests/test_flexdb_perf.py --phase throughput
  FLEXDB_ENDPOINT=http://... python tests/test_flexdb_perf.py --phase stress
"""

import argparse
import asyncio
import json
import os
import statistics
import sys
import time
from dataclasses import dataclass, field

try:
    import aiohttp
except ImportError:
    print("Install aiohttp: pip install aiohttp")
    sys.exit(1)


# ═══════════════════════════════════════════════════════════
#  Query Workloads
# ═══════════════════════════════════════════════════════════

# Light queries (small result sets, fast execution)
LIGHT_QUERIES = [
    ("count_airline_revenue", "SELECT COUNT(*) AS cnt FROM airline_revenue"),
    ("count_demand_metrics", "SELECT COUNT(*) AS cnt FROM demand_metrics"),
    ("count_aircraft_tracks", "SELECT COUNT(*) AS cnt FROM aircraft_tracks"),
    ("count_ipfix", "SELECT COUNT(*) AS cnt FROM ipfix_usage_metrics WHERE _epoch = 0"),
    ("count_statpush_flq", "SELECT COUNT(*) AS cnt FROM statpush_flqs WHERE _epoch = 0"),
]

# Medium queries (aggregations, moderate result sets)
MEDIUM_QUERIES = [
    ("agg_airline_revenue",
     "SELECT airline, COUNT(*) AS flights, SUM(revenue_usd) AS total_rev "
     "FROM airline_revenue GROUP BY airline ORDER BY total_rev DESC LIMIT 20"),
    ("agg_demand_top_cells",
     "SELECT h3_cell_id, demand_mbps FROM demand_metrics "
     "WHERE _epoch = 0 ORDER BY demand_mbps DESC LIMIT 50"),
    ("agg_ipfix_by_service",
     "SELECT service_broad, COUNT(*) AS flows, SUM(fl_avg_flow_kbps) AS total_fl "
     "FROM ipfix_usage_metrics WHERE _epoch = 0 "
     "GROUP BY service_broad ORDER BY total_fl DESC"),
    ("agg_statpush_by_satellite",
     "SELECT satellite, COUNT(*) AS records, SUM(bytes_delta) AS total_bytes "
     "FROM statpush_flqs WHERE _epoch = 0 "
     "GROUP BY satellite ORDER BY total_bytes DESC LIMIT 20"),
]

# Heavy queries (large scans, multi-epoch) — only used in cache warmup, not stress
HEAVY_QUERIES = [
    ("scan_demand_full_epoch0",
     "SELECT * FROM demand_metrics WHERE _epoch = 0 LIMIT 100000"),
    ("scan_tracks_epoch0",
     "SELECT * FROM aircraft_tracks WHERE _epoch = 0 LIMIT 100000"),
    ("scan_ipfix_3_epochs",
     "SELECT COUNT(*) AS cnt FROM ipfix_usage_metrics "
     "WHERE _epoch BETWEEN 0 AND 2"),
    ("scan_statpush_3_epochs",
     "SELECT COUNT(*) AS cnt FROM statpush_flqs WHERE _epoch BETWEEN 0 AND 2"),
]

ALL_QUERIES = LIGHT_QUERIES + MEDIUM_QUERIES + HEAVY_QUERIES

# Lighter workload for concurrent phases (avoids OOM on small clusters)
CONCURRENT_QUERIES = LIGHT_QUERIES + MEDIUM_QUERIES


# ═══════════════════════════════════════════════════════════
#  Data Classes
# ═══════════════════════════════════════════════════════════

@dataclass
class QueryResult:
    name: str
    latency_ms: float
    rows: int
    success: bool
    error: str = ""
    bytes_received: int = 0


@dataclass
class PhaseResult:
    phase: str
    total_queries: int
    total_time_s: float
    qps: float
    latencies_ms: list = field(default_factory=list)
    errors: int = 0
    results: list = field(default_factory=list)

    @property
    def p50(self) -> float:
        return percentile(self.latencies_ms, 50) if self.latencies_ms else 0

    @property
    def p95(self) -> float:
        return percentile(self.latencies_ms, 95) if self.latencies_ms else 0

    @property
    def p99(self) -> float:
        return percentile(self.latencies_ms, 99) if self.latencies_ms else 0

    @property
    def avg(self) -> float:
        return statistics.mean(self.latencies_ms) if self.latencies_ms else 0

    @property
    def min_ms(self) -> float:
        return min(self.latencies_ms) if self.latencies_ms else 0

    @property
    def max_ms(self) -> float:
        return max(self.latencies_ms) if self.latencies_ms else 0


def percentile(data: list, pct: float) -> float:
    if not data:
        return 0
    sorted_data = sorted(data)
    idx = (pct / 100) * (len(sorted_data) - 1)
    lower = int(idx)
    upper = min(lower + 1, len(sorted_data) - 1)
    weight = idx - lower
    return sorted_data[lower] * (1 - weight) + sorted_data[upper] * weight


# ═══════════════════════════════════════════════════════════
#  Query Execution
# ═══════════════════════════════════════════════════════════

async def execute_query(
    session: aiohttp.ClientSession,
    endpoint: str,
    name: str,
    sql: str,
) -> QueryResult:
    """Execute a single query and measure latency."""
    t0 = time.perf_counter()
    try:
        async with session.post(
            f"{endpoint}/query",
            json={"sql": sql, "format": "arrow"},
            timeout=aiohttp.ClientTimeout(total=120),
        ) as resp:
            body = await resp.read()
            latency_ms = (time.perf_counter() - t0) * 1000
            if resp.status == 200:
                # Count rows from Arrow IPC or estimate from content length
                rows = 0
                ct = resp.headers.get("content-type", "")
                if "arrow" in ct:
                    try:
                        import pyarrow.ipc as ipc
                        reader = ipc.open_stream(body)
                        table = reader.read_all()
                        rows = table.num_rows
                    except Exception:
                        rows = -1
                else:
                    try:
                        j = json.loads(body)
                        rows = j.get("row_count", 0)
                    except Exception:
                        rows = -1
                return QueryResult(name, latency_ms, rows, True, bytes_received=len(body))
            else:
                error = body.decode("utf-8", errors="replace")[:200]
                return QueryResult(name, latency_ms, 0, False, error=error)
    except Exception as e:
        latency_ms = (time.perf_counter() - t0) * 1000
        return QueryResult(name, latency_ms, 0, False, error=str(e)[:200])


async def run_query_batch(
    endpoint: str,
    queries: list[tuple[str, str]],
    concurrency: int,
) -> list[QueryResult]:
    """Run a batch of queries with bounded concurrency."""
    sem = asyncio.Semaphore(concurrency)
    results = []

    async with aiohttp.ClientSession() as session:
        async def bounded_query(name, sql):
            async with sem:
                return await execute_query(session, endpoint, name, sql)

        tasks = [bounded_query(n, s) for n, s in queries]
        results = await asyncio.gather(*tasks)

    return list(results)


async def fetch_metrics(endpoint: str) -> dict:
    """Fetch /metrics and parse key counters."""
    try:
        async with aiohttp.ClientSession() as session:
            async with session.get(
                f"{endpoint}/metrics",
                timeout=aiohttp.ClientTimeout(total=5),
            ) as resp:
                text = await resp.text()
        metrics = {}
        for line in text.split("\n"):
            if line.startswith("#") or not line.strip():
                continue
            parts = line.split(" ")
            if len(parts) == 2:
                metrics[parts[0]] = float(parts[1])
        return metrics
    except Exception as e:
        print(f"  ⚠ Could not fetch metrics: {e}")
        return {}


# ═══════════════════════════════════════════════════════════
#  Test Phases
# ═══════════════════════════════════════════════════════════

async def phase_cache_warmup(endpoint: str) -> PhaseResult:
    """Phase 1: Cache behavior — cold then warm runs."""
    print("\n── Phase 1: Cache Warmup ──")
    print("  Running cold queries (cache misses expected)...")

    # Cold run
    cold_results = await run_query_batch(endpoint, ALL_QUERIES, concurrency=1)
    cold_latencies = [r.latency_ms for r in cold_results if r.success]

    print(f"  Cold: {len(cold_results)} queries, P50={percentile(cold_latencies, 50):.0f}ms, "
          f"P95={percentile(cold_latencies, 95):.0f}ms")

    # Warm run (same queries — should hit cache)
    print("  Running warm queries (cache hits expected)...")
    warm_results = await run_query_batch(endpoint, ALL_QUERIES, concurrency=1)
    warm_latencies = [r.latency_ms for r in warm_results if r.success]

    print(f"  Warm: {len(warm_results)} queries, P50={percentile(warm_latencies, 50):.0f}ms, "
          f"P95={percentile(warm_latencies, 95):.0f}ms")

    # Per-query comparison
    print()
    print(f"  {'Query':<30} {'Cold(ms)':>10} {'Warm(ms)':>10} {'Speedup':>10}")
    print(f"  {'─' * 30} {'─' * 10} {'─' * 10} {'─' * 10}")
    for cold, warm in zip(cold_results, warm_results):
        speedup = cold.latency_ms / max(warm.latency_ms, 0.1)
        marker = " 🔥" if speedup > 2 else ""
        print(f"  {cold.name:<30} {cold.latency_ms:>9.0f} {warm.latency_ms:>9.0f} "
              f"{speedup:>8.1f}x{marker}")

    all_results = cold_results + warm_results
    all_latencies = cold_latencies + warm_latencies
    total_time = sum(all_latencies) / 1000

    return PhaseResult(
        phase="cache_warmup",
        total_queries=len(all_results),
        total_time_s=total_time,
        qps=len(all_results) / max(total_time, 0.001),
        latencies_ms=all_latencies,
        errors=sum(1 for r in all_results if not r.success),
        results=all_results,
    )


async def phase_throughput(endpoint: str, concurrency: int, rounds: int) -> PhaseResult:
    """Phase 2: Throughput — concurrent queries at scale."""
    print(f"\n── Phase 2: Throughput (concurrency={concurrency}, rounds={rounds}) ──")

    # Build workload: repeat ALL_QUERIES for each round
    workload = CONCURRENT_QUERIES * rounds
    total = len(workload)
    print(f"  Sending {total} queries with {concurrency} concurrent workers...")

    t0 = time.perf_counter()
    results = await run_query_batch(endpoint, workload, concurrency)
    wall_time = time.perf_counter() - t0

    latencies = [r.latency_ms for r in results if r.success]
    errors = sum(1 for r in results if not r.success)
    qps = len(results) / max(wall_time, 0.001)

    if latencies:
        print(f"  Completed: {len(results)} queries in {wall_time:.1f}s ({qps:.1f} QPS)")
        print(f"  Latency: P50={percentile(latencies, 50):.0f}ms  "
              f"P95={percentile(latencies, 95):.0f}ms  "
              f"P99={percentile(latencies, 99):.0f}ms  "
              f"Avg={statistics.mean(latencies):.0f}ms")
    else:
        print(f"  Completed: {len(results)} queries in {wall_time:.1f}s — all errored")
    if errors:
        print(f"  ⚠ Errors: {errors}")
        for r in results:
            if not r.success:
                print(f"    {r.name}: {r.error[:100]}")

    # Per-query-type breakdown
    by_type: dict[str, list[float]] = {}
    for r in results:
        if r.success:
            by_type.setdefault(r.name, []).append(r.latency_ms)

    print()
    print(f"  {'Query':<30} {'Count':>6} {'P50(ms)':>9} {'P95(ms)':>9} {'Avg(ms)':>9}")
    print(f"  {'─' * 30} {'─' * 6} {'─' * 9} {'─' * 9} {'─' * 9}")
    for name in sorted(by_type.keys()):
        lats = by_type[name]
        print(f"  {name:<30} {len(lats):>6} {percentile(lats, 50):>8.0f} "
              f"{percentile(lats, 95):>8.0f} {statistics.mean(lats):>8.0f}")

    return PhaseResult(
        phase="throughput",
        total_queries=len(results),
        total_time_s=wall_time,
        qps=qps,
        latencies_ms=latencies,
        errors=errors,
        results=results,
    )


async def phase_stress(endpoint: str) -> PhaseResult:
    """Phase 3: Stress — escalating concurrency to find limits."""
    print("\n── Phase 3: Stress (escalating concurrency) ──")

    levels = [1, 2, 4, 8]
    all_latencies = []
    all_results = []
    total_time = 0

    print(f"  {'Concurrency':>12} {'Queries':>8} {'Wall(s)':>8} {'QPS':>8} "
          f"{'P50(ms)':>9} {'P95(ms)':>9} {'P99(ms)':>9} {'Errors':>7}")
    print(f"  {'─' * 12} {'─' * 8} {'─' * 8} {'─' * 8} "
          f"{'─' * 9} {'─' * 9} {'─' * 9} {'─' * 7}")

    for c in levels:
        workload = CONCURRENT_QUERIES * 2  # 2 rounds per level
        t0 = time.perf_counter()
        results = await run_query_batch(endpoint, workload, c)
        wall = time.perf_counter() - t0
        total_time += wall

        lats = [r.latency_ms for r in results if r.success]
        errs = sum(1 for r in results if not r.success)
        qps = len(results) / max(wall, 0.001)

        all_latencies.extend(lats)
        all_results.extend(results)

        rejected = sum(1 for r in results if not r.success and "busy" in r.error.lower())
        err_label = f"{errs}" + (f" ({rejected}rej)" if rejected else "")

        print(f"  {c:>12} {len(results):>8} {wall:>7.1f} {qps:>7.1f} "
              f"{percentile(lats, 50):>8.0f} {percentile(lats, 95):>8.0f} "
              f"{percentile(lats, 99):>8.0f} {err_label:>7}")

    return PhaseResult(
        phase="stress",
        total_queries=len(all_results),
        total_time_s=total_time,
        qps=len(all_results) / max(total_time, 0.001),
        latencies_ms=all_latencies,
        errors=sum(1 for r in all_results if not r.success),
        results=all_results,
    )


# ═══════════════════════════════════════════════════════════
#  Main
# ═══════════════════════════════════════════════════════════

async def main():
    parser = argparse.ArgumentParser(description="FlexDB Performance Test")
    parser.add_argument("--concurrency", type=int, default=4,
                        help="Concurrent workers for throughput phase (default: 4)")
    parser.add_argument("--rounds", type=int, default=3,
                        help="Rounds per query in throughput phase (default: 3)")
    parser.add_argument("--phase", choices=["cache", "throughput", "stress", "all"],
                        default="all", help="Run specific phase (default: all)")
    args = parser.parse_args()

    endpoint = os.environ.get("FLEXDB_ENDPOINT", "http://localhost:8090")

    print()
    print("════════════════════════════════════════════════════════════")
    print("  FlexDB Performance Test Suite")
    print(f"  {endpoint}")
    print(f"  concurrency={args.concurrency}  rounds={args.rounds}")
    print("════════════════════════════════════════════════════════════")

    # Verify FlexDB is reachable
    try:
        async with aiohttp.ClientSession() as s:
            async with s.get(f"{endpoint}/ready", timeout=aiohttp.ClientTimeout(total=5)) as r:
                if r.status != 200:
                    print(f"\n  ✗ FlexDB not ready (status {r.status})")
                    sys.exit(1)
                info = await r.json()
                print(f"\n  FlexDB ready — {info.get('tables', '?')} tables registered")
    except Exception as e:
        print(f"\n  ✗ Cannot reach FlexDB: {e}")
        sys.exit(1)

    # Capture metrics before
    metrics_before = await fetch_metrics(endpoint)

    phases = []

    if args.phase in ("cache", "all"):
        phases.append(await phase_cache_warmup(endpoint))

    if args.phase in ("throughput", "all"):
        phases.append(await phase_throughput(endpoint, args.concurrency, args.rounds))

    if args.phase in ("stress", "all"):
        phases.append(await phase_stress(endpoint))

    # Capture metrics after
    metrics_after = await fetch_metrics(endpoint)

    # ─── Summary ───
    print()
    print("════════════════════════════════════════════════════════════")
    print("  Summary")
    print("════════════════════════════════════════════════════════════")

    all_latencies = []
    total_queries = 0
    total_errors = 0
    for p in phases:
        all_latencies.extend(p.latencies_ms)
        total_queries += p.total_queries
        total_errors += p.errors

    print(f"\n  Total queries: {total_queries}")
    print(f"  Total errors:  {total_errors}")
    print(f"  Latency (all): P50={percentile(all_latencies, 50):.0f}ms  "
          f"P95={percentile(all_latencies, 95):.0f}ms  "
          f"P99={percentile(all_latencies, 99):.0f}ms")
    print(f"  Latency range: {min(all_latencies):.0f}ms — {max(all_latencies):.0f}ms")

    # Server-side metrics delta
    def delta(key):
        return metrics_after.get(key, 0) - metrics_before.get(key, 0)

    print(f"\n  Server Metrics Delta:")
    print(f"    queries_ok:      +{delta('flexdb_queries_total{status=\"ok\"}'):.0f}")
    print(f"    queries_error:   +{delta('flexdb_queries_total{status=\"error\"}'):.0f}")
    print(f"    cache_hits:      +{delta('flexdb_cache_hits_total'):.0f}")
    print(f"    cache_misses:    +{delta('flexdb_cache_misses_total'):.0f}")
    print(f"    rows_returned:   +{delta('flexdb_query_rows_returned_total'):.0f}")
    cache_ratio = metrics_after.get("flexdb_cache_hit_ratio", 0)
    print(f"    cache_hit_ratio: {cache_ratio:.1%}")

    print()
    status = "PASSED ✓" if total_errors == 0 else f"DEGRADED ({total_errors} errors)"
    print(f"  Result: {status}")
    print()

    sys.exit(0 if total_errors == 0 else 1)


if __name__ == "__main__":
    asyncio.run(main())
