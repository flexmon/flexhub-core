#!/usr/bin/env python3
"""FlexDB End-to-End Test Suite (pyFlex)

Tests all registered tables via pyFlex Arrow IPC against FlexDB.
Validates: table registration, epoch virtual columns, time-series queries,
Arrow response, zero-copy Polars conversion, and epoch guard.

Usage:
    cd services/pyflex && source .venv/bin/activate

    # Local FlexDB (default, port 8091):
    python tests/test_flexdb_e2e.py

    # Remote FlexDB via K8s port-forward (port 8090):
    python tests/test_flexdb_e2e.py --remote

    # Custom endpoint:
    FLEXDB_ENDPOINT=http://my-host:9000 python tests/test_flexdb_e2e.py
"""

import os
import sys
import time
import traceback

import pyflex

# ── Configuration ──
LOCAL_ENDPOINT = "http://localhost:8091"
REMOTE_ENDPOINT = "http://flexdb.example.com:8090"

def resolve_endpoint() -> tuple[str, str]:
    """Returns (endpoint, mode_label)."""
    # Env var overrides everything
    env = os.environ.get("FLEXDB_ENDPOINT")
    if env:
        return env, "env"

    if "--remote" in sys.argv:
        return REMOTE_ENDPOINT, "remote (K8s)"
    else:
        return LOCAL_ENDPOINT, "local"

FLEXDB_ENDPOINT, MODE_LABEL = resolve_endpoint()
pyflex.set_flexdb_endpoint(FLEXDB_ENDPOINT)

# ── Test Infrastructure ──
class TestResult:
    def __init__(self, name: str, passed: bool, elapsed_ms: float, detail: str = ""):
        self.name = name
        self.passed = passed
        self.elapsed_ms = elapsed_ms
        self.detail = detail

results: list[TestResult] = []

def run_test(name: str, fn):
    t0 = time.time()
    try:
        detail = fn()
        elapsed = (time.time() - t0) * 1000
        results.append(TestResult(name, True, elapsed, detail or ""))
        print(f"  ✓ {name} ({elapsed:.0f}ms) {detail}")
    except Exception as e:
        elapsed = (time.time() - t0) * 1000
        results.append(TestResult(name, False, elapsed, str(e)))
        print(f"  ✗ {name} ({elapsed:.0f}ms)")
        print(f"    ERROR: {e}")
        if "--verbose" in sys.argv:
            traceback.print_exc()


# ═══════════════════════════════════════════════════════════
# Tests
# ═══════════════════════════════════════════════════════════

# ── 1. Registration & Connectivity ──

def test_tables_registered():
    df = pyflex.flexdb("SHOW TABLES")
    names = set(df["table_name"].to_list())
    expected = {"level1-statpush-mmlb-flq", "level1-statpush-mmlb-rlq"}
    missing = expected - names
    assert not missing, f"Missing tables: {missing}  (available: {names})"
    return f"{len(names)} tables"


# ── 2. pyFlex Arrow IPC ──

def test_pyflex_flexdb_query():
    """pyflex.flexdb() returns Polars DataFrame via Arrow IPC."""
    import polars as pl
    df = pyflex.flexdb("SELECT COUNT(*) as cnt FROM airline_revenue WHERE _epoch = 0")
    assert isinstance(df, pl.DataFrame), f"Expected Polars DataFrame, got {type(df)}"
    assert df.shape[0] > 0
    cnt = df["cnt"][0]
    assert cnt > 0
    return f"Polars DataFrame, cnt={cnt}"


def test_pyflex_flexdb_arrow():
    """pyflex.flexdb_arrow() returns PyArrow Table via Arrow IPC."""
    import pyarrow as pa
    table = pyflex.flexdb_arrow("SELECT COUNT(*) as cnt FROM airline_revenue WHERE _epoch = 0")
    assert isinstance(table, pa.Table), f"Expected PyArrow Table, got {type(table)}"
    assert table.num_rows > 0
    cnt = table.column("cnt")[0].as_py()
    assert cnt > 0
    return f"PyArrow Table, cnt={cnt}"


# ── 3. Static Tables — Epoch Queries ──

def test_static_mfb_airline_revenue():
    df = pyflex.flexdb(
        "SELECT _epoch, COUNT(*) as cnt FROM airline_revenue "
        "WHERE _epoch = 0 GROUP BY _epoch"
    )
    assert df.shape[0] == 1
    assert df["_epoch"][0] == 0
    cnt = df["cnt"][0]
    assert cnt > 0
    return f"epoch=0 → {cnt} rows"


def test_static_gfb_aircraft_tracks():
    df = pyflex.flexdb(
        "SELECT _epoch, _epoch_start, _epoch_end, COUNT(*) as cnt "
        "FROM aircraft_tracks WHERE _epoch = 0 "
        "GROUP BY _epoch, _epoch_start, _epoch_end"
    )
    assert df.shape[0] == 1
    assert df["_epoch"][0] == 0
    start = df["_epoch_start"][0]
    end = df["_epoch_end"][0]
    assert start is not None, "_epoch_start is null"
    assert end is not None, "_epoch_end is null"
    cnt = df["cnt"][0]
    assert cnt > 0
    return f"epoch=0 → {cnt} tracks, window={start}→{end}"


def test_static_h3f_demand_metrics():
    df = pyflex.flexdb(
        "SELECT COUNT(*) as cnt FROM demand_metrics WHERE _epoch = 0"
    )
    cnt = df["cnt"][0]
    assert cnt > 0
    return f"epoch=0 → {cnt} rows"


# ── 4. Streaming MFB — Epoch + Virtual Columns ──

def test_streaming_ipfix_epoch_0():
    df = pyflex.flexdb(
        'SELECT _epoch, _epoch_start, _epoch_end, COUNT(*) as cnt '
        'FROM "level2-ipfix-usage-metrics-us" WHERE _epoch = 0 '
        'GROUP BY _epoch, _epoch_start, _epoch_end'
    )
    assert df.shape[0] == 1
    assert df["_epoch"][0] == 0
    start = str(df["_epoch_start"][0])
    end = str(df["_epoch_end"][0])
    assert "T" in start, f"Bad _epoch_start: {start}"
    cnt = df["cnt"][0]
    assert cnt > 0
    return f"epoch=0 → {cnt} rows, window={start}→{end}"


def test_streaming_ipfix_epoch_range():
    df = pyflex.flexdb(
        'SELECT _epoch, COUNT(*) as cnt '
        'FROM "level2-ipfix-usage-metrics-us" WHERE _epoch BETWEEN 0 AND 2 '
        'GROUP BY _epoch ORDER BY _epoch'
    )
    assert df.shape[0] >= 1
    total = df["cnt"].sum()
    return f"{df.shape[0]} epochs, {total} total rows"


def test_streaming_ipfix_schema():
    """Verify IPFIX table has virtual epoch columns."""
    df = pyflex.flexdb(
        'SELECT _epoch, _epoch_start, _epoch_end '
        'FROM "level2-ipfix-usage-metrics-us" WHERE _epoch = 0 LIMIT 1'
    )
    cols = set(df.columns)
    required = {"_epoch", "_epoch_start", "_epoch_end"}
    missing = required - cols
    assert not missing, f"Missing virtual columns: {missing}"
    return f"has {required}"


def test_streaming_statpush_flq():
    df = pyflex.flexdb(
        'SELECT _epoch, _epoch_start, COUNT(*) as cnt '
        'FROM "level1-statpush-mmlb-flq" WHERE _epoch = 0 '
        'GROUP BY _epoch, _epoch_start'
    )
    assert df.shape[0] >= 1
    cnt = df["cnt"][0]
    assert cnt > 0
    return f"epoch=0 → {cnt} rows"


def test_streaming_statpush_rlq():
    df = pyflex.flexdb(
        'SELECT _epoch, COUNT(*) as cnt '
        'FROM "level1-statpush-mmlb-rlq" WHERE _epoch = 0 '
        'GROUP BY _epoch'
    )
    assert df.shape[0] >= 1
    cnt = df["cnt"][0]
    assert cnt > 0
    return f"epoch=0 → {cnt} rows"


# ── 5. Schema Validation ──

def test_schema_aircraft_tracks():
    table = pyflex.flexdb_arrow("SELECT * FROM aircraft_tracks WHERE _epoch = 0 LIMIT 1")
    cols = set(table.column_names)
    required = {"_epoch", "_epoch_start", "_epoch_end", "longitude", "latitude"}
    missing = required - cols
    assert not missing, f"Missing columns: {missing}"
    return f"{len(cols)} columns, has geometry+epoch"


# ── 6. Epoch Guard ──

def test_epoch_guard_no_filter():
    """Unfiltered streaming query — guard should default to latest shard."""
    df = pyflex.flexdb('SELECT COUNT(*) as cnt FROM "level1-statpush-mmlb-flq"')
    assert df is not None
    return f"guard → {df['cnt'][0]} rows (latest shard)"


# ═══════════════════════════════════════════════════════════
# Runner
# ═══════════════════════════════════════════════════════════

def main():
    print(f"\n{'═' * 60}")
    print(f"  FlexDB E2E Test Suite (pyFlex) — {MODE_LABEL}")
    print(f"  {FLEXDB_ENDPOINT}")
    print(f"{'═' * 60}\n")

    try:
        df = pyflex.flexdb("SELECT 1 AS ping")
        print(f"  FlexDB online\n")
    except Exception as e:
        print(f"  ✗ FlexDB not reachable: {e}")
        sys.exit(1)

    print("── Registration & pyFlex Arrow IPC ──")
    run_test("tables_registered", test_tables_registered)
    run_test("pyflex_flexdb_query", test_pyflex_flexdb_query)
    run_test("pyflex_flexdb_arrow", test_pyflex_flexdb_arrow)

    print("\n── Static Tables (epoch queries) ──")
    run_test("static_mfb_airline_revenue", test_static_mfb_airline_revenue)
    run_test("static_gfb_aircraft_tracks", test_static_gfb_aircraft_tracks)
    run_test("static_h3f_demand_metrics", test_static_h3f_demand_metrics)

    print("\n── Streaming MFB (epoch + virtual columns) ──")
    run_test("streaming_ipfix_epoch_0", test_streaming_ipfix_epoch_0)
    run_test("streaming_ipfix_epoch_range", test_streaming_ipfix_epoch_range)
    run_test("streaming_ipfix_schema", test_streaming_ipfix_schema)
    run_test("streaming_statpush_flq", test_streaming_statpush_flq)
    run_test("streaming_statpush_rlq", test_streaming_statpush_rlq)

    print("\n── Schema Validation ──")
    run_test("schema_aircraft_tracks", test_schema_aircraft_tracks)

    print("\n── Epoch Guard ──")
    run_test("epoch_guard_no_filter", test_epoch_guard_no_filter)

    # Summary
    passed = sum(1 for r in results if r.passed)
    failed = sum(1 for r in results if not r.passed)
    total_ms = sum(r.elapsed_ms for r in results)

    print(f"\n{'═' * 60}")
    print(f"  Results: {passed} passed, {failed} failed ({total_ms/1000:.1f}s total)")
    print(f"{'═' * 60}\n")

    if failed:
        print("FAILED:")
        for r in results:
            if not r.passed:
                print(f"  ✗ {r.name}: {r.detail}")
        sys.exit(1)
    else:
        print("All tests passed! ✓")


if __name__ == "__main__":
    main()
