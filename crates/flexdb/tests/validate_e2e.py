#!/usr/bin/env python3
"""
E2E FlexDB Query Validator
==========================
Starts FlexDB locally with the E2E test catalog, runs validation queries
against all 5 datasets (mfb_std, mfb_stream, gfb_std, gfb_stream, h3f_std),
and prints every result for human verification.

Prerequisites:
  1. Generate test data: cargo run --bin gen_e2e_test_data
  2. Build FlexDB:       cargo build --bin flexdb

Usage:
  python3 tests/validate_e2e.py
"""

import subprocess
import time
import json
import sys
import signal
import os

FLEXDB_PORT = 8091  # Use non-default port to avoid conflicts
BASE_URL = f"http://localhost:{FLEXDB_PORT}"

# ── Colors ──
GREEN  = "\033[92m"
RED    = "\033[91m"
YELLOW = "\033[93m"
CYAN   = "\033[96m"
BOLD   = "\033[1m"
RESET  = "\033[0m"

def run_query(sql, label=None):
    """Execute a SQL query against FlexDB and return the parsed JSON."""
    import urllib.request
    req = urllib.request.Request(
        f"{BASE_URL}/query",
        data=json.dumps({"sql": sql, "format": "json"}).encode(),
        headers={"Content-Type": "application/json"},
        method="POST"
    )
    try:
        with urllib.request.urlopen(req, timeout=30) as resp:
            result = json.loads(resp.read().decode())
    except Exception as e:
        return {"error": str(e)}
    return result

def print_result(label, sql, result):
    """Pretty-print a query result."""
    print(f"\n{CYAN}{BOLD}━━━ {label} ━━━{RESET}")
    print(f"  {YELLOW}SQL:{RESET} {sql}")

    if "error" in result:
        print(f"  {RED}ERROR:{RESET} {result['error']}")
        return False

    cols = result.get("columns", [])
    rows = result.get("rows", [])
    elapsed = result.get("elapsed_ms", 0)
    row_count = result.get("row_count", 0)

    if not rows:
        print(f"  {RED}NO ROWS RETURNED{RESET} (elapsed: {elapsed:.1f}ms)")
        return False

    # Print as table
    col_widths = [max(len(str(c)), max(len(str(r[i])) for r in rows)) for i, c in enumerate(cols)]
    header = " │ ".join(str(c).ljust(w) for c, w in zip(cols, col_widths))
    sep = "─┼─".join("─" * w for w in col_widths)
    print(f"  {header}")
    print(f"  {sep}")
    for row in rows:
        line = " │ ".join(str(v).ljust(w) for v, w in zip(row, col_widths))
        print(f"  {line}")
    print(f"  {GREEN}({row_count} rows, {elapsed:.1f}ms){RESET}")
    return True

def wait_for_server(timeout=30):
    """Wait for FlexDB to be ready."""
    import urllib.request
    start = time.time()
    while time.time() - start < timeout:
        try:
            urllib.request.urlopen(f"{BASE_URL}/tables", timeout=2)
            return True
        except Exception:
            time.sleep(0.5)
    return False

def main():
    # ── Start FlexDB ──
    print(f"{BOLD}╔══════════════════════════════════════════════╗{RESET}")
    print(f"{BOLD}║  E2E FlexDB Query Validator                  ║{RESET}")
    print(f"{BOLD}╚══════════════════════════════════════════════╝{RESET}")

    flexdb_dir = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    flexdb_bin = os.path.join(flexdb_dir, "target", "debug", "flexdb")
    if not os.path.exists(flexdb_bin):
        flexdb_bin = os.path.join(flexdb_dir, "target", "release", "flexdb")
    if not os.path.exists(flexdb_bin):
        print(f"{RED}FlexDB binary not found. Run: cargo build --bin flexdb{RESET}")
        sys.exit(1)

    catalog = os.path.join(flexdb_dir, "catalog-e2e.yaml")
    if not os.path.exists(catalog):
        print(f"{RED}Catalog not found: {catalog}{RESET}")
        sys.exit(1)

    env = os.environ.copy()
    env["PORT"] = str(FLEXDB_PORT)

    print(f"\n  Starting FlexDB on port {FLEXDB_PORT}...")
    proc = subprocess.Popen(
        [flexdb_bin, "--catalog", catalog],
        cwd=flexdb_dir,
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
    )

    def cleanup():
        proc.terminate()
        try:
            proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            proc.kill()

    signal.signal(signal.SIGINT, lambda *_: (cleanup(), sys.exit(1)))

    if not wait_for_server():
        print(f"{RED}FlexDB failed to start.{RESET}")
        # Print server output for debugging
        out = proc.stdout.read(4096).decode()
        print(out)
        cleanup()
        sys.exit(1)

    print(f"  {GREEN}FlexDB is ready.{RESET}")
    passed = 0
    failed = 0

    try:
        # ════════════════════════════════════════
        # 1. LIST TABLES
        # ════════════════════════════════════════
        import urllib.request
        resp = urllib.request.urlopen(f"{BASE_URL}/tables", timeout=5)
        tables = json.loads(resp.read().decode())
        table_names = [t["name"] for t in tables.get("tables", [])]
        print(f"\n{BOLD}Registered tables: {table_names}{RESET}")

        # ════════════════════════════════════════
        # 2. MFB STANDARD — static + temporal
        # ════════════════════════════════════════
        tests = [
            ("MFB Std: SELECT specific columns",
             'SELECT device, region, throughput, latency FROM "mfb_std" LIMIT 5'),

            ("MFB Std: SELECT * (row values)",
             'SELECT * FROM "mfb_std" LIMIT 3'),

            ("MFB Std: Aggregation AVG/SUM",
             'SELECT AVG(throughput) as avg_tp, SUM(latency) as sum_lat, COUNT(*) as cnt FROM "mfb_std"'),

            # ════════════════════════════════════════
            # 3. MFB STREAMING — all data types
            # ════════════════════════════════════════
            ("MFB Stream: All data types",
             'SELECT metric_f32, metric_f64, metric_i32, metric_u32, metric_i64, label, event_ts FROM "mfb_stream" LIMIT 5'),

            ("MFB Stream: SELECT *",
             'SELECT * FROM "mfb_stream" LIMIT 3'),

            ("MFB Stream: Aggregation on types",
             'SELECT AVG(metric_f32) as avg_f32, SUM(metric_i32) as sum_i32, COUNT(DISTINCT label) as distinct_labels FROM "mfb_stream"'),

            # ════════════════════════════════════════
            # 4. GFB STANDARD — geometry + static
            # ════════════════════════════════════════
            ("GFB Std: Geometry + static columns",
             'SELECT mac_address, provider, longitude, latitude, altitude, speed FROM "gfb_std" LIMIT 5'),

            ("GFB Std: SELECT * (geometry check)",
             'SELECT * FROM "gfb_std" LIMIT 3'),

            ("GFB Std: Aggregation on geometry",
             'SELECT AVG(longitude) as avg_lon, AVG(latitude) as avg_lat, MAX(altitude) as max_alt FROM "gfb_std"'),

            # ════════════════════════════════════════
            # 5. GFB STREAMING — geometry + dict
            # ════════════════════════════════════════
            ("GFB Stream: Geometry + string fields",
             'SELECT longitude, latitude, altitude, speed, flight_status, beam_id FROM "gfb_stream" LIMIT 5'),

            ("GFB Stream: SELECT *",
             'SELECT * FROM "gfb_stream" LIMIT 3'),

            ("GFB Stream: Aggregation",
             'SELECT AVG(speed) as avg_speed, MIN(beam_id) as min_beam, MAX(beam_id) as max_beam, COUNT(*) as cnt FROM "gfb_stream"'),

            # ════════════════════════════════════════
            # 6. H3F STANDARD — hex grid + temporal
            # ════════════════════════════════════════
            ("H3F Std: Cell + temporal columns",
             'SELECT h3_cell_id, demand, revenue, region FROM "h3f_std" LIMIT 5'),

            ("H3F Std: SELECT *",
             'SELECT * FROM "h3f_std" LIMIT 3'),

            ("H3F Std: Aggregation",
             'SELECT AVG(demand) as avg_demand, SUM(revenue) as sum_revenue, COUNT(DISTINCT region) as regions FROM "h3f_std"'),
        ]

        for label, sql in tests:
            result = run_query(sql, label)
            ok = print_result(label, sql, result)
            if ok:
                passed += 1
            else:
                failed += 1

    finally:
        cleanup()

    # ── Summary ──
    print(f"\n{BOLD}{'='*50}{RESET}")
    print(f"  {GREEN}PASSED: {passed}{RESET}")
    if failed > 0:
        print(f"  {RED}FAILED: {failed}{RESET}")
    print(f"{BOLD}{'='*50}{RESET}")

    sys.exit(1 if failed > 0 else 0)

if __name__ == "__main__":
    main()
