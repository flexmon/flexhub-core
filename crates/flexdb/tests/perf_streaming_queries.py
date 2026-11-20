#!/usr/bin/env python3
"""
FlexDB Streaming Performance Test
==================================
Queries 4 live FlexStream datasets on the K8s-deployed FlexDB.
Time windows are derived from NOW (current wall-clock) backwards.

Features:
  • Cold + warm timing for every query (run twice, report both)
  • Bytes-scanned vs total-shard-size for column-pruning evaluation
  • Per-table summary report with latency, rows, pruning ratio
  • Result validation: fails if streaming queries return 0 rows

Usage:
    python3 tests/perf_streaming_queries.py [--url URL] [--validate] [--window 15m]
"""

import argparse, json, sys, time
from datetime import datetime, timedelta, timezone

try:
    import requests
except ImportError:
    sys.exit("pip install requests")

# ── Defaults ────────────────────────────────────────────────────────────────
DEFAULT_URL = "http://localhost:8090"
TIMEOUT = 120

# ── Time helpers ────────────────────────────────────────────────────────────
REFERENCE_TIME = datetime.now(timezone.utc)

def set_reference_time(iso_str):
    """Set the reference time from a /tables max_timestamp (ISO-8601)."""
    global REFERENCE_TIME
    REFERENCE_TIME = datetime.fromisoformat(iso_str.replace('Z', '+00:00'))

def ts(minutes_ago=0):
    """ISO-8601 timestamp for `minutes_ago` before REFERENCE_TIME."""
    dt = REFERENCE_TIME - timedelta(minutes=minutes_ago)
    return dt.strftime("%Y-%m-%dT%H:%M:%S")

def time_filter(minutes):
    """SQL fragment: _epoch_start >= <minutes ago> AND _epoch_end <= <ref>."""
    return (
        f"_epoch_start >= CAST('{ts(minutes)}' AS TIMESTAMP) "
        f"AND _epoch_end <= CAST('{ts(0)}' AS TIMESTAMP)"
    )


# ═════════════════════════════════════════════════════════════════════════════
# FlexDB Client
# ═════════════════════════════════════════════════════════════════════════════
class FlexDBClient:
    def __init__(self, url):
        self.url = f"{url}/query"
        self.results = []
        self.validate_mode = False
        self.default_window = 60

    def query(self, table, label, sql):
        """Run a query twice (cold/warm), record timings, return JSON data."""
        payload = {"sql": sql, "format": "json"}
        try:
            r1 = requests.post(self.url, json=payload, timeout=TIMEOUT)
            cold_ms = r1.elapsed.total_seconds() * 1000
            r2 = requests.post(self.url, json=payload, timeout=TIMEOUT)
            warm_ms = r2.elapsed.total_seconds() * 1000
        except requests.exceptions.Timeout:
            print(f"  ❌ {label:50s} TIMEOUT ({TIMEOUT}s)")
            self.results.append((table, label, 0, 0, 0, 0, "ERROR"))
            return None
        except Exception as e:
            print(f"  ❌ {label:50s} {e}")
            self.results.append((table, label, 0, 0, 0, 0, "ERROR"))
            return None

        data = r2.json() if r2.status_code == 200 else {}
        rows = data.get("row_count", 0)
        scanned = data.get("bytes_scanned", 0)
        
        speedup = f"{cold_ms/warm_ms:.1f}×" if warm_ms > 0 and cold_ms > warm_ms * 1.15 else "—"
        cache_note = f" ({speedup} cache)" if speedup != "—" else ""
        status_icon = "✅" if rows > 0 else "⚠️"

        print(f"  {status_icon} {label:50s} cold={cold_ms:7.0f}ms  warm={warm_ms:7.0f}ms  rows={rows:<8} bytes={scanned}{cache_note}")

        self.results.append((table, label, cold_ms, warm_ms, rows, scanned, "OK" if r2.status_code == 200 else "ERROR"))
        return data

    def print_top_rows(self, data, n=10):
        """Print first n rows of result in compact format."""
        cols = data.get("columns", [])
        rows = data.get("rows", [])
        if not cols:
            return
        print(f"     Columns: {', '.join(cols)}")
        for row in rows[:n]:
            vals = [str(v) for v in row]
            print(f"       {vals}")

    def validate(self, data, label, expected_min=1):
        """Validate that a query returned at least expected_min rows of actual data."""
        if not data:
            print(f"     ❌ VALIDATION FAIL: no response for {label}")
            return False
        rows = data.get("rows", [])
        cnt = data.get("row_count", 0)
        # For COUNT(*) queries, check the value itself
        if cnt == 1 and len(rows) == 1 and len(rows[0]) == 1:
            val = rows[0][0]
            if isinstance(val, (int, float)) and val > 0:
                print(f"     ✅ VALIDATED: {val:,} records")
                return True
            else:
                print(f"     ❌ VALIDATION FAIL: COUNT(*)={val}, expected > 0")
                return False
        if cnt >= expected_min:
            print(f"     ✅ VALIDATED: {cnt} result rows")
            return True
        print(f"     ❌ VALIDATION FAIL: {cnt} rows, expected >= {expected_min}")
        return False

    def print_summary(self):
        """Print per-table summary."""
        print(f"\n{'═'*100}")
        print(f"  SUMMARY")
        print(f"{'═'*100}")

        # Group by table
        tables = {}
        for r in self.results:
            tables.setdefault(r[0], []).append(r)

        total_cold = 0
        total_warm = 0
        for table, results in tables.items():
            cold_sum = sum(r[2] for r in results)
            warm_sum = sum(r[3] for r in results)
            total_cold += cold_sum
            total_warm += warm_sum
            speedup = f"{cold_sum/warm_sum:.1f}×" if warm_sum > 0 and cold_sum > warm_sum * 1.1 else "—"
            print(f"\n  ┌─ {table}")
            print(f"  │ {'Query':52s} {'Cold':>8s} {'Warm':>8s} {'Speedup':>8s} {'Rows':>8s} {'Scanned':>10s} Status")
            print(f"  │ {'─'*52} {'─'*8} {'─'*8} {'─'*8} {'─'*8} {'─'*10} {'─'*6}")
            for r in results:
                s = f"{r[2]/r[3]:.1f}×" if r[3] > 0 and r[2] > r[3] * 1.15 else "—"
                status = "✅" if r[4] > 0 else ("❌" if r[6] == "ERROR" else "⚠️")
                print(f"  │ {r[1]:52s} {r[2]:7.0f}ms {r[3]:7.0f}ms {s:>8s} {r[4]:>8} {r[5]:>10} {status}")
            print(f"  │ {'SUBTOTAL':52s} {cold_sum:7.0f}ms {warm_sum:7.0f}ms {speedup:>8s}")
            print(f"  └{'─'*99}")

        print(f"\n  {'TOTAL':54s} {total_cold:7.0f}ms {total_warm:7.0f}ms")
        errors = sum(1 for r in self.results if r[6] == "ERROR")
        zero_rows = sum(1 for r in self.results if r[4] == 0 and r[6] != "ERROR")
        print(f"  Queries: {len(self.results)}  Errors: {errors}  Zero-row: {zero_rows}")

        if errors:
            print(f"\n  💥 {errors} queries failed!")
        elif zero_rows:
            print(f"\n  ⚠️  {zero_rows} queries returned 0 rows")
        else:
            print(f"\n  🎉 All {len(self.results)} queries returned data!")


# ═════════════════════════════════════════════════════════════════════════════
# Test Suites
# ═════════════════════════════════════════════════════════════════════════════

def test_ipfix(c):
    T = "ipfix_usage"
    print(f"\n{'━'*100}")
    print(f"  1. IPFIX USAGE METRICS  ({T})")
    print(f"  Window: {ts(c.default_window)} → {ts(0)}")
    print(f"{'━'*100}")

    tf = time_filter(c.default_window)
    data = c.query(T, f"[1a] record count ({c.default_window}min)",
        f'SELECT COUNT(*) as total_records FROM "{T}" WHERE {tf}')
    if c.validate_mode: c.validate(data, f"count {c.default_window}min")

    data = c.query(T, f"[1b] top incoming_octets by mt_mac ({c.default_window}min)",
        f"""SELECT mt_mac, SUM(incoming_octets) as total_incoming_octets
        FROM "{T}"
        WHERE {tf} AND mt_mac != '000000000000'
        GROUP BY mt_mac ORDER BY total_incoming_octets DESC LIMIT 10""")
    if data: c.print_top_rows(data, 3)

def test_metrics(c):
    TABLES = [("metrics_stream-flq", "FLQ"), ("metrics_stream-rlq", "RLQ")]
    print(f"\n{'━'*100}")
    print(f"  2. METRICS STREAM  (FLQ + RLQ)")
    print(f"  Window: {ts(c.default_window)} → {ts(0)}")
    print(f"{'━'*100}")
    for T, short in TABLES:
        tf = time_filter(c.default_window)
        data = c.query(T, f"[2a] {short} bytes by msid ({c.default_window}min)",
            f"""SELECT msid, SUM(bytes_count) as total_bytes
            FROM "{T}" WHERE {tf} GROUP BY msid ORDER BY total_bytes DESC LIMIT 10""")
        if data: c.print_top_rows(data, 3)

def test_taw_smac(c):
    T = "taw_smac"
    print(f"\n{'━'*100}")
    print(f"  3. TERMINAL AVERAGE WEIGHT — SMAC  ({T})")
    print(f"  Window: {ts(c.default_window)} → {ts(0)}")
    print(f"{'━'*100}")
    tf = time_filter(c.default_window)
    data = c.query(T, f"[3a] full records ({c.default_window}min)",
        f'SELECT * FROM "{T}" WHERE {tf} LIMIT 10')
    if data: c.print_top_rows(data, 3)

def test_ndr(c):
    T = "flight_tracks"
    print(f"\n{'━'*100}")
    print(f"  4. NDR FLIGHT TRACKS  ({T})")
    print(f"  Window: {ts(c.default_window)} → {ts(0)}")
    print(f"{'━'*100}")
    tf = time_filter(c.default_window)
    data = c.query(T, f"[4a] record count ({c.default_window}min)",
        f'SELECT COUNT(*) as total_records FROM "{T}" WHERE {tf}')
    if c.validate_mode: c.validate(data, "ndr count")


# ═════════════════════════════════════════════════════════════════════════════
# Main
# ═════════════════════════════════════════════════════════════════════════════
def main():
    parser = argparse.ArgumentParser(description="FlexDB Streaming Performance Test")
    parser.add_argument("--url", default=DEFAULT_URL, help="FlexDB base URL")
    parser.add_argument("--validate", action="store_true", help="Exit with 1 if any streaming query returns 0 rows")
    parser.add_argument("--window", default="60m", help="Default time window (e.g. 10m, 1h)")
    args = parser.parse_args()

    url = args.url.rstrip("/")
    if not url.startswith("http"):
        url = f"http://{url}"

    print(f"╔{'═'*98}╗")
    print(f"║  FlexDB Streaming Performance Test — Cold/Warm + Pruning Analysis{' '*31}║")
    print(f"║  Target: {url:<87} ║")
    now_str = REFERENCE_TIME.strftime('%Y-%m-%d %H:%M:%S UTC')
    print(f"║  Now:    {now_str:<87} ║")
    print(f"╚{'═'*98}╝")

    client = FlexDBClient(url)

    # Health check
    try:
        r = requests.get(f"{url}/health", timeout=10)
        print(f"\n  Health:  {r.status_code} OK")
    except Exception as e:
        print(f"\n  ❌ Cannot reach FlexDB at {url}: {e}")
        sys.exit(1)

    # Table inventory + streaming epoch discovery
    max_ts = None
    try:
        r = requests.get(f"{url}/tables", timeout=10)
        tables = r.json()
        table_list = tables if isinstance(tables, list) else tables.get("tables", [])
        print(f"  Tables:  {len(table_list)} registered")
        for t in table_list:
            if isinstance(t, dict):
                name = t.get("name", "?")
                si = t.get("streaming")
                if si:
                    max_ts_str = si.get("max_timestamp")
                    if max_ts_str and (max_ts is None or max_ts_str > max_ts):
                        max_ts = max_ts_str
    except Exception:
        print("  Tables:  (could not fetch)")

    if max_ts:
        set_reference_time(max_ts)
        print(f"\n  📡 Streaming data window discovered from /tables")
        print(f"     Max timestamp: {max_ts}")
        print(f"     Reference:     {REFERENCE_TIME.strftime('%Y-%m-%d %H:%M:%S UTC')}")
    else:
        print(f"\n  ⚠️  No streaming epoch bounds found, using wall-clock NOW")

    client.validate_mode = args.validate
    window_str = args.window.lower()
    if window_str.endswith("h"):
        client.default_window = int(window_str[:-1]) * 60
    else:
        client.default_window = int(window_str.rstrip("m"))
    print(f"  Window:   {client.default_window} minutes")

    test_ipfix(client)
    test_metrics(client)
    test_taw_smac(client)
    test_ndr(client)

    client.print_summary()
    
    errors = sum(1 for r in client.results if r[6] == "ERROR")
    if client.validate_mode:
        zero_rows = sum(1 for r in client.results if r[4] == 0)
        if zero_rows:
            print(f"\n  ❌ VALIDATION FAILED: {zero_rows} queries returned 0 rows")
            sys.exit(1)
    
    sys.exit(1 if errors else 0)


if __name__ == "__main__":
    main()
