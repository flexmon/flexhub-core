#!/usr/bin/env python3
"""Query the local FlexDB instance over HTTP using standard Python (no external dependencies).

Sends SQL queries via POST to FlexDB's /query HTTP endpoint and prints formatted
results along with query execution stats and the equivalent curl command.

Usage:
  python3 scripts/query_flexdb.py
  python3 scripts/query_flexdb.py "SELECT storm_band, MIN(sea_level_pressure_hpa) AS pressure_min FROM l1_iot WHERE _epoch_start >= now() - INTERVAL '5 minutes' GROUP BY storm_band"
  python3 scripts/query_flexdb.py --tables
  python3 scripts/query_flexdb.py --health
  python3 scripts/query_flexdb.py --curl "SELECT * FROM l1_iot WHERE _epoch_start >= now() - INTERVAL '1 minute' LIMIT 5"
"""

import argparse
import json
import os
import sys
import urllib.error
import urllib.parse
import urllib.request


def load_env_port():
    """Attempt to parse HOST_FLEXDB_PORT from .env in the same or parent directory."""
    for path in [".env", "../.env", os.path.join(os.path.dirname(__file__), "../.env")]:
        if os.path.exists(path):
            try:
                with open(path, "r") as f:
                    for line in f:
                        line = line.strip()
                        if line.startswith("HOST_FLEXDB_PORT="):
                            return line.split("=", 1)[1].strip()
            except Exception:
                pass
    return "18090"


def format_table(columns, rows):
    """Format columns and rows into a clean ASCII table."""
    if not columns:
        return "(empty result set)"

    # Convert all cells to strings
    str_rows = [[str(v) if v is not None else "NULL" for v in row] for row in rows]

    # Calculate column widths
    col_widths = [len(col) for col in columns]
    for row in str_rows:
        for i, val in enumerate(row):
            if i < len(col_widths):
                col_widths[i] = max(col_widths[i], len(val))

    # Build borders and rows
    sep_line = "+-" + "-+-".join("-" * w for w in col_widths) + "-+"
    header_line = "| " + " | ".join(col.ljust(w) for col, w in zip(columns, col_widths)) + " |"

    lines = [sep_line, header_line, sep_line]
    for row in str_rows:
        row_str = "| " + " | ".join(val.rjust(w) if val.replace(".", "", 1).isdigit() else val.ljust(w)
                                    for val, w in zip(row, col_widths)) + " |"
        lines.append(row_str)
    lines.append(sep_line)
    return "\n".join(lines)


def get_equivalent_curl(endpoint, sql):
    """Generate the equivalent copy-pasteable curl command."""
    payload = json.dumps({"sql": sql, "format": "json"})
    return f"curl -sS -X POST {endpoint}/query \\\n  -H 'Content-Type: application/json' \\\n  -d '{payload}'"


def execute_query(endpoint, sql, show_curl=False, raw=False):
    """Execute SQL query against FlexDB /query endpoint."""
    url = f"{endpoint}/query"
    payload = {"sql": sql, "format": "json"}
    data = json.dumps(payload).encode("utf-8")

    if show_curl:
        print("\nEquivalent curl command:")
        print("─" * 60)
        print(get_equivalent_curl(endpoint, sql))
        print("─" * 60 + "\n")

    req = urllib.request.Request(
        url,
        data=data,
        headers={"Content-Type": "application/json", "Accept": "application/json"}
    )

    try:
        with urllib.request.urlopen(req) as response:
            body = response.read().decode("utf-8")
            if raw:
                print(body)
                return

            result = json.loads(body)
            columns = result.get("columns", [])
            rows = result.get("rows", [])
            row_count = result.get("row_count", len(rows))
            elapsed_ms = result.get("elapsed_ms", 0.0)
            rows_scanned = result.get("rows_scanned", 0)
            bytes_scanned = result.get("bytes_scanned", 0)

            print(format_table(columns, rows))
            print(f"\n{row_count} row(s) in {elapsed_ms:.2f} ms "
                  f"(scanned {rows_scanned:,} rows, {bytes_scanned / (1024 * 1024):.2f} MB)\n")

    except urllib.error.HTTPError as e:
        error_body = e.read().decode("utf-8")
        print(f"FlexDB error (HTTP {e.code}):", file=sys.stderr)
        try:
            err_json = json.loads(error_body)
            print(json.dumps(err_json, indent=2), file=sys.stderr)
        except Exception:
            print(error_body, file=sys.stderr)
        sys.exit(1)
    except urllib.error.URLError as e:
        print(f"Failed to connect to FlexDB at {url}: {e.reason}", file=sys.stderr)
        print("Is the local demo running? Start it with: make demo", file=sys.stderr)
        sys.exit(1)


def check_health(endpoint):
    """Check GET /health endpoint."""
    url = f"{endpoint}/health"
    try:
        with urllib.request.urlopen(url) as response:
            data = json.loads(response.read().decode("utf-8"))
            print(f"FlexDB Health ({url}):")
            print(json.dumps(data, indent=2))
    except Exception as e:
        print(f"Health check failed for {url}: {e}", file=sys.stderr)
        sys.exit(1)


def list_tables(endpoint):
    """List tables via GET /tables endpoint."""
    url = f"{endpoint}/tables"
    try:
        with urllib.request.urlopen(url) as response:
            data = json.loads(response.read().decode("utf-8"))
            tables = data.get("tables", [])
            print(f"\nTables served by FlexDB ({len(tables)} found):")
            print("─" * 40)
            for t in tables:
                name = t.get("name") if isinstance(t, dict) else str(t)
                print(f" • {name}")
            print()
    except Exception as e:
        print(f"Failed to fetch tables from {url}: {e}", file=sys.stderr)
        sys.exit(1)


def main():
    default_port = load_env_port()
    default_endpoint = f"http://localhost:{default_port}"

    parser = argparse.ArgumentParser(
        description="Query the running FlexDB instance via HTTP from local Python."
    )
    parser.add_argument(
        "sql_pos",
        nargs="?",
        help="SQL statement to execute (positional)"
    )
    parser.add_argument(
        "-s", "--sql",
        help="SQL statement to execute"
    )
    parser.add_argument(
        "-e", "--endpoint",
        default=os.environ.get("FLEXDB_ENDPOINT", default_endpoint),
        help=f"FlexDB HTTP endpoint (default: {default_endpoint})"
    )
    parser.add_argument(
        "--tables",
        action="store_true",
        help="List available tables via GET /tables"
    )
    parser.add_argument(
        "--health",
        action="store_true",
        help="Check FlexDB health via GET /health"
    )
    parser.add_argument(
        "--curl",
        action="store_true",
        help="Print equivalent curl command for the query"
    )
    parser.add_argument(
        "--raw",
        action="store_true",
        help="Print raw JSON response from FlexDB"
    )

    args = parser.parse_args()
    endpoint = args.endpoint.rstrip("/")

    if args.health:
        check_health(endpoint)
        return

    if args.tables:
        list_tables(endpoint)
        return

    sql = args.sql or args.sql_pos
    if not sql:
        # Default demonstration query if no query was specified.
        # Time-scoped to the last 5 minutes — Flex datasets span days, so target a
        # window instead of scanning everything.
        sql = (
            "SELECT storm_band, "
            "       COUNT(DISTINCT sensor_id)             AS sensors, "
            "       ROUND(MIN(sea_level_pressure_hpa), 1) AS pressure_min_hpa, "
            "       ROUND(MAX(wind_speed_ms), 1)          AS wind_max_ms "
            "FROM l1_iot "
            "WHERE _epoch_start >= now() - INTERVAL '5 minutes' "
            "  AND mission_state IS NOT NULL "
            "GROUP BY storm_band "
            "ORDER BY pressure_min_hpa"
        )
        print(f"Executing default showcase query (last 5 minutes) against {endpoint}:\n")

    execute_query(endpoint, sql, show_curl=args.curl, raw=args.raw)


if __name__ == "__main__":
    main()
