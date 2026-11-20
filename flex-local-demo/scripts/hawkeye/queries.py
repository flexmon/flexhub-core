#!/usr/bin/env python3
"""Run the HawkEye sample queries (sql/hawkeye_queries.sql) against FlexDB and
print each result as a table (SIMULATION).

    make hawkeye-queries
    python3 scripts/hawkeye/queries.py [--file sql/hawkeye_queries.sql]

Queries are separated by `-- name: <title>` lines. Standard library only.
"""
import argparse
import json
import os
import sys
import time
import urllib.error
import urllib.request

HERE = os.path.dirname(os.path.abspath(__file__))
DEMO = os.path.dirname(os.path.dirname(HERE))
sys.path.insert(0, os.path.join(DEMO, "scripts"))
from query_flexdb import format_table, load_env_port  # noqa: E402


def queries(path):
    title, lines, out = None, [], []
    for line in open(path):
        if line.startswith("-- name:"):
            if title:
                out.append((title, "".join(lines)))
            title, lines = line[len("-- name:"):].strip(), []
        elif title and not line.lstrip().startswith("--"):
            lines.append(line)
    if title:
        out.append((title, "".join(lines)))
    return [(t, q.strip().rstrip(";")) for t, q in out]


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--file", default=os.path.join(DEMO, "sql", "hawkeye_queries.sql"))
    a = ap.parse_args()
    url = f"http://localhost:{load_env_port()}/query"
    failed = 0
    for title, sql in queries(a.file):
        print(f"\n── {title}")
        req = urllib.request.Request(url, data=json.dumps({"sql": sql, "format": "json"}).encode(),
                                     headers={"Content-Type": "application/json"})
        t0 = time.time()
        try:
            body = json.load(urllib.request.urlopen(req, timeout=60))
        except urllib.error.HTTPError as e:
            failed += 1
            print(f"   ✗ HTTP {e.code}: {e.read().decode()[:400]}")
            continue
        except urllib.error.URLError as e:
            sys.exit(f"FlexDB not reachable at {url} ({e.reason}) — make db")
        if "error" in body:
            failed += 1
            print(f"   ✗ {body['error']}")
            continue
        rows = body.get("rows", [])
        cols = body.get("columns") or (list(rows[0].keys()) if rows else [])
        if cols and isinstance(cols[0], dict):
            cols = [c.get("name") for c in cols]
        table = [[r.get(c) for c in cols] if isinstance(r, dict) else r for r in rows]
        print(format_table(cols, table) if table else "   (no rows)")
        print(f"   {len(table)} row(s), {time.time() - t0:.2f} s")
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
