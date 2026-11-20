#!/usr/bin/env python3
"""
PyFlex SQL Example: Same query as query_latest_ipfix.py but using DataFusion SQL.

Uses FlexDataset.sql() which runs SQL via DataFusion — the same SQL engine
used by FlexDB in production. Data is registered as a table named "data".
"""

from datetime import datetime, timezone

import pyflex
import polars as pl

pl.Config.set_tbl_cols(-1)
pl.Config.set_tbl_rows(-1)
pl.Config.set_tbl_width_chars(200)

IPFIX_PATH = "gs://my-bucket/data/level2-ipfix-usage-metrics-us/"

# ── 1. Open + select latest 10 minutes ──
print("Opening IPFIX dataset...")
ds = pyflex.open(IPFIX_PATH)
print(ds)

time_span = ds.time_span
if not time_span:
    print("No data found.")
    exit(1)

min_ts, max_ts = time_span
fmt = lambda ts: datetime.fromtimestamp(ts, tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
print(f"  Earliest: {min_ts}  ({fmt(min_ts)})")
print(f"  Latest:   {max_ts}  ({fmt(max_ts)})")

latest = ds.time_range(str(max_ts - 540), str(max_ts + 1))
print(f"\nLast 10 minutes: {latest.file_count} files")
print(latest.explain())

# ── 2. Top 10 MTs by total octets (DataFusion SQL) ──
result = latest.sql("""
    SELECT
        mt_mac,
        ROUND(SUM(CAST(incoming_octets AS DOUBLE) + CAST(outgoing_octets AS DOUBLE)) / 1000000000.0, 3) AS total_gb,
        COUNT(*) AS record_count
    FROM data
    WHERE mt_mac != '000000000000'
    GROUP BY mt_mac
    ORDER BY total_gb DESC
    LIMIT 10
""", allow_full_scan=True)

print("Top 10 MTs by total octets (DataFusion SQL):")
print(result)
