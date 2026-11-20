#!/usr/bin/env python3
"""
PyFlex Example: Query the latest 10 epochs of IPFIX data from GCS.

Demonstrates:
  - Opening a GCS dataset with pyflex.open()
  - Inspecting the manifest (file count, time span, total size)
  - Using time_range() to select only the latest 10 files
  - Using explain() to preview the query plan
  - Collecting into a Polars DataFrame
  - Running aggregations on the result
"""

from datetime import datetime, timezone

import pyflex
import polars as pl

# Show all columns in Polars table output (no '…' truncation)
pl.Config.set_tbl_cols(-1)
pl.Config.set_tbl_width_chars(200)

IPFIX_PATH = "gs://my-bucket/data/level2-ipfix-usage-metrics-us/"

# ── 1. Open + inspect ──
print("Opening IPFIX dataset...")
ds = pyflex.open(IPFIX_PATH)
print(ds)
print()

# ── 2. Select latest 10 epochs (files) ──
# The manifest is sorted by window timestamp; grab the last 10
all_files = ds.file_count
time_span = ds.time_span

if time_span:
    min_ts, max_ts = time_span
    # Each file covers one window. Get timestamps of the last 10 files.
    # We access manifest info via explain() — files are sorted by timestamp.
    fmt = lambda ts: datetime.fromtimestamp(ts, tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
    print(f"Dataset spans {all_files} files over {(max_ts - min_ts) / 3600:.0f} hours")
    print(f"  Earliest: {min_ts}  ({fmt(min_ts)})")
    print(f"  Latest:   {max_ts}  ({fmt(max_ts)})")
    print()

    # Grab the latest 10 minutes of data (10 epochs × 60s windows)
    latest_start = max_ts - 540
    latest = ds.time_range(str(latest_start), str(max_ts + 1))

    print(f"Last hour: {latest.file_count} files ({latest.file_count} epochs × 60s windows)")
    print(latest.explain())

    # ── 3. Collect into Polars DataFrame ──
    print("Collecting data...")
    df = latest.collect(allow_full_scan=True)

    print(f"\n{'='*60}")
    print(f"  Total records:  {len(df):,}")
    print(f"{'='*60}\n")

    # ── 4. Top 10 MTs by total octets ──
    GB = 1_000_000_000

    result = (
        df
        .filter(pl.col("mt_mac") != "000000000000")
        .with_columns(
            (pl.col("incoming_octets") + pl.col("outgoing_octets")).alias("total_octets")
        )
        .group_by("mt_mac")
        .agg(
            (pl.col("total_octets").sum() / GB).round(3).alias("total_gb"),
            pl.col("mt_mac").count().alias("record_count"),
        )
        .sort("total_gb", descending=True)
        .head(10)
    )

    print("Top 10 MTs by total octets:")
    with pl.Config(tbl_rows=-1, tbl_cols=-1):
        print(result)
    print()

    # ── 5. Top MT breakdown by satellite ──
    top_mt = result["mt_mac"][0]
    sat_breakdown = (
        df
        .filter(pl.col("mt_mac") == top_mt)
        .with_columns(
            (pl.col("incoming_octets") + pl.col("outgoing_octets")).alias("total_octets")
        )
        .group_by("satelliteid")
        .agg(
            (pl.col("total_octets").sum() / GB).round(3).alias("total_gb"),
            pl.col("satelliteid").count().alias("record_count"),
        )
        .sort("total_gb", descending=True)
    )

    print(f"Satellite breakdown for top MT ({top_mt}):")
    with pl.Config(tbl_rows=-1, tbl_cols=-1):
        print(sat_breakdown)

else:
    print("No time-stamped files found in dataset.")
    print("Attempting full scan of available files...")
    if all_files > 0:
        df = ds.collect(allow_full_scan=True)
        print(f"Total records: {len(df):,}")
    else:
        print("No data files found.")
