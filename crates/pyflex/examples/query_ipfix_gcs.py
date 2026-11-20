#!/usr/bin/env python3
"""
PyFlex example: Query IPFIX streaming data directly from GCS.

Demonstrates:
  1. SELECT * from the latest epoch of data (100 records)
  2. Top 10 MAC addresses by incoming_octets in the last 5 minutes

Prerequisites:
  - PyFlex installed: cd services/pyflex && maturin develop --release
  - GCP auth: gcloud auth application-default login
"""

import pyflex

GCS_PATH = "gs://my-bucket/data/level2-ipfix-usage-metrics-us/"

def main():
    # ── Open dataset (instant — reads manifest only, no data) ──
    ds = pyflex.open(GCS_PATH)
    print(f"Dataset: {ds}")
    print(f"Files: {ds.file_count}, Time span: {ds.time_span}\n")

    max_ts = ds.time_span[1]

    # ─────────────────────────────────────────────────────────────
    # 1. SELECT * — 100 records from the latest epoch
    # ─────────────────────────────────────────────────────────────
    print("=" * 72)
    print("1. Latest epoch — SELECT * LIMIT 100")
    print("=" * 72)

    # Grab only the latest 60s window (1 epoch = 60s for this pipeline)
    latest = ds.time_range(str(max_ts - 60), str(max_ts + 1))
    print(f"   Pruned to {latest.file_count} files")

    df_latest = latest.sql("""
        SELECT *
        FROM data
        LIMIT 100
    """)
    print(df_latest)
    print()

    # ─────────────────────────────────────────────────────────────
    # 2. Top 10 MAC addresses by incoming_octets (last 5 minutes)
    # ─────────────────────────────────────────────────────────────
    print("=" * 72)
    print("2. Top 10 MAC addresses by incoming_octets (last 5 min)")
    print("=" * 72)

    last_5min = ds.time_range(str(max_ts - 300), str(max_ts + 1))
    print(f"   Pruned to {last_5min.file_count} files")

    df_top10 = last_5min.sql("""
        SELECT
            mt_mac,
            ROUND(SUM(CAST(incoming_octets AS DOUBLE)) / 1e6, 3)  AS total_mb,
            ROUND(SUM(CAST(incoming_octets AS DOUBLE)) / 1e9, 6)  AS total_gb,
            COUNT(*)                                               AS records
        FROM data
        WHERE mt_mac != '' AND mt_mac != '000000000000'
        GROUP BY mt_mac
        ORDER BY total_mb DESC
        LIMIT 10
    """, allow_full_scan=True)
    print(df_top10)
    print()

    # ─────────────────────────────────────────────────────────────
    # 3. Epoch record counts (past hour)
    # ─────────────────────────────────────────────────────────────
    print("=" * 72)
    print("3. Epoch record counts (past hour)")
    print("=" * 72)

    last_hour = ds.time_range(str(max_ts - 3600), str(max_ts + 1))
    print(f"   Pruned to {last_hour.file_count} files")

    import time
    t0 = time.time()
    
    df_epoch = last_hour.epoch_counts()
    
    t1 = time.time()
    print(df_epoch)
    print(f"\\nTime elapsed: {t1 - t0:.3f} seconds")


if __name__ == "__main__":
    main()
