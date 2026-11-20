"""Skywatch (SIMULATION): query FlexDB with pyFlex, then join and aggregate in Polars.

    make skywatch-pyflex-db

FlexDB does the heavy lifting close to the files: it prunes them by time, and
filters and aggregates thirty minutes of tracks and sensor contacts down to one
row per second. The results stream back as Arrow IPC straight into Polars
DataFrames, where the analysis continues: a pivot, a join of the two queries,
a time-bucketed aggregation and a ranking.
"""
import time

import polars as pl
import pyflex

# Print whole tables: every column, up to 20 rows, no shape line.
pl.Config(tbl_rows=20, tbl_cols=-1, tbl_width_chars=200, tbl_hide_dataframe_shape=True)

pyflex.set_flexdb_endpoint("http://flexdb:8090")
WINDOW = "INTERVAL '30 minutes'"

print("=== pyFlex: Skywatch (SIMULATION) — FlexDB → Polars ===\n")

# ── 1. Two server-side aggregations ───────────────────────────────────────────
t0 = time.perf_counter()
located = pyflex.flexdb(f"""
    SELECT event_ts, class, COUNT(DISTINCT track_id) AS threats
    FROM skywatch_tracks
    WHERE _epoch_start >= now() - {WINDOW} AND state IN ('tracking', 'coasting')
    GROUP BY event_ts, class
""")
hearing = pyflex.flexdb(f"""
    SELECT event_ts, COUNT(*) AS sensors
    FROM skywatch_contacts
    WHERE _epoch_start >= now() - {WINDOW} AND track_hue > 0
    GROUP BY event_ts
""")
print(f"FlexDB returned {located.height:,} + {hearing.height:,} rows "
      f"in {time.perf_counter() - t0:.2f} s\n")
if located.is_empty():
    raise SystemExit("✗ no tracks in the last 30 minutes — is Skywatch running? (make skywatch)")

# ── 2. Pivot the classes into columns, join the sensors, per second ───────────
per_second = (
    located.with_columns(pl.col("class").cast(pl.Utf8))
    .pivot(on="class", index="event_ts", values="threats")
    .fill_null(0)
    .with_columns(pl.sum_horizontal(pl.exclude("event_ts")).alias("threats"))
    .join(hearing, on="event_ts", how="left")
    .with_columns(pl.from_epoch("event_ts").alias("time"))
    .sort("time")
)
classes = [c for c in ("drone", "decoy", "missile") if c in per_second.columns]

# ── 3. Aggregate per minute ───────────────────────────────────────────────────
per_minute = (
    per_second.group_by_dynamic("time", every="1m")
    .agg([pl.col(c).mean().round(0) for c in classes + ["threats", "sensors"]])
    .with_columns((pl.col("sensors") / pl.col("threats")).round(1).alias("sensors_per_threat"))
)
print("Located threats and the sensors locating them, per minute (mean per second):")
print(per_minute.tail(15))

# ── 4. Rank: the busiest minutes of the window ────────────────────────────────
print("\nThe three busiest minutes:")
print(per_minute.sort("threats", descending=True).head(3))
