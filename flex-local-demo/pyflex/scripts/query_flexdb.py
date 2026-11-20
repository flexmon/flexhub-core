"""Hurricane (SIMULATION): query FlexDB with pyFlex, then reshape and aggregate in Polars.

    make pyflex-db

FlexDB does the heavy lifting close to the files: it prunes them by time, and
reduces an hour of l1_iot (up to 36 million rows) to one row per minute and
storm band. The result streams back as Arrow IPC straight into a Polars
DataFrame, where the analysis continues: a pivot, window functions over time,
and a derived storm category.
"""
import time

import polars as pl
import pyflex

# Print whole tables: every column, up to 20 rows, no shape line.
pl.Config(tbl_rows=20, tbl_cols=-1, tbl_width_chars=200, tbl_hide_dataframe_shape=True)

pyflex.set_flexdb_endpoint("http://flexdb:8090")

print("=== pyFlex: Hurricane (SIMULATION) — FlexDB → Polars ===\n")

# ── 1. One server-side aggregation ────────────────────────────────────────────
t0 = time.perf_counter()
df = pyflex.flexdb("""
    SELECT date_bin(INTERVAL '1 minute', _epoch_start, TIMESTAMP '1970-01-01') AS minute,
           storm_band,
           COUNT(DISTINCT sensor_id)              AS sensors,
           MIN(sea_level_pressure_hpa)            AS pressure_min_hpa,
           MAX(wind_speed_ms)                     AS wind_max_ms,
           AVG(rain_rate_mmh)                     AS rain_avg_mmh
    FROM l1_iot
    WHERE _epoch_start >= now() - INTERVAL '1 hour'
      AND mission_state = 'tracking'
    GROUP BY 1, 2
""")
print(f"FlexDB returned {df.height:,} rows in {time.perf_counter() - t0:.2f} s\n")
if df.is_empty():
    raise SystemExit("✗ no data in the last hour — is the hurricane demo running? (make demo)")
df = df.with_columns(pl.col("storm_band").cast(pl.Utf8)).sort("minute")

# ── 2. Pivot: one row per minute, the lowest pressure in each band ────────────
print("Lowest pressure per minute in each storm band (hPa):")
print(
    df.pivot(on="storm_band", index="minute", values="pressure_min_hpa")
    .select("minute", *[pl.col(b).round(1) for b in ("eye", "eyewall", "rainband", "outer")
                        if b in df["storm_band"].unique().to_list()])
    .tail(10)
)

# ── 3. The storm as a whole, per minute, with window functions over time ──────
storm = (
    df.group_by("minute")
    .agg(
        pl.col("pressure_min_hpa").min(),
        pl.col("wind_max_ms").max(),
        pl.col("sensors").sum(),
    )
    .sort("minute")
    .with_columns(
        # How fast the storm deepens: central pressure change over 10 minutes.
        (pl.col("pressure_min_hpa") - pl.col("pressure_min_hpa").shift(10))
        .round(1).alias("pressure_change_10min_hpa"),
        pl.col("wind_max_ms").rolling_mean(5).round(1).alias("wind_max_5min_avg_ms"),
        # Saffir-Simpson category from the peak wind (m/s).
        pl.when(pl.col("wind_max_ms") >= 70).then(5)
        .when(pl.col("wind_max_ms") >= 58).then(4)
        .when(pl.col("wind_max_ms") >= 50).then(3)
        .when(pl.col("wind_max_ms") >= 43).then(2)
        .when(pl.col("wind_max_ms") >= 33).then(1)
        .otherwise(0).alias("category_from_wind"),
    )
)
print("\nThe storm intensifying, per minute:")
print(storm.with_columns(pl.col("pressure_min_hpa").round(1), pl.col("wind_max_ms").round(1)).tail(15))

# ── 4. Summarise the hour ─────────────────────────────────────────────────────
first, last = storm.row(0, named=True), storm.row(-1, named=True)
print(f"\nOver {storm.height} minutes the central pressure went from "
      f"{first['pressure_min_hpa']:.1f} to {last['pressure_min_hpa']:.1f} hPa, and the peak wind "
      f"from {first['wind_max_ms']:.1f} to {last['wind_max_ms']:.1f} m/s.")
