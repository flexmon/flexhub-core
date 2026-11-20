"""Hurricane (SIMULATION): read l1_iot directly with pyFlex, analyse in Polars.

    make pyflex

No server: pyFlex reads the dataset's manifest, keeps only the files in the
requested time window (.time_range), decodes them in Rust and hands the Arrow
buffers to Polars without copying them. Everything after .collect() is ordinary
Polars: select, filter, group_by, aggregate, sort.

l1_iot is the Level 1 dataset: one row per sensor per 10-second epoch, 100,000
sensors. The Level 2 sliding windows (l2_iot) are read by read_l2_local.py.
"""
import time

import polars as pl
import pyflex

# Print whole tables: every column, up to 20 rows, no shape line.
pl.Config(tbl_rows=20, tbl_cols=-1, tbl_width_chars=200, tbl_hide_dataframe_shape=True)

DATA = "/data/flexout/l1_iot"

print("=== pyFlex: Hurricane (SIMULATION) — Flex-format files → Polars ===\n")

# ── 1. Open: reads the manifest only ──────────────────────────────────────────
ds = pyflex.open(DATA)
lo, hi = ds.time_span
print(f"l1_iot: {ds.file_count:,} files, {ds.total_bytes / 1e6:,.0f} MB, epochs {lo} → {hi}")

# ── 2. Load the newest minute into a Polars DataFrame ─────────────────────────
t0 = time.perf_counter()
df = ds.time_range(str(hi - 60), str(hi + 10)).collect()
print(f"loaded the newest minute: {df.height:,} rows × {df.width} columns "
      f"in {time.perf_counter() - t0:.2f} s\n")

# l1_iot is a sensor × epoch grid: a sensor that missed an epoch has a row with
# NULL values. Keep the sensors on station in the storm, in the newest epoch.
df = df.with_columns(
    pl.col("mission_state").cast(pl.Utf8),
    pl.col("storm_band").cast(pl.Utf8),
    pl.col("sensor_model").cast(pl.Utf8),
    (pl.col("event_ts") // 10 * 10).alias("epoch"),
)
tracking = df.filter(pl.col("mission_state") == "tracking")
now = tracking.filter(pl.col("epoch") == tracking["epoch"].max())
print(f"{now.height:,} sensors tracking the storm in the newest epoch\n")

# ── 3. The storm's structure: group_by + aggregate, from the eye outward ──────
print("Conditions by storm band, from the eye outward:")
print(
    now.group_by("storm_band")
    .agg(
        pl.len().alias("sensors"),
        pl.col("range_to_eye_km").mean().round(0).alias("range_km"),
        pl.col("sea_level_pressure_hpa").min().round(1).alias("min_pressure_hpa"),
        pl.col("wind_speed_ms").mean().round(1).alias("mean_wind_ms"),
        pl.col("wind_speed_ms").max().round(1).alias("max_wind_ms"),
        (100 * (pl.col("wind_speed_ms") >= 33).mean()).round(0).alias("hurricane_force_pct"),
        pl.col("rain_rate_mmh").mean().round(1).alias("mean_rain_mmh"),
    )
    .sort("range_km")
)

# ── 4. The same storm by altitude: each sensor model flies its own band ───────
print("\nBy sensor model (altitude band):")
print(
    now.group_by("sensor_model")
    .agg(
        pl.len().alias("sensors"),
        pl.col("altitude").mean().round(0).alias("mean_altitude_ft"),
        pl.col("wind_speed_ms").max().round(1).alias("max_wind_ms"),
        pl.col("air_temp_c").mean().round(1).alias("mean_air_temp_c"),
        pl.col("battery_pct").min().round(0).alias("weakest_battery_pct"),
    )
    .sort("mean_altitude_ft")
)

# ── 5. Filter + sort: the five strongest winds measured ───────────────────────
print("\nThe five strongest winds in the newest epoch:")
print(
    now.sort("wind_speed_ms", descending=True)
    .select(
        "sensor_id", "storm_band", "sensor_model",
        pl.col("latitude").round(3), pl.col("longitude").round(3),
        pl.col("wind_speed_ms").round(1), pl.col("sea_level_pressure_hpa").round(1),
    )
    .head(5)
)

# ── 6. A stateful column from the Level 1 job: per-report sample deltas ───────
print("\nThe Level 1 job turns each sensor's cumulative counter into a per-report delta;")
print("it never goes negative, even when a sensor reboots and its counter resets:")
print(
    tracking.select(
        pl.col("samples").sum().alias("samples_in_the_minute"),
        pl.col("samples").min().alias("smallest_delta"),
    )
)

# ── 7. Or the same files with SQL, run by pyFlex's embedded engine ────────────
print("\nThe same files with embedded SQL (table `data`): sensors by mission state")
print(ds.time_range(str(hi - 60), str(hi + 10)).sql(
    """
    SELECT mission_state, COUNT(DISTINCT sensor_id) AS sensors
    FROM data
    WHERE mission_state IS NOT NULL
    GROUP BY mission_state
    ORDER BY sensors DESC
    """,
    allow_full_scan=True,
))
