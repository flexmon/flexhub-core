"""Hurricane (SIMULATION): read the Level 2 sliding windows (l2_iot) with pyFlex, analyse in Polars.

    make pyflex-l2

l2_iot holds 5-minute sliding windows, one closing every minute, per storm band
(eye, eyewall, rainband, outer) and sensor model. The first window closes about
five minutes after `make jobs`.
"""
import sys
import time

import polars as pl
import pyflex

# Print whole tables: every column, up to 20 rows, no shape line.
pl.Config(tbl_rows=20, tbl_cols=-1, tbl_width_chars=200, tbl_hide_dataframe_shape=True)

DATA = "/data/flexout/l2_iot"

print("=== pyFlex: Hurricane (SIMULATION) — Level 2 windows → Polars ===\n")

try:
    ds = pyflex.open(DATA)
except RuntimeError as e:
    if "No files" in str(e):
        sys.exit("✗ No Level 2 files yet: the first 5-minute window hasn't closed.\n"
                 "  Wait a few minutes after `make jobs` and run `make pyflex-l2` again.")
    raise

# ── 1. Load the last 30 minutes of windows ────────────────────────────────────
lo, hi = ds.time_span
t0 = time.perf_counter()
df = ds.time_range(str(hi - 1800), str(hi + 60)).collect()
print(f"l2_iot: loaded {df.height:,} rows in {time.perf_counter() - t0:.2f} s\n")
df = (
    df.filter(pl.col("win_start").is_not_null())
    .with_columns(
        pl.col("storm_band").cast(pl.Utf8),
        pl.col("sensor_model").cast(pl.Utf8),
        pl.from_epoch("win_start").alias("window_start"),
    )
    .unique(["win_start", "storm_band", "sensor_model"])
)

# ── 2. The newest window, per storm band and sensor model ─────────────────────
newest = df.filter(pl.col("win_start") == pl.col("win_start").max())
print(f"The newest window ({newest['window_start'][0]}, 5 minutes):")
print(
    newest.select(
        "storm_band", "sensor_model", "readings",
        pl.col("pressure_min").round(1).alias("pressure_min_hpa"),
        pl.col("wind_max").round(1).alias("wind_max_ms"),
        pl.col("rain_max").round(1).alias("rain_max_mmh"),
        pl.col("hurricane_force_pct").round(1),
    )
    .sort("pressure_min_hpa", "sensor_model")
)

# ── 3. Roll the sensor models up: a weighted mean across groups ───────────────
print("\nThe eyewall over time, all sensor models (wind weighted by readings):")
print(
    df.filter(pl.col("storm_band") == "eyewall")
    .group_by("window_start")
    .agg(
        pl.col("readings").sum(),
        pl.col("pressure_min").min().round(1).alias("pressure_min_hpa"),
        pl.col("wind_max").max().round(1).alias("wind_max_ms"),
        ((pl.col("wind_avg") * pl.col("readings")).sum() / pl.col("readings").sum())
        .round(1).alias("wind_avg_ms"),
    )
    .sort("window_start")
    .tail(10)
)
