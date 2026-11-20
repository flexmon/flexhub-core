"""Skywatch (SIMULATION): read the Flex-format files directly with pyFlex, analyse in Polars.

    make skywatch-pyflex

No server: pyFlex reads each dataset's manifest, keeps only the files in the
requested time window (.time_range), decodes them in Rust and hands the Arrow
buffers to Polars without copying them. Everything after .collect() is ordinary
Polars: select, filter, group_by, aggregate, pivot.
"""
import time

import polars as pl
import pyflex

# Print whole tables: every column, up to 20 rows, no shape line.
pl.Config(tbl_rows=20, tbl_cols=-1, tbl_width_chars=200, tbl_hide_dataframe_shape=True)

DATA = "/data/flexout"
WINDOW_S = 600  # the last 10 real minutes on disk

print("=== pyFlex: Skywatch (SIMULATION) — Flex-format files → Polars ===\n")

# ── 1. Open: reads the manifest only ──────────────────────────────────────────
tracks_ds = pyflex.open(f"{DATA}/skywatch_tracks")
lo, hi = tracks_ds.time_span
print(f"skywatch_tracks: {tracks_ds.file_count:,} files, {tracks_ds.total_bytes / 1e6:,.0f} MB, "
      f"epochs {lo} → {hi}")

# ── 2. Load a time window into a Polars DataFrame ─────────────────────────────
window = tracks_ds.time_range(str(hi - WINDOW_S), str(hi + 10))
print(f"window: the last {WINDOW_S // 60} minutes → {window.file_count} files\n")
t0 = time.perf_counter()
tracks = window.collect()
print(f"loaded {tracks.height:,} rows × {tracks.width} columns in {time.perf_counter() - t0:.2f} s\n")
tracks = tracks.select(
    "track_id", "class", "state", "speed_kmh", "sensors", "sigma_m",
    "predicted_target", "eta_s", "event_ts",
)

# A GeoFlex dataset is an entity × epoch grid: a track that wasn't present in a
# second has a row with NULL values. Keep the confirmed tracks.
confirmed = tracks.filter(pl.col("state").cast(pl.Utf8).is_in(["tracking", "coasting"]))

# ── 3. The picture in the newest second: filter + group_by + aggregate ────────
newest = confirmed["event_ts"].max()
print(f"Located threats in the newest second ({newest}), by class:")
print(
    confirmed.filter(pl.col("event_ts") == newest)
    .group_by("class")
    .agg(
        pl.len().alias("threats"),
        pl.col("speed_kmh").mean().round(0).alias("mean_speed_kmh"),
        pl.col("sensors").mean().round(1).alias("mean_sensors"),
        pl.col("sigma_m").median().round(0).alias("median_uncertainty_m"),
    )
    .sort("threats", descending=True)
)

# ── 4. Time series: located threats per minute, one column per class ─────────
print("\nLocated threats per minute (mean per second), by class:")
per_second = (
    confirmed.group_by("event_ts", "class")
    .agg(pl.col("track_id").n_unique().alias("threats"))
    .with_columns(pl.from_epoch("event_ts").alias("time"))
    .sort("time")
)
print(
    per_second.group_by_dynamic("time", every="1m", group_by="class")
    .agg(pl.col("threats").mean().round(0))
    .pivot(on="class", index="time", values="threats")
    .fill_null(0)
    .sort("time")
)

# ── 5. Where they are heading, in the newest second ───────────────────────────
print("\nLocated threats heading for each defended city, newest second:")
print(
    confirmed.filter(
        (pl.col("event_ts") == newest) & (pl.col("predicted_target").cast(pl.Utf8) != "")
    )
    .group_by("predicted_target")
    .agg(
        pl.len().alias("threats"),
        (pl.col("class").cast(pl.Utf8) == "missile").sum().alias("cruise_missiles"),
        (pl.col("eta_s").min() / 60).round(1).alias("soonest_arrival_min"),
    )
    .sort("threats", descending=True)
)
print("(arrival times are simulated minutes, at each threat's current speed)")

# ── 6. A second dataset: the sensors doing the locating ───────────────────────
contacts_ds = pyflex.open(f"{DATA}/skywatch_contacts")
_, chi = contacts_ds.time_span
contacts = (
    contacts_ds.time_range(str(chi - WINDOW_S), str(chi + 10))
    .collect()
    .select("sensor_id", "track_id", "track_hue", "snr_db", "event_ts")
    .filter(pl.col("track_hue") > 0)
)
print(f"\nThe busiest sensors over the last {WINDOW_S // 60} minutes ({contacts.height:,} sensor-seconds):")
print(
    contacts.group_by("sensor_id")
    .agg(
        pl.col("track_id").n_unique().alias("threats_located"),
        pl.len().alias("seconds"),
        pl.col("snr_db").mean().round(1).alias("mean_snr_db"),
    )
    .sort("threats_located", "seconds", descending=True)
    .head(5)
)

# ── 7. Or the same data with SQL, run by pyFlex's embedded engine ────────────
print("\nThe same files with embedded SQL (table `data`): tracks by state, newest minute")
print(tracks_ds.time_range(str(hi - 60), str(hi + 10)).sql(
    """
    SELECT state, COUNT(DISTINCT track_id) AS tracks
    FROM data
    WHERE state IS NOT NULL
    GROUP BY state
    ORDER BY tracks DESC
    """,
    allow_full_scan=True,
))
