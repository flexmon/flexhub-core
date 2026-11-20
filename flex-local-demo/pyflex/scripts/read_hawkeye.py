"""HawkEye (SIMULATION): read the HawkEye files directly with pyFlex, analyse in Polars.

    make hawkeye-pyflex

No server: pyFlex reads each dataset's manifest, keeps only the files in the
requested time window (.time_range), decodes them in Rust and hands the Arrow
buffers to Polars without copying them. Everything after .collect() is ordinary
Polars: select, filter, group_by, aggregate, sort.

hawkeye_drones: one row per drone per second (GeoFlex). hawkeye_heat: one row
per 10 m H3 cell holding heat per second (H3F); cells without heat in a second
are NULL.
"""
import time

import polars as pl
import pyflex

# Print whole tables: every column, up to 20 rows, no shape line.
pl.Config(tbl_rows=20, tbl_cols=-1, tbl_width_chars=200, tbl_hide_dataframe_shape=True)

DATA = "/data/flexout"

print("=== pyFlex: HawkEye (SIMULATION) — Flex-format files → Polars ===\n")

# ── 1. The swarm: open, load the newest minute ────────────────────────────────
drones_ds = pyflex.open(f"{DATA}/hawkeye_drones")
lo, hi = drones_ds.time_span
print(f"hawkeye_drones: {drones_ds.file_count:,} files, {drones_ds.total_bytes / 1e6:,.0f} MB, "
      f"epochs {lo} → {hi}")
t0 = time.perf_counter()
drones = drones_ds.time_range(str(hi), str(hi + 60)).collect()
print(f"loaded the newest minute: {drones.height:,} rows × {drones.width} columns "
      f"in {time.perf_counter() - t0:.2f} s\n")
drones = drones.with_columns(pl.col("status").cast(pl.Utf8)).filter(pl.col("status").is_not_null())

# ── 2. group_by + aggregate: what the swarm is doing ─────────────────────────
print(f"The swarm over the minute (simulated time {drones['scenario_hour'].max():.2f} h):")
print(
    drones.group_by("status")
    .agg(
        pl.col("drone_id").n_unique().alias("drones"),
        pl.len().alias("drone_seconds"),
        pl.col("battery_pct").mean().round(1).alias("mean_battery_pct"),
        pl.col("link_quality").mean().round(2).alias("mean_link_quality"),
    )
    .with_columns((100 * pl.col("drone_seconds") / pl.col("drone_seconds").sum()).round(1).alias("pct"))
    .sort("drone_seconds", descending=True)
)

# ── 3. Filter + rank: the survey lanes with the weakest radio link ────────────
print("\nThe five survey lanes with the weakest radio link:")
print(
    drones.group_by("lane")
    .agg(
        pl.col("link_quality").mean().round(2).alias("mean_link_quality"),
        (pl.col("status") == "link_degraded").sum().alias("degraded_drone_seconds"),
        pl.col("drone_id").n_unique().alias("drones"),
    )
    .sort("mean_link_quality")
    .head(5)
)

# ── 4. The heat map: what the swarm located ───────────────────────────────────
heat_ds = pyflex.open(f"{DATA}/hawkeye_heat")
_, hhi = heat_ds.time_span
heat = (
    heat_ds.time_range(str(hhi), str(hhi + 60)).collect()
    .filter(pl.col("signatures") > 0)
    .with_columns(pl.col("class").cast(pl.Utf8), pl.col("anomaly_reason").cast(pl.Utf8))
)
print(f"\nhawkeye_heat, the newest minute: {heat.height:,} cell-seconds with heat. By class:")
print(
    heat.group_by("class")
    .agg(
        (pl.col("signatures").sum() / 60).round(0).alias("located_per_second"),
        pl.col("h3_cell_id").n_unique().alias("cells"),
        pl.col("views").mean().round(1).alias("mean_drones_seeing_it"),
        pl.col("delta_t_c").mean().round(1).alias("mean_contrast_c"),
    )
    .sort("located_per_second", descending=True)
)

# ── 5. The anomalies, with their H3 cells ─────────────────────────────────────
anomalies = heat.filter(pl.col("anomaly") >= 0.5)
print(f"\nAnomalies flagged in the minute: {anomalies['h3_cell_id'].n_unique()} cells")
if anomalies.height:
    print(
        anomalies.group_by("anomaly_reason", "class")
        .agg(
            pl.col("h3_cell_id").n_unique().alias("cells"),
            pl.col("anomaly").max().round(2).alias("max_score"),
            pl.col("h3_cell_id").first().cast(pl.UInt64)
            .map_elements(lambda c: f"{c:x}", return_dtype=pl.Utf8).alias("example_h3_cell"),
        )
        .sort("cells", descending=True)
    )

# ── 6. Or the same files with SQL, run by pyFlex's embedded engine ────────────
print("\nThe same files with embedded SQL (table `data`): the hottest cells")
print(heat_ds.time_range(str(hhi), str(hhi + 60)).sql(
    """
    SELECT to_hex(CAST(h3_cell_id AS BIGINT)) AS h3_cell, class,
           ROUND(MAX(delta_t_c), 1) AS max_contrast_c, MAX(views) AS max_views
    FROM data
    WHERE signatures > 0
    GROUP BY h3_cell_id, class
    ORDER BY max_contrast_c DESC
    LIMIT 5
    """,
    allow_full_scan=True,
))
