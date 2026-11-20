"""HawkEye (SIMULATION): query FlexDB with pyFlex, then join and reshape in Polars.

    make hawkeye-pyflex-db

FlexDB does the heavy lifting close to the files: it prunes them by time and
reduces thirty minutes of the heat map and the swarm (tens of millions of rows)
to one row per minute. The results stream back as Arrow IPC straight into
Polars DataFrames, where the analysis continues: a pivot, a join of the two
queries on time, and a summary of the anomalies.
"""
import time

import polars as pl
import pyflex

# Print whole tables: every column, up to 20 rows, no shape line.
pl.Config(tbl_rows=20, tbl_cols=-1, tbl_width_chars=200, tbl_hide_dataframe_shape=True)

pyflex.set_flexdb_endpoint("http://flexdb:8090")
WINDOW = "INTERVAL '30 minutes'"
MINUTE = "date_bin(INTERVAL '1 minute', _epoch_start, TIMESTAMP '1970-01-01')"

print("=== pyFlex: HawkEye (SIMULATION) — FlexDB → Polars ===\n")

# ── 1. Three server-side aggregations ─────────────────────────────────────────
t0 = time.perf_counter()
located = pyflex.flexdb(f"""
    SELECT {MINUTE} AS minute, class, SUM(signatures) / 60.0 AS per_second
    FROM hawkeye_heat
    WHERE _epoch_start >= now() - {WINDOW} AND signatures > 0
    GROUP BY 1, 2
""")
clock = pyflex.flexdb(f"""
    SELECT {MINUTE} AS minute, AVG(scenario_hour) AS scenario_hour, AVG(sun_elev_deg) AS sun_elev_deg
    FROM hawkeye_drones
    WHERE _epoch_start >= now() - {WINDOW} AND drone_id = 'hx-00000'
    GROUP BY 1
""")
flagged = pyflex.flexdb(f"""
    SELECT {MINUTE} AS minute, anomaly_reason, COUNT(DISTINCT h3_cell_id) AS cells
    FROM hawkeye_heat
    WHERE _epoch_start >= now() - {WINDOW} AND anomaly >= 0.5
    GROUP BY 1, 2
""")
print(f"FlexDB returned {located.height + clock.height + flagged.height:,} rows "
      f"in {time.perf_counter() - t0:.2f} s\n")
if located.is_empty():
    raise SystemExit("✗ no heat in the last 30 minutes — is HawkEye running? (make hawkeye)")

# ── 2. Pivot the classes into columns and join the simulated clock ───────────
per_minute = (
    located.with_columns(pl.col("class").cast(pl.Utf8), pl.col("per_second").round(0))
    .pivot(on="class", index="minute", values="per_second")
    .fill_null(0)
    .join(clock, on="minute", how="left")
    .with_columns(pl.col("scenario_hour").round(1), pl.col("sun_elev_deg").round(0))
    .sort("minute")
)
print("Heat sources located per second, by class, against the simulated time of day:")
print("(people stand out after dusk, as the ground cools)")
print(per_minute.tail(15))

# ── 3. The anomalies: one row per reason, when it was first and last flagged ──
print("\nAnomalies flagged in the window:")
if flagged.is_empty():
    print("  none yet — the first scripted anomaly is about 4½ minutes into the run")
else:
    print(
        flagged.with_columns(pl.col("anomaly_reason").cast(pl.Utf8))
        .join(clock, on="minute", how="left")
        .group_by("anomaly_reason")
        .agg(
            pl.col("minute").min().alias("first_flagged"),
            pl.col("minute").max().alias("last_flagged"),
            pl.col("scenario_hour").min().round(1).alias("from_hour"),
            pl.col("cells").max().alias("max_cells"),
        )
        .sort("first_flagged")
    )
