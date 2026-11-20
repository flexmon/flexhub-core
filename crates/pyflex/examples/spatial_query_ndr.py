#!/usr/bin/env python3
"""
PyFlex Spatial Query Example: NDR Flight Track Analysis

Demonstrates spatial UDFs on live NDR (flight track) data:
  - st_distance_m(lat1, lon1, lat2, lon2) → Haversine distance in meters
  - st_point_in_bbox(lat, lon, min_lat, min_lon, max_lat, max_lon) → Boolean

Data source: GFB-streaming shards from the NDR Kafka pipeline.
"""

from datetime import datetime, timezone

import pyflex
import polars as pl

pl.Config.set_tbl_cols(-1)
pl.Config.set_tbl_rows(30)
pl.Config.set_tbl_width_chars(200)

NDR_PATH = "gs://my-bucket/data/ndr-flight-tracks/"

# ── 1. Open dataset + select latest 5 minutes ──
print("Opening NDR flight track dataset...")
ds = pyflex.open(NDR_PATH)
print(ds)

time_span = ds.time_span
if not time_span:
    print("No data found.")
    exit(1)

min_ts, max_ts = time_span
fmt = lambda ts: datetime.fromtimestamp(ts, tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
print(f"  Earliest: {min_ts}  ({fmt(min_ts)})")
print(f"  Latest:   {max_ts}  ({fmt(max_ts)})")

latest = ds.time_range(str(max_ts - 300), str(max_ts + 1))  # last 5 minutes
print(f"\nLast 5 minutes: {latest.file_count} files")
print(latest.explain())

# ══════════════════════════════════════════════════════════════
#  Spatial Query 1: Flights near London Heathrow (LHR)
# ══════════════════════════════════════════════════════════════
print("\n" + "═" * 60)
print("  Spatial Query 1: Flights within 200km of London Heathrow")
print("═" * 60)

result = latest.sql("""
    SELECT
        macaddress,
        latitude,
        longitude,
        altitude,
        satelliteid,
        beamid,
        ROUND(st_distance_m(latitude, longitude, 51.4700, -0.4543) / 1000.0, 1) AS dist_km
    FROM data
    WHERE st_distance_m(latitude, longitude, 51.4700, -0.4543) < 200000
    ORDER BY dist_km
    LIMIT 20
""")
print(result)

# ══════════════════════════════════════════════════════════════
#  Spatial Query 2: North Atlantic corridor (bounding box)
# ══════════════════════════════════════════════════════════════
print("\n" + "═" * 60)
print("  Spatial Query 2: Flights over the North Atlantic")
print("═" * 60)

result = latest.sql("""
    SELECT
        macaddress,
        latitude,
        longitude,
        altitude,
        satelliteid,
        country_code,
        fl_sinr,
        rl_sinr
    FROM data
    WHERE st_point_in_bbox(latitude, longitude, 40.0, -60.0, 60.0, -10.0)
      AND altitude > 10000
    LIMIT 20
""")
print(result)

# ══════════════════════════════════════════════════════════════
#  Spatial Query 3: Aircraft near SFO with RF quality
# ══════════════════════════════════════════════════════════════
print("\n" + "═" * 60)
print("  Spatial Query 3: Flights within 100km of SFO + RF metrics")
print("═" * 60)

result = latest.sql("""
    SELECT
        macaddress,
        ROUND(latitude, 2) AS lat,
        ROUND(longitude, 2) AS lon,
        ROUND(altitude) AS alt_ft,
        satelliteid,
        beamid,
        ROUND(fl_sinr, 1) AS fl_sinr,
        ROUND(rl_sinr, 1) AS rl_sinr,
        ROUND(st_distance_m(latitude, longitude, 37.6213, -122.3790) / 1000.0, 1) AS dist_km
    FROM data
    WHERE st_distance_m(latitude, longitude, 37.6213, -122.3790) < 100000
    ORDER BY dist_km
    LIMIT 20
""")
print(result)

# ══════════════════════════════════════════════════════════════
#  Spatial Query 4: Count flights by geographic region
# ══════════════════════════════════════════════════════════════
print("\n" + "═" * 60)
print("  Spatial Query 4: Flight count by region")
print("═" * 60)

result = latest.sql("""
    SELECT
        CASE
            WHEN st_point_in_bbox(latitude, longitude, 25.0, -130.0, 50.0, -60.0) THEN 'North America'
            WHEN st_point_in_bbox(latitude, longitude, 35.0, -10.0, 70.0, 40.0)   THEN 'Europe'
            WHEN st_point_in_bbox(latitude, longitude, 40.0, -60.0, 60.0, -10.0)  THEN 'North Atlantic'
            WHEN st_point_in_bbox(latitude, longitude, -10.0, 90.0, 50.0, 180.0)  THEN 'Asia-Pacific'
            WHEN st_point_in_bbox(latitude, longitude, -40.0, -80.0, 15.0, -35.0) THEN 'South America'
            ELSE 'Other'
        END AS region,
        COUNT(*) AS flight_reports,
        ROUND(AVG(altitude)) AS avg_altitude,
        ROUND(AVG(fl_sinr), 1) AS avg_fl_sinr
    FROM data
    WHERE altitude > 5000
    GROUP BY region
    ORDER BY flight_reports DESC
""")
print(result)

# ══════════════════════════════════════════════════════════════
#  Spatial Query 5: Airport proximity count
# ══════════════════════════════════════════════════════════════
print("\n" + "═" * 60)
print("  Spatial Query 5: Flight count near major airports (50km)")
print("═" * 60)

# Run individual airport queries
airports = [
    ("LHR", 51.4700, -0.4543),
    ("JFK", 40.6413, -73.7781),
    ("SFO", 37.6213, -122.3790),
    ("LAX", 33.9425, -118.4081),
    ("NRT", 35.7720, 140.3929),
    ("DXB", 25.2532, 55.3657),
]

for code, lat, lon in airports:
    result = latest.sql(f"""
        SELECT COUNT(*) AS flights
        FROM data
        WHERE st_distance_m(latitude, longitude, {lat}, {lon}) < 50000
    """)
    count = result["flights"][0] if len(result) > 0 else 0
    print(f"  {code}:  {count} flight reports within 50km")

print("\n✅ Spatial queries complete!")
