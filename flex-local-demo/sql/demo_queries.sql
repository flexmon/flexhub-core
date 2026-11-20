-- flex-local-demo — showcase queries for the l1_iot table.
-- Run one with:  make query SQL="<paste a query>"
--
-- l1_iot is the LEVEL 1 (L1) dataset: FlexStream keeps the FULL FIDELITY of every
-- record the hurricane sensor swarm produces — one row per sensor per 10 seconds —
-- and adds a stateful `samples` column (per-sensor lag of the cumulative
-- `samples_total` counter). You aggregate on read, in FlexDB.
--
-- It is a GeoFlex (GFB) dataset whose geometry is each sensor's position.
--
-- Columns:
--   identity   sensor_id, launch_site, sensor_model, firmware
--   position   longitude, latitude, altitude (feet)   (the geometry), heading_deg
--   mission    mission_state  (standby | deploying | tracking)
--   storm      storm_category (1-5),
--              storm_band (eye | eyewall | rainband | outer | outside),
--              range_to_eye_km, bearing_from_eye_deg
--   measured   sea_level_pressure_hpa, wind_speed_ms, wind_dir_deg, air_temp_c,
--              rel_humidity_pct, rain_rate_mmh
--   health     battery_pct
--   counter    samples_total  (raw, resets when a sensor reboots)
--              samples        (reset-safe per-record delta)
--   derived    hurricane_force (1.0 when wind_speed_ms >= 33)
--
-- Every data query is TIME-SCOPED. Flex datasets span days, so target a window
-- with FlexDB's virtual time columns (computed per row from the manifest):
--     _epoch        integer epoch index (one per 10 seconds in l1_iot)
--     _epoch_start  TIMESTAMP (UTC) — when the epoch opened
--     _epoch_end    TIMESTAMP (UTC) — when the epoch closed
-- Filter with `now() - INTERVAL '<window>'`; FlexDB prunes shards from the
-- manifest, so these read only the files in the window.
--
-- A GFB dataset is an entity × epoch grid: every sensor has a row in every
-- epoch of a file. A sensor that did not report in an epoch — the epochs of the
-- first file before the producer started, or a missed report — has a row whose
-- columns are NULL. (In SHD3 shards, `shard_format: shd3`, numeric columns of
-- such rows read 0 instead: SHD3 stores no null mask for them; SHD4 does.)
-- Queries scoped to mission_state = 'tracking' skip those rows; the others
-- filter `mission_state IS NOT NULL` to read reports only.

-- 1. What tables are served? (metadata — not a data scan)
SHOW TABLES;

-- 2. Full-fidelity + reset proof: readings in the last 5 minutes, from how many
--    sensors, and MIN(samples) — never negative even though the raw
--    samples_total counter resets to zero.
SELECT COUNT(*)                  AS readings,
       COUNT(DISTINCT sensor_id) AS sensors,
       MIN(samples)              AS min_delta
FROM l1_iot
WHERE _epoch_start >= now() - INTERVAL '5 minutes'
  AND mission_state IS NOT NULL;

-- 3. Reports per minute — last 10 minutes (600k at the default rate: 100,000
--    sensors × 6 ten-second epochs). COUNT(mission_state) counts reports;
--    COUNT(*) would count grid rows.
SELECT date_bin(INTERVAL '1 minute', _epoch_start, TIMESTAMP '1970-01-01') AS minute,
       COUNT(mission_state) AS reports
FROM l1_iot
WHERE _epoch_start >= now() - INTERVAL '10 minutes'
GROUP BY minute
ORDER BY minute;

-- 4. Deployment — sensors per mission state, minute by minute: the swarm
--    launching, converging on the storm and going on station.
SELECT date_bin(INTERVAL '1 minute', _epoch_start, TIMESTAMP '1970-01-01') AS minute,
       mission_state,
       COUNT(DISTINCT sensor_id) AS sensors
FROM l1_iot
WHERE _epoch_start >= now() - INTERVAL '30 minutes'
  AND mission_state IS NOT NULL
GROUP BY minute, mission_state
ORDER BY minute, mission_state;

-- 5. Intensification — the storm, 5 minutes at a time over the last hour: its
--    category, the lowest pressure and strongest wind any sensor measured.
SELECT date_bin(INTERVAL '5 minutes', _epoch_start, TIMESTAMP '1970-01-01') AS window_5m,
       MAX(storm_category)                   AS category,
       ROUND(MIN(sea_level_pressure_hpa), 1) AS pressure_min_hpa,
       ROUND(MAX(wind_speed_ms), 1)          AS wind_max_ms,
       SUM(samples)                          AS samples
FROM l1_iot
WHERE _epoch_start >= now() - INTERVAL '1 hour'
  AND mission_state = 'tracking'
GROUP BY window_5m
ORDER BY window_5m;

-- 6. Storm structure — the radial profile across the bands, last 5 minutes:
--    pressure lowest in the eye, wind and rain peaking in the eyewall.
SELECT storm_band,
       COUNT(DISTINCT sensor_id)             AS sensors,
       ROUND(AVG(range_to_eye_km), 0)        AS avg_range_km,
       ROUND(AVG(sea_level_pressure_hpa), 1) AS avg_pressure_hpa,
       ROUND(AVG(wind_speed_ms), 1)          AS avg_wind_ms,
       ROUND(AVG(rain_rate_mmh), 1)          AS avg_rain_mmh,
       ROUND(AVG(rel_humidity_pct), 0)       AS avg_rh_pct
FROM l1_iot
WHERE _epoch_start >= now() - INTERVAL '5 minutes'
  AND mission_state = 'tracking'
GROUP BY storm_band
ORDER BY avg_range_km;

-- 7. Strongest winds — top 10 readings in the last 10 minutes, with where they
--    were measured (the geometry) and by whom.
SELECT sensor_id,
       sensor_model,
       storm_band,
       ROUND(CAST(latitude AS DOUBLE), 3)  AS lat,
       ROUND(CAST(longitude AS DOUBLE), 3) AS lng,
       ROUND(CAST(altitude AS DOUBLE), 0)  AS alt_ft,
       ROUND(wind_speed_ms, 1)             AS wind_ms,
       ROUND(sea_level_pressure_hpa, 1)    AS pressure_hpa
FROM l1_iot
WHERE _epoch_start >= now() - INTERVAL '10 minutes'
  AND mission_state = 'tracking'
ORDER BY wind_speed_ms DESC
LIMIT 10;

-- 8. Vertical structure — the warm core: air temperature by altitude band in
--    the eye versus the outer storm, last 10 minutes.
SELECT sensor_model,
       storm_band,
       ROUND(AVG(CAST(altitude AS DOUBLE)), 0) AS avg_alt_ft,
       ROUND(AVG(air_temp_c), 1)               AS avg_temp_c,
       ROUND(AVG(wind_speed_ms), 1)            AS avg_wind_ms
FROM l1_iot
WHERE _epoch_start >= now() - INTERVAL '10 minutes'
  AND mission_state = 'tracking'
  AND storm_band IN ('eye', 'outer')
GROUP BY sensor_model, storm_band
ORDER BY sensor_model, storm_band;

-- 9. Swarm health — battery and zero deltas per launch site, last 15 minutes.
--    A sensor's samples delta is 0 on its first report (lag has no previous
--    value) and on every reboot, where FlexStream's floor_at_zero clamps the
--    negative delta after samples_total resets to 0. Hilo's sensors stay parked,
--    batteries full, until their launch half-way through the storm.
SELECT launch_site,
       COUNT(DISTINCT sensor_id)                    AS sensors,
       ROUND(AVG(battery_pct), 1)                   AS avg_battery_pct,
       ROUND(MIN(battery_pct), 1)                   AS min_battery_pct,
       SUM(CASE WHEN samples = 0 THEN 1 ELSE 0 END) AS zero_deltas
FROM l1_iot
WHERE _epoch_start >= now() - INTERVAL '15 minutes'
  AND mission_state IS NOT NULL
GROUP BY launch_site
ORDER BY launch_site;

-- 10. The L1 payoff — drill into ONE sensor, epoch by epoch: its track and
--     altitude, where it sits in the storm, what it measures, and the RAW
--     cumulative counter beside the reset-safe delta (full fidelity, no
--     aggregation).
SELECT _epoch_start,
       mission_state,
       ROUND(CAST(latitude AS DOUBLE), 3)  AS lat,
       ROUND(CAST(longitude AS DOUBLE), 3) AS lng,
       ROUND(CAST(altitude AS DOUBLE), 0)  AS alt_ft,
       storm_band,
       ROUND(range_to_eye_km, 1)           AS range_km,
       ROUND(sea_level_pressure_hpa, 1)    AS pressure_hpa,
       ROUND(wind_speed_ms, 1)             AS wind_ms,
       samples_total,
       samples
FROM l1_iot
WHERE sensor_id = 'sn-000001'
  AND _epoch_start >= now() - INTERVAL '5 minutes'
  AND mission_state IS NOT NULL
ORDER BY _epoch_start
LIMIT 30;
