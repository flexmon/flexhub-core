-- flex-local-demo — HawkEye sample queries (SIMULATION; HAWKEYE-PLAN.md §10).
-- Run them all with `make hawkeye-queries`, or one with `make query SQL="..."`.
--
-- hawkeye_drones  GFB, one row per drone per second (1 s epochs, 60 per file)
--   drone_id, longitude, latitude, altitude (feet), heading_deg, ground_speed_ms,
--   status (survey | turn | sensor_fault | link_degraded), lane, battery_pct,
--   link_quality, sensor_temp_c, scenario_hour, sun_elev_deg, ambient_c, event_ts
--
-- hawkeye_heat    H3F on the level-12 grid (cell edge ≈ 10.8 m): one row per cell
--                 holding triangulated heat, per second (1 s epochs, 60 per file)
--   h3_cell_id (the H3 index; to_hex() shows it the usual way), delta_t_c,
--   heat_power (°C·m²), signatures (fixes in the cell), views (drones behind the
--   best fix), class (person | vehicle | train | fire | rooftop | unknown),
--   class_id, anomaly (0..1), anomaly_reason (zone:<name>, stationary:<name>,
--   fire, hot_spot, crowd, unclassified), event_ts
--
-- Both carry FlexDB's virtual time columns _epoch, _epoch_start, _epoch_end; every
-- query is time-scoped with them. A cell that holds heat in some seconds of a
-- 1-minute file is "no data" (NULL) in the others, so heat queries keep
-- `signatures > 0`. Files are written when their minute closes: "now" in FlexDB
-- is up to a minute behind the live stream, so the "latest" queries look back
-- two minutes. Each query is preceded by a `-- name:` line.

-- name: the swarm now — drones by status in the latest second on disk
-- (every scan keeps a literal time window: an epoch filter computed by a
-- subquery isn't pushed down, and the scan would read every live file)
WITH recent AS (
  SELECT _epoch_start, status, battery_pct FROM hawkeye_drones
  WHERE _epoch_start >= now() - INTERVAL '2 minutes'
)
SELECT status, COUNT(*) AS drones, ROUND(AVG(battery_pct), 1) AS battery_pct
FROM recent
WHERE _epoch_start = (SELECT MAX(_epoch_start) FROM recent WHERE status IS NOT NULL)
  AND status IS NOT NULL
GROUP BY status ORDER BY drones DESC;

-- name: what the swarm sees — heat signatures by class over the last 5 minutes
SELECT class, SUM(signatures) AS signatures, ROUND(AVG(views), 1) AS mean_views,
       ROUND(AVG(delta_t_c), 1) AS mean_delta_t_c
FROM hawkeye_heat
WHERE _epoch_start >= now() - INTERVAL '5 minutes' AND signatures > 0
GROUP BY class ORDER BY signatures DESC;

-- name: the hottest cells in the last 2 minutes
SELECT to_hex(CAST(h3_cell_id AS BIGINT)) AS h3_cell, class, ROUND(MAX(heat_power)) AS heat_power,
       MAX(views) AS views, MAX(anomaly) AS anomaly
FROM hawkeye_heat
WHERE _epoch_start >= now() - INTERVAL '2 minutes' AND signatures > 0
GROUP BY h3_cell_id, class ORDER BY heat_power DESC LIMIT 10;

-- name: anomalies (score ≥ 0.5) by reason over the last hour
SELECT anomaly_reason, COUNT(*) AS cell_seconds, COUNT(DISTINCT h3_cell_id) AS cells,
       MIN(_epoch_start) AS first_seen, MAX(_epoch_start) AS last_seen
FROM hawkeye_heat
WHERE _epoch_start >= now() - INTERVAL '1 hour' AND anomaly >= 0.5
GROUP BY anomaly_reason ORDER BY cell_seconds DESC;

-- name: people in the rail corridor in the last 5 minutes
SELECT _epoch_start, to_hex(CAST(h3_cell_id AS BIGINT)) AS h3_cell, views, ROUND(anomaly, 2) AS anomaly
FROM hawkeye_heat
WHERE _epoch_start >= now() - INTERVAL '5 minutes'
  AND class = 'person' AND anomaly_reason LIKE '%zone:rail_corridor%'
ORDER BY _epoch_start DESC LIMIT 20;

-- name: how many drones saw each signature (last 5 minutes)
SELECT views, SUM(signatures) AS signatures
FROM hawkeye_heat
WHERE _epoch_start >= now() - INTERVAL '5 minutes' AND signatures > 0
GROUP BY views ORDER BY views;

-- name: through the night — scenario time against people and vehicles seen, per minute
WITH clock AS (
  SELECT date_bin(INTERVAL '1 minute', _epoch_start, TIMESTAMP '1970-01-01') AS minute,
         ROUND(AVG(scenario_hour), 2) AS scenario_hour, ROUND(AVG(sun_elev_deg)) AS sun_elev_deg
  FROM hawkeye_drones
  WHERE _epoch_start >= now() - INTERVAL '30 minutes' AND drone_id = 'hx-00000'
  GROUP BY 1
), heat AS (
  SELECT date_bin(INTERVAL '1 minute', _epoch_start, TIMESTAMP '1970-01-01') AS minute,
         SUM(CASE WHEN class = 'person'  THEN signatures ELSE 0 END) / 60 AS people_per_s,
         SUM(CASE WHEN class = 'vehicle' THEN signatures ELSE 0 END) / 60 AS vehicles_per_s
  FROM hawkeye_heat
  WHERE _epoch_start >= now() - INTERVAL '30 minutes' AND signatures > 0
  GROUP BY 1
)
SELECT clock.minute, scenario_hour, sun_elev_deg, people_per_s, vehicles_per_s
FROM clock JOIN heat ON clock.minute = heat.minute
ORDER BY clock.minute;

-- name: the interference area — drones with a degraded link, per minute
SELECT date_bin(INTERVAL '1 minute', _epoch_start, TIMESTAMP '1970-01-01') AS minute,
       COUNT(DISTINCT drone_id) AS drones_degraded, ROUND(AVG(link_quality), 2) AS link_quality
FROM hawkeye_drones
WHERE _epoch_start >= now() - INTERVAL '1 hour' AND status = 'link_degraded'
GROUP BY 1 ORDER BY 1;
