-- flex-local-demo — data lifecycle invariants, checked in FlexDB.
-- Run one with:  make query SQL="<paste a query>"
--
-- Each query returns rows that are only non-empty (or non-zero) when an
-- invariant is violated, or a single summary row whose `ok` column is true.
-- All are time-scoped so FlexDB prunes shards.

-- 1. L2 cadence. The hop window is 300 s long and slides every 60 s, so every
--    row spans exactly 300 s, window starts are spaced 60 s apart with no gaps,
--    and each window carries the same number of (storm_band, sensor_model) groups.
SELECT COUNT(DISTINCT win_start)                               AS windows,
       (MAX(win_start) - MIN(win_start)) / 60 + 1              AS expected_windows,
       MIN(win_end - win_start)                                AS min_len_s,
       MAX(win_end - win_start)                                AS max_len_s,
       COUNT(*) / COUNT(DISTINCT win_start)                    AS groups_per_window,
       COUNT(DISTINCT win_start) = (MAX(win_start) - MIN(win_start)) / 60 + 1
         AND MIN(win_end - win_start) = 300
         AND MAX(win_end - win_start) = 300                    AS ok
FROM l2_iot
WHERE _epoch_start >= now() - INTERVAL '1 hour';

-- 2. L1 ↔ L2 correctness. For a closed window, the L2 aggregates must equal the
--    same aggregates recomputed from the full-fidelity L1 rows: tracking records
--    with event_ts in [win_start, win_end), per (storm_band, sensor_model).
--    The window checked is the newest one whose end is at least 3 minutes old,
--    so all of its L1 shards have been written. Returns one row per group whose
--    values differ — an empty result means L2 is exact.
WITH w AS (
  SELECT MAX(win_start) AS ws
  FROM l2_iot
  WHERE _epoch_start >= now() - INTERVAL '30 minutes'
    AND win_end <= CAST(EXTRACT(EPOCH FROM now()) AS BIGINT) - 180
),
l2 AS (
  SELECT CAST(storm_band AS VARCHAR) AS storm_band, CAST(sensor_model AS VARCHAR) AS sensor_model,
         samples, readings, hurricane_force_readings, pressure_min, wind_max
  FROM l2_iot, w
  WHERE _epoch_start >= now() - INTERVAL '30 minutes' AND win_start = w.ws
),
l1 AS (
  SELECT CAST(storm_band AS VARCHAR) AS storm_band, CAST(sensor_model AS VARCHAR) AS sensor_model,
         SUM(samples) AS samples, COUNT(*) AS readings,
         SUM(hurricane_force) AS hurricane_force_readings,
         MIN(sea_level_pressure_hpa) AS pressure_min, MAX(wind_speed_ms) AS wind_max
  FROM l1_iot, w
  WHERE _epoch_start >= now() - INTERVAL '30 minutes'
    AND mission_state = 'tracking'
    AND event_ts >= w.ws AND event_ts < w.ws + 300
  GROUP BY 1, 2
)
SELECT COALESCE(l2.storm_band, l1.storm_band)     AS storm_band,
       COALESCE(l2.sensor_model, l1.sensor_model) AS sensor_model,
       l2.samples AS l2_samples, l1.samples AS l1_samples,
       l2.readings AS l2_readings, l1.readings AS l1_readings,
       l2.pressure_min AS l2_pressure_min, l1.pressure_min AS l1_pressure_min
FROM l2 FULL OUTER JOIN l1
  ON l2.storm_band = l1.storm_band AND l2.sensor_model = l1.sensor_model
WHERE (l2.samples IS DISTINCT FROM l1.samples)           -- parenthesised: the parser binds
   OR (l2.readings IS DISTINCT FROM l1.readings)         -- IS DISTINCT FROM looser than OR
   OR (l2.hurricane_force_readings IS DISTINCT FROM l1.hurricane_force_readings)
   OR (l2.pressure_min IS DISTINCT FROM l1.pressure_min)
   OR (l2.wind_max IS DISTINCT FROM l1.wind_max);

-- 3. The same comparison as a one-row summary (totals across all groups).
--    Joined CTEs rather than scalar subqueries: FlexDB's planner does not
--    support a correlated scalar subquery in the SELECT list.
WITH w AS (
  SELECT MAX(win_start) AS ws
  FROM l2_iot
  WHERE _epoch_start >= now() - INTERVAL '30 minutes'
    AND win_end <= CAST(EXTRACT(EPOCH FROM now()) AS BIGINT) - 180
),
l2 AS (
  SELECT SUM(samples) AS samples, SUM(readings) AS readings
  FROM l2_iot, w
  WHERE _epoch_start >= now() - INTERVAL '30 minutes' AND win_start = w.ws
),
l1 AS (
  SELECT SUM(samples) AS samples, COUNT(*) AS readings
  FROM l1_iot, w
  WHERE _epoch_start >= now() - INTERVAL '30 minutes'
    AND mission_state = 'tracking' AND event_ts >= w.ws AND event_ts < w.ws + 300
)
SELECT w.ws AS win_start, l2.samples AS l2_samples, l1.samples AS l1_samples,
       l2.readings AS l2_readings, l1.readings AS l1_readings,
       l2.samples = l1.samples AND l2.readings = l1.readings AS ok
FROM w, l2, l1;

-- 4. L1 reset safety: the per-record delta is never negative, although the raw
--    samples_total counter resets to 0 whenever a sensor reboots.
SELECT MIN(samples) AS min_samples, MIN(samples) >= 0 AS ok
FROM l1_iot
WHERE _epoch_start >= now() - INTERVAL '10 minutes';

-- 5. L1 epoch grid: one report per sensor per 10-second epoch. Every epoch
--    holds exactly as many reports as there are sensors (DEVICES, 100,000 by
--    default). Reports are counted as COUNT(mission_state): the GFB grid has a
--    row per sensor per epoch whether or not the sensor reported, and a missing
--    report leaves its string columns NULL.
WITH e AS (
  SELECT _epoch, COUNT(mission_state) AS reports
  FROM l1_iot WHERE _epoch_start >= now() - INTERVAL '3 minutes'
  GROUP BY _epoch
),
s AS (
  SELECT COUNT(DISTINCT sensor_id) AS sensors
  FROM l1_iot WHERE _epoch_start >= now() - INTERVAL '3 minutes'
)
SELECT COUNT(*) AS epochs, MIN(e.reports) AS min_reports, MAX(e.reports) AS max_reports,
       s.sensors, MIN(e.reports) = s.sensors AND MAX(e.reports) = s.sensors AS ok
FROM e, s
GROUP BY s.sensors;
