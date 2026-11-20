-- flex-local-demo — Skywatch sample queries (SIMULATION; SKYWATCH-PLAN.md §9).
-- Run them all with `make skywatch-queries`, or one with `make query SQL="..."`.
--
-- skywatch_tracks    GFB, one row per located threat per second (1 s epochs, 10 per file)
--   track_id, longitude, latitude, altitude (feet), class (drone | decoy | missile),
--   class_id, state (tentative | tracking | coasting | dropped), state_id, sim_ts,
--   sigma_m, speed_kmh, heading_deg, sensors, fixes, age_s, f0_hz,
--   predicted_target, eta_s (simulated seconds), track_hue, event_ts
--
-- skywatch_contacts  GFB, one row per sensor per second while it locates a track
--   sensor_id, longitude, latitude, track_id, track_hue (0 = released), class_id,
--   level_db, snr_db, event_ts
--
-- skywatch_truth     GFB, the simulator's ground truth per threat per second
--   threat_id, longitude, latitude, altitude (feet), class, direction, target,
--   phase (launch | transit | terminal | destroyed | impact), wave, sim_ts,
--   speed_kmh, heading_deg, event_ts
--
-- All carry FlexDB's virtual time columns _epoch, _epoch_start, _epoch_end; every
-- query is time-scoped with them. Files close every 10 s: "now" on disk is up to
-- ~15 s behind the live stream, so the "latest" queries look back a minute. Each
-- query is preceded by a `-- name:` line.

-- name: the picture now — located threats by class and state in the latest second on disk
WITH recent AS (
  SELECT _epoch_start, class, state FROM skywatch_tracks
  WHERE _epoch_start >= now() - INTERVAL '1 minute'
)
SELECT class, state, COUNT(*) AS threats
FROM recent
WHERE _epoch_start = (SELECT MAX(_epoch_start) FROM recent WHERE state IS NOT NULL)
  AND state IS NOT NULL AND state <> 'dropped'
GROUP BY class, state ORDER BY threats DESC;

-- name: what is coming — tracks heading for each city now, and the soonest arrival
WITH recent AS (
  SELECT _epoch_start, predicted_target, eta_s, state FROM skywatch_tracks
  WHERE _epoch_start >= now() - INTERVAL '1 minute'
)
SELECT predicted_target AS city, COUNT(*) AS tracks,
       ROUND(MIN(eta_s) / 60.0, 1) AS soonest_min_simulated
FROM recent
WHERE _epoch_start = (SELECT MAX(_epoch_start) FROM recent WHERE state IS NOT NULL)
  AND state = 'tracking' AND predicted_target <> ''
GROUP BY predicted_target ORDER BY tracks DESC;

-- name: the busiest sensors — sensors locating the most tracks in the last 10 minutes
SELECT sensor_id, COUNT(DISTINCT track_id) AS tracks, COUNT(*) AS seconds,
       ROUND(AVG(snr_db), 1) AS mean_snr_db
FROM skywatch_contacts
WHERE _epoch_start >= now() - INTERVAL '10 minutes' AND track_hue > 0
GROUP BY sensor_id ORDER BY tracks DESC, seconds DESC LIMIT 10;

-- name: located vs in the air — per minute over the last 15 minutes (mean per second)
WITH t AS (
  SELECT date_bin(INTERVAL '1 minute', _epoch_start, TIMESTAMP '1970-01-01') AS minute,
         COUNT(*) * 1.0 / COUNT(DISTINCT _epoch_start) AS tracks
  FROM skywatch_tracks
  WHERE _epoch_start >= now() - INTERVAL '15 minutes' AND state IN ('tracking', 'coasting')
  GROUP BY 1
), g AS (
  SELECT date_bin(INTERVAL '1 minute', _epoch_start, TIMESTAMP '1970-01-01') AS minute,
         COUNT(*) * 1.0 / COUNT(DISTINCT _epoch_start) AS in_the_air
  FROM skywatch_truth
  WHERE _epoch_start >= now() - INTERVAL '15 minutes' AND phase IN ('launch', 'transit', 'terminal')
  GROUP BY 1
)
SELECT g.minute, ROUND(g.in_the_air) AS in_the_air, ROUND(COALESCE(t.tracks, 0)) AS tracks
FROM g LEFT JOIN t ON t.minute = g.minute ORDER BY g.minute;

-- name: how the wave ends — threats destroyed and reaching their targets, last 30 minutes
SELECT target, phase, COUNT(DISTINCT threat_id) AS threats
FROM skywatch_truth
WHERE _epoch_start >= now() - INTERVAL '30 minutes' AND phase IN ('destroyed', 'impact')
GROUP BY target, phase ORDER BY target, phase;
