-- flex-local-demo — HawkEye pipeline checks (SIMULATION). Run with `make hawkeye-checks`.
-- A check passes when it prints `true` or no rows. Each covers the last five
-- complete minutes (files land when their minute closes). How well the swarm
-- located what was really there is `make hawkeye-score` (fixes vs ground truth).

-- name: 1. drones — every 1-second epoch holds a row from ≥ 97 % of the swarm (rows: epochs that don't)
WITH per_epoch AS (
  SELECT _epoch, COUNT(status) AS drones
  FROM hawkeye_drones
  WHERE _epoch_start >= date_bin(INTERVAL '1 minute', now(), TIMESTAMP '1970-01-01') - INTERVAL '6 minutes'
    AND _epoch_start <  date_bin(INTERVAL '1 minute', now(), TIMESTAMP '1970-01-01') - INTERVAL '1 minute'
  GROUP BY _epoch
)
SELECT _epoch, drones FROM per_epoch
WHERE drones < 0.97 * (SELECT MAX(drones) FROM per_epoch)
ORDER BY _epoch;

-- name: 2. files — each 1-minute file holds 60 one-second epochs of drones and of heat
SELECT
  (SELECT COUNT(DISTINCT _epoch) FROM hawkeye_drones
   WHERE _epoch_start >= date_bin(INTERVAL '1 minute', now(), TIMESTAMP '1970-01-01') - INTERVAL '6 minutes'
     AND _epoch_start <  date_bin(INTERVAL '1 minute', now(), TIMESTAMP '1970-01-01') - INTERVAL '1 minute'
     AND status IS NOT NULL) = 300
  AND
  (SELECT COUNT(DISTINCT _epoch) FROM hawkeye_heat
   WHERE _epoch_start >= date_bin(INTERVAL '1 minute', now(), TIMESTAMP '1970-01-01') - INTERVAL '6 minutes'
     AND _epoch_start <  date_bin(INTERVAL '1 minute', now(), TIMESTAMP '1970-01-01') - INTERVAL '1 minute'
     AND signatures > 0) = 300 AS pass;

-- name: 3. drones stay over the survey strip (± 1 km)
SELECT COUNT(*) = 0 AS pass
FROM hawkeye_drones
WHERE _epoch_start >= date_bin(INTERVAL '1 minute', now(), TIMESTAMP '1970-01-01') - INTERVAL '6 minutes'
  AND _epoch_start <  date_bin(INTERVAL '1 minute', now(), TIMESTAMP '1970-01-01') - INTERVAL '1 minute'
  AND status IS NOT NULL
  AND (latitude NOT BETWEEN 33.07 AND 33.19 OR longitude NOT BETWEEN -117.39 AND -117.255);

-- name: 4. heat — every located signature has ≥ 2 drones' views, a count and a class
SELECT COUNT(*) = 0 AS pass
FROM hawkeye_heat
WHERE _epoch_start >= date_bin(INTERVAL '1 minute', now(), TIMESTAMP '1970-01-01') - INTERVAL '6 minutes'
  AND _epoch_start <  date_bin(INTERVAL '1 minute', now(), TIMESTAMP '1970-01-01') - INTERVAL '1 minute'
  AND signatures IS NOT NULL
  AND (views < 2 OR signatures < 1
       OR class NOT IN ('person', 'vehicle', 'train', 'fire', 'rooftop', 'unknown'));

-- name: 5. heat — anomaly scores are in 0..1 and every flagged cell gives its reason
SELECT COUNT(*) = 0 AS pass
FROM hawkeye_heat
WHERE _epoch_start >= date_bin(INTERVAL '1 minute', now(), TIMESTAMP '1970-01-01') - INTERVAL '6 minutes'
  AND _epoch_start <  date_bin(INTERVAL '1 minute', now(), TIMESTAMP '1970-01-01') - INTERVAL '1 minute'
  AND signatures IS NOT NULL
  AND (anomaly < 0 OR anomaly > 1 OR (anomaly > 0 AND anomaly_reason = ''));
