-- ─────────────────────────────────────────────────────────────────────
-- FlexDB Reproducible Query Benchmark
-- ─────────────────────────────────────────────────────────────────────
-- Run with: FLEXDB_DATA_DIR=../../public/data cargo run -- --repl
-- Or via HTTP:
--   curl -s -X POST http://localhost:8090/query \
--     -H "Content-Type: application/json" \
--     -d '{"sql": "<paste SQL here>"}'
-- ─────────────────────────────────────────────────────────────────────

-- ═══════════════════════════════════════════════════════════════════
-- 1. SIM DATA — GFB (aircraft_tracks) — 76,163 entities, 1440 epochs
-- ═══════════════════════════════════════════════════════════════════

-- 1a. Single epoch snapshot: top airlines by flight count at epoch 100
--     Expected: Delta ~4,586, United ~4,238, American ~4,132
--     Timing:   ~1.3s
SELECT airline, COUNT(*) AS flights,
       ROUND(AVG(demand_mbps),2) AS avg_mbps,
       ROUND(MAX(demand_mbps),2) AS max_mbps
FROM aircraft_tracks
WHERE _epoch = 100 AND demand_mbps > 0
GROUP BY airline
ORDER BY avg_mbps DESC
LIMIT 10;

-- 1b. Windowed: 10-minute window (epochs 100-109)
--     Expected: Delta ~135,583 Mbps total over 10min
--     Timing:   ~1.3s
SELECT airline, COUNT(*) AS flights,
       ROUND(SUM(demand_mbps),2) AS total_mbps,
       ROUND(AVG(demand_mbps),2) AS avg_mbps
FROM aircraft_tracks
WHERE _epoch BETWEEN 100 AND 109
GROUP BY airline
ORDER BY total_mbps DESC
LIMIT 10;

-- 1c. Spatial + epoch: flights in US bounding box at epoch 200
--     Tests spatial UDF performance in epoch queries.
--     Timing:   ~2.3s
SELECT airline, tail_number,
       ROUND(demand_mbps,2) AS mbps,
       ROUND(latitude,2) AS lat, ROUND(longitude,2) AS lon
FROM aircraft_tracks
WHERE _epoch = 200
  AND st_point_in_bbox(latitude, longitude, 25.0, -130.0, 50.0, -60.0)
  AND demand_mbps > 10
ORDER BY mbps DESC
LIMIT 10;

-- 1d. 1-hour aggregate window (epochs 0-59)
--     Tests large window aggregation with DISTINCT.
--     Timing:   ~1.5s
SELECT airline,
       COUNT(DISTINCT _entity_id) AS unique_flights,
       ROUND(AVG(demand_mbps),2) AS avg_mbps,
       ROUND(MAX(demand_mbps),2) AS max_mbps
FROM aircraft_tracks
WHERE _epoch BETWEEN 0 AND 59 AND demand_mbps > 0
GROUP BY airline
ORDER BY avg_mbps DESC
LIMIT 10;


-- ═══════════════════════════════════════════════════════════════════
-- 2. SIM DATA — H3F (demand_metrics) — 1,472,833 cells, 1440 epochs
-- ═══════════════════════════════════════════════════════════════════

-- 2a. Single epoch: active cells at epoch 500
--     Expected: ~7,310 active cells, avg ~7.53 Mbps
--     Timing:   ~3.3s
SELECT COUNT(*) AS cells,
       ROUND(AVG(demand_mbps),2) AS avg_mbps,
       ROUND(MAX(demand_mbps),2) AS max_mbps
FROM demand_metrics
WHERE _epoch = 500 AND demand_mbps > 0;

-- 2b. 1-hour window by region (epochs 720-779)
--     Tests large-scale H3 aggregation.
--     Expected: Asia leads with ~12.9M Mbps total
--     Timing:   ~3.8s
SELECT region_name,
       COUNT(*) AS cell_epochs,
       ROUND(SUM(demand_mbps),2) AS total_mbps,
       ROUND(AVG(demand_mbps),2) AS avg_mbps
FROM demand_metrics
WHERE _epoch BETWEEN 720 AND 779 AND demand_mbps > 0
GROUP BY region_name
ORDER BY total_mbps DESC;


-- ═══════════════════════════════════════════════════════════════════
-- 3. SIM DATA — MFB (airline_revenue)
-- ═══════════════════════════════════════════════════════════════════
-- ⚠️  STATUS: BLOCKED — Rust mfb.rs reader rejects MFB2 magic.
--     The JS encoder switched to MFB v2 format ("MFB2") but the static
--     Rust reader (format/mfb.rs line 79) only accepts "MFB1".
--     Fix: update read_mfb_base() to accept both MFB1 and MFB2.

-- 3a. Single epoch revenue (epoch 100)
SELECT airline, ROUND(SUM(revenue_usd),2) AS revenue, COUNT(*) AS flights
FROM airline_revenue
WHERE _epoch = 100
GROUP BY airline ORDER BY revenue DESC LIMIT 10;

-- 3b. 1-hour window revenue (epochs 100-159)
SELECT airline, ROUND(SUM(revenue_usd),2) AS revenue,
       ROUND(AVG(revenue_usd),4) AS avg_rev
FROM airline_revenue
WHERE _epoch BETWEEN 100 AND 159
GROUP BY airline ORDER BY revenue DESC LIMIT 10;

-- 3c. Full-day aggregate
SELECT airline, ROUND(SUM(revenue_usd),2) AS total_revenue, COUNT(*) AS obs
FROM airline_revenue
WHERE revenue_usd > 0
GROUP BY airline ORDER BY total_revenue DESC LIMIT 10;


-- ═══════════════════════════════════════════════════════════════════
-- 4. GCP STREAMING — MFB (level2-ipfix-usage-metrics-us)
-- ═══════════════════════════════════════════════════════════════════

-- 4a. Airline bandwidth usage (all windows)
--     Expected: Delta ~3,660 GB in, American ~3,250 GB in
--     Timing:   ~45s (scans all 30 GCS files)
SELECT airline,
       ROUND(SUM(incoming_octets)/1e9, 2) AS gb_in,
       ROUND(SUM(outgoing_octets)/1e9, 2) AS gb_out,
       COUNT(*) AS flows
FROM "level2-ipfix-usage-metrics-us"
WHERE airline <> ''
GROUP BY airline
ORDER BY gb_in DESC
LIMIT 10;

-- 4b. Service classification — top services by forward-link bandwidth
SELECT service_broad,
       COUNT(*) AS flows,
       ROUND(SUM(fl_avg_flow_kbps)/1e3, 2) AS total_mbps_fl,
       ROUND(SUM(incoming_octets)/1e9, 2) AS gb_in
FROM "level2-ipfix-usage-metrics-us"
WHERE service_broad <> ''
GROUP BY service_broad
ORDER BY gb_in DESC
LIMIT 10;

-- 4c. NDR enrichment verification — check fill rates
--     Expected: realm/beamid/satelliteid/lat/lon/alt/h3 columns exist.
--     If fills are 0, the NDR JOIN has no matching data.
SELECT COUNT(*) AS total,
       COUNT(realm) AS has_realm,
       COUNT(beamid) AS has_beam,
       COUNT(satelliteid) AS has_sat,
       COUNT(latitude) AS has_lat,
       COUNT(h3_4) AS has_h3
FROM "level2-ipfix-usage-metrics-us";

-- 4d. Schema inspection
SELECT * FROM "level2-ipfix-usage-metrics-us" LIMIT 3;


-- ═══════════════════════════════════════════════════════════════════
-- 5. GCP STREAMING — MFB (metrics-stream)
-- ═══════════════════════════════════════════════════════════════════
-- ⚠️  STATUS: PARTIAL — GROUP BY queries panic on column index
--     mismatch (DataFusion projection bug with streaming provider).
--     Simple SELECT * LIMIT works, aggregate queries fail.

-- 5a. Schema preview (works)
SELECT * FROM "metrics-stream" LIMIT 3;

-- 5b. Terminal type aggregation (currently panics)
SELECT terminal_type, COUNT(*) AS n,
       ROUND(SUM(bytes_delta)/1e9, 2) AS gb
FROM "metrics-stream"
WHERE terminal_type <> ''
GROUP BY terminal_type
ORDER BY gb DESC LIMIT 10;

-- 5c. Satellite traffic summary (currently panics)
SELECT satellite, COUNT(*) AS rows,
       ROUND(SUM(bytes_delta)/1e9, 2) AS gb
FROM "metrics-stream"
GROUP BY satellite
ORDER BY gb DESC LIMIT 10;
