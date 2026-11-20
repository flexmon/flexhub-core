-- Dimension Table - Current State
-- Simplified for testing (no read_mfb, uses regular tables)
WITH all_data AS (
    SELECT * FROM {{table_name}}_snapshot
    UNION ALL
    SELECT * FROM {{table_name}}_events
),
latest AS (
    SELECT
        *,
        ROW_NUMBER() OVER (PARTITION BY name ORDER BY event_timestamp DESC) as rn
    FROM all_data
)
SELECT
    name,
    resource_type,
    event_timestamp,
    available
FROM latest
WHERE rn = 1 AND available = true
