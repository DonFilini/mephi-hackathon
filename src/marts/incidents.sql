-- Детализация: день UTC × регион × технология × важность × статус решения.
CREATE TEMP TABLE stage_incidents_daily ON COMMIT DROP AS
SELECT (event_timestamp AT TIME ZONE 'UTC')::date AS day_start,
       region,technology,severity,resolution_status,
       count(*) AS event_count,count(DISTINCT cell_id) AS affected_cells,
       count(*) FILTER(WHERE left(source_kind,10)='synthetic_') AS synthetic_events,
       count(*) FILTER(WHERE is_late) AS late_events
FROM silver.network_events
GROUP BY 1,2,3,4,5
