-- Детализация: регион × технология × день UTC. Средние и P95 считаются по фактам Silver, а не по средним за час.
CREATE TEMP TABLE stage_regional_kpi_daily ON COMMIT DROP AS
SELECT region,technology,("timestamp" AT TIME ZONE 'UTC')::date AS day_start,
       count(DISTINCT cell_id) AS cell_count,
       count(*) AS measurement_count,avg(throughput::numeric)::float8 AS avg_throughput,avg(latency::numeric)::float8 AS avg_latency,
       percentile_cont(0.95) WITHIN GROUP(ORDER BY latency) AS p95_latency,
       sum(traffic_volume::numeric)::float8 AS total_traffic_volume,count(traffic_volume) AS traffic_observed,
       avg(packet_loss::numeric)::float8 AS avg_packet_loss,count(packet_loss) AS packet_loss_observed,
       avg(prb_utilization::numeric)::float8 AS avg_prb_utilization,count(prb_utilization) AS prb_observed,
       max(users_connected) AS peak_users_connected,
       count(congestion) AS congestion_observed,count(*) FILTER(WHERE congestion=1) AS congested_rows,
       avg(congestion::float8) AS congestion_rate,
       count(*) FILTER(WHERE source_kind='provided') AS provided_rows,
       count(*) FILTER(WHERE left(source_kind,10)='synthetic_') AS synthetic_rows,
       count(*) FILTER(WHERE left(metadata_source_kind,10)='synthetic_') AS synthetic_metadata_rows,
       count(*) FILTER(WHERE is_late) AS late_rows
FROM silver.network_kpi
GROUP BY 1,2,3
