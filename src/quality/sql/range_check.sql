SELECT (
  (SELECT count(*) FROM silver.network_kpi WHERE
       NOT (throughput BETWEEN 0 AND 1000000 AND latency BETWEEN 0 AND 600000)
       OR (traffic_volume IS NOT NULL AND NOT traffic_volume BETWEEN 0 AND 1000000000)
       OR (packet_loss IS NOT NULL AND NOT packet_loss BETWEEN 0 AND 100)
       OR (prb_utilization IS NOT NULL AND NOT prb_utilization BETWEEN 0 AND 100)
       OR (download_speed IS NOT NULL AND NOT download_speed BETWEEN 0 AND 1000000)
       OR (upload_speed IS NOT NULL AND NOT upload_speed BETWEEN 0 AND 1000000)
       OR (users_connected IS NOT NULL AND NOT users_connected BETWEEN 0 AND 1000000000)
       OR (congestion IS NOT NULL AND congestion NOT IN (0,1))
       OR technology NOT IN ('4G','5G') OR kpi_profile NOT IN ('provided','spec'))
  +
  (SELECT count(*) FROM silver.network_infrastructure WHERE technology NOT IN ('4G','5G'))
  +
  (SELECT count(*) FROM silver.network_events WHERE severity NOT IN ('LOW','MEDIUM','HIGH','CRITICAL')
     OR resolution_status NOT IN ('OPEN','IN_PROGRESS','RESOLVED') OR technology NOT IN ('4G','5G'))
)::bigint AS violations
