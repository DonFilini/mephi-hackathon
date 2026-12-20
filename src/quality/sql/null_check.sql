-- Полнота проверяется с учётом профиля. Отсутствующие в исходнике показатели не заменяются нулями.
SELECT (
  (SELECT count(*) FROM silver.network_kpi
    WHERE cell_id IS NULL OR btrim(cell_id)='' OR "timestamp" IS NULL
      OR region IS NULL OR technology IS NULL OR throughput IS NULL OR latency IS NULL
      OR kpi_profile IS NULL OR source_kind IS NULL OR metadata_source_kind IS NULL
      OR (kpi_profile='provided' AND (users_connected IS NULL OR download_speed IS NULL
          OR upload_speed IS NULL OR congestion IS NULL))
      OR (kpi_profile='spec' AND (traffic_volume IS NULL OR packet_loss IS NULL OR prb_utilization IS NULL)))
  +
  (SELECT count(*) FROM silver.network_infrastructure
    WHERE cell_id IS NULL OR btrim(cell_id)='' OR region IS NULL OR btrim(region)=''
        OR city IS NULL OR btrim(city)='' OR technology IS NULL OR installation_date IS NULL
        OR equipment_type IS NULL OR btrim(equipment_type)='' OR vendor IS NULL OR btrim(vendor)='')
  +
  (SELECT count(*) FROM silver.network_events
    WHERE event_id IS NULL OR btrim(event_id)='' OR cell_id IS NULL OR btrim(cell_id)=''
      OR event_timestamp IS NULL OR event_type IS NULL OR btrim(event_type)=''
      OR severity IS NULL OR resolution_status IS NULL OR description IS NULL
      OR region IS NULL OR technology IS NULL)
)::bigint AS violations
