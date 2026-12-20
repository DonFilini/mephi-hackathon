SELECT (
  (SELECT count(*) FROM silver.network_kpi k LEFT JOIN silver.network_infrastructure i USING(cell_id)
   WHERE i.cell_id IS NULL OR k.region IS DISTINCT FROM i.region OR k.technology IS DISTINCT FROM i.technology)
  +
  (SELECT count(*) FROM silver.network_events e LEFT JOIN silver.network_infrastructure i USING(cell_id)
   WHERE i.cell_id IS NULL OR e.region IS DISTINCT FROM i.region OR e.technology IS DISTINCT FROM i.technology)
)::bigint AS violations
