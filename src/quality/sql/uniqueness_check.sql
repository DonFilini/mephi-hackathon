SELECT (
  (SELECT count(*) FROM (SELECT cell_id,"timestamp" FROM silver.network_kpi GROUP BY 1,2 HAVING count(*)>1) a)
  +
  (SELECT count(*) FROM (SELECT event_id FROM silver.network_events GROUP BY 1 HAVING count(*)>1) b)
  +
  (SELECT count(*) FROM (SELECT cell_id FROM silver.network_infrastructure GROUP BY 1 HAVING count(*)>1) c)
  +
  (SELECT count(*) FROM (SELECT dataset,file_sha256,row_number FROM quarantine.records GROUP BY 1,2,3 HAVING count(*)>1) d)
)::bigint AS violations
