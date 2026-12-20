SELECT CASE WHEN max(event_timestamp) BETWEEN
   %(reference)s::timestamptz - make_interval(hours => %(max_staleness)s)
   AND %(reference)s::timestamptz + make_interval(hours => %(max_future)s)
   THEN 0 ELSE 1 END::bigint AS violations
FROM silver.network_events
