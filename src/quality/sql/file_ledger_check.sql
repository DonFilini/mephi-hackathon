WITH b AS (
   SELECT 'network_kpi' AS dataset, file_sha256,count(*) AS n FROM bronze.network_kpi GROUP BY 1,2
   UNION ALL SELECT 'network_events',file_sha256,count(*) FROM bronze.network_events GROUP BY 1,2
   UNION ALL SELECT 'network_infrastructure',file_sha256,count(*) FROM bronze.network_infrastructure GROUP BY 1,2
)
SELECT count(*) AS violations
FROM bronze.loaded_files f FULL JOIN b USING(dataset,file_sha256)
WHERE f.dataset IS NULL OR f.row_count IS DISTINCT FROM coalesce(b.n,0)
