-- Для каждой неизменяемой строки Bronze должен быть ровно один результат обработки.
WITH b AS (
    SELECT 'network_kpi' AS dataset,file_sha256,row_number FROM bronze.network_kpi
    UNION ALL SELECT 'network_events',file_sha256,row_number FROM bronze.network_events
    UNION ALL SELECT 'network_infrastructure',file_sha256,row_number FROM bronze.network_infrastructure
), d AS (
    SELECT 'network_kpi' AS dataset,file_sha256,row_number FROM silver.network_kpi
    UNION ALL SELECT 'network_events',file_sha256,row_number FROM silver.network_events
    UNION ALL SELECT 'network_infrastructure',file_sha256,row_number FROM silver.network_infrastructure
    UNION ALL SELECT dataset,file_sha256,row_number FROM quarantine.records
), disposition AS (
    SELECT dataset,file_sha256,row_number,count(*) AS n FROM d GROUP BY 1,2,3
)
SELECT count(*) AS violations FROM b FULL OUTER JOIN disposition p USING(dataset,file_sha256,row_number)
WHERE b.dataset IS NULL OR p.dataset IS NULL OR p.n<>1
