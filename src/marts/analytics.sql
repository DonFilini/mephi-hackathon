-- Пример 1: задержка и пропускная способность по региону, технологии и дню.
SELECT day_start,region,technology,measurement_count,round(avg_throughput::numeric,2) AS avg_throughput,
       round(avg_latency::numeric,2) AS avg_latency,round(p95_latency::numeric,2) AS p95_latency,
       packet_loss_observed,measurement_count-packet_loss_observed AS packet_loss_unknown,
       provided_rows,synthetic_rows
FROM gold.regional_kpi_daily ORDER BY day_start DESC,region,technology;

-- Пример 2: ячейки с наибольшей долей наблюдений перегрузки, взвешенной по числу строк.
SELECT cell_id,region,technology,sum(measurement_count) AS measurements,
       round(100.0*sum(congested_rows)/NULLIF(sum(congestion_observed),0),2) AS congestion_pct,
       round((sum(avg_latency*measurement_count)/NULLIF(sum(measurement_count),0))::numeric,2) AS avg_latency
FROM gold.cell_kpi_hourly GROUP BY cell_id,region,technology
HAVING sum(congestion_observed)>0 ORDER BY congestion_pct DESC,measurements DESC,cell_id LIMIT 10;

-- Пример 3: незакрытые инциденты высокой и критической важности по региону и дню.
SELECT day_start,region,sum(event_count) AS unresolved_high_critical
FROM gold.incidents_daily
WHERE severity IN ('HIGH','CRITICAL') AND resolution_status<>'RESOLVED'
GROUP BY 1,2 ORDER BY 1 DESC,3 DESC,2;

-- Пример 4: анализ исходных измерений отдельно от синтетических KPI.
-- Регион и технология, назначенные пяти исходным вышкам, также сгенерированы искусственно.
SELECT cell_id,date_trunc('day',"timestamp",'UTC') AS day_utc,
       count(*) AS kpi_count,avg(throughput) AS avg_throughput,avg(latency) AS avg_latency
FROM silver.network_kpi WHERE source_kind='provided'
GROUP BY 1,2 ORDER BY 1,2;

-- Пример 5: актуальный карантин и происхождение записи в текстовом виде.
SELECT q.dataset,q.source_file,q.row_number,q.reason_codes,q.raw_payload
FROM quarantine.records q WHERE 'RANGE_LATENCY'=ANY(q.reason_codes);
