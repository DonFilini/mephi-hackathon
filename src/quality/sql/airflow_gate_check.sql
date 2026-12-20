-- Из XCom подставляется только доверенный ключ запуска на основе SHA, созданный внутри конвейера.
-- Отдельно проверяются манифест, последний снимок Silver и результат обработки каждого источника.
{% set key = ti.xcom_pull(task_ids='audit_quality')['pipeline_run_id'] %}
SELECT
 EXISTS (SELECT 1 FROM quality.pipeline_runs
         WHERE pipeline_run_id='{{ key }}'
           AND silver_run_id=(SELECT run_id FROM etl.silver_builds ORDER BY finished_at DESC,run_id DESC LIMIT 1)),
 (SELECT count(*) FROM quality.data_quality_results WHERE pipeline_run_id='{{ key }}')
   = (SELECT check_count FROM quality.pipeline_runs WHERE pipeline_run_id='{{ key }}'),
 (SELECT count(*) FROM bronze.network_kpi)
   = (SELECT count(*) FROM silver.network_kpi)
      +(SELECT count(*) FROM quarantine.records WHERE dataset='network_kpi'),
 (SELECT count(*) FROM bronze.network_events)
   = (SELECT count(*) FROM silver.network_events)
      +(SELECT count(*) FROM quarantine.records WHERE dataset='network_events'),
 (SELECT count(*) FROM bronze.network_infrastructure)
   = (SELECT count(*) FROM silver.network_infrastructure)
      +(SELECT count(*) FROM quarantine.records WHERE dataset='network_infrastructure')
