-- SQLValueCheckOperator ожидает ноль критических ошибок; при отсутствии аудита публикация блокируется.
{% set key = ti.xcom_pull(task_ids='audit_quality')['pipeline_run_id'] %}
SELECT CASE WHEN EXISTS (SELECT 1 FROM quality.pipeline_runs WHERE pipeline_run_id='{{ key }}')
 THEN (SELECT count(*) FROM quality.data_quality_results
      WHERE pipeline_run_id='{{ key }}' AND severity='ERROR' AND NOT passed)
 ELSE 1 END
