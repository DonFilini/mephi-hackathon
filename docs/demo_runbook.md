# План демонстрации

Выделите на показ 5–7 минут. Презентация, видео и этот сценарий используют одни и те же примеры.

## Порядок показа

1. Откройте `data/source/README.md` и `reports/team/source_profile.json`. Объясните, что выданный CSV содержит 3 605 строк, а дополнительный объём и два источника созданы отдельно и помечены как синтетические.
2. Если запускаете проект на защите, используйте пустую учебную базу и выполните `docker compose run --build --rm pipeline`. CLI-вариант описан в корневом README. Если запуск уже выполнен, покажите `reports/team/demo_result.json`.
3. Покажите DAG `telecom_pipeline` в Airflow Graph/Grid. Если стенд не запущен, откройте состояния прогонов в `reports/team/airflow/airflow_validation.json` и уточните, что это сохранённый отчёт.
4. Покажите одну запись из карантина. В данном примере `latency = -5` отклонена с причиной `RANGE_LATENCY`:

   ```sql
   SELECT source_file, row_number, raw_payload->>'latency', reason_codes
   FROM quarantine.records
   WHERE 'RANGE_LATENCY' = ANY(reason_codes);
   ```

5. Покажите результаты проверок качества и объясните сверку количества строк между Bronze, Silver и карантином.

   ```sql
   SELECT check_name, passed, observed, expectation
   FROM quality.data_quality_results
   WHERE pipeline_run_id = (
       SELECT pipeline_run_id
       FROM quality.pipeline_runs
       WHERE status = 'PASSED'
       ORDER BY finished_at DESC
       LIMIT 1
   )
   ORDER BY check_name;
   ```

6. Откройте `reports/team/dashboard.html`: выберите Central и 5G, измените период и покажите KPI, события и карантин. Затем выполните запрос №2 из `src/marts/analytics.sql`.
7. Завершите сравнением инкремента и повторного запуска. В отчёте повторный запуск не добавляет файлов и не меняет Silver, карантин или Gold. В отрицательном сценарии провал свежести блокирует обновление Gold.
8. Назовите ограничения: данные в основном синтетические, а Silver пересобирается из Bronze snapshot, не работает как CDC.

## Отдельный запуск DAG

Для локального Docker-стенда:

```bash
docker compose up -d --build airflow-webserver airflow-scheduler
docker compose exec airflow-scheduler airflow dags unpause telecom_pipeline
docker compose exec airflow-scheduler airflow dags trigger telecom_pipeline
```

После успешного первого запуска подготовьте инкремент и запустите DAG ещё раз:

```bash
docker compose run --rm pipeline python -m src.pipeline prepare --incremental
docker compose exec airflow-scheduler airflow dags trigger telecom_pipeline
```

Повторите запуск DAG без новых файлов, чтобы показать идемпотентность. Подробные инструкции и настройки подключения находятся в `README.md` и `docs/testing.md`.

## Материалы

- Презентация: `slides/telecom_data_pipeline.pptx`.
- Видеофайл `media/telecom_demo.mp4` содержит запись озвучки тимлида; длительность превышает ограничение задания на 32 секунды.
- Результаты CLI: `reports/team/demo_result.json`.
- Результаты Airflow: `reports/team/airflow/airflow_validation.json`.
- Примеры запросов и ответов: `reports/team/airflow/analytics_samples.json`.
