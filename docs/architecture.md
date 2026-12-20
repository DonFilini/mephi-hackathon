# Архитектура и модель данных

## Путь данных

Файлы из трёх источников регистрируются в Bronze. PySpark формирует Silver и отправляет некорректные записи в карантин. Затем проверки качества решают, можно ли публиковать данные в Gold. Airflow задаёт порядок этих шагов; тот же конвейер можно запустить через CLI.

## Порядок задач Airflow

```mermaid
flowchart TD
    A[init_warehouse]
    A --> S1[wait_kpi: FileSensor]
    A --> S2[wait_events: FileSensor]
    A --> S3[wait_infrastructure: FileSensor]
    S1 --> L1[load_kpi]
    S2 --> L2[load_events]
    S3 --> L3[load_infrastructure]
    L1 --> B[build_silver: PySpark]
    L2 --> B
    L3 --> B
    B --> D[audit_quality: 15 проверок]
    D --> C[SQLCheckOperator]
    D --> V[SQLValueCheckOperator]
    C --> G[build_gold]
    V --> G
    G --> H[publish_dashboard]
```

Три загрузчика независимы, но сначала создаётся схема. Spark запускается только после всех загрузок. SQLCheckOperator проверяет наличие аудита последнего снимка, число результатов и согласованность трёх источников; SQLValueCheckOperator требует отсутствия критических ошибок. Задача Gold дополнительно проверяет, что DQ run/silver_run_id относятся к одному снимку и все результаты на месте. Обе проверки должны завершиться успешно; транзакция Gold публикует всё целиком или не публикует ничего. Повторные попытки и callbacks Airflow регистрируют причины отказа (тип исключения, без текста, который может содержать секреты). Состояния задач и журналы доступны в Airflow.

## Модель хранения (ER)

```mermaid
erDiagram
    BRONZE_LOADED_FILES ||--o{ BRONZE_RAW : набор_и_SHA
    BRONZE_RAW ||--o| QUARANTINE_RECORDS : отклонённая_строка
    SILVER_INFRASTRUCTURE ||--o{ SILVER_KPI : cell_id
    SILVER_INFRASTRUCTURE ||--o{ SILVER_EVENTS : cell_id
    SILVER_BUILD ||--o{ QUALITY_PIPELINE_RUN : снимок
    QUALITY_PIPELINE_RUN ||--o{ DATA_QUALITY_RESULTS : проверка
    QUALITY_PIPELINE_RUN ||--o{ GOLD_BUILD : публикация
```

Схемы/таблицы:
- raw: файлы в data/raw; источник data/source (неизменяемый оригинал, SHA-256).
- bronze: loaded_files, network_kpi, network_events, network_infrastructure. Ключ строки file_sha256,row_number; метаданные загруженного файла по (dataset,file_sha256).
- silver: network_infrastructure (cell_id PK), network_kpi (cell_id,timestamp PK), network_events (event_id PK), FK cell_id на справочник; технические поля source_file, file_sha256, row_number, load_dttm, updated_at; признак is_late у фактов.
- quarantine.records: dataset + file_sha256 + row_number, raw_payload JSONB, parse_error, reason_codes TEXT[].
- etl.silver_builds / etl.gold_builds: идентификатор снимка, результат публикации и время.
- quality.pipeline_runs: pipeline_run_id PK, silver_run_id FK, reference_dttm, status, число проверок/ошибок. quality.data_quality_results: (pipeline_run_id,check_name) PK, category,severity,passed,observed,expectation,detail,checked_at.
- quality.task_events: идемпотентная запись FAILURE/RETRY по запуску, задаче, номеру попытки и событию.
- gold: cell_kpi_hourly, regional_kpi_daily, incidents_daily.

Правила входных форматов и таблиц описаны в `docs/data_contract.md`. Полные DDL находятся в `src/database/schema.sql` и `src/database/team_schema.sql`.

## Контроль качества данных (15 проверок)

| Проверка | Условие | Влияние |
|---|---|---|
| schema_contract | 0 отсутствующих/несовместимых колонок по типу и nullable | ERROR |
| required_values | 0 ошибок полноты, условие по KPI profile | ERROR |
| business_keys | 0 дубликатов PK | ERROR |
| reference_consistency | 0 FK-сирот и несогласованных метаданных | ERROR |
| kpi_and_enums_ranges | 0 нарушений диапазонов/enum | ERROR |
| kpi_freshness | MAX timestamp в окне reference − 24ч … reference + 48ч | ERROR |
| events_freshness | MAX event_timestamp в том же окне | ERROR |
| bronze_disposition | 0 строк без ровно одного назначения Silver или карантину | ERROR |
| file_ledger | 0 рассогласований счётчика реестра и Bronze | ERROR |
| quarantine_reason | 0 записей карантина без исходных данных и причины | ERROR |
| provided_mapping | 0 несовпадений throughput и download_speed для provided | ERROR |
| min_kpi_rows | >= 10 000 чистых KPI | ERROR |
| min_event_rows | >= 1 000 чистых событий | ERROR |
| min_infrastructure_rows | >= 500 чистых записей | ERROR |
| quarantine_share | <= 2% по умолчанию | WARN (мониторинг) |

Границы можно настраивать. freshness_mode=dataset использует фиксированную дату исторического набора; interval — дату конца интервала Airflow; параметр CLI --as-of позволяет задать её вручную. В карантине могут оставаться записи при успешном запуске: они исключены из Silver, но не потеряны. Одна запись карантина может иметь несколько reason_codes. WARN не блокирует публикацию, ERROR блокирует. Отчёт сохраняется и при отказе. Проверки используют уровень изоляции REPEATABLE READ. Последовательные публикации защищены advisory lock: сборки Silver и Gold не перекрываются. Новые файлы Bronze, поступившие после снимка, будут обработаны в следующем цикле.

## Gold: единицы измерения и агрегации

Схема в team_schema.sql. Метрики throughput/latency — AVG по исходным измерениям, P95 — percentile_cont(.95) по Silver внутри группы. SUM трафика и средние packet_loss/PRB считают наблюдавшиеся поля; для полностью неизвестного показателя результат NULL, дополнительно число наблюдений. Congestion_rate — доля 0..1 среди заполненных congestion; при сравнении групп используйте SUM(congested_rows)/SUM(congestion_observed), не среднее долей. Источник provided_rows/synthetic_rows/synthetic_metadata_rows указывает покрытие. События: event_count, affected_cells (число уникальных ячеек на заданном уровне детализации; при дальнейшем объединении это число не суммируется), synthetic_events, late_events.

Витрины ориентированы на BI/ML: в пределах корректного уровня детализации ключи уникальны. Не интерпретируйте синтетические данные как реальные SLA или географию.

## Выбор подхода и компромиссы

Для объёма хакатона используются PostgreSQL и локальный PySpark. Файлы загружаются через COPY в транзакции; SHA-256 помогает пропускать уже обработанные файлы, JSONB сохраняет исходные строки. Silver пересобирается из Bronze, Gold — из Silver. Драйвер ограничен настройкой 250 000 строк на поток. Для более крупных данных понадобятся партиционированная загрузка, обработка изменившихся ключей и отдельные правила хранения истории справочников.
