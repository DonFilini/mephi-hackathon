# Контракт данных

## Входные файлы

Переменная `TELECOM_DATA_DIR` ссылается на каталог, доступный Airflow workers. Все поля заголовка CSV и ключи JSON нормализуются (trim/lowercase). Идентификаторы — строки с исходным регистром, после trim; ведущие нули сохраняются. Null-маркеры: пустая строка, null, none, n/a, na, '-' без учёта регистра.

| Поток | Папка и форматы | Натуральный ключ |
|---|---|---|
| network_kpi | kpi/**/*.csv | (cell_id, timestamp) |
| network_infrastructure | infrastructure/**/*.csv | cell_id |
| network_events | events/**/*.{json,jsonl,ndjson} | event_id |

CSV в формате примера задания имеет обязательные заголовки cell_id,timestamp,technology,region,traffic_volume,throughput,latency,packet_loss,prb_utilization. Для предоставленного профиля: timestamp,tower_id,users_connected,download_speed,upload_speed,latency,weather,congestion. Профиль выбирается по заголовку, а не по отдельной строке.

Справочник: cell_id,region,city,technology,installation_date,equipment_type,vendor.
События: event_id,cell_id,event_timestamp,event_type,severity,description,resolution_status.
Дополнительное поле любого потока: source_kind. Виды synthetic_reference, synthetic_extension, synthetic_events, synthetic_increment и synthetic_fault — из генератора; provided — адаптер оригинальных измерений; external — иной вход, не помеченный явно. Для события пустое или null значение description меняется на unknown; отсутствие поля в JSON считается несоответствием схемы.

Структурные ошибки отдельной строки дают PARSE_OR_SCHEMA_ERROR + parse_error; неверная ширина строки CSV сохраняет _raw_fields. JSONL допускает отдельную битую строку; полностью битый JSON-документ сохраняется одним диагностическим объектом. Нечитаемый файл, неверная UTF-8, неоднозначный заголовок CSV или синтаксически невосстановимый CSV приводят к ошибке всей загрузки этого файла и не регистрируются как обработанные; оператор сообщает путь, после исправления файл можно загрузить. Вручную исходный файл после успешной загрузки не менять, новые версии публиковать отдельными файлами.

## Выходные таблицы PostgreSQL

DDL: `src/database/schema.sql`. Все типы и ограничения определены в файле.

### Silver
`silver.network_infrastructure`: **cell_id text PK**, region text, city text, technology text (4G/5G), installation_date date, equipment_type text, vendor text, source_kind text.

`silver.network_kpi`: **cell_id text, "timestamp" timestamptz PK**, technology text, region text,
traffic_volume float8, throughput float8 NOT NULL, latency float8 NOT NULL,
packet_loss float8, prb_utilization float8, users_connected bigint, download_speed float8, upload_speed float8, weather text, congestion smallint,
kpi_profile text, source_kind text, metadata_source_kind text, is_late bool.

`silver.network_events`: **event_id text PK**, cell_id text FK, event_timestamp timestamptz,
event_type, severity, description, resolution_status, region, technology (text), source_kind, metadata_source_kind (text), is_late bool.

Все Silver-таблицы имеют source_file text, file_sha256 text, row_number bigint, load_dttm timestamptz, updated_at timestamptz. Факты FK на infrastructure.cell_id. Время измерения и события нормализуется в UTC (отсутствующий timezone интерпретируется как UTC). В PostgreSQL TIMESTAMPTZ хранит момент времени, при запросе сессия установлена в UTC.

### Bronze и Quarantine

`bronze.loaded_files`: PK(dataset,file_sha256), file_seq (identity, порядок регистрации), source_file, profile, size_bytes, row_count, load_dttm.

`bronze.network_kpi`, `bronze.network_events`, `bronze.network_infrastructure`: PK(file_sha256,row_number), raw_payload JSONB, parse_error text. Связь с loaded_files выполняется по dataset + SHA. CSV row_number — номер логической строки данных без заголовка; JSON-массив — позиция объекта, JSONL — физический номер непустой строки.

`quarantine.records`: PK(dataset,file_sha256,row_number), source_file, load_dttm, raw_payload JSONB, parse_error, reason_codes TEXT[], updated_at. Коды причин: DUPLICATE_KEY, INVALID_*, MISSING_*, RANGE_*, UNKNOWN_CELL_ID, REGION_MISMATCH, TECHNOLOGY_MISMATCH, PARSE_OR_SCHEMA_ERROR. Одна запись может иметь несколько кодов. Считать число отклонений по строкам таблицы, а не сумму отдельных кодов.

`etl.silver_builds` — технические результаты успешно опубликованных снимков. Это не замена `data_quality_results`, которой владеет участник 3.

### Условные требования полноты

| Поле | kpi_profile = provided | kpi_profile = spec |
|---|---|---|
| throughput | download_speed (дублируется для общего интерфейса) | исходный throughput |
| latency | исходный | исходный |
| users_connected, download_speed, upload_speed, congestion | обязательны | при наличии проверяются |
| traffic_volume, packet_loss, prb_utilization | NULL, если отсутствуют в оригинале | обязательны |
| region, technology | обогащены справочником | обогащены, входные значения проверяются при их наличии |
| weather | unknown, если пусто | unknown, если пусто/нет |

Не используйте безусловное условие `packet_loss IS NOT NULL` для профиля `provided`. Фильтруйте по `kpi_profile` либо учитывайте полноту по каждому профилю. Агрегации SUM/AVG данных, структурно отсутствующих в исходном файле, в PostgreSQL исключают NULL; не подставляйте COALESCE(...,0) без явного требования. Метаданные исходных вышек синтетические в нашем тесте; source_kind/metadata_source_kind следует выводить в отчётах или фильтровать.

Технологии: LTE/4G LTE -> 4G, NR/5G NR -> 5G. Критичность: LOW, MEDIUM, HIGH, CRITICAL. Статус решения: OPEN, IN_PROGRESS, RESOLVED. Перечисление нормализуется (trim, upper, пробел/дефис -> _). Недопустимое значение перечисления, число или дата, неизвестная ячейка или конфликт региона/технологии отклоняются.

| KPI | Допустимый диапазон (включая границы) |
|---|---:|
| traffic_volume | 0–1 000 000 000 |
| throughput / download_speed / upload_speed | 0–1 000 000 |
| latency | 0–600 000 |
| packet_loss / prb_utilization | 0–100 (%) |
| users_connected | целое 0–1 000 000 000 |
| congestion | целое 0 или 1 |

Пределы — широкие учебные защитные границы, не операторские SLA. Бизнес-аномалии при допустимых значениях не отбрасываются. Свежесть данных: сравнивать MAX измерения с контрольной датой набора или data_interval_end, согласовав исторический backfill.

## Интеграция и настройки

Airflow DAG находится в `dags/telecom_pipeline.py`. Загрузчики и построение Silver вынесены в отдельные функции; после Silver DAG запускает аудит качества, SQL-проверки и публикацию Gold. Настройки читаются из окружения.

```text
TELECOM_DSN               PostgreSQL URI/conninfo, секрет в Airflow env/secret
TELECOM_DATA_DIR          абсолютный путь к raw
TELECOM_SPARK_MASTER       local[2] (демо)
TELECOM_REPORT_DIR        reports/team
TELECOM_LATE_GRACE_HOURS  24
TELECOM_MAX_BRONZE_ROWS   250000 на источник
TELECOM_MAX_FILE_BYTES    104857600
```

Фактические зависимости между задачами показаны в `docs/architecture.md`; порядок CLI-запуска приведён в корневом `README.md`.
