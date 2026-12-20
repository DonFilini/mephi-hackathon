# Конвейер обработки телеком-данных
### МИФИ · Хакатон · Инженер данных — телеком-данные

Проект обрабатывает синтетические телеком-данные: загружает KPI, события и справочник ячеек, очищает записи и публикует аналитические витрины. Используются PostgreSQL 16, PySpark и Apache Airflow.

## 1. Запуск

### Полный демонстрационный сценарий

Требования для Windows/macOS/Linux: Docker Desktop / Docker Engine и Docker Compose v2. Из корня репозитория:

```bash
docker compose run --build --rm pipeline
```

Команда запускает отдельную учебную PostgreSQL, готовит данные с фиксированным значением `seed` и выполняет пакетную и инкрементальную загрузку, повторный запуск и сценарий отказа проверки качества. Успешный сценарий завершается с `"passed": true`. Результат записывается в [reports/team/demo_result.json](reports/team/demo_result.json), HTML-дашборд — в [reports/team/dashboard.html](reports/team/dashboard.html). Дашборд можно открыть в локальном браузере.

Для первого запуска используйте пустую учебную базу данных и пустой каталог Raw. Конвейер не удаляет исходники и не очищает базу автоматически. При повторном запуске уже зарегистрированные файлы будут пропущены.

### Интерфейс Airflow и расписание

На отдельном локальном стенде:

```bash
docker compose up -d --build airflow-webserver airflow-scheduler
docker compose exec airflow-scheduler airflow dags unpause telecom_pipeline
docker compose exec airflow-scheduler airflow dags trigger telecom_pipeline
```

Откройте http://localhost:8080 (локальная учебная среда; по умолчанию логин `admin`, пароль `admin_demo_only`). В Airflow выберите DAG `telecom_pipeline`, затем Graph или Grid. Расписание — раз в день по UTC; повторные попытки включены. Airflow metadata хранится в `airflow_meta`, данные — в `telecom`.

После первого успешного запуска можно продемонстрировать инкремент и повтор:

```bash
docker compose run --rm pipeline python -m src.pipeline prepare --incremental
docker compose exec airflow-scheduler airflow dags trigger telecom_pipeline
# Дождаться окончания; для повтора снова выполнить команду `trigger` без новых файлов
docker compose exec airflow-scheduler airflow dags trigger telecom_pipeline
```

Для аналитического примера откройте [SQL-запросы](src/marts/analytics.sql) или дашборд. Переменные учебной среды заданы в `.env.example`; эти значения предназначены только для локального запуска.

В отчётах сохранены результаты предыдущих запусков: Python 3.12.16, JDK 21.0.13, PostgreSQL 16.2, PySpark 4.0.1 и Airflow 2.10.5. В этой среде Docker Compose не запускался; перед демонстрацией проверьте запуск контейнеров на компьютере команды.

### Без Docker

PostgreSQL 16 (отдельная учебная БД), Python 3.12, JDK 17/21. Для CLI достаточно PySpark и psycopg; Apache Airflow не нужен.

Linux/macOS/WSL2:
```bash
python3.12 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements-cli.txt
export TELECOM_DSN='postgresql://USER:PASSWORD@HOST:5432/DATABASE'
export SPARK_LOCAL_IP=127.0.0.1
python -m src.pipeline demo
```

Windows PowerShell:
```powershell
py -3.12 -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements-cli.txt
$env:TELECOM_DSN='postgresql://USER:PASSWORD@HOST:5432/DATABASE'
$env:SPARK_LOCAL_IP='127.0.0.1'
.\.venv\Scripts\python.exe -m src.pipeline demo
```

Для Airflow вне Docker используйте Linux/WSL2 и `pip install -r requirements.txt`. Версии зависимостей закреплены в `requirements.txt`; инструкции по pytest и проверке DAG находятся в [docs/testing.md](docs/testing.md).

## 2. Источники и объём данных

Предоставленный CSV [Telecom_Network_Data_Data_Engineer.csv](data/source/README.md) содержит 3 605 строк, пять вышек и восемь полей за период 1–31 января 2025 года. Повторов ключа `(tower_id, timestamp)` и пропусков нет. В условии указаны больший объём KPI и ещё два источника, поэтому проект дополняет исходник отдельными синтетическими наборами с фиксированным значением `seed=42`:

| Источник | Формат | Пакетная загрузка | Инкремент |
|---|---|---:|---:|
| KPI из задания | CSV | 3 605 | 0 |
| Дополнительные KPI новых ячеек | CSV | 11 880 | 15 |
| Справочник ячеек | CSV | 500 | 4 |
| События сети | JSON / JSONL | 1 200 | 10 |

В исходнике используются поля `timestamp`, `tower_id`, `download_speed` и другие; адаптер сопоставляет `tower_id` с `cell_id`, а `download_speed` — с `throughput`. Дополнительные KPI не повторяют исходные измерения. Поля `traffic_volume`, `packet_loss` и `prb_utilization`, которых нет в исходнике, остаются `NULL`. Регион и другие метаданные пяти исходных вышек сгенерированы отдельно и помечены в данных. Время приводится к UTC; по названиям столбцов скорость трактуется в Мбит/с, а задержка — в миллисекундах.

## 3. Архитектура

```mermaid
flowchart LR
    K[Сетевые KPI CSV] --> B[(Bronze PostgreSQL)]
    E[События JSON / JSONL] --> B
    I[Инфраструктура CSV] --> B
    B --> SP[PySpark]
    SP --> S[(Silver PostgreSQL)]
    SP --> Q[(Карантин)]
    S --> D[15 проверок качества данных]
    Q --> D
    D -->|УСПЕХ| G[(3 витрины Gold)]
    D -->|ОШИБКА| STOP[Публикация заблокирована, выполнен аудит]
    G --> H[SQL для анализа и HTML-дашборд]
```

- **Bronze** хранит исходные поля, номер строки и SHA-256. Реестр файлов и строки записываются в одной транзакции; повторно загруженное содержимое пропускается, даже если изменилось имя файла.
- **Silver** формируется в PySpark: типы и время нормализуются, проверяются диапазоны и связи со справочником. По бизнес-ключам выбирается последняя валидная версия.
- **Карантин (Quarantine)** хранит исходную запись и причины отклонения, включая ошибки CSV/JSON и повторные версии.
- **Контроль качества данных (DQ)** выполняет 15 проверок. Результаты записываются в `quality.pipeline_runs` и `quality.data_quality_results`; Airflow останавливает публикацию Gold при критическом сбое.
- **Gold** содержит три витрины. Обновление выполняется транзакционно; неизменившиеся строки не перезаписываются.
- [Airflow DAG](dags/telecom_pipeline.py) состоит из 13 задач: проверка файлов, загрузка, обработка, аудит качества, SQL-проверки, построение витрин и дашборда. Те же компоненты доступны через CLI.

Архитектура и правила форматов/таблиц: [docs/architecture.md](docs/architecture.md), [docs/data_contract.md](docs/data_contract.md).

## Участники и зоны ответственности

| Участник | Основные задачи | Основные файлы и модули |
|---|---|---|
| Тимлид — Чевачин Глеб | Архитектура и общий контракт данных; Docker Compose; сборка Airflow DAG; интеграция модулей, проверка сквозного сценария и ревью изменений | `dags/telecom_pipeline.py`, `docker-compose.yml`, `Dockerfile`, `src/team_config.py`, `src/team_tasks.py`, интеграционные тесты |
| Разработчик 1 — Рожков Артем | Профилирование источников; загрузка CSV/JSON; Bronze и Silver; PySpark-преобразования, нормализация, дедупликация, quarantine и идемпотентность | `src/ingestion/`, `src/processing/`, `src/participant2.py`, `src/participant2_tasks.py`, `src/database/schema.sql` |
| Разработчик 2 — Полей Евгений | Проверки качества и аудит; SQL-гейты Airflow и callbacks; Gold-витрины и аналитические запросы | `src/quality/`, `src/marts/`, тесты качества и витрин |

Зоны описывают распределение работы в команде. Интеграционный запуск и подготовку общей демонстрации команда выполняет вместе.

## 4. Аналитические витрины

| Gold | Смысл и уровень детализации |
|---|---|
| gold.cell_kpi_hourly | cell_id × час UTC: throughput, latency, P95, трафик, packet loss, PRB, число пользователей, перегрузка, поздние записи и происхождение данных |
| gold.regional_kpi_daily | region × technology × день UTC: средние и P95 по фактам Silver, число ячеек и измерений, покрытие метрик |
| gold.incidents_daily | день × region × technology × severity × status: число событий, затронутых ячеек и поздних событий |

NULL неизвестных измерений сохраняется; `traffic_observed`, `packet_loss_observed`, `prb_observed`, `congestion_observed` отражают покрытие. P95 не агрегируется из дневных P95. Примеры SQL — [src/marts/analytics.sql](src/marts/analytics.sql). HTML экспортируется из PostgreSQL Gold и позволяет фильтровать по региону, технологии и периоду, смотреть динамику KPI, инциденты, DQ и исходные строки карантина.

## 5. Фактические результаты

| Сценарий | Bronze | KPI в Silver | События в Silver | Инфраструктура в Silver | Карантин | Проверки качества |
|---|---:|---:|---:|---:|---:|---|
| Пакетная загрузка | 17 185 | 15 485 | 1 200 | 500 | 0 | 15/15 |
| Инкремент | 17 214 | 15 488 | 1 204 | 501 | 21 | 15/15 |
| Повторный запуск | 17 214 | 15 488 | 1 204 | 501 | 21 | 15/15 |

17 214 = 17 193 строк Silver + 21 строка карантина; все 3 605 исходных KPI сохранены. Приняты 4 поздние версии; 3 замещённых ключа и 18 некорректных строк направлены в карантин. Доля карантина — 0,122% входа. После инкремента витрины Gold содержат 15 488, 167 и 990 строк соответственно; факты сходятся с Silver. Повторный запуск: 0 новых файлов и 0 изменений Silver, карантина и Gold; отпечатки строк, включая updated_at, идентичны.

Отчёты предыдущих запусков указывают на 13 пройденных pytest, 12 успешных проверок CLI и 12 проверок Airflow. Три прогона DAG завершились успешно; отдельный сценарий проверки свежести остановил публикацию Gold. Подробности и ограничения — в [анализе результатов](reports/team/analysis.md).

## 6. Запуск по этапам и свои данные

```bash
python -m src.pipeline prepare
python -m src.pipeline run
python -m src.pipeline prepare --incremental
python -m src.pipeline run
python -m src.pipeline run
python -m src.pipeline status
```

Для внешних данных положите UTF-8 CSV в `kpi/` и `infrastructure/`, JSON/JSONL/NDJSON — в `events/`, затем задайте `TELECOM_DATA_DIR`. Уже обработанные файлы не меняйте: новые версии передавайте отдельными файлами. Пример запуска: `python -m src.pipeline run --as-of YYYY-MM-DDTHH:MM:SSZ`. Для Airflow можно установить `TELECOM_FRESHNESS_MODE=interval`; тогда время события сравнивается с концом интервала. В демонстрации контрольная дата задана как 2025-01-31.

### Тесты

```bash
python -m pip install -r requirements-test.txt
python -m pytest -q tests
```

В Linux x86_64 без прав root автоматически запускается изолированный PostgreSQL через pgserver. На других платформах для каждого файла интеграционных тестов задайте отдельный пустой `TELECOM_TEST_DSN` (см. [docs/testing.md](docs/testing.md)). Не запускайте тесты на рабочей базе данных.

## 7. Материалы проекта

- [Презентация команды](slides/telecom_data_pipeline.pptx).
- [Видео-презентация](media/telecom_demo.mp4).
- Результаты запусков и проверок: [reports/team/demo_result.json](reports/team/demo_result.json), [reports/team/airflow/airflow_validation.json](reports/team/airflow/airflow_validation.json), [reports/team/test_results.txt](reports/team/test_results.txt) и аналитические выборки.

## 8. Структура репозитория и ограничения

```text
telecom-data-pipeline/
  dags/telecom_pipeline.py           # тимлид: интеграция Airflow
  src/ingestion/                     # загрузчики источников
  src/processing/                    # преобразования PySpark
  src/database/                       # DDL bronze/silver + team_schema.sql
  src/quality/                        # Проверки качества, SQL, обратные вызовы
  src/marts/                          # Витрины Gold и запросы
  src/demo/                           # Экспорт HTML
  src/pipeline.py, team_tasks.py      # CLI и служебные модули Airflow
  data/source/                        # оригинал из задания
  docs/, tests/, scripts/, reports/, slides/, media/
  README.md, requirements.txt, Dockerfile, docker-compose.yml, .env.example
```

Файловая загрузка поддерживает инкременты. Silver пересобирается из накопленного Bronze snapshot; это не CDC. По умолчанию задан предел 250 000 строк на источник и 100 MiB на файл. Для больших потоков потребуется партиционированная загрузка и обработка изменившихся данных. Указанные пороги — технические ограничения демо, не SLA оператора. Дополнительные источники и часть метаданных синтетические.

