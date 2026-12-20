# Запуск тестов и демонстрации

## Среда

Зависимости закреплены в `requirements.txt` и `requirements-test.txt`. Проект проверялся в среде Python 3.12.16, Java 21.0.13, PostgreSQL 16.2, PySpark 4.0.1 и Airflow 2.10.5.

## Pytest

Создайте виртуальное окружение и установите зависимости:

```bash
python -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements-test.txt
SPARK_LOCAL_IP=127.0.0.1 python -m pytest -q tests
```

На Linux x86_64 тесты поднимают временный PostgreSQL через `pgserver`. На Windows и других платформах задайте `TELECOM_TEST_DSN` для отдельной пустой тестовой базы. Два интеграционных файла запускайте на разных пустых базах. Рабочую базу не используйте. Тесты проверяют обработку типов и времени, ссылки, дубликаты, поздние записи, откат транзакций, расчёт витрин и блокировку публикации при ошибке качества. В приложенном отчёте указано 13 пройденных тестов.

## Демонстрация через CLI

Задайте подключение к отдельной PostgreSQL и запустите:

```bash
export TELECOM_DSN='postgresql://USER:PASSWORD@HOST:5432/TEST_DB'
export TELECOM_DATA_DIR="$PWD/data/raw"
export TELECOM_REPORT_DIR="$PWD/reports/team"
export SPARK_LOCAL_IP=127.0.0.1
python -m src.pipeline demo
```

Команда готовит источники, выполняет пакетную загрузку, инкремент и повторный запуск, затем проверяет отказ при нарушении свежести. Результат сохраняется в `reports/team/demo_result.json`. Запускайте сценарий на пустой учебной базе.

## Проверка Airflow DAG

Для проверки `dag.test()` используйте Linux или WSL2, отдельную пустую базу хранилища и отдельный каталог метаданных Airflow. Установите зависимости из `requirements.txt`, затем выполните команды из блока ниже. Не направляйте `TELECOM_DSN` на рабочую базу.

```bash
export TELECOM_DSN='postgresql://USER:PASSWORD@HOST:5432/EMPTY_TEST_DB'
export TELECOM_DATA_DIR="$PWD/test_raw_fresh"
export TELECOM_REPORT_DIR="$PWD/reports/team/airflow_test"
export AIRFLOW_HOME="$PWD/.airflow_test"
export AIRFLOW__DATABASE__SQL_ALCHEMY_CONN="sqlite:///$AIRFLOW_HOME/airflow.db"
export AIRFLOW__CORE__EXECUTOR=SequentialExecutor
export AIRFLOW__CORE__LOAD_EXAMPLES=False
export AIRFLOW__CORE__DAGS_FOLDER="$PWD/dags"
export AIRFLOW_CONN_TELECOM_WAREHOUSE="$TELECOM_DSN"
export AIRFLOW_CONN_TELECOM_FILES='{"conn_type":"fs","extra":{"path":"/"}}'
export SPARK_LOCAL_IP=127.0.0.1
export TELECOM_TASK_RETRIES=0
export PYTHONPATH="$PWD"
airflow db migrate
python -m scripts.verify_airflow
```

Скрипт проверяет, что хранилище и каталог источников пусты. Он выполняет пакетную загрузку, инкремент, повторный запуск и отрицательный сценарий свежести. В отчёте сохраняются состояния DAG и результаты пяти SQL-запросов.

Для локального стенда Docker Compose использует PostgreSQL для метаданных Airflow и `LocalExecutor`. Вложенный отчёт относится к запуску через `dag.test()`; веб-сервер и планировщик в Docker нужно проверить отдельно.
