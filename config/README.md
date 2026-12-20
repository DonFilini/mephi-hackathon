# Зафиксированные зависимости

Полный набор зависимостей в `requirements.txt` соответствует проверенной среде
Python 3.12 и Airflow 2.10.5. Версии Airflow и провайдеров выбраны по официальному
файлу ограничений для Airflow 2.10.5 и Python 3.12:
https://raw.githubusercontent.com/apache/airflow/constraints-2.10.5/constraints-3.12.txt
После этого добавлены PySpark 4.0.1 и psycopg[binary] 3.2.9. Проверка `pip check`
завершилась без ошибок.

Набор версий рассчитан на Linux x86_64 и Python 3.12. В Windows для Airflow
используйте Docker или WSL2. Для самостоятельного запуска конвейера через CLI
установите зависимости из `requirements-cli.txt`; Airflow для этого не требуется.
