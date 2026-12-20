#!/usr/bin/env bash
set -euo pipefail
airflow db migrate
if airflow users list --output json | python -c 'import json,sys,os; users=json.load(sys.stdin); sys.exit(0 if any(u.get("username")==os.environ["AIRFLOW_ADMIN_USERNAME"] for u in users) else 1)'; then
  echo "Демонстрационная учётная запись Airflow уже существует"
else
  airflow users create --username "$AIRFLOW_ADMIN_USERNAME" --firstname Telecom --lastname Team \
      --role Admin --email demo@example.invalid --password "$AIRFLOW_ADMIN_PASSWORD"
fi
python -m src.pipeline init
if [[ "${TELECOM_PREPARE_DEMO:-1}" == "1" ]]; then
  python -m src.pipeline prepare
fi
