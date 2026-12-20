"""Общий DAG: датчики файлов -> Bronze -> Silver -> проверки качества -> Gold -> демонстрация."""
from datetime import timedelta
import os
from pathlib import Path
import pendulum

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.common.sql.operators.sql import SQLCheckOperator, SQLValueCheckOperator
from airflow.sensors.filesystem import FileSensor

from src.participant2_config import PROJECT_ROOT, Settings
from src.participant2_tasks import load_infrastructure_task, load_events_task, load_kpi_task, build_silver_task
from src.quality.callbacks import on_failure, on_retry
from src.team_tasks import init_warehouse_task, audit_quality_task, build_gold_task, publish_dashboard_task

RAW=Settings().data_dir.resolve()
SQL_DIR=PROJECT_ROOT / "src" / "quality" / "sql"
CONN=os.getenv("TELECOM_AIRFLOW_CONN_ID","telecom_warehouse")
FS_CONN=os.getenv("TELECOM_AIRFLOW_FS_CONN_ID","telecom_files")

with DAG(
    dag_id="telecom_pipeline",
    description="Загрузка телеком-данных, обработка в Spark, аудит качества и построение витрин Gold",
    start_date=pendulum.datetime(2025,1,1,tz="UTC"),
    schedule="@daily",
    catchup=False,
    max_active_runs=1,
    max_active_tasks=6,
    is_paused_upon_creation=True,
    template_searchpath=[str(SQL_DIR)],
    default_args={
        "owner":"telecom-team",
        "retries":int(os.getenv("TELECOM_TASK_RETRIES","2")),
        "retry_delay":timedelta(seconds=30),
        "on_failure_callback":on_failure,
        "on_retry_callback":on_retry,
    },
    tags=["telecom","data-engineering","quality"],
) as dag:
    init=PythonOperator(task_id="init_warehouse",python_callable=init_warehouse_task)
    wait_kpi=FileSensor(task_id="wait_kpi",filepath=str(RAW/"kpi"/"**"/"*.csv"),
                       fs_conn_id=FS_CONN,recursive=True,mode="reschedule",poke_interval=15,timeout=300)
    wait_events=FileSensor(task_id="wait_events",filepath=str(RAW/"events"/"**"/"*json*"),
                          fs_conn_id=FS_CONN,recursive=True,mode="reschedule",poke_interval=15,timeout=300)
    wait_infra=FileSensor(task_id="wait_infrastructure",filepath=str(RAW/"infrastructure"/"**"/"*.csv"),
                         fs_conn_id=FS_CONN,recursive=True,mode="reschedule",poke_interval=15,timeout=300)
    load_kpi=PythonOperator(task_id="load_kpi",python_callable=load_kpi_task)
    load_events=PythonOperator(task_id="load_events",python_callable=load_events_task)
    load_infra=PythonOperator(task_id="load_infrastructure",python_callable=load_infrastructure_task)
    silver=PythonOperator(task_id="build_silver",python_callable=build_silver_task)
    quality=PythonOperator(task_id="audit_quality",python_callable=audit_quality_task)
    integrity=SQLCheckOperator(task_id="sql_check_integrity",sql="airflow_gate_check.sql",
                              conn_id=CONN,do_xcom_push=False)
    value=SQLValueCheckOperator(task_id="sql_value_check_critical",sql="airflow_gate_value.sql",
                                pass_value=0,conn_id=CONN,do_xcom_push=False)
    gold=PythonOperator(task_id="build_gold",python_callable=build_gold_task)
    report=PythonOperator(task_id="publish_dashboard",python_callable=publish_dashboard_task)

    init >> [wait_kpi,wait_events,wait_infra]
    wait_kpi >> load_kpi
    wait_events >> load_events
    wait_infra >> load_infra
    [load_kpi,load_events,load_infra] >> silver >> quality >> [integrity,value] >> gold >> report
