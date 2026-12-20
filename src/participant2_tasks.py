"""Отдельно вызываемые задачи, совместимые с Airflow.

Сам DAG находится в `dags/telecom_pipeline.py`. Spark импортируется только при
выполнении задачи, а не во время разбора файла планировщиком.
"""
from src.database.connection import init_warehouse
from src.ingestion.events_loader import load_events
from src.ingestion.infrastructure_loader import load_infrastructure
from src.ingestion.kpi_loader import load_kpi


def init_warehouse_task():
    init_warehouse()
    return {"schema": "initialized"}


def load_infrastructure_task():
    return load_infrastructure()


def load_kpi_task():
    return load_kpi()


def load_events_task():
    return load_events()


def build_silver_task():
    from src.processing.build_silver import build_silver
    return build_silver()
