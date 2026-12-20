"""Обратные вызовы Airflow при повторе или сбое; исходная ошибка задачи сохраняется."""
import logging

from src.database.connection import connect
from src.team_config import TeamSettings, airflow_run_key

log = logging.getLogger(__name__)


def _record(context, event):
    ti = context.get("task_instance") or context.get("ti")
    if ti is None:
        log.error("Обратный вызов задачи без экземпляра задачи: %s", event)
        return
    exc = context.get("exception")
    # Сохраняем тип ошибки, а не произвольный текст исключения, чтобы не раскрыть секреты.
    error_type = type(exc).__name__ if exc is not None else "Unknown"
    log.warning("Событие DAG=%s, dag=%s, задача=%s, попытка=%s, тип ошибки=%s", event, ti.dag_id, ti.task_id, ti.try_number, error_type)
    try:
        with connect(TeamSettings()) as conn:
            conn.execute("""INSERT INTO quality.task_events(pipeline_run_id,dag_id,task_id,try_number,event,error_type)
              VALUES(%s,%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING""",
                (airflow_run_key(ti.dag_id,ti.run_id), ti.dag_id, ti.task_id, ti.try_number, event, error_type))
    except Exception as audit_error:
        log.warning("Не удалось записать аудит обратного вызова (%s); исходный сбой остался в журнале Airflow",
                    type(audit_error).__name__)


def on_failure(context):
    _record(context, "FAILURE")


def on_retry(context):
    _record(context, "RETRY")
