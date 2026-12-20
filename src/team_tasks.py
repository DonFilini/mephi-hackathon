"""Точка входа импортирует Spark только при выполнении задачи Silver."""
from src.database.team_setup import init_project
from src.demo.dashboard import export_dashboard
from src.marts.build_gold import build_gold
from src.participant2 import smoke_report, write_report
from src.quality.checks import run_quality
from src.team_config import TeamSettings, airflow_run_key


def init_warehouse_task():
    return init_project()


def _context():
    from airflow.operators.python import get_current_context
    return get_current_context()


def audit_quality_task():
    ctx=_context(); ti=ctx["ti"]
    run_id=airflow_run_key(ti.dag_id,ti.run_id)
    silver=ti.xcom_pull(task_ids="build_silver")
    return run_quality(TeamSettings(),run_id,silver["run_id"],interval_end=ctx.get("data_interval_end"))


def build_gold_task():
    ti=_context()["ti"]
    result=ti.xcom_pull(task_ids="audit_quality")
    return build_gold(TeamSettings(),result["pipeline_run_id"])


def publish_dashboard_task():
    ti=_context()["ti"]; cfg=TeamSettings()
    quality=ti.xcom_pull(task_ids="audit_quality")
    report={"airflow_dag_id":ti.dag_id,"airflow_run_id":ti.run_id,
            "pipeline_run_id":quality["pipeline_run_id"],
            "ingestion":[ti.xcom_pull(task_ids=x) for x in ("load_infrastructure","load_kpi","load_events")],
            "silver":ti.xcom_pull(task_ids="build_silver"),"dq":quality,
            "gold":ti.xcom_pull(task_ids="build_gold"),"smoke":smoke_report(cfg),
            "dashboard":export_dashboard(cfg,quality["pipeline_run_id"])}
    write_report(cfg.report_dir,"airflow_latest.json",report)
    return {"pipeline_run_id":quality["pipeline_run_id"],"dashboard": report["dashboard"]["dashboard"],
            "counts":report["smoke"]["counts"]}
