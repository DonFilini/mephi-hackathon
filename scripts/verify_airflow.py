"""Повторяемая интеграционная проверка с Airflow dag.test, PostgreSQL и Spark.

Используйте отдельное пустое хранилище и отдельную базу метаданных Airflow.
Заранее задайте TELECOM_DSN, TELECOM_DATA_DIR, TELECOM_REPORT_DIR и AIRFLOW_CONN_*.
"""
from __future__ import annotations

import os
from pathlib import Path
import json
import sys

import airflow
import pendulum
from airflow.models.dagbag import DagBag

from src.database.connection import connect
from src.ingestion.sample_data import prepare_sources
from src.marts.build_gold import read_gold_state
from src.participant2 import write_report
from src.team_config import TeamSettings, airflow_run_key

def main():
    cfg=TeamSettings()
    with connect(cfg) as conn:
        if conn.execute("SELECT count(*) FROM pg_namespace WHERE nspname IN ('bronze','silver','quality','gold')").fetchone()[0]:
            raise RuntimeError("Для verify_airflow требуется отдельная пустая база хранилища")
    if any(p.is_file() and p.name not in (".gitkeep","README.md") for p in cfg.data_dir.rglob("*")):
        raise RuntimeError("Для verify_airflow требуется пустой каталог исходных файлов")
    os.environ["TELECOM_TASK_RETRIES"]="0"
    os.environ["TELECOM_FRESHNESS_MODE"]="dataset"
    os.environ["TELECOM_EXPECTED_AS_OF"]="2025-01-31T00:00:00Z"
    bag=DagBag(str(Path(__file__).resolve().parents[1]/"dags"),include_examples=False,safe_mode=False)
    assert not bag.import_errors,bag.import_errors
    dag=bag.get_dag("telecom_pipeline")
    assert dag and len(dag.tasks)==13
    phases={}
    def phase(name,day,expected):
        dr=dag.test(execution_date=pendulum.datetime(2025,2,day,12,tz="UTC"))
        states={ti.task_id:str(ti.state) for ti in dr.get_task_instances()}
        key=airflow_run_key(dr.dag_id,dr.run_id)
        print("AIRFLOW_PHASE",name,str(dr.state),states,flush=True)
        assert str(dr.state)==expected,(name,dr.state,states)
        with connect(cfg) as conn:
            audit=conn.execute("""SELECT status,check_count,critical_failed,warning_failed
                   FROM quality.pipeline_runs WHERE pipeline_run_id=%s""",(key,)).fetchone()
            callbacks=conn.execute("""SELECT task_id,event,error_type FROM quality.task_events
                 WHERE pipeline_run_id=%s ORDER BY task_id""",(key,)).fetchall()
        item={"dag_run_id":dr.run_id,"state":str(dr.state),"tasks":states,
              "pipeline_run_id":key,"audit":dict(zip(["status","check_count","critical_failed","warning_failed"],audit)),
              "callbacks":[dict(zip(["task_id","event","error_type"],x)) for x in callbacks]}
        if expected=="success":
            item["report"]=json.loads((cfg.report_dir/"airflow_latest.json").read_text(encoding="utf-8"))
        phases[name]=item
        return item
    prepare_sources(cfg.data_dir)
    batch=phase("batch",1,"success")
    prepare_sources(cfg.data_dir,incremental=True)
    inc=phase("incremental",2,"success")
    retry=phase("retry",3,"success")
    old=read_gold_state(cfg)
    os.environ["TELECOM_EXPECTED_AS_OF"]="2025-06-01T00:00:00Z"
    try:
        fail=phase("failed_freshness",4,"failed")
    finally:
        os.environ["TELECOM_EXPECTED_AS_OF"]="2025-01-31T00:00:00Z"
    r1,r2=inc["report"],retry["report"]
    valid={
     "dag_loaded_and_has_13_tasks":len(dag.tasks)==13,
     "all_success_tasks_completed":all(all(s=="success" for s in phases[p]["tasks"].values()) for p in ("batch","incremental","retry")),
     "real_sql_operators_passed":all(phases[p]["tasks"]["sql_check_integrity"]=="success" and phases[p]["tasks"]["sql_value_check_critical"]=="success" for p in ("batch","incremental","retry")),
     "three_sensor_tasks_passed":all(phases[p]["tasks"][t]=="success" for p in ("batch","incremental","retry") for t in ("wait_kpi","wait_events","wait_infrastructure")),
     "quarantine_expected":sum(x["quarantine"] for x in r1["smoke"]["counts"].values())==21,
     "idempotent_bronze":all(x["inserted_files"]==0 for x in r2["ingestion"]),
     "idempotent_silver_and_quarantine":r1["smoke"]["fingerprints"]==r2["smoke"]["fingerprints"],
     "idempotent_gold":r1["gold"]["marts"]==r2["gold"]["marts"],
     "freshness_fail_blocks_gold":fail["audit"]["critical_failed"]==2 and fail["tasks"]["sql_value_check_critical"]=="failed" and fail["tasks"]["build_gold"]=="upstream_failed",
     "failed_dag_does_not_change_gold":read_gold_state(cfg)==old,
     "failure_callback_audited":any(x["task_id"]=="sql_value_check_critical" and x["event"]=="FAILURE" for x in fail["callbacks"]),
    }
    # Выполняем аналитические запросы на тех же таблицах Gold, которые создал DAG.
    with connect(cfg) as conn:
        cur=conn.execute((Path(__file__).resolve().parents[1]/"src/marts/analytics.sql").read_text(encoding="utf-8"))
        sql_result=[]; ix=1
        while True:
            if cur.description:
                rows=cur.fetchall(); names=[c.name for c in cur.description]
                sql_result.append({"query":ix,"rows":len(rows),"sample":[dict(zip(names,row)) for row in rows[:3]]})
                ix+=1
            if not cur.nextset(): break
    valid["five_analytics_queries_executed"]=len(sql_result)==5 and all(x["rows"]>0 for x in sql_result)
    write_report(cfg.report_dir,"analytics_samples.json",{"queries":sql_result})
    summary={"airflow_version":airflow.__version__,"dag_id":dag.dag_id,"schedule":dag.schedule_interval,
              "task_types":{t.task_id:t.__class__.__name__ for t in dag.tasks},"phases":phases,
              "assertions":valid,"passed":all(valid.values())}
    write_report(cfg.report_dir,"airflow_validation.json",summary)
    print("AIRFLOW_ASSERTIONS",json.dumps(valid,ensure_ascii=False),flush=True)
    assert summary["passed"],[k for k,v in valid.items() if not v]

if __name__=="__main__": main()
