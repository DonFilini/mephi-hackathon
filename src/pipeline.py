"""Полная локальная оркестрация; те же модули используются в DAG Airflow по расписанию."""
from __future__ import annotations

import argparse
from dataclasses import replace
from datetime import timedelta
import json
import logging
from pathlib import Path
import uuid

from src.database.team_setup import init_project
from src.demo.dashboard import export_dashboard
from src.ingestion.sample_data import DEFAULT_SOURCE, prepare_sources, source_profile
from src.marts.build_gold import build_gold, read_gold_state
from src.participant2 import ingest_all, smoke_report, write_report
from src.quality.checks import QualityGateError, run_quality
from src.team_config import TeamSettings, as_utc

log=logging.getLogger(__name__)


def run_once(cfg: TeamSettings, *, spark=None, pipeline_run_id=None, as_of=None):
    from src.processing.build_silver import build_silver
    run_id=pipeline_run_id or "cli_"+uuid.uuid4().hex
    init_project(cfg)
    bronze=ingest_all(cfg)
    silver=build_silver(cfg,spark=spark)
    dq=run_quality(cfg,run_id,silver["run_id"],as_of=as_of)
    result={"pipeline_run_id":run_id,"ingestion":bronze,"silver":silver,"dq":dq}
    if dq["status"]!="PASSED":
        write_report(cfg.report_dir,"failed_run.json",result)
        raise QualityGateError(f"Проверки качества не пройдены для запуска {run_id}: публикация заблокирована")
    gold=build_gold(cfg,run_id)
    result["gold"]=gold
    result["smoke"]=smoke_report(cfg)
    result["dashboard"]=export_dashboard(cfg,run_id)
    write_report(cfg.report_dir,"latest_run.json",result)
    return result


def demonstrate(cfg:TeamSettings, source:Path=DEFAULT_SOURCE):
    from src.processing.common import make_spark
    profile=source_profile(source); ref=profile["timestamp_max_utc"]
    write_report(cfg.report_dir,"source_profile.json",profile)
    prepared=prepare_sources(cfg.data_dir,source)
    spark=make_spark(cfg); spark.sparkContext.setLogLevel("ERROR")
    try:
        batch=run_once(cfg,spark=spark,as_of=ref)
        prepared_inc=prepare_sources(cfg.data_dir,source,incremental=True)
        inc=run_once(cfg,spark=spark,as_of=ref)
        retry=run_once(cfg,spark=spark,as_of=ref)
    finally:
        spark.stop()
    # Используем контрольную дату в будущем, чтобы проверить блокировку Gold при нарушении свежести.
    bad_id="gate_test_"+uuid.uuid4().hex
    old_gold=read_gold_state(cfg)
    bad=run_quality(cfg,bad_id,retry["silver"]["run_id"],as_of=as_utc(ref)+timedelta(days=120))
    blocked=False
    try:
        build_gold(cfg,bad_id)
    except QualityGateError:
        blocked=True
    unchanged=old_gold==read_gold_state(cfg)
    reports=(batch,inc,retry)
    s=inc["smoke"]
    equal=lambda a,b: a==b
    checks={
        "all_critical_dq_pass":all(x["dq"]["critical_failed"]==0 and x["dq"]["status"]=="PASSED" for x in reports),
        "all_dispositions_reconciled":all(r["reconciled"] for x in reports for r in x["smoke"]["counts"].values()),
        "no_silver_violations":all(n==0 for x in reports for n in x["smoke"]["violations"].values()),
        "minimum_volumes":s["counts"]["network_kpi"]["silver"]>=10000 and s["counts"]["network_events"]["silver"]>=1000 and s["counts"]["network_infrastructure"]["silver"]>=500,
        "original_rows_preserved":s["provided_profile_count"]==profile["rows"] and s["provided_unavailable_metrics_are_null"]==profile["rows"],
        "quarantine_and_late":all(r["quarantine"]>0 for r in s["counts"].values()) and all(n>0 for n in s["late"].values()),
        "three_gold_marts_reconciled":all(x["gold"]["marts"]["cell_kpi_hourly"]["facts"]==x["smoke"]["counts"]["network_kpi"]["silver"]
         and x["gold"]["marts"]["regional_kpi_daily"]["facts"]==x["smoke"]["counts"]["network_kpi"]["silver"]
         and x["gold"]["marts"]["incidents_daily"]["facts"]==x["smoke"]["counts"]["network_events"]["silver"] for x in reports),
        "retry_zero_new_files":all(x["inserted_files"]==0 for x in retry["ingestion"]),
        "retry_same_silver_and_quarantine":inc["smoke"]["fingerprints"]==retry["smoke"]["fingerprints"] and all(
          x["inserted_or_changed"]==x["removed_stale"]==0 for x in retry["silver"]["writes"].values()),
        "retry_same_gold":inc["gold"]["marts"]==retry["gold"]["marts"] and all(x["inserted_or_changed"]==x["removed_stale"]==0 for x in retry["gold"]["writes"].values()),
        "dq_gate_rejects_stale_snapshot":bad["status"]=="FAILED" and bad["critical_failed"]>=2 and blocked and unchanged,
        "offline_dashboard_generated":(cfg.report_dir/"dashboard.html").is_file(),
    }
    result={"prepared_batch":prepared,"prepared_increment":prepared_inc,"source_profile":profile,
            "batch":batch,"incremental":inc,"repeated":retry,"failed_gate":{"audit":bad,"gold_blocked":blocked,
            "gold_unchanged":unchanged},"assertions":checks,"passed":all(checks.values())}
    write_report(cfg.report_dir,"demo_result.json",result)
    if not result["passed"]:
        raise AssertionError([k for k,v in checks.items() if not v])
    return result


def main():
    p=argparse.ArgumentParser(description="Конвейер обработки телеком-данных: общий вариант команды")
    p.add_argument("command",choices=["init","prepare","run","demo","dashboard","status"])
    p.add_argument("--data-dir",type=Path)
    p.add_argument("--report-dir",type=Path)
    p.add_argument("--source",type=Path,default=DEFAULT_SOURCE)
    p.add_argument("--incremental",action="store_true")
    p.add_argument("--as-of",help="Переопределить опорное время проверки качества в UTC")
    p.add_argument("--run-id",help="Идентификатор запуска конвейера")
    args=p.parse_args()
    cfg=TeamSettings()
    if args.data_dir: cfg=replace(cfg,data_dir=args.data_dir)
    if args.report_dir: cfg=replace(cfg,report_dir=args.report_dir)
    logging.basicConfig(level=logging.INFO,format="%(asctime)s %(levelname)s %(name)s %(message)s")
    logging.getLogger("py4j").setLevel(logging.WARNING)
    match args.command:
        case "init":
            result=init_project(cfg)
        case "prepare":
            result=prepare_sources(cfg.data_dir,args.source,incremental=args.incremental)
        case "run":
            result=run_once(cfg,pipeline_run_id=args.run_id,as_of=args.as_of)
            result={"pipeline_run_id":result["pipeline_run_id"],"dq":result["dq"]["status"],
                    "counts":result["smoke"]["counts"],"gold":result["gold"]["marts"],"dashboard":result["dashboard"]}
        case "demo":
            r=demonstrate(cfg,args.source)
            result={"passed":r["passed"],"assertions":r["assertions"],
                    "counts":r["incremental"]["smoke"]["counts"],"gold":r["incremental"]["gold"]["marts"],
                    "critical_gate_failures":r["failed_gate"]["audit"]["critical_failed"],
                    "report":str(cfg.report_dir/"demo_result.json"),"dashboard":str(cfg.report_dir/"dashboard.html")}
        case "dashboard":
            if not args.run_id: p.error("для dashboard требуется --run-id")
            result=export_dashboard(cfg,args.run_id)
        case "status":
            result={"silver":smoke_report(cfg),"gold":read_gold_state(cfg)}
    print(json.dumps(result,indent=2,ensure_ascii=False,default=str))


if __name__=="__main__":
    main()
