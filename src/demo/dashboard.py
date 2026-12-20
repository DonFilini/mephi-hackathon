"""Создание автономного дашборда с фильтрами по опубликованным витринам PostgreSQL."""
from __future__ import annotations

from datetime import date, datetime
from decimal import Decimal
import json
from pathlib import Path

from src.database.connection import connect
from src.quality.checks import assert_release_gate
from src.team_config import TeamSettings, WAREHOUSE_LOCK


def _jsonable(value):
    if isinstance(value,(date,datetime)):
        return value.isoformat()
    if isinstance(value,Decimal):
        return float(value)
    raise TypeError(type(value).__name__)


def _records(conn, query, args=None):
    with conn.cursor() as cur:
        cur.execute(query,args)
        fields=[d.name for d in cur.description]
        return [dict(zip(fields,row)) for row in cur.fetchall()]


def dashboard_data(cfg, pipeline_run_id):
    with connect(cfg,autocommit=True) as conn:
        conn.execute("SELECT pg_advisory_lock(%s)", (WAREHOUSE_LOCK,))
        try:
            with conn.transaction():
                conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
                silver_id=assert_release_gate(conn,pipeline_run_id,cfg)
                pub=conn.execute("""SELECT build_id::text,finished_at
                    FROM etl.gold_builds WHERE pipeline_run_id=%s AND silver_run_id=%s
                    ORDER BY finished_at DESC LIMIT 1""",(pipeline_run_id,silver_id)).fetchone()
                if pub is None:
                    raise RuntimeError("Для создания дашборда требуется опубликованный снимок Gold этого запуска")
                daily=_records(conn,"""SELECT day_start,region,technology,cell_count,measurement_count,
                    avg_throughput,avg_latency,p95_latency,packet_loss_observed,prb_observed,
                    traffic_observed,total_traffic_volume,provided_rows,synthetic_rows,late_rows,
                    congestion_observed,congested_rows FROM gold.regional_kpi_daily
                    ORDER BY day_start,region,technology""")
                incidents=_records(conn,"""SELECT day_start,region,technology,severity,resolution_status,event_count,late_events
                    FROM gold.incidents_daily ORDER BY day_start,region,technology,severity,resolution_status""")
                q=_records(conn,"""SELECT dataset,source_file,row_number,reason_codes,parse_error,raw_payload
                    FROM quarantine.records ORDER BY dataset,file_sha256,row_number LIMIT 200""")
                dq=_records(conn,"""SELECT check_name,category,severity,passed,observed,expectation,detail
                    FROM quality.data_quality_results WHERE pipeline_run_id=%s ORDER BY category,check_name""",(pipeline_run_id,))
                header=_records(conn,"""SELECT pipeline_run_id,reference_dttm,status,check_count,critical_failed,warning_failed
                    FROM quality.pipeline_runs WHERE pipeline_run_id=%s""",(pipeline_run_id,))[0]
                counts=conn.execute("""SELECT (SELECT count(*) FROM silver.network_kpi),
                  (SELECT count(*) FROM silver.network_events),(SELECT count(*) FROM silver.network_infrastructure),
                  (SELECT count(*) FROM quarantine.records),
                  (SELECT count(*) FROM bronze.loaded_files),
                  (SELECT count(*) FROM gold.cell_kpi_hourly),
                  (SELECT count(*) FROM gold.regional_kpi_daily),
                  (SELECT count(*) FROM gold.incidents_daily)""").fetchone()
                reasons=_records(conn,"""SELECT reason,count(*) AS rows FROM quarantine.records
                       CROSS JOIN LATERAL unnest(reason_codes) r(reason) GROUP BY 1 ORDER BY 2 DESC,1""")
                return {"pub": {"build_id":pub[0],"finished_at":pub[1],"silver_run_id":silver_id},
                    "header":header,"counts":dict(zip(["kpi","events","infrastructure","quarantine","files",
                     "cell_mart","region_mart","incident_mart"],counts)),
                    "daily":daily,"incidents":incidents,"quarantine":q,"dq":dq,"reasons":reasons}
        finally:
            conn.execute("SELECT pg_advisory_unlock(%s)",(WAREHOUSE_LOCK,))


def export_dashboard(cfg: TeamSettings, pipeline_run_id: str):
    data=dashboard_data(cfg,pipeline_run_id)
    cfg.report_dir.mkdir(parents=True,exist_ok=True)
    report_json=json.dumps(data,ensure_ascii=False,default=_jsonable).replace("<","\\u003c").replace(">","\\u003e").replace("&","\\u0026")
    template=Path(__file__).with_name("dashboard_template.html").read_text(encoding="utf-8")
    target=cfg.report_dir/"dashboard.html"
    tmp=target.with_suffix(".html.tmp")
    tmp.write_text(template.replace("__PIPELINE_JSON__",report_json),encoding="utf-8")
    tmp.replace(target)
    return {"dashboard":str(target),"counts":data["counts"]}
