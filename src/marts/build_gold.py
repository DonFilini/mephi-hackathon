"""Транзакционная публикация Gold после успешного аудита критических проверок качества."""
from __future__ import annotations

import hashlib
import logging
from pathlib import Path
import uuid

from psycopg import sql
from psycopg.types.json import Jsonb

from src.database.connection import connect
from src.quality.checks import assert_release_gate
from src.team_config import TeamSettings, WAREHOUSE_LOCK

log = logging.getLogger(__name__)
MART_DIR = Path(__file__).parent
METRICS = [
    "measurement_count","avg_throughput","avg_latency","p95_latency",
    "total_traffic_volume","traffic_observed","avg_packet_loss","packet_loss_observed",
    "avg_prb_utilization","prb_observed","peak_users_connected","congestion_observed",
    "congested_rows","congestion_rate","provided_rows","synthetic_rows","synthetic_metadata_rows","late_rows"
]
MARTS = {
    "cell_kpi_hourly": ("cell_kpi.sql", ["cell_id","hour_start"], ["cell_id","hour_start","region","technology",*METRICS], "measurement_count"),
    "regional_kpi_daily": ("regional_kpi.sql", ["region","technology","day_start"],
                          ["region","technology","day_start","cell_count",*METRICS], "measurement_count"),
    "incidents_daily": ("incidents.sql", ["day_start","region","technology","severity","resolution_status"],
                        ["day_start","region","technology","severity","resolution_status","event_count",
                         "affected_cells","synthetic_events","late_events"], "event_count"),
}


def _merge(conn, name, keys, columns):
    target, stage = sql.Identifier("gold",name), sql.Identifier("stage_"+name)
    cols = sql.SQL(",").join(map(sql.Identifier, columns))
    key_cols = sql.SQL(",").join(map(sql.Identifier,keys))
    nonkeys = [k for k in columns if k not in keys]
    update = sql.SQL(",").join(sql.SQL("{}=EXCLUDED.{}").format(sql.Identifier(k),sql.Identifier(k)) for k in nonkeys)
    changed = sql.SQL(" OR ").join(sql.SQL("d.{} IS DISTINCT FROM EXCLUDED.{}").format(sql.Identifier(k),sql.Identifier(k)) for k in nonkeys)
    match = sql.SQL(" AND ").join(sql.SQL("s.{}=d.{}").format(sql.Identifier(k),sql.Identifier(k)) for k in keys)
    updated = conn.execute(sql.SQL("""
        INSERT INTO {} AS d ({}) SELECT {} FROM {} WHERE TRUE
        ON CONFLICT ({}) DO UPDATE SET {},updated_at=clock_timestamp() WHERE {}
        """).format(target,cols,cols,stage,key_cols,update,changed)).rowcount
    removed = conn.execute(sql.SQL("DELETE FROM {} AS d WHERE NOT EXISTS (SELECT 1 FROM {} s WHERE {})")
                           .format(target,stage,match)).rowcount
    return {"inserted_or_changed": updated, "removed_stale": removed}


def gold_stats(conn):
    stats = {}
    for name, (_,keys,_,measure) in MARTS.items():
        tbl = sql.Identifier("gold",name)
        count,total = conn.execute(sql.SQL("SELECT count(*),coalesce(sum({}),0)::bigint FROM {}")
                                    .format(sql.Identifier(measure),tbl)).fetchone()
        digest = hashlib.sha256()
        q = sql.SQL("SELECT to_jsonb(t)::text FROM {} t ORDER BY {}").format(
            tbl,sql.SQL(",").join(map(sql.Identifier,keys)))
        for (row,) in conn.execute(q):
            digest.update((row+"\n").encode())
        stats[name] = {"rows":count, "facts":total, "sha256_including_updated_at":digest.hexdigest()}
    return stats


def read_gold_state(cfg):
    with connect(cfg) as conn:
        return gold_stats(conn)


def build_gold(cfg: TeamSettings, pipeline_run_id: str):
    with connect(cfg, autocommit=True) as conn:
        conn.execute("SELECT pg_advisory_lock(%s)",(WAREHOUSE_LOCK,))
        try:
            with conn.transaction():
                conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
                silver_id = assert_release_gate(conn,pipeline_run_id,cfg)
                expected_kpi = conn.execute("SELECT count(*) FROM silver.network_kpi").fetchone()[0]
                expected_events = conn.execute("SELECT count(*) FROM silver.network_events").fetchone()[0]
                writes={}
                for name,(filename,keys,columns,fact_measure) in MARTS.items():
                    conn.execute((MART_DIR/filename).read_text(encoding="utf-8"))
                    stage = sql.Identifier("stage_"+name)
                    stage_rows, facts = conn.execute(sql.SQL("SELECT count(*),coalesce(sum({}),0)::bigint FROM {}")
                                                     .format(sql.Identifier(fact_measure),stage)).fetchone()
                    expected = expected_events if name=="incidents_daily" else expected_kpi
                    if facts != expected or (expected>0 and stage_rows==0):
                        raise RuntimeError(f"Не сошлась сверка Gold для {name}: ожидалось фактов {expected}, получено {facts}")
                    writes[name] = _merge(conn,name,keys,columns)
                stats=gold_stats(conn)
                assert stats["cell_kpi_hourly"]["facts"]==expected_kpi
                assert stats["regional_kpi_daily"]["facts"]==expected_kpi
                assert stats["incidents_daily"]["facts"]==expected_events
                build_id=str(uuid.uuid4())
                result={"build_id":build_id,"pipeline_run_id":pipeline_run_id,"silver_run_id":silver_id,
                        "marts":stats,"writes":writes}
                conn.execute("""INSERT INTO etl.gold_builds(build_id,pipeline_run_id,silver_run_id,result)
                    VALUES(%s,%s,%s,%s)""",(build_id,pipeline_run_id,silver_id,Jsonb(result)))
                log.info("Публикация Gold зафиксирована: %s", {k:{'rows':v['rows'],'facts':v['facts']} for k,v in stats.items()})
                return result
        finally:
            conn.execute("SELECT pg_advisory_unlock(%s)",(WAREHOUSE_LOCK,))
