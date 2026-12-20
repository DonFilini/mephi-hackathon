"""Полная интеграция CLI, PostgreSQL и Spark; проверка качества и значений Gold."""
from dataclasses import replace
from pathlib import Path
import json
import re

import pytest

from src.database.connection import connect
from src.marts.build_gold import build_gold,read_gold_state
from src.pipeline import demonstrate
from src.processing.build_silver import build_silver
from src.quality.checks import QualityGateError
from src.team_config import TeamSettings


def test_full_cli_and_gold_values(isolated_dsn,tmp_path,monkeypatch):
    monkeypatch.setenv("SPARK_LOCAL_IP","127.0.0.1")
    cfg=replace(TeamSettings(),dsn=isolated_dsn,data_dir=tmp_path/"raw",report_dir=tmp_path/"reports",
                freshness_mode="dataset",expected_as_of="2025-01-31T00:00:00Z")
    r=demonstrate(cfg)
    assert r["passed"]
    inc=r["incremental"]
    assert inc["dq"]["check_count"]==15
    assert inc["dq"]["critical_failed"]==0
    assert inc["gold"]["marts"]["cell_kpi_hourly"]["rows"]==15488
    assert inc["gold"]["marts"]["regional_kpi_daily"]["rows"]==167
    assert inc["gold"]["marts"]["incidents_daily"]["rows"]==990
    assert r["failed_gate"]["gold_blocked"] and r["failed_gate"]["gold_unchanged"]
    with connect(cfg) as conn:
        assert conn.execute("SELECT count(*) FROM quality.data_quality_results").fetchone()[0]==60
        assert conn.execute("SELECT count(*) FROM quality.pipeline_runs WHERE status='FAILED'").fetchone()[0]==1
        original=conn.execute("""SELECT count(*)
                 FROM gold.cell_kpi_hourly WHERE cell_id='1' AND packet_loss_observed=0
                      AND traffic_observed=0 AND avg_packet_loss IS NULL AND total_traffic_volume IS NULL""").fetchone()[0]
        assert original==721
        # Проверяем реальные метрики региональных групп, включая взвешенный P95.
        got=conn.execute("""SELECT region,technology,day_start,measurement_count,avg_throughput,p95_latency
            FROM gold.regional_kpi_daily ORDER BY measurement_count DESC,region,technology,day_start LIMIT 1""").fetchone()
        expect=conn.execute("""SELECT count(*),avg(throughput::numeric)::float8,
             percentile_cont(.95) WITHIN GROUP(ORDER BY latency) FROM silver.network_kpi
             WHERE region=%s AND technology=%s AND ("timestamp" AT TIME ZONE 'UTC')::date=%s""", got[:3]).fetchone()
        assert got[3:]==expect
    html=(cfg.report_dir/"dashboard.html").read_text(encoding="utf-8")
    embedded=re.search(r'<script type="application/json" id="data">(.*?)</script>',html,re.S).group(1)
    data=json.loads(embedded)
    assert data["counts"]["kpi"]==15488 and len(data["dq"])==15 and len(data["quarantine"])==21
    assert sum(x["measurement_count"] for x in data["daily"])==15488

    old=read_gold_state(cfg)
    build_silver(cfg)
    # Успешный аудит относится к старому снимку и не должен разрешать новую публикацию Gold.
    with pytest.raises(QualityGateError):
        build_gold(cfg,r["repeated"]["pipeline_run_id"])
    assert read_gold_state(cfg)==old
