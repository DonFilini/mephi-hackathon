"""Интеграционные проверки с PostgreSQL и Spark без заглушек для основного сценария.

В Linux без прав root используется временный кластер pgserver. В остальных
случаях задайте `TELECOM_TEST_DSN` для отдельной ПУСТОЙ базы PostgreSQL. Не
подключайте тесты к базе команды: фикстура откажется работать с заполненной схемой.
"""
from __future__ import annotations

import csv
import hashlib
import os
from dataclasses import replace
from pathlib import Path
import shutil
import socket
import subprocess

import psycopg
import pytest

from src.database.connection import connect
from src.ingestion import common, infrastructure_loader, kpi_loader
from src.participant2 import demo, smoke_report
from src.participant2_config import Settings
from src.processing import build_silver as silver_module



def test_full_pipeline_and_failure_recovery(isolated_dsn, tmp_path, monkeypatch):
    monkeypatch.setenv("SPARK_LOCAL_IP", "127.0.0.1")
    cfg = replace(Settings(), dsn=isolated_dsn, data_dir=tmp_path/"raw", report_dir=tmp_path/"reports")

    report = demo(cfg)
    assert report["passed"], report["assertions"]
    final = report["incremental"]["smoke"]
    assert {k: (v["bronze"], v["silver"], v["quarantine"]) for k,v in final["counts"].items()} == {
        "network_infrastructure": (504,501,3), "network_kpi": (15500,15488,12), "network_events": (1210,1204,6)
    }
    assert final["provided_profile_count"] == 3605
    assert final["late"] == {"network_kpi": 2, "network_events": 2}

    with connect(cfg) as conn:
    # Проверяем перевод времени со смещением в UTC, нормализацию значений и заполнение NULL.
        ts = conn.execute("SELECT event_timestamp FROM silver.network_events WHERE event_id='EVT_OFFSET'").fetchone()[0]
        assert ts.isoformat() == "2025-01-31T00:00:00+00:00"
        desc = conn.execute("SELECT description,severity,resolution_status FROM silver.network_events WHERE event_id='EVT_NULL_DESC'").fetchone()
        assert desc == ("unknown","MEDIUM","IN_PROGRESS")
        assert conn.execute("SELECT count(*) FROM silver.network_kpi WHERE kpi_profile='provided' AND throughput=download_speed").fetchone()[0] == 3605
        assert conn.execute("SELECT count(*) FROM quarantine.records WHERE 'DUPLICATE_KEY'=ANY(reason_codes)").fetchone()[0] == 3
        assert conn.execute("SELECT count(*) FROM quarantine.records WHERE parse_error LIKE 'MALFORMED_JSON:%'").fetchone()[0] == 1
        assert conn.execute("SELECT vendor FROM silver.network_infrastructure WHERE cell_id='SYN0001'").fetchone()[0] == "Vendor_Updated"

    # Тот же файл под другим именем не должен дублироваться в Bronze.
    source = cfg.data_dir/"kpi/001_provided.csv"
    duplicate = cfg.data_dir/"kpi/090_same_bytes.csv"
    shutil.copyfile(source, duplicate)
    retry = kpi_loader.load_kpi(cfg)
    assert retry["inserted_files"] == 0 and retry["skipped_files"] == 4
    assert smoke_report(cfg)["file_count"] == final["file_count"]

    # Ошибка ограничения при COPY должна откатить ранее добавленную запись в реестре.
    bad = cfg.data_dir/"kpi/999_test_failure.csv"
    bad.write_text("invalid\nrow\n", encoding="utf-8")
    digest = hashlib.sha256(bad.read_bytes()).hexdigest()
    original_reader = common.read_source_file

    def inject_duplicate_number(path, dataset, max_bytes):
        if path == bad:
            return digest, "spec", path.stat().st_size, [common.RawRow(1, {}), common.RawRow(1, {})]
        return original_reader(path, dataset, max_bytes)

    with monkeypatch.context() as m:
        m.setattr(common, "read_source_file", inject_duplicate_number)
        with pytest.raises(psycopg.errors.UniqueViolation):
            kpi_loader.load_kpi(cfg)
    with connect(cfg) as conn:
        assert conn.execute("SELECT count(*) FROM bronze.loaded_files WHERE file_sha256=%s", (digest,)).fetchone()[0] == 0
        assert conn.execute("SELECT count(*) FROM bronze.network_kpi WHERE file_sha256=%s", (digest,)).fetchone()[0] == 0
    bad.unlink()

    # Сбой после обновления первой таблицы Silver должен откатить всю публикацию.
    new_infra = cfg.data_dir/"infrastructure/003_extra_cell.csv"
    with new_infra.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.writer(handle)
        writer.writerow(["cell_id","region","city","technology","installation_date","equipment_type","vendor","source_kind"])
        writer.writerow(["SYN_TEST_ROLLBACK","Central","Moscow","4G","2020-01-01","MACRO","Vendor_A","synthetic_test"])
    assert infrastructure_loader.load_infrastructure(cfg)["inserted_rows"] == 1
    old = smoke_report(cfg)
    old_merge = silver_module._merge

    def fail_after_dimension(conn, schema, table, stage, columns, keys):
        if table == "network_kpi":
            raise RuntimeError("смоделирован сбой публикации")
        return old_merge(conn, schema, table, stage, columns, keys)

    with monkeypatch.context() as m:
        m.setattr(silver_module, "_merge", fail_after_dimension)
        with pytest.raises(RuntimeError, match="simulated publish failure"):
            silver_module.build_silver(cfg)
    failed = smoke_report(cfg)
    assert failed["fingerprints"] == old["fingerprints"]
    with connect(cfg) as conn:
        assert conn.execute("SELECT count(*) FROM etl.silver_builds").fetchone()[0] == 3
        assert conn.execute("SELECT count(*) FROM silver.network_infrastructure WHERE cell_id='SYN_TEST_ROLLBACK'").fetchone()[0] == 0
    result = silver_module.build_silver(cfg)
    assert result["writes"]["network_infrastructure"]["inserted_or_changed"] == 1
    assert smoke_report(cfg)["counts"]["network_infrastructure"] == {"bronze":505,"silver":502,"quarantine":3,"reconciled":True}
