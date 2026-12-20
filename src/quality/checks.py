"""Версионируемый перечень проверок качества, транзакционная запись результатов и явный допуск к публикации."""
from __future__ import annotations

from dataclasses import dataclass
import logging
from pathlib import Path

from psycopg.types.json import Jsonb

from src.database.connection import connect
from src.team_config import TeamSettings, WAREHOUSE_LOCK, quality_reference

log = logging.getLogger(__name__)
SQL_DIR = Path(__file__).with_name("sql")


def _sql(filename):
    return (SQL_DIR / filename).read_text(encoding="utf-8")


@dataclass(frozen=True)
class Check:
    name: str
    category: str
    sql: str
    detail: str
    relation: str = "eq"
    threshold: float = 0.0
    severity: str = "ERROR"

    def passed(self, observed):
        return {
            "eq": lambda: observed == self.threshold,
            "ge": lambda: observed >= self.threshold,
            "le": lambda: observed <= self.threshold,
        }[self.relation]()

    @property
    def expectation(self):
        return f"{ {'eq':'=', 'ge':'>=', 'le':'<='}[self.relation] } {self.threshold:g}"


# Полный контракт для данных, используемых последующими проверками качества и витринами Gold.
def schema_contract():
    expected = []

    def add(schema, table, fields, optional=()):
        for name, dtype in fields.items():
            expected.append({"schema_name": schema, "table_name": table, "column_name": name,
                             "data_type": dtype, "is_nullable": "YES" if name in optional else "NO"})

    text = "text"
    bigint = "bigint"
    double = "double precision"
    ts = "timestamp with time zone"
    raw = {"file_sha256":text,"row_number":bigint,"raw_payload":"jsonb","parse_error":text}
    for table in ("network_kpi", "network_events", "network_infrastructure"):
        add("bronze", table, raw, ("parse_error",))
    add("bronze","loaded_files",{"file_seq":bigint,"dataset":text,"file_sha256":text,"source_file":text,
        "profile":text,"size_bytes":bigint,"row_count":bigint,"load_dttm":ts})
    meta = {"source_file":text,"file_sha256":text,"row_number":bigint,"load_dttm":ts,"updated_at":ts}
    add("silver","network_infrastructure",{"cell_id":text,"region":text,"city":text,"technology":text,
        "installation_date":"date","equipment_type":text,"vendor":text,"source_kind":text,**meta})
    add("silver","network_kpi",{"cell_id":text,"timestamp":ts,"technology":text,"region":text,
        "traffic_volume":double,"throughput":double,"latency":double,"packet_loss":double,
        "prb_utilization":double,"users_connected":bigint,"download_speed":double,"upload_speed":double,
        "weather":text,"congestion":"smallint","kpi_profile":text,"source_kind":text,
        "metadata_source_kind":text,"is_late":"boolean",**meta},
        ("traffic_volume","packet_loss","prb_utilization","users_connected","download_speed","upload_speed","congestion"))
    add("silver","network_events",{"event_id":text,"cell_id":text,"event_timestamp":ts,"event_type":text,
        "severity":text,"description":text,"resolution_status":text,"region":text,"technology":text,
        "source_kind":text,"metadata_source_kind":text,"is_late":"boolean",**meta})
    add("quarantine","records",{"dataset":text,**raw,"source_file":text,"load_dttm":ts,
                              "reason_codes":"ARRAY","updated_at":ts},("parse_error",))
    return expected


def catalog(cfg: TeamSettings):
    return [
        Check("schema_contract", "schema", _sql("schema_check.sql"), "Наличие обязательных столбцов, типы PostgreSQL и допустимость NULL"),
        Check("required_values", "completeness", _sql("null_check.sql"), "Обязательные поля по профилю KPI, справочнику и событиям"),
        Check("business_keys", "uniqueness", _sql("uniqueness_check.sql"), "Уникальность ключей KPI, событий, инфраструктуры и карантина"),
        Check("reference_consistency", "referential_integrity", _sql("referential_integrity.sql"), "Нет записей без связи; регион и технология совпадают со справочником"),
        Check("kpi_and_enums_ranges", "ranges", _sql("range_check.sql"), "Числовые диапазоны KPI и допустимые значения перечислений"),
        Check("kpi_freshness", "freshness", _sql("freshness_kpi.sql"), "Максимальное время KPI попадает в опорное окно"),
        Check("events_freshness", "freshness", _sql("freshness_events.sql"), "Максимальное время событий попадает в опорное окно"),
        Check("bronze_disposition", "reconciliation", _sql("reconciliation.sql"), "Для каждой строки Bronze есть ровно один результат обработки"),
        Check("file_ledger", "reconciliation", _sql("file_ledger_check.sql"), "Счётчики реестра совпадают с числом строк Bronze"),
        Check("quarantine_reason", "quarantine", """SELECT count(*) FROM quarantine.records WHERE
              raw_payload IS NULL OR reason_codes IS NULL OR cardinality(reason_codes)=0
              OR source_file IS NULL OR row_number IS NULL""", "Для строки карантина сохранены исходные данные и причина"),
        Check("provided_mapping", "provenance", """SELECT count(*) FROM silver.network_kpi
              WHERE kpi_profile='provided' AND throughput IS DISTINCT FROM download_speed""",
              "Исходное поле download_speed соответствует общему полю throughput"),
        Check("min_kpi_rows", "volume", "SELECT count(*) FROM silver.network_kpi",
              "Минимальное число корректных строк KPI", "ge", cfg.min_kpi),
        Check("min_event_rows", "volume", "SELECT count(*) FROM silver.network_events",
              "Минимальное число корректных событий", "ge", cfg.min_events),
        Check("min_infrastructure_rows", "volume", "SELECT count(*) FROM silver.network_infrastructure",
              "Минимальное число корректных записей инфраструктуры", "ge", cfg.min_infrastructure),
        Check("quarantine_share", "monitoring", """SELECT CASE WHEN total=0 THEN 100.0
                ELSE 100.0*(SELECT count(*) FROM quarantine.records)/total END::float8
               FROM (SELECT (SELECT count(*) FROM bronze.network_kpi)
                            +(SELECT count(*) FROM bronze.network_events)
                            +(SELECT count(*) FROM bronze.network_infrastructure) total) s""",
              "Доля строк Bronze, направленных в карантин (%)", "le", cfg.max_quarantine_pct, "WARN"),
    ]


def latest_silver(conn):
    row = conn.execute("""SELECT run_id::text FROM etl.silver_builds
        ORDER BY finished_at DESC,run_id DESC LIMIT 1""").fetchone()
    if row is None:
        raise ValueError("Нет успешно собранного слоя Silver")
    return row[0]


def run_quality(cfg: TeamSettings, pipeline_run_id: str, silver_run_id=None, *, interval_end=None, as_of=None):
    """Выполнить все проверки, даже если одна SQL-проверка завершилась ошибкой; сохранить аудит допуска."""
    ref = quality_reference(cfg, interval_end, as_of)
    checks = catalog(cfg)
    params = {"expected_schema": Jsonb(schema_contract()), "reference": ref,
              "max_staleness": cfg.max_staleness_hours, "max_future": cfg.max_future_hours}
    with connect(cfg, autocommit=True) as conn:
        conn.execute("SELECT pg_advisory_lock(%s)", (WAREHOUSE_LOCK,))
        try:
            with conn.transaction():
                conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
                current_silver = latest_silver(conn)
                if silver_run_id is not None and str(silver_run_id) != current_silver:
                    raise RuntimeError("Нельзя проверять устаревший снимок Silver")
                results = []
                for check in checks:
                    detail = check.detail
                    try:
                        # Точка сохранения позволяет выполнить остальные проверки при ошибке одного SQL-запроса.
                        with conn.transaction():
                            args = params if "%(" in check.sql else None
                            value = conn.execute(check.sql, args).fetchone()[0]
                            if value is None:
                                raise ValueError("пустое наблюдаемое значение")
                            observed = float(value)
                            passed = check.passed(observed)
                    except Exception as exc:
                        observed, passed = None, False
                        detail += f"; SQL_ERROR={type(exc).__name__}"
                    results.append({"check_name": check.name, "category": check.category,
                                    "severity": check.severity, "passed": bool(passed),
                                    "observed": observed, "expectation": check.expectation,
                                    "detail": detail})
                    log.info("DQ %s %s: получено=%s, ожидалось=%s", check.name, "УСПЕХ" if passed else "ОШИБКА", observed, check.expectation)
                critical = sum(not r["passed"] and r["severity"] == "ERROR" for r in results)
                warning = sum(not r["passed"] and r["severity"] == "WARN" for r in results)
                status = "PASSED" if critical == 0 else "FAILED"
                conn.execute("""
                    INSERT INTO quality.pipeline_runs(pipeline_run_id,silver_run_id,reference_dttm,status,
                                      check_count,critical_failed,warning_failed)
                    VALUES (%s,%s,%s,%s,%s,%s,%s)
                    ON CONFLICT (pipeline_run_id) DO UPDATE SET silver_run_id=excluded.silver_run_id,
                      reference_dttm=excluded.reference_dttm,status=excluded.status,check_count=excluded.check_count,
                      critical_failed=excluded.critical_failed,warning_failed=excluded.warning_failed,
                      finished_at=clock_timestamp()
                """, (pipeline_run_id,current_silver,ref,status,len(results),critical,warning))
                conn.execute("DELETE FROM quality.data_quality_results WHERE pipeline_run_id=%s", (pipeline_run_id,))
                with conn.cursor() as cur:
                    cur.executemany("""INSERT INTO quality.data_quality_results(
                      pipeline_run_id,check_name,category,severity,passed,observed,expectation,detail)
                      VALUES (%s,%s,%s,%s,%s,%s,%s,%s)""",
                      [(pipeline_run_id,r["check_name"],r["category"],r["severity"],r["passed"],
                        r["observed"],r["expectation"],r["detail"]) for r in results])
                return {"pipeline_run_id":pipeline_run_id,"silver_run_id":current_silver,
                        "reference_dttm":ref.isoformat(),"status":status,"check_count":len(results),
                        "critical_failed":critical,"warning_failed":warning,"results":results}
        finally:
            conn.execute("SELECT pg_advisory_unlock(%s)", (WAREHOUSE_LOCK,))


class QualityGateError(RuntimeError):
    """Критические проверки качества не пройдены или аудит относится к прежнему снимку Silver."""


def assert_release_gate(conn, pipeline_run_id: str, cfg: TeamSettings):
    latest = latest_silver(conn)
    row = conn.execute("""SELECT silver_run_id::text,status,check_count,critical_failed
        FROM quality.pipeline_runs WHERE pipeline_run_id=%s""", (pipeline_run_id,)).fetchone()
    actual = conn.execute("""SELECT count(*),count(*) FILTER(WHERE severity='ERROR' AND NOT passed)
        FROM quality.data_quality_results WHERE pipeline_run_id=%s""", (pipeline_run_id,)).fetchone()
    if row is None or row[0] != latest or row[1:] != ("PASSED", len(catalog(cfg)), 0) or actual != (len(catalog(cfg)),0):
        raise QualityGateError(f"Публикация Gold заблокирована: нет полного успешного аудита для запуска {pipeline_run_id} и последнего снимка Silver")
    return latest
