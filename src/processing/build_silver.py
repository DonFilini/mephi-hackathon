"""Преобразования Spark и транзакционная публикация через staging/COPY/UPSERT.

Все принятые и отклонённые строки берутся из одного снимка PostgreSQL с уровнем
изоляции repeatable read. Сессионная advisory-блокировка сериализует обновления
Silver, при этом загрузка исходных данных может продолжаться.
"""
from __future__ import annotations

import json
import logging
import uuid
from collections import Counter
from datetime import datetime, timezone

from psycopg import sql
from psycopg.types.json import Jsonb

from src.database.connection import connect
from src.participant2_config import Settings
from src.processing import events_transform, infrastructure_transform, kpi_transform
from src.processing.common import RAW_SCHEMA, QUARANTINE_COLS, make_spark

log = logging.getLogger(__name__)
# Пространство блокировок этого модуля. Сессионная блокировка снимается при закрытии даже после сбоя.
SILVER_LOCK = 19510602
MODULES = {
    "network_infrastructure": infrastructure_transform,
    "network_kpi": kpi_transform,
    "network_events": events_transform,
}


def read_bronze(conn, spark, dataset: str, limit: int):
    table = sql.Identifier("bronze", dataset)
    count = conn.execute(sql.SQL("SELECT count(*) FROM {}").format(table)).fetchone()[0]
    if count == 0:
        raise ValueError(f"В Bronze для набора {dataset} нет строк: сначала загрузите источник")
    if count > limit:
        raise ValueError(f"В Bronze для набора {dataset} строк: {count}; превышен предел локального драйвера Spark {limit}. "
                         "Увеличивайте предел только при достаточном объёме памяти или переходите на JDBC.")
    query = sql.SQL("""
        SELECT b.file_sha256, b.row_number, b.raw_payload::text, b.parse_error,
               f.source_file, f.file_seq,
               to_char(f.load_dttm AT TIME ZONE 'UTC','YYYY-MM-DD"T"HH24:MI:SS.US"Z"'),
               f.profile
        FROM {} b JOIN bronze.loaded_files f
          ON f.dataset = %s AND f.file_sha256 = b.file_sha256
        ORDER BY f.file_seq, b.row_number
    """).format(table)
    rows = conn.execute(query, (dataset,)).fetchall()
    if len(rows) != count:
        raise RuntimeError(f"В Bronze отсутствуют метаданные файла для набора {dataset}")
    # Для объёма хакатона задана схема Spark; JDBC-драйвер и автоматическое определение типов не нужны.
    return spark.createDataFrame(rows, RAW_SCHEMA), count


def split_rows(rows, dataset, columns):
    accepted = []
    rejected = []
    reason_counts: Counter = Counter()
    for row in rows:
        record = row.asDict()
        if record["reason_codes"]:
            reason_counts.update(record["reason_codes"])
            rejected.append((dataset, record["file_sha256"], record["row_number"], record["source_file"],
                             record["load_dttm"], Jsonb(json.loads(record["raw_json"])),
                             record["parse_error"], list(record["reason_codes"])))
        else:
            accepted.append(tuple(record[name] for name in columns))
    return accepted, rejected, reason_counts


def _stage(conn, schema, table, columns, rows):
    target = sql.Identifier(schema, table)
    stage = sql.Identifier("p2_stage_" + table)
    conn.execute(sql.SQL("CREATE TEMP TABLE {} (LIKE {} INCLUDING DEFAULTS) ON COMMIT DROP").format(stage, target))
    if rows:
        column_sql = sql.SQL(", ").join(map(sql.Identifier, columns))
        with conn.cursor().copy(sql.SQL("COPY {} ({}) FROM STDIN").format(stage, column_sql)) as copy:
            for row in rows:
                copy.write_row(row)
    return stage


def _merge(conn, schema, table, stage, columns, keys):
    """Обновлять updated_at только при изменении данных или их происхождения (IS DISTINCT FROM)."""
    target = sql.Identifier(schema, table)
    col_sql = sql.SQL(", ").join(map(sql.Identifier, columns))
    key_sql = sql.SQL(", ").join(map(sql.Identifier, keys))
    nonkeys = [col for col in columns if col not in keys]
    assignments = sql.SQL(", ").join(
        sql.SQL("{} = excluded.{}").format(sql.Identifier(col), sql.Identifier(col)) for col in nonkeys
    )
    changed = sql.SQL(" OR ").join(
        sql.SQL("dst.{} IS DISTINCT FROM excluded.{}").format(sql.Identifier(col), sql.Identifier(col)) for col in nonkeys
    )
    query = sql.SQL("""
        INSERT INTO {} AS dst ({}) SELECT {} FROM {} WHERE TRUE
        ON CONFLICT ({}) DO UPDATE SET {}, updated_at = clock_timestamp()
        WHERE {}
    """).format(target, col_sql, col_sql, stage, key_sql, assignments, changed)
    result = conn.execute(query)
    return result.rowcount


def _delete_stale(conn, schema, table, stage, keys):
    conditions = sql.SQL(" AND ").join(
        sql.SQL("s.{} = dst.{}").format(sql.Identifier(key), sql.Identifier(key)) for key in keys
    )
    return conn.execute(sql.SQL("DELETE FROM {} AS dst WHERE NOT EXISTS (SELECT 1 FROM {} AS s WHERE {})")
                        .format(sql.Identifier(schema, table), stage, conditions)).rowcount


def build_silver(settings: Settings | None = None, *, spark=None) -> dict:
    """Построить три таблицы Silver и карантин как одну логическую публикацию."""
    cfg = settings or Settings()
    owned_spark = spark is None
    started = datetime.now(timezone.utc)
    run_id = str(uuid.uuid4())
    conn = connect(cfg, autocommit=True)
    dim = None
    try:
        conn.execute("SELECT pg_advisory_lock(%s)", (SILVER_LOCK,))
        if spark is None:
            spark = make_spark(cfg)
            spark.sparkContext.setLogLevel("ERROR")
        # Сначала берём блокировку, затем начинаем читать согласованный снимок.
        with conn.transaction():
            conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
            prepared = {}
            all_rejected = []
            metrics = {}
            for dataset, module in MODULES.items():
                raw, raw_count = read_bronze(conn, spark, dataset, cfg.max_bronze_rows)
                if dataset == "network_infrastructure":
                    dim = module.transform_infrastructure(raw).persist()
                    classified = dim
                else:
                    classified = module.transform_kpi(raw, dim, cfg.late_grace_hours) if dataset == "network_kpi" else module.transform_events(raw, dim, cfg.late_grace_hours)
                rows = classified.collect()
                clean, rejected, reasons = split_rows(rows, dataset, module.COLUMNS)
                if raw_count != len(clean) + len(rejected):
                    raise RuntimeError(f"Не сошлась сверка набора {dataset}: исходных={raw_count}, принято={len(clean)}, отклонено={len(rejected)}")
                all_rejected.extend(rejected)
                prepared[dataset] = clean
                late = sum(bool(record[module.COLUMNS.index("is_late")]) for record in clean) if "is_late" in module.COLUMNS else 0
                source_kinds = Counter(row[module.COLUMNS.index("source_kind")] for row in clean)
                metrics[dataset] = {"bronze": raw_count, "silver": len(clean), "quarantine": len(rejected),
                                    "reasons": dict(sorted(reasons.items())), "late_accepted": late,
                                    "silver_by_source_kind": dict(sorted(source_kinds.items()))}
                log.info("классификация silver, набор %s: %s", dataset, metrics[dataset])
            staged = {}
            writes = {}
            for dataset, module in MODULES.items():
                staged[dataset] = _stage(conn, "silver", dataset, module.COLUMNS, prepared[dataset])
            qstage = _stage(conn, "quarantine", "records", QUARANTINE_COLS, all_rejected)
            # Сначала родитель для INSERT/UPDATE; при DELETE устаревших ключей сначала удаляется дочерняя запись.
            for dataset, module in MODULES.items():
                writes[dataset] = {"inserted_or_changed": _merge(conn, "silver", dataset, staged[dataset],
                                                                module.COLUMNS, module.KEYS)}
            qkeys = ["dataset", "file_sha256", "row_number"]
            writes["quarantine"] = {"inserted_or_changed": _merge(conn, "quarantine", "records", qstage, QUARANTINE_COLS, qkeys)}
            for dataset in reversed(MODULES):
                writes[dataset]["removed_stale"] = _delete_stale(conn, "silver", dataset, staged[dataset], MODULES[dataset].KEYS)
            writes["quarantine"]["removed_stale"] = _delete_stale(conn, "quarantine", "records", qstage, qkeys)
            for dataset in MODULES:
                db_count = conn.execute(sql.SQL("SELECT count(*) FROM {}").format(sql.Identifier("silver", dataset))).fetchone()[0]
                q_count = conn.execute("SELECT count(*) FROM quarantine.records WHERE dataset=%s", (dataset,)).fetchone()[0]
                if (db_count, q_count) != (metrics[dataset]["silver"], metrics[dataset]["quarantine"]):
                    raise RuntimeError(f"Число опубликованных строк не совпало для набора {dataset}")
            report = {"run_id": run_id, "started_at": started.isoformat(),
                      "late_grace_hours": cfg.late_grace_hours,
                      "datasets": metrics, "writes": writes,
                      "elapsed_seconds": round((datetime.now(timezone.utc) - started).total_seconds(), 3)}
            conn.execute("INSERT INTO etl.silver_builds(run_id,started_at,result) VALUES (%s,%s,%s)",
                         (run_id, started, Jsonb(report)))
        log.info("Публикация Silver зафиксирована: %s", run_id)
        return report
    except Exception:
        log.exception("Сбой транзакции Silver; частичное обновление таблиц не опубликовано")
        raise
    finally:
        # Всегда снимаем блокировку сессии БД, даже если очистка ресурсов Spark завершится с ошибкой.
        conn.close()
        if dim is not None:
            try:
                dim.unpersist()
            except Exception:
                log.warning("Не удалось освободить кэш Spark", exc_info=True)
        if owned_spark and spark is not None:
            try:
                spark.stop()
            except Exception:
                log.warning("Не удалось остановить сессию Spark", exc_info=True)
