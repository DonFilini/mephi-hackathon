"""Единый CLI, интерфейс интеграции и повторяемая демонстрация."""
from __future__ import annotations

import argparse
import hashlib
import json
import logging
from dataclasses import replace
from pathlib import Path

from psycopg import sql

from src.database.connection import connect, init_warehouse
from src.ingestion.events_loader import load_events
from src.ingestion.infrastructure_loader import load_infrastructure
from src.ingestion.kpi_loader import load_kpi
from src.ingestion.sample_data import DEFAULT_SOURCE, prepare_sources, source_profile
from src.participant2_config import Settings

log = logging.getLogger(__name__)
LOADERS = (load_infrastructure, load_kpi, load_events)
DATASETS = ("network_infrastructure", "network_kpi", "network_events")


def write_report(directory: Path, filename: str, data: dict):
    directory.mkdir(parents=True, exist_ok=True)
    destination = directory / filename
    temp = destination.with_suffix(destination.suffix + ".tmp")
    temp.write_text(json.dumps(data, indent=2, ensure_ascii=False, default=str) + "\n", encoding="utf-8")
    temp.replace(destination)


def ingest_all(cfg: Settings) -> list[dict]:
    return [loader(cfg) for loader in LOADERS]


def smoke_report(cfg: Settings) -> dict:
    """Операционные проверки модуля; они не заменяют формальные проверки качества данных."""
    counts = {}
    fingerprints = {}
    with connect(cfg) as conn:
        for dataset in DATASETS:
            b = conn.execute(sql.SQL("SELECT count(*) FROM {}").format(sql.Identifier("bronze", dataset))).fetchone()[0]
            s = conn.execute(sql.SQL("SELECT count(*) FROM {}").format(sql.Identifier("silver", dataset))).fetchone()[0]
            q = conn.execute("SELECT count(*) FROM quarantine.records WHERE dataset=%s", (dataset,)).fetchone()[0]
            counts[dataset] = {"bronze": b, "silver": s, "quarantine": q, "reconciled": b == s + q}
        checks = {}
        queries = {
            "kpi_duplicate_keys": 'SELECT count(*) FROM (SELECT cell_id,"timestamp" FROM silver.network_kpi GROUP BY 1,2 HAVING count(*)>1) x',
            "events_duplicate_keys": "SELECT count(*) FROM (SELECT event_id FROM silver.network_events GROUP BY 1 HAVING count(*)>1) x",
            "infrastructure_duplicate_keys": "SELECT count(*) FROM (SELECT cell_id FROM silver.network_infrastructure GROUP BY 1 HAVING count(*)>1) x",
            "kpi_orphans": "SELECT count(*) FROM silver.network_kpi k LEFT JOIN silver.network_infrastructure i USING(cell_id) WHERE i.cell_id IS NULL",
            "events_orphans": "SELECT count(*) FROM silver.network_events e LEFT JOIN silver.network_infrastructure i USING(cell_id) WHERE i.cell_id IS NULL",
            "kpi_bad_ranges": """SELECT count(*) FROM silver.network_kpi WHERE
              NOT (throughput BETWEEN 0 AND 1000000 AND latency BETWEEN 0 AND 600000)
              OR (traffic_volume IS NOT NULL AND NOT traffic_volume BETWEEN 0 AND 1000000000)
              OR (packet_loss IS NOT NULL AND NOT packet_loss BETWEEN 0 AND 100)
              OR (prb_utilization IS NOT NULL AND NOT prb_utilization BETWEEN 0 AND 100)""",
            "kpi_bad_metadata": "SELECT count(*) FROM silver.network_kpi k JOIN silver.network_infrastructure i USING(cell_id) WHERE k.region<>i.region OR k.technology<>i.technology",
            "events_bad_metadata": "SELECT count(*) FROM silver.network_events e JOIN silver.network_infrastructure i USING(cell_id) WHERE e.region<>i.region OR e.technology<>i.technology",
            "silver_without_bronze": """
             SELECT count(*) FROM (
                SELECT 'network_kpi' AS dataset, file_sha256,row_number FROM silver.network_kpi
                UNION ALL SELECT 'network_events',file_sha256,row_number FROM silver.network_events
                UNION ALL SELECT 'network_infrastructure',file_sha256,row_number FROM silver.network_infrastructure
             ) s LEFT JOIN (
                SELECT 'network_kpi' AS dataset,file_sha256,row_number FROM bronze.network_kpi
                UNION ALL SELECT 'network_events',file_sha256,row_number FROM bronze.network_events
                UNION ALL SELECT 'network_infrastructure',file_sha256,row_number FROM bronze.network_infrastructure
             ) b USING(dataset,file_sha256,row_number) WHERE b.dataset IS NULL""",
            "silver_quarantine_overlap": """
             SELECT count(*) FROM (
                SELECT 'network_kpi' AS dataset, file_sha256,row_number FROM silver.network_kpi
                UNION ALL SELECT 'network_events',file_sha256,row_number FROM silver.network_events
                UNION ALL SELECT 'network_infrastructure',file_sha256,row_number FROM silver.network_infrastructure
             ) s JOIN quarantine.records q USING(dataset,file_sha256,row_number)""",
        }
        for name, query in queries.items():
            checks[name] = conn.execute(query).fetchone()[0]
        for schema, table, order in (
            ("silver", "network_infrastructure", ["cell_id"]),
            ("silver", "network_kpi", ["cell_id", "timestamp"]),
            ("silver", "network_events", ["event_id"]),
            ("quarantine", "records", ["dataset", "file_sha256", "row_number"]),
        ):
            # Включаем updated_at, чтобы проверить, что повторный запуск не переписывает неизменившиеся строки.
            query = sql.SQL("SELECT to_jsonb(t)::text FROM {} t ORDER BY {}").format(
                sql.Identifier(schema, table), sql.SQL(", ").join(map(sql.Identifier, order)))
            digest = hashlib.sha256()
            for (row,) in conn.execute(query):
                digest.update((row + "\n").encode())
            fingerprints[f"{schema}.{table}"] = digest.hexdigest()
        late = {dataset: conn.execute(sql.SQL("SELECT count(*) FROM {} WHERE is_late").format(sql.Identifier("silver", dataset))).fetchone()[0]
                for dataset in ("network_kpi", "network_events")}
        source_rows = conn.execute("SELECT source_kind,count(*) FROM silver.network_kpi GROUP BY 1 ORDER BY 1").fetchall()
        official_missing = conn.execute("""
          SELECT count(*) FILTER (WHERE kpi_profile='provided'),
                 count(*) FILTER (WHERE kpi_profile='provided' AND traffic_volume IS NULL
                                        AND packet_loss IS NULL AND prb_utilization IS NULL)
          FROM silver.network_kpi
        """).fetchone()
        q_reasons = conn.execute("""
          SELECT dataset, reason, count(*) FROM quarantine.records, unnest(reason_codes) AS reason
          GROUP BY 1,2 ORDER BY 1,2
        """).fetchall()
        file_count = conn.execute("SELECT count(*) FROM bronze.loaded_files").fetchone()[0]
        # Пример запроса к следующему слою. Витрины Gold создаются в отдельной задаче.
        sample = conn.execute("""
          SELECT region,technology,count(*) AS measurements,
             round(avg(throughput)::numeric,2) AS avg_throughput,
             round(avg(latency)::numeric,2) AS avg_latency
          FROM silver.network_kpi GROUP BY 1,2 ORDER BY 1,2
        """).fetchall()
        sample = [dict(zip(["region", "technology", "measurements", "avg_throughput", "avg_latency"],
                           [r[0], r[1], r[2], float(r[3]), float(r[4])])) for r in sample]
    return {"counts": counts, "violations": checks, "fingerprints": fingerprints, "late": late,
            "kpi_by_source_kind": dict(source_rows),
            "provided_profile_count": official_missing[0],
            "provided_unavailable_metrics_are_null": official_missing[1],
            "quarantine_reasons": [{"dataset": d, "reason": reason, "rows": n} for d, reason, n in q_reasons],
            "file_count": file_count, "analytical_sample": sample}


def run_pipeline(cfg: Settings, *, spark=None) -> dict:
    from src.processing.build_silver import build_silver
    init_warehouse(cfg)
    ingestion = ingest_all(cfg)
    result = build_silver(cfg, spark=spark)
    smoke = smoke_report(cfg)
    report = {"ingestion": ingestion, "silver": result, "smoke": smoke}
    write_report(cfg.report_dir, "latest_run.json", report)
    return report


def demo(cfg: Settings, source: Path = DEFAULT_SOURCE) -> dict:
    from src.processing.common import make_spark
    profile = source_profile(source)
    write_report(cfg.report_dir, "source_profile.json", profile)
    prepared = prepare_sources(cfg.data_dir, source, incremental=False)
    spark = make_spark(cfg)
    spark.sparkContext.setLogLevel("ERROR")
    try:
        batch = run_pipeline(cfg, spark=spark)
        prepared_inc = prepare_sources(cfg.data_dir, source, incremental=True)
        incremental = run_pipeline(cfg, spark=spark)
        repeated = run_pipeline(cfg, spark=spark)
    finally:
        spark.stop()
    comparisons = {
        "all_counts_reconciled": all(
            x["reconciled"] for report in (batch, incremental, repeated) for x in report["smoke"]["counts"].values()
        ),
        "no_silver_violations": all(
            n == 0 for report in (batch, incremental, repeated) for n in report["smoke"]["violations"].values()
        ),
        "repeated_no_new_bronze_files": all(row["inserted_files"] == 0 for row in repeated["ingestion"]),
        "repeated_same_counts": incremental["smoke"]["counts"] == repeated["smoke"]["counts"],
        "repeated_same_fingerprints_including_updated_at": incremental["smoke"]["fingerprints"] == repeated["smoke"]["fingerprints"],
        "repeated_no_silver_or_quarantine_changes": all(
            data["inserted_or_changed"] == 0 and data["removed_stale"] == 0 for data in repeated["silver"]["writes"].values()
        ),
        "clean_minimum_volumes": (incremental["smoke"]["counts"]["network_kpi"]["silver"] >= 10000
                                  and incremental["smoke"]["counts"]["network_events"]["silver"] >= 1000
                                  and incremental["smoke"]["counts"]["network_infrastructure"]["silver"] >= 500),
        "provided_kpi_preserved": incremental["smoke"]["provided_profile_count"] == profile["rows"],
        "provided_missing_metrics_not_fabricated": incremental["smoke"]["provided_unavailable_metrics_are_null"] == profile["rows"],
        "late_arrivals_accepted": all(n > 0 for n in incremental["smoke"]["late"].values()),
        "quarantine_demonstrated": all(x["quarantine"] > 0 for x in incremental["smoke"]["counts"].values()),
    }
    report = {"source_profile": profile, "prepared_batch": prepared, "prepared_increment": prepared_inc,
              "batch": batch, "incremental": incremental, "repeated": repeated, "assertions": comparisons,
              "passed": all(comparisons.values())}
    write_report(cfg.report_dir, "demo_result.json", report)
    if not report["passed"]:
        raise AssertionError(f"Проверки демонстрации не пройдены: {[key for key,value in comparisons.items() if not value]}")
    return report


def main():
    parser = argparse.ArgumentParser(description="Конвейер обработки телеком-данных — загрузка и слой Silver")
    parser.add_argument("command", choices=("profile", "prepare", "init", "ingest", "silver", "run", "status", "demo"))
    parser.add_argument("--data-dir", type=Path, help="Каталог с подкаталогами kpi/, events/ и infrastructure/")
    parser.add_argument("--report-dir", type=Path, help="Каталог для JSON-отчётов")
    parser.add_argument("--source", type=Path, default=DEFAULT_SOURCE, help="Исходный CSV с KPI из задания")
    parser.add_argument("--incremental", action="store_true", help="Добавить детерминированные тестовые файлы инкремента при prepare")
    args = parser.parse_args()
    cfg = Settings()
    if args.data_dir:
        cfg = replace(cfg, data_dir=args.data_dir)
    if args.report_dir:
        cfg = replace(cfg, report_dir=args.report_dir)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    logging.getLogger("py4j").setLevel(logging.WARNING)
    match args.command:
        case "profile":
            report = source_profile(args.source)
            write_report(cfg.report_dir, "source_profile.json", report)
        case "prepare":
            report = prepare_sources(cfg.data_dir, args.source, incremental=args.incremental)
        case "init":
            init_warehouse(cfg)
            report = {"schema": "initialized"}
        case "ingest":
            init_warehouse(cfg)
            report = ingest_all(cfg)
        case "silver":
            from src.processing.build_silver import build_silver
            report = build_silver(cfg)
        case "run":
            report = run_pipeline(cfg)
        case "status":
            report = smoke_report(cfg)
        case "demo":
            report = demo(cfg, args.source)
            report = {"passed": report["passed"], "assertions": report["assertions"],
                      "batch_counts": report["batch"]["smoke"]["counts"],
                      "incremental_counts": report["incremental"]["smoke"]["counts"],
                      "repeated_counts": report["repeated"]["smoke"]["counts"],
                      "late": report["incremental"]["smoke"]["late"],
                      "report": str(cfg.report_dir / "demo_result.json")}
    print(json.dumps(report, ensure_ascii=False, indent=2, default=str))


if __name__ == "__main__":
    main()
