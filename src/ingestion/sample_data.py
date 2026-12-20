"""Повторяемая генерация помеченных синтетических источников и внесение тестовых ошибок.

Исходный CSV копируется без изменения байтов. Дополнительные KPI относятся к
отдельным синтетическим ячейкам. Отсутствующие в исходнике показатели не выдумываются.
"""
from __future__ import annotations

import csv
import hashlib
import io
import json
import logging
import random
import statistics
from collections import Counter
from datetime import datetime, timedelta, timezone
from pathlib import Path

from src.ingestion.common import KPI_PROVIDED
from src.participant2_config import PROJECT_ROOT

log = logging.getLogger(__name__)
SEED = 42
SOURCE_FILENAME = "Telecom_Network_Data_Data_Engineer.csv"
DEFAULT_SOURCE = PROJECT_ROOT / "data" / "source" / SOURCE_FILENAME
SOURCE_URL = "https://drive.google.com/file/d/1QKGV136Ukwb_ar7CZxSloWmPj_Tsc-6k/view?usp=drive_link"
INFRA_COLS = ["cell_id", "region", "city", "technology", "installation_date", "equipment_type", "vendor", "source_kind"]
KPI_COLS = ["cell_id", "timestamp", "technology", "region", "traffic_volume", "throughput", "latency",
            "packet_loss", "prb_utilization", "users_connected", "upload_speed", "weather", "congestion", "source_kind"]
EVENT_COLS = ["event_id", "cell_id", "event_timestamp", "event_type", "severity", "description", "resolution_status", "source_kind"]
REGIONS = [("Central", "Moscow"), ("Northwest", "Saint Petersburg"), ("South", "Rostov-on-Don"),
           ("Ural", "Yekaterinburg"), ("Siberia", "Novosibirsk")]


def _time(value: datetime) -> str:
    return value.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _parsed_timestamp(value: str) -> datetime:
    dt = datetime.fromisoformat(value.strip().replace("Z", "+00:00"))
    return dt.replace(tzinfo=timezone.utc) if dt.tzinfo is None else dt.astimezone(timezone.utc)


def source_profile(source: Path = DEFAULT_SOURCE) -> dict:
    """Составить профиль исходного CSV со статистикой для краткого анализа данных."""
    with source.open(encoding="utf-8-sig", newline="") as handle:
        reader = csv.DictReader(handle)
        fields = list(reader.fieldnames or [])
        missing = KPI_PROVIDED - set(fields)
        if missing:
            raise ValueError(f"Адаптер исходного CSV ожидает столбцы: {sorted(missing)}")
        rows = list(reader)
    if not rows:
        raise ValueError("Исходный файл KPI пуст")
    metrics = {}
    for col in ("users_connected", "download_speed", "upload_speed", "latency", "congestion"):
        vals = [float(r[col]) for r in rows if r[col] not in (None, "")]
        if vals:
            metrics[col] = {"min": round(min(vals), 6), "mean": round(statistics.mean(vals), 6),
                            "median": round(statistics.median(vals), 6),
                            "max": round(max(vals), 6)}
    nulls = {col: sum(r[col] is None or not r[col].strip() for r in rows) for col in fields}
    timestamps = [_parsed_timestamp(r["timestamp"]) for r in rows if r["timestamp"]]
    keys = [(r["tower_id"], r["timestamp"]) for r in rows]
    return {"file": source.name, "sha256": hashlib.sha256(source.read_bytes()).hexdigest(),
            "source_url": SOURCE_URL, "rows": len(rows), "columns": fields,
            "unique_tower_ids": sorted({r["tower_id"] for r in rows if r["tower_id"]}),
            "unique_timestamps": len(set(timestamps)),
            "timestamp_min_utc": _time(min(timestamps)), "timestamp_max_utc": _time(max(timestamps)),
            "missing_by_column": nulls, "duplicate_business_keys": len(keys) - len(set(keys)),
            "metric_summary": metrics,
            "weather_counts": dict(sorted(Counter(r["weather"] for r in rows).items()))}


def _write(path: Path, payload: bytes):
    """Не перезаписывать посторонние файлы. Детерминированные результаты можно создавать повторно."""
    path.parent.mkdir(parents=True, exist_ok=True)
    if path.exists():
        if path.read_bytes() != payload:
            raise FileExistsError(f"Нельзя перезаписать отличающиеся данные в {path}; выберите другой каталог.")
        return
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_bytes(payload)
    tmp.replace(path)


def _csv(path: Path, columns: list[str], rows: list[dict], *, malformed_row: bool = False):
    stream = io.StringIO(newline="")
    writer = csv.DictWriter(stream, fieldnames=columns, lineterminator="\n")
    writer.writeheader()
    writer.writerows(rows)
    if malformed_row:
        csv.writer(stream, lineterminator="\n").writerow(["BROKEN_ROW"])
    _write(path, stream.getvalue().encode("utf-8"))


def _gen_data(source: Path, seed: int = SEED):
    profile = source_profile(source)
    rng = random.Random(seed)
    anchor = _parsed_timestamp(profile["timestamp_max_utc"])
    provided_ids = set(profile["unique_tower_ids"])
    cells = list(profile["unique_tower_ids"])
    n = 1
    while len(cells) < 500:
        identifier = f"SYN{n:04d}"
        n += 1
        if identifier not in provided_ids:
            cells.append(identifier)
    infra = []
    for i, cell in enumerate(cells):
        region, city = REGIONS[i % len(REGIONS)]
        infra.append({"cell_id": cell, "region": region, "city": city,
                      "technology": "4G" if i % 3 else "5G",
                      "installation_date": f"{2018 + i % 6}-01-15",
                      "equipment_type": ["MACRO", "SMALL_CELL"][i % 2],
                      "vendor": f"Vendor_{'ABC'[i % 3]}",
                      "source_kind": "synthetic_reference"})

    def kpi_row(dim, ts, source_kind="synthetic_extension"):
        users = rng.randint(0, 1000)
        throughput = round(rng.uniform(8, 450 if dim["technology"] == "5G" else 150), 3)
        prb = round(min(100, users / 12 + rng.uniform(0, 12)), 3)
        latency = round(rng.uniform(8, 100) + 0.7 * prb, 3)
        loss = round(rng.uniform(0, min(6, 0.06 * prb + 0.1)), 3)
        return {"cell_id": dim["cell_id"], "timestamp": _time(ts), "technology": dim["technology"],
                "region": dim["region"], "traffic_volume": round(users * rng.uniform(0.01, 0.07), 3),
                "throughput": throughput, "latency": latency, "packet_loss": loss, "prb_utilization": prb,
                "users_connected": users, "upload_speed": round(throughput * rng.uniform(0.1, 0.45), 3),
                "weather": rng.choice(["Clear", "Clear", "Rain", "Snow"]),
                "congestion": int(prb > 85), "source_kind": source_kind}

    synthetic_dims = [row for row in infra if row["cell_id"] not in provided_ids]
    # Около 12 тысяч независимых измерений в дополнение к 3 605 строкам пяти исходных вышек.
    # Не менее 24 измерений для каждой НОВОЙ синтетической ячейки; если в будущем исходник
    # уже содержит не менее 500 вышек и менее 10 тысяч измерений, добавляются отдельные синтетические ячейки.
    while not synthetic_dims or (profile["rows"] + len(synthetic_dims) * 24 < 10000):
        identifier = f"SYN{n:04d}"
        n += 1
        if identifier in provided_ids:
            continue
        dim = dict(infra[-1], cell_id=identifier)
        infra.append(dim)
        synthetic_dims.append(dim)
    kpi = [kpi_row(row, anchor - timedelta(hours=h)) for row in synthetic_dims for h in range(23, -1, -1)]

    event_types = ["LINK_FAILURE", "CONGESTION", "POWER_ALARM", "PACKET_LOSS", "MAINTENANCE"]
    events = []
    for i in range(1, 1201):
        cell = rng.choice(infra)["cell_id"]
        timestamp = anchor - timedelta(hours=rng.randint(0, 24 * 29), minutes=rng.randint(0, 59))
        etype = rng.choice(event_types)
        events.append({"event_id": f"EVT{i:06d}", "cell_id": cell,
                       "event_timestamp": _time(timestamp), "event_type": etype,
                       "severity": rng.choice(["LOW", "MEDIUM", "MEDIUM", "HIGH", "CRITICAL"]),
                       "description": f"Synthetic event: {etype.lower().replace('_', ' ')}",
                       "resolution_status": rng.choice(["OPEN", "IN_PROGRESS", "RESOLVED"]),
                       "source_kind": "synthetic_events"})

    # Отдельный инкремент содержит поздние, повреждённые и конфликтующие записи; исходный CSV не меняется.
    first = synthetic_dims[0]
    used_ids = set(cells)
    new_id = "SYN_LATE_NEW"
    while new_id in used_ids:
        new_id += "_X"
    new_dim = dict(first, cell_id=new_id)
    infra_inc = [
        new_dim,
        dict(first, vendor="Vendor_Updated"),      # Последнее корректное обновление SCD1; старая строка получает DUPLICATE_KEY.
        dict(new_dim, cell_id="BAD_TECH", technology="3G"),
        dict(new_dim, cell_id="BAD_CITY", city=""),
    ]
    kpi_inc = [
        kpi_row(first, anchor - timedelta(days=7), "synthetic_increment"),
        kpi_row(first, anchor + timedelta(hours=1), "synthetic_increment"),
        kpi_row(new_dim, anchor - timedelta(days=2), "synthetic_increment"),
        kpi[0].copy(),                            # Точный повтор ключа из расширения, не исходного KPI.
    ]
    base_bad = kpi_row(first, anchor + timedelta(hours=2), "synthetic_fault")
    for changes in (
        {"cell_id": ""},
        {"timestamp": "not-a-timestamp"},
        {"latency": "-5"},
        {"packet_loss": "105"},
        {"cell_id": "UNKNOWN_CELL"},
        {"region": "NOT_A_REGION"},
        {"throughput": "bad-number"},
        {"traffic_volume": ""},
        {"prb_utilization": "NaN"},
        {"technology": "4G" if first["technology"] == "5G" else "5G"},
    ):
        kpi_inc.append(dict(base_bad, **changes))
    ebase = dict(events[0], cell_id=first["cell_id"], source_kind="synthetic_increment",
                 event_timestamp=_time(anchor + timedelta(hours=2)))
    events_inc = [
        dict(ebase, event_id="EVT_LATE_1", event_timestamp=_time(anchor - timedelta(days=10))),
        dict(ebase, event_id="EVT_NEW_1", cell_id=new_dim["cell_id"]),
        events[0].copy(),
        dict(ebase, event_id="EVT_BAD_SEVERITY", severity="URGENT"),
        dict(ebase, event_id="EVT_BAD_FK", cell_id="UNKNOWN_CELL"),
        dict(ebase, event_id="EVT_BAD_TS", event_timestamp="broken"),
        dict(ebase, event_id="EVT_NULL_DESC", description=None, severity=" medium ", resolution_status="in progress"),
        dict(ebase, event_id="EVT_OFFSET", event_timestamp="2025-01-31T03:00:00+03:00"),
        [],  # JSON корректен по синтаксису, но это не объект события.
    ]
    return profile, infra, kpi, events, infra_inc, kpi_inc, events_inc


def prepare_sources(data_dir: Path, source: Path = DEFAULT_SOURCE, *, incremental=False, seed=SEED) -> dict:
    """Создать файлы с фиксированным seed. Генерация инкремента включается отдельно."""
    profile, infra, kpi, events, infra_inc, kpi_inc, events_inc = _gen_data(source, seed)
    _write(data_dir / "kpi" / "001_provided.csv", source.read_bytes())
    _csv(data_dir / "infrastructure" / "001_reference.csv", INFRA_COLS, infra)
    _csv(data_dir / "kpi" / "002_synthetic_extension.csv", KPI_COLS, kpi)
    _write(data_dir / "events" / "001_events.json", (json.dumps(events, ensure_ascii=False, indent=2) + "\n").encode("utf-8"))
    summary = {"seed": seed, "provided_kpi": profile["rows"], "synthetic_kpi": len(kpi),
               "synthetic_infrastructure": len(infra), "synthetic_events": len(events),
               "batch_total_kpi": profile["rows"] + len(kpi), "original_sha256": profile["sha256"]}
    if incremental:
        _csv(data_dir / "infrastructure" / "002_infrastructure_increment.csv", INFRA_COLS, infra_inc)
        _csv(data_dir / "kpi" / "003_kpi_increment.csv", KPI_COLS, kpi_inc, malformed_row=True)
        lines = [json.dumps(row, ensure_ascii=False) for row in events_inc]
        lines.append('{"malformed_event":')   # Сохраняется как исходный текст в Bronze и карантине.
        _write(data_dir / "events" / "002_events_increment.jsonl", ("\n".join(lines) + "\n").encode("utf-8"))
        summary["incremental_rows"] = {"network_infrastructure": len(infra_inc),
                                       "network_kpi": len(kpi_inc) + 1, "network_events": len(lines)}
    log.info("Подготовлены источники: %s", summary)
    return summary
