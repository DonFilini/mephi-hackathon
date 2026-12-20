"""Строгое чтение CSV/JSON в UTF-8 и транзакционная загрузка Bronze с ключом по содержимому."""

from __future__ import annotations

import csv
import hashlib
import io
import json
import logging
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Iterable

from psycopg import sql
from psycopg.types.json import Jsonb

from src.database.connection import connect
from src.participant2_config import Settings

log = logging.getLogger(__name__)

KPI_PROVIDED = {
    "timestamp", "tower_id", "users_connected", "download_speed", "upload_speed",
    "latency", "weather", "congestion",
}
KPI_SPEC = {
    "cell_id", "timestamp", "technology", "region",
    "traffic_volume", "throughput", "latency", "packet_loss", "prb_utilization",
}
INFRA_FIELDS = {"cell_id", "region", "city", "technology", "installation_date", "equipment_type", "vendor"}
EVENT_FIELDS = {"event_id", "cell_id", "event_timestamp", "event_type", "severity", "description", "resolution_status"}
SUBDIR = {
    "network_kpi": "kpi",
    "network_events": "events",
    "network_infrastructure": "infrastructure",
}
EXTENSIONS = {"network_kpi": {".csv"}, "network_infrastructure": {".csv"},
              "network_events": {".json", ".jsonl", ".ndjson"}}


@dataclass
class RawRow:
    number: int
    payload: dict[str, Any]
    error: str | None = None


def _clean_header(names: Iterable[str]) -> list[str]:
    return [name.strip().lower() for name in names]


def _csv_profile(dataset: str, fields: set[str]) -> tuple[str, set[str]]:
    if dataset == "network_kpi":
        if "tower_id" in fields or ("cell_id" not in fields and "download_speed" in fields):
            return "provided", KPI_PROVIDED
        return "spec", KPI_SPEC
    return "spec", INFRA_FIELDS


def parse_csv(data: str, dataset: str) -> tuple[str, list[RawRow]]:
    reader = csv.reader(io.StringIO(data, newline=""), strict=True)
    try:
        original = next(reader)
    except StopIteration:
        raise ValueError("Пустой CSV: требуется строка заголовка") from None
    headers = _clean_header(original)
    if not headers or any(not x for x in headers) or len(set(headers)) != len(headers):
        raise ValueError("Некорректный заголовок CSV: пустые или повторяющиеся имена столбцов")
    profile, required = _csv_profile(dataset, set(headers))
    missing = sorted(required - set(headers))
    header_error = "SCHEMA_MISSING_COLUMNS:" + ",".join(missing) if missing else None
    out = []
    for number, fields in enumerate(reader, start=1):
        payload = dict(zip(headers, fields))
        errors = [header_error] if header_error else []
        if len(fields) != len(headers):
            payload["_raw_fields"] = fields
            errors.append(f"SCHEMA_ROW_WIDTH:expected={len(headers)},actual={len(fields)}")
        out.append(RawRow(number, payload, ";".join(errors) or None))
    return profile, out


def _invalid_constant(value: str):
    raise ValueError(f"Недопустимая числовая константа JSON: {value}")


def _unique_pairs(pairs):
    result = {}
    for key, value in pairs:
        normalized = key.strip().lower()
        if normalized in result:
            raise ValueError("Повторяющийся ключ JSON: " + normalized)
        result[normalized] = value
    return result


def _json_value(data: str):
    return json.loads(data, parse_constant=_invalid_constant, object_pairs_hook=_unique_pairs)


def _json_row(number: int, value: Any) -> RawRow:
    if not isinstance(value, dict):
        return RawRow(number, {"_raw": value}, "JSON_OBJECT_REQUIRED")
    missing = EVENT_FIELDS - value.keys()
    error = "SCHEMA_MISSING_COLUMNS:" + ",".join(sorted(missing)) if missing else None
    # Основные значения строки должны быть скалярными; исходный объект сохраняется для разбора.
    complex_fields = sorted(k for k in EVENT_FIELDS if isinstance(value.get(k), (dict, list)))
    if complex_fields:
        error = ";".join(filter(None, [error, "SCHEMA_NON_SCALAR:" + ",".join(complex_fields)]))
    return RawRow(number, value, error)


def parse_json(data: str, suffix: str) -> tuple[str, list[RawRow]]:
    if suffix in {".jsonl", ".ndjson"}:
        out = []
        for number, line in enumerate(data.splitlines(), start=1):
            # Каждая непустая физическая строка — отдельная запись; номера строк сохраняются.
            if not line.strip():
                continue
            try:
                out.append(_json_row(number, _json_value(line)))
            except (json.JSONDecodeError, ValueError) as exc:
                out.append(RawRow(number, {"_raw": line}, f"MALFORMED_JSON:{exc}"))
        return "spec", out
    try:
        parsed = _json_value(data)
    except (json.JSONDecodeError, ValueError) as exc:
        # Синтаксис повреждённого массива нельзя надёжно восстановить; сохраняем весь
        # документ одной строкой карантина, а не теряем его без сообщения.
        return "spec", [RawRow(1, {"_raw": data}, f"MALFORMED_JSON_DOCUMENT:{exc}")]
    values = parsed if isinstance(parsed, list) else [parsed]
    return "spec", [_json_row(i, value) for i, value in enumerate(values, 1)]


def _unrepresentable(value: Any) -> bool:
    # PostgreSQL JSONB не сохраняет нулевые символы и непарные суррогаты Unicode.
    if isinstance(value, str):
        return any(ord(c) == 0 or 0xD800 <= ord(c) <= 0xDFFF for c in value)
    if isinstance(value, dict):
        return any(_unrepresentable(k) or _unrepresentable(v) for k, v in value.items())
    if isinstance(value, list):
        return any(_unrepresentable(v) for v in value)
    return False


def read_source_file(path: Path, dataset: str, max_bytes: int) -> tuple[str, str, int, list[RawRow]]:
    if path.stat().st_size > max_bytes:
        raise ValueError(f"Файл превышает настроенный предел размера: {path.name}")
    binary = path.read_bytes()
    if len(binary) > max_bytes:
        raise ValueError(f"Файл превышает настроенный предел размера: {path.name}")
    digest = hashlib.sha256(binary).hexdigest()
    text = binary.decode("utf-8-sig")
    if path.suffix.lower() == ".csv":
        profile, records = parse_csv(text, dataset)
    else:
        profile, records = parse_json(text, path.suffix.lower())
    for record in records:
        if _unrepresentable(record.payload):
            # Сохраняем экранированное представление и исходные координаты неизменяемого файла и строки.
            record.payload = {"_escaped_json": json.dumps(record.payload, ensure_ascii=True)}
            record.error = ";".join(filter(None, [record.error, "UNREPRESENTABLE_CHAR"]))
    return digest, profile, len(binary), records


def _bronze_table(dataset: str):
    if dataset not in SUBDIR:
        raise ValueError(f"Неподдерживаемый набор данных: {dataset}")
    return sql.Identifier("bronze", dataset)


def load_source(dataset: str, settings: Settings | None = None) -> dict:
    """Читать файлы по порядку и фиксировать каждый файл вместе со строкой реестра.

Уникальный ключ реестра (dataset, SHA256) обеспечивает повторы, переименование и
параллельные запуски. Новые файлы со старыми временами событий не отбрасываются.
Исходные файлы следует публиковать атомарно.
    """
    cfg = settings or Settings()
    table = _bronze_table(dataset)
    folder = cfg.data_dir / SUBDIR[dataset]
    files = sorted(p for p in folder.rglob("*") if p.is_file() and p.suffix.lower() in EXTENSIONS[dataset])
    if not files:
        raise FileNotFoundError(f"В каталоге {folder} нет подходящих файлов набора {dataset}")
    inserted_files = skipped_files = inserted_rows = 0
    results = []
    for path in files:
        source_file = path.relative_to(cfg.data_dir).as_posix()
        try:
            digest, profile, size_bytes, rows = read_source_file(path, dataset, cfg.max_file_bytes)
            with connect(cfg) as conn:
                ledger = conn.execute(
                    """
                    INSERT INTO bronze.loaded_files(dataset,file_sha256,source_file,profile,size_bytes,row_count)
                    VALUES (%s,%s,%s,%s,%s,%s)
                    ON CONFLICT (dataset,file_sha256) DO NOTHING
                    RETURNING file_seq
                    """, (dataset, digest, source_file, profile, size_bytes, len(rows))
                ).fetchone()
                if ledger:
                    with conn.cursor().copy(
                        sql.SQL("COPY {} (file_sha256,row_number,raw_payload,parse_error) FROM STDIN").format(table)
                    ) as copy:
                        for row in rows:
                            copy.write_row((digest, row.number, Jsonb(row.payload), row.error))
                    inserted_files += 1
                    inserted_rows += len(rows)
                    state = "loaded"
                else:
                    skipped_files += 1
                    state = "skipped_same_content"
            results.append({"file": source_file, "sha256": digest, "rows": len(rows), "state": state})
            log.info("bronze: набор=%s файл=%s состояние=%s строк=%d", dataset, source_file, state, len(rows))
        except Exception:
            log.exception("Загрузка Bronze откачена: набор=%s файл=%s", dataset, source_file)
            raise
    return {"dataset": dataset, "inserted_files": inserted_files, "skipped_files": skipped_files,
            "inserted_rows": inserted_rows, "files": results}
