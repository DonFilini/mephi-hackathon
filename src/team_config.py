"""Общие настройки конвейера. Предоставленные данные относятся к январю 2025 года."""
from __future__ import annotations

import os
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path

from src.participant2_config import PROJECT_ROOT, Settings

# Та же блокировка, что у сборщика Silver; она упорядочивает последующие снимки данных.
WAREHOUSE_LOCK = 19510602


@dataclass(frozen=True)
class TeamSettings(Settings):
    report_dir: Path = field(default_factory=lambda: Path(os.getenv("TELECOM_REPORT_DIR", str(PROJECT_ROOT / "reports" / "team"))))
    freshness_mode: str = field(default_factory=lambda: os.getenv("TELECOM_FRESHNESS_MODE", "dataset"))
    expected_as_of: str = field(default_factory=lambda: os.getenv("TELECOM_EXPECTED_AS_OF", "2025-01-31T00:00:00Z"))
    max_staleness_hours: int = field(default_factory=lambda: int(os.getenv("TELECOM_MAX_STALENESS_HOURS", "24")))
    max_future_hours: int = field(default_factory=lambda: int(os.getenv("TELECOM_MAX_FUTURE_HOURS", "48")))
    min_kpi: int = field(default_factory=lambda: int(os.getenv("TELECOM_MIN_KPI", "10000")))
    min_events: int = field(default_factory=lambda: int(os.getenv("TELECOM_MIN_EVENTS", "1000")))
    min_infrastructure: int = field(default_factory=lambda: int(os.getenv("TELECOM_MIN_INFRASTRUCTURE", "500")))
    max_quarantine_pct: float = field(default_factory=lambda: float(os.getenv("TELECOM_MAX_QUARANTINE_PCT", "2.0")))

    def __post_init__(self):
        super().__post_init__()
        if self.freshness_mode not in {"dataset", "interval"}:
            raise ValueError("TELECOM_FRESHNESS_MODE должен быть dataset или interval")
        if min(self.max_staleness_hours, self.max_future_hours, self.min_kpi,
               self.min_events, self.min_infrastructure) < 0 or not 0 <= self.max_quarantine_pct <= 100:
            raise ValueError("Некорректные пороговые значения проверок качества")


def as_utc(value):
    if isinstance(value, str):
        value = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc)


def quality_reference(cfg: TeamSettings, interval_end=None, override=None):
    if override:
        return as_utc(override)
    if cfg.freshness_mode == "interval":
        if interval_end is None:
            raise ValueError("Для режима interval требуется --as-of или Airflow data_interval_end")
        return as_utc(interval_end)
    return as_utc(cfg.expected_as_of)


def airflow_run_key(dag_id, run_id):
    """Детерминированный идентификатор для SQL-шаблона; исходный run_id DAG хранится в Airflow."""
    import hashlib
    return "airflow_" + hashlib.sha256(f"{dag_id}|{run_id}".encode("utf-8")).hexdigest()
