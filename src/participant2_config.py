"""Настройки загрузки и обработки; при импорте нет сетевых вызовов и секретов."""
from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]


@dataclass(frozen=True)
class Settings:
    data_dir: Path = field(default_factory=lambda: Path(os.getenv("TELECOM_DATA_DIR", str(PROJECT_ROOT / "data" / "raw"))))
    report_dir: Path = field(default_factory=lambda: Path(os.getenv("TELECOM_REPORT_DIR", str(PROJECT_ROOT / "reports" / "participant2"))))
    dsn: str = field(default_factory=lambda: os.getenv(
        "TELECOM_DSN", "postgresql://telecom:telecom_dev_only@127.0.0.1:55432/telecom"
    ))
    spark_master: str = field(default_factory=lambda: os.getenv("TELECOM_SPARK_MASTER", "local[2]"))
    late_grace_hours: int = field(default_factory=lambda: int(os.getenv("TELECOM_LATE_GRACE_HOURS", "24")))
    max_bronze_rows: int = field(default_factory=lambda: int(os.getenv("TELECOM_MAX_BRONZE_ROWS", "250000")))
    max_file_bytes: int = field(default_factory=lambda: int(os.getenv("TELECOM_MAX_FILE_BYTES", str(100 * 1024 * 1024))))

    def __post_init__(self):
        if not 0 <= self.late_grace_hours <= 8760:
            raise ValueError("TELECOM_LATE_GRACE_HOURS должен быть в диапазоне от 0 до 8760")
        if self.max_bronze_rows <= 0 or self.max_file_bytes <= 0:
            raise ValueError("Ограничения памяти должны быть положительными")
