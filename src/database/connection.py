"""Подключение к PostgreSQL и повторяемое создание схемы хранилища."""
from pathlib import Path

import psycopg

from src.participant2_config import Settings

DDL = Path(__file__).with_name("schema.sql")


def connect(settings: Settings | None = None, *, autocommit: bool = False):
    cfg = settings or Settings()
    return psycopg.connect(cfg.dsn, autocommit=autocommit, connect_timeout=10, options="-c timezone=UTC")


def init_warehouse(settings: Settings | None = None) -> None:
    with connect(settings) as conn:
        conn.execute(DDL.read_text(encoding="utf-8"))
