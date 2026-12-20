"""Загрузка событий сети из JSON-массивов или инкрементальных JSON Lines (JSONL/NDJSON)."""
from src.ingestion.common import load_source
from src.participant2_config import Settings


def load_events(settings: Settings | None = None) -> dict:
    return load_source("network_events", settings)
