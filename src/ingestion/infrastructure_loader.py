"""Загрузка справочника инфраструктуры сети из CSV."""
from src.ingestion.common import load_source
from src.participant2_config import Settings


def load_infrastructure(settings: Settings | None = None) -> dict:
    return load_source("network_infrastructure", settings)
