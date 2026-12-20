"""Загрузка сетевых KPI из CSV в исходном профиле и профиле примера задания."""
from src.ingestion.common import load_source
from src.participant2_config import Settings


def load_kpi(settings: Settings | None = None) -> dict:
    return load_source("network_kpi", settings)
