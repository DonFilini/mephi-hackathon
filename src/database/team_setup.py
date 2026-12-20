from pathlib import Path

from src.database.connection import DDL, connect
from src.team_config import TeamSettings


def init_project(settings=None):
    cfg = settings or TeamSettings()
    with connect(cfg) as conn:
        conn.execute(DDL.read_text(encoding="utf-8"))
        conn.execute(Path(__file__).with_name("team_schema.sql").read_text(encoding="utf-8"))
    return {"schemas": ["bronze", "silver", "quarantine", "etl", "quality", "gold"]}
