import hashlib
import json

import pytest

from src.ingestion.common import parse_csv, parse_json, read_source_file
from src.ingestion.sample_data import DEFAULT_SOURCE, prepare_sources, source_profile


def test_csv_official_schema():
    header = "timestamp,tower_id,users_connected,download_speed,upload_speed,latency,weather,congestion"
    profile, rows = parse_csv(header + "\n2025-01-01 00:00:00,1,12,25.4,2.5,18,Clear,0\n", "network_kpi")
    assert profile == "provided"
    assert rows[0].number == 1
    assert rows[0].error is None
    assert rows[0].payload["tower_id"] == "1"


def test_csv_header_and_row_errors():
    profile, rows = parse_csv("cell_id,region\nC1,Central,extra\n", "network_infrastructure")
    assert profile == "spec"
    assert "SCHEMA_MISSING_COLUMNS" in rows[0].error
    assert "SCHEMA_ROW_WIDTH" in rows[0].error
    assert rows[0].payload["_raw_fields"][-1] == "extra"
    with pytest.raises(ValueError, match="duplicate column"):
        parse_csv("cell_id,CELL_ID\nX,X\n", "network_infrastructure")
    with pytest.raises(ValueError, match="Пустой CSV"):
        parse_csv("", "network_infrastructure")


def test_json_lines_quarantine_payload():
    event = {"event_id":"E1", "cell_id":"C1", "event_timestamp":"2025-01-01T00:00:00Z",
             "event_type":"ALARM", "severity":"LOW", "description":None, "resolution_status":"OPEN"}
    profile, rows = parse_json(json.dumps(event) + '\n{"broken":\n[]\n', ".jsonl")
    assert profile == "spec"
    assert len(rows) == 3 and rows[0].error is None
    assert rows[1].error.startswith("MALFORMED_JSON:")
    assert rows[1].payload["_raw"] == '{"broken":'
    assert rows[2].error == "JSON_OBJECT_REQUIRED"


def test_json_document_schema_and_duplicate_keys():
    _, rows = parse_json('[{"event_id":"E1"}]', ".json")
    assert rows[0].error.startswith("SCHEMA_MISSING_COLUMNS:")
    _, rows = parse_json('{"event_id":"E1","EVENT_ID":"E2"}', ".json")
    assert "Повторяющийся ключ JSON" in rows[0].error
    _, rows = parse_json('{"event_id":"E1","severity":NaN}', ".json")
    assert "Недопустимая числовая константа JSON" in rows[0].error


def test_unrepresentable_characters_are_quarantinable(tmp_path):
    path = tmp_path / "event.jsonl"
    path.write_text('{"event_id":"E1","description":"\\u0000"}\n', encoding="utf-8")
    _, _, _, rows = read_source_file(path, "network_events", 10240)
    assert "UNREPRESENTABLE_CHAR" in rows[0].error
    assert "\\u0000" in rows[0].payload["_escaped_json"]
    assert "\x00" not in json.dumps(rows[0].payload)


def test_file_limit(tmp_path):
    path = tmp_path / "test.csv"
    path.write_text("cell_id,region\nC1,X\n", encoding="utf-8")
    with pytest.raises(ValueError, match="byte limit"):
        read_source_file(path, "network_infrastructure", 8)


def test_original_profile_and_repeatable_generation(tmp_path):
    original_sha = hashlib.sha256(DEFAULT_SOURCE.read_bytes()).hexdigest()
    profile = source_profile()
    assert original_sha == profile["sha256"] == "fbcda0dafb37188791ed5c2aebea5dbbf1be3b33c4083b1a2969790140f13b01"
    assert profile["rows"] == 3605
    assert len(profile["unique_tower_ids"]) == 5
    assert profile["duplicate_business_keys"] == 0
    assert sum(profile["missing_by_column"].values()) == 0

    a = prepare_sources(tmp_path, incremental=True)
    hashes = {p.relative_to(tmp_path): hashlib.sha256(p.read_bytes()).hexdigest()
              for p in tmp_path.rglob("*") if p.is_file()}
    b = prepare_sources(tmp_path, incremental=True)
    assert a == b
    assert a["batch_total_kpi"] == 15485
    assert a["synthetic_infrastructure"] == 500
    assert a["synthetic_events"] == 1200
    assert hashes == {p.relative_to(tmp_path): hashlib.sha256(p.read_bytes()).hexdigest()
                      for p in tmp_path.rglob("*") if p.is_file()}
    assert (tmp_path / "kpi/001_provided.csv").read_bytes() == DEFAULT_SOURCE.read_bytes()
    with (tmp_path / "kpi/002_synthetic_extension.csv").open("a", encoding="utf-8") as handle:
        handle.write("UNRELATED")
    with pytest.raises(FileExistsError, match="Нельзя перезаписать"):
        prepare_sources(tmp_path, incremental=True)
