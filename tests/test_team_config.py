from dataclasses import replace
from datetime import timezone

import pytest

from src.quality.checks import catalog,schema_contract
from src.team_config import TeamSettings,quality_reference,airflow_run_key


def test_catalog_complete_and_profile_aware():
    cfg=TeamSettings()
    checks=catalog(cfg)
    assert len(checks)==15 and len({x.name for x in checks})==15
    assert {"schema","completeness","uniqueness","ranges","referential_integrity","freshness"} <= {c.category for c in checks}
    cols={(x["table_name"],x["column_name"]):x for x in schema_contract() if x["schema_name"]=="silver"}
    assert cols["network_kpi","packet_loss"]["is_nullable"]=="YES"
    assert cols["network_kpi","throughput"]["is_nullable"]=="NO"
    assert cols["network_kpi","timestamp"]["data_type"]=="timestamp with time zone"


def test_freshness_historical_interval_and_override():
    cfg=replace(TeamSettings(),freshness_mode="dataset",expected_as_of="2025-01-31T00:00:00Z")
    assert quality_reference(cfg).isoformat()=="2025-01-31T00:00:00+00:00"
    current=replace(cfg,freshness_mode="interval")
    assert quality_reference(current,interval_end="2025-01-31T03:00:00+03:00").isoformat()=="2025-01-31T00:00:00+00:00"
    assert quality_reference(current,override="2025-01-20").tzinfo==timezone.utc
    with pytest.raises(ValueError): quality_reference(current)


def test_airflow_key_is_safe_deterministic():
    key=airflow_run_key("telecom_pipeline","manual__'invalid")
    assert key.startswith("airflow_") and len(key)==72
    assert key[8:].isalnum() and "'" not in key
    assert key==airflow_run_key("telecom_pipeline","manual__'invalid")
    assert key!=airflow_run_key("telecom_pipeline","another")


def test_invalid_thresholds_fail_fast():
    with pytest.raises(ValueError): replace(TeamSettings(),min_events=-1)
    with pytest.raises(ValueError): replace(TeamSettings(),freshness_mode="wall_clock_magic")
