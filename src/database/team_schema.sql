-- Дополнительные объекты: аудит качества и аналитические витрины Gold. Bronze и Silver не меняются.
CREATE SCHEMA IF NOT EXISTS quality;
CREATE SCHEMA IF NOT EXISTS gold;

CREATE TABLE IF NOT EXISTS quality.pipeline_runs (
    pipeline_run_id TEXT PRIMARY KEY,
    silver_run_id UUID NOT NULL REFERENCES etl.silver_builds(run_id),
    reference_dttm TIMESTAMPTZ NOT NULL,
    started_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    finished_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    status TEXT NOT NULL CHECK (status IN ('PASSED','FAILED')),
    check_count INTEGER NOT NULL CHECK (check_count > 0),
    critical_failed INTEGER NOT NULL CHECK (critical_failed >= 0),
    warning_failed INTEGER NOT NULL CHECK (warning_failed >= 0)
);
CREATE INDEX IF NOT EXISTS pipeline_runs_silver_idx ON quality.pipeline_runs(silver_run_id);

CREATE TABLE IF NOT EXISTS quality.data_quality_results (
    pipeline_run_id TEXT NOT NULL REFERENCES quality.pipeline_runs(pipeline_run_id),
    check_name TEXT NOT NULL,
    category TEXT NOT NULL,
    severity TEXT NOT NULL CHECK (severity IN ('ERROR','WARN')),
    passed BOOLEAN NOT NULL,
    observed DOUBLE PRECISION,
    expectation TEXT NOT NULL,
    detail TEXT NOT NULL,
    checked_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (pipeline_run_id, check_name)
);
CREATE INDEX IF NOT EXISTS quality_results_failed_idx ON quality.data_quality_results(pipeline_run_id, severity, passed);
CREATE TABLE IF NOT EXISTS quality.task_events (
    pipeline_run_id TEXT NOT NULL,
    dag_id TEXT NOT NULL,
    task_id TEXT NOT NULL,
    try_number INTEGER NOT NULL,
    event TEXT NOT NULL CHECK (event IN ('FAILURE','RETRY')),
    error_type TEXT NOT NULL,
    event_dttm TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (pipeline_run_id, dag_id, task_id, try_number, event)
);

CREATE TABLE IF NOT EXISTS gold.cell_kpi_hourly (
    cell_id TEXT NOT NULL,
    hour_start TIMESTAMPTZ NOT NULL,
    region TEXT NOT NULL,
    technology TEXT NOT NULL CHECK (technology IN ('4G','5G')),
    measurement_count BIGINT NOT NULL CHECK (measurement_count > 0),
    avg_throughput DOUBLE PRECISION NOT NULL,
    avg_latency DOUBLE PRECISION NOT NULL,
    p95_latency DOUBLE PRECISION NOT NULL,
    total_traffic_volume DOUBLE PRECISION,
    traffic_observed BIGINT NOT NULL,
    avg_packet_loss DOUBLE PRECISION,
    packet_loss_observed BIGINT NOT NULL,
    avg_prb_utilization DOUBLE PRECISION,
    prb_observed BIGINT NOT NULL,
    peak_users_connected BIGINT,
    congestion_observed BIGINT NOT NULL,
    congested_rows BIGINT NOT NULL,
    congestion_rate DOUBLE PRECISION CHECK (congestion_rate BETWEEN 0 AND 1),
    provided_rows BIGINT NOT NULL,
    synthetic_rows BIGINT NOT NULL,
    synthetic_metadata_rows BIGINT NOT NULL,
    late_rows BIGINT NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (cell_id, hour_start)
);

CREATE TABLE IF NOT EXISTS gold.regional_kpi_daily (
    region TEXT NOT NULL,
    technology TEXT NOT NULL CHECK (technology IN ('4G','5G')),
    day_start DATE NOT NULL,
    cell_count BIGINT NOT NULL CHECK (cell_count > 0),
    measurement_count BIGINT NOT NULL CHECK (measurement_count > 0),
    avg_throughput DOUBLE PRECISION NOT NULL,
    avg_latency DOUBLE PRECISION NOT NULL,
    p95_latency DOUBLE PRECISION NOT NULL,
    total_traffic_volume DOUBLE PRECISION,
    traffic_observed BIGINT NOT NULL,
    avg_packet_loss DOUBLE PRECISION,
    packet_loss_observed BIGINT NOT NULL,
    avg_prb_utilization DOUBLE PRECISION,
    prb_observed BIGINT NOT NULL,
    peak_users_connected BIGINT,
    congestion_observed BIGINT NOT NULL,
    congested_rows BIGINT NOT NULL,
    congestion_rate DOUBLE PRECISION CHECK (congestion_rate BETWEEN 0 AND 1),
    provided_rows BIGINT NOT NULL,
    synthetic_rows BIGINT NOT NULL,
    synthetic_metadata_rows BIGINT NOT NULL,
    late_rows BIGINT NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (region, technology, day_start)
);
CREATE INDEX IF NOT EXISTS regional_kpi_day_idx ON gold.regional_kpi_daily(day_start);
CREATE INDEX IF NOT EXISTS cell_kpi_hour_idx ON gold.cell_kpi_hourly(hour_start);

CREATE TABLE IF NOT EXISTS gold.incidents_daily (
    day_start DATE NOT NULL,
    region TEXT NOT NULL,
    technology TEXT NOT NULL CHECK (technology IN ('4G','5G')),
    severity TEXT NOT NULL CHECK (severity IN ('LOW','MEDIUM','HIGH','CRITICAL')),
    resolution_status TEXT NOT NULL CHECK (resolution_status IN ('OPEN','IN_PROGRESS','RESOLVED')),
    event_count BIGINT NOT NULL CHECK (event_count > 0),
    affected_cells BIGINT NOT NULL,
    synthetic_events BIGINT NOT NULL,
    late_events BIGINT NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (day_start, region, technology, severity, resolution_status)
);
CREATE INDEX IF NOT EXISTS incidents_region_idx ON gold.incidents_daily(region,day_start);

CREATE TABLE IF NOT EXISTS etl.gold_builds (
    build_id UUID PRIMARY KEY,
    pipeline_run_id TEXT NOT NULL REFERENCES quality.pipeline_runs(pipeline_run_id),
    silver_run_id UUID NOT NULL REFERENCES etl.silver_builds(run_id),
    finished_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    result JSONB NOT NULL
);
