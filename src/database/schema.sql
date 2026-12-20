-- Загрузка и очистка: PostgreSQL 16, raw/bronze -> cleaned/silver + карантин.
-- Здесь нет DROP/TRUNCATE и объектов слоя Gold или формального аудита качества.
CREATE SCHEMA IF NOT EXISTS bronze;
CREATE SCHEMA IF NOT EXISTS silver;
CREATE SCHEMA IF NOT EXISTS quarantine;
CREATE SCHEMA IF NOT EXISTS etl;

CREATE TABLE IF NOT EXISTS bronze.loaded_files (
    file_seq BIGINT GENERATED ALWAYS AS IDENTITY UNIQUE,
    dataset TEXT NOT NULL CHECK (dataset IN ('network_kpi','network_events','network_infrastructure')),
    file_sha256 TEXT NOT NULL CHECK (length(file_sha256) = 64),
    source_file TEXT NOT NULL,
    profile TEXT NOT NULL,
    size_bytes BIGINT NOT NULL CHECK (size_bytes >= 0),
    row_count BIGINT NOT NULL CHECK (row_count >= 0),
    load_dttm TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY(dataset, file_sha256)
);

-- Bronze хранит запись для каждой исходной строки, включая ошибочные и повторные.
CREATE TABLE IF NOT EXISTS bronze.network_kpi (
    file_sha256 TEXT NOT NULL CHECK (length(file_sha256) = 64),
    row_number BIGINT NOT NULL CHECK (row_number > 0),
    raw_payload JSONB NOT NULL,
    parse_error TEXT,
    PRIMARY KEY(file_sha256, row_number)
);
CREATE TABLE IF NOT EXISTS bronze.network_events (LIKE bronze.network_kpi INCLUDING ALL);
CREATE TABLE IF NOT EXISTS bronze.network_infrastructure (LIKE bronze.network_kpi INCLUDING ALL);

CREATE TABLE IF NOT EXISTS silver.network_infrastructure (
    cell_id TEXT PRIMARY KEY CHECK (btrim(cell_id) <> ''),
    region TEXT NOT NULL CHECK (btrim(region) <> ''),
    city TEXT NOT NULL CHECK (btrim(city) <> ''),
    technology TEXT NOT NULL CHECK (technology IN ('4G','5G')),
    installation_date DATE NOT NULL,
    equipment_type TEXT NOT NULL CHECK (btrim(equipment_type) <> ''),
    vendor TEXT NOT NULL CHECK (btrim(vendor) <> ''),
    source_kind TEXT NOT NULL,
    source_file TEXT NOT NULL,
    file_sha256 TEXT NOT NULL CHECK (length(file_sha256) = 64),
    row_number BIGINT NOT NULL,
    load_dttm TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);

CREATE TABLE IF NOT EXISTS silver.network_kpi (
    cell_id TEXT NOT NULL REFERENCES silver.network_infrastructure(cell_id),
    "timestamp" TIMESTAMPTZ NOT NULL,
    technology TEXT NOT NULL CHECK (technology IN ('4G','5G')),
    region TEXT NOT NULL,
    traffic_volume DOUBLE PRECISION CHECK (traffic_volume BETWEEN 0 AND 1000000000),
    throughput DOUBLE PRECISION NOT NULL CHECK (throughput BETWEEN 0 AND 1000000),
    latency DOUBLE PRECISION NOT NULL CHECK (latency BETWEEN 0 AND 600000),
    packet_loss DOUBLE PRECISION CHECK (packet_loss BETWEEN 0 AND 100),
    prb_utilization DOUBLE PRECISION CHECK (prb_utilization BETWEEN 0 AND 100),
    users_connected BIGINT CHECK (users_connected BETWEEN 0 AND 1000000000),
    download_speed DOUBLE PRECISION CHECK (download_speed BETWEEN 0 AND 1000000),
    upload_speed DOUBLE PRECISION CHECK (upload_speed BETWEEN 0 AND 1000000),
    weather TEXT NOT NULL,
    congestion SMALLINT CHECK (congestion IN (0,1)),
    kpi_profile TEXT NOT NULL CHECK (kpi_profile IN ('provided','spec')),
    source_kind TEXT NOT NULL,
    metadata_source_kind TEXT NOT NULL,
    is_late BOOLEAN NOT NULL,
    source_file TEXT NOT NULL,
    file_sha256 TEXT NOT NULL CHECK (length(file_sha256) = 64),
    row_number BIGINT NOT NULL,
    load_dttm TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY(cell_id, "timestamp"),
    CHECK (
      (kpi_profile = 'provided' AND users_connected IS NOT NULL AND download_speed IS NOT NULL
                                AND upload_speed IS NOT NULL AND congestion IS NOT NULL)
      OR
      (kpi_profile = 'spec' AND traffic_volume IS NOT NULL AND packet_loss IS NOT NULL AND prb_utilization IS NOT NULL)
    )
);

CREATE TABLE IF NOT EXISTS silver.network_events (
    event_id TEXT PRIMARY KEY CHECK (btrim(event_id) <> ''),
    cell_id TEXT NOT NULL REFERENCES silver.network_infrastructure(cell_id),
    event_timestamp TIMESTAMPTZ NOT NULL,
    event_type TEXT NOT NULL CHECK (btrim(event_type) <> ''),
    severity TEXT NOT NULL CHECK (severity IN ('LOW','MEDIUM','HIGH','CRITICAL')),
    description TEXT NOT NULL,
    resolution_status TEXT NOT NULL CHECK (resolution_status IN ('OPEN','IN_PROGRESS','RESOLVED')),
    region TEXT NOT NULL,
    technology TEXT NOT NULL CHECK (technology IN ('4G','5G')),
    source_kind TEXT NOT NULL,
    metadata_source_kind TEXT NOT NULL,
    is_late BOOLEAN NOT NULL,
    source_file TEXT NOT NULL,
    file_sha256 TEXT NOT NULL CHECK (length(file_sha256) = 64),
    row_number BIGINT NOT NULL,
    load_dttm TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);

CREATE INDEX IF NOT EXISTS network_kpi_timestamp_idx ON silver.network_kpi("timestamp");
CREATE INDEX IF NOT EXISTS network_kpi_region_tech_idx ON silver.network_kpi(region, technology);
CREATE INDEX IF NOT EXISTS network_events_cell_ts_idx ON silver.network_events(cell_id, event_timestamp);
CREATE INDEX IF NOT EXISTS network_events_ts_idx ON silver.network_events(event_timestamp);

-- Quarantine хранит текущий результат обработки каждой отклонённой строки Bronze.
-- Эта таблица отделена от формального аудита качества данных.
CREATE TABLE IF NOT EXISTS quarantine.records (
    dataset TEXT NOT NULL CHECK (dataset IN ('network_kpi','network_events','network_infrastructure')),
    file_sha256 TEXT NOT NULL CHECK (length(file_sha256) = 64),
    row_number BIGINT NOT NULL,
    source_file TEXT NOT NULL,
    load_dttm TIMESTAMPTZ NOT NULL,
    raw_payload JSONB NOT NULL,
    parse_error TEXT,
    reason_codes TEXT[] NOT NULL CHECK (cardinality(reason_codes) > 0),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY(dataset, file_sha256, row_number)
);
CREATE INDEX IF NOT EXISTS quarantine_dataset_idx ON quarantine.records(dataset);
CREATE INDEX IF NOT EXISTS quarantine_reasons_idx ON quarantine.records USING gin(reason_codes);

CREATE TABLE IF NOT EXISTS etl.silver_builds (
    run_id UUID PRIMARY KEY,
    started_at TIMESTAMPTZ NOT NULL,
    finished_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    result JSONB NOT NULL
);
