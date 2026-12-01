-- Schemas, the OLTP source table, staging, and operational tables.
-- Runs automatically when the Postgres container starts for the first time.

CREATE SCHEMA IF NOT EXISTS oltp;
CREATE SCHEMA IF NOT EXISTS staging;
CREATE SCHEMA IF NOT EXISTS dw;
CREATE SCHEMA IF NOT EXISTS ops;

-- OLTP: the station registry, one row per monitoring station, updated in place.
CREATE TABLE IF NOT EXISTS oltp.stations (
    station_id        BIGINT PRIMARY KEY,
    name              TEXT NOT NULL,
    locality          TEXT,
    provider          TEXT,
    owner             TEXT,
    latitude          DOUBLE PRECISION NOT NULL,
    longitude         DOUBLE PRECISION NOT NULL,
    is_monitor        BOOLEAN,
    sensors           JSONB NOT NULL DEFAULT '{}'::jsonb,
    first_reading_utc TIMESTAMPTZ,
    last_reading_utc  TIMESTAMPTZ,
    updated_at        TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Staging: landing zone for the hourly fact before it is merged into the warehouse.
CREATE TABLE IF NOT EXISTS staging.fact_air_quality_hourly (
    station_id        BIGINT,
    observed_at_utc   TIMESTAMPTZ,
    local_date        DATE,
    hour_local        SMALLINT,
    pm25              DOUBLE PRECISION,
    pm10              DOUBLE PRECISION,
    no2               DOUBLE PRECISION,
    so2               DOUBLE PRECISION,
    o3                DOUBLE PRECISION,
    co                DOUBLE PRECISION,
    temperature_c     DOUBLE PRECISION,
    humidity_pct      DOUBLE PRECISION,
    wind_speed_ms     DOUBLE PRECISION,
    wind_direction_deg DOUBLE PRECISION,
    precipitation_mm  DOUBLE PRECISION,
    pressure_hpa      DOUBLE PRECISION,
    aqi_pm25          INTEGER
);

-- Ops: run history, data quality results, ingestion watermarks.
CREATE TABLE IF NOT EXISTS ops.pipeline_run_log (
    run_id         BIGSERIAL PRIMARY KEY,
    task           TEXT NOT NULL,
    status         TEXT NOT NULL DEFAULT 'running',
    started_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    finished_at    TIMESTAMPTZ,
    duration_sec   DOUBLE PRECISION,
    rows_processed BIGINT,
    error_message  TEXT
);

CREATE TABLE IF NOT EXISTS ops.dq_results (
    id             BIGSERIAL PRIMARY KEY,
    checked_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    layer          TEXT NOT NULL,
    check_name     TEXT NOT NULL,
    severity       TEXT NOT NULL,
    passed         BOOLEAN NOT NULL,
    observed_value DOUBLE PRECISION,
    threshold      TEXT
);

CREATE TABLE IF NOT EXISTS ops.ingest_watermark (
    source     TEXT NOT NULL,
    key        TEXT NOT NULL,
    watermark  TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (source, key)
);
