#!/bin/bash
# Serving-warehouse schema + least-privilege roles. Runs once on first container start.
set -euo pipefail

psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" \
     -v etl_pw="$WAREHOUSE_ETL_PASSWORD" -v api_pw="$WAREHOUSE_API_PASSWORD" <<'SQL'
-- Roles: the pipeline may write, the delivery API may only read
CREATE ROLE etl_writer LOGIN PASSWORD :'etl_pw';
CREATE ROLE api_reader LOGIN PASSWORD :'api_pw';

REVOKE ALL ON DATABASE warehouse FROM PUBLIC;
GRANT CONNECT ON DATABASE warehouse TO etl_writer, api_reader;
REVOKE CREATE ON SCHEMA public FROM PUBLIC;

CREATE SCHEMA features   AUTHORIZATION etl_writer;   -- ML-ready aggregates
CREATE SCHEMA governance AUTHORIZATION etl_writer;   -- lineage + data-quality audit

SET ROLE etl_writer;

-- Lineage: which source file entered the lake, when, with which checksum
CREATE TABLE governance.ingestion_log (
    id            BIGSERIAL PRIMARY KEY,
    dataset       TEXT        NOT NULL,
    period        TEXT        NOT NULL,          -- e.g. 2024-01
    source_url    TEXT        NOT NULL,
    object_key    TEXT        NOT NULL,
    size_bytes    BIGINT      NOT NULL,
    sha256        TEXT,
    status        TEXT        NOT NULL,          -- ingested | skipped
    dag_run_id    TEXT,
    ingested_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Data quality: one row per bronze->silver run
CREATE TABLE governance.quality_runs (
    id             BIGSERIAL PRIMARY KEY,
    dataset        TEXT        NOT NULL,
    year           SMALLINT    NOT NULL,
    month          SMALLINT    NOT NULL,
    rows_in        BIGINT      NOT NULL,
    rows_out       BIGINT      NOT NULL,
    rows_rejected  BIGINT      NOT NULL,
    duplicates     BIGINT      NOT NULL,
    reject_reasons JSONB       NOT NULL,
    reject_ratio   DOUBLE PRECISION NOT NULL,
    passed         BOOLEAN     NOT NULL,
    run_id         TEXT,
    created_at     TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Feature table consumed by the quarterly ML training job
CREATE TABLE features.zone_hourly_demand (
    year                  SMALLINT  NOT NULL,
    quarter               SMALLINT  NOT NULL,
    pickup_zone_id        INTEGER   NOT NULL,
    borough               TEXT,
    zone                  TEXT,
    pickup_hour           TIMESTAMP NOT NULL,
    hour_of_day           SMALLINT  NOT NULL,
    day_of_week           SMALLINT  NOT NULL,   -- 1 = Sunday … 7 = Saturday
    is_weekend            BOOLEAN   NOT NULL,
    trip_count            INTEGER   NOT NULL,
    avg_trip_distance     DOUBLE PRECISION,
    avg_trip_duration_min DOUBLE PRECISION,
    avg_fare_amount       DOUBLE PRECISION,
    avg_tip_pct           DOUBLE PRECISION,
    avg_passenger_count   DOUBLE PRECISION,
    total_revenue         DOUBLE PRECISION,
    PRIMARY KEY (year, quarter, pickup_zone_id, pickup_hour)
);

-- Staging table Spark overwrites; published atomically by Airflow
CREATE TABLE features.stg_zone_hourly_demand (LIKE features.zone_hourly_demand);

-- Versions of the feature set the ML application can request
CREATE TABLE features.dataset_versions (
    dataset       TEXT        NOT NULL,
    year          SMALLINT    NOT NULL,
    quarter       SMALLINT    NOT NULL,
    row_count     BIGINT      NOT NULL,
    source_months TEXT[]      NOT NULL,
    gold_path     TEXT        NOT NULL,
    dag_run_id    TEXT,
    published_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (dataset, year, quarter)
);

RESET ROLE;

-- The API sees published features and versions only (not staging, not governance)
GRANT USAGE ON SCHEMA features TO api_reader;
GRANT SELECT ON features.zone_hourly_demand, features.dataset_versions TO api_reader;
SQL

echo "Warehouse schema and roles created."
