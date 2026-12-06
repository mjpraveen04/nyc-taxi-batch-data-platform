"""Shared Spark session factory and configuration for all batch jobs.

All settings come from environment variables injected by docker-compose, so
no endpoint or credential is hard-coded in job code.
"""
from __future__ import annotations

import os

from pyspark.sql import SparkSession

TRIPS_SILVER = "s3a://silver/nyc_taxi/yellow_trips"
QUARANTINE = "s3a://silver/_quarantine/nyc_taxi/yellow_trips"
ZONES_BRONZE = "s3a://bronze/reference/taxi_zone_lookup/taxi_zone_lookup.csv"
FEATURES_GOLD = "s3a://gold/features/zone_hourly_demand"


def bronze_month_path(year: int, month: int) -> str:
    return f"s3a://bronze/nyc_taxi/yellow/year={year}/month={month:02d}/"


def build_spark(app_name: str) -> SparkSession:
    return (
        SparkSession.builder.appName(app_name)
        # Object storage (MinIO via the S3A connector)
        .config("spark.hadoop.fs.s3a.endpoint", os.environ["S3_ENDPOINT"])
        .config("spark.hadoop.fs.s3a.access.key", os.environ["S3_ACCESS_KEY"])
        .config("spark.hadoop.fs.s3a.secret.key", os.environ["S3_SECRET_KEY"])
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        # Re-running a period replaces only that period's partitions (idempotent)
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        # Source timestamps are NYC wall-clock time; keep them unshifted
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "16")
        .getOrCreate()
    )


def jdbc_options(table: str) -> dict[str, str]:
    return {
        # stringtype=unspecified lets Postgres cast JSON strings into JSONB columns
        "url": os.environ["WAREHOUSE_JDBC_URL"] + "?stringtype=unspecified",
        "dbtable": table,
        "user": os.environ["WAREHOUSE_ETL_USER"],
        "password": os.environ["WAREHOUSE_ETL_PASSWORD"],
        "driver": "org.postgresql.Driver",
    }
