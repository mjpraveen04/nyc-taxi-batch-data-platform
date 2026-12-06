"""Monthly pipeline: ingest one month of TLC yellow-taxi trips into bronze, then clean it into silver.

Schedule: the 15th of every month, for the month published two months earlier.
Manual / backfill runs pass {"year": 2024, "month": 1} as the run configuration.
"""
from __future__ import annotations

import os
from datetime import datetime, timedelta

import requests
from airflow import DAG
from airflow.decorators import task
from airflow.models.param import Param
from airflow.operators.bash import BashOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook

from lib.periods import default_ingest_month
from lib.spark import spark_submit

INGESTION_URL = os.environ["INGESTION_URL"]
SCHEDULE = "0 3 15 * *" if os.environ.get("PIPELINE_SCHEDULE_ENABLED") == "true" else None

default_args = {
    "owner": "data-engineering",
    "retries": 3,
    "retry_delay": timedelta(minutes=2),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=30),
}

with DAG(
    dag_id="tlc_monthly_ingest",
    description="Bronze ingestion + silver cleaning for one month of NYC yellow-taxi trips",
    schedule=SCHEDULE,
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    params={
        "year": Param(None, type=["null", "integer"], description="Override target year"),
        "month": Param(None, type=["null", "integer"], minimum=1, maximum=12),
    },
    tags=["nyc-taxi", "bronze", "silver"],
) as dag:

    @task
    def resolve_period(params=None, logical_date=None) -> dict:
        if params.get("year") and params.get("month"):
            year, month = params["year"], params["month"]
        else:
            year, month = default_ingest_month(logical_date.date())
        return {"year": year, "month": month}

    @task(execution_timeout=timedelta(minutes=5))
    def ingest_taxi_zones() -> dict:
        resp = requests.post(f"{INGESTION_URL}/ingest/reference/taxi-zones", timeout=120)
        resp.raise_for_status()
        return resp.json()

    @task(execution_timeout=timedelta(minutes=20))
    def ingest_trips(period: dict, run_id=None) -> dict:
        resp = requests.post(
            f"{INGESTION_URL}/ingest/yellow/{period['year']}/{period['month']}", timeout=900)
        resp.raise_for_status()
        result = resp.json()
        # Lineage record: what entered the lake, from where, with which checksum
        PostgresHook(postgres_conn_id="warehouse").run(
            """INSERT INTO governance.ingestion_log
                   (dataset, period, source_url, object_key, size_bytes, sha256, status, dag_run_id)
               VALUES (%s, %s, %s, %s, %s, %s, %s, %s)""",
            parameters=("nyc_taxi_yellow", f"{period['year']}-{period['month']:02d}",
                        result["source_url"], result["object_key"], result["size_bytes"],
                        result["sha256"], result["status"], run_id),
        )
        return result

    period = resolve_period()

    bronze_to_silver = BashOperator(
        task_id="bronze_to_silver",
        bash_command=spark_submit(
            "bronze_to_silver",
            "--year {{ ti.xcom_pull(task_ids='resolve_period')['year'] }}"
            " --month {{ ti.xcom_pull(task_ids='resolve_period')['month'] }}"
            " --run-id '{{ run_id }}'",
        ),
        execution_timeout=timedelta(minutes=45),
    )

    [ingest_taxi_zones(), ingest_trips(period)] >> bronze_to_silver
