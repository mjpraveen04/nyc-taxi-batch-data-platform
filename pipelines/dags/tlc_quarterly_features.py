"""Quarterly pipeline: aggregate a complete quarter of silver trips into ML features and publish them.

Schedule: the 20th of Feb/May/Aug/Nov – after the quarter's last month has been ingested.
Manual / backfill runs pass {"year": 2024, "quarter": 1} as the run configuration.
"""
from __future__ import annotations

import os
from datetime import datetime, timedelta

import boto3
from airflow import DAG
from airflow.decorators import task
from airflow.exceptions import AirflowException
from airflow.models.param import Param
from airflow.operators.bash import BashOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook

from lib.periods import default_feature_quarter, quarter_months
from lib.spark import spark_submit

SCHEDULE = "0 4 20 2,5,8,11 *" if os.environ.get("PIPELINE_SCHEDULE_ENABLED") == "true" else None
DATASET = "zone_hourly_demand"

default_args = {
    "owner": "data-engineering",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "retry_exponential_backoff": True,
}

with DAG(
    dag_id="tlc_quarterly_features",
    description="Gold feature set zone_hourly_demand for the quarterly ML model retraining",
    schedule=SCHEDULE,
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    params={
        "year": Param(None, type=["null", "integer"], description="Override target year"),
        "quarter": Param(None, type=["null", "integer"], minimum=1, maximum=4),
    },
    tags=["nyc-taxi", "gold", "features"],
) as dag:

    @task
    def resolve_quarter(params=None, logical_date=None) -> dict:
        if params.get("year") and params.get("quarter"):
            year, quarter = params["year"], params["quarter"]
        else:
            year, quarter = default_feature_quarter(logical_date.date())
        return {"year": year, "quarter": quarter, "months": quarter_months(quarter)}

    @task
    def check_silver_complete(period: dict) -> None:
        """Fail fast (and retry later) unless all three months exist in silver."""
        s3 = boto3.client("s3", endpoint_url=os.environ["S3_ENDPOINT"],
                          aws_access_key_id=os.environ["S3_ACCESS_KEY"],
                          aws_secret_access_key=os.environ["S3_SECRET_KEY"])
        missing = []
        for month in period["months"]:
            prefix = f"nyc_taxi/yellow_trips/year={period['year']}/month={month}/"
            if s3.list_objects_v2(Bucket="silver", Prefix=prefix, MaxKeys=1)["KeyCount"] == 0:
                missing.append(month)
        if missing:
            raise AirflowException(f"Silver data missing for {period['year']} months {missing}")

    @task
    def publish_features(period: dict, run_id=None) -> int:
        """Atomically swap the staged quarter into the published table and register a version."""
        year, quarter = period["year"], period["quarter"]
        with PostgresHook(postgres_conn_id="warehouse").get_conn() as conn, conn.cursor() as cur:
            cur.execute("DELETE FROM features.zone_hourly_demand WHERE year = %s AND quarter = %s",
                        (year, quarter))
            cur.execute("""INSERT INTO features.zone_hourly_demand
                           SELECT * FROM features.stg_zone_hourly_demand
                           WHERE year = %s AND quarter = %s""", (year, quarter))
            rows = cur.rowcount
            if rows == 0:
                raise AirflowException("Staging table is empty – nothing to publish")
            cur.execute(
                """INSERT INTO features.dataset_versions
                       (dataset, year, quarter, row_count, source_months, gold_path, dag_run_id)
                   VALUES (%s, %s, %s, %s, %s, %s, %s)
                   ON CONFLICT (dataset, year, quarter) DO UPDATE SET
                       row_count = EXCLUDED.row_count, dag_run_id = EXCLUDED.dag_run_id,
                       published_at = now()""",
                (DATASET, year, quarter, rows,
                 [f"{year}-{m:02d}" for m in period["months"]],
                 f"s3://gold/features/{DATASET}/year={year}/quarter={quarter}/", run_id),
            )
            # the `with conn` block commits on success and rolls back on any error
        return rows

    period = resolve_quarter()

    silver_to_gold = BashOperator(
        task_id="silver_to_gold",
        bash_command=spark_submit(
            "silver_to_gold",
            "--year {{ ti.xcom_pull(task_ids='resolve_quarter')['year'] }}"
            " --quarter {{ ti.xcom_pull(task_ids='resolve_quarter')['quarter'] }}",
        ),
        execution_timeout=timedelta(minutes=60),
    )

    check_silver_complete(period) >> silver_to_gold >> publish_features(period)
