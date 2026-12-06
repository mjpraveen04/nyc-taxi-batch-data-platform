"""Feature delivery API for the quarterly ML training application.

* Read-only: connects to Postgres as `api_reader` (SELECT on published tables only)
  and to object storage with a gold-read-only account.
* Every /v1 endpoint requires the X-API-Key header.
* Two access paths: paginated JSON for exploration, presigned Parquet URLs for bulk training.
"""
from __future__ import annotations

import os
import secrets
from datetime import timedelta

from fastapi import Depends, FastAPI, HTTPException, Query, Security
from fastapi.security import APIKeyHeader
from minio import Minio
from psycopg.rows import dict_row
from psycopg_pool import ConnectionPool

API_KEY = os.environ["API_KEY"]
GOLD_BUCKET = os.environ["GOLD_BUCKET"]
DATASET = "zone_hourly_demand"
MAX_PAGE = 10_000

pool = ConnectionPool(os.environ["DATABASE_URL"], min_size=1, max_size=5,
                      kwargs={"row_factory": dict_row}, open=False)

_s3_args = dict(access_key=os.environ["S3_ACCESS_KEY"], secret_key=os.environ["S3_SECRET_KEY"],
                secure=False, region="us-east-1")
s3_internal = Minio(os.environ["S3_ENDPOINT"], **_s3_args)          # listing objects
s3_public = Minio(os.environ["S3_PUBLIC_ENDPOINT"], **_s3_args)     # signing host-reachable URLs

app = FastAPI(title="Taxi demand feature API", version="1.0")
api_key_header = APIKeyHeader(name="X-API-Key", auto_error=False)


@app.on_event("startup")
def _open_pool() -> None:
    pool.open(wait=True, timeout=30)


@app.on_event("shutdown")
def _close_pool() -> None:
    pool.close()


def require_api_key(key: str | None = Security(api_key_header)) -> None:
    if key is None or not secrets.compare_digest(key, API_KEY):
        raise HTTPException(401, "Missing or invalid API key")


def _version(year: int, quarter: int) -> dict:
    with pool.connection() as conn:
        row = conn.execute(
            "SELECT * FROM features.dataset_versions WHERE dataset = %s AND year = %s AND quarter = %s",
            (DATASET, year, quarter)).fetchone()
    if row is None:
        raise HTTPException(404, f"No published {DATASET} for {year}-Q{quarter}")
    return row


@app.get("/health")
def health() -> dict:
    with pool.connection() as conn:
        conn.execute("SELECT 1")
    return {"status": "ok"}


@app.get("/v1/datasets", dependencies=[Depends(require_api_key)])
def list_versions() -> list[dict]:
    """All published feature-set versions, newest first."""
    with pool.connection() as conn:
        return conn.execute(
            "SELECT * FROM features.dataset_versions ORDER BY year DESC, quarter DESC").fetchall()


@app.get(f"/v1/datasets/{DATASET}/{{year}}/{{quarter}}/features",
         dependencies=[Depends(require_api_key)])
def get_features(year: int, quarter: int,
                 zone_id: int | None = Query(None, ge=1, le=265),
                 limit: int = Query(1000, ge=1, le=MAX_PAGE),
                 offset: int = Query(0, ge=0)) -> dict:
    """Paginated feature rows (ordered by zone and hour)."""
    _version(year, quarter)
    sql = "SELECT * FROM features.zone_hourly_demand WHERE year = %s AND quarter = %s"
    params: list = [year, quarter]
    if zone_id is not None:
        sql += " AND pickup_zone_id = %s"
        params.append(zone_id)
    sql += " ORDER BY pickup_zone_id, pickup_hour LIMIT %s OFFSET %s"
    params += [limit, offset]
    with pool.connection() as conn:
        rows = conn.execute(sql, params).fetchall()
    return {"year": year, "quarter": quarter, "limit": limit, "offset": offset,
            "count": len(rows), "rows": rows}


@app.get(f"/v1/datasets/{DATASET}/{{year}}/{{quarter}}/files",
         dependencies=[Depends(require_api_key)])
def get_files(year: int, quarter: int) -> dict:
    """Short-lived presigned URLs to the gold Parquet files – the bulk path for model training."""
    version = _version(year, quarter)
    prefix = f"features/{DATASET}/year={year}/quarter={quarter}/"
    urls = [s3_public.presigned_get_object(GOLD_BUCKET, obj.object_name, expires=timedelta(hours=1))
            for obj in s3_internal.list_objects(GOLD_BUCKET, prefix=prefix, recursive=True)
            if obj.object_name.endswith(".parquet")]
    return {"version": version, "expires_in_seconds": 3600, "files": urls}
