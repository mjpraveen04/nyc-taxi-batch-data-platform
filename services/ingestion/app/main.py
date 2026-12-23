"""Ingestion microservice.

Downloads NYC TLC source files and lands them unchanged in the bronze bucket.
It is the only component allowed to reach the internet, and its storage
credentials can write to bronze only. Re-ingesting the same file is a no-op
(idempotent), so retries by the orchestrator are always safe.
"""
from __future__ import annotations

import hashlib
import logging
import os
import tempfile
from datetime import date

import requests
from fastapi import FastAPI, HTTPException, Query
from minio import Minio
from minio.error import S3Error

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("ingestion")

BRONZE_BUCKET = os.environ["BRONZE_BUCKET"]
TLC_BASE_URL = os.environ["TLC_BASE_URL"].rstrip("/")
CHUNK = 8 * 1024 * 1024
# Ask for the file as published: with gzip the CDN omits Content-Length, so an
# unchanged file could not be recognised and would be downloaded again.
HEADERS = {"Accept-Encoding": "identity"}

s3 = Minio(
    os.environ["S3_ENDPOINT"],
    access_key=os.environ["S3_ACCESS_KEY"],
    secret_key=os.environ["S3_SECRET_KEY"],
    secure=False,  # traffic stays on the internal Docker network
)

app = FastAPI(title="TLC ingestion service", version="1.0")


def _existing(key: str) -> tuple[int, str | None] | None:
    """Size and recorded SHA-256 of an object already in bronze, or None."""
    try:
        stat = s3.stat_object(BRONZE_BUCKET, key)
        return stat.size, (stat.metadata or {}).get("x-amz-meta-sha256")
    except S3Error as err:
        if err.code in ("NoSuchKey", "NoSuchObject"):
            return None
        raise


def _land(source_url: str, key: str, content_type: str, force: bool) -> dict:
    """Stream source_url into bronze/key, skipping if a copy of the same size exists."""
    head = requests.head(source_url, headers=HEADERS, timeout=30, allow_redirects=True)
    if head.status_code == 404:
        raise HTTPException(404, f"Source not published (yet): {source_url}")
    head.raise_for_status()
    remote_size = int(head.headers.get("Content-Length", -1))

    existing = _existing(key)
    if not force and existing and existing[0] == remote_size:
        log.info("skip %s (already in bronze, %s bytes)", key, remote_size)
        return {"status": "skipped", "object_key": f"{BRONZE_BUCKET}/{key}",
                "size_bytes": remote_size, "sha256": existing[1], "source_url": source_url}

    sha = hashlib.sha256()
    with tempfile.NamedTemporaryFile() as tmp:
        with requests.get(source_url, headers=HEADERS, stream=True, timeout=(30, 300)) as resp:
            resp.raise_for_status()
            for chunk in resp.iter_content(CHUNK):
                tmp.write(chunk)
                sha.update(chunk)
        tmp.flush()
        size = tmp.tell()
        if remote_size > 0 and size != remote_size:
            raise HTTPException(502, f"Truncated download: {size} of {remote_size} bytes")
        tmp.seek(0)
        s3.put_object(
            BRONZE_BUCKET, key, tmp, length=size, content_type=content_type,
            metadata={"source-url": source_url, "sha256": sha.hexdigest()},
        )

    log.info("ingested %s (%s bytes)", key, size)
    return {"status": "ingested", "object_key": f"{BRONZE_BUCKET}/{key}",
            "size_bytes": size, "sha256": sha.hexdigest(), "source_url": source_url}


@app.get("/health")
def health() -> dict:
    s3.bucket_exists(BRONZE_BUCKET)
    return {"status": "ok"}


@app.post("/ingest/yellow/{year}/{month}")
def ingest_yellow(year: int, month: int, force: bool = Query(False)) -> dict:
    """Land one month of yellow-taxi trips: bronze/nyc_taxi/yellow/year=YYYY/month=MM/."""
    if not (2009 <= year <= date.today().year and 1 <= month <= 12):
        raise HTTPException(422, "year must be 2009..current and month 1..12")
    filename = f"yellow_tripdata_{year}-{month:02d}.parquet"
    key = f"nyc_taxi/yellow/year={year}/month={month:02d}/{filename}"
    return _land(f"{TLC_BASE_URL}/trip-data/{filename}", key,
                 "application/vnd.apache.parquet", force)


@app.post("/ingest/reference/taxi-zones")
def ingest_taxi_zones(force: bool = Query(False)) -> dict:
    """Land the zone lookup table used to enrich trips with borough/zone names."""
    return _land(f"{TLC_BASE_URL}/misc/taxi_zone_lookup.csv",
                 "reference/taxi_zone_lookup/taxi_zone_lookup.csv", "text/csv", force)
