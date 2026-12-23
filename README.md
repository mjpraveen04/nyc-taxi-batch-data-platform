# NYC Taxi Demand: Batch Data Platform

Batch-processing data backend for a machine learning application that retrains a **taxi-demand forecasting model once per quarter**.
The platform ingests the NYC TLC yellow-taxi trip records (about 3M timestamped trips per month), stores them in an S3 data lake, cleans them every month, and aggregates them into ML-ready features every quarter. The features are served through a read-only API.

Built for the IU course *Data Engineering (DLMDSEDE02)*, Task 1. Every component runs as an isolated Docker microservice, and the whole infrastructure is code.

![Architecture](docs/architecture.png)

## Components

| Layer | Service | Technology |
|---|---|---|
| Ingestion | `ingestion` | FastAPI + MinIO SDK: downloads TLC files into bronze, idempotent, SHA-256 checksums |
| Storage | `minio`, `minio-init` | MinIO S3 data lake: bronze, silver and gold buckets, encryption at rest, IAM as code |
| Processing | `spark-master`, `spark-worker` | Apache Spark 3.5: cleaning, quality checks, deduplication, aggregation |
| Orchestration | `airflow-*` | Apache Airflow 2.10: monthly and quarterly DAGs, retries, run history |
| Serving storage | `warehouse-db` | PostgreSQL 16: published features, dataset versions, governance logs |
| Delivery | `api` | FastAPI: API-key auth, paginated JSON, presigned Parquet URLs |

### Data flow
```
TLC open data ─► ingestion ─► bronze (raw Parquet, versioned)
                    monthly: Spark bronze_to_silver ─► silver (clean trips) + quarantine (rejected rows + reason)
                    quarterly: Spark silver_to_gold ─► gold (zone × hour features) ─► Postgres features.*
                                                                                     └─► API ─► ML training app
```

## Quick start

Requirements: Docker Desktop with **at least 8 GB of memory** allocated, plus `make`, `openssl`, `curl` and `python3`.

```bash
make env     # generate .env with random secrets (git-ignored)
make up      # build images and start all services
make demo    # run the pipeline end-to-end for 2024 Q1 (~9.5M trips, takes a few minutes)
make verify  # show lineage, quality metrics, feature versions and API responses
```

| UI | URL | Login |
|---|---|---|
| Airflow | http://localhost:8088 | `AIRFLOW_ADMIN_USER` / `AIRFLOW_ADMIN_PASSWORD` from `.env` |
| Spark master | http://localhost:8081 | none |
| MinIO console | http://localhost:9001 | `MINIO_ROOT_USER` / `MINIO_ROOT_PASSWORD` |
| Feature API docs | http://localhost:8010/docs | header `X-API-Key: $API_KEY` |

If any of these ports is already taken on your machine, change it in `.env` (`AIRFLOW_PORT`, `API_PORT`, ...). If you change `MINIO_API_PORT`, use the same port in `MINIO_PUBLIC_ENDPOINT`.

### Using the API
```bash
source .env
curl -H "X-API-Key: $API_KEY" localhost:$API_PORT/v1/datasets
curl -H "X-API-Key: $API_KEY" "localhost:$API_PORT/v1/datasets/zone_hourly_demand/2024/1/features?zone_id=132&limit=5"
curl -H "X-API-Key: $API_KEY" localhost:$API_PORT/v1/datasets/zone_hourly_demand/2024/1/files   # presigned Parquet URLs
```

### Other commands
```bash
make scale WORKERS=3   # add Spark workers (horizontal scaling)
make ps | make logs    # status / logs
make test              # unit tests (needs pytest)
make down              # stop, keep data
make clean             # stop and delete all volumes
```

## Pipelines

| DAG | Schedule (when `PIPELINE_SCHEDULE_ENABLED=true`) | Steps |
|---|---|---|
| `tlc_monthly_ingest` | 15th of each month, for the month published 2 months earlier | ingest zones + trips → lineage log → Spark `bronze_to_silver` |
| `tlc_quarterly_features` | 20th of Feb/May/Aug/Nov, for the previous complete quarter | check that silver is complete → Spark `silver_to_gold` → atomic publish + version |

Manual runs and backfills pass the period explicitly, e.g. `{"year": 2024, "month": 1}` or `{"year": 2024, "quarter": 1}`. The default is manual-only, so starting the stack never begins downloading data unexpectedly.

### Data quality (bronze → silver)
Each row is checked against eight rules: missing timestamps, pickup outside the month, duration ≤ 0 or > 6 h, invalid distance, invalid amounts, invalid passenger count, and unknown zone. Rejected rows are written to `silver/_quarantine/` together with the rule they failed. Each run's metrics go to `governance.quality_runs`. If more than 10 % of rows are rejected, the run fails and silver is not changed.

### Feature set `zone_hourly_demand` (gold)
There is one row per pickup zone and hour with these columns: `trip_count`, `avg_trip_distance`, `avg_trip_duration_min`, `avg_fare_amount`, `avg_tip_pct` (card payments only), `avg_passenger_count`, `total_revenue`, `hour_of_day`, `day_of_week`, `is_weekend`, and the borough and zone names.

## How the design meets the requirements

**Reliability:** healthchecks, restart policies and ordered startup; retries with exponential backoff; idempotent steps (ingestion skips identical files, Spark overwrites only the partitions of the period being processed, the feature table is swapped in one transaction); the quality gate.

**Scalability:** storage and compute are separate; Spark workers scale horizontally; Parquet is partitioned so jobs read only the partitions they need; the API pools connections, paginates, and offers presigned bulk downloads.

**Maintainability:** Infrastructure as Code (Compose, Dockerfiles, init scripts); one responsibility per service; pinned versions; configuration via environment variables; unit tests.

**Security, governance and protection:**
- Per-service least-privilege MinIO accounts (`infra/minio/policies/`) and Postgres roles (the API is read-only).
- Storage, compute and databases on an internal Docker network with no internet access; only the ingestion service has outbound internet access; ports bound to `127.0.0.1`.
- Encryption at rest (SSE-S3 with a KMS key); secrets generated into a git-ignored `.env`; containers run as non-root users; the API requires an API key.
- Lineage (`governance.ingestion_log`: source, checksum, run); quality audit; versioning on bronze; 90-day retention for quarantined rows; only the needed columns are kept.

## Repository layout
```
docker-compose.yml        all services, networks, volumes, healthchecks, resource limits
Makefile                  env / up / demo / scale / test / down / clean
infra/minio/              bucket, encryption, lifecycle and IAM setup + policies
infra/warehouse/          Postgres schema and roles
services/                 Dockerfiles + code for ingestion, api, airflow, spark images
pipelines/dags/           Airflow DAGs (+ lib/ with unit-tested date logic)
pipelines/spark_jobs/     bronze_to_silver.py, silver_to_gold.py
scripts/                  secret generator, end-to-end demo
docs/                     architecture diagram, Phase 1 concept
tests/                    unit tests
```

## Notes
- MinIO stopped publishing official Docker images in 2025. This project uses the community build `pgsty/minio`, pinned to a release tag. Any S3-compatible store works if you change the endpoint.
- The deployment is local (as the assignment requires). The components map directly to managed cloud services (S3, EMR/Dataproc, MWAA, RDS).
