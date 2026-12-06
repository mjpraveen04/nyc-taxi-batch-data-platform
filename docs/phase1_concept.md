# Phase 1: Conception (Task 1, batch processing)

## Concept text for PebblePad (~200 words)

I am building the batch data backend for a machine learning model that forecasts NYC taxi demand per zone and hour, and is retrained once per quarter. The data source is the NYC TLC Yellow Taxi trip record dataset: monthly Parquet files with about 3 million timestamped trips each, so a single quarter exceeds 9 million data points.

Every component runs as an isolated Docker container, and the whole platform is defined in docker-compose. An **ingestion service** (FastAPI) downloads each monthly file into the **bronze** layer of a **MinIO** S3 data lake. **Apache Spark** validates, cleans and deduplicates the trips into **silver** each month. Every quarter, Spark aggregates them into **gold** features (zone × hour demand, fares, tips, durations), which are published to **PostgreSQL**. A read-only **FastAPI delivery service** gives these features to the ML application. **Apache Airflow** schedules the monthly ingestion and the quarterly aggregation.

**Reliability** comes from healthchecks, retries, idempotent re-runs and a data-quality gate. **Scalability** comes from horizontally scalable Spark workers and partitioned Parquet files. **Maintainability** comes from Infrastructure as Code, one responsibility per service, pinned versions and Git. **Security, governance and protection** cover least-privilege accounts, encryption at rest, an internal network, generated secrets, lineage and quality logs, and retention rules.

---

## Justification of design decisions

### Data source
NYC TLC Yellow Taxi trip records (Parquet, published monthly), plus the taxi zone lookup table. Each trip has pickup and dropoff timestamps, and a month holds about 3M trips (2024-Q1: about 9.5M). The data is public, has no personal names, and arrives in monthly files, so a monthly batch schedule follows naturally.

### Microservices and responsibilities
| Concern | Service | Docker image | Modified? |
|---|---|---|---|
| Ingestion | `ingestion` (FastAPI + MinIO SDK) | `python:3.10-slim` | Yes: our own code, runs as a non-root user |
| Storage: data lake | `minio` + `minio-init` | `pgsty/minio`, `pgsty/mc` | No: configured as code by `infra/minio/init.sh` |
| Storage: serving | `warehouse-db` | `postgres:16-alpine` | No: schema and roles from `infra/warehouse/01_init.sh` |
| Pre-processing and aggregation | `spark-master`, `spark-worker` × N | `apache/spark:3.5.5` | Yes: S3A and JDBC connector jars baked in |
| Orchestration | `airflow-webserver`, `airflow-scheduler`, `airflow-db` | `apache/airflow:2.10.5` | Yes: Java 17 + PySpark client added |
| Delivery | `api` (FastAPI) | `python:3.10-slim` | Yes: our own code, runs as a non-root user |

*Note on MinIO:* the upstream project stopped publishing official Docker images in 2025, so the platform uses the community-maintained `pgsty` build, pinned to a release tag. Swapping in any other S3-compatible store (e.g. SeaweedFS, Ceph RGW, AWS S3) only requires changing the endpoint in the configuration.

### Frequencies
- **Monthly ingestion and cleaning** (`tlc_monthly_ingest`, on the 15th): TLC publishes each month's file about 2 months later, so the run on 15 May ingests March.
- **Quarterly aggregation and delivery** (`tlc_quarterly_features`, on the 20th of Feb, May, Aug and Nov): this runs once all three months of the previous quarter are in silver, which matches the quarterly retraining of the ML model.

### Reliability, scalability, maintainability
- **Reliability:** container healthchecks, restart policies and ordered startup (`depends_on: service_healthy`). Airflow retries tasks with exponential backoff. Every step is idempotent: ingestion skips files that are already identical, Spark overwrites only the partitions of the period being processed, and the feature table is swapped in one transaction. A quality gate stops bad data before it reaches silver.
- **Scalability:** storage (S3 API) and compute (Spark) are separate. Workers scale horizontally (`make scale WORKERS=3`). Columnar Parquet partitioned by year/month and year/quarter lets jobs read only the partitions they need. The API uses a connection pool, paginates results and hands out presigned URLs for bulk downloads.
- **Maintainability:** the whole platform is code (Compose, Dockerfiles, init scripts, DAGs, Makefile). Each service has one responsibility, all versions are pinned, all configuration comes from environment variables, and there are unit tests. A single `make up` starts everything.

### Security, governance, protection
- **Least privilege:** each service has its own MinIO account (ingestion can write only to bronze; Spark can read bronze and write silver/gold; the API can read only gold). Postgres has separate `etl_writer` and read-only `api_reader` roles.
- **Network isolation:** storage, compute and databases sit on an internal Docker network with no internet access. Only the ingestion service has outbound internet access. Published ports are bound to `127.0.0.1` only.
- **Encryption at rest** (MinIO SSE-S3 with a KMS key). **Secrets** are generated randomly into a git-ignored `.env` (mode 600). The delivery API requires an API key.
- **Governance:** the medallion layers give lineage from raw to features. Bronze keeps object versioning. `governance.ingestion_log` records the source URL, checksum and DAG run of every file, and `governance.quality_runs` keeps a quality report for every run. Quarantined rows expire after 90 days. Data minimisation keeps only the columns needed downstream.

### Advantages and disadvantages of the design
**Advantages:** built from standard open-source components that map 1:1 to cloud services (S3, EMR/Dataproc, MWAA, RDS); fully reproducible on any machine with Docker; every step can be re-run safely; clear separation of security responsibilities.

**Disadvantages:** heavy for one laptop (about 6 GB RAM); single-node MinIO and Postgres have no high availability; the Spark driver runs inside the Airflow container (client mode), which couples their resources; there is no catalog or table format (Delta/Iceberg) providing ACID guarantees on the lake. Each of these is acceptable for local development and is discussed for Phase 3.
