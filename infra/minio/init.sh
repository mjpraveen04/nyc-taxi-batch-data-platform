#!/bin/sh
# Idempotent object-storage setup (Infrastructure as Code). Safe to re-run.
set -eu

mc alias set local http://minio:9000 "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" >/dev/null

# Medallion layers: bronze = raw/immutable, silver = cleaned, gold = ML features
for bucket in bronze silver gold; do
  mc mb --ignore-existing "local/$bucket"
  # Encryption at rest with the built-in KMS key (SSE-S3)
  mc encrypt set sse-s3 "local/$bucket"
done

# Raw data is never lost: object versioning keeps every overwritten source file
mc version enable local/bronze

# Data retention: quarantined (rejected) rows expire after 90 days.
# `import` replaces the whole rule set, so re-runs do not add duplicate rules.
mc ilm rule import local/silver <<'JSON'
{"Rules": [{"ID": "expire-quarantine", "Status": "Enabled",
            "Filter": {"Prefix": "_quarantine/"}, "Expiration": {"Days": 90}}]}
JSON

# Least privilege: one service account + policy per microservice
create_user() {   # $1=policy name  $2=access key  $3=secret key
  mc admin policy create local "$1" "/init/policies/$1.json"
  mc admin user add local "$2" "$3"
  mc admin policy attach local "$1" --user "$2" >/dev/null 2>&1 || true
}
create_user ingest-policy "$MINIO_INGEST_ACCESS_KEY" "$MINIO_INGEST_SECRET_KEY"
create_user spark-policy  "$MINIO_SPARK_ACCESS_KEY"  "$MINIO_SPARK_SECRET_KEY"
create_user api-policy    "$MINIO_API_ACCESS_KEY"    "$MINIO_API_SECRET_KEY"

echo "MinIO initialised: buckets, encryption, versioning, lifecycle, IAM."
