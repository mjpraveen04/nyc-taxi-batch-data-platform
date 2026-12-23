#!/usr/bin/env bash
# Show evidence that the platform ingested, cleaned, aggregated and serves the data.
# Usage: scripts/verify.sh   (after `make demo`)
set -euo pipefail
cd "$(dirname "$0")/.."
source .env

sql() { docker compose exec -T warehouse-db psql -U warehouse_admin -d warehouse -P pager=off -c "$1"; }

echo "== Services"
docker compose ps --format 'table {{.Service}}\t{{.Status}}'

echo; echo "== Lineage: files landed in bronze (governance.ingestion_log)"
sql "SELECT dataset, period, status, pg_size_pretty(size_bytes) AS size, left(sha256, 12) AS sha256
     FROM governance.ingestion_log ORDER BY ingested_at DESC LIMIT 8;"

echo "== Data quality: bronze -> silver (governance.quality_runs)"
sql "SELECT year, month, rows_in, rows_out, rows_rejected, duplicates,
            round((reject_ratio * 100)::numeric, 2) AS reject_pct, passed
     FROM governance.quality_runs ORDER BY created_at DESC LIMIT 6;"

echo "== Quarantine reasons, latest run per month"
sql "SELECT DISTINCT ON (year, month) year, month, reject_reasons
     FROM governance.quality_runs ORDER BY year, month, created_at DESC;"

echo "== Published feature versions (features.dataset_versions)"
sql "SELECT dataset, year, quarter, row_count, source_months, published_at
     FROM features.dataset_versions ORDER BY year, quarter;"

echo "== Feature rows per quarter in Postgres"
sql "SELECT year, quarter, count(*) AS rows, count(DISTINCT pickup_zone_id) AS zones,
            sum(trip_count) AS trips
     FROM features.zone_hourly_demand GROUP BY year, quarter ORDER BY year, quarter;"

API="http://localhost:$API_PORT"
echo "== API without key (expect 401)"
curl -s -o /dev/null -w '%{http_code}\n' "$API/v1/datasets"

echo "== API with key: datasets"
curl -sf -H "X-API-Key: $API_KEY" "$API/v1/datasets" | python3 -m json.tool

read -r Y Q < <(curl -sf -H "X-API-Key: $API_KEY" "$API/v1/datasets" \
  | python3 -c 'import sys,json; d=json.load(sys.stdin)[-1]; print(d["year"], d["quarter"])')
echo "== API with key: three feature rows for JFK airport (zone 132), $Y Q$Q"
curl -sf -H "X-API-Key: $API_KEY" "$API/v1/datasets/zone_hourly_demand/$Y/$Q/features?zone_id=132&limit=3" \
  | python3 -m json.tool
