#!/usr/bin/env bash
# End-to-end run via the Airflow REST API: ingest + clean three months, then build the quarter.
# Usage: scripts/run_demo.sh <year> <quarter>
set -euo pipefail
cd "$(dirname "$0")/.."
source .env

YEAR=${1:-2024}
QUARTER=${2:-1}
AIRFLOW=http://localhost:$AIRFLOW_PORT/api/v1
AUTH="$AIRFLOW_ADMIN_USER:$AIRFLOW_ADMIN_PASSWORD"

trigger() {  # $1 = dag id, $2 = JSON conf -> prints run id
  curl -sf -u "$AUTH" -H 'Content-Type: application/json' \
       -X POST "$AIRFLOW/dags/$1/dagRuns" -d "{\"conf\": $2}" \
    | python3 -c 'import sys,json; print(json.load(sys.stdin)["dag_run_id"])'
}

wait_for() {  # $1 = dag id, $2 = run id
  local state=queued
  while [[ "$state" == queued || "$state" == running ]]; do
    sleep 15
    state=$(curl -sf -u "$AUTH" "$AIRFLOW/dags/$1/dagRuns/$2" \
            | python3 -c 'import sys,json; print(json.load(sys.stdin)["state"])')
    printf '  %-24s %-40s %s\n' "$1" "$2" "$state"
  done
  [[ "$state" == success ]] || { echo "Run failed – see http://localhost:$AIRFLOW_PORT" >&2; exit 1; }
}

echo "Waiting for Airflow API..."
until curl -sf -u "$AUTH" "$AIRFLOW/dags/tlc_monthly_ingest" >/dev/null; do sleep 5; done

for offset in 0 1 2; do
  month=$(( 3 * QUARTER - 2 + offset ))
  echo "Monthly ingest $YEAR-$month"
  run=$(trigger tlc_monthly_ingest "{\"year\": $YEAR, \"month\": $month}")
  wait_for tlc_monthly_ingest "$run"
done

echo "Quarterly features $YEAR-Q$QUARTER"
run=$(trigger tlc_quarterly_features "{\"year\": $YEAR, \"quarter\": $QUARTER}")
wait_for tlc_quarterly_features "$run"

echo
echo "Done. Try:"
echo "  curl -H \"X-API-Key: \$API_KEY\" http://localhost:$API_PORT/v1/datasets"
