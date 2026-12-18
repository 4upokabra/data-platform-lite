#!/usr/bin/env bash
# The whole platform on real data, as CI runs it:
#   zones from Postgres -> 3 months of NYC taxi trips -> rerun (idempotency)
#   -> backfill CLI -> incremental change -> broken month (quality gate)
#   -> ORDER BY benchmark -> report.
set -euo pipefail
cd "$(dirname "$0")/.."
mkdir -p results
dc="docker compose"
cli() { $dc run --rm -e OPS_OVERLAP_SECONDS="${OPS_OVERLAP_SECONDS:-300}" cli "$@"; }
ch() { $dc exec -T clickhouse clickhouse-client --user "${CH_USER:-etl}" --password "${CH_PASSWORD:-etl}" -q "$1"; }

echo "== stack"
$dc up -d --build --wait airflow-db ops-db clickhouse
$dc run --rm airflow-init
$dc run --rm ops-seed
cli python -m pytest -q tests

echo "== zones: first incremental load"
cli airflow dags test ops_incremental 2026-01-01T00:00:00 > results/ops-1.log
ch "SELECT count() FROM raw.zones FINAL" | tee results/zones-count.txt

echo "== taxi_trips: January and February 2024"
echo "month,seconds" > results/durations.csv
for month in 2024-01-01 2024-02-01; do
  start=$SECONDS
  cli airflow dags test taxi_trips "$month" > "results/taxi-$month.log" 2>&1
  echo "$month,$(( SECONDS - start ))" | tee -a results/durations.csv
done

echo "== rerun January: nothing is duplicated"
before=$(ch "SELECT count() FROM raw.trips WHERE source_month = '2024-01-01'")
cli airflow dags test taxi_trips 2024-01-01T00:00:00 > results/taxi-rerun.log 2>&1
after=$(ch "SELECT count() FROM raw.trips WHERE source_month = '2024-01-01'")
mart_before=$(ch "SELECT sum(trips) FROM marts.daily_zone WHERE source_month = '2024-01-01'")
echo "{\"raw_before\": $before, \"raw_after\": $after, \"mart_trips\": $mart_before}" | tee results/idempotency.json

echo "== backfill March with the Airflow CLI"
cli airflow dags unpause taxi_trips
cli airflow dags backfill -s 2024-03-01 -e 2024-03-01 taxi_trips > results/backfill.log 2>&1
ch "SELECT source_month, count() FROM marts.daily_zone GROUP BY source_month ORDER BY source_month FORMAT PrettyCompact" \
  | tee results/marts-months.txt

echo "== incremental: 7 zones changed in Postgres"
$dc run --rm ops-seed --simulate 7 | tee results/ops-changes.txt
# Overlap 0 here: the whole seed was one transaction, so every row has the same
# updated_at as the watermark and any overlap window would re-read all of them.
OPS_OVERLAP_SECONDS=0 cli airflow dags test ops_incremental 2026-01-01T00:15:00 > results/ops-2.log
grep -o "zones: [0-9]* rows since [^,]*" results/ops-2.log | tail -1 | tee results/ops-incremental.txt
ch "SELECT location_id, zone, service_zone, updated_at FROM raw.zones FINAL
    WHERE updated_at > (SELECT min(updated_at) FROM raw.zones) ORDER BY location_id FORMAT PrettyCompact" \
  | tee results/zones-changed.txt

echo "== quality gate: February with ten days missing"
cli python scripts/quality_gate_demo.py 2024-02-01 | tee results/quality-gate.json

echo "== ORDER BY benchmark"
cli python bench/order_by.py | tee results/order_by.md

echo "== report"
cli python scripts/report.py > /dev/null
$dc run --rm --entrypoint cat cli /opt/airflow/data/results/report.md > results/report.md
cat results/report.md
