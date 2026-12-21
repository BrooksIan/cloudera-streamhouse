#!/usr/bin/env bash
# Phase 3 exit check: Iceberg time-travel / day-partition query returns
# yesterday's corridor verdicts. Runs Flink SQL in batch mode against MinIO.
set -euo pipefail
cd "$(dirname "$0")/.."

YESTERDAY="${ICEBERG_YESTERDAY:-$(date -u -v-1d +%Y-%m-%d 2>/dev/null || date -u -d yesterday +%Y-%m-%d)}"
QUERY=/tmp/streamhouse-iceberg-yesterday.sql
sed "s/__ICEBERG_YESTERDAY__/${YESTERDAY}/g" flink/sql/query-corridor-yesterday.sql > "$QUERY"

docker compose --profile fluss cp "$QUERY" flink-jobmanager:/tmp/query-corridor-yesterday.sql
docker compose --profile fluss exec -T flink-jobmanager \
  /opt/flink/bin/sql-client.sh -f /tmp/query-corridor-yesterday.sql \
  | tee /tmp/streamhouse-iceberg-yesterday.out

grep -q 'ICEBERG-SEED' /tmp/streamhouse-iceberg-yesterday.out
grep -q 'corridor-blocked' /tmp/streamhouse-iceberg-yesterday.out
grep -q "$YESTERDAY" /tmp/streamhouse-iceberg-yesterday.out
echo "ICEBERG TIME-TRAVEL PASS: yesterday (${YESTERDAY}) corridor verdicts returned"
