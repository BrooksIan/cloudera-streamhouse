#!/bin/bash
# Creates the Iceberg history tables, seeds yesterday's corridor verdicts,
# then submits the Kafka → Iceberg append job. Idempotent: skips when the
# Iceberg history job is already RUNNING.
set -euo pipefail
if ! grep -q 'rest.address' /opt/flink/conf/config.yaml 2>/dev/null; then
  printf '%s\n' "${FLINK_PROPERTIES:-}" >> /opt/flink/conf/config.yaml 2>/dev/null \
    || printf '%s\n' "${FLINK_PROPERTIES:-}" >> /opt/flink/conf/flink-conf.yaml
fi
sleep 5
JM=http://flink-jobmanager:8081

echo "waiting for MinIO..."
for _ in $(seq 1 60); do
  if curl -sf http://minio:9000/minio/health/live >/dev/null 2>&1; then
    echo "minio reachable"
    break
  fi
  sleep 2
done
echo "waiting for Iceberg JDBC catalog..."
for _ in $(seq 1 60); do
  if bash -c 'echo >/dev/tcp/iceberg-catalog/5432' 2>/dev/null; then
    echo "iceberg catalog reachable"
    break
  fi
  sleep 2
done

job_overview() {
  curl -sf "$JM/jobs/overview" 2>/dev/null || true
}

job_running() {
  local needle="$1"
  OVERVIEW="$(job_overview)" NEEDLE="$needle" python3 - <<'PY'
import json, os, sys
overview = os.environ.get("OVERVIEW") or ""
needle = os.environ["NEEDLE"]
try:
    jobs = json.loads(overview).get("jobs", [])
except Exception:
    sys.exit(1)
for job in jobs:
    name = job.get("name") or ""
    if job.get("state") == "RUNNING" and needle in name:
        sys.exit(0)
sys.exit(1)
PY
}

if job_running 'iceberg_camera_observations'; then
  echo 'iceberg history job already running; skipping submit'
  exit 0
fi

echo 'creating Iceberg history tables'
/opt/flink/bin/sql-client.sh -f /sql/job-iceberg-ddl.sql

YESTERDAY=$(date -u -d yesterday +%Y-%m-%d)
SEED_SQL=/tmp/iceberg-seed-yesterday.sql
cat > "$SEED_SQL" <<EOF
SET 'execution.runtime-mode' = 'batch';
SET 'sql-client.execution.result-mode' = 'tableau';

CREATE CATALOG iceberg WITH (
  'type' = 'iceberg',
  'catalog-impl' = 'org.apache.iceberg.jdbc.JdbcCatalog',
  'uri' = 'jdbc:postgresql://iceberg-catalog:5432/iceberg',
  'jdbc.user' = 'iceberg',
  'jdbc.password' = 'iceberg',
  'warehouse' = 's3://iceberg/warehouse',
  'io-impl' = 'org.apache.iceberg.aws.s3.S3FileIO',
  's3.endpoint' = 'http://minio:9000',
  's3.path-style-access' = 'true',
  's3.access-key-id' = 'minioadmin',
  's3.secret-access-key' = 'minioadmin',
  'client.region' = 'us-east-1'
);

INSERT INTO iceberg.history.iceberg_corridor_history
SELECT * FROM (VALUES
  ('ICEBERG-SEED', 'corridor-blocked',
   'seeded yesterday verdict for time-travel demo',
   '${YESTERDAY}T14:05:00.000+00:00', '${YESTERDAY}'),
  ('ICEBERG-SEED', 'corridor-degraded',
   'seeded yesterday degraded verdict for time-travel demo',
   '${YESTERDAY}T16:20:00.000+00:00', '${YESTERDAY}')
) AS v(appliance_id, verdict, evidence, updated_ts, dt);
EOF

echo "seeding yesterday corridor verdicts for ${YESTERDAY}"
# Batch INSERT is append-only; skip when the seed partition is already present
# so a resubmit does not duplicate yesterday's demo rows.
CHECK_SQL=/tmp/iceberg-seed-check.sql
cat > "$CHECK_SQL" <<EOF
SET 'execution.runtime-mode' = 'batch';
SET 'sql-client.execution.result-mode' = 'tableau';

CREATE CATALOG iceberg WITH (
  'type' = 'iceberg',
  'catalog-impl' = 'org.apache.iceberg.jdbc.JdbcCatalog',
  'uri' = 'jdbc:postgresql://iceberg-catalog:5432/iceberg',
  'jdbc.user' = 'iceberg',
  'jdbc.password' = 'iceberg',
  'warehouse' = 's3://iceberg/warehouse',
  'io-impl' = 'org.apache.iceberg.aws.s3.S3FileIO',
  's3.endpoint' = 'http://minio:9000',
  's3.path-style-access' = 'true',
  's3.access-key-id' = 'minioadmin',
  's3.secret-access-key' = 'minioadmin',
  'client.region' = 'us-east-1'
);

SELECT COUNT(*) AS seed_rows
FROM iceberg.history.iceberg_corridor_history
WHERE dt = '${YESTERDAY}' AND appliance_id = 'ICEBERG-SEED';
EOF
if /opt/flink/bin/sql-client.sh -f "$CHECK_SQL" | grep -Eq '\|[[:space:]]*[1-9][0-9]*[[:space:]]*\|'; then
  echo "yesterday seed already present; skipping insert"
else
  /opt/flink/bin/sql-client.sh -f "$SEED_SQL"
fi

job_is_running() {
  curl -sf "$JM/jobs/overview" | python3 -c '
import json, sys
jobs = json.load(sys.stdin).get("jobs", [])
ok = any(j.get("state") == "RUNNING" and "iceberg_camera_observations" in (j.get("name") or "") for j in jobs)
sys.exit(0 if ok else 1)
'
}

for attempt in 1 2 3 4 5; do
  if /opt/flink/bin/sql-client.sh -f /sql/job-iceberg.sql; then
    for _ in $(seq 1 15); do
      if job_is_running; then
        echo 'iceberg history job submitted'
        exit 0
      fi
      sleep 2
    done
  fi
  echo "iceberg submit failed (attempt $attempt), retrying in 15s"
  sleep 15
done
echo 'iceberg job submission FAILED after retries'
exit 1
