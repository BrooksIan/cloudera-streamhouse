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
# Keep yesterday+today and rewrite the tables so old snapshots, tiny files,
# and earlier day partitions leave the warehouse before the append job starts.
# Flink DROP TABLE leaves MinIO files behind, so purge those prefixes too.
ICEBERG_CATALOG_SQL="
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
"
COPY_SQL=/tmp/iceberg-maintain-copy.sql
cat > "$COPY_SQL" <<EOF
SET 'execution.runtime-mode' = 'batch';
SET 'table.dml-sync' = 'true';
SET 'sql-client.execution.result-mode' = 'tableau';
${ICEBERG_CATALOG_SQL}

DROP TABLE IF EXISTS iceberg.history.iceberg_camera_observations_keep;
DROP TABLE IF EXISTS iceberg.history.iceberg_corridor_history_keep;
DROP TABLE IF EXISTS iceberg.history.iceberg_agent_audit_keep;

CREATE TABLE iceberg.history.iceberg_camera_observations_keep (
  camera_id STRING,
  common_name STRING,
  lat DOUBLE,
  lon DOUBLE,
  available BOOLEAN,
  \`view\` STRING,
  image_url STRING,
  video_url STRING,
  capture_ts TIMESTAMP_LTZ(3),
  ingested_at TIMESTAMP_LTZ(3),
  dt STRING
) PARTITIONED BY (dt) WITH (
  'format-version' = '2',
  'write.format.default' = 'parquet',
  'write.target-file-size-bytes' = '134217728'
);
INSERT INTO iceberg.history.iceberg_camera_observations_keep
SELECT camera_id, common_name, lat, lon, available, \`view\`, image_url, video_url,
       capture_ts, ingested_at, dt
FROM iceberg.history.iceberg_camera_observations
WHERE dt >= '${YESTERDAY}';

CREATE TABLE iceberg.history.iceberg_corridor_history_keep (
  appliance_id STRING,
  verdict STRING,
  evidence STRING,
  updated_ts STRING,
  dt STRING
) PARTITIONED BY (dt) WITH (
  'format-version' = '2',
  'write.format.default' = 'parquet',
  'write.target-file-size-bytes' = '134217728'
);
INSERT INTO iceberg.history.iceberg_corridor_history_keep
SELECT appliance_id, verdict, evidence, updated_ts, dt
FROM iceberg.history.iceberg_corridor_history
WHERE dt >= '${YESTERDAY}';

CREATE TABLE iceberg.history.iceberg_agent_audit_keep (
  action_id STRING,
  camera_id STRING,
  decision STRING,
  actor STRING,
  outcome STRING,
  updated_ts STRING,
  dt STRING
) PARTITIONED BY (dt) WITH (
  'format-version' = '2',
  'write.format.default' = 'parquet',
  'write.target-file-size-bytes' = '134217728'
);
INSERT INTO iceberg.history.iceberg_agent_audit_keep
SELECT action_id, camera_id, decision, actor, outcome, updated_ts, dt
FROM iceberg.history.iceberg_agent_audit
WHERE dt >= '${YESTERDAY}';

DROP TABLE IF EXISTS iceberg.history.iceberg_camera_observations;
DROP TABLE IF EXISTS iceberg.history.iceberg_corridor_history;
DROP TABLE IF EXISTS iceberg.history.iceberg_agent_audit;
EOF

RESTORE_SQL=/tmp/iceberg-maintain-restore.sql
cat > "$RESTORE_SQL" <<EOF
SET 'execution.runtime-mode' = 'batch';
SET 'table.dml-sync' = 'true';
SET 'sql-client.execution.result-mode' = 'tableau';
${ICEBERG_CATALOG_SQL}

CREATE TABLE iceberg.history.iceberg_camera_observations (
  camera_id STRING,
  common_name STRING,
  lat DOUBLE,
  lon DOUBLE,
  available BOOLEAN,
  \`view\` STRING,
  image_url STRING,
  video_url STRING,
  capture_ts TIMESTAMP_LTZ(3),
  ingested_at TIMESTAMP_LTZ(3),
  dt STRING
) PARTITIONED BY (dt) WITH (
  'format-version' = '2',
  'write.format.default' = 'parquet',
  'write.target-file-size-bytes' = '134217728',
  'history.expire.max-snapshot-age-ms' = '3600000',
  'history.expire.min-snapshots-to-keep' = '2',
  'write.metadata.delete-after-commit.enabled' = 'true',
  'write.metadata.previous-versions-max' = '2'
);
INSERT INTO iceberg.history.iceberg_camera_observations
SELECT * FROM iceberg.history.iceberg_camera_observations_keep;
DROP TABLE iceberg.history.iceberg_camera_observations_keep;

CREATE TABLE iceberg.history.iceberg_corridor_history (
  appliance_id STRING,
  verdict STRING,
  evidence STRING,
  updated_ts STRING,
  dt STRING
) PARTITIONED BY (dt) WITH (
  'format-version' = '2',
  'write.format.default' = 'parquet',
  'write.target-file-size-bytes' = '134217728',
  'history.expire.max-snapshot-age-ms' = '3600000',
  'history.expire.min-snapshots-to-keep' = '2',
  'write.metadata.delete-after-commit.enabled' = 'true',
  'write.metadata.previous-versions-max' = '2'
);
INSERT INTO iceberg.history.iceberg_corridor_history
SELECT * FROM iceberg.history.iceberg_corridor_history_keep;
DROP TABLE iceberg.history.iceberg_corridor_history_keep;

CREATE TABLE iceberg.history.iceberg_agent_audit (
  action_id STRING,
  camera_id STRING,
  decision STRING,
  actor STRING,
  outcome STRING,
  updated_ts STRING,
  dt STRING
) PARTITIONED BY (dt) WITH (
  'format-version' = '2',
  'write.format.default' = 'parquet',
  'write.target-file-size-bytes' = '134217728',
  'history.expire.max-snapshot-age-ms' = '3600000',
  'history.expire.min-snapshots-to-keep' = '2',
  'write.metadata.delete-after-commit.enabled' = 'true',
  'write.metadata.previous-versions-max' = '2'
);
INSERT INTO iceberg.history.iceberg_agent_audit
SELECT * FROM iceberg.history.iceberg_agent_audit_keep;
DROP TABLE iceberg.history.iceberg_agent_audit_keep;
EOF

echo "compacting Iceberg history to ${YESTERDAY} and today"
/opt/flink/bin/sql-client.sh -f "$COPY_SQL"
python3 /scripts/purge-iceberg-prefix.py \
  warehouse/history/iceberg_camera_observations/ \
  warehouse/history/iceberg_corridor_history/ \
  warehouse/history/iceberg_agent_audit/
/opt/flink/bin/sql-client.sh -f "$RESTORE_SQL"
python3 /scripts/purge-iceberg-prefix.py \
  warehouse/history/iceberg_camera_observations_keep/ \
  warehouse/history/iceberg_corridor_history_keep/ \
  warehouse/history/iceberg_agent_audit_keep/

SEED_SQL=/tmp/iceberg-seed-yesterday.sql
cat > "$SEED_SQL" <<EOF
SET 'execution.runtime-mode' = 'batch';
SET 'table.dml-sync' = 'true';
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
