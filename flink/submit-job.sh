#!/bin/bash
# Submits the Flink SQL current-state job, then exits; the job runs detached
# on the cluster. Idempotent: skips if a current-state job is already running.
#
# FLINK_PROPERTIES is normally applied by the image's docker-entrypoint, which
# this container bypasses, so fold it into the config files here.
set -euo pipefail
printf '%s\n' "${FLINK_PROPERTIES:-}" >> /opt/flink/conf/config.yaml 2>/dev/null \
  || printf '%s\n' "${FLINK_PROPERTIES:-}" >> /opt/flink/conf/flink-conf.yaml
sleep 5
JM=http://flink-jobmanager:8081
# Idempotent: skip if a camera_state job is already RUNNING (plain grep — this
# image has no python).
if curl -sf "$JM/jobs/overview" 2>/dev/null | grep -q '"name":"insert-into_default_catalog.default_database.camera_state","status":"RUNNING"\|"status":"RUNNING","name":"insert-into_default_catalog.default_database.camera_state"'; then
  echo 'current-state job already running; skipping submit'
  exit 0
fi
for attempt in 1 2 3 4 5; do
  if /opt/flink/bin/sql-client.sh -f /sql/job.sql; then
    if curl -sf "$JM/jobs" | grep -q '"jobs":\[{}\|"' ; then
      echo 'flink job submitted'
      exit 0
    fi
  fi
  echo "sql submit failed (attempt $attempt), retrying in 15s"
  sleep 15
done
echo 'flink job submission FAILED after retries'
exit 1
