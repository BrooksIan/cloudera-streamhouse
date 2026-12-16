#!/bin/bash
# Submits the Flink SQL current-state job, then exits; the job runs detached
# on the cluster. Retries while the JobManager's REST endpoint settles.
#
# FLINK_PROPERTIES is normally applied by the image's docker-entrypoint, which
# this container bypasses, so fold it into the config files here.
set -euo pipefail
printf '%s\n' "${FLINK_PROPERTIES:-}" >> /opt/flink/conf/config.yaml 2>/dev/null \
  || printf '%s\n' "${FLINK_PROPERTIES:-}" >> /opt/flink/conf/flink-conf.yaml
sleep 5
for attempt in 1 2 3 4 5; do
  if /opt/flink/bin/sql-client.sh -f /sql/job.sql; then
    if curl -sf http://flink-jobmanager:8081/jobs | grep -q '"jobs":\[{}\|"' ; then
      echo 'flink job submitted'
      exit 0
    fi
  fi
  echo "sql submit failed (attempt $attempt), retrying in 15s"
  sleep 15
done
echo 'flink job submission FAILED after retries'
exit 1
