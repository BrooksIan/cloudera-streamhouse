#!/bin/bash
# Submits the Flink SQL current-state job, then exits; the job runs detached
# on the cluster. Idempotent: skips if the matching job is already running.
#
# FLUSS_SINK=1 selects job-fluss.sql (Fluss PK tables only). Otherwise
# the Kafka-only job.sql keeps the default stack unchanged.
# Restore job-fluss-dual.sql to dual-write compacted Kafka *_state topics.
#
# FLINK_PROPERTIES is normally applied by the image's docker-entrypoint, which
# this container bypasses, so fold it into the config files here.
# Flink 2.x config.yaml rejects duplicate keys, so append only when missing.
set -euo pipefail
if ! grep -q 'rest.address' /opt/flink/conf/config.yaml 2>/dev/null; then
  printf '%s\n' "${FLINK_PROPERTIES:-}" >> /opt/flink/conf/config.yaml 2>/dev/null \
    || printf '%s\n' "${FLINK_PROPERTIES:-}" >> /opt/flink/conf/flink-conf.yaml
fi
sleep 5
JM=http://flink-jobmanager:8081
FLUSS_SINK="${FLUSS_SINK:-}"
SQL_FILE=/sql/job.sql
if [ "$FLUSS_SINK" = "1" ]; then
  SQL_FILE=/sql/job-fluss.sql
  echo "waiting for Fluss coordinator..."
  for _ in $(seq 1 60); do
    if bash -c 'echo >/dev/tcp/fluss-coordinator/9123' 2>/dev/null; then
      echo "fluss coordinator reachable"
      break
    fi
    sleep 2
  done
fi

job_overview() {
  curl -sf "$JM/jobs/overview" 2>/dev/null || true
}

# Kafka-only job name contains camera_state. Dual-write job also writes
# Fluss PK tables. Skip only when the job matching this submit is RUNNING.
overview=$(job_overview)
job_running() {
  local needle="$1"
  local exclude="${2:-}"
  OVERVIEW="$overview" NEEDLE="$needle" EXCLUDE="$exclude" python3 - <<'PY'
import json, os, sys
overview = os.environ.get("OVERVIEW") or ""
needle = os.environ["NEEDLE"]
exclude = os.environ.get("EXCLUDE") or ""
try:
    jobs = json.loads(overview).get("jobs", [])
except Exception:
    sys.exit(1)
for job in jobs:
    name = job.get("name") or ""
    if job.get("state") == "RUNNING" and needle in name and (not exclude or exclude not in name):
        sys.exit(0)
sys.exit(1)
PY
}

cancel_running() {
  local needle="$1"
  local exclude="${2:-}"
  OVERVIEW="$overview" NEEDLE="$needle" EXCLUDE="$exclude" python3 - <<'PY'
import json, os
overview = os.environ.get("OVERVIEW") or ""
needle = os.environ["NEEDLE"]
exclude = os.environ.get("EXCLUDE") or ""
try:
    jobs = json.loads(overview).get("jobs", [])
except Exception:
    jobs = []
for job in jobs:
    name = job.get("name") or ""
    if job.get("state") == "RUNNING" and needle in name and (not exclude or exclude not in name):
        print(job["jid"])
PY
}

if [ "$FLUSS_SINK" = "1" ]; then
  if job_running 'fluss_bus_state'; then
    echo 'fluss current-state job already running; skipping submit'
    exit 0
  fi
  # A leftover Kafka-only job, or a Fluss job from before bus/train
  # PK tables, would occupy slots and skip the full migration.
  cancel_running 'camera_state' 'fluss_bus_state' | while read -r jid; do
    [ -n "$jid" ] || continue
    echo "cancelling previous current-state job $jid"
    curl -sf -X PATCH "$JM/jobs/$jid?mode=cancel" >/dev/null || true
  done || true
  sleep 5
else
  if job_running 'camera_state' 'fluss_camera_state'; then
    echo 'current-state job already running; skipping submit'
    exit 0
  fi
fi

job_is_running() {
  local needle="$1"
  curl -sf "$JM/jobs/overview" | NEEDLE="$needle" python3 -c '
import json, os, sys
needle = os.environ["NEEDLE"]
jobs = json.load(sys.stdin).get("jobs", [])
ok = any(j.get("state") == "RUNNING" and needle in (j.get("name") or "") for j in jobs)
sys.exit(0 if ok else 1)
'
}

for attempt in 1 2 3 4 5; do
  if /opt/flink/bin/sql-client.sh -f "$SQL_FILE"; then
    needle=camera_state
    [ "$FLUSS_SINK" = "1" ] && needle=fluss_bus_state
    for _ in $(seq 1 15); do
      if job_is_running "$needle"; then
        echo 'flink job submitted'
        exit 0
      fi
      sleep 2
    done
  fi
  echo "sql submit failed (attempt $attempt), retrying in 15s"
  sleep 15
done
echo 'flink job submission FAILED after retries'
exit 1
