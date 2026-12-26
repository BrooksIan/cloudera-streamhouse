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
  if [ "${FLUSS_PARTIAL:-1}" = "0" ]; then
    SQL_FILE=/sql/job-fluss-full.sql
  fi
  echo "waiting for Fluss coordinator..."
  for _ in $(seq 1 60); do
    if bash -c 'echo >/dev/tcp/fluss-coordinator/9123' 2>/dev/null; then
      echo "fluss coordinator reachable"
      break
    fi
    sleep 2
  done
  echo "ensuring 6.7 partial-update columns..."
  for stmt in \
    "ALTER TABLE fluss.fluss.fluss_camera_state ADD last_action_id STRING" \
    "ALTER TABLE fluss.fluss.fluss_camera_state ADD last_kind STRING" \
    "ALTER TABLE fluss.fluss.fluss_camera_state ADD last_status STRING" \
    "ALTER TABLE fluss.fluss.fluss_camera_state ADD last_ticket_ts STRING" \
    "ALTER TABLE fluss.fluss.fluss_camera_state ADD correlation STRING" \
    "ALTER TABLE fluss.fluss.fluss_camera_state ADD vision_label STRING" \
    "ALTER TABLE fluss.fluss.fluss_camera_state ADD vision_caption STRING" \
    "ALTER TABLE fluss.fluss.fluss_camera_state ADD vision_camera_id STRING" \
    "ALTER TABLE fluss.fluss.fluss_camera_state ADD vision_ts STRING" \
    "ALTER TABLE fluss.fluss.fluss_corridor_state ADD disruption_id STRING" \
    "ALTER TABLE fluss.fluss.fluss_corridor_state ADD vision_label STRING" \
    "ALTER TABLE fluss.fluss.fluss_corridor_state ADD vision_caption STRING" \
    "ALTER TABLE fluss.fluss.fluss_corridor_state ADD vision_camera_id STRING" \
    "ALTER TABLE fluss.fluss.fluss_corridor_state ADD vision_ts STRING" \
    "ALTER TABLE fluss.fluss.fluss_camera_state SET ('table.log.ttl' = '1 d', 'table.log.local-ttl' = '2 h')" \
    "ALTER TABLE fluss.fluss.fluss_disruption_state SET ('table.log.ttl' = '1 d', 'table.log.local-ttl' = '2 h')" \
    "ALTER TABLE fluss.fluss.fluss_weather_state SET ('table.log.ttl' = '1 d', 'table.log.local-ttl' = '2 h')" \
    "ALTER TABLE fluss.fluss.fluss_air_state SET ('table.log.ttl' = '1 d', 'table.log.local-ttl' = '2 h')" \
    "ALTER TABLE fluss.fluss.fluss_dock_state SET ('table.log.ttl' = '1 d', 'table.log.local-ttl' = '2 h')" \
    "ALTER TABLE fluss.fluss.fluss_transit_state SET ('table.log.ttl' = '1 d', 'table.log.local-ttl' = '2 h')" \
    "ALTER TABLE fluss.fluss.fluss_appliance_state SET ('table.log.ttl' = '1 d', 'table.log.local-ttl' = '2 h')" \
    "ALTER TABLE fluss.fluss.fluss_incident_state SET ('table.log.ttl' = '1 d', 'table.log.local-ttl' = '2 h')" \
    "ALTER TABLE fluss.fluss.fluss_bus_state SET ('table.log.ttl' = '1 d', 'table.log.local-ttl' = '2 h')" \
    "ALTER TABLE fluss.fluss.fluss_train_state SET ('table.log.ttl' = '1 d', 'table.log.local-ttl' = '2 h')" \
    "ALTER TABLE fluss.fluss.fluss_agent_action SET ('table.log.ttl' = '1 d', 'table.log.local-ttl' = '2 h')" \
    "ALTER TABLE fluss.fluss.fluss_corridor_state SET ('table.log.ttl' = '1 d', 'table.log.local-ttl' = '2 h')" \
    "CREATE TABLE IF NOT EXISTS fluss.fluss.fluss_entity_action (camera_id STRING, action_id STRING, common_name STRING, kind STRING, evidence STRING, recommendation STRING, status STRING, updated_ts STRING, PRIMARY KEY (camera_id, action_id) NOT ENFORCED) WITH ('bucket.num' = '4', 'bucket.key' = 'camera_id', 'table.log.ttl' = '1 d', 'table.log.local-ttl' = '2 h')"
  do
    printf '%s\n' \
      "CREATE CATALOG fluss WITH ('type' = 'fluss', 'bootstrap.servers' = 'fluss-coordinator:9123');" \
      "$stmt;" >/tmp/fluss-alter-one.sql
    /opt/flink/bin/sql-client.sh -f /tmp/fluss-alter-one.sql >/tmp/fluss-alter-one.out 2>&1 || true
    if grep -q 'already exists' /tmp/fluss-alter-one.out; then
      echo "column already present: $stmt"
    elif grep -q 'Execute statement succeeded' /tmp/fluss-alter-one.out; then
      echo "altered: $stmt"
    else
      echo "alter skipped or pending: $stmt"
      tail -5 /tmp/fluss-alter-one.out || true
    fi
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
