#!/bin/bash
# Submits the watchdog agent (PyFlink) to the cluster, then exits; the job
# runs detached. Idempotent: skips if the matching job is already running
# (re-running `compose up agent` must not stack duplicate jobs on the slots).
set -euo pipefail
sleep 5
JM=http://flink-jobmanager:8081
FLUSS_SINK="${FLUSS_SINK:-}"

if [ "$FLUSS_SINK" = "1" ]; then
  echo "waiting for Fluss coordinator..."
  for _ in $(seq 1 60); do
    if bash -c 'echo >/dev/tcp/fluss-coordinator/9123' 2>/dev/null; then
      echo "fluss coordinator reachable"
      break
    fi
    sleep 2
  done
fi

overview=$(curl -sf "$JM/jobs/overview" 2>/dev/null || true)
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
  if job_running 'fluss_agent_action'; then
    echo 'fluss agent job already running; skipping submit'
    exit 0
  fi
  cancel_running 'agent_actions' 'fluss_agent_action' | while read -r jid; do
    [ -n "$jid" ] || continue
    echo "cancelling kafka-only agent job $jid"
    curl -sf -X PATCH "$JM/jobs/$jid?mode=cancel" >/dev/null || true
  done || true
  sleep 5
else
  if job_running 'agent_actions' 'fluss_agent_action'; then
    echo 'agent job already running; skipping submit'
    exit 0
  fi
fi

for attempt in 1 2 3 4 5; do
  if /opt/flink/bin/flink run -py /agent/agent_job.py -pyfs /agent -m flink-jobmanager:8081; then
    echo 'agent job submitted'
    exit 0
  fi
  echo "agent submit failed (attempt $attempt), retrying in 15s"
  sleep 15
done
echo 'agent job submission FAILED after retries'
exit 1
