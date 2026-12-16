#!/bin/bash
# Submits the watchdog agent (PyFlink) to the cluster, then exits; the job
# runs detached. Idempotent: skips if the job is already running (re-running
# `compose up agent` must not stack duplicate jobs on the slots).
set -euo pipefail
sleep 5
JM=http://flink-jobmanager:8081
running=$(curl -sf "$JM/jobs/overview" 2>/dev/null | python3 -c "
import json,sys
try:
    d=json.load(sys.stdin)
    print(any(j['name']=='streamhouse-watchdog-agent' and j['state']=='RUNNING' for j in d['jobs']))
except Exception:
    print(False)")
if [ "$running" = "True" ]; then
  echo 'agent job already running; skipping submit'
  exit 0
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
