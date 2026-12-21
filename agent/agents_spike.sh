#!/bin/bash
# Phase 2.5 decision gate: can Flink Agents 0.4 run a ReAct job whose tool
# calls are real Fluss lookups on this cluster?
set -euo pipefail
JM=http://flink-jobmanager:8081

echo "=== Phase 2.5 spike: Flink Agents ReAct + Fluss lookup ==="
python3 -c 'import flink_agents, sys; print("flink_agents", getattr(flink_agents, "__version__", "present"), sys.version)'

overview=$(curl -sf "$JM/jobs/overview" || true)
OVERVIEW="$overview" python3 - <<'PY'
import json, os, urllib.request
overview = os.environ.get("OVERVIEW") or ""
try:
    jobs = json.loads(overview).get("jobs", [])
except Exception:
    jobs = []
jm = "http://flink-jobmanager:8081"
for job in jobs:
    if job.get("state") == "RUNNING":
        print(f"cancelling {job['jid']} {job.get('name','')[:80]}")
        urllib.request.urlopen(urllib.request.Request(
            f"{jm}/jobs/{job['jid']}?mode=cancel", method="PATCH"))
PY
sleep 8

/opt/flink/bin/flink run -py /agent/agents_spike.py -pyfs /agent -m flink-jobmanager:8081
echo "SPIKE SUBMITTED"
