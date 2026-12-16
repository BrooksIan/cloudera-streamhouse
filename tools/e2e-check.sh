#!/usr/bin/env bash
# End-to-end verification for the Phase 1 stack.
# Usage: ./tools/e2e-check.sh [timeout_seconds]
set -euo pipefail
cd "$(dirname "$0")/.."

TIMEOUT="${1:-900}"
start=$(date +%s)

step() { echo "[e2e $(($(date +%s) - start))s] $*"; }

count_topic() {
  docker compose exec -T kafka /opt/kafka/bin/kafka-get-offsets.sh \
    --bootstrap-server kafka:9092 --topic "$1" --time -1 2>/dev/null \
    | awk -F: '{s+=$3} END {print s+0}'
}

until [ "$(docker compose ps kafka --format json 2>/dev/null | python3 -c 'import json,sys; print(json.load(sys.stdin)["Health"])' 2>/dev/null)" = "healthy" ]; do
  [ "$(date +%s)" -gt $(( $(date +%s) + TIMEOUT )) ] && { echo "TIMEOUT waiting for kafka"; exit 1; }
  sleep 5
done
step "kafka healthy"

until [ "$(count_topic jamcam.observations)" -ge 700 ]; do
  [ "$(date +%s)" -gt $(( $(date +%s) + TIMEOUT )) ] && { echo "TIMEOUT waiting for observations (have $(count_topic jamcam.observations))"; exit 1; }
  sleep 15
done
step "ingest flowing: $(count_topic jamcam.observations) observation records"

until [ "$(count_topic camera_state)" -ge 700 ]; do
  [ "$(date +%s)" -gt $(( $(date +%s) + TIMEOUT )) ] && { echo "TIMEOUT waiting for Flink current state (have $(count_topic camera_state))"; exit 1; }
  sleep 15
done
step "flink current state built: $(count_topic camera_state) cameras"

until curl -sf http://localhost:8200/api/health | python3 -c 'import json,sys; d=json.load(sys.stdin); exit(0 if d["cameras"]>=700 else 1)' 2>/dev/null; do
  [ "$(date +%s)" -gt $(( $(date +%s) + TIMEOUT )) ] && { echo "TIMEOUT waiting for BFF state"; exit 1; }
  sleep 5
done
step "bff serving $(curl -s http://localhost:8200/api/health | python3 -c 'import json,sys; print(json.load(sys.stdin)["cameras"])') cameras"

curl -sf http://localhost:8200/api/state -o /tmp/streamhouse-state.json
python3 - /tmp/streamhouse-state.json <<'PY'
import json, sys
snap = json.load(open(sys.argv[1]))
stats = snap["stats"]
assert stats["total"] >= 700, f"fleet too small: {stats}"
# slaBreaches covers everything not fresh (stale + dead/unavailable)
assert stats["slaBreaches"] == stats["total"] - stats["fresh"], f"inconsistent stats: {stats}"
assert stats["stale"] <= stats["slaBreaches"], f"inconsistent stats: {stats}"
print(f"  fleet={stats['total']} fresh={stats['fresh']} stale={stats['stale']} "
      f"breaches={stats['slaBreaches']} p95={stats['p95StalenessMs']}ms")
PY
step "SLA strip math consistent"

# SSE delivers a snapshot frame
sse_frame=$(curl -sfN --max-time 10 http://localhost:8200/api/events 2>/dev/null | head -c 200 || true)
echo "$sse_frame" | grep -q "event: snapshot"
step "SSE stream live"

# Image proxy enforces attribution
first_cam=$(curl -s http://localhost:8200/api/state | python3 -c 'import json,sys; print(json.load(sys.stdin)["cameras"][0]["camera_id"])')
curl -sf "http://localhost:8200/api/camera-image/$first_cam" -o /tmp/jamcam.jpg -D /tmp/jamcam.headers
grep -qi "X-Attribution: Transport for London" /tmp/jamcam.headers
step "image proxy serves TfL frame with attribution header ($(wc -c </tmp/jamcam.jpg) bytes)"

# --- Phase 3: watchdog agent + HITL gate -----------------------------------
until curl -sf http://localhost:8200/api/agent-events | python3 -c '
import json,sys
d=json.load(sys.stdin)
pending=[a for a in d["actions"] if a["status"]=="PENDING_APPROVAL"]
exit(0 if pending else 1)' 2>/dev/null; do
  [ "$(date +%s)" -gt $(( $(date +%s) + TIMEOUT )) ] && { echo "TIMEOUT waiting for agent actions"; exit 1; }
  sleep 10
done
action_id=$(curl -s http://localhost:8200/api/agent-events | python3 -c '
import json,sys
d=json.load(sys.stdin)
pending=[a for a in d["actions"] if a["status"]=="PENDING_APPROVAL"]
print(pending[0]["action_id"])')
step "agent raised a breach at the HITL gate ($action_id)"

curl -sf -X POST "http://localhost:8200/api/agent-actions/$action_id/decision" \
  -H 'Content-Type: application/json' \
  -d '{"decision":"APPROVED","actor":"e2e-tester"}' | grep -q '"ok":true'
step "approval published to agent.control"

until curl -sf http://localhost:8200/api/agent-events | python3 -c "
import json,sys
d=json.load(sys.stdin)
m={a['action_id']:a for a in d['actions']}
exit(0 if m.get('$action_id',{}).get('status')=='EXECUTED' else 1)" 2>/dev/null; do
  [ "$(date +%s)" -gt $(( $(date +%s) + TIMEOUT )) ] && { echo "TIMEOUT waiting for action execution"; exit 1; }
  sleep 5
done
step "agent executed the approved action (recommend -> approve -> act complete)"

until [ "$(count_topic agent.audit)" -ge 1 ]; do
  [ "$(date +%s)" -gt $(( $(date +%s) + TIMEOUT )) ] && { echo "TIMEOUT waiting for audit records"; exit 1; }
  sleep 5
done
step "audit trail written to agent.audit ($(count_topic agent.audit) records)"

echo ""
echo "E2E PASS in $(($(date +%s) - start))s"
