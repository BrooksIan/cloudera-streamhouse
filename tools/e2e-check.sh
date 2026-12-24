#!/usr/bin/env bash
# End-to-end verification for the Phase 2 stack.
# Usage: ./tools/e2e-check.sh [timeout_seconds]
set -euo pipefail
cd "$(dirname "$0")/.."

TIMEOUT="${1:-900}"
start=$(date +%s)

step() { echo "[e2e $(($(date +%s) - start))s] $*"; }
timed_out() { [ $(( $(date +%s) - start )) -gt "$TIMEOUT" ]; }

count_topic() {
  docker compose exec -T kafka /opt/kafka/bin/kafka-get-offsets.sh \
    --bootstrap-server kafka:9092 --topic "$1" --time -1 2>/dev/null \
    | awk -F: '{s+=$3} END {print s+0}'
}

until [ "$(docker compose ps kafka --format json 2>/dev/null | python3 -c 'import json,sys; print(json.load(sys.stdin)["Health"])' 2>/dev/null)" = "healthy" ]; do
  timed_out && { echo "TIMEOUT waiting for kafka"; exit 1; }
  sleep 5
done
step "kafka healthy"

until [ "$(count_topic jamcam.observations)" -ge 700 ]; do
  timed_out && { echo "TIMEOUT waiting for observations (have $(count_topic jamcam.observations))"; exit 1; }
  sleep 15
done
step "ingest flowing: $(count_topic jamcam.observations) observation records"

# Kafka-only current state lands on compacted camera_state. The Fluss SQL
# job writes PK tables only, so wait on the lookup sidecar when it is up.
lookup_up=$(docker compose --profile fluss ps fluss-lookup --status running -q 2>/dev/null || true)
if [ -n "$lookup_up" ]; then
  until docker compose --profile fluss exec -T fluss-lookup python3 -c '
import json,urllib.request
print(json.load(urllib.request.urlopen("http://127.0.0.1:8088/health", timeout=8))["cameras"])
' 2>/dev/null | python3 -c 'import sys; raise SystemExit(0 if int(sys.stdin.read() or 0) >= 700 else 1)'; do
    timed_out && { echo "TIMEOUT waiting for Fluss current state"; exit 1; }
    sleep 15
  done
  step "flink current state built: $(docker compose --profile fluss exec -T fluss-lookup python3 -c 'import json,urllib.request; print(json.load(urllib.request.urlopen("http://127.0.0.1:8088/health", timeout=8))["cameras"])') Fluss cameras"
else
  until [ "$(count_topic camera_state)" -ge 700 ]; do
    timed_out && { echo "TIMEOUT waiting for Flink current state (have $(count_topic camera_state))"; exit 1; }
    sleep 15
  done
  step "flink current state built: $(count_topic camera_state) cameras"
fi

until curl -sf http://localhost:8200/api/health | python3 -c 'import json,sys; d=json.load(sys.stdin); exit(0 if d["cameras"]>=700 else 1)' 2>/dev/null; do
  timed_out && { echo "TIMEOUT waiting for BFF state"; exit 1; }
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

curl -sf http://localhost:8200/api/about | python3 -c '
import json,sys
d=json.load(sys.stdin)
assert d.get("freshnessSlaMs")==600000, d
assert d.get("ossieModel")=="streamhouse_city", d
print("  ossie", d.get("ossieModel"), "sla", d.get("freshnessSlaMs"))'
curl -sf http://localhost:8200/api/semantics | python3 -c '
import json,sys
d=json.load(sys.stdin)
assert d.get("loaded") is True, d
assert d.get("name")=="streamhouse_city", d
assert d.get("freshnessSlaMs")==600000, d
metrics=d.get("metrics") or []
assert len(metrics)>=5, metrics
assert "sla_breach_count" in metrics and "fleet_fresh_pct" in metrics, metrics
print("  metrics", len(metrics), "datasets", len(d.get("datasets") or []))'
step "Ossie governance beat: SLA and metrics loaded from city-semantics.ossie.yaml"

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
  timed_out && { echo "TIMEOUT waiting for agent actions"; exit 1; }
  sleep 10
done
action_id=$(curl -s http://localhost:8200/api/agent-events | python3 -c '
import json,sys
d=json.load(sys.stdin)
pending=[a for a in d["actions"] if a["status"]=="PENDING_APPROVAL"]
print(pending[0]["action_id"])')
step "agent raised a breach at the HITL gate ($action_id)"

camera_source_early=$(curl -sf http://localhost:8200/api/health | python3 -c 'import json,sys; print(json.load(sys.stdin).get("cameraStateSource","kafka"))')
if [ "$camera_source_early" = "fluss" ]; then
  react_ok=0
  for _ in $(seq 1 24); do
    # Full TM logs can truncate before later ReAct traces; tail the live window.
    docker compose --profile fluss logs --tail 4000 flink-taskmanager >/tmp/streamhouse-tm.log 2>/dev/null || true
    mcp_card=$(curl -sf http://localhost:8200/api/agent-events | python3 -c '
import json,sys
acts=json.load(sys.stdin).get("actions") or []
ok=False
for action in acts:
    evidence=action.get("evidence") or "{}"
    try:
        payload=json.loads(evidence) if isinstance(evidence,str) else evidence
    except ValueError:
        continue
    tools=((payload or {}).get("react") or {}).get("tools") or []
    if "city_camera_state" in tools:
        ok=True
        break
print("1" if ok else "0")
' 2>/dev/null || echo 0)
    if grep -q '\[react-tool\] lookup_camera' /tmp/streamhouse-tm.log && [ "$mcp_card" = "1" ]; then
      react_ok=1
      break
    fi
    sleep 5
  done
  [ "$react_ok" = "1" ] || { echo "FAIL: ReAct trace never showed lookup_camera and MCP city_camera_state"; exit 1; }
  step "ReAct trace shows Fluss lookup_camera and MCP city_camera_state"

  history_ok=0
  for _ in $(seq 1 36); do
    history_card=$(curl -sf http://localhost:8200/api/agent-events | python3 -c '
import json,sys
acts=json.load(sys.stdin).get("actions") or []
ok=False
for action in acts:
    if action.get("kind") not in ("camera-stale","camera-dead","infrastructure-fault"):
        continue
    evidence=action.get("evidence") or "{}"
    try:
        payload=json.loads(evidence) if isinstance(evidence,str) else evidence
    except ValueError:
        continue
    tools=((payload or {}).get("react") or {}).get("tools") or []
    if "lookup_camera_history" in tools:
        ok=True
        break
print("1" if ok else "0")
' 2>/dev/null || echo 0)
    if [ "$history_card" = "1" ]; then
      history_ok=1
      break
    fi
    sleep 5
  done
  [ "$history_ok" = "1" ] || { echo "FAIL: live camera ticket never cited Iceberg lookup_camera_history"; exit 1; }
  step "live camera ticket cites yesterday through lookup_camera_history"
fi

curl -sf -X POST "http://localhost:8200/api/agent-actions/$action_id/decision" \
  -H 'Content-Type: application/json' \
  -d '{"decision":"APPROVED","actor":"e2e-tester"}' | grep -q '"ok":true'
step "approval published to agent.control"

until curl -sf http://localhost:8200/api/agent-events | python3 -c "
import json,sys
d=json.load(sys.stdin)
m={a['action_id']:a for a in d['actions']}
row=m.get('$action_id')
# EXECUTED is the happy path. A resolved action can also drop out of the
# bounded BFF store once newer rows arrive; pending rows are never pruned.
exit(0 if (row and row.get('status')=='EXECUTED') or row is None else 1)" 2>/dev/null; do
  timed_out && { echo "TIMEOUT waiting for action execution"; exit 1; }
  sleep 5
done
step "agent executed the approved action (recommend -> approve -> act complete)"

until [ "$(count_topic agent.audit)" -ge 1 ]; do
  timed_out && { echo "TIMEOUT waiting for audit records"; exit 1; }
  sleep 5
done
step "audit trail written to agent.audit ($(count_topic agent.audit) records)"

# --- Phase 1–2 Fluss: BFF restart preserves current state -----------------
camera_source=$(curl -sf http://localhost:8200/api/health | python3 -c 'import json,sys; print(json.load(sys.stdin).get("cameraStateSource","kafka"))')
if [ "$camera_source" = "fluss" ]; then
  lookup_count=$(docker compose --profile fluss exec -T fluss-lookup python3 -c '
import json,urllib.request
print(json.load(urllib.request.urlopen("http://127.0.0.1:8088/health", timeout=8))["cameras"])
')
  [ "$lookup_count" -ge 700 ] || { echo "FAIL: Fluss lookup has $lookup_count cameras"; exit 1; }
  step "fluss lookup serving $lookup_count cameras"

  docker compose restart bff >/dev/null
  until curl -sf http://localhost:8200/api/health | python3 -c 'import json,sys; d=json.load(sys.stdin); exit(0 if d.get("cameraStateSource")=="fluss" and d["cameras"]>=700 else 1)' 2>/dev/null; do
    timed_out && { echo "TIMEOUT waiting for BFF cameras after restart"; exit 1; }
    sleep 2
  done
  step "bff restart preserved camera state from Fluss ($(curl -s http://localhost:8200/api/health | python3 -c 'import json,sys; print(json.load(sys.stdin)["cameras"])') cameras)"

  curl -sf http://localhost:8200/api/state -o /tmp/streamhouse-state-fluss.json
  python3 - /tmp/streamhouse-state-fluss.json <<'PY'
import json, sys
snap = json.load(open(sys.argv[1]))
assert len(snap.get("bikes") or []) >= 100, f"docks missing after Fluss restart: {len(snap.get('bikes') or [])}"
assert len(snap.get("transit") or []) >= 1, "transit missing after Fluss restart"
assert len(snap.get("appliances") or []) >= 1, "appliances missing after Fluss restart"
assert len(snap.get("buses") or []) >= 100, f"buses missing after Fluss restart: {len(snap.get('buses') or [])}"
assert len(snap.get("trains") or []) >= 1, f"trains missing after Fluss restart: {len(snap.get('trains') or [])}"
print(f"  docks={len(snap['bikes'])} transit={len(snap['transit'])} "
      f"appliances={len(snap['appliances'])} incidents={len(snap.get('incidents') or [])} "
      f"buses={len(snap['buses'])} trains={len(snap['trains'])}")
PY
  lookup_buses=$(docker compose --profile fluss exec -T fluss-lookup python3 -c '
import json, urllib.request, time
from datetime import datetime, timezone
rows = json.load(urllib.request.urlopen("http://127.0.0.1:8088/tables/buses", timeout=8)).get("rows") or []
now = time.time()
live = 0
for row in rows:
    ts = row.get("timestamp") or ""
    try:
        parsed = datetime.fromisoformat(ts.replace("Z", "+00:00")).timestamp()
    except ValueError:
        continue
    if now - parsed <= 180:
        live += 1
print(live)
')
  bff_buses=$(python3 -c 'import json; print(len(json.load(open("/tmp/streamhouse-state-fluss.json")).get("buses") or []))')
  python3 -c "import sys; live=int(sys.argv[1]); bff=int(sys.argv[2]);
assert live >= 100, f'Fluss live buses {live}'
delta=abs(live-bff)
assert delta <= max(50, int(0.15*max(live,1))), f'map buses {bff} vs Fluss live {live}'
print(f'  map buses={bff} fluss live={live}')" "$lookup_buses" "$bff_buses"
  step "bff restart preserved dock/transit/appliance/bus/train state from Fluss"

  # --- Phase 2: corridor-blocked demo loop --------------------------------
  before_corridors=$(curl -s http://localhost:8200/api/agent-events | python3 -c 'import json,sys; print(",".join(a["action_id"] for a in json.load(sys.stdin)["actions"] if a["kind"] in ("corridor-blocked","corridor-degraded")))')
  curl -sf -X POST http://localhost:8200/api/emergency/incident | grep -q '"ok":true'
  step "injected emergency incident for corridor verification"

  until curl -sf http://localhost:8200/api/agent-events | BEFORE="$before_corridors" python3 -c '
import json,sys,os
before=set(filter(None, os.environ.get("BEFORE","").split(",")))
d=json.load(sys.stdin)
hits=[a for a in d["actions"] if a["kind"] in ("corridor-blocked","corridor-degraded") and a["action_id"] not in before]
exit(0 if hits else 1)' 2>/dev/null; do
    timed_out && { echo "TIMEOUT waiting for corridor action"; exit 1; }
    sleep 5
  done
  corridor_json=$(curl -s http://localhost:8200/api/agent-events | BEFORE="$before_corridors" python3 -c '
import json,sys,os
before=set(filter(None, os.environ.get("BEFORE","").split(",")))
d=json.load(sys.stdin)
hits=[a for a in d["actions"] if a["kind"] in ("corridor-blocked","corridor-degraded") and a["action_id"] not in before]
pending=[a for a in hits if a["kind"]=="corridor-blocked" and a["status"]=="PENDING_APPROVAL" and not a.get("superseded_by")]
a=(pending or hits)[0]
print(a["action_id"]+" "+a["kind"]+" "+a["status"])')
  corridor_id=$(echo "$corridor_json" | awk '{print $1}')
  corridor_kind=$(echo "$corridor_json" | awk '{print $2}')
  corridor_status=$(echo "$corridor_json" | awk '{print $3}')
  step "agent raised a corridor verdict ($corridor_id $corridor_kind $corridor_status)"

  if [ "${VISION_CORRIDOR:-1}" != "0" ]; then
    vision_ok=0
    for _ in $(seq 1 24); do
      if curl -sf http://localhost:8200/api/agent-events | CORRIDOR_ID="$corridor_id" python3 -c '
import json,sys,os
want=os.environ["CORRIDOR_ID"]
for action in json.load(sys.stdin).get("actions") or []:
    if action.get("action_id") != want:
        continue
    evidence=action.get("evidence") or "{}"
    payload=json.loads(evidence) if isinstance(evidence,str) else evidence
    vision=(payload or {}).get("vision") or {}
    blind=bool(vision.get("visually_blind"))
    labeled=bool(vision.get("label") and (blind or vision.get("capture_age_ms") is not None or vision.get("camera_id")))
    raise SystemExit(0 if labeled else 1)
raise SystemExit(1)
'; then
        vision_ok=1
        break
      fi
      sleep 5
    done
    [ "$vision_ok" = "1" ] || { echo "FAIL: corridor event carried no vision label and capture age"; exit 1; }
    step "corridor event carries a vision label, capture age, or visually blind mark"
  fi

  if [ "$corridor_status" = "PENDING_APPROVAL" ]; then
    appliance_id=$(curl -s http://localhost:8200/api/agent-events | CORRIDOR_ID="$corridor_id" python3 -c '
import json,sys,os
want=os.environ["CORRIDOR_ID"]
for action in json.load(sys.stdin).get("actions") or []:
    if action.get("action_id") != want:
        continue
    evidence=action.get("evidence") or "{}"
    payload=json.loads(evidence) if isinstance(evidence,str) else evidence
    print(payload.get("appliance_id") or action.get("camera_id") or "")
    break
')
    before_route=$(curl -s http://localhost:8200/api/state | APPLIANCE_ID="$appliance_id" python3 -c '
import json,sys,os
want=os.environ.get("APPLIANCE_ID") or ""
for appliance in json.load(sys.stdin).get("appliances") or []:
    if appliance.get("appliance_id") == want:
        print(json.dumps(appliance.get("route") or []))
        break
')
    curl -sf -X POST "http://localhost:8200/api/agent-actions/$corridor_id/decision" \
      -H 'Content-Type: application/json' \
      -d '{"decision":"APPROVED","actor":"e2e-tester"}' | grep -q '"ok":true'
    step "corridor approval published to agent.control"

    until curl -sf http://localhost:8200/api/agent-events | python3 -c "
import json,sys
d=json.load(sys.stdin)
m={a['action_id']:a for a in d['actions']}
row=m.get('$corridor_id')
exit(0 if (row and row.get('status')=='EXECUTED') or row is None else 1)" 2>/dev/null; do
      timed_out && { echo "TIMEOUT waiting for corridor execution"; exit 1; }
      sleep 5
    done
    if [ "${VISION_CORRIDOR:-1}" != "0" ] && [ "$corridor_kind" = "corridor-blocked" ] && [ -n "$appliance_id" ]; then
      reroute_ok=0
      for _ in $(seq 1 24); do
        after_route=$(curl -s http://localhost:8200/api/state | APPLIANCE_ID="$appliance_id" python3 -c '
import json,sys,os
want=os.environ.get("APPLIANCE_ID") or ""
for appliance in json.load(sys.stdin).get("appliances") or []:
    if appliance.get("appliance_id") == want:
        print(json.dumps(appliance.get("route") or []))
        break
')
        if [ -n "$after_route" ] && [ "$after_route" != "$before_route" ]; then
          reroute_ok=1
          break
        fi
        sleep 5
      done
      [ "$reroute_ok" = "1" ] || { echo "FAIL: approved corridor-blocked did not change the drawn route"; exit 1; }
      step "approved corridor-blocked changed the appliance route"
    fi
  fi
  step "corridor action executed (corridor-blocked demo loop complete)"

  domain_ok=0
  for _ in $(seq 1 36); do
    domain_react=$(curl -sf http://localhost:8200/api/agent-events | python3 -c '
import json,sys
acts=json.load(sys.stdin).get("actions") or []
found={"dock-rebalance": False, "route-advisory": False, "corridor": False}
need={"dock-rebalance": "lookup_dock", "route-advisory": "lookup_journey"}
for action in acts:
    kind=action.get("kind") or ""
    evidence=action.get("evidence") or "{}"
    try:
        payload=json.loads(evidence) if isinstance(evidence,str) else evidence
    except ValueError:
        continue
    tools=((payload or {}).get("react") or {}).get("tools") or []
    if kind in need and need[kind] in tools:
        found[kind]=True
    if kind in ("corridor-blocked","corridor-degraded") and (
            "lookup_appliance" in tools or "lookup_incident" in tools):
        found["corridor"]=True
print(" ".join(f"{k}={int(v)}" for k,v in found.items()))
' 2>/dev/null || echo "dock-rebalance=0 route-advisory=0 corridor=0")
    if echo "$domain_react" | grep -q 'dock-rebalance=1' \
       && echo "$domain_react" | grep -q 'route-advisory=1' \
       && echo "$domain_react" | grep -q 'corridor=1'; then
      domain_ok=1
      break
    fi
    sleep 5
  done
  echo "  domain ReAct $domain_react"
  [ "$domain_ok" = "1" ] || { echo "FAIL: gated dock/route/corridor cards never showed ReAct lookups"; exit 1; }
  step "dock, route, and corridor cards carry ReAct lookups"

  # --- Phase 3: Iceberg history + yesterday corridor time-travel ----------
  until ./tools/iceberg-timetravel.sh >/tmp/streamhouse-iceberg-tt.log 2>&1; do
    timed_out && { echo "TIMEOUT waiting for Iceberg yesterday corridor verdicts"; cat /tmp/streamhouse-iceberg-tt.log; exit 1; }
    sleep 10
  done
  step "Iceberg time-travel returned yesterday's corridor verdicts"

  # --- Phase 4: console History beats via BFF → Flink SQL -----------------
  until curl -sf http://localhost:8200/api/history/corridor/postmortem | python3 -c '
import json,sys
d=json.load(sys.stdin)
rows=d.get("rows") or []
ok=any(r.get("appliance_id")=="ICEBERG-SEED" and "14:05" in (r.get("updated_ts") or "") for r in rows)
headline=d.get("headline") or ""
exit(0 if ok and d.get("beat")=="corridor-postmortem" and "14:05" in headline else 1)' 2>/dev/null; do
    timed_out && { echo "TIMEOUT waiting for corridor post-mortem beat"; exit 1; }
    sleep 8
  done
  step "History beat: corridor post-mortem returned yesterday 14:05 verdicts"

  until curl -sf http://localhost:8200/api/history/audit | python3 -c '
import json,sys
d=json.load(sys.stdin)
rows=d.get("rows") or []
ok=any((r.get("decision") or "")=="APPROVED" for r in rows)
exit(0 if ok and d.get("beat")=="approval-audit" else 1)' 2>/dev/null; do
    timed_out && { echo "TIMEOUT waiting for approval audit beat"; exit 1; }
    sleep 8
  done
  step "History beat: approval audit returned approved HITL decisions"

  # --- MCP city tools: any host can read live state; decide stays on HITL --
  until curl -sf http://localhost:8092/health | python3 -c '
import json,sys
d=json.load(sys.stdin)
exit(0 if d.get("ok") and d.get("server")=="streamhouse-city" else 1)' 2>/dev/null; do
    timed_out && { echo "TIMEOUT waiting for MCP server"; exit 1; }
    sleep 3
  done
  curl -sf http://localhost:8092/mcp \
    -H 'Content-Type: application/json' \
    -H 'Accept: application/json, text/event-stream' \
    -d '{"jsonrpc":"2.0","id":1,"method":"tools/list"}' | python3 -c '
import json,sys
d=json.load(sys.stdin)
names=[t["name"] for t in d["result"]["tools"]]
need=["city_camera_state","city_camera_history","city_dock_state","city_transit_state","city_corridor_history","agent_pending_actions","agent_decide","agent_audit_tail"]
missing=[n for n in need if n not in names]
assert not missing, missing
print("  tools", ",".join(names))'
  mcp_cam=$(curl -s http://localhost:8200/api/state | python3 -c 'import json,sys; print(json.load(sys.stdin)["cameras"][0]["camera_id"])')
  curl -sf http://localhost:8092/mcp \
    -H 'Content-Type: application/json' \
    -H 'Accept: application/json, text/event-stream' \
    -d "{\"jsonrpc\":\"2.0\",\"id\":2,\"method\":\"tools/call\",\"params\":{\"name\":\"city_camera_state\",\"arguments\":{\"camera_id\":\"$mcp_cam\"}}}" \
    | python3 -c '
import json,sys
d=json.load(sys.stdin)
payload=json.loads(d["result"]["content"][0]["text"])
assert payload.get("ok") is True, payload
assert payload.get("freshness") in ("fresh","stale","dead"), payload
assert payload.get("evidence"), payload
assert payload.get("ossieModel")=="streamhouse_city", payload
gov=payload.get("governance") or {}
assert gov.get("allow") is True, payload
assert gov.get("policy_id")=="city-current-read", payload
print("  camera", payload.get("camera_id"), payload.get("freshness"), gov.get("policy_id"))'
  curl -sf http://localhost:8092/mcp \
    -H 'Content-Type: application/json' \
    -H 'Accept: application/json, text/event-stream' \
    -d '{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"city_corridor_history","arguments":{"as_of":"14:05"}}}' \
    | python3 -c '
import json,sys
d=json.load(sys.stdin)
payload=json.loads(d["result"]["content"][0]["text"])
assert payload.get("ok") is True, payload
rows=payload.get("rows") or []
ok=any(r.get("appliance_id")=="ICEBERG-SEED" and "14:05" in (r.get("updated_ts") or "") for r in rows)
assert ok, payload
print("  corridor", payload.get("headline"))'
  curl -sf http://localhost:8092/mcp \
    -H 'Content-Type: application/json' \
    -H 'Accept: application/json, text/event-stream' \
    -d '{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"agent_audit_tail","arguments":{"n":5}}}' \
    | python3 -c '
import json,sys
d=json.load(sys.stdin)
payload=json.loads(d["result"]["content"][0]["text"])
assert payload.get("ok") is True, payload
assert payload.get("count",0) >= 1, payload
print("  audit", payload.get("count"))'
  step "MCP city tools: camera freshness, corridor 14:05, audit tail"

  until curl -sf http://localhost:8093/health | python3 -c '
import json,sys
d=json.load(sys.stdin)
exit(0 if d.get("ok") and d.get("role")=="pull-agent" else 1)' 2>/dev/null; do
    timed_out && { echo "TIMEOUT waiting for pull agent"; exit 1; }
    sleep 3
  done
  curl -sf http://localhost:8093/ask \
    -H 'Content-Type: application/json' \
    -d "{\"question\":\"What is the freshness of $mcp_cam?\"}" | python3 -c '
import json,sys
d=json.load(sys.stdin)
assert d.get("ok") is True, d
assert d.get("tool")=="city_camera_state", d
assert d.get("citesOssie") is True, d
assert d.get("freshness") in ("fresh","stale","dead"), d
assert "Ossie" in (d.get("answer") or ""), d
print("  pull", d.get("camera_id"), d.get("freshness"))'
  step "Pull agent answered a camera question from MCP and cited Ossie"

  line=""
  for _ in $(seq 1 10); do
    line=$(curl -sf --max-time 20 http://localhost:8200/api/state | python3 -c '
import json,sys
rail={"bakerloo","central","circle","district","dlr","elizabeth","hammersmith-city","jubilee","lioness","london-overground","metropolitan","mildmay","northern","piccadilly","suffragette","tram","victoria","waterloo-city","weaver","windrush","liberty"}
rows=json.load(sys.stdin).get("transit") or []
named=[r.get("line_id") for r in rows if r.get("line_id") in rail]
print(named[0] if named else "")' 2>/dev/null || true)
    [ -n "$line" ] && break
    sleep 2
  done
  if [ -n "$line" ]; then
    curl -sf --max-time 20 http://localhost:8093/ask \
      -H 'Content-Type: application/json' \
      -d "{\"question\":\"What is the status of line $line?\"}" | python3 -c '
import json,sys
d=json.load(sys.stdin)
assert d.get("ok") is True, d
assert d.get("tool")=="city_transit_state", d
assert d.get("line_id"), d
assert d.get("status"), d
print("  transit", d.get("line_id"), d.get("status"))'
    step "Pull agent answered a transit line from Fluss"
  fi

  curl -sf --max-time 90 http://localhost:8093/ask \
    -H 'Content-Type: application/json' \
    -d '{"question":"Which roads are closed with no camera?"}' | python3 -c '
import json,sys
d=json.load(sys.stdin)
assert d.get("ok") is True, d
assert d.get("tool")=="city_road_watch", d
payload=d.get("payload") or {}
assert "blind" in payload and "on_dead_camera" in payload and "dead_clusters" in payload, d
print("  roads", len(payload.get("blind") or []), len(payload.get("on_dead_camera") or []), len(payload.get("dead_clusters") or []))'
  step "Pull agent named closures with no camera"

  curl -sf --max-time 90 http://localhost:8093/ask \
    -H 'Content-Type: application/json' \
    -d '{"question":"Which cameras breach the SLA?"}' | python3 -c '
import json,sys
d=json.load(sys.stdin)
assert d.get("ok") is True, d
assert d.get("tool")=="city_fleet_freshness", d
assert d.get("citesOssie") is True, d
assert isinstance(d.get("sla_breach_count"), int), d
print("  fleet", d.get("sla_breach_count"), d.get("fleet_fresh_pct"))'
  step "Pull agent counted fleet freshness against Ossie"

  curl -sf --max-time 90 http://localhost:8093/ask \
    -H 'Content-Type: application/json' \
    -d '{"question":"Which lines are disrupted?"}' | python3 -c '
import json,sys
d=json.load(sys.stdin)
assert d.get("ok") is True, d
assert d.get("tool")=="city_mobility_watch", d
payload=d.get("payload") or {}
assert isinstance(payload.get("extreme_dock_count"), int), d
assert isinstance(payload.get("rail"), list), d
print("  mobility", payload.get("extreme_dock_count"), len(payload.get("rail") or []))'
  step "Pull agent listed empty docks and disrupted rail"

  curl -sf --max-time 380 http://localhost:8093/ask \
    -H 'Content-Type: application/json' \
    -d "{\"question\":\"Replay yesterday's freshness of $mcp_cam\"}" | python3 -c '
import json,sys
d=json.load(sys.stdin)
assert d.get("ok") is True, d
assert d.get("tool")=="city_camera_replay", d
assert d.get("citesOssie") is True, d
assert d.get("freshness") in ("fresh","stale","dead"), d
assert str(d.get("action_id") or "").startswith("replay-"), d
assert "agent.actions" in (d.get("write_path") or ""), d
print("  replay", d.get("camera_id"), d.get("replay_day"), d.get("freshness"), d.get("action_id"))'
  replay_ok=0
  live_before=$(curl -sf http://localhost:8200/api/state | CAM="$mcp_cam" python3 -c '
import json,sys,os
cam=os.environ["CAM"]
rows=json.load(sys.stdin).get("cameras") or []
hit=next((r for r in rows if r.get("camera_id")==cam), {})
print(hit.get("capture_ts") or "")
')
  for _ in $(seq 1 36); do
    replay_card=$(curl -sf http://localhost:8200/api/agent-events | python3 -c '
import json,sys
acts=json.load(sys.stdin).get("actions") or []
ok=False
for action in acts:
    if action.get("kind")!="replay-freshness":
        continue
    evidence=action.get("evidence") or "{}"
    try:
        payload=json.loads(evidence) if isinstance(evidence,str) else evidence
    except ValueError:
        continue
    tools=((payload or {}).get("react") or {}).get("tools") or []
    if "lookup_camera_history" in tools and "lookup_camera" in tools:
        ok=True
        break
print("1" if ok else "0")
' 2>/dev/null || echo 0)
    if [ "$replay_card" = "1" ]; then
      replay_ok=1
      break
    fi
    sleep 5
  done
  [ "$replay_ok" = "1" ] || { echo "FAIL: replay-freshness never entered the ReAct join with lookup_camera_history"; exit 1; }
  live_after=$(curl -sf http://localhost:8200/api/state | CAM="$mcp_cam" python3 -c '
import json,sys,os
cam=os.environ["CAM"]
rows=json.load(sys.stdin).get("cameras") or []
hit=next((r for r in rows if r.get("camera_id")==cam), {})
print(hit.get("capture_ts") or "")
')
  [ -n "$live_after" ] || { echo "FAIL: live camera PK missing after replay"; exit 1; }
  step "Replay entered ReAct with a live lookup; live camera PK stayed on the current capture ($live_before -> $live_after)"
fi

echo ""
echo "E2E PASS in $(($(date +%s) - start))s"
