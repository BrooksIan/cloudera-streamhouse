#!/usr/bin/env bash
# Phase 5.0 decision gate: disruption lookup + MCP discovery on the Fluss profile.
set -euo pipefail
cd "$(dirname "$0")/.."

echo "=== Phase 5.0 spike: Fluss disruption lookup + MCP discovery ==="

curl -sf http://localhost:8092/health | python3 -c 'import json,sys; d=json.load(sys.stdin); assert d.get("ok") is True, d; print("mcp health", d["server"])'

curl -sf http://localhost:8092/mcp -H 'Content-Type: application/json' \
  -d '{"jsonrpc":"2.0","id":1,"method":"tools/list"}' \
  | python3 -c '
import json,sys
tools=[t["name"] for t in json.load(sys.stdin)["result"]["tools"]]
need={"city_camera_state","city_corridor_history","agent_pending_actions"}
missing=sorted(need-set(tools))
assert not missing, missing
assert "agent_decide" in tools
print("mcp tools", len(tools), ",".join(tools))
'

docker compose --profile fluss exec -T flink-jobmanager python3 - <<'PY'
import json, os, urllib.request

lookup = (os.environ.get("FLUSS_LOOKUP_URL") or "http://fluss-lookup:8088").rstrip("/")

def get(path):
    with urllib.request.urlopen(lookup + path, timeout=8) as response:
        return json.loads(response.read().decode())

cameras = get("/cameras").get("cameras") or []
assert cameras, "no cameras in Fluss lookup"
camera_id = cameras[0]["camera_id"]
camera = get(f"/tables/cameras/{camera_id}")
assert camera.get("camera_id") == camera_id, camera

disruptions = get("/tables/disruptions").get("rows") or []
assert disruptions, "no disruptions in Fluss lookup"
disruption_id = disruptions[0]["disruption_id"]
disruption = get(f"/tables/disruptions/{disruption_id}")
assert disruption.get("disruption_id") == disruption_id, disruption

req = urllib.request.Request(
    "http://mcp:8092/mcp",
    data=json.dumps({
        "jsonrpc": "2.0", "id": 2, "method": "tools/call",
        "params": {"name": "city_camera_state", "arguments": {"camera_id": camera_id}},
    }).encode(),
    headers={"Content-Type": "application/json"},
)
with urllib.request.urlopen(req, timeout=8) as response:
    payload = json.loads(response.read().decode())
state = payload["result"]["structuredContent"]
assert state.get("ok") is True, state
assert state.get("camera_id") == camera_id, state

import flink_agents.api.resource as resource
assert hasattr(resource.ResourceType, "MCP_SERVER")
print(f"lookup_camera {camera_id} ok")
print(f"lookup_disruption {disruption_id} ok")
print(f"mcp city_camera_state freshness={state.get('freshness')} ossie={state.get('ossieModel')}")
print("flink_agents MCP_SERVER resource present")
PY

echo "SPIKE PASS"
