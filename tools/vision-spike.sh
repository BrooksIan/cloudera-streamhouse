#!/usr/bin/env bash
# Phase 5.6 decision gate: fetch one JamCam still from the TaskManager,
# label it, and confirm a corridor event carries the vision stamp.
set -euo pipefail
cd "$(dirname "$0")/.."

echo "=== Phase 5.6 spike: JamCam still + corridor vision label ==="

docker compose --profile fluss exec -T flink-taskmanager python3 - <<'PY'
import json, time, urllib.request

base = "http://fluss-lookup:8088"
camera_id = "JamCams_00001.01403"
started = time.time()
with urllib.request.urlopen(f"{base}/tables/cameras/{camera_id}", timeout=12) as response:
    camera = json.loads(response.read().decode())
image_url = camera.get("image_url")
video_url = camera.get("video_url")
assert image_url, camera
request = urllib.request.Request(image_url, headers={"User-Agent": "streamhouse-demo/1.0"})
with urllib.request.urlopen(request, timeout=8) as response:
    still = response.read()
    content_type = response.headers.get("Content-Type")
assert still[:2] == b"\xff\xd8", "still is not JPEG"
# SOF scan without importing agent code on the TM image path.
width = height = None
index = 2
while index + 9 < len(still):
    if still[index] != 0xFF:
        index += 1
        continue
    marker = still[index + 1]
    if marker in (0xC0, 0xC1, 0xC2):
        height = int.from_bytes(still[index + 5:index + 7], "big")
        width = int.from_bytes(still[index + 7:index + 9], "big")
        break
    if marker in (0xD8, 0xD9) or 0xD0 <= marker <= 0xD7:
        index += 2
        continue
    length = int.from_bytes(still[index + 2:index + 4], "big")
    index += 2 + length
assert width and height, "could not read JPEG size"
clip_ok = False
if video_url:
    head = urllib.request.Request(video_url, method="HEAD", headers={"User-Agent": "streamhouse-demo/1.0"})
    with urllib.request.urlopen(head, timeout=8) as response:
        clip_ok = response.status == 200
elapsed_ms = int((time.time() - started) * 1000)
print(f"camera {camera_id} still {width}x{height} bytes={len(still)} type={content_type}")
print(f"clip_ok={clip_ok} capture_ts={camera.get('capture_ts')} elapsed_ms={elapsed_ms}")
assert elapsed_ms < 15000, elapsed_ms
assert width >= 300 and height >= 200, (width, height)
print("SPIKE FETCH PASS")
PY

echo "waiting for a corridor event with a vision label..."
ok=0
for _ in $(seq 1 36); do
  hit=$(curl -sf --max-time 20 http://localhost:8200/api/agent-events | python3 -c '
import json,sys
acts=json.load(sys.stdin).get("actions") or []
for action in acts:
    if action.get("kind") not in ("corridor-blocked","corridor-degraded"):
        continue
    evidence=action.get("evidence") or "{}"
    try:
        payload=json.loads(evidence) if isinstance(evidence,str) else evidence
    except ValueError:
        continue
    vision=(payload or {}).get("vision") or {}
    if vision.get("label") and vision.get("capture_age_ms") is not None:
        print(action.get("action_id"), action.get("kind"), action.get("status"),
              vision.get("label"), vision.get("capture_age_ms"), vision.get("camera_id"),
              vision.get("model"))
        break
' 2>/dev/null || true)
  if [ -n "$hit" ]; then
    echo "corridor vision $hit"
    ok=1
    break
  fi
  sleep 5
done

if [ "$ok" != "1" ]; then
  echo "no corridor vision stamp yet; injecting a demo incident"
  curl -sf -X POST http://localhost:8200/api/emergency/incident | grep -q '"ok":true'
  for _ in $(seq 1 36); do
    hit=$(curl -sf --max-time 20 http://localhost:8200/api/agent-events | python3 -c '
import json,sys
acts=json.load(sys.stdin).get("actions") or []
for action in acts:
    if action.get("kind") not in ("corridor-blocked","corridor-degraded"):
        continue
    evidence=action.get("evidence") or "{}"
    try:
        payload=json.loads(evidence) if isinstance(evidence,str) else evidence
    except ValueError:
        continue
    vision=(payload or {}).get("vision") or {}
    if vision.get("label") and vision.get("capture_age_ms") is not None:
        print(action.get("action_id"), action.get("kind"), action.get("status"),
              vision.get("label"), vision.get("capture_age_ms"), vision.get("camera_id"),
              vision.get("model"))
        break
' 2>/dev/null || true)
    if [ -n "$hit" ]; then
      echo "corridor vision $hit"
      ok=1
      break
    fi
    sleep 5
  done
fi

[ "$ok" = "1" ] || { echo "SPIKE FAIL: no corridor event carried a vision label and capture age"; exit 1; }
echo "SPIKE PASS"
