#!/usr/bin/env bash
# Collect Fluss/Flink serving and checkpoint numbers, including the
# TaskManager native lookup path added in phase 6.1 and the BFF
# changelog follow path added in phase 6.3.
# Does not restart jobs. Agent and BFF restart timings stay manual.
# Usage: ./tools/fluss-baseline.sh
set -euo pipefail
cd "$(dirname "$0")/.."

python3 - <<'PY'
import json, subprocess, time, urllib.request

def sh(args):
    return subprocess.check_output(args, text=True)

def jm(path):
    return json.loads(sh([
        "docker", "compose", "--profile", "fluss", "exec", "-T", "flink-jobmanager",
        "curl", "-sf", f"http://localhost:8081{path}",
    ]))

def pct(values, p):
    ordered = sorted(values)
    k = (len(ordered) - 1) * p / 100.0
    lo = int(k)
    hi = min(lo + 1, len(ordered) - 1)
    if lo == hi:
        return ordered[lo]
    return ordered[lo] + (ordered[hi] - ordered[lo]) * (k - lo)

jobs = [j for j in jm("/jobs/overview")["jobs"] if j.get("state") == "RUNNING"]

def find(pred):
    for job in jobs:
        if pred(job.get("name") or ""):
            return job
    return None

sql = find(lambda name: "fluss_bus_state" in name or "fluss_dock_state" in name)
agent = find(lambda name: "fluss_agent_action" in name)
iceberg = find(lambda name: name.startswith("insert-into_iceberg"))

def ckpt(jid):
    data = jm(f"/jobs/{jid}/checkpoints")
    latest = (data.get("latest") or {}).get("completed") or {}
    return {
        "counts": data.get("counts"),
        "state_size": latest.get("state_size"),
        "duration_ms": latest.get("end_to_end_duration"),
    }

def subtask(jid, needle):
    detail = jm(f"/jobs/{jid}")
    for vertex in detail.get("vertices", []):
        name = vertex.get("name") or ""
        if needle not in name:
            continue
        raw = sh([
            "docker", "compose", "--profile", "fluss", "exec", "-T", "flink-jobmanager",
            "curl", "-sf",
            f"http://localhost:8081/jobs/{jid}/vertices/{vertex['id']}/subtasks/0/metrics"
            "?get=numRecordsIn,numRecordsOut,busyTimeMsPerSecond,idleTimeMsPerSecond,backPressuredTimeMsPerSecond",
        ])
        mets = {m["id"]: m["value"] for m in json.loads(raw)}
        return {"name": name[:140], "metrics": mets}
    return None

print("collecting Flink metrics...", flush=True)
flink = {
    "sql": None if not sql else {
        "jid": sql["jid"],
        "checkpoints": ckpt(sql["jid"]),
        "camera_fluss_sink": subtask(sql["jid"], "Sink(fluss.fluss_camera_state)"),
        "camera_kafka_sink": subtask(sql["jid"], "camera_state[4]"),
    },
    "agent": None if not agent else {
        "jid": agent["jid"],
        "checkpoints": ckpt(agent["jid"]),
        "observations": subtask(agent["jid"], "observations"),
        "react": subtask(agent["jid"], "ReActAgent"),
    },
    "iceberg": None if not iceberg else {
        "jid": iceberg["jid"],
        "checkpoints": ckpt(iceberg["jid"]),
    },
}

print("timing TaskManager lookup hop...", flush=True)
tm_code = r"""
import json, time, urllib.request
xs = []
for _ in range(15):
    t0 = time.perf_counter()
    with urllib.request.urlopen("http://fluss-lookup:8088/tables/cameras/JamCams_00001.01403", timeout=10) as response:
        response.read()
    xs.append((time.perf_counter() - t0) * 1000)
print(json.dumps(xs))
"""
tm_xs = json.loads(sh([
    "docker", "compose", "--profile", "fluss", "exec", "-T", "flink-taskmanager",
    "python3", "-c", tm_code,
]))

print("timing TaskManager native Fluss lookup...", flush=True)
native = {"ok": False, "error": "native lookup not measured"}
try:
    subprocess.check_call([
        "docker", "compose", "--profile", "fluss", "cp",
        "agent/fluss_tools.py", "flink-taskmanager:/tmp/fluss_tools.py",
    ])
    native_code = r"""
import json, os, sys, time
sys.path.insert(0, "/tmp")
os.environ["FLUSS_LOOKUP_MODE"] = "native"
os.environ.setdefault("FLUSS_SINK", "1")
os.environ.setdefault("FLUSS_BOOTSTRAP", "fluss-coordinator:9123")
import fluss_tools
warm = json.loads(fluss_tools.lookup_camera("JamCams_00001.01403"))
xs = []
ok = bool(warm.get("ok"))
for _ in range(15):
    t0 = time.perf_counter()
    payload = json.loads(fluss_tools.lookup_camera("JamCams_00001.01403"))
    xs.append((time.perf_counter() - t0) * 1000)
    ok = ok and bool(payload.get("ok"))
print(json.dumps({"ok": ok, "ms": xs, "mode": fluss_tools.lookup_mode()}))
"""
    native = json.loads(sh([
        "docker", "compose", "--profile", "fluss", "exec", "-T", "flink-taskmanager",
        "python3", "-c", native_code,
    ]))
except Exception as error:  # noqa: BLE001 — baseline still reports sidecar numbers
    native = {"ok": False, "error": str(error)[:200]}

lookup_code = r"""
import json, time, urllib.request
base = "http://127.0.0.1:8088"
cam = "JamCams_00001.01403"

def sample(path, n, timeout):
    xs = []
    size = None
    rows = None
    for _ in range(n):
        t0 = time.perf_counter()
        with urllib.request.urlopen(base + path, timeout=timeout) as response:
            body = response.read()
        xs.append((time.perf_counter() - t0) * 1000)
        size = len(body)
        try:
            payload = json.loads(body)
            rows = payload.get("count")
        except Exception:
            rows = None
    return {"ms": xs, "bytes": size, "rows": rows}

def changelog_poll(name, timeout_ms=200):
    offsets = json.loads(urllib.request.urlopen(base + f"/changelog/{name}/offsets", timeout=8).read())["offsets"]
    query = ",".join(f"{bucket}:{offset}" for bucket, offset in offsets.items())
    return sample(f"/changelog/{name}?offsets={query}&timeout_ms={timeout_ms}", 5, 15)

print(json.dumps({
    "point": sample("/tables/cameras/" + cam, 20, 10),
    "camera_scan": sample("/tables/cameras", 8, 30),
    "actions_scan": sample("/tables/actions", 1, 60),
    "changelog_cameras": changelog_poll("cameras"),
    "changelog_actions": changelog_poll("actions"),
}))
"""
print("timing lookup sidecar...", flush=True)
lookup = json.loads(sh([
    "docker", "compose", "--profile", "fluss", "exec", "-T", "fluss-lookup",
    "python3", "-c", lookup_code,
]))

print("timing BFF poll...", flush=True)
bff_code = r"""
const tables = ["cameras","disruptions","weather","air","docks","transit","appliances","incidents","buses","trains","actions"];
async function once() {
  const t0 = Date.now();
  const results = await Promise.all(tables.map(async (name) => {
    const s = Date.now();
    const timeout = name === "actions" ? 30000 : 8000;
    const ac = new AbortController();
    const timer = setTimeout(() => ac.abort(), timeout);
    try {
      const res = await fetch("http://fluss-lookup:8088/tables/" + name, { signal: ac.signal });
      const buf = await res.arrayBuffer();
      return { name, ok: res.ok, ms: Date.now() - s, bytes: buf.byteLength };
    } catch (error) {
      return { name, ok: false, ms: Date.now() - s, error: String(error) };
    } finally {
      clearTimeout(timer);
    }
  }));
  return { total_ms: Date.now() - t0, results };
}
(async () => {
  const runs = [];
  for (let i = 0; i < 2; i++) runs.push(await once());
  console.log(JSON.stringify({ runs }));
})().catch((error) => { console.error(error); process.exit(1); });
"""
bff = json.loads(sh([
    "docker", "compose", "--profile", "fluss", "exec", "-T", "bff",
    "node", "-e", bff_code,
]))

t0 = time.perf_counter()
with urllib.request.urlopen("http://localhost:8200/api/state", timeout=30) as response:
    state_body = response.read()
state_ms = (time.perf_counter() - t0) * 1000
snap = json.loads(state_body)

result = {
    "lookup": {
        "point_p50_ms": pct(lookup["point"]["ms"], 50),
        "point_p95_ms": pct(lookup["point"]["ms"], 95),
        "camera_scan_p50_ms": pct(lookup["camera_scan"]["ms"], 50),
        "camera_scan_p95_ms": pct(lookup["camera_scan"]["ms"], 95),
        "camera_scan_rows": lookup["camera_scan"]["rows"],
        "camera_scan_bytes": lookup["camera_scan"]["bytes"],
        "actions_scan_ms": lookup["actions_scan"]["ms"][0],
        "actions_scan_rows": lookup["actions_scan"]["rows"],
        "actions_scan_bytes": lookup["actions_scan"]["bytes"],
        "changelog_cameras_p50_ms": pct(lookup["changelog_cameras"]["ms"], 50),
        "changelog_actions_p50_ms": pct(lookup["changelog_actions"]["ms"], 50),
    },
    "react_lookup_from_tm": {
        "p50_ms": pct(tm_xs, 50),
        "p95_ms": pct(tm_xs, 95),
        "n": len(tm_xs),
    },
    "native_lookup_from_tm": (
        {
            "ok": native.get("ok"),
            "mode": native.get("mode"),
            "p50_ms": pct(native["ms"], 50),
            "p95_ms": pct(native["ms"], 95),
            "n": len(native["ms"]),
        } if native.get("ms") else native
    ),
    "bff": {
        "poll_runs": bff["runs"],
        "state_ms": state_ms,
        "state_bytes": len(state_body),
        "stats": snap.get("stats"),
        "buses": len(snap.get("buses") or []),
        "poll_ms": sh([
            "docker", "compose", "--profile", "fluss", "exec", "-T", "bff",
            "printenv", "FLUSS_POLL_MS",
        ]).strip(),
        "serve": sh([
            "docker", "compose", "--profile", "fluss", "exec", "-T", "bff",
            "printenv", "FLUSS_SERVE",
        ]).strip(),
    },
    **flink,
}
print(json.dumps(result, indent=2))
PY
