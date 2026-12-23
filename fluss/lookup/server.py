"""HTTP lookup sidecar for Fluss primary-key tables.

The console BFF is TypeScript; Fluss clients are Java/Python. This process
owns the Fluss connection and exposes current-state tables as JSON:
  GET /health
  GET /cameras                 — camera fleet snapshot (Phase 1 compat)
  GET /cameras/{id}            — camera point lookup
  GET /tables/{name}           — full PK-table scan
  GET /tables/{name}/{id}      — point lookup
"""

from __future__ import annotations

import asyncio
import os
import re
from datetime import date, datetime
from typing import Any

import fluss
import uvicorn
from fastapi import FastAPI, HTTPException

BOOTSTRAP = os.environ.get("FLUSS_BOOTSTRAP", "fluss-coordinator:9123")
DATABASE = os.environ.get("FLUSS_DATABASE", "fluss")
PORT = int(os.environ.get("PORT", "8088"))
# Per-bucket scan cap. The agent-action PK table is past 200k keys on a
# long-running demo; a cap below the bucket size drops corridor / dock /
# route rows and the console HITL feed never sees them.
SCAN_LIMIT = int(os.environ.get("FLUSS_SCAN_LIMIT", "300000"))
REPLAY_KIND = "replay-freshness"
REPLAY_ID_RE = re.compile(r"^replay-[a-f0-9]{12}$")
CAMERA_ID_RE = re.compile(r"^JamCams_[A-Za-z0-9._-]+$")
ACTION_FIELDS = (
    "action_id", "camera_id", "common_name", "kind",
    "evidence", "recommendation", "status", "updated_ts",
)

# Public scan names → (Fluss table, primary-key column).
TABLES: dict[str, tuple[str, str]] = {
    "cameras": (os.environ.get("FLUSS_CAMERA_TABLE", "fluss_camera_state"), "camera_id"),
    "disruptions": ("fluss_disruption_state", "disruption_id"),
    "weather": ("fluss_weather_state", "location"),
    "air": ("fluss_air_state", "location"),
    "docks": ("fluss_dock_state", "dock_id"),
    "transit": ("fluss_transit_state", "line_id"),
    "appliances": ("fluss_appliance_state", "appliance_id"),
    "incidents": ("fluss_incident_state", "incident_id"),
    "actions": ("fluss_agent_action", "action_id"),
    "corridors": ("fluss_corridor_state", "appliance_id"),
}

app = FastAPI()
_lock = asyncio.Lock()
_conn: fluss.FlussConnection | None = None
_tables: dict[str, Any] = {}
_lookupers: dict[str, Any] = {}


def _jsonable(value: Any) -> Any:
    if value is None:
        return None
    if isinstance(value, datetime):
        return value.isoformat()
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, (bytes, bytearray)):
        return value.decode("utf-8", "replace")
    return value


def _row_json(row: dict[str, Any]) -> dict[str, Any]:
    out = {key: _jsonable(value) for key, value in row.items()}
    if "available" in out and out["available"] is not None:
        out["available"] = bool(out["available"])
    if "active" in out and out["active"] is not None:
        out["active"] = bool(out["active"])
    if "disrupted" in out and out["disrupted"] is not None:
        out["disrupted"] = bool(out["disrupted"])
    if "installed" in out and out["installed"] is not None:
        out["installed"] = bool(out["installed"])
    if "has_closures" in out and out["has_closures"] is not None:
        out["has_closures"] = bool(out["has_closures"])
    if "is_provisional" in out and out["is_provisional"] is not None:
        out["is_provisional"] = bool(out["is_provisional"])
    return out


def _batch_rows(batch: Any) -> list[dict[str, Any]]:
    if batch is None:
        return []
    data = getattr(batch, "batch", batch)
    if hasattr(data, "to_pylist"):
        return list(data.to_pylist())
    if hasattr(batch, "to_pylist"):
        return list(batch.to_pylist())
    raise TypeError(f"unsupported scan batch type: {type(batch)!r}")


async def _ensure_conn() -> fluss.FlussConnection:
    global _conn
    if _conn is not None:
        return _conn
    async with _lock:
        if _conn is None:
            config = fluss.Config({"bootstrap.servers": BOOTSTRAP})
            _conn = await fluss.FlussConnection.create(config)
        return _conn


async def _ensure_table(name: str) -> tuple[Any, Any, str]:
    if name not in TABLES:
        raise HTTPException(status_code=404, detail=f"unknown table {name}")
    table_name, pk = TABLES[name]
    if name in _tables:
        return _tables[name], _lookupers[name], pk
    conn = await _ensure_conn()
    async with _lock:
        if name not in _tables:
            table = await conn.get_table(fluss.TablePath(DATABASE, table_name))
            _tables[name] = table
            _lookupers[name] = table.new_lookup().create_lookuper()
    return _tables[name], _lookupers[name], pk


async def scan_table(name: str) -> list[dict[str, Any]]:
    table, _lookuper, pk = await _ensure_table(name)
    info = table.get_table_info()
    rows: list[dict[str, Any]] = []
    for bucket_id in range(info.num_buckets):
        bucket = fluss.TableBucket(info.table_id, bucket_id)
        scanner = table.new_scan().limit(SCAN_LIMIT).create_bucket_batch_scanner(bucket)
        while True:
            batch = await scanner.next_batch()
            chunk = _batch_rows(batch)
            if not chunk:
                break
            for row in chunk:
                if row.get(pk):
                    rows.append(_row_json(row))
    return rows


@app.on_event("startup")
async def startup() -> None:
    # Do not block HTTP bind: tables appear only after Flink DDL.
    asyncio.create_task(_warm_tables())


async def _warm_tables() -> None:
    pending = set(TABLES)
    for _ in range(90):
        for name in list(pending):
            try:
                await _ensure_table(name)
                table_name, _pk = TABLES[name]
                print(f"[lookup] connected to {DATABASE}.{table_name}", flush=True)
                pending.discard(name)
            except Exception as error:  # noqa: BLE001 — retry until Flink DDL lands
                print(f"[lookup] waiting for {name}: {error}", flush=True)
        if not pending:
            return
        await asyncio.sleep(2)


@app.get("/health")
async def health() -> dict[str, Any]:
    counts: dict[str, int] = {}
    errors: dict[str, str] = {}
    for name in TABLES:
        try:
            counts[name] = len(await scan_table(name))
        except Exception as error:  # noqa: BLE001
            counts[name] = 0
            errors[name] = str(error)[:200]
    cameras = counts.get("cameras", 0)
    ok = cameras > 0 and not errors.get("cameras")
    payload: dict[str, Any] = {
        "ok": ok,
        "cameras": cameras,
        "tables": counts,
        "table": f"{DATABASE}.{TABLES['cameras'][0]}",
    }
    if errors:
        payload["errors"] = errors
    return payload


@app.get("/cameras")
async def list_cameras() -> dict[str, Any]:
    try:
        cameras = await scan_table("cameras")
    except Exception as error:  # noqa: BLE001
        raise HTTPException(status_code=503, detail=str(error)[:200]) from error
    return {"cameras": cameras, "count": len(cameras)}


@app.get("/cameras/{camera_id}")
async def get_camera(camera_id: str) -> dict[str, Any]:
    return await get_row("cameras", camera_id)


@app.get("/tables/{name}")
async def list_table(name: str) -> dict[str, Any]:
    try:
        rows = await scan_table(name)
    except HTTPException:
        raise
    except Exception as error:  # noqa: BLE001
        raise HTTPException(status_code=503, detail=str(error)[:200]) from error
    return {"rows": rows, "count": len(rows), "table": name}


def _replay_row(body: dict[str, Any]) -> dict[str, str]:
    """Only the Iceberg freshness replay may write, and only one proposal."""
    if body.get("kind") != REPLAY_KIND or body.get("status") != "PENDING_APPROVAL":
        raise HTTPException(status_code=400, detail="only replay-freshness proposals are writable")
    action_id = str(body.get("action_id") or "")
    camera_id = str(body.get("camera_id") or "")
    if not REPLAY_ID_RE.match(action_id) or not CAMERA_ID_RE.match(camera_id):
        raise HTTPException(status_code=400, detail="invalid replay action id")
    row = {field: str(body.get(field) or "") for field in ACTION_FIELDS}
    row["action_id"] = action_id
    row["camera_id"] = camera_id
    row["kind"] = REPLAY_KIND
    row["status"] = "PENDING_APPROVAL"
    if not row["evidence"] or not row["updated_ts"]:
        raise HTTPException(status_code=400, detail="replay proposal needs evidence and updated_ts")
    return row


@app.post("/tables/actions")
async def upsert_replay_action(body: dict[str, Any]) -> dict[str, Any]:
    row = _replay_row(body)
    try:
        table, _lookuper, _pk = await _ensure_table("actions")
        writer = table.new_upsert().create_writer()
        writer.upsert(row)
        flushed = writer.flush()
        if asyncio.iscoroutine(flushed):
            await flushed
    except HTTPException:
        raise
    except Exception as error:  # noqa: BLE001
        raise HTTPException(status_code=503, detail=str(error)[:200]) from error
    return {"ok": True, "action_id": row["action_id"], "table": "actions"}


@app.get("/tables/{name}/{row_id}")
async def get_row(name: str, row_id: str) -> dict[str, Any]:
    try:
        _table, lookuper, pk = await _ensure_table(name)
        row = await lookuper.lookup({pk: row_id})
    except HTTPException:
        raise
    except Exception as error:  # noqa: BLE001
        raise HTTPException(status_code=503, detail=str(error)[:200]) from error
    if not row:
        raise HTTPException(status_code=404, detail=f"unknown {name} id")
    if isinstance(row, dict):
        return _row_json(row)
    return _row_json(dict(row))


if __name__ == "__main__":
    uvicorn.run(app, host="0.0.0.0", port=PORT)
