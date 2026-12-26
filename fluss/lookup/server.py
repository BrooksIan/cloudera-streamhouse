"""HTTP lookup sidecar for Fluss primary-key tables.

The console BFF is TypeScript; Fluss clients are Java/Python. This process
owns the Fluss connection and exposes current-state tables as JSON:
  GET /health
  GET /cameras                 — camera fleet snapshot (Phase 1 compat)
  GET /cameras/{id}            — camera point lookup
  GET /tables/{name}           — full PK-table scan
  GET /tables/actions/live     — pending actions plus the newest resolved rows
  GET /prefix/actions/{id}     — prefix lookup of actions for one camera/dock/line/appliance
  GET /tables/{name}/{id}      — point lookup
  GET /changelog/{name}/offsets — latest PK changelog offsets
  GET /changelog/{name}/tail   — recent PK changelog records with change types
  GET /changelog/{name}        — poll PK changelog from offsets

The sidecar keeps a bounded live action cache after one warmup scan, then
follows the action changelog. Health counts cameras and the other small
tables; it does not rescan fluss_agent_action. A background retain loop
deletes stale GPS rows, resolved incidents, and action keys that have
fallen out of the live window. FLUSS_RETAIN=0 disables that loop.

pyfluss poll() returns at most 500 records from one bucket. The changelog
handler drains every subscribed bucket and collapses each poll to the latest
row per key so a lagged follower can catch up without shipping millions of
intermediate updates.
"""

from __future__ import annotations

import asyncio
import gc
import os
import re
import time
from datetime import date, datetime
from typing import Any

import fluss
import uvicorn
from fastapi import FastAPI, HTTPException

from retain import (
    action_ids_to_drop,
    changelog_change_name,
    gps_expired,
    incident_expired,
    prefix_action_key,
)

BOOTSTRAP = os.environ.get("FLUSS_BOOTSTRAP", "fluss-coordinator:9123")
DATABASE = os.environ.get("FLUSS_DATABASE", "fluss")
PORT = int(os.environ.get("PORT", "8088"))
RETAIN = os.environ.get("FLUSS_RETAIN", "1") != "0"
RETAIN_GPS_S = int(os.environ.get("FLUSS_RETAIN_GPS_S", "60"))
RETAIN_ACTIONS_S = int(os.environ.get("FLUSS_RETAIN_ACTIONS_S", "300"))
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
    "buses": ("fluss_bus_state", "vehicle_id"),
    "trains": ("fluss_train_state", "train_id"),
    "actions": ("fluss_agent_action", "action_id"),
    "corridors": ("fluss_corridor_state", "appliance_id"),
}
PREFIX_TABLE = os.environ.get("FLUSS_ENTITY_ACTION_TABLE", "fluss_entity_action")
PREFIX_FIELDS = ACTION_FIELDS
# Console follow path. Cold start still scans; then the BFF tails these logs.
# Weather and air stay on the BFF scan loop: each table is a single row.
CHANGELOG_TABLES = {
    "cameras", "docks", "actions", "buses", "trains",
    "disruptions", "transit", "appliances", "incidents",
}
HEALTH_SCAN_TABLES = tuple(name for name in TABLES if name != "actions")

app = FastAPI()
_lock = asyncio.Lock()
_conn: fluss.FlussConnection | None = None
_admin: Any = None
_tables: dict[str, Any] = {}
_lookupers: dict[str, Any] = {}
_action_ids: set[str] = set()
_live_actions: dict[str, dict[str, Any]] = {}
_action_count = 0
_action_cache_ready = False
_action_cache_lock = asyncio.Lock()
_prefix_table: Any = None
_prefix_lookuper: Any = None
_prefix_ready = False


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
    global _conn, _admin
    if _conn is not None:
        return _conn
    async with _lock:
        if _conn is None:
            config = fluss.Config({"bootstrap.servers": BOOTSTRAP})
            _conn = await fluss.FlussConnection.create(config)
            _admin = _conn.get_admin()
        return _conn


async def _ensure_admin() -> Any:
    await _ensure_conn()
    return _admin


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


async def _ensure_prefix_table() -> tuple[Any, Any]:
    global _prefix_table, _prefix_lookuper
    if _prefix_table is not None and _prefix_lookuper is not None:
        return _prefix_table, _prefix_lookuper
    conn = await _ensure_conn()
    async with _lock:
        if _prefix_table is None or _prefix_lookuper is None:
            table = await conn.get_table(fluss.TablePath(DATABASE, PREFIX_TABLE))
            info = table.get_table_info()
            bucket_keys = list(info.get_bucket_keys() or [])
            if bucket_keys != ["camera_id"]:
                raise RuntimeError(
                    f"{PREFIX_TABLE} bucket key is {bucket_keys}, need ['camera_id']"
                )
            _prefix_table = table
            _prefix_lookuper = table.new_lookup().lookup_by(["camera_id"]).create_lookuper()
    return _prefix_table, _prefix_lookuper


def _prefix_row(row: dict[str, Any]) -> dict[str, str] | None:
    key = prefix_action_key(row)
    if key is None:
        return None
    out = {field: str(row.get(field) or "") for field in PREFIX_FIELDS}
    out["camera_id"], out["action_id"] = key
    return out


async def _write_prefix_rows(rows: list[dict[str, Any]], delete: bool = False) -> int:
    if not rows:
        return 0
    table, _lookuper = await _ensure_prefix_table()
    writer = table.new_upsert().create_writer()
    written = 0
    for row in rows:
        packed = _prefix_row(row)
        if packed is None:
            continue
        if delete:
            writer.delete({"camera_id": packed["camera_id"], "action_id": packed["action_id"]})
        else:
            writer.upsert(packed)
        written += 1
        if written % 500 == 0:
            await _flush_writer(writer)
            await asyncio.sleep(0)
    await _flush_writer(writer)
    return written


async def _sync_prefix_index(rows: list[dict[str, Any]]) -> None:
    global _prefix_ready
    wanted = {
        key: packed
        for row in rows
        if (packed := _prefix_row(row)) is not None
        for key in [(packed["camera_id"], packed["action_id"])]
    }
    await _write_prefix_rows(list(wanted.values()))
    table, _lookuper = await _ensure_prefix_table()
    info = table.get_table_info()
    stale: list[dict[str, Any]] = []
    for bucket_id in range(info.num_buckets):
        bucket = fluss.TableBucket(info.table_id, bucket_id)
        scanner = table.new_scan().limit(SCAN_LIMIT).create_bucket_batch_scanner(bucket)
        while True:
            batch = await scanner.next_batch()
            chunk = _batch_rows(batch)
            if not chunk:
                break
            for row in chunk:
                key = prefix_action_key(row)
                if key is not None and key not in wanted:
                    stale.append(row)
    dropped = await _write_prefix_rows(stale, delete=True)
    _prefix_ready = True
    print(
        f"[lookup] prefix index ready: {len(wanted)} keys, dropped {dropped} stale",
        flush=True,
    )


async def _apply_prefix_records(records: list[dict[str, Any]]) -> None:
    upserts: list[dict[str, Any]] = []
    deletes: list[dict[str, Any]] = []
    for record in records:
        row = record.get("row") or {}
        change = record.get("change")
        if change == "-D":
            deletes.append(row)
        elif change != "-U":
            upserts.append(row)
    if upserts:
        await _write_prefix_rows(upserts)
    if deletes:
        await _write_prefix_rows(deletes, delete=True)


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
    asyncio.create_task(_run_action_cache())
    if RETAIN:
        asyncio.create_task(_run_retain())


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


async def _count_table(name: str) -> tuple[str, int, str | None]:
    try:
        return name, len(await scan_table(name)), None
    except Exception as error:  # noqa: BLE001
        return name, 0, str(error)[:200]


@app.get("/health")
async def health() -> dict[str, Any]:
    counts: dict[str, int] = {}
    errors: dict[str, str] = {}
    results = await asyncio.gather(*[_count_table(name) for name in HEALTH_SCAN_TABLES])
    for name, count, error in results:
        counts[name] = count
        if error:
            errors[name] = error
    if _action_cache_ready:
        counts["actions"] = _action_count
    else:
        counts["actions"] = 0
    cameras = counts.get("cameras", 0)
    ok = cameras > 0 and not errors.get("cameras")
    payload: dict[str, Any] = {
        "ok": ok,
        "cameras": cameras,
        "tables": counts,
        "table": f"{DATABASE}.{TABLES['cameras'][0]}",
        "actionsLive": len(_live_actions) if _action_cache_ready else 0,
        "actionsCached": _action_cache_ready,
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


def _parse_offsets(raw: str) -> dict[int, int]:
    offsets: dict[int, int] = {}
    for part in raw.split(","):
        piece = part.strip()
        if not piece:
            continue
        bucket, offset = piece.split(":", 1)
        offsets[int(bucket)] = int(offset)
    return offsets


def _require_changelog(name: str) -> None:
    if name not in CHANGELOG_TABLES:
        raise HTTPException(status_code=404, detail=f"no changelog for {name}")


@app.get("/changelog/{name}/offsets")
async def changelog_offsets(name: str) -> dict[str, Any]:
    _require_changelog(name)
    try:
        table, _lookuper, _pk = await _ensure_table(name)
        admin = await _ensure_admin()
        table_name, _pk_col = TABLES[name]
        info = table.get_table_info()
        latest = await admin.list_offsets(
            fluss.TablePath(DATABASE, table_name),
            list(range(info.num_buckets)),
            fluss.OffsetSpec.latest(),
        )
    except HTTPException:
        raise
    except Exception as error:  # noqa: BLE001
        raise HTTPException(status_code=503, detail=str(error)[:200]) from error
    return {
        "table": name,
        "buckets": info.num_buckets,
        "offsets": {str(bucket): int(offset) for bucket, offset in latest.items()},
    }


def _consume_log_records(
    records: Any,
    pk: str,
    next_offsets: dict[int, int],
    latest: dict[str, dict[str, Any]],
) -> int:
    taken = 0
    for bucket in records.buckets():
        bucket_id = bucket.bucket_id
        last = next_offsets.get(bucket_id, 0)
        for record in records.records(bucket):
            taken += 1
            last = max(last, int(record.offset) + 1)
            change = record.change_type.short_string()
            row = _row_json(dict(record.row))
            key = row.get(pk)
            if not key:
                continue
            if change == "-U":
                continue
            latest[str(key)] = {
                "bucket": bucket_id,
                "offset": int(record.offset),
                "change": change,
                "row": row,
            }
        next_offsets[bucket_id] = last
    return taken


async def _list_offsets(name: str, spec: Any) -> dict[int, int]:
    table, _lookuper, _pk = await _ensure_table(name)
    admin = await _ensure_admin()
    table_name, _pk_col = TABLES[name]
    info = table.get_table_info()
    offsets = await admin.list_offsets(
        fluss.TablePath(DATABASE, table_name),
        list(range(info.num_buckets)),
        spec,
    )
    return {int(bucket): int(offset) for bucket, offset in offsets.items()}


async def _latest_offsets(name: str) -> dict[int, int]:
    return await _list_offsets(name, fluss.OffsetSpec.latest())


async def _earliest_offsets(name: str) -> dict[int, int]:
    return await _list_offsets(name, fluss.OffsetSpec.earliest())


async def _poll_changelog(
    name: str,
    start: dict[int, int],
    timeout_ms: int,
) -> tuple[list[dict[str, Any]], dict[int, int], int]:
    table, _lookuper, pk = await _ensure_table(name)
    info = table.get_table_info()
    if not start:
        raise HTTPException(status_code=400, detail="offsets required")
    budget_ms = max(1, min(timeout_ms, 5000))
    deadline = time.monotonic() + (budget_ms / 1000)
    scanners: dict[int, Any] = {}
    for bucket, offset in start.items():
        scanner = await table.new_scan().create_log_scanner()
        scanner.subscribe_buckets({bucket: offset})
        scanners[bucket] = scanner
    next_offsets = dict(start)
    latest: dict[str, dict[str, Any]] = {}
    got_any = False
    bucket_count = max(1, len(scanners))
    while True:
        remaining_ms = int((deadline - time.monotonic()) * 1000)
        if remaining_ms <= 0:
            break
        progressed = False
        idle_wait_ms = max(1, remaining_ms // bucket_count)
        for scanner in scanners.values():
            remaining_ms = int((deadline - time.monotonic()) * 1000)
            if remaining_ms <= 0:
                break
            wait_ms = min(25, remaining_ms) if got_any else min(idle_wait_ms, remaining_ms)
            records = await scanner.poll(max(1, wait_ms))
            if records.is_empty():
                continue
            got_any = True
            progressed = True
            _consume_log_records(records, pk, next_offsets, latest)
        if got_any and not progressed:
            break
        if not got_any and time.monotonic() >= deadline:
            break
    return list(latest.values()), next_offsets, info.num_buckets


def _tail_record(record: Any, bucket_id: int) -> dict[str, Any]:
    change = record.change_type.short_string()
    timestamp = getattr(record, "timestamp", None)
    return {
        "bucket": bucket_id,
        "offset": int(record.offset),
        "change": change,
        "changeType": changelog_change_name(change),
        "timestamp": int(timestamp) if timestamp is not None else None,
        "row": _row_json(dict(record.row)),
    }


async def _tail_changelog(name: str, limit: int) -> list[dict[str, Any]]:
    table, _lookuper, _pk = await _ensure_table(name)
    latest = await _latest_offsets(name)
    earliest = await _earliest_offsets(name)
    buckets = max(1, len(latest))
    per_bucket = max(8, (limit + buckets - 1) // buckets + 8)
    start = {
        bucket: max(earliest.get(bucket, 0), offset - per_bucket)
        for bucket, offset in latest.items()
    }
    scanners: dict[int, Any] = {}
    for bucket, offset in start.items():
        scanner = await table.new_scan().create_log_scanner()
        scanner.subscribe_buckets({bucket: offset})
        scanners[bucket] = scanner
    next_offsets = dict(start)
    rows: list[dict[str, Any]] = []
    deadline = time.monotonic() + 2.0
    while time.monotonic() < deadline:
        progressed = False
        caught_up = True
        for bucket, scanner in scanners.items():
            if next_offsets.get(bucket, 0) >= latest.get(bucket, 0):
                continue
            caught_up = False
            records = await scanner.poll(50)
            if records.is_empty():
                continue
            progressed = True
            for rec_bucket in records.buckets():
                bucket_id = rec_bucket.bucket_id
                last = next_offsets.get(bucket_id, 0)
                for record in records.records(rec_bucket):
                    last = max(last, int(record.offset) + 1)
                    rows.append(_tail_record(record, bucket_id))
                next_offsets[bucket_id] = last
        if caught_up or (rows and not progressed):
            break
    rows.sort(key=lambda item: (item.get("timestamp") or 0, item["bucket"], item["offset"]))
    return rows[-limit:]


@app.get("/changelog/{name}/tail")
async def changelog_tail(name: str, limit: int = 40) -> dict[str, Any]:
    _require_changelog(name)
    capped = max(1, min(int(limit), 80))
    try:
        records = await _tail_changelog(name, capped)
    except HTTPException:
        raise
    except Exception as error:  # noqa: BLE001
        raise HTTPException(status_code=503, detail=str(error)[:200]) from error
    return {
        "table": name,
        "lookup": "changelog",
        "records": records,
        "count": len(records),
    }


@app.get("/changelog/{name}")
async def changelog_poll(
    name: str,
    offsets: str,
    timeout_ms: int = 1000,
) -> dict[str, Any]:
    _require_changelog(name)
    try:
        records, next_offsets, buckets = await _poll_changelog(
            name, _parse_offsets(offsets), timeout_ms,
        )
    except HTTPException:
        raise
    except Exception as error:  # noqa: BLE001
        raise HTTPException(status_code=503, detail=str(error)[:200]) from error
    return {
        "table": name,
        "records": records,
        "count": len(records),
        "offsets": {str(bucket): int(offset) for bucket, offset in next_offsets.items()},
        "buckets": buckets,
    }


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
        await _write_prefix_rows([row])
    except HTTPException:
        raise
    except Exception as error:  # noqa: BLE001
        raise HTTPException(status_code=503, detail=str(error)[:200]) from error
    return {"ok": True, "action_id": row["action_id"], "table": "actions"}


def _bound_action_rows(rows: list[dict[str, Any]], resolved_limit: int) -> list[dict[str, Any]]:
    ranked = sorted(rows, key=lambda row: str(row.get("updated_ts") or ""), reverse=True)
    kept: list[dict[str, Any]] = []
    pending = 0
    resolved = 0
    # A long-running demo can leave hundreds of thousands of PENDING_APPROVAL
    # keys. Shipping every one of them exceeds the BFF JSON string limit.
    pending_limit = max(resolved_limit, 5000)
    for row in ranked:
        if (row.get("status") or "") == "PENDING_APPROVAL":
            if pending < pending_limit:
                kept.append(row)
                pending += 1
            continue
        if resolved < resolved_limit:
            kept.append(row)
            resolved += 1
    return kept


def _index_action_rows(rows: list[dict[str, Any]]) -> None:
    global _action_count, _action_cache_ready
    _action_ids.clear()
    for row in rows:
        action_id = row.get("action_id")
        if action_id:
            _action_ids.add(str(action_id))
    _action_count = len(_action_ids)
    _live_actions.clear()
    for row in _bound_action_rows(rows, 1000):
        action_id = row.get("action_id")
        if action_id:
            _live_actions[str(action_id)] = row
    _action_cache_ready = True


def _apply_action_records(records: list[dict[str, Any]]) -> None:
    global _action_count
    if not records:
        return
    working = dict(_live_actions)
    for record in records:
        row = record.get("row") or {}
        action_id = row.get("action_id")
        if not action_id:
            continue
        key = str(action_id)
        change = record.get("change")
        if change == "-D":
            working.pop(key, None)
            if key in _action_ids:
                _action_ids.discard(key)
                _action_count = len(_action_ids)
            continue
        if change == "-U":
            continue
        if key not in _action_ids:
            _action_ids.add(key)
            _action_count = len(_action_ids)
        working[key] = row
    _live_actions.clear()
    for row in _bound_action_rows(list(working.values()), 1000):
        action_id = row.get("action_id")
        if action_id:
            _live_actions[str(action_id)] = row


async def _run_action_cache() -> None:
    offsets: dict[int, int] = {}
    while True:
        try:
            await _ensure_table("actions")
            if not _action_cache_ready:
                async with _action_cache_lock:
                    if not _action_cache_ready:
                        offsets = await _latest_offsets("actions")
                        rows = await scan_table("actions")
                        _index_action_rows(rows)
                        try:
                            await _sync_prefix_index(rows)
                        except Exception as error:  # noqa: BLE001
                            print(f"[lookup] prefix index wait: {error}", flush=True)
                        del rows
                        gc.collect()
                        print(
                            f"[lookup] action cache ready: {_action_count} keys, "
                            f"{len(_live_actions)} live",
                            flush=True,
                        )
            if _action_cache_ready and not _prefix_ready:
                try:
                    await _sync_prefix_index(await scan_table("actions"))
                except Exception as error:  # noqa: BLE001
                    print(f"[lookup] prefix index wait: {error}", flush=True)
            records, offsets, _buckets = await _poll_changelog("actions", offsets, 1000)
            if records:
                async with _action_cache_lock:
                    _apply_action_records(records)
                if _prefix_ready:
                    await _apply_prefix_records(records)
        except Exception as error:  # noqa: BLE001
            print(f"[lookup] action cache wait: {error}", flush=True)
            await asyncio.sleep(2)


@app.get("/tables/actions/live")
async def list_live_actions(resolved_limit: int = 1000) -> dict[str, Any]:
    try:
        if _action_cache_ready:
            async with _action_cache_lock:
                rows = _bound_action_rows(list(_live_actions.values()), max(0, resolved_limit))
        else:
            rows = _bound_action_rows(await scan_table("actions"), max(0, resolved_limit))
    except HTTPException:
        raise
    except Exception as error:  # noqa: BLE001
        raise HTTPException(status_code=503, detail=str(error)[:200]) from error
    return {"rows": rows, "count": len(rows), "table": "actions"}


@app.get("/prefix/actions/{entity_id}")
async def prefix_actions(entity_id: str) -> dict[str, Any]:
    entity = (entity_id or "").strip()
    if not entity:
        raise HTTPException(status_code=400, detail="entity id required")
    try:
        _table, lookuper = await _ensure_prefix_table()
        rows = await lookuper.lookup({"camera_id": entity})
    except HTTPException:
        raise
    except Exception as error:  # noqa: BLE001
        raise HTTPException(status_code=503, detail=str(error)[:200]) from error
    packed = [_row_json(dict(row)) for row in (rows or [])]
    packed.sort(key=lambda row: str(row.get("updated_ts") or ""), reverse=True)
    return {
        "rows": packed,
        "count": len(packed),
        "table": PREFIX_TABLE,
        "camera_id": entity,
        "lookup": "prefix",
    }


async def _flush_writer(writer: Any) -> None:
    flushed = writer.flush()
    if asyncio.iscoroutine(flushed):
        await flushed


async def _delete_keys(name: str, keys: list[str]) -> int:
    if not keys:
        return 0
    table, _lookuper, pk = await _ensure_table(name)
    writer = table.new_upsert().create_writer()
    deleted = 0
    for key in keys:
        writer.delete({pk: key})
        deleted += 1
        if deleted % 500 == 0:
            await _flush_writer(writer)
            await asyncio.sleep(0)
    await _flush_writer(writer)
    return deleted


async def _retain_gps_and_incidents() -> None:
    now_ms = time.time() * 1000
    bus_keys = [
        str(row["vehicle_id"])
        for row in await scan_table("buses")
        if row.get("vehicle_id") and gps_expired(row, now_ms)
    ]
    train_keys = [
        str(row["train_id"])
        for row in await scan_table("trains")
        if row.get("train_id") and gps_expired(row, now_ms)
    ]
    incident_keys = [
        str(row["incident_id"])
        for row in await scan_table("incidents")
        if row.get("incident_id") and incident_expired(row, now_ms)
    ]
    buses = await _delete_keys("buses", bus_keys)
    trains = await _delete_keys("trains", train_keys)
    incidents = await _delete_keys("incidents", incident_keys)
    if buses or trains or incidents:
        print(
            f"[lookup] retain gps/incidents: buses={buses} trains={trains} incidents={incidents}",
            flush=True,
        )


async def _retain_actions() -> None:
    global _action_count
    now_ms = time.time() * 1000
    rows = await scan_table("actions")
    drop = action_ids_to_drop(rows, now_ms)
    drop_set = set(drop)
    prefix_drop = [row for row in rows if str(row.get("action_id") or "") in drop_set]
    kept = [row for row in rows if str(row.get("action_id") or "") not in drop_set]
    del rows
    deleted = await _delete_keys("actions", drop)
    if _prefix_ready:
        await _write_prefix_rows(prefix_drop, delete=True)
        await _sync_prefix_index(kept)
    del prefix_drop
    del kept
    if deleted:
        async with _action_cache_lock:
            for key in drop:
                _action_ids.discard(key)
                _live_actions.pop(key, None)
            _action_count = len(_action_ids)
        print(f"[lookup] retain actions: deleted={deleted} remaining={_action_count}", flush=True)
    gc.collect()


async def _run_retain() -> None:
    last_actions = 0.0
    while True:
        try:
            await _ensure_table("buses")
            await _retain_gps_and_incidents()
            now = time.monotonic()
            if _action_cache_ready and now - last_actions >= RETAIN_ACTIONS_S:
                await _ensure_table("actions")
                await _retain_actions()
                last_actions = now
        except Exception as error:  # noqa: BLE001
            print(f"[lookup] retain wait: {error}", flush=True)
        await asyncio.sleep(max(15, RETAIN_GPS_S))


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
