"""Fluss point-lookup tools for the Flink Agents ReAct loop.

FLUSS_LOOKUP_MODE=native talks to Fluss from the TaskManager Python worker.
FLUSS_LOOKUP_MODE=sidecar keeps the HTTP hop to the lookup sidecar.
Unset uses native when FLUSS_SINK=1 and the Fluss client is installed;
otherwise sidecar. Host tests stay on sidecar. Each call is a real PK
lookup, not a scan of the broadcast cache. Detector correlation scans
the same tables at event time when AGENT_CONTEXT is lookup. Partial
upserts write only the columns a caller owns.
"""

from __future__ import annotations

import asyncio
import json
import os
import threading
import time
import urllib.error
import urllib.request
from datetime import date, datetime
from typing import Any

DEFAULT_LOOKUP = "http://fluss-lookup:8088"
DEFAULT_BOOTSTRAP = "fluss-coordinator:9123"
DEFAULT_DATABASE = "fluss"

# Public lookup names → (Fluss table, primary-key column). Matches the sidecar.
TABLES: dict[str, tuple[str, str]] = {
    "cameras": (os.environ.get("FLUSS_CAMERA_TABLE", "fluss_camera_state"), "camera_id"),
    "disruptions": ("fluss_disruption_state", "disruption_id"),
    "weather": ("fluss_weather_state", "location"),
    "air": ("fluss_air_state", "location"),
    "docks": ("fluss_dock_state", "dock_id"),
    "transit": ("fluss_transit_state", "line_id"),
    "appliances": ("fluss_appliance_state", "appliance_id"),
    "incidents": ("fluss_incident_state", "incident_id"),
    "corridors": ("fluss_corridor_state", "appliance_id"),
}

_BOOL_FIELDS = (
    "available", "active", "disrupted", "installed", "has_closures", "is_provisional",
)
SCAN_LIMIT = int(os.environ.get("FLUSS_SCAN_LIMIT", "300000"))
# Process-local scan cache. Not Flink state: a dock tick must not rescan
# transit once per BikePoint. TTL keeps correlation near event time.
SCAN_CACHE_S = float(os.environ.get("FLUSS_SCAN_CACHE_S", "2"))

_loop_lock = threading.Lock()
_loop: asyncio.AbstractEventLoop | None = None
_native_lock: asyncio.Lock | None = None
_conn: Any = None
_lookupers: dict[str, Any] = {}
_tables: dict[str, Any] = {}
_writers: dict[tuple[str, tuple[str, ...]], Any] = {}
_scan_cache: dict[str, tuple[float, list[dict[str, Any]]]] = {}


def lookup_base() -> str:
    return (os.environ.get("FLUSS_LOOKUP_URL") or DEFAULT_LOOKUP).rstrip("/")


def partial_enabled() -> bool:
    requested = (os.environ.get("FLUSS_PARTIAL") or "").strip().lower()
    if requested in ("0", "false", "off"):
        return False
    if requested in ("1", "true", "on"):
        return True
    return os.environ.get("FLUSS_SINK") == "1"


def lookup_mode() -> str:
    requested = (os.environ.get("FLUSS_LOOKUP_MODE") or "").strip().lower()
    if requested in ("native", "sidecar"):
        return requested
    if os.environ.get("FLUSS_SINK") != "1":
        return "sidecar"
    try:
        import fluss  # noqa: F401 — lazy; host tests have no Fluss client
    except ImportError:
        return "sidecar"
    return "native"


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
    for field in _BOOL_FIELDS:
        if field in out and out[field] is not None:
            out[field] = bool(out[field])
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


def _get(path: str, timeout_s: float = 5.0) -> dict:
    url = f"{lookup_base()}{path}"
    request = urllib.request.Request(url, headers={"Accept": "application/json"})
    try:
        with urllib.request.urlopen(request, timeout=timeout_s) as response:
            payload = json.loads(response.read().decode())
    except urllib.error.HTTPError as error:
        body = error.read().decode("utf-8", "replace")[:200]
        return {"ok": False, "status": error.code, "error": body, "path": path}
    except Exception as error:  # noqa: BLE001 — tool failures become model-visible evidence
        return {"ok": False, "error": str(error)[:200], "path": path}
    if isinstance(payload, dict):
        payload.setdefault("ok", True)
        return payload
    return {"ok": True, "value": payload}


def _ensure_loop() -> asyncio.AbstractEventLoop:
    global _loop
    with _loop_lock:
        if _loop is None:
            loop = asyncio.new_event_loop()
            thread = threading.Thread(
                target=loop.run_forever, name="fluss-native-lookup", daemon=True)
            thread.start()
            _loop = loop
        return _loop


def _run_native(coro: Any, timeout_s: float) -> Any:
    future = asyncio.run_coroutine_threadsafe(coro, _ensure_loop())
    return future.result(timeout_s)


async def _reset_native() -> None:
    global _conn, _native_lock
    _lookupers.clear()
    _tables.clear()
    _writers.clear()
    conn = _conn
    _conn = None
    if conn is None:
        return
    close = getattr(conn, "close", None)
    if close is None:
        return
    maybe = close()
    if asyncio.iscoroutine(maybe) or asyncio.isfuture(maybe):
        await maybe


async def _ensure_lookuper(name: str) -> tuple[Any, str]:
    global _conn, _native_lock
    if name not in TABLES:
        raise KeyError(f"unknown table {name}")
    if _native_lock is None:
        _native_lock = asyncio.Lock()
    table_name, pk = TABLES[name]
    if name in _lookupers:
        return _lookupers[name], pk
    import fluss  # lazy: sidecar mode and host tests never import the client

    async with _native_lock:
        if name in _lookupers:
            return _lookupers[name], pk
        if _conn is None:
            bootstrap = os.environ.get("FLUSS_BOOTSTRAP") or DEFAULT_BOOTSTRAP
            created = fluss.FlussConnection.create(
                fluss.Config({"bootstrap.servers": bootstrap}))
            _conn = await created if asyncio.iscoroutine(created) or asyncio.isfuture(created) else created
        database = os.environ.get("FLUSS_DATABASE") or DEFAULT_DATABASE
        table = await _conn.get_table(fluss.TablePath(database, table_name))
        _tables[name] = table
        _lookupers[name] = table.new_lookup().create_lookuper()
    return _lookupers[name], pk


async def _ensure_table(name: str) -> Any:
    await _ensure_lookuper(name)
    return _tables[name]


async def _scan_rows(name: str) -> list[dict[str, Any]]:
    try:
        table = await _ensure_table(name)
        _table_name, pk = TABLES[name]
        info = table.get_table_info()
        rows: list[dict[str, Any]] = []
        for bucket_id in range(info.num_buckets):
            bucket = __import__("fluss").TableBucket(info.table_id, bucket_id)
            scanner = table.new_scan().limit(SCAN_LIMIT).create_bucket_batch_scanner(bucket)
            while True:
                batch = await scanner.next_batch()
                chunk = _batch_rows(batch)
                if not chunk:
                    break
                for row in chunk:
                    payload = _row_json(row if isinstance(row, dict) else dict(row))
                    if payload.get(pk):
                        rows.append(payload)
        return rows
    except Exception:
        await _reset_native()
        raise


async def _lookup_row(name: str, row_id: str) -> Any:
    try:
        lookuper, pk = await _ensure_lookuper(name)
        return await lookuper.lookup({pk: row_id})
    except Exception:
        await _reset_native()
        raise


def _native_get(name: str, row_id: str, path: str, timeout_s: float = 8.0) -> dict:
    try:
        row = _run_native(_lookup_row(name, row_id), timeout_s)
    except Exception as error:  # noqa: BLE001 — tool failures become model-visible evidence
        return {"ok": False, "error": str(error)[:200], "path": path}
    if not row:
        return {
            "ok": False,
            "status": 404,
            "error": json.dumps({"detail": f"unknown {name} id"}),
            "path": path,
        }
    payload = _row_json(row if isinstance(row, dict) else dict(row))
    payload["ok"] = True
    return payload


def _lookup(name: str, row_id: str) -> dict:
    path = f"/tables/{name}/{row_id}"
    if lookup_mode() == "native":
        return _native_get(name, row_id, path)
    return _get(path)


def _sidecar_scan(name: str, timeout_s: float = 8.0) -> list[dict[str, Any]]:
    payload = _get(f"/tables/{name}", timeout_s)
    if payload.get("ok") is False and payload.get("error"):
        return []
    rows = payload.get("rows") or []
    return [row for row in rows if isinstance(row, dict)]


async def _partial_upsert(name: str, columns: tuple[str, ...], row: dict[str, Any]) -> None:
    table = await _ensure_table(name)
    key = (name, columns)
    writer = _writers.get(key)
    if writer is None:
        writer = table.new_upsert().partial_update_by_name(list(columns)).create_writer()
        _writers[key] = writer
    writer.upsert({column: row.get(column) for column in columns})
    writer.flush()


def partial_upsert(name: str, columns: tuple[str, ...], row: dict[str, Any]) -> bool:
    """Write only `columns` on one PK row. Failures stay local to the stamp."""
    if not partial_enabled() or lookup_mode() != "native":
        return False
    try:
        _run_native(_partial_upsert(name, columns, row), 8.0)
        return True
    except Exception:
        try:
            _run_native(_reset_native(), 8.0)
        except Exception:
            pass
        return False


def scan_table(name: str) -> list[dict[str, Any]]:
    """Scan one Fluss PK table. Used by detector correlation at event time."""
    if name not in TABLES:
        return []
    now = time.time()
    cached = _scan_cache.get(name)
    if cached and now - cached[0] <= SCAN_CACHE_S:
        return cached[1]
    rows: list[dict[str, Any]] = []
    if lookup_mode() == "native":
        try:
            rows = _run_native(_scan_rows(name), 8.0)
        except Exception:
            rows = _sidecar_scan(name)
    else:
        rows = _sidecar_scan(name)
    _scan_cache[name] = (now, rows)
    return rows


def lookup_air(location: str = "london") -> dict[str, Any]:
    """Look up the current Fluss air-quality snapshot."""
    return _lookup("air", location)


def city_context() -> dict[str, Any]:
    """Current disruption, weather, air, transit, and incident rows from Fluss."""
    weather_rows = scan_table("weather")
    air_rows = scan_table("air")
    weather = next((row for row in weather_rows if row.get("location") == "london"), None)
    if weather is None and weather_rows:
        weather = weather_rows[0]
    air = next((row for row in air_rows if row.get("location") == "london"), None)
    if air is None and air_rows:
        air = air_rows[0]
    disruptions = [row for row in scan_table("disruptions") if row.get("active", False)]
    transit = [row for row in scan_table("transit") if row.get("disrupted", False)]
    incidents = {}
    for row in scan_table("incidents"):
        assigned = row.get("assigned")
        if assigned and row.get("status") != "resolved":
            incidents[str(assigned)] = row
    return {
        "disruptions": disruptions,
        "weather": weather,
        "air": air,
        "transit": transit,
        "incidents": incidents,
    }


def lookup_camera(camera_id: str) -> str:
    """Look up the current Fluss state of one traffic camera.

    Parameters
    ----------
    camera_id : str
        JamCam identifier, for example JamCams_00001.00001.
    """
    result = _lookup("cameras", camera_id)
    print(f"[react-tool] lookup_camera {camera_id} ok={result.get('ok')}", flush=True)
    return json.dumps(result, default=str)


def lookup_disruption(disruption_id: str) -> str:
    """Look up one current Fluss road-disruption record.

    Parameters
    ----------
    disruption_id : str
        Disruption identifier from the city disruption table.
    """
    result = _lookup("disruptions", disruption_id)
    print(f"[react-tool] lookup_disruption {disruption_id} ok={result.get('ok')}", flush=True)
    return json.dumps(result, default=str)


def lookup_weather(location: str = "london") -> str:
    """Look up the current Fluss weather snapshot.

    Parameters
    ----------
    location : str
        Weather location key. The demo stores a single london row.
    """
    result = _lookup("weather", location)
    print(f"[react-tool] lookup_weather {location} ok={result.get('ok')}", flush=True)
    return json.dumps(result, default=str)


def lookup_dock(dock_id: str) -> str:
    """Look up the current Fluss state of one cycle-hire dock.

    Parameters
    ----------
    dock_id : str
        Dock identifier, for example BikePoints_1.
    """
    result = _lookup("docks", dock_id)
    print(f"[react-tool] lookup_dock {dock_id} ok={result.get('ok')}", flush=True)
    return json.dumps(result, default=str)


def lookup_transit(line_id: str) -> str:
    """Look up the current Fluss state of one transit line.

    Parameters
    ----------
    line_id : str
        Line identifier, for example bakerloo.
    """
    result = _lookup("transit", line_id)
    print(f"[react-tool] lookup_transit {line_id} ok={result.get('ok')}", flush=True)
    return json.dumps(result, default=str)


def lookup_appliance(appliance_id: str) -> str:
    """Look up the current Fluss GPS state of one fire appliance.

    Parameters
    ----------
    appliance_id : str
        Appliance identifier, for example A222.
    """
    result = _lookup("appliances", appliance_id)
    print(f"[react-tool] lookup_appliance {appliance_id} ok={result.get('ok')}", flush=True)
    return json.dumps(result, default=str)


def lookup_incident(incident_id: str) -> str:
    """Look up one current Fluss incident record.

    Parameters
    ----------
    incident_id : str
        Incident identifier assigned to an appliance.
    """
    result = _lookup("incidents", incident_id)
    print(f"[react-tool] lookup_incident {incident_id} ok={result.get('ok')}", flush=True)
    return json.dumps(result, default=str)
