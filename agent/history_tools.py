"""Iceberg history lookups for the Flink Agents ReAct loop.

Stdlib HTTP against the Flink SQL history sidecar. Live camera PK rows stay
on Fluss; these tools only read yesterday's Iceberg observations and corridor
verdicts so a ticket can cite what happened then.
"""

from __future__ import annotations

import fcntl
import json
import os
import re
import threading
import time
import urllib.error
import urllib.request
from datetime import datetime, timedelta, timezone

DEFAULT_HISTORY = "http://iceberg-query:8091"
# Iceberg SQL client queries land around a minute; keep the tool above that.
HISTORY_TIMEOUT_S = float(os.environ.get("HISTORY_TOOL_TIMEOUT_S", "100"))
# ReAct is single-threaded. Wait briefly for a cache fill, then return so
# camera tickets do not stall the join behind a Flink SQL client.
FILL_WAIT_S = float(os.environ.get("HISTORY_TOOL_WAIT_S", "2"))
CACHE_TTL_S = float(os.environ.get("HISTORY_TOOL_CACHE_S", "900"))
LOCK_PATH = os.environ.get("HISTORY_TOOL_LOCK", "/tmp/streamhouse-history.lock")
CACHE_DIR = os.environ.get(
    "HISTORY_TOOL_CACHE_DIR", "/tmp/streamhouse-history-cache")
CAMERA_ID_RE = re.compile(r"^[A-Za-z0-9._-]+$")
DAY_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
ROW_ID_RE = re.compile(r"^[A-Za-z0-9._:-]+$")
_CACHE: dict[str, tuple[float, dict]] = {}
_INFLIGHT: dict[str, threading.Thread] = {}
_LAST: dict[str, dict] = {}
_INFLIGHT_GUARD = threading.Lock()


def history_base() -> str:
    return (os.environ.get("HISTORY_QUERY_URL") or DEFAULT_HISTORY).rstrip("/")


def yesterday_utc() -> str:
    return (datetime.now(timezone.utc) - timedelta(days=1)).strftime("%Y-%m-%d")


def _cache_file(path: str) -> str:
    safe = re.sub(r"[^A-Za-z0-9._-]+", "_", path).strip("_") or "query"
    return os.path.join(CACHE_DIR, f"{safe}.json")


def _remember(path: str, payload: dict) -> None:
    stamped = time.time()
    stored = dict(payload)
    _CACHE[path] = (stamped, stored)
    try:
        os.makedirs(CACHE_DIR, exist_ok=True)
        with open(_cache_file(path), "w", encoding="utf-8") as handle:
            json.dump({"stamped": stamped, "payload": stored}, handle)
    except OSError:
        return


def _cached(path: str) -> dict | None:
    hit = _CACHE.get(path)
    if not hit:
        try:
            with open(_cache_file(path), encoding="utf-8") as handle:
                disk = json.load(handle)
            hit = (float(disk.get("stamped") or 0), dict(disk.get("payload") or {}))
            _CACHE[path] = hit
        except (OSError, TypeError, ValueError):
            hit = None
    if not hit:
        return None
    stamped, payload = hit
    if time.time() - stamped > CACHE_TTL_S:
        _CACHE.pop(path, None)
        try:
            os.remove(_cache_file(path))
        except OSError:
            pass
        return None
    cached = dict(payload)
    cached["cached"] = True
    return cached


def _query(path: str, timeout_s: float | None = None) -> dict:
    cached = _cached(path)
    if cached is not None:
        return cached
    # The sidecar runs one Flink SQL client at a time. Python workers do not
    # share a threading lock, so use a file lock and fail fast when busy.
    lock_file = open(LOCK_PATH, "a+", encoding="utf-8")
    try:
        fcntl.flock(lock_file.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        lock_file.close()
        return {
            "ok": False,
            "error": "history sidecar busy",
            "path": path,
            "source": "iceberg",
        }
    try:
        cached = _cached(path)
        if cached is not None:
            return cached
        url = f"{history_base()}{path}"
        request = urllib.request.Request(url, headers={"Accept": "application/json"})
        try:
            with urllib.request.urlopen(request, timeout=timeout_s or HISTORY_TIMEOUT_S) as response:
                payload = json.loads(response.read().decode())
        except urllib.error.HTTPError as error:
            body = error.read().decode("utf-8", "replace")[:200]
            return {"ok": False, "status": error.code, "error": body, "path": path, "source": "iceberg"}
        except Exception as error:  # noqa: BLE001 — tool failures become model-visible evidence
            return {"ok": False, "error": str(error)[:200], "path": path, "source": "iceberg"}
        if isinstance(payload, dict):
            payload.setdefault("ok", True)
            payload.setdefault("source", "iceberg")
        else:
            payload = {"ok": True, "value": payload, "source": "iceberg"}
        if payload.get("ok", True) and not payload.get("error"):
            _remember(path, payload)
        return payload
    finally:
        fcntl.flock(lock_file.fileno(), fcntl.LOCK_UN)
        lock_file.close()


def _fill(path: str, timeout_s: float | None = None) -> None:
    try:
        _LAST[path] = _query(path, timeout_s)
    finally:
        with _INFLIGHT_GUARD:
            current = _INFLIGHT.get(path)
            if current is threading.current_thread():
                _INFLIGHT.pop(path, None)


def _get(path: str, timeout_s: float | None = None) -> dict:
    cached = _cached(path)
    if cached is not None:
        return cached
    with _INFLIGHT_GUARD:
        thread = _INFLIGHT.get(path)
        busy_elsewhere = any(
            other is not thread and other.is_alive()
            for other in _INFLIGHT.values()
        )
        if (thread is None or not thread.is_alive()) and busy_elsewhere:
            return {
                "ok": False,
                "error": "history sidecar busy",
                "path": path,
                "source": "iceberg",
            }
        if thread is None or not thread.is_alive():
            thread = threading.Thread(
                target=_fill, args=(path, timeout_s), daemon=True)
            _INFLIGHT[path] = thread
            thread.start()
    thread.join(FILL_WAIT_S)
    cached = _cached(path)
    if cached is not None:
        return cached
    if thread.is_alive():
        return {
            "ok": False,
            "error": "history lookup started",
            "path": path,
            "source": "iceberg",
        }
    return dict(_LAST.get(path) or {
        "ok": False,
        "error": "history lookup failed",
        "path": path,
        "source": "iceberg",
    })


def lookup_camera_history(camera_id: str, day: str = "") -> str:
    """Look up one camera's Iceberg observations, preferring yesterday.

    Parameters
    ----------
    camera_id : str
        JamCam identifier, for example JamCams_00001.00001.
    day : str
        Optional UTC day YYYY-MM-DD. Empty means yesterday.
    """
    checked = str(camera_id or "").strip()
    if not CAMERA_ID_RE.match(checked):
        return json.dumps({"ok": False, "error": "invalid camera_id", "source": "iceberg"})
    wanted = str(day or "").strip() or yesterday_utc()
    if not DAY_RE.match(wanted):
        return json.dumps({"ok": False, "error": "invalid day", "source": "iceberg"})
    payload = _get(f"/camera/{checked}?day={wanted}")
    rows = list(payload.get("rows") or []) if payload.get("ok", True) else []
    latest = rows[0] if rows else None
    headline = payload.get("headline") or (
        f"{len(rows)} observations for {checked} on {wanted}"
        if payload.get("ok", True) else payload.get("error") or "history lookup failed"
    )
    result = {
        "ok": bool(payload.get("ok", True)) and not payload.get("error"),
        "source": "iceberg",
        "camera_id": checked,
        "day": wanted,
        "count": len(rows),
        "latest": latest,
        "headline": headline,
        "error": payload.get("error"),
    }
    print(
        f"[react-tool] lookup_camera_history {checked} day={wanted} "
        f"ok={result['ok']} count={result['count']} error={result.get('error')}",
        flush=True,
    )
    return json.dumps(result, default=str)


def lookup_corridor_history(appliance_id: str = "", as_of: str = "") -> str:
    """Look up Iceberg corridor verdicts, including yesterday's 14:05 seed.

    Parameters
    ----------
    appliance_id : str
        Optional appliance or ICEBERG-SEED segment. Empty returns the post-mortem.
    as_of : str
        Optional timestamp fragment, for example 14:05.
    """
    payload = _get("/corridor/postmortem")
    rows = list(payload.get("rows") or []) if payload.get("ok", True) else []
    segment = str(appliance_id or "").strip()
    as_of_text = str(as_of or "").strip()
    if segment:
        if not ROW_ID_RE.match(segment):
            return json.dumps({"ok": False, "error": "invalid appliance_id", "source": "iceberg"})
        rows = [row for row in rows if (row.get("appliance_id") or "") == segment]
    if as_of_text:
        rows = [
            row for row in rows
            if as_of_text in (row.get("updated_ts") or "") or as_of_text == (row.get("dt") or "")
        ]
    headline = payload.get("headline") or "No corridor verdicts in Iceberg yet."
    if rows:
        row = rows[0]
        headline = (
            f"{row.get('appliance_id')} was {row.get('verdict')} at "
            f"{row.get('updated_ts')} — {row.get('evidence')}"
        )
    elif segment or as_of_text:
        headline = "No matching corridor verdicts in Iceberg for that appliance/as_of."
    result = {
        "ok": bool(payload.get("ok", True)) and not payload.get("error"),
        "source": "iceberg",
        "appliance_id": segment or None,
        "as_of": as_of_text or None,
        "count": len(rows[:20]),
        "rows": rows[:20],
        "headline": headline,
        "yesterday": payload.get("yesterday"),
        "error": payload.get("error"),
    }
    print(
        f"[react-tool] lookup_corridor_history {segment or '-'} "
        f"ok={result['ok']} count={result['count']}",
        flush=True,
    )
    return json.dumps(result, default=str)
