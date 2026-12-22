"""Durable TfL Journey Planner lookup for the Flink Agents ReAct loop.

The built-in tool-call action already wraps this function in
durable_execute. A disk journal keyed by action_id is the application
record: a TaskManager restart that re-enters the same event reuses the
saved advisory and does not call TfL again.
"""

from __future__ import annotations

import json
import os
import re
import tempfile

import journey

CACHE_DIR = os.environ.get(
    "JOURNEY_TOOL_CACHE_DIR", "/tmp/streamhouse-journey-cache")
ACTION_ID_RE = re.compile(r"^[A-Za-z0-9._:-]+$")
LINE_ID_RE = re.compile(r"^[A-Za-z0-9._-]+$")


def cache_dir() -> str:
    return os.environ.get("JOURNEY_TOOL_CACHE_DIR") or CACHE_DIR


def _cache_path(action_id: str) -> str:
    safe = re.sub(r"[^A-Za-z0-9._-]+", "_", action_id).strip("_") or "event"
    return os.path.join(cache_dir(), f"{safe}.json")


def _load_recorded(action_id: str) -> dict | None:
    if not action_id or not ACTION_ID_RE.match(action_id):
        return None
    try:
        with open(_cache_path(action_id), encoding="utf-8") as handle:
            payload = json.load(handle)
    except (OSError, TypeError, ValueError):
        return None
    return payload if isinstance(payload, dict) else None


def _save_recorded(action_id: str, payload: dict) -> None:
    if not action_id or not ACTION_ID_RE.match(action_id):
        return
    try:
        directory = cache_dir()
        os.makedirs(directory, exist_ok=True)
        fd, tmp = tempfile.mkstemp(prefix="journey-", suffix=".json", dir=directory)
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as handle:
                json.dump(payload, handle)
            os.replace(tmp, _cache_path(action_id))
        except Exception:
            try:
                os.remove(tmp)
            except OSError:
                pass
            raise
    except OSError:
        return


def lookup_journey(
    line_id: str,
    action_id: str = "",
    line_name: str = "",
    status: str = "",
    reason: str = "",
) -> str:
    """Ask TfL Journey Planner for a live re-route on a disrupted line.

    Parameters
    ----------
    line_id : str
        Line identifier, for example bakerloo.
    action_id : str
        Route-advisory ticket id. Reuse is keyed by this event.
    line_name : str
        Display name of the line.
    status : str
        Current line status, for example Severe Delays.
    reason : str
        Disruption reason from the transit feed.
    """
    recorded = _load_recorded(action_id)
    if recorded is not None:
        recorded = dict(recorded)
        recorded["source"] = "recorded"
        recorded.setdefault("ok", True)
        print(
            f"[react-tool] lookup_journey {line_id} action={action_id} "
            f"ok={recorded.get('ok')} source=recorded",
            flush=True,
        )
        return json.dumps(recorded, default=str)

    if not line_id or not LINE_ID_RE.match(line_id):
        result = {
            "ok": False,
            "line_id": line_id,
            "action_id": action_id,
            "error": "invalid line_id",
            "source": "tfl",
        }
        print(
            f"[react-tool] lookup_journey {line_id} action={action_id} "
            "ok=False source=tfl",
            flush=True,
        )
        return json.dumps(result)

    try:
        advisory = journey.route_advisory_for_line(
            line_id, line_name or line_id, status, reason)
    except Exception as error:  # noqa: BLE001 - tool failures stay model-visible
        advisory = None
        fail = {
            "ok": False,
            "line_id": line_id,
            "action_id": action_id,
            "error": str(error)[:200],
            "source": "tfl",
        }
        print(
            f"[react-tool] lookup_journey {line_id} action={action_id} "
            "ok=False source=tfl",
            flush=True,
        )
        return json.dumps(fail)

    if not advisory:
        result = {
            "ok": False,
            "line_id": line_id,
            "line": line_id,
            "line_name": line_name or line_id,
            "status": status,
            "reason": (reason or "")[:200],
            "action_id": action_id,
            "error": "planner returned no route",
            "source": "tfl",
        }
    else:
        evidence, recommendation = advisory
        result = dict(evidence)
        result.update({
            "ok": True,
            "line_id": line_id,
            "action_id": action_id,
            "recommendation": recommendation,
            "source": "tfl",
        })
        _save_recorded(action_id, result)

    print(
        f"[react-tool] lookup_journey {line_id} action={action_id} "
        f"ok={result.get('ok')} source=tfl",
        flush=True,
    )
    return json.dumps(result, default=str)
