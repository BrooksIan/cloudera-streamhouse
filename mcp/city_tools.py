"""City MCP tools over the existing Streamhouse sidecars.

Stdlib HTTP so host unit tests need no extra packages. Reads go to the Fluss
lookup sidecar and the Iceberg history sidecar. The only write is
agent_decide, which posts to the BFF HITL gate; that gate publishes
agent.control and the executor lands the outcome on agent.audit.
"""

from __future__ import annotations

import importlib
import json
import os
import re
import sys
import urllib.error
import urllib.request
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Callable

DEFAULT_LOOKUP = "http://fluss-lookup:8088"
DEFAULT_HISTORY = "http://iceberg-query:8091"
DEFAULT_BFF = "http://bff:8200"
DEFAULT_SLA_MS = 600_000.0
DEFAULT_STALE_FACTOR = 2.0
MODEL_NAME = "city-semantics.ossie.yaml"
CAMERA_ID_RE = re.compile(r"^[A-Za-z0-9._-]+$")
ROW_ID_RE = re.compile(r"^[A-Za-z0-9._:-]+$")
SLA_RE = re.compile(r"freshness_sla_ms:\s*([0-9.]+)")
STALE_RE = re.compile(r"stale_factor:\s*([0-9.]+)")
MODEL_NAME_RE = re.compile(r"^name:\s*(\S+)", re.M)

HttpGet = Callable[[str, float], dict[str, Any]]
HttpPost = Callable[[str, dict[str, Any], float], dict[str, Any]]


def _agent_module(name: str):
    """Host tests live beside agent/; the MCP image copies those modules onto /app."""
    try:
        return importlib.import_module(name)
    except ModuleNotFoundError:
        sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "agent"))
        return importlib.import_module(name)


def _replay_module():
    return _agent_module("replay")


def lookup_base() -> str:
    return (os.environ.get("FLUSS_LOOKUP_URL") or DEFAULT_LOOKUP).rstrip("/")


def history_base() -> str:
    return (os.environ.get("HISTORY_QUERY_URL") or DEFAULT_HISTORY).rstrip("/")


def bff_base() -> str:
    return (os.environ.get("BFF_URL") or DEFAULT_BFF).rstrip("/")


def _model_path() -> Path | None:
    env = (os.environ.get("OSSIE_MODEL_PATH") or "").strip()
    here = Path(__file__).resolve().parent
    candidates = []
    if env:
        candidates.append(Path(env))
    candidates.extend([
        Path("/semantics") / MODEL_NAME,
        here.parent / "semantics" / MODEL_NAME,
        Path.cwd() / "semantics" / MODEL_NAME,
    ])
    for path in candidates:
        if path.is_file():
            return path
    return None


def ossie_sla() -> dict[str, Any]:
    env_sla = (os.environ.get("FRESHNESS_SLA_MS") or "").strip()
    sla = float(env_sla) if env_sla else DEFAULT_SLA_MS
    stale = DEFAULT_STALE_FACTOR
    name = "streamhouse_city"
    path = _model_path()
    if path is not None:
        text = path.read_text(encoding="utf-8")
        if not env_sla:
            match = SLA_RE.search(text)
            if match:
                sla = float(match.group(1))
        match = STALE_RE.search(text)
        if match:
            stale = float(match.group(1))
        match = MODEL_NAME_RE.search(text)
        if match:
            name = match.group(1)
    return {"freshnessSlaMs": sla, "staleFactor": stale, "ossieModel": name}


def _decode(raw: bytes) -> dict[str, Any]:
    payload = json.loads(raw.decode("utf-8"))
    if isinstance(payload, dict):
        return payload
    return {"ok": True, "value": payload}


def http_get(url: str, timeout_s: float = 8.0) -> dict[str, Any]:
    request = urllib.request.Request(url, headers={"Accept": "application/json"})
    try:
        with urllib.request.urlopen(request, timeout=timeout_s) as response:
            payload = _decode(response.read())
    except urllib.error.HTTPError as error:
        body = error.read().decode("utf-8", "replace")[:300]
        try:
            parsed = json.loads(body)
            if isinstance(parsed, dict):
                parsed.setdefault("ok", False)
                parsed.setdefault("status", error.code)
                return parsed
        except json.JSONDecodeError:
            pass
        return {"ok": False, "status": error.code, "error": body, "url": url}
    except Exception as error:  # noqa: BLE001 — tool failures become model-visible evidence
        return {"ok": False, "error": str(error)[:200], "url": url}
    payload.setdefault("ok", True)
    return payload


def http_post(url: str, body: dict[str, Any], timeout_s: float = 8.0) -> dict[str, Any]:
    data = json.dumps(body).encode("utf-8")
    request = urllib.request.Request(
        url,
        data=data,
        headers={"Accept": "application/json", "Content-Type": "application/json"},
        method="POST",
    )
    try:
        with urllib.request.urlopen(request, timeout=timeout_s) as response:
            payload = _decode(response.read())
    except urllib.error.HTTPError as error:
        raw = error.read().decode("utf-8", "replace")[:300]
        try:
            parsed = json.loads(raw)
            if isinstance(parsed, dict):
                parsed.setdefault("ok", False)
                parsed.setdefault("status", error.code)
                return parsed
        except json.JSONDecodeError:
            pass
        return {"ok": False, "status": error.code, "error": raw, "url": url}
    except Exception as error:  # noqa: BLE001
        return {"ok": False, "error": str(error)[:200], "url": url}
    payload.setdefault("ok", True)
    return payload


def _parse_ts(value: Any) -> datetime | None:
    if not value:
        return None
    text = str(value).replace("Z", "+00:00")
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed


def freshness_for(camera: dict[str, Any], now: datetime | None = None) -> dict[str, Any]:
    sla = ossie_sla()
    clock = now or datetime.now(timezone.utc)
    capture = _parse_ts(camera.get("capture_ts"))
    age_ms = None if capture is None else max(0, int((clock - capture).total_seconds() * 1000))
    available = bool(camera.get("available"))
    if not available or age_ms is None or age_ms > sla["freshnessSlaMs"] * sla["staleFactor"]:
        freshness = "dead"
    elif age_ms > sla["freshnessSlaMs"]:
        freshness = "stale"
    else:
        freshness = "fresh"
    evidence = (
        f"{camera.get('camera_id')} capture_ts={camera.get('capture_ts')} "
        f"ageMs={age_ms} freshness={freshness} "
        f"SLA fresh≤{int(sla['freshnessSlaMs'])}ms from Ossie {sla['ossieModel']}"
    )
    return {
        "ageMs": age_ms,
        "freshness": freshness,
        "freshnessSlaMs": sla["freshnessSlaMs"],
        "staleFactor": sla["staleFactor"],
        "ossieModel": sla["ossieModel"],
        "evidence": evidence,
    }


def _require_id(value: str, pattern: re.Pattern[str], label: str) -> str | dict[str, Any]:
    text = (value or "").strip()
    if not text or not pattern.match(text):
        return {"ok": False, "error": f"invalid {label}"}
    return text


def city_camera_state(
    camera_id: str,
    getter: HttpGet = http_get,
) -> dict[str, Any]:
    checked = _require_id(camera_id, CAMERA_ID_RE, "camera_id")
    if isinstance(checked, dict):
        return checked
    row = getter(f"{lookup_base()}/tables/cameras/{checked}", 8.0)
    if not row.get("ok", True) or row.get("error") or row.get("status") in (404, 503):
        return {
            "ok": False,
            "camera_id": checked,
            "error": row.get("error") or row.get("detail") or "camera lookup failed",
            "status": row.get("status"),
        }
    view = dict(row)
    view.update(freshness_for(row))
    view["ok"] = True
    view["source"] = "fluss"
    prefix = getter(f"{lookup_base()}/prefix/actions/{checked}", 8.0)
    actions = list(prefix.get("rows") or []) if prefix.get("ok", True) and not prefix.get("error") else []
    view["actions"] = actions[:20]
    view["actionCount"] = len(actions)
    view["actionLookup"] = prefix.get("lookup") or "prefix"
    return view


def _point_lookup(
    table: str,
    row_id: str,
    label: str,
    getter: HttpGet,
) -> dict[str, Any]:
    checked = _require_id(row_id, ROW_ID_RE, label)
    if isinstance(checked, dict):
        return checked
    row = getter(f"{lookup_base()}/tables/{table}/{checked}", 8.0)
    if not row.get("ok", True) or row.get("error") or row.get("status") in (404, 503):
        return {
            "ok": False,
            label: checked,
            "error": row.get("error") or row.get("detail") or f"{table} lookup failed",
            "status": row.get("status"),
        }
    out = dict(row)
    out["ok"] = True
    out["source"] = "fluss"
    out["table"] = table
    return out


def city_camera_replay(
    camera_id: str,
    getter: HttpGet = http_get,
    poster: HttpPost = http_post,
    publish: bool = True,
) -> dict[str, Any]:
    """Classify one historical Iceberg observation and publish one proposal.

    The proposal lands on agent.replay in the Fluss profile so the Agents
    job can look up yesterday, then on agent.actions. It does not rewrite
    jamcam.observations or the live camera PK row.
    """
    checked = _require_id(camera_id, CAMERA_ID_RE, "camera_id")
    if isinstance(checked, dict):
        return checked
    yesterday = (datetime.now(timezone.utc) - timedelta(days=1)).strftime("%Y-%m-%d")
    history = getter(f"{history_base()}/camera/{checked}?day={yesterday}", 180.0)
    if history.get("ok") is False and history.get("error"):
        return {"ok": False, "camera_id": checked, "error": history.get("error"), "source": "iceberg"}
    rows = list(history.get("rows") or [])
    if not rows:
        history = getter(f"{history_base()}/camera/{checked}", 180.0)
        if history.get("ok") is False and history.get("error"):
            return {"ok": False, "camera_id": checked, "error": history.get("error"), "source": "iceberg"}
        rows = list(history.get("rows") or [])
    sla = ossie_sla()
    built = _replay_module().replay_action(
        rows,
        float(sla["freshnessSlaMs"]),
        str(sla["ossieModel"]),
    )
    if not built.get("ok"):
        built["camera_id"] = checked
        return built
    built["camera_id"] = checked
    built["ossieRelationship"] = "observation_to_camera"
    built["ossieDataset"] = "camera_observations"
    if not publish:
        return built
    posted = poster(f"{bff_base()}/api/agent-actions/replay", {"action": built["action"]}, 30.0)
    if posted.get("ok") is False or posted.get("error"):
        return {
            "ok": False,
            "camera_id": checked,
            "error": posted.get("error") or "replay publish failed",
            "status": posted.get("status"),
            "action": built["action"],
            "write_path": built["write_path"],
        }
    built["published"] = True
    built["action_id"] = built["action"]["action_id"]
    return built


def city_camera_history(
    camera_id: str,
    day: str = "",
    getter: HttpGet = http_get,
) -> dict[str, Any]:
    """Read one camera's Iceberg observations. Does not publish a proposal."""
    checked = _require_id(camera_id, CAMERA_ID_RE, "camera_id")
    if isinstance(checked, dict):
        return checked
    wanted = (day or "").strip() or (
        datetime.now(timezone.utc) - timedelta(days=1)
    ).strftime("%Y-%m-%d")
    if not re.match(r"^\d{4}-\d{2}-\d{2}$", wanted):
        return {"ok": False, "camera_id": checked, "error": "invalid day", "source": "iceberg"}
    history = getter(f"{history_base()}/camera/{checked}?day={wanted}", 180.0)
    if history.get("ok") is False and history.get("error"):
        return {
            "ok": False,
            "camera_id": checked,
            "error": history.get("error"),
            "source": "iceberg",
        }
    rows = list(history.get("rows") or [])
    latest = rows[0] if rows else None
    return {
        "ok": True,
        "source": "iceberg",
        "camera_id": checked,
        "day": wanted,
        "count": len(rows),
        "latest": latest,
        "headline": history.get("headline") or (
            f"{len(rows)} observations for {checked} on {wanted}"
        ),
        "ossieRelationship": "observation_to_camera",
        "ossieDataset": "camera_observations",
        "rows": rows[:80],
    }


def city_dock_state(dock_id: str, getter: HttpGet = http_get) -> dict[str, Any]:
    return _point_lookup("docks", dock_id, "dock_id", getter)


def city_transit_state(line_id: str, getter: HttpGet = http_get) -> dict[str, Any]:
    return _point_lookup("transit", line_id, "line_id", getter)


def city_corridor_history(
    segment_id: str = "",
    as_of: str = "",
    getter: HttpGet = http_get,
) -> dict[str, Any]:
    payload = getter(f"{history_base()}/corridor/postmortem", 180.0)
    if not payload.get("ok", True) and payload.get("error"):
        return {"ok": False, "error": payload.get("error"), "source": "iceberg"}
    rows = list(payload.get("rows") or [])
    segment = (segment_id or "").strip()
    as_of_text = (as_of or "").strip()
    if segment:
        if not ROW_ID_RE.match(segment):
            return {"ok": False, "error": "invalid segment_id"}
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
        headline = "No matching corridor verdicts in Iceberg for that segment/as_of."
    return {
        "ok": True,
        "source": "iceberg",
        "beat": payload.get("beat") or "corridor-postmortem",
        "question": payload.get("question") or "Why was the corridor blocked at 14:05?",
        "headline": headline,
        "segment_id": segment or None,
        "as_of": as_of_text or None,
        "rows": rows[:80],
        "count": len(rows[:80]),
    }


def agent_pending_actions(getter: HttpGet = http_get) -> dict[str, Any]:
    payload = getter(f"{bff_base()}/api/agent-events", 8.0)
    if payload.get("ok") is False:
        # Fallback: bounded live action cache, newest pending rows only.
        scan = getter(f"{lookup_base()}/tables/actions/live?resolved_limit=40", 8.0)
        rows = list(scan.get("rows") or [])
        pending = [
            row for row in rows
            if (row.get("status") or "") == "PENDING_APPROVAL"
        ]
        pending.sort(key=lambda row: str(row.get("updated_ts") or ""), reverse=True)
        briefs = [_pending_brief(row) for row in pending[:40]]
        return {
            "ok": bool(scan.get("ok", True) and not scan.get("error")),
            "source": "fluss",
            "hitlEnforced": True,
            "actions": briefs,
            "count": len(briefs),
            "error": scan.get("error"),
        }
    actions = [
        action for action in (payload.get("actions") or [])
        if action.get("status") == "PENDING_APPROVAL" and not action.get("superseded_by")
    ]
    briefs = [_pending_brief(row) for row in actions[:40]]
    return {
        "ok": True,
        "source": "bff-hitl",
        "hitlEnforced": bool(payload.get("hitlEnforced", True)),
        "actions": briefs,
        "count": len(briefs),
    }


def _pending_brief(row: dict[str, Any]) -> dict[str, Any]:
    """Keep pending-queue rows card-sized for ReAct and the Action State Store."""
    recommendation = str(row.get("recommendation") or "")
    return {
        "action_id": row.get("action_id"),
        "camera_id": row.get("camera_id"),
        "kind": row.get("kind"),
        "status": row.get("status"),
        "recommendation": recommendation[:120],
        "updated_ts": row.get("updated_ts"),
    }


def agent_decide(
    action_id: str,
    approve: bool | str,
    reason: str = "",
    poster: HttpPost = http_post,
) -> dict[str, Any]:
    checked = _require_id(action_id, ROW_ID_RE, "action_id")
    if isinstance(checked, dict):
        return checked
    if isinstance(approve, str):
        flag = approve.strip().lower()
        if flag in ("true", "1", "yes", "approved", "approve"):
            approved = True
        elif flag in ("false", "0", "no", "rejected", "reject"):
            approved = False
        else:
            return {"ok": False, "error": "approve must be true or false"}
    else:
        approved = bool(approve)
    decision = "APPROVED" if approved else "REJECTED"
    actor = "mcp-host"
    note = (reason or "").strip()
    if note:
        actor = f"mcp-host: {note}"[:80]
    result = poster(
        f"{bff_base()}/api/agent-actions/{checked}/decision",
        {"decision": decision, "actor": actor},
        8.0,
    )
    if result.get("ok") is False or result.get("error"):
        return {
            "ok": False,
            "action_id": checked,
            "decision": decision,
            "error": result.get("error") or "HITL gate refused the decision",
            "status": result.get("status"),
            "write_path": "bff /api/agent-actions/:id/decision → agent.control → executor → agent.audit",
        }
    return {
        "ok": True,
        "action_id": checked,
        "decision": result.get("decision") or decision,
        "actor": actor,
        "write_path": "bff /api/agent-actions/:id/decision → agent.control → executor → agent.audit",
    }


def agent_audit_tail(n: int = 20, getter: HttpGet = http_get) -> dict[str, Any]:
    try:
        limit = int(n)
    except (TypeError, ValueError):
        return {"ok": False, "error": "n must be an integer"}
    limit = max(1, min(limit, 80))
    payload = getter(f"{history_base()}/audit", 180.0)
    if payload.get("ok") is False and payload.get("error"):
        return {"ok": False, "error": payload.get("error"), "source": "iceberg"}
    rows = list(payload.get("rows") or [])[:limit]
    return {
        "ok": True,
        "source": "iceberg",
        "beat": payload.get("beat") or "approval-audit",
        "question": payload.get("question") or "Show every action the officer approved this week",
        "headline": payload.get("headline") or f"Latest {len(rows)} approved decisions",
        "rows": rows,
        "count": len(rows),
    }


SCAN_TIMEOUT_S = 45.0
WATCH_CAP = 5
NOTABLE_SEVERITY = {"Moderate", "Severe", "Serious", "High"}


def _flag(value: Any) -> bool:
    if isinstance(value, str):
        return value.strip().lower() in {"true", "1", "yes"}
    return bool(value)


def _num(value: Any) -> int | None:
    if isinstance(value, bool) or value is None or value == "":
        return None
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def _table_rows(
    name: str,
    getter: HttpGet,
    timeout_s: float = SCAN_TIMEOUT_S,
) -> tuple[list[dict[str, Any]] | None, str | None]:
    payload = getter(f"{lookup_base()}/tables/{name}", timeout_s)
    if payload.get("ok") is False or payload.get("status") in (404, 503):
        return None, str(payload.get("error") or payload.get("detail") or f"{name} scan failed")
    rows = payload.get("rows")
    if rows is None and isinstance(payload.get("cameras"), list):
        rows = payload["cameras"]
    if not isinstance(rows, list):
        return None, f"{name} scan returned no rows"
    return [row for row in rows if isinstance(row, dict)], None


def _road_head(name: Any) -> str:
    return str(name or "").split("/")[0].strip()


def _notable(row: dict[str, Any]) -> bool:
    return (
        str(row.get("severity") or "") in NOTABLE_SEVERITY
        or str(row.get("level_of_interest") or "") == "High"
        or _flag(row.get("has_closures"))
    )


def _camera_brief(camera: dict[str, Any], view: dict[str, Any], distance_m: int | None = None) -> dict[str, Any]:
    brief = {
        "camera_id": camera.get("camera_id"),
        "common_name": camera.get("common_name"),
        "freshness": view["freshness"],
        "ageMs": view["ageMs"],
    }
    if distance_m is not None:
        brief["distance_m"] = distance_m
    return brief


def _disruption_brief(row: dict[str, Any], camera: dict[str, Any] | None = None) -> dict[str, Any]:
    brief = {
        "disruption_id": row.get("disruption_id"),
        "road": row.get("road"),
        "category": row.get("category"),
        "severity": row.get("severity"),
        "level_of_interest": row.get("level_of_interest"),
        "has_closures": _flag(row.get("has_closures")),
        "comments": str(row.get("comments") or "")[:180],
    }
    if camera is not None:
        brief["camera"] = camera
    return brief


def _cameras_within(
    disruption: dict[str, Any],
    cameras: list[dict[str, Any]],
    radius_m: float,
) -> list[tuple[int, dict[str, Any]]]:
    dlat, dlon = disruption.get("lat"), disruption.get("lon")
    if dlat is None or dlon is None:
        return []
    fusion = _agent_module("fusion")
    hits: list[tuple[int, dict[str, Any]]] = []
    for camera in cameras:
        lat, lon = camera.get("lat"), camera.get("lon")
        if lat is None or lon is None:
            continue
        try:
            distance = fusion.haversine_m(float(lat), float(lon), float(dlat), float(dlon))
        except (TypeError, ValueError):
            continue
        if distance <= radius_m:
            hits.append((round(distance), camera))
    hits.sort(key=lambda item: item[0])
    return hits


def city_road_watch(
    getter: HttpGet = http_get,
    now: datetime | None = None,
) -> dict[str, Any]:
    """Closures with no camera, closures on a dead camera, and dead-camera clusters."""
    cameras, camera_error = _table_rows("cameras", getter)
    disruptions, disruption_error = _table_rows("disruptions", getter)
    if cameras is None or disruptions is None:
        return {
            "ok": False,
            "error": camera_error or disruption_error or "road watch scan failed",
            "source": "fluss",
        }
    fusion = _agent_module("fusion")
    radius = fusion.CORRELATION_RADIUS_M
    views = {id(camera): freshness_for(camera, now) for camera in cameras}
    blind: list[dict[str, Any]] = []
    on_dead: list[dict[str, Any]] = []
    for disruption in disruptions:
        if not _flag(disruption.get("active")):
            continue
        if disruption.get("lat") is None or disruption.get("lon") is None:
            continue
        nearby = _cameras_within(disruption, cameras, radius)
        breached = [
            (distance, camera)
            for distance, camera in nearby
            if views[id(camera)]["freshness"] in ("dead", "stale")
        ]
        if not nearby:
            blind.append(_disruption_brief(disruption))
        elif breached:
            distance, camera = breached[0]
            on_dead.append(_disruption_brief(
                disruption,
                _camera_brief(camera, views[id(camera)], distance),
            ))

    def rank(row: dict[str, Any]) -> tuple[int, str]:
        return (0 if _notable(row) else 1, str(row.get("road") or ""))

    blind.sort(key=rank)
    on_dead.sort(key=rank)
    clusters: dict[str, dict[str, Any]] = {}
    for camera in cameras:
        view = views[id(camera)]
        if view["freshness"] != "dead":
            continue
        head = _road_head(camera.get("common_name"))
        if not head:
            continue
        key = head.casefold()
        bucket = clusters.setdefault(key, {"road": head, "count": 0, "cameras": []})
        bucket["count"] += 1
        if len(bucket["cameras"]) < WATCH_CAP:
            bucket["cameras"].append(_camera_brief(camera, view))
    dead_clusters = [bucket for bucket in clusters.values() if bucket["count"] >= 2]
    dead_clusters.sort(key=lambda bucket: (-bucket["count"], bucket["road"]))
    weather_rows, _weather_error = _table_rows("weather", getter)
    air_rows, _air_error = _table_rows("air", getter)
    cause = fusion.adverse_weather(weather_rows[0] if weather_rows else None)
    payload: dict[str, Any] = {
        "ok": True,
        "source": "fluss",
        "radius_m": radius,
        "blind": blind[:WATCH_CAP],
        "on_dead_camera": on_dead[:WATCH_CAP],
        "dead_clusters": dead_clusters[:WATCH_CAP],
        "blind_count": len(blind),
        "on_dead_camera_count": len(on_dead),
        "dead_cluster_count": len(dead_clusters),
    }
    ossie = _ossie_module()
    payload["ossieModel"] = ossie_sla()["ossieModel"]
    payload["weather_field"] = "weather_state.adverse_weather"
    payload["air_field"] = "air_state.poor_air"
    if cause:
        payload["cause"] = cause
    if air_rows:
        band = air_rows[0].get("forecast_band")
        payload["air_band"] = band
        payload["poor_air"] = ossie.poor_air(band)
    return payload


def _ossie_module():
    return _agent_module("ossie")


def _live_metric_tables(getter: HttpGet) -> tuple[dict[str, list[dict[str, Any]]] | None, str | None]:
    tables: dict[str, list[dict[str, Any]]] = {}
    for dataset, lookup in (
        ("camera_state", "cameras"),
        ("dock_state", "docks"),
        ("corridor_state", "corridors"),
        ("agent_action", "actions"),
    ):
        rows, error = _table_rows(lookup, getter)
        if rows is None:
            return None, error
        tables[dataset] = rows
    return tables, None


def city_metrics(
    getter: HttpGet = http_get,
    scope: str = "live",
    now: datetime | None = None,
) -> dict[str, Any]:
    """Evaluate Ossie metric SQL. Live metrics read Fluss; history metrics read Iceberg."""
    ossie = _ossie_module()
    if not ossie.eval_enabled():
        return {"ok": False, "error": "Ossie metric evaluation is off", "ossieEval": False}
    wanted = (scope or "live").strip().lower()
    if wanted not in {"live", "history", "all"}:
        return {"ok": False, "error": "scope must be live, history, or all"}
    model = ossie.load_model()
    sla = ossie_sla()
    metrics: list[dict[str, Any]] = []
    if wanted in {"live", "all"}:
        tables, error = _live_metric_tables(getter)
        if tables is None:
            return {"ok": False, "error": error or "live metric scan failed", "source": "fluss"}
        live = ossie.evaluate_live(tables, model, as_of=now)
        if not live.get("ok"):
            return live
        metrics.extend(live.get("metrics") or [])
    if wanted in {"history", "all"}:
        history = getter(f"{history_base()}/metrics", 180.0)
        if history.get("ok") is False or history.get("error"):
            return {
                "ok": False,
                "error": history.get("error") or "history metric query failed",
                "source": "iceberg",
            }
        metrics.extend(history.get("metrics") or [])
    by_name = {row.get("name"): row.get("value") for row in metrics if row.get("ok")}
    return {
        "ok": True,
        "source": "ossie",
        "scope": wanted,
        "ossieModel": sla["ossieModel"],
        "freshnessSlaMs": sla["freshnessSlaMs"],
        "metrics": metrics,
        "values": by_name,
        "evidence": (
            f"sla_breach_count={by_name.get('sla_breach_count')} "
            f"fleet_fresh_pct={by_name.get('fleet_fresh_pct')} "
            f"from Ossie {sla['ossieModel']} metric SQL"
        ),
    }


def city_metric(
    name: str,
    getter: HttpGet = http_get,
) -> dict[str, Any]:
    ossie = _ossie_module()
    metric = ossie.find_metric(name)
    if metric is None:
        return {"ok": False, "error": f"unknown Ossie metric {name}"}
    report = city_metrics(getter=getter, scope=metric["scope"])
    if not report.get("ok"):
        return report
    for row in report.get("metrics") or []:
        if row.get("name") == metric["name"]:
            return {
                "ok": bool(row.get("ok")),
                "name": row.get("name"),
                "value": row.get("value"),
                "sql": row.get("sql"),
                "dataset": row.get("dataset"),
                "scope": row.get("scope"),
                "ossieModel": report.get("ossieModel"),
                "freshnessSlaMs": report.get("freshnessSlaMs"),
                "evidence": (
                    f"{row.get('name')}={row.get('value')} from Ossie "
                    f"{report.get('ossieModel')} metric SQL"
                ),
                "error": row.get("error"),
            }
    return {"ok": False, "error": f"metric {name} was not evaluated"}


def city_fleet_freshness(
    getter: HttpGet = http_get,
    now: datetime | None = None,
) -> dict[str, Any]:
    """Fleet counts against the Ossie freshness SLA, plus the oldest cameras."""
    cameras, error = _table_rows("cameras", getter)
    if cameras is None:
        return {"ok": False, "error": error or "camera scan failed", "source": "fluss"}
    scored = []
    for camera in cameras:
        view = freshness_for(camera, now)
        scored.append((camera, view))
    total = len(scored)
    fresh = sum(1 for _camera, view in scored if view["freshness"] == "fresh")
    stale = sum(1 for _camera, view in scored if view["freshness"] == "stale")
    dead = sum(1 for _camera, view in scored if view["freshness"] == "dead")
    sla = ossie_sla()
    worst = sorted(scored, key=lambda item: (item[1]["ageMs"] is None, -(item[1]["ageMs"] or 0)))
    breach = stale + dead
    pct = round(fresh / total, 4) if total else None
    ossie = _ossie_module()
    evaluated = None
    if ossie.eval_enabled():
        evaluated = city_metrics(getter=getter, scope="live", now=now)
        if evaluated.get("ok"):
            values = evaluated.get("values") or {}
            if values.get("sla_breach_count") is not None:
                breach = int(values["sla_breach_count"])
            if values.get("fleet_fresh_pct") is not None:
                pct = round(float(values["fleet_fresh_pct"]), 4)
            if values.get("camera_count") is not None:
                total = int(values["camera_count"])
    return {
        "ok": True,
        "source": "fluss",
        "total": total,
        "fresh": fresh,
        "stale": stale,
        "dead": dead,
        "sla_breach_count": breach,
        "fleet_fresh_pct": pct,
        "freshnessSlaMs": sla["freshnessSlaMs"],
        "staleFactor": sla["staleFactor"],
        "ossieModel": sla["ossieModel"],
        "ossieEval": bool(evaluated and evaluated.get("ok")),
        "evidence": (
            f"sla_breach_count={breach} fleet_fresh_pct="
            f"{(pct if pct is not None else 0)} "
            f"SLA fresh≤{int(sla['freshnessSlaMs'])}ms from Ossie {sla['ossieModel']}"
        ),
        "worst": [_camera_brief(camera, view) for camera, view in worst[:WATCH_CAP]],
    }


def city_mobility_watch(getter: HttpGet = http_get) -> dict[str, Any]:
    """Empty and full docks, disrupted rail, and a short bus-diversion summary."""
    docks, dock_error = _table_rows("docks", getter)
    transit, transit_error = _table_rows("transit", getter)
    if docks is None or transit is None:
        return {
            "ok": False,
            "error": dock_error or transit_error or "mobility scan failed",
            "source": "fluss",
        }
    empty = []
    full = []
    for dock in docks:
        bikes = _num(dock.get("bikes"))
        spaces = _num(dock.get("empty_docks"))
        if bikes == 0:
            empty.append(dock)
        elif spaces == 0 and bikes is not None:
            full.append(dock)
    empty.sort(key=lambda dock: -(_num(dock.get("total_docks")) or 0))
    full.sort(key=lambda dock: -(_num(dock.get("bikes")) or 0))

    def dock_brief(dock: dict[str, Any]) -> dict[str, Any]:
        return {
            "dock_id": dock.get("dock_id"),
            "common_name": dock.get("common_name"),
            "bikes": _num(dock.get("bikes")),
            "empty_docks": _num(dock.get("empty_docks")),
            "total_docks": _num(dock.get("total_docks")),
        }

    rail = []
    bus_reasons: dict[str, int] = {}
    bus_count = 0
    for line in transit:
        disrupted = _flag(line.get("disrupted")) or (
            str(line.get("status") or "") not in {"", "Good Service"}
        )
        if not disrupted:
            continue
        if str(line.get("mode") or "") == "bus":
            bus_count += 1
            head = str(line.get("reason") or "").strip().replace("\n", " ")[:90]
            if head:
                bus_reasons[head] = bus_reasons.get(head, 0) + 1
            continue
        rail.append({
            "line_id": line.get("line_id"),
            "line_name": line.get("line_name") or line.get("line_id"),
            "mode": line.get("mode"),
            "status": line.get("status"),
            "reason": str(line.get("reason") or "")[:180],
        })
    bus_heads = [
        {"reason": reason, "count": count}
        for reason, count in sorted(bus_reasons.items(), key=lambda item: (-item[1], item[0]))[:3]
    ]
    sla = ossie_sla()
    return {
        "ok": True,
        "source": "fluss",
        "extreme_dock_count": len(empty) + len(full),
        "dock_extreme_field": "dock_state.dock_extreme",
        "ossieModel": sla["ossieModel"],
        "evidence": (
            f"extreme_dock_count={len(empty) + len(full)} from Ossie "
            f"{sla['ossieModel']} dock_state.dock_extreme"
        ),
        "empty_docks": [dock_brief(dock) for dock in empty[:WATCH_CAP]],
        "full_docks": [dock_brief(dock) for dock in full[:WATCH_CAP]],
        "rail": rail,
        "bus_special_count": bus_count,
        "bus_reasons": bus_heads,
    }


TOOL_SPECS: list[dict[str, Any]] = [
    {
        "name": "city_camera_state",
        "description": (
            "Look up one traffic camera from Fluss current state, cite "
            "freshness against the Ossie SLA, and prefix-lookup that camera's action tickets."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "camera_id": {
                    "type": "string",
                    "description": "JamCam identifier, for example JamCams_00001.00001",
                }
            },
            "required": ["camera_id"],
        },
    },
    {
        "name": "city_camera_replay",
        "description": (
            "Replay one camera's Iceberg history through the freshness detector. "
            "Publishes a single replay-freshness proposal. Does not change live camera state."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "camera_id": {
                    "type": "string",
                    "description": "JamCam identifier, for example JamCams_00001.00001",
                }
            },
            "required": ["camera_id"],
        },
    },
    {
        "name": "city_camera_history",
        "description": (
            "Read one camera's Iceberg observations for a UTC day. Empty day "
            "means yesterday. Does not publish a proposal or change live state."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "camera_id": {
                    "type": "string",
                    "description": "JamCam identifier, for example JamCams_00001.00001",
                },
                "day": {
                    "type": "string",
                    "description": "UTC day YYYY-MM-DD. Empty means yesterday.",
                },
            },
            "required": ["camera_id"],
        },
    },
    {
        "name": "city_dock_state",
        "description": "Look up one cycle-hire dock from the Fluss dock PK table.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "dock_id": {"type": "string", "description": "Dock identifier"},
            },
            "required": ["dock_id"],
        },
    },
    {
        "name": "city_transit_state",
        "description": "Look up one transit line from the Fluss transit PK table.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "line_id": {"type": "string", "description": "Transit line identifier"},
            },
            "required": ["line_id"],
        },
    },
    {
        "name": "city_road_watch",
        "description": (
            "Scan current disruptions and cameras. Returns closures with no "
            "camera within 750 m, closures on a dead or stale camera, and "
            "roads where two or more cameras are dead."
        ),
        "inputSchema": {"type": "object", "properties": {}},
    },
    {
        "name": "city_metrics",
        "description": (
            "Evaluate the governed Ossie metrics. Live scope reads Fluss; "
            "history scope reads Iceberg. Read-only."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "scope": {
                    "type": "string",
                    "description": "live, history, or all. Default live.",
                },
            },
        },
    },
    {
        "name": "city_metric",
        "description": "Evaluate one governed Ossie metric by name. Read-only.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "name": {
                    "type": "string",
                    "description": "Metric name, for example sla_breach_count or fleet_fresh_pct",
                },
            },
            "required": ["name"],
        },
    },
    {
        "name": "city_fleet_freshness",
        "description": (
            "Count cameras against the Ossie freshness SLA and name the oldest "
            "cameras. Read-only."
        ),
        "inputSchema": {"type": "object", "properties": {}},
    },
    {
        "name": "city_mobility_watch",
        "description": (
            "Scan docks and transit. Returns empty and full docks, disrupted "
            "rail lines, and a short count of bus special services."
        ),
        "inputSchema": {"type": "object", "properties": {}},
    },
    {
        "name": "city_corridor_history",
        "description": (
            "Query Iceberg corridor verdicts. Optional segment_id (appliance_id) "
            "and as_of (timestamp fragment or dt) filter the post-mortem rows."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "segment_id": {"type": "string", "description": "Corridor appliance_id"},
                "as_of": {
                    "type": "string",
                    "description": "Timestamp fragment such as 14:05, or a dt date",
                },
            },
        },
    },
    {
        "name": "agent_pending_actions",
        "description": (
            "List open PENDING_APPROVAL proposals with evidence. Decisions still "
            "go through the HITL gate."
        ),
        "inputSchema": {"type": "object", "properties": {}},
    },
    {
        "name": "agent_decide",
        "description": (
            "The only write tool. Records a human APPROVED or REJECTED decision "
            "through the existing HITL gate so the outcome lands on agent.audit."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "action_id": {"type": "string"},
                "approve": {
                    "type": "boolean",
                    "description": "true to approve, false to reject",
                },
                "reason": {
                    "type": "string",
                    "description": "Short actor note stored with the HITL decision",
                },
            },
            "required": ["action_id", "approve"],
        },
    },
    {
        "name": "agent_audit_tail",
        "description": "Recent approved HITL decisions from Iceberg agent_audit.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "n": {"type": "integer", "description": "How many rows to return (1-80)"},
            },
        },
    },
]


def _policy():
    try:
        return importlib.import_module("policy")
    except ModuleNotFoundError:
        sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "governance"))
        return importlib.import_module("policy")


def call_tool(name: str, arguments: dict[str, Any] | None = None) -> dict[str, Any]:
    args = arguments or {}
    operation = "write" if name == "agent_decide" else "read"
    stamp = _policy().evaluate(name, operation)
    if not stamp["allow"]:
        return {
            "ok": False,
            "error": f"denied by policy {stamp['policy_id']}",
            "governance": stamp,
        }
    result = _dispatch(name, args)
    if isinstance(result, dict):
        result["governance"] = stamp
    return result


def _dispatch(name: str, args: dict[str, Any]) -> dict[str, Any]:
    if name == "city_camera_state":
        return city_camera_state(str(args.get("camera_id") or ""))
    if name == "city_camera_replay":
        return city_camera_replay(str(args.get("camera_id") or ""))
    if name == "city_camera_history":
        return city_camera_history(
            str(args.get("camera_id") or ""),
            str(args.get("day") or ""),
        )
    if name == "city_dock_state":
        return city_dock_state(str(args.get("dock_id") or ""))
    if name == "city_transit_state":
        return city_transit_state(str(args.get("line_id") or ""))
    if name == "city_road_watch":
        return city_road_watch()
    if name == "city_metrics":
        return city_metrics(scope=str(args.get("scope") or "live"))
    if name == "city_metric":
        return city_metric(str(args.get("name") or ""))
    if name == "city_fleet_freshness":
        return city_fleet_freshness()
    if name == "city_mobility_watch":
        return city_mobility_watch()
    if name == "city_corridor_history":
        return city_corridor_history(
            str(args.get("segment_id") or ""),
            str(args.get("as_of") or ""),
        )
    if name == "agent_pending_actions":
        return agent_pending_actions()
    if name == "agent_decide":
        if "approve" not in args:
            return {"ok": False, "error": "approve is required"}
        return agent_decide(
            str(args.get("action_id") or ""),
            args.get("approve"),
            str(args.get("reason") or ""),
        )
    if name == "agent_audit_tail":
        return agent_audit_tail(args.get("n", 20))
    return {"ok": False, "error": f"unknown tool {name}"}
