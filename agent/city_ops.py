"""Pure classify / throttle / memory helpers for the city-ops Agents graph.

detector.py stays the SLA and ticket functions. This module decides whether a
camera observation becomes a pending ticket, and what short-term memory to
keep for the next breach on the same key. The Flink Agents runtime owns the
keyed state; these functions stay unit-testable without PyFlink.
"""

from __future__ import annotations

import json
import time
import uuid
from datetime import datetime, timezone
from typing import Any

import detector
import fusion
import ossie
import react_enrich

SLA_MS = ossie.freshness_sla_ms()
RE_EMIT_MS = float(__import__("os").environ.get("RE_EMIT_MS", 1_800_000))

DRAFT_EVENT = "streamhouse_draft"
CHAT_MODEL = "city_ops_model"
CAMERA_KINDS = frozenset({
    "camera-stale",
    "camera-dead",
    "infrastructure-fault",
    "replay-freshness",
})
MOBILITY_KINDS = frozenset({"dock-rebalance"})
TRANSIT_KINDS = frozenset({"route-advisory"})
EMERGENCY_KINDS = frozenset({"corridor-blocked", "corridor-degraded"})
# Short-term memory is checkpointed and copied into ticket evidence. Keep the
# last recommendation to a card-sized line so a second breach cannot grow the
# Kafka Action State Store past the broker record limit.
MAX_RECOMMENDATION = 500


def clip_recommendation(value: Any) -> str:
    text = str(value or "").strip()
    if len(text) <= MAX_RECOMMENDATION:
        return text
    return text[: MAX_RECOMMENDATION - 1].rstrip() + "…"


def observation_record(
    camera_id: str,
    common_name: str | None,
    lat: float | None,
    lon: float | None,
    available: bool,
    view: str | None,
    image_url: str | None,
    capture_ts: str | None,
    ingested_at: str | None,
) -> dict[str, Any]:
    return {
        "record": "observation",
        "camera_id": str(camera_id or ""),
        "common_name": str(common_name or camera_id or ""),
        "lat": lat,
        "lon": lon,
        "available": bool(available),
        "view": view or "",
        "image_url": image_url or "",
        "capture_ts": capture_ts or "",
        "ingested_at": ingested_at or "",
    }


def proposal_record(action: dict[str, Any]) -> dict[str, Any]:
    payload = dict(action)
    payload["record"] = "proposal"
    payload["camera_id"] = str(payload.get("camera_id") or "")
    return payload


def memory_snapshot(raw: dict[str, Any] | None) -> dict[str, Any]:
    data = raw if isinstance(raw, dict) else {}
    emit_ms = data.get("throttle_emit_ms")
    try:
        emit_ms = float(emit_ms) if emit_ms is not None else 0.0
    except (TypeError, ValueError):
        emit_ms = 0.0
    return {
        "throttle_kind": str(data.get("throttle_kind") or ""),
        "throttle_emit_ms": emit_ms,
        "last_kind": str(data.get("last_kind") or ""),
        "last_recommendation": clip_recommendation(data.get("last_recommendation")),
        "last_action_id": str(data.get("last_action_id") or ""),
    }


def throttle_prev(memory: dict[str, Any]) -> dict[str, Any] | None:
    kind = memory.get("throttle_kind") or ""
    if not kind:
        return None
    return {"kind": kind, "emit_ms": memory.get("throttle_emit_ms") or 0}


def next_memory(
    memory: dict[str, Any],
    kind: str,
    now_ms: float,
    *,
    emitted: bool,
    record_ticket: bool = False,
    update_throttle: bool = True,
    recommendation: str = "",
    action_id: str = "",
) -> dict[str, Any]:
    nxt = memory_snapshot(memory)
    if update_throttle:
        state = detector.next_state(kind, now_ms, throttle_prev(memory))
        nxt["throttle_kind"] = str(state.get("kind") or "")
        nxt["throttle_emit_ms"] = float(state.get("emit_ms") or 0)
    if record_ticket:
        nxt["last_kind"] = str(kind or "")
        nxt["last_recommendation"] = clip_recommendation(recommendation)
        nxt["last_action_id"] = str(action_id or "")
    return nxt


def stamp_memory(action: dict[str, Any], memory: dict[str, Any]) -> dict[str, Any]:
    stamped = dict(action)
    evidence = react_enrich._evidence_dict(stamped.get("evidence"))
    previous = memory_snapshot(memory)
    evidence["memory"] = {
        "last_kind": previous["last_kind"],
        "last_recommendation": previous["last_recommendation"],
        "last_action_id": previous["last_action_id"],
        "seen_before": bool(previous["last_kind"] or previous["last_action_id"]),
    }
    stamped["evidence"] = json.dumps(evidence)
    return stamped


def classify_camera_observation(
    obs: dict[str, Any],
    city: dict[str, Any],
    memory: dict[str, Any],
    *,
    now_ms: float | None = None,
    sla_ms: float | None = None,
    re_emit_ms: float | None = None,
) -> tuple[dict[str, Any] | None, dict[str, Any]]:
    """Classify one camera observation against short-term memory.

    Returns (pending ticket or None, next memory). A None ticket means the
    camera is healthy or the breach is still inside the re-emit window.
    """
    now_ms = time.time() * 1000 if now_ms is None else now_ms
    sla_ms = SLA_MS if sla_ms is None else sla_ms
    re_emit_ms = RE_EMIT_MS if re_emit_ms is None else re_emit_ms
    memory = memory_snapshot(memory)
    stale = detector.staleness_ms(obs.get("capture_ts"), obs.get("ingested_at"))
    kind = detector.classify(bool(obs.get("available")), stale, sla_ms)
    if not detector.should_emit(throttle_prev(memory), kind, now_ms, re_emit_ms):
        return None, next_memory(memory, kind, now_ms, emitted=False)
    evidence = detector.evidence(
        bool(obs.get("available")),
        obs.get("capture_ts"),
        obs.get("ingested_at"),
        stale,
        sla_ms,
        obs.get("lat"),
        obs.get("lon"),
    )
    kind, evidence, override = fusion.correlate(
        kind,
        evidence,
        obs.get("lat"),
        obs.get("lon"),
        list(city.get("disruptions") or []),
        city.get("weather"),
        city.get("air"),
    )
    recommendation = override or detector.recommendation_for(kind, evidence)
    action = detector.make_action(
        str(obs.get("camera_id") or ""),
        str(obs.get("common_name") or obs.get("camera_id") or ""),
        kind,
        evidence,
        datetime.now(timezone.utc).isoformat(timespec="milliseconds"),
        f"act-{uuid.uuid4().hex[:12]}",
        recommendation,
    )
    action = stamp_memory(action, memory)
    # Throttle now so a second observation cannot open another ticket while
    # ReAct is still drafting. Record the ticket itself after the gate.
    return action, next_memory(memory, kind, now_ms, emitted=True)


def domain_for_kind(kind: str | None) -> str:
    """Return the 5.10 sub-agent that drafts this ticket kind."""
    name = str(kind or "")
    if name in MOBILITY_KINDS:
        return "mobility"
    if name in TRANSIT_KINDS:
        return "transit"
    if name in EMERGENCY_KINDS:
        return "emergency"
    return "camera"


def asks_camera_subagent(kind: str | None) -> bool:
    """Corridor tickets ask the camera sub-agent for stills ahead."""
    if str(kind or "") not in EMERGENCY_KINDS:
        return False
    flag = (__import__("os").environ.get("VISION_CORRIDOR") or "1").strip().lower()
    return flag not in ("0", "false", "off", "no")


def city_context() -> dict[str, Any]:
    try:
        import fluss_tools

        return fluss_tools.city_context()
    except Exception:  # noqa: BLE001 — missing context stays a plain ticket
        return {
            "disruptions": [],
            "weather": None,
            "air": None,
            "transit": [],
            "incidents": {},
        }


def draft_prompt_fields(action: dict[str, Any], memory: dict[str, Any]) -> dict[str, str]:
    payload = react_enrich.action_from_row((
        action.get("action_id"),
        action.get("camera_id"),
        action.get("common_name"),
        action.get("kind"),
        action.get("evidence"),
        action.get("recommendation"),
        action.get("status"),
        action.get("updated_ts"),
    ))
    previous = memory_snapshot(memory)
    payload["previous_kind"] = previous["last_kind"]
    payload["previous_recommendation"] = previous["last_recommendation"]
    return {key: str(payload.get(key) or "") for key in (
        "action_id", "camera_id", "dock_id", "line_id", "appliance_id",
        "incident_id", "disruption_id", "kind", "evidence", "recommendation",
        "previous_kind", "previous_recommendation",
    )}
