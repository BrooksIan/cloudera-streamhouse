"""Pure decision logic for the streamhouse watchdog agent.

Framework-free by design: everything here is unit-testable without PyFlink.
The PyFlink job (agent_job.py) supplies the streams and keyed state around
these functions. Pattern: Ratatoskr phased gates — recommend → approve → act.
"""

import json
from datetime import datetime, timezone

KIND_OK = "ok"
KIND_STALE = "camera-stale"
KIND_DEAD = "camera-dead"


def parse_ts(value: str | None) -> datetime | None:
    """Parse Flink JSON timestamps ('2026-12-16 20:37:09.963Z' or ISO 'T')."""
    if not value:
        return None
    s = value.strip().replace(" ", "T")
    if s.endswith("Z"):
        s = s[:-1] + "+00:00"
    try:
        return datetime.fromisoformat(s)
    except ValueError:
        return None


def staleness_ms(capture_ts: str | None, ingested_at: str | None) -> float | None:
    """How old the capture was when we ingested the observation."""
    captured = parse_ts(capture_ts)
    ingested = parse_ts(ingested_at)
    if captured is None or ingested is None:
        return None
    return (ingested - captured).total_seconds() * 1000


def classify(available: bool, stale_ms: float | None, sla_ms: float) -> str:
    if not available:
        return KIND_DEAD
    if stale_ms is None or stale_ms > sla_ms:
        return KIND_STALE
    return KIND_OK


def should_emit(prev: dict | None, kind: str, now_ms: float, re_emit_ms: float) -> bool:
    """Throttle: emit on kind change, or re-emit an unresolved breach after
    the re-emit interval. 'ok' never emits, it clears the throttle."""
    if kind == KIND_OK:
        return False
    if prev is None or prev.get("kind") != kind:
        return True
    return (now_ms - prev.get("emit_ms", 0)) > re_emit_ms


def next_state(kind: str, now_ms: float, prev: dict | None) -> dict:
    return {"kind": kind, "emit_ms": now_ms if kind != KIND_OK else (prev or {}).get("emit_ms", 0)}


def evidence(available: bool, capture_ts: str | None, ingested_at: str | None,
             stale_ms: float | None, sla_ms: float) -> dict:
    return {
        "available": available,
        "capture_ts": capture_ts,
        "ingested_at": ingested_at,
        "staleness_ms": None if stale_ms is None else round(stale_ms),
        "freshness_sla_ms": round(sla_ms),
    }


def recommendation_for(kind: str, ev: dict) -> str:
    if kind == KIND_DEAD:
        return ("Camera reports unavailable. Dispatch field maintenance: check power "
                "and network uplink; verify the encoder is streaming to the S3 bucket.")
    if kind == KIND_STALE:
        stale_min = round((ev.get("staleness_ms") or 0) / 60_000)
        return (f"Frame is {stale_min} min older than the {round(ev['freshness_sla_ms'] / 60_000)}-min "
                "freshness SLA while the camera reports available. Check the capture chain: "
                "encoder stall or stale S3 object; compare against neighbouring cameras on the corridor.")
    return "No action required."


def make_action(camera_id: str, common_name: str, kind: str, ev: dict,
                now_iso: str, action_id: str, recommendation: str) -> dict:
    return {
        "action_id": action_id,
        "camera_id": camera_id,
        "common_name": common_name,
        "kind": kind,
        "evidence": json.dumps(ev),
        "recommendation": recommendation,
        "status": "PENDING_APPROVAL",
        "updated_ts": now_iso,
    }
