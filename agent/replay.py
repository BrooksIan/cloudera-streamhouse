"""Replay one Iceberg camera observation through the watchdog detector.

The live agent reads jamcam.observations. This path does not. It classifies a
historical row with the same staleness function and emits one replay-freshness
proposal. Callers publish that proposal onto agent.replay in the Fluss
profile so ReAct can look up yesterday; they must not write it back onto
the live observation topic.
"""

from __future__ import annotations

import hashlib
import json
from datetime import datetime, timedelta, timezone
from typing import Any

import detector

KIND_REPLAY = "replay-freshness"


def _as_bool(value: Any) -> bool:
    if isinstance(value, bool):
        return value
    return str(value).strip().lower() in ("true", "1", "yes")


def _day(offset: int, now: datetime | None = None) -> str:
    clock = now or datetime.now(timezone.utc)
    return (clock + timedelta(days=offset)).strftime("%Y-%m-%d")


def select_observation(
    rows: list[dict[str, Any]],
    now: datetime | None = None,
) -> dict[str, Any] | None:
    """Prefer yesterday's latest observation. Otherwise the earliest row in the window."""
    usable = [row for row in rows if (row.get("camera_id") or row.get("capture_ts"))]
    if not usable:
        return None
    yesterday = _day(-1, now)
    prior = [row for row in usable if (row.get("dt") or "") == yesterday]
    pool = prior or usable
    reverse = bool(prior)

    def stamp(row: dict[str, Any]) -> str:
        return str(row.get("ingested_at") or row.get("capture_ts") or "")

    pool.sort(key=stamp, reverse=reverse)
    return pool[0]


def freshness_label(kind: str) -> str:
    if kind == detector.KIND_DEAD:
        return "dead"
    if kind == detector.KIND_STALE:
        return "stale"
    return "fresh"


def replay_action(
    rows: list[dict[str, Any]],
    sla_ms: float,
    ossie_model: str,
    now: datetime | None = None,
) -> dict[str, Any]:
    row = select_observation(rows, now)
    if row is None:
        return {"ok": False, "error": "no Iceberg observations to replay"}
    camera_id = str(row.get("camera_id") or "")
    capture_ts = str(row.get("capture_ts") or "")
    ingested_at = str(row.get("ingested_at") or "")
    available = _as_bool(row.get("available", True))
    stale_ms = detector.staleness_ms(capture_ts, ingested_at)
    kind = detector.classify(available, stale_ms, sla_ms)
    freshness = freshness_label(kind)
    ev = detector.evidence(available, capture_ts, ingested_at, stale_ms, sla_ms)
    replay_day = str(row.get("dt") or "")
    ev.update({
        "freshness": freshness,
        "source": "iceberg",
        "replay_day": replay_day,
        "ossie_model": ossie_model,
    })
    clock = now or datetime.now(timezone.utc)
    digest = hashlib.sha1(f"{camera_id}|{replay_day}|{capture_ts}".encode()).hexdigest()[:12]
    action_id = f"replay-{digest}"
    citation = (
        f"{camera_id} replay_day={replay_day} capture_ts={capture_ts} "
        f"ingested_at={ingested_at} freshness={freshness} "
        f"SLA fresh≤{int(sla_ms)}ms from Ossie {ossie_model}"
    )
    recommendation = (
        f"Replayed the {replay_day or 'historical'} Iceberg observation for {camera_id}. "
        f"Freshness at ingest was {freshness} against the Ossie SLA. "
        "Live camera state was not changed."
    )
    action = {
        "action_id": action_id,
        "camera_id": camera_id,
        "common_name": str(row.get("common_name") or camera_id),
        "kind": KIND_REPLAY,
        "evidence": json.dumps(ev),
        "recommendation": recommendation,
        "status": "PENDING_APPROVAL",
        "updated_ts": clock.strftime("%Y-%m-%dT%H:%M:%S+00:00"),
    }
    return {
        "ok": True,
        "source": "iceberg",
        "camera_id": camera_id,
        "common_name": action["common_name"],
        "freshness": freshness,
        "replay_day": replay_day,
        "ossieModel": ossie_model,
        "evidence": citation,
        "action": action,
        "write_path": "iceberg camera observations → detector → agent.replay → ReAct join → agent.actions + fluss_agent_action",
    }
