"""Column ownership for Fluss partial updates.

Current-state SQL owns camera identity and capture. The agent owns the last
ticket and correlation. Vision owns the still label. Host tests stay
stdlib-only.
"""

from __future__ import annotations

import json
from typing import Any

CAMERA_TICKET_KINDS = frozenset({
    "camera-stale",
    "camera-dead",
    "infrastructure-fault",
    "replay-freshness",
})
CAMERA_IDENTITY_COLUMNS = (
    "camera_id", "common_name", "lat", "lon", "available", "view",
    "image_url", "video_url", "capture_ts", "ingested_at",
)
CAMERA_TICKET_COLUMNS = (
    "camera_id", "last_action_id", "last_kind", "last_status",
    "last_ticket_ts", "correlation",
)
CAMERA_VISION_COLUMNS = (
    "camera_id", "vision_label", "vision_caption", "vision_camera_id", "vision_ts",
)
CORRIDOR_VERDICT_COLUMNS = (
    "appliance_id", "verdict", "evidence", "updated_ts", "disruption_id",
)
CORRIDOR_VISION_COLUMNS = (
    "appliance_id", "vision_label", "vision_caption", "vision_camera_id", "vision_ts",
)


def camera_ticket_fields(action: dict[str, Any]) -> dict[str, Any] | None:
    """Build the agent-owned camera columns from one action record."""
    kind = str(action.get("kind") or "")
    camera_id = str(action.get("camera_id") or "")
    if kind not in CAMERA_TICKET_KINDS or not camera_id.startswith("JamCams_"):
        return None
    evidence = action.get("evidence") or {}
    if isinstance(evidence, str):
        try:
            evidence = json.loads(evidence)
        except ValueError:
            evidence = {}
    correlation = None
    if isinstance(evidence, dict) and evidence.get("correlation") is not None:
        correlation = json.dumps(evidence.get("correlation"), default=str)
    return {
        "camera_id": camera_id,
        "last_action_id": action.get("action_id"),
        "last_kind": kind,
        "last_status": action.get("status"),
        "last_ticket_ts": action.get("updated_ts"),
        "correlation": correlation,
    }


def camera_vision_fields(camera_id: str, result: dict[str, Any], stamped_at: str) -> dict[str, Any] | None:
    """Build the vision-owned camera columns from one still label."""
    chosen = str(camera_id or result.get("camera_id") or "")
    if not chosen.startswith("JamCams_"):
        return None
    return {
        "camera_id": chosen,
        "vision_label": result.get("label"),
        "vision_caption": result.get("caption"),
        "vision_camera_id": chosen,
        "vision_ts": stamped_at,
    }


def corridor_vision_fields(
    appliance_id: str,
    result: dict[str, Any],
    stamped_at: str,
) -> dict[str, Any] | None:
    """Build the vision-owned corridor columns from one still label."""
    appliance = str(appliance_id or "")
    if not appliance:
        return None
    camera_id = result.get("camera_id")
    return {
        "appliance_id": appliance,
        "vision_label": result.get("label"),
        "vision_caption": result.get("caption"),
        "vision_camera_id": None if camera_id is None else str(camera_id),
        "vision_ts": stamped_at,
    }
