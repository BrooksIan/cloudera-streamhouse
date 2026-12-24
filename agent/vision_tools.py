"""JamCam vision lookup for the Flink Agents ReAct loop."""

from __future__ import annotations

import json
from datetime import datetime, timezone

import fluss_tools
import partial_update
import vision


def lookup_vision(camera_id: str = "", appliance_id: str = "") -> str:
    """Fetch one JamCam still and return a corridor vision label.

    Parameters
    ----------
    camera_id : str
        JamCam identifier, for example JamCams_00001.01403.
    appliance_id : str
        Appliance identifier used when camera_id is empty. The nearest
        fresh camera to that appliance is labeled.
    """
    if not vision.vision_enabled():
        result = {
            "ok": False,
            "label": "unreadable",
            "caption": "VISION_CORRIDOR=0",
            "camera_id": camera_id,
        }
        print(f"[react-tool] lookup_vision skipped camera={camera_id}", flush=True)
        return json.dumps(result)

    chosen = (camera_id or "").strip()
    lat = lon = None
    if not chosen and appliance_id:
        appliance = vision.appliance_from_state(appliance_id) or vision._lookup_json(
            f"/tables/appliances/{appliance_id}")
        if isinstance(appliance, dict):
            lat, lon = appliance.get("lat"), appliance.get("lon")
            ahead = vision.cameras_ahead(
                lat, lon, route=appliance.get("route"), bearing=appliance.get("bearing"))
            nearest = ahead[0] if ahead else None
            chosen = str((nearest or {}).get("camera_id") or "")
            if not chosen:
                result = {
                    "ok": False,
                    "label": "unreadable",
                    "caption": "visually blind: no fresh JamCam ahead on the remaining route",
                    "appliance_id": appliance_id,
                    "visually_blind": True,
                    "capture_age_ms": None,
                }
                print(
                    f"[react-tool] lookup_vision camera=none appliance={appliance_id} blind=True",
                    flush=True,
                )
                return json.dumps(result)
    if not chosen:
        result = {
            "ok": False,
            "label": "unreadable",
            "caption": "no camera_id or nearby appliance camera",
            "appliance_id": appliance_id,
        }
        print(
            f"[react-tool] lookup_vision camera=none appliance={appliance_id} ok=False",
            flush=True,
        )
        return json.dumps(result)

    result = vision.label_camera(chosen)
    print(
        f"[react-tool] lookup_vision {chosen} label={result.get('label')} "
        f"age_ms={result.get('capture_age_ms')} model={result.get('model')} "
        f"elapsed_ms={result.get('elapsed_ms')}",
        flush=True,
    )
    _stamp_vision(chosen, appliance_id, result)
    return json.dumps(result, default=str)


def _stamp_vision(camera_id: str, appliance_id: str, result: dict) -> None:
    """Partial-update the still label. Identity and capture stay untouched."""
    stamped_at = datetime.now(timezone.utc).isoformat(timespec="milliseconds")
    camera_row = partial_update.camera_vision_fields(camera_id, result, stamped_at)
    if camera_row:
        fluss_tools.partial_upsert(
            "cameras", partial_update.CAMERA_VISION_COLUMNS, camera_row)
    corridor_row = partial_update.corridor_vision_fields(appliance_id, result, stamped_at)
    if corridor_row:
        fluss_tools.partial_upsert(
            "corridors", partial_update.CORRIDOR_VISION_COLUMNS, corridor_row)
