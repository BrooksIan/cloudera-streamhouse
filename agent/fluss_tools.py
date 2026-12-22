"""Fluss point-lookup tools for the Flink Agents ReAct loop.

Stdlib HTTP against the lookup sidecar so the same functions run in unit
tests and inside the TaskManager Python worker. Each call is a real PK
lookup, not a scan of the broadcast cache.
"""

from __future__ import annotations

import json
import os
import urllib.error
import urllib.request

DEFAULT_LOOKUP = "http://fluss-lookup:8088"


def lookup_base() -> str:
    return (os.environ.get("FLUSS_LOOKUP_URL") or DEFAULT_LOOKUP).rstrip("/")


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


def lookup_camera(camera_id: str) -> str:
    """Look up the current Fluss state of one traffic camera.

    Parameters
    ----------
    camera_id : str
        JamCam identifier, for example JamCams_00001.00001.
    """
    result = _get(f"/tables/cameras/{camera_id}")
    print(f"[react-tool] lookup_camera {camera_id} ok={result.get('ok')}", flush=True)
    return json.dumps(result, default=str)


def lookup_disruption(disruption_id: str) -> str:
    """Look up one current Fluss road-disruption record.

    Parameters
    ----------
    disruption_id : str
        Disruption identifier from the city disruption table.
    """
    result = _get(f"/tables/disruptions/{disruption_id}")
    print(f"[react-tool] lookup_disruption {disruption_id} ok={result.get('ok')}", flush=True)
    return json.dumps(result, default=str)


def lookup_weather(location: str = "london") -> str:
    """Look up the current Fluss weather snapshot.

    Parameters
    ----------
    location : str
        Weather location key. The demo stores a single london row.
    """
    result = _get(f"/tables/weather/{location}")
    print(f"[react-tool] lookup_weather {location} ok={result.get('ok')}", flush=True)
    return json.dumps(result, default=str)


def lookup_dock(dock_id: str) -> str:
    """Look up the current Fluss state of one cycle-hire dock.

    Parameters
    ----------
    dock_id : str
        Dock identifier, for example BikePoints_1.
    """
    result = _get(f"/tables/docks/{dock_id}")
    print(f"[react-tool] lookup_dock {dock_id} ok={result.get('ok')}", flush=True)
    return json.dumps(result, default=str)


def lookup_transit(line_id: str) -> str:
    """Look up the current Fluss state of one transit line.

    Parameters
    ----------
    line_id : str
        Line identifier, for example bakerloo.
    """
    result = _get(f"/tables/transit/{line_id}")
    print(f"[react-tool] lookup_transit {line_id} ok={result.get('ok')}", flush=True)
    return json.dumps(result, default=str)


def lookup_appliance(appliance_id: str) -> str:
    """Look up the current Fluss GPS state of one fire appliance.

    Parameters
    ----------
    appliance_id : str
        Appliance identifier, for example A222.
    """
    result = _get(f"/tables/appliances/{appliance_id}")
    print(f"[react-tool] lookup_appliance {appliance_id} ok={result.get('ok')}", flush=True)
    return json.dumps(result, default=str)


def lookup_incident(incident_id: str) -> str:
    """Look up one current Fluss incident record.

    Parameters
    ----------
    incident_id : str
        Incident identifier assigned to an appliance.
    """
    result = _get(f"/tables/incidents/{incident_id}")
    print(f"[react-tool] lookup_incident {incident_id} ok={result.get('ok')}", flush=True)
    return json.dumps(result, default=str)
