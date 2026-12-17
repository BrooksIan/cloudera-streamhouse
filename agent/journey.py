"""
TfL Journey Planner integration for route advisories.

When a rail line goes into severe disruption, the agent proposes a live
re-route between two interchange stations on that line, computed by TfL's
own Journey Planner (which folds the disruption in). Read-only HTTP, like
mistral.py — a failure must degrade to None, never crash the pipeline.
"""

import json
import os
import urllib.parse
import urllib.request

TFL_BASE = (os.environ.get("TFL_BASE_URL") or "https://api.tfl.gov.uk").rstrip("/")

# The curated interchange hubs (mirrors ingest RAIL_STATIONS). An advisory
# needs two of them served by the disrupted line.
RAIL_STATIONS = {
    "940GZZLUKSX": "King's Cross St Pancras",
    "940GZZLUBNK": "Bank",
    "940GZZLUWLO": "Waterloo",
    "940GZZLUOXC": "Oxford Circus",
    "940GZZLULNB": "London Bridge",
}

REQUEST_TIMEOUT_S = 20


def _get_json(path: str) -> object | None:
    params = {"app_key": os.environ.get("TFL_APP_KEY", "").strip()} \
        if os.environ.get("TFL_APP_KEY", "").strip() else {}
    url = f"{TFL_BASE}{path}"
    if params:
        url += ("&" if "?" in url else "?") + urllib.parse.urlencode(params)
    try:
        # TfL 403s urllib's default "Python-urllib/x.y" User-Agent; any
        # identifying UA is accepted.
        request = urllib.request.Request(url, headers={
            "Accept": "application/json",
            "User-Agent": "streamhouse-demo/1.0",
        })
        with urllib.request.urlopen(request, timeout=REQUEST_TIMEOUT_S) as response:
            return json.loads(response.read().decode("utf-8", "replace"))
    except Exception:  # noqa: BLE001 - advisory is best-effort by design
        return None


def hub_stations_on_line(line_id: str) -> list[tuple[str, str, float | None, float | None]]:
    """Interchange hubs served by the given line, in route order, with
    coordinates (the advisory evidence locates the corridor on the map)."""
    stops = _get_json(f"/Line/{urllib.parse.quote(line_id)}/StopPoints")
    if not isinstance(stops, list):
        return []
    hubs = []
    for stop in stops:
        sid = (stop or {}).get("id")
        if sid in RAIL_STATIONS:
            hubs.append((sid, RAIL_STATIONS[sid], stop.get("lat"), stop.get("lon")))
    return hubs


def _parse_legs(journey: dict) -> list[dict]:
    legs = []
    for leg in journey.get("legs", []) or []:
        mode = ((leg.get("mode") or {}).get("name") or "").strip()
        # Tube legs carry the line in routeOptions, not line.name.
        route_options = [r.get("name") for r in (leg.get("routeOptions") or [])
                         if (r or {}).get("name")]
        line = ((leg.get("line") or {}).get("name") or "").strip() \
            or (route_options[0] if route_options else "")
        summary = (leg.get("instruction") or {}).get("summary") or ""
        # TfL Journey Planner durations are already minutes.
        legs.append({
            "mode": mode,
            "line": line,
            "duration_min": round(leg.get("duration") or 0),
            "summary": summary[:160],
        })
    return legs


def route_advisory_for_line(
    line_id: str,
    line_name: str,
    status: str,
    reason: str,
) -> tuple[dict, str] | None:
    """Build (evidence, recommendation) for a disrupted line, or None.

    Picks the first and last interchange hub the line serves and asks the
    Journey Planner for the live route between them — with the disruption
    in place, the planner's choice IS the re-route advice.
    """
    hubs = hub_stations_on_line(line_id)
    if len(hubs) < 2:
        return None
    from_id, from_name, from_lat, from_lon = hubs[0]
    to_id, to_name = hubs[-1][0], hubs[-1][1]
    data = _get_json(f"/Journey/JourneyResults/{from_id}/to/{to_id}")
    if not isinstance(data, dict):
        return None
    journeys = data.get("journeys") or []
    if not journeys:
        return None
    best = journeys[0]
    legs = _parse_legs(best)
    if not legs:
        return None
    duration_min = round(best.get("duration") or 0)
    evidence = {
        "line": line_id,
        "line_name": line_name,
        "status": status,
        "reason": (reason or "")[:200],
        "from": from_name,
        "to": to_name,
        "lat": from_lat,
        "lon": from_lon,
        "duration_min": duration_min,
        "legs": legs,
        "planner": "TfL Journey Planner (disruption-aware)",
    }
    via = " + ".join(
        f"{leg['line'] or leg['mode']}" for leg in legs if leg["mode"] not in ("walking",)
    ) or "direct"
    recommendation = (
        f"{line_name} is in {status or 'disruption'} ({(reason or '')[:80]}). "
        f"Fastest live alternative {from_name} → {to_name}: {duration_min} min via {via}. "
        "Publish the advisory and brief station staff before crowding builds."
    )
    return evidence, recommendation
