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
KIND_DOCK_REBALANCE = "dock-rebalance"
KIND_ROUTE_ADVISORY = "route-advisory"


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
             stale_ms: float | None, sla_ms: float,
             lat: float | None = None, lon: float | None = None) -> dict:
    return {
        "available": available,
        "capture_ts": capture_ts,
        "ingested_at": ingested_at,
        "staleness_ms": None if stale_ms is None else round(stale_ms),
        "freshness_sla_ms": round(sla_ms),
        # Emission-time coordinates: the UI locates every agent event from the
        # evidence, even when the entity has left the live snapshot.
        "lat": lat,
        "lon": lon,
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


# --- Citizen mobility: cycle-hire dock rebalancing -------------------------

def classify_dock(bikes: int | None, empty_docks: int | None) -> str:
    """Dock extremes are the actionable states: nothing to take, nowhere to
    leave. Anything in between is business as usual."""
    if bikes is None or empty_docks is None:
        return KIND_OK
    if bikes == 0:
        return "dock-empty"
    if empty_docks == 0:
        return "dock-full"
    return KIND_OK


def dock_evidence(dock: dict) -> dict:
    return {
        "dock_id": dock.get("dock_id"),
        "bikes": dock.get("bikes"),
        "empty_docks": dock.get("empty_docks"),
        "total_docks": dock.get("total_docks"),
        "lat": dock.get("lat"),
        "lon": dock.get("lon"),
    }


def dock_correlation(
    dock_state: str,
    disrupted_lines: list[dict],
    weather: dict | None,
) -> dict | None:
    """Why-now context for a dock extreme. A dock running empty while the
    tube line it feeds is suspended (riders divert to bikes) or in heavy
    rain (returns dry up, hires drop) is the rebalancing story."""
    if not disrupted_lines and not adverse_weather_like(weather):
        return None
    return {
        "disrupted_lines": [
            {"line_id": l.get("line_id"), "line_name": l.get("line_name"), "status": l.get("status")}
            for l in disrupted_lines[:3]
        ],
        "weather": weather,
    }


def adverse_weather_like(weather: dict | None) -> bool:
    """Docks care about the same thresholds as street works."""
    if not weather:
        return False
    return ((weather.get("precipitation_mm") or 0) >= 1.0
            or (weather.get("wind_kph") or 0) >= 40.0)


def route_should_emit(prev: dict | None, disrupted: bool,
                      now_ms: float = 0.0, cooldown_ms: float = 0.0) -> bool:
    """Emit on the transition into disruption only — a line that stays
    disrupted must not re-trigger an advisory on every context refresh — and
    never more than once per cooldown window: TfL line status flaps (a line
    can flip disrupted/ok between ticks), and job startup replays the retained
    transit history, both of which would otherwise burst duplicate advisories.
    """
    was_disrupted = bool(prev and prev.get("disrupted"))
    if not (disrupted and not was_disrupted):
        return False
    last_emit_ms = (prev or {}).get("last_emit_ms")
    if last_emit_ms is None:
        return True  # never advised on this line: cooldown does not apply
    return (now_ms - float(last_emit_ms)) >= cooldown_ms


def route_next_state(disrupted: bool, last_emit_ms: float | None = None) -> dict:
    state = {"disrupted": disrupted}
    if last_emit_ms is not None:
        state["last_emit_ms"] = last_emit_ms
    return state


def dock_should_emit(prev: dict | None, dock_state: str, correlated: bool,
                     now_ms: float, re_emit_ms: float) -> bool:
    """Emit on entering an extreme state; re-emit a persistent extreme only
    when there is why-now context (disrupted lines / adverse weather)."""
    if dock_state == KIND_OK:
        return False
    if prev is None or prev.get("dock_state") != dock_state:
        return True
    return correlated and (now_ms - prev.get("emit_ms", 0)) > re_emit_ms


def dock_next_state(dock_state: str, now_ms: float, prev: dict | None) -> dict:
    return {
        "dock_state": dock_state,
        "emit_ms": now_ms if dock_state != KIND_OK else (prev or {}).get("emit_ms", 0),
    }


def dock_recommendation(dock_state: str, ev: dict, correlation: dict | None) -> str:
    name = ev.get("dock_id", "dock")
    if dock_state == "dock-empty":
        base = (f"Dock {name} has NO bikes available. Rebalance: move bikes in "
                f"from surplus docks nearby.")
    else:
        base = (f"Dock {name} is FULL (no free docks). Rebalance: move bikes out "
                f"so returning riders can dock.")
    if correlation:
        lines = ", ".join(l["line_name"] for l in correlation["disrupted_lines"])
        bits = []
        if lines:
            bits.append(f"disrupted transit nearby ({lines}) is diverting riders")
        wx = correlation.get("weather")
        if wx:
            if (wx.get("precipitation_mm") or 0) >= 1.0:
                bits.append("heavy rain is suppressing hires and slowing returns")
            elif (wx.get("wind_kph") or 0) >= 40.0:
                bits.append("strong winds are suppressing hires")
        if bits:
            base += " Why now: " + " and ".join(bits) + "."
    return base


# --- Emergency response: appliance corridor verification ---------------------

KIND_CORRIDOR_BLOCKED = "corridor-blocked"
KIND_CORRIDOR_DEGRADED = "corridor-degraded"
KIND_ARRIVAL = "arrival-confirmed"

# A disruption within this radius of the appliance's live position sits on
# the corridor it is committing to — wider than the camera correlation
# radius because an appliance's corridor is metres-ahead, not at-the-camera.
EMERGENCY_RADIUS_M = 350.0
ARRIVAL_RADIUS_M = 150.0


def haversine_m(lat1: float | None, lon1: float | None,
                lat2: float | None, lon2: float | None) -> float | None:
    if lat1 is None or lon1 is None or lat2 is None or lon2 is None:
        return None
    import math
    rad = math.pi / 180
    a = (math.sin((lat2 - lat1) * rad / 2) ** 2
         + math.cos(lat1 * rad) * math.cos(lat2 * rad)
         * math.sin((lon2 - lon1) * rad / 2) ** 2)
    return 6_371_000 * 2 * math.atan2(math.sqrt(a), math.sqrt(1 - a))


def corridor_verdict(appliance: dict, disruptions: list[dict]):
    """Verdict for the corridor the appliance is committing to right now.

    blocked: an active closure-form disruption within EMERGENCY_RADIUS_M.
    degraded: an active disruption nearby without closures (slow-moving
    traffic through works). clear: no nearby works.
    Returns (kind, disruption_or_None).
    """
    lat, lon = appliance.get("lat"), appliance.get("lon")
    if lat is None or lon is None:
        return KIND_OK, None
    nearby = []
    for d in disruptions:
        dist = haversine_m(lat, lon, d.get("lat"), d.get("lon"))
        if dist is not None and dist <= EMERGENCY_RADIUS_M:
            nearby.append((dist, d))
    if not nearby:
        return KIND_OK, None
    nearby.sort(key=lambda pair: pair[0])
    closest = nearby[0][1]
    if any(d.get("has_closures") for _dist, d in nearby):
        return KIND_CORRIDOR_BLOCKED, closest
    return KIND_CORRIDOR_DEGRADED, closest


def emergency_should_emit(prev: dict | None, kind: str, incident_id: str | None,
                          disruption_id: str | None, now_ms: float,
                          re_emit_ms: float) -> bool:
    """One corridor action per (incident, disruption) pair; re-emit an
    unresolved blockage only after the re-emit interval. Arrival emits once
    per incident."""
    if kind == KIND_OK:
        return False
    key = f"{incident_id}|{disruption_id or 'none'}|{kind}"
    if not prev or prev.get("key") != key:
        return True
    return (now_ms - prev.get("emit_ms", 0)) > re_emit_ms


def emergency_next_state(kind: str, incident_id: str | None,
                         disruption_id: str | None, now_ms: float) -> dict:
    if kind == KIND_OK:
        return {}
    return {"key": f"{incident_id}|{disruption_id or 'none'}|{kind}", "emit_ms": now_ms}


def emergency_recommendation(kind: str, ev: dict) -> str:
    if kind == KIND_CORRIDOR_BLOCKED:
        text = (f"Corridor blocked ahead: {ev.get('disruption_road')} works "
                f"({ev.get('disruption_category')}), {ev.get('blockage_distance_m')} m ahead with closures. "
                "Do NOT commit — approve an alternative route via the nearest through-corridor.")
    elif kind == KIND_CORRIDOR_DEGRADED:
        text = (f"Corridor degraded: {ev.get('disruption_road')} works "
                f"{ev.get('blockage_distance_m')} m ahead, passable but slow. Expect delay on approach.")
    else:
        return "No action required."
    vision = ev.get("vision") or {}
    if vision.get("visually_blind"):
        text += " Corridor is visually blind: no fresh JamCam ahead."
    elif vision.get("label"):
        age = vision.get("capture_age_ms")
        age_s = None if age is None else int(age) // 1000
        text += (f" JamCam {vision.get('camera_id')} is {vision.get('label')}"
                 f"{'' if age_s is None else f' ({age_s}s old)'}.")
        if vision.get("caption"):
            text += f" {vision.get('caption')}"
    for note in ev.get("vision_notes") or []:
        if note and note not in text:
            text += f" {note}."
    return text
