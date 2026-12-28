"""Cross-domain correlation for the streamhouse agent.

Framework-free by design (unit-tested without PyFlink). The PyFlink job
broadcasts the fused city context — road disruptions, weather, air quality —
into the breach detector; these functions decide whether a camera breach is an
isolated sensor fault or a correlated infrastructure event ("one ticket, not
three") and enrich the action's evidence and recommendation accordingly.
"""

import json
import math

KIND_FAULT = "infrastructure-fault"

# A disruption within this radius of a camera is "at the camera".
CORRELATION_RADIUS_M = 750.0
# Weather thresholds that turn a nearby dig/works into a plausible cause.
# Live values come from the Ossie STREAMHOUSE extension when the model loads.
HEAVY_PRECIPITATION_MM = 1.0
STRONG_WIND_KPH = 40.0


def _weather_thresholds() -> tuple[float, float]:
    try:
        import ossie
        return ossie.heavy_precipitation_mm(), ossie.strong_wind_kph()
    except Exception:
        return HEAVY_PRECIPITATION_MM, STRONG_WIND_KPH


def haversine_m(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    """Great-circle distance in metres."""
    radius = 6_371_000.0
    phi1, phi2 = math.radians(lat1), math.radians(lat2)
    dphi = math.radians(lat2 - lat1)
    dlmb = math.radians(lon2 - lon1)
    a = math.sin(dphi / 2) ** 2 + math.cos(phi1) * math.cos(phi2) * math.sin(dlmb / 2) ** 2
    return 2 * radius * math.asin(math.sqrt(a))


def nearby_disruptions(
    lat: float | None,
    lon: float | None,
    disruptions: list[dict],
    radius_m: float = CORRELATION_RADIUS_M,
) -> list[dict]:
    """Active disruptions within `radius_m` of the camera, nearest first.

    Each disruption dict needs lat/lon; anything without coordinates, or a
    camera without coordinates, correlates with nothing (conservative: a
    breach without location evidence stays a plain camera ticket).
    """
    if lat is None or lon is None:
        return []
    hits = []
    for d in disruptions:
        if not d.get("active", False):
            continue
        dlat, dlon = d.get("lat"), d.get("lon")
        if dlat is None or dlon is None:
            continue
        distance = haversine_m(lat, lon, dlat, dlon)
        if distance <= radius_m:
            hits.append({**d, "distance_m": round(distance)})
    hits.sort(key=lambda d: d["distance_m"])
    return hits


def adverse_weather(weather: dict | None) -> str | None:
    """Short human phrase if the weather plausibly affects street works. """
    if not weather:
        return None
    heavy, wind = _weather_thresholds()
    if (weather.get("precipitation_mm") or 0) >= heavy:
        return "heavy rain"
    if (weather.get("wind_kph") or 0) >= wind:
        return "strong wind"
    return None


def correlate(
    kind: str,
    ev: dict,
    camera_lat: float | None,
    camera_lon: float | None,
    disruptions: list[dict],
    weather: dict | None,
    air: dict | None,
) -> tuple[str, dict, str | None]:
    """Fuse the city context into a camera breach.

    Returns (kind, evidence, recommendation_override). Upgrades the kind to
    KIND_FAULT when an active disruption sits within CORRELATION_RADIUS_M of
    the camera — a likely shared infrastructure cause (works cutting power or
    fibre), which operations should treat as one correlated ticket instead of
    dispatching a camera technician into an active worksite. A None override
    keeps the detector's own recommendation; weather/air context is still
    folded into the evidence when present.
    """
    ev = {**ev}
    hits = nearby_disruptions(camera_lat, camera_lon, disruptions)
    rain_or_wind = adverse_weather(weather)
    if hits:
        ev["correlation"] = {
            "disruptions": [
                {
                    "disruption_id": h["disruption_id"],
                    "road": h.get("road"),
                    "category": h.get("category"),
                    "severity": h.get("severity"),
                    "distance_m": h["distance_m"],
                    "has_closures": bool(h.get("has_closures")),
                    "level_of_interest": h.get("level_of_interest"),
                }
                for h in hits[:3]
            ],
            "weather": rain_or_wind,
            "air_band": (air or {}).get("forecast_band"),
        }
        near = hits[0]
        distance = f"{near['distance_m']} m"
        # Registered-tier enrichment: closures and level of interest sharpen
        # the "how badly will this worksite complicate a dispatch" call.
        closures = " with lane closures" if near.get("has_closures") else ""
        if rain_or_wind:
            cause = (f"Active works ({near.get('category') or 'roadworks'}, "
                     f"{near.get('severity') or 'n/a'}{closures}) {distance} away, {rain_or_wind}")
        else:
            cause = (f"Active works ({near.get('category') or 'roadworks'}, "
                     f"{near.get('severity') or 'n/a'}{closures}) {distance} away")
        recommendation = (
            f"{cause} — likely shared infrastructure cause (power/fibre cut by works). "
            f"Raise ONE correlated ticket with the works promoter ({near['disruption_id']}) "
            "before dispatching camera maintenance."
        )
        return KIND_FAULT, ev, recommendation
    if rain_or_wind:
        ev["correlation"] = {"weather": rain_or_wind, "air_band": (air or {}).get("forecast_band")}
    return kind, ev, None


def load_disruptions(records: list[str]) -> list[dict]:
    """Parse disruption JSON payloads, keeping only parseable ones."""
    parsed = []
    for raw in records:
        try:
            parsed.append(json.loads(raw))
        except (TypeError, ValueError):
            continue
    return parsed
