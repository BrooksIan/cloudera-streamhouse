"""JamCam still and clip fetch plus a structured corridor label.

Phase 5.6 spike: prove one 352×288 still can be fetched and labeled inside
the job budget. A vision-capable model is used when VISION_MODEL and a key
are set. The keyless path uses a stub labeler that still inspects the JPEG.
"""

from __future__ import annotations

import json
import os
import time
import urllib.error
import urllib.request
from datetime import datetime, timezone

import detector

LABELS = ("clear", "queued", "blocked", "unreadable")
ALLOWED_HOST = "s3-eu-west-1.amazonaws.com"
LOOKUP = (os.environ.get("FLUSS_LOOKUP_URL") or "http://fluss-lookup:8088").rstrip("/")
STATE_URL = (os.environ.get("VISION_STATE_URL") or "http://bff:8200/api/state").rstrip("/")
FETCH_TIMEOUT_S = float(os.environ.get("VISION_FETCH_TIMEOUT_S", "8"))
CAMERA_CACHE_S = float(os.environ.get("VISION_CAMERA_CACHE_S", "60"))
NEAR_M = float(os.environ.get("VISION_NEAR_M", "750"))
def fresh_ms() -> float:
    env = (os.environ.get("VISION_FRESH_MS") or "").strip()
    if env:
        return float(env)
    try:
        import ossie
        return float(ossie.vision_fresh_ms())
    except Exception:
        return 600_000.0


FRESH_MS = fresh_ms()
_CAMERA_CACHE: tuple[float, list[dict]] | None = None
_STATE_EXTRA: dict = {"appliances": [], "roadStatus": [], "weather": None}
CAMERA_CACHE_PATH = os.environ.get(
    "VISION_CAMERA_CACHE", "/tmp/streamhouse-vision-cameras.json")
VIEW_ALIGN_DEG = 100.0
COMPASS_HEADING = (
    ("north east", 45.0), ("northeast", 45.0),
    ("south east", 135.0), ("southeast", 135.0),
    ("south west", 225.0), ("southwest", 225.0),
    ("north west", 315.0), ("northwest", 315.0),
    ("north", 0.0), ("east", 90.0), ("south", 180.0), ("west", 270.0),
)


def vision_enabled() -> bool:
    flag = (os.environ.get("VISION_CORRIDOR") or "1").strip().lower()
    return flag not in ("0", "off", "false", "none")


def _now() -> datetime:
    return datetime.now(timezone.utc)


def capture_age_ms(capture_ts: str | None) -> int | None:
    captured = detector.parse_ts(capture_ts)
    if captured is None:
        return None
    if captured.tzinfo is None:
        captured = captured.replace(tzinfo=timezone.utc)
    return max(0, int((_now() - captured).total_seconds() * 1000))


def jpeg_size(payload: bytes) -> tuple[int, int] | None:
    """Read JPEG SOF width and height without an image library."""
    if len(payload) < 4 or payload[0:2] != b"\xff\xd8":
        return None
    index = 2
    while index + 9 < len(payload):
        if payload[index] != 0xFF:
            index += 1
            continue
        marker = payload[index + 1]
        if marker in (0xC0, 0xC1, 0xC2, 0xC3, 0xC5, 0xC6, 0xC7, 0xC9, 0xCA, 0xCB, 0xCD, 0xCE, 0xCF):
            height = int.from_bytes(payload[index + 5:index + 7], "big")
            width = int.from_bytes(payload[index + 7:index + 9], "big")
            if width > 0 and height > 0:
                return width, height
            return None
        if marker in (0xD8, 0xD9) or marker == 0x01 or 0xD0 <= marker <= 0xD7:
            index += 2
            continue
        if index + 3 >= len(payload):
            return None
        length = int.from_bytes(payload[index + 2:index + 4], "big")
        if length < 2:
            return None
        index += 2 + length
    return None


def _allowed_url(url: str | None) -> str | None:
    raw = str(url or "").strip()
    if not raw.startswith("https://"):
        return None
    host = raw.split("/", 3)[2] if raw.count("/") >= 2 else ""
    if host != ALLOWED_HOST:
        return None
    return raw


def _get_bytes(url: str, timeout_s: float = FETCH_TIMEOUT_S) -> tuple[bytes | None, str | None]:
    request = urllib.request.Request(url, headers={
        "Accept": "*/*",
        "User-Agent": "streamhouse-demo/1.0",
    })
    try:
        with urllib.request.urlopen(request, timeout=timeout_s) as response:
            return response.read(), response.headers.get("Content-Type")
    except Exception as error:  # noqa: BLE001 - vision is best-effort
        return None, str(error)[:160]


def _head(url: str, timeout_s: float = FETCH_TIMEOUT_S) -> dict:
    request = urllib.request.Request(url, method="HEAD", headers={
        "User-Agent": "streamhouse-demo/1.0",
    })
    try:
        with urllib.request.urlopen(request, timeout=timeout_s) as response:
            length = response.headers.get("Content-Length")
            return {
                "ok": True,
                "content_type": response.headers.get("Content-Type"),
                "bytes": int(length) if length and str(length).isdigit() else None,
            }
    except Exception as error:  # noqa: BLE001
        return {"ok": False, "error": str(error)[:160]}


def _lookup_json(path: str, timeout_s: float = 8.0) -> dict | list | None:
    try:
        with urllib.request.urlopen(LOOKUP + path, timeout=timeout_s) as response:
            return json.loads(response.read().decode())
    except Exception:  # noqa: BLE001
        return None


def _camera_from_state(camera_id: str) -> dict:
    for camera in list_cameras():
        if str(camera.get("camera_id") or "") == camera_id:
            return dict(camera)
    return {}


def camera_row(camera_id: str) -> dict:
    payload = _lookup_json(f"/tables/cameras/{camera_id}")
    row = payload if isinstance(payload, dict) else {}
    live = _camera_from_state(camera_id)
    if not row:
        return live
    if not live:
        return row
    live_age = capture_age_ms(live.get("capture_ts"))
    row_age = capture_age_ms(row.get("capture_ts"))
    if live_age is not None and (row_age is None or live_age < row_age):
        merged = dict(row)
        merged.update({key: live[key] for key in live if live.get(key) is not None})
        return merged
    return row


def list_cameras() -> list[dict]:
    global _CAMERA_CACHE
    now = time.time()
    if _CAMERA_CACHE and now - _CAMERA_CACHE[0] < CAMERA_CACHE_S:
        return list(_CAMERA_CACHE[1])
    try:
        with open(CAMERA_CACHE_PATH, encoding="utf-8") as handle:
            disk = json.load(handle)
        stamped = float(disk.get("stamped") or 0)
        rows = list(disk.get("cameras") or [])
        if rows and now - stamped < CAMERA_CACHE_S:
            _CAMERA_CACHE = (stamped, rows)
            return list(rows)
    except (OSError, TypeError, ValueError):
        rows = []
    rows = []
    try:
        with urllib.request.urlopen(STATE_URL, timeout=8) as response:
            state = json.loads(response.read().decode())
        if isinstance(state, dict):
            rows = list(state.get("cameras") or [])
            _STATE_EXTRA["appliances"] = list(state.get("appliances") or [])
            _STATE_EXTRA["roadStatus"] = list(state.get("roadStatus") or [])
            _STATE_EXTRA["weather"] = state.get("weather")
    except Exception:  # noqa: BLE001 - fall back to the Fluss scan
        rows = []
    if not rows:
        payload = _lookup_json("/cameras", timeout_s=25.0)
        if isinstance(payload, dict):
            rows = list(payload.get("cameras") or payload.get("rows") or [])
        elif isinstance(payload, list):
            rows = payload
    _CAMERA_CACHE = (now, rows)
    try:
        with open(CAMERA_CACHE_PATH, "w", encoding="utf-8") as handle:
            json.dump({"stamped": now, "cameras": rows}, handle)
    except OSError:
        pass
    return list(rows)


def nearest_camera(lat, lon, cameras: list[dict] | None = None) -> dict | None:
    pool = cameras if cameras is not None else list_cameras()
    fresh = []
    stale = []
    for camera in pool:
        if not camera.get("available") or not camera.get("image_url"):
            continue
        dist = detector.haversine_m(lat, lon, camera.get("lat"), camera.get("lon"))
        if dist is None or dist > NEAR_M:
            continue
        age = capture_age_ms(camera.get("capture_ts"))
        item = (dist, camera)
        if age is not None and age <= fresh_ms():
            fresh.append(item)
        else:
            stale.append(item)
    ranked = fresh or stale
    if not ranked:
        return None
    ranked.sort(key=lambda pair: pair[0])
    best_dist, best = ranked[0]
    chosen = dict(best)
    chosen["distance_m"] = round(best_dist)
    return chosen


def city_extra() -> dict:
    list_cameras()
    if not _STATE_EXTRA.get("appliances"):
        try:
            with urllib.request.urlopen(STATE_URL, timeout=8) as response:
                state = json.loads(response.read().decode())
            if isinstance(state, dict):
                _STATE_EXTRA["appliances"] = list(state.get("appliances") or [])
                _STATE_EXTRA["roadStatus"] = list(state.get("roadStatus") or [])
                _STATE_EXTRA["weather"] = state.get("weather")
        except Exception:  # noqa: BLE001
            pass
    return dict(_STATE_EXTRA)


def appliance_from_state(appliance_id: str) -> dict:
    for appliance in city_extra().get("appliances") or []:
        if str(appliance.get("appliance_id") or "") == appliance_id:
            return dict(appliance)
    return {}


def view_heading(view: str | None) -> float | None:
    text = str(view or "").strip().lower()
    if not text:
        return None
    for name, heading in COMPASS_HEADING:
        if name in text:
            return heading
    return None


def heading_delta(left: float, right: float) -> float:
    return abs((left - right + 180.0) % 360.0 - 180.0)


def view_aligns(view: str | None, bearing) -> bool:
    heading = view_heading(view)
    if heading is None or bearing is None:
        return True
    try:
        travel = float(bearing)
    except (TypeError, ValueError):
        return True
    delta = heading_delta(heading, travel)
    return delta <= VIEW_ALIGN_DEG or heading_delta(heading, (travel + 180.0) % 360.0) <= 40.0


def remaining_route(route, lat, lon) -> list:
    points = []
    for point in route or []:
        if isinstance(point, (list, tuple)) and len(point) >= 2:
            points.append((float(point[0]), float(point[1])))
    if len(points) < 2 or lat is None or lon is None:
        return points
    best_i = 0
    best_d = None
    for index, (plon, plat) in enumerate(points):
        dist = detector.haversine_m(lat, lon, plat, plon)
        if dist is None:
            continue
        if best_d is None or dist < best_d:
            best_d = dist
            best_i = index
    return points[best_i:]


def distance_to_route_m(lat, lon, route) -> float | None:
    best = None
    points = remaining_route(route, lat, lon) if route else []
    if not points:
        for point in route or []:
            if isinstance(point, (list, tuple)) and len(point) >= 2:
                points.append((float(point[0]), float(point[1])))
    for plon, plat in points:
        dist = detector.haversine_m(lat, lon, plat, plon)
        if dist is None:
            continue
        if best is None or dist < best:
            best = dist
    return best


def cameras_ahead(lat, lon, route=None, bearing=None, cameras: list[dict] | None = None) -> list[dict]:
    pool = cameras if cameras is not None else list_cameras()
    remaining = remaining_route(route, lat, lon) if route else []
    ranked = []
    for camera in pool:
        if not camera.get("available") or not camera.get("image_url"):
            continue
        age = capture_age_ms(camera.get("capture_ts"))
        if age is None or age > fresh_ms():
            continue
        if not view_aligns(camera.get("view"), bearing):
            continue
        cam_lat, cam_lon = camera.get("lat"), camera.get("lon")
        if remaining:
            dist = distance_to_route_m(cam_lat, cam_lon, remaining)
        else:
            dist = detector.haversine_m(lat, lon, cam_lat, cam_lon)
        if dist is None or dist > NEAR_M:
            continue
        if remaining:
            ahead = distance_to_route_m(cam_lat, cam_lon, remaining)
            behind_pts = []
            full = []
            for point in route or []:
                if isinstance(point, (list, tuple)) and len(point) >= 2:
                    full.append((float(point[0]), float(point[1])))
            if full and remaining:
                cut = max(0, len(full) - len(remaining))
                behind_pts = full[:cut]
            behind = distance_to_route_m(cam_lat, cam_lon, behind_pts) if behind_pts else None
            if ahead is not None and behind is not None and behind + 40 < ahead:
                continue
        chosen = dict(camera)
        chosen["distance_m"] = round(dist)
        chosen["capture_age_ms"] = age
        ranked.append((0 if view_heading(camera.get("view")) is not None else 1, dist, chosen))
    ranked.sort(key=lambda item: (item[0], item[1]))
    return [item[2] for item in ranked]


def _near_envelope(lat, lon, envelope) -> bool:
    if lat is None or lon is None:
        return False
    for point in envelope or []:
        if not isinstance(point, (list, tuple)) or len(point) < 2:
            continue
        dist = detector.haversine_m(lat, lon, point[1], point[0])
        if dist is not None and dist <= detector.EMERGENCY_RADIUS_M:
            return True
    return False


def fuse_corridor(kind: str, vision: dict, weather: dict | None, roads: list[dict],
                  lat, lon) -> tuple[str, list[str]]:
    notes: list[str] = []
    fused = kind
    label = str((vision or {}).get("label") or "")
    if (vision or {}).get("visually_blind"):
        notes.append("visually blind: no fresh JamCam ahead")
    if label == "blocked" and kind != detector.KIND_CORRIDOR_BLOCKED:
        fused = detector.KIND_CORRIDOR_BLOCKED
        notes.append("vision raised a blockage TIMS missed")
    if kind == detector.KIND_CORRIDOR_BLOCKED and label == "clear":
        notes.append("published works look passable on the still")
    disrupted = []
    for road in roads or []:
        if road.get("disrupted") and _near_envelope(lat, lon, road.get("envelope") or []):
            disrupted.append(str(road.get("name") or road.get("road_id") or "road"))
    if disrupted:
        notes.append("TfL road status disrupted: " + ", ".join(disrupted[:3]))
    precip = (weather or {}).get("precipitation_mm")
    try:
        if precip is not None and float(precip) > 0:
            notes.append(f"weather precipitation {precip} mm")
    except (TypeError, ValueError):
        pass
    return fused, notes


def stub_label(width: int | None, height: int | None, nbytes: int) -> dict:
    if not width or not height or nbytes < 800:
        return {
            "label": "unreadable",
            "caption": "JamCam still was missing or too small to score.",
            "confidence": 0.9,
            "model": "stub",
        }
    caption = (
        f"Keyless stub read a {width}x{height} JamCam still "
        f"({nbytes} bytes). No vision model is configured."
    )
    return {
        "label": "queued",
        "caption": caption,
        "confidence": 0.2,
        "model": "stub",
    }


def model_label(image_url: str, width: int | None, height: int | None) -> dict | None:
    key = (os.environ.get("MISTRAL_API_KEY") or os.environ.get("VISION_API_KEY") or "").strip()
    model = (os.environ.get("VISION_MODEL") or "").strip()
    if not key or not model:
        return None
    base = (os.environ.get("MISTRAL_BASE_URL") or
            "https://api.mistral.cloudera-applied-ai.com").rstrip("/")
    if not base.endswith("/v1"):
        base = f"{base}/v1"
    body = json.dumps({
        "model": model,
        "temperature": 0.1,
        "max_tokens": 160,
        "messages": [{
            "role": "user",
            "content": [
                {
                    "type": "text",
                    "text": (
                        "Label this London JamCam still for a fire-appliance "
                        "corridor. Reply JSON only: "
                        '{"label":"clear|queued|blocked|unreadable",'
                        '"caption":"...","confidence":0.0}. '
                        "blocked means a physical obstruction. queued means "
                        "slow traffic. Do not invent a label if the frame is "
                        "unreadable."
                    ),
                },
                {"type": "image_url", "image_url": image_url},
            ],
        }],
    }).encode()
    request = urllib.request.Request(
        f"{base}/chat/completions",
        data=body,
        headers={"Authorization": f"Bearer {key}", "Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(request, timeout=FETCH_TIMEOUT_S) as response:
            payload = json.loads(response.read().decode())
        content = payload["choices"][0]["message"]["content"]
        parsed = json.loads(content) if isinstance(content, str) else content
        label = str((parsed or {}).get("label") or "").strip().lower()
        if label not in LABELS:
            return None
        return {
            "label": label,
            "caption": str((parsed or {}).get("caption") or "")[:200],
            "confidence": float((parsed or {}).get("confidence") or 0),
            "model": model,
            "width": width,
            "height": height,
        }
    except Exception:  # noqa: BLE001 - fall back to the stub
        return None


def label_camera(camera_id: str, fetch_clip: bool = True) -> dict:
    started = time.time()
    camera = camera_row(camera_id)
    image_url = _allowed_url(camera.get("image_url"))
    video_url = _allowed_url(camera.get("video_url"))
    result = {
        "ok": False,
        "camera_id": camera_id,
        "common_name": camera.get("common_name"),
        "capture_ts": camera.get("capture_ts"),
        "capture_age_ms": capture_age_ms(camera.get("capture_ts")),
        "image_url": image_url,
        "video_url": video_url,
        "label": "unreadable",
        "caption": "",
        "confidence": 0.0,
        "model": "stub",
    }
    if not camera:
        result["caption"] = "camera lookup missed"
        result["elapsed_ms"] = int((time.time() - started) * 1000)
        return result
    if not image_url:
        result["caption"] = "camera has no permitted still URL"
        result["elapsed_ms"] = int((time.time() - started) * 1000)
        return result
    payload, content_type = _get_bytes(image_url)
    if not payload:
        result["caption"] = f"still fetch failed: {content_type}"
        result["elapsed_ms"] = int((time.time() - started) * 1000)
        return result
    size = jpeg_size(payload)
    width, height = size if size else (None, None)
    labeled = model_label(image_url, width, height) or stub_label(width, height, len(payload))
    result.update(labeled)
    result.update({
        "ok": labeled.get("label") != "unreadable",
        "width": width,
        "height": height,
        "bytes": len(payload),
        "content_type": content_type,
    })
    if fetch_clip and video_url:
        result["clip"] = _head(video_url)
    result["elapsed_ms"] = int((time.time() - started) * 1000)
    return result


def label_for_corridor(lat, lon, camera_id: str | None = None, route=None,
                      bearing=None) -> dict:
    camera = None
    if camera_id:
        camera = camera_row(camera_id)
    ahead = cameras_ahead(lat, lon, route=route, bearing=bearing)
    if not camera and ahead:
        camera = ahead[0]
    chosen_id = str((camera or {}).get("camera_id") or camera_id or "")
    if not chosen_id:
        return {
            "ok": False,
            "label": "unreadable",
            "caption": "visually blind: no fresh JamCam ahead on the remaining route",
            "confidence": 0.0,
            "capture_age_ms": None,
            "model": "stub",
            "visually_blind": True,
        }
    result = label_camera(chosen_id, fetch_clip=False)
    if camera.get("distance_m") is not None:
        result["distance_m"] = camera.get("distance_m")
    if camera.get("view"):
        result["view"] = camera.get("view")
    result["visually_blind"] = False
    result["cameras_ahead"] = [row.get("camera_id") for row in ahead[:4]]
    return result


def attach_corridor_vision(evidence: dict, appliance: dict | None = None,
                           weather: dict | None = None) -> dict:
    if not vision_enabled():
        return evidence
    stamped = dict(evidence)
    appliance = dict(appliance or {})
    appliance_id = str(appliance.get("appliance_id") or evidence.get("appliance_id") or "")
    if appliance_id and not appliance.get("route"):
        live = appliance_from_state(appliance_id)
        if live:
            appliance = {**live, **{k: v for k, v in appliance.items() if v is not None}}
    lat = appliance.get("lat") or evidence.get("lat") or evidence.get("disruption_lat")
    lon = appliance.get("lon") or evidence.get("lon") or evidence.get("disruption_lon")
    extra = city_extra()
    weather = weather or extra.get("weather") or {}
    vision = label_for_corridor(
        lat, lon,
        str(evidence.get("vision_camera_id") or "") or None,
        route=appliance.get("route"),
        bearing=appliance.get("bearing"),
    )
    stamped["vision"] = {
        "label": vision.get("label"),
        "caption": vision.get("caption"),
        "confidence": vision.get("confidence"),
        "camera_id": vision.get("camera_id"),
        "capture_ts": vision.get("capture_ts"),
        "capture_age_ms": vision.get("capture_age_ms"),
        "width": vision.get("width"),
        "height": vision.get("height"),
        "model": vision.get("model"),
        "elapsed_ms": vision.get("elapsed_ms"),
        "clip_ok": ((vision.get("clip") or {}).get("ok")
                    if isinstance(vision.get("clip"), dict) else None),
        "distance_m": vision.get("distance_m"),
        "view": vision.get("view"),
        "image_url": vision.get("image_url"),
        "visually_blind": bool(vision.get("visually_blind")),
        "cameras_ahead": vision.get("cameras_ahead") or [],
    }
    if vision.get("camera_id"):
        stamped["vision_camera_id"] = vision.get("camera_id")
    kind = str(evidence.get("kind") or evidence.get("tims_kind") or "")
    fused, notes = fuse_corridor(
        kind or detector.KIND_CORRIDOR_DEGRADED,
        stamped["vision"],
        weather if isinstance(weather, dict) else {},
        list(extra.get("roadStatus") or []),
        lat, lon,
    )
    stamped["fused_kind"] = fused
    stamped["vision_notes"] = notes
    if notes:
        stamped["vision"]["notes"] = notes
    return stamped
