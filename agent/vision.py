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
FRESH_MS = float(os.environ.get("VISION_FRESH_MS", "600000"))
_CAMERA_CACHE: tuple[float, list[dict]] | None = None
CAMERA_CACHE_PATH = os.environ.get(
    "VISION_CAMERA_CACHE", "/tmp/streamhouse-vision-cameras.json")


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
        if age is not None and age <= FRESH_MS:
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


def label_for_corridor(lat, lon, camera_id: str | None = None) -> dict:
    camera = None
    if camera_id:
        camera = camera_row(camera_id)
    if not camera:
        camera = nearest_camera(lat, lon) or {}
    chosen_id = str(camera.get("camera_id") or camera_id or "")
    if not chosen_id:
        return {
            "ok": False,
            "label": "unreadable",
            "caption": "no fresh JamCam near the corridor",
            "confidence": 0.0,
            "capture_age_ms": None,
            "model": "stub",
        }
    result = label_camera(chosen_id, fetch_clip=False)
    if camera.get("distance_m") is not None:
        result["distance_m"] = camera.get("distance_m")
    return result


def attach_corridor_vision(evidence: dict) -> dict:
    if not vision_enabled():
        return evidence
    stamped = dict(evidence)
    lat = evidence.get("disruption_lat") or evidence.get("lat")
    lon = evidence.get("disruption_lon") or evidence.get("lon")
    vision = label_for_corridor(lat, lon, str(evidence.get("vision_camera_id") or "") or None)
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
    }
    if vision.get("camera_id"):
        stamped["vision_camera_id"] = vision.get("camera_id")
    return stamped
