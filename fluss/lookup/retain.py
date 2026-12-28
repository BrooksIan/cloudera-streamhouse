"""Retention helpers for Fluss PK current-state tables.

Host tests import this module directly. It stays stdlib-only.
"""

from __future__ import annotations

import os
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any


def _gps_ttl_ms() -> int:
    env = (os.environ.get("GPS_TTL_MS") or "").strip()
    if env:
        return int(float(env))
    here = Path(__file__).resolve().parent
    for candidate in (here, Path("/agent"), here.parent.parent / "agent"):
        if (candidate / "ossie.py").is_file() and str(candidate) not in sys.path:
            sys.path.insert(0, str(candidate))
    try:
        import ossie
        return int(ossie.gps_ttl_ms())
    except Exception:
        return 3 * 60_000


GPS_TTL_MS = _gps_ttl_ms()
INCIDENT_RESOLVED_TTL_MS = 10 * 60_000
PENDING_KEEP = 20_000
PENDING_MAX_AGE_MS = 6 * 60 * 60_000
RESOLVED_KEEP = 1_000
CHANGE_NAMES = {
    "+I": "insert",
    "-I": "insert",
    "+U": "update_after",
    "-U": "update_before",
    "-D": "delete",
    "+D": "delete",
}


def changelog_change_name(change: Any) -> str:
    text = str(change or "").strip()
    return CHANGE_NAMES.get(text, text or "unknown")


def parse_ts_ms(value: Any) -> float | None:
    if value is None or value == "":
        return None
    text = str(value).strip()
    if not text:
        return None
    try:
        parsed = datetime.fromisoformat(text.replace("Z", "+00:00"))
    except ValueError:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.timestamp() * 1000


def gps_expired(row: dict[str, Any], now_ms: float, ttl_ms: int = GPS_TTL_MS) -> bool:
    ts = parse_ts_ms(row.get("timestamp"))
    return ts is None or now_ms - ts > ttl_ms


def incident_expired(
    row: dict[str, Any],
    now_ms: float,
    ttl_ms: int = INCIDENT_RESOLVED_TTL_MS,
) -> bool:
    if (row.get("status") or "") != "resolved":
        return False
    ts = parse_ts_ms(row.get("resolved_at") or row.get("opened_at"))
    return ts is None or now_ms - ts > ttl_ms


def prefix_action_key(row: dict[str, Any]) -> tuple[str, str] | None:
    camera_id = str(row.get("camera_id") or "").strip()
    action_id = str(row.get("action_id") or "").strip()
    if not camera_id or not action_id:
        return None
    return camera_id, action_id


def action_ids_to_drop(
    rows: list[dict[str, Any]],
    now_ms: float,
    pending_keep: int = PENDING_KEEP,
    pending_max_age_ms: int = PENDING_MAX_AGE_MS,
    resolved_keep: int = RESOLVED_KEEP,
) -> list[str]:
    pending: list[tuple[float, str]] = []
    resolved: list[tuple[float, str]] = []
    drop: list[str] = []
    for row in rows:
        action_id = row.get("action_id")
        if not action_id:
            continue
        key = str(action_id)
        ts = parse_ts_ms(row.get("updated_ts")) or 0.0
        if (row.get("status") or "") == "PENDING_APPROVAL":
            pending.append((ts, key))
        else:
            resolved.append((ts, key))
    pending.sort(reverse=True)
    resolved.sort(reverse=True)
    for index, (ts, key) in enumerate(pending):
        age_ok = ts > 0 and now_ms - ts <= pending_max_age_ms
        if index >= pending_keep and not age_ok:
            drop.append(key)
    for index, (_ts, key) in enumerate(resolved):
        if index >= resolved_keep:
            drop.append(key)
    return drop
