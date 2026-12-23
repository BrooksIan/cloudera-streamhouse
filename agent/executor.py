"""Phased-gate executor: control events -> action status transitions.

The gate is enforced here: only an APPROVED decision produces an EXECUTED
action record (and an audit record). REJECTED produces a REJECTED record.
Anything else is ignored — the agent never acts without an approval event.
"""

import json
from datetime import datetime, timezone

STATUS_PENDING = "PENDING_APPROVAL"
STATUS_EXECUTED = "EXECUTED"
STATUS_REJECTED = "REJECTED"


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


def apply_decision(control: dict, now_iso=now_iso) -> dict | None:
    """Map an agent.control event to an agent.actions status record."""
    decision = (control.get("decision") or "").upper()
    action_id = control.get("action_id")
    if not action_id or decision not in ("APPROVED", "REJECTED"):
        return None
    record = {
        "action_id": action_id,
        "camera_id": control.get("camera_id", ""),
        "common_name": control.get("common_name", ""),
        "kind": control.get("kind", ""),
        "evidence": control.get("evidence", "{}"),
        "recommendation": control.get("recommendation", ""),
        "status": STATUS_EXECUTED if decision == "APPROVED" else STATUS_REJECTED,
        "updated_ts": now_iso(),
        "actor": control.get("actor", "unknown"),
    }
    if decision == "APPROVED":
        if record.get("kind") == "corridor-blocked":
            record["outcome"] = (
                "OSRM reroute requested around the blocked segment"
            )
        else:
            record["outcome"] = ("maintenance ticket dispatched to corridor crew "
                                 "(stub executor — Phase 4 wires the real system of record)")
    return record


def reroute_command(record: dict) -> dict | None:
    """APPROVED corridor-blocked tickets ask ingest to re-route the appliance.

    REJECTED and every other kind leave the original polyline alone.
    VISION_CORRIDOR=0 skips 5.6–5.8, including this command.
    """
    if (record or {}).get("status") != STATUS_EXECUTED:
        return None
    if (record or {}).get("kind") != "corridor-blocked":
        return None
    try:
        import vision
        if not vision.vision_enabled():
            return None
    except Exception:  # noqa: BLE001 - missing vision module must not drop the gate
        flag = (__import__("os").environ.get("VISION_CORRIDOR") or "1").strip().lower()
        if flag in ("0", "off", "false", "none"):
            return None
    evidence = parse_action(record.get("evidence") or "{}")
    appliance_id = evidence.get("appliance_id") or record.get("camera_id") or ""
    if not appliance_id:
        return None
    avoid_lat = evidence.get("disruption_lat")
    avoid_lon = evidence.get("disruption_lon")
    vision_ev = evidence.get("vision") if isinstance(evidence.get("vision"), dict) else {}
    if avoid_lat is None:
        avoid_lat = vision_ev.get("lat")
    if avoid_lon is None:
        avoid_lon = vision_ev.get("lon")
    return {
        "appliance_id": appliance_id,
        "action_id": record.get("action_id", ""),
        "incident_id": evidence.get("incident_id") or "",
        "disruption_id": evidence.get("disruption_id") or "",
        "avoid_lat": avoid_lat,
        "avoid_lon": avoid_lon,
        "actor": record.get("actor", "unknown"),
        "ts": record.get("updated_ts", ""),
    }


def audit_record(record: dict) -> dict | None:
    """Every executed or rejected decision becomes an immutable audit event."""
    if record.get("status") not in (STATUS_EXECUTED, STATUS_REJECTED):
        return None
    return {
        "action_id": record["action_id"],
        "camera_id": record.get("camera_id", ""),
        "decision": "APPROVED" if record["status"] == STATUS_EXECUTED else "REJECTED",
        "actor": record.get("actor", "unknown"),
        "outcome": record.get("outcome", "recommendation rejected"),
        "updated_ts": record.get("updated_ts", ""),
    }


def parse_action(evidence_json: str) -> dict:
    try:
        return json.loads(evidence_json)
    except (TypeError, ValueError):
        return {}
