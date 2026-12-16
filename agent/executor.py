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
        record["outcome"] = ("maintenance ticket dispatched to corridor crew "
                             "(stub executor — Phase 4 wires the real system of record)")
    return record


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
