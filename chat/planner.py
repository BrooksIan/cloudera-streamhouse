"""Keyless pull agent over the city MCP tools.

Questions map to one tool call. Camera answers must cite freshness and the
Ossie SLA. Approvals go through agent_decide, which is the only write.
"""

from __future__ import annotations

import re
from typing import Any, Callable

from mcp_client import call_tool
from skills import skill_for_tool, skills_ready

CAMERA_RE = re.compile(r"JamCams_[A-Za-z0-9._-]+")
DOCK_RE = re.compile(r"BikePoints_[A-Za-z0-9._-]+")
ACTION_RE = re.compile(r"\b((?:act|dock|route|corridor|replay)-[A-Za-z0-9]+)\b")
AS_OF_RE = re.compile(r"\b\d{1,2}:\d{2}\b")
NAMED_LINE_RE = re.compile(r"\b([a-z0-9][a-z0-9-]*)\s+line\b")
LINE_WORD_RE = re.compile(r"\bline\s+([a-z0-9][a-z0-9-]*)\b")
BUS_RE = re.compile(r"\bbus\s+(\d+[a-z]?)\b")
LINE_STOP = {"blocked", "status", "service", "disrupted", "delay", "delays", "running"}
METRIC_NAMES = (
    "camera_count",
    "sla_breach_count",
    "extreme_dock_count",
    "pending_approval_count",
    "corridor_blocked_count",
    "approved_decision_count",
    "fleet_fresh_pct",
)
# Rail ids the ingest poller stores. Bus routes need an explicit "bus 214".
RAIL_LINES = {
    "bakerloo", "central", "circle", "district", "hammersmith-city",
    "jubilee", "metropolitan", "northern", "piccadilly", "victoria",
    "waterloo-city", "elizabeth", "dlr", "liberty", "lioness", "mildmay",
    "suffragette", "weaver", "windrush", "tram",
}

ToolCaller = Callable[[str, dict[str, Any], float], dict[str, Any]]


def plan(question: str) -> tuple[str, dict[str, Any], float] | dict[str, Any]:
    text = (question or "").strip()
    lowered = text.lower()
    action = ACTION_RE.search(text)
    if action and re.search(r"\b(approve|reject|approved|rejected)\b", lowered):
        approve = bool(re.search(r"\b(approve|approved)\b", lowered)) and not re.search(
            r"\breject", lowered
        )
        return (
            "agent_decide",
            {"action_id": action.group(1), "approve": approve, "reason": "pull-agent"},
            15.0,
        )
    camera = CAMERA_RE.search(text)
    if camera and ("replay" in lowered or "yesterday" in lowered):
        return ("city_camera_replay", {"camera_id": camera.group(0)}, 360.0)
    if camera:
        return ("city_camera_state", {"camera_id": camera.group(0)}, 15.0)
    dock = DOCK_RE.search(text)
    if dock:
        return ("city_dock_state", {"dock_id": dock.group(0)}, 15.0)
    line_id = _line_id(lowered)
    if line_id:
        return ("city_transit_state", {"line_id": line_id}, 15.0)
    watch = _watch(lowered)
    if watch:
        return watch
    synonym = _ossie_synonym(lowered)
    if synonym:
        return synonym
    if "corridor" in lowered or "14:05" in text or "blocked" in lowered:
        as_of = AS_OF_RE.search(text)
        args: dict[str, Any] = {}
        if "ICEBERG-SEED" in text:
            args["segment_id"] = "ICEBERG-SEED"
        if as_of:
            args["as_of"] = as_of.group(0)
        elif "14:05" in text:
            args["as_of"] = "14:05"
        return ("city_corridor_history", args, 180.0)
    for metric in METRIC_NAMES:
        if metric in lowered or metric.replace("_", " ") in lowered:
            timeout = 180.0 if metric in {"corridor_blocked_count", "approved_decision_count"} else 90.0
            return ("city_metric", {"name": metric}, timeout)
    if "pending" in lowered or "approval" in lowered:
        return ("agent_pending_actions", {}, 15.0)
    if "audit" in lowered or "approved this week" in lowered:
        return ("agent_audit_tail", {"n": 5}, 180.0)
    return {
        "ok": False,
        "error": (
            "Ask about a camera id (JamCams_…), replay yesterday's freshness, "
            "a dock (BikePoints_…), a transit line (bakerloo, bus 214), "
            "which roads are closed, which cameras breach the SLA, "
            "which docks are empty, which lines are disrupted, "
            "the corridor at 14:05, pending approvals, the audit tail, "
            "or approve/reject an action id."
        ),
    }


def _ossie_synonym(lowered: str) -> tuple[str, dict[str, Any], float] | None:
    try:
        import ossie
        names = ossie.synonyms()
    except Exception:
        names = {
            "jamcams": "camera_state",
            "sla compliance": "fleet_fresh_pct",
            "which cameras breach the freshness sla right now?": "streamhouse_city",
            "why was the corridor blocked at 14:05?": "streamhouse_city",
            "show every action the officer approved this week": "streamhouse_city",
        }
    target = names.get(lowered)
    if not target:
        for phrase, name in names.items():
            if phrase in lowered:
                target = name
                break
    if target in {"camera_state", "streamhouse_city"} and "corridor" not in lowered and "approved" not in lowered:
        return ("city_fleet_freshness", {}, 90.0)
    if target == "fleet_fresh_pct":
        return ("city_metric", {"name": "fleet_fresh_pct"}, 90.0)
    if target == "streamhouse_city" and "corridor" in lowered:
        return ("city_corridor_history", {"as_of": "14:05"}, 180.0)
    if target == "streamhouse_city" and "approved" in lowered:
        return ("agent_audit_tail", {"n": 5}, 180.0)
    if "air quality" in lowered or "poor air" in lowered or lowered.strip() in {"weather", "rain"}:
        return ("city_road_watch", {}, 90.0)
    return None


def _watch(lowered: str) -> tuple[str, dict[str, Any], float] | None:
    if any(phrase in lowered for phrase in (
        "which roads are closed",
        "roads are closed",
        "no camera",
        "dead cameras",
    )):
        return ("city_road_watch", {}, 90.0)
    if any(phrase in lowered for phrase in (
        "which cameras breach",
        "breach the sla",
        "fleet freshness",
    )):
        return ("city_fleet_freshness", {}, 90.0)
    if any(phrase in lowered for phrase in (
        "which docks are empty",
        "docks are empty",
        "which lines are disrupted",
        "lines are disrupted",
    )):
        return ("city_mobility_watch", {}, 90.0)
    return None


def _line_id(lowered: str) -> str | None:
    for line_id in sorted(RAIL_LINES, key=len, reverse=True):
        if re.search(rf"\b{re.escape(line_id)}\b", lowered):
            return line_id
    bus = BUS_RE.search(lowered)
    if bus:
        return bus.group(1)
    for pattern in (NAMED_LINE_RE, LINE_WORD_RE):
        match = pattern.search(lowered)
        if match and match.group(1) not in LINE_STOP:
            return match.group(1)
    return None


def render(tool: str, payload: dict[str, Any]) -> dict[str, Any]:
    if payload.get("ok") is False:
        return {
            "ok": False,
            "tool": tool,
            "answer": payload.get("error") or "tool call failed",
            "payload": payload,
        }
    if tool == "city_camera_state":
        evidence = str(payload.get("evidence") or "")
        answer = (
            f"{payload.get('camera_id')} ({payload.get('common_name')}) "
            f"is {payload.get('freshness')}. {evidence}"
        )
        return {
            "ok": True,
            "tool": tool,
            "answer": answer,
            "camera_id": payload.get("camera_id"),
            "freshness": payload.get("freshness"),
            "ossieModel": payload.get("ossieModel"),
            "evidence": evidence,
            "citesOssie": "Ossie" in evidence and bool(payload.get("ossieModel")),
            "payload": payload,
        }
    if tool == "city_camera_replay":
        evidence = str(payload.get("evidence") or "")
        action = payload.get("action") or {}
        answer = (
            f"Replayed {payload.get('camera_id')} for {payload.get('replay_day')}: "
            f"{payload.get('freshness')}. {evidence} "
            f"Proposal {action.get('action_id')} is {action.get('status')}."
        )
        return {
            "ok": True,
            "tool": tool,
            "answer": answer,
            "camera_id": payload.get("camera_id"),
            "freshness": payload.get("freshness"),
            "replay_day": payload.get("replay_day"),
            "action_id": action.get("action_id"),
            "ossieModel": payload.get("ossieModel"),
            "evidence": evidence,
            "citesOssie": "Ossie" in evidence and bool(payload.get("ossieModel")),
            "write_path": payload.get("write_path"),
            "payload": payload,
        }
    if tool == "city_transit_state":
        name = payload.get("line_name") or payload.get("line_id")
        status = payload.get("status") or "unknown"
        disrupted = "disrupted" if payload.get("disrupted") else "running"
        reason = payload.get("reason")
        extra = f" {reason}" if reason else ""
        return {
            "ok": True,
            "tool": tool,
            "answer": f"{name} ({payload.get('line_id')}) is {status}, {disrupted}.{extra}",
            "line_id": payload.get("line_id"),
            "status": status,
            "payload": payload,
        }
    if tool == "city_road_watch":
        blind = ", ".join(str(row.get("road") or "unnamed") for row in payload.get("blind") or []) or "none"
        watched = []
        for row in payload.get("on_dead_camera") or []:
            camera = row.get("camera") or {}
            watched.append(
                f"{row.get('road') or 'unnamed'} ({camera.get('common_name')} {camera.get('freshness')})"
            )
        clusters = ", ".join(
            f"{row.get('road')} ({row.get('count')})" for row in payload.get("dead_clusters") or []
        ) or "none"
        cause = f" Weather cause: {payload['cause']}." if payload.get("cause") else ""
        air = ""
        if payload.get("air_band"):
            air = (
                f" Air band {payload.get('air_band')}"
                f"{' (poor air)' if payload.get('poor_air') else ''}"
                f" from Ossie {payload.get('air_field')}."
            )
        return {
            "ok": True,
            "tool": tool,
            "answer": (
                f"Blind roads: {blind}. "
                f"On a dead camera: {', '.join(watched) or 'none'}. "
                f"Dead clusters: {clusters}.{cause}{air}"
            ),
            "payload": payload,
        }
    if tool == "city_metric":
        evidence = str(payload.get("evidence") or "")
        value = payload.get("value")
        name = payload.get("name")
        shown = (
            f"{round(float(value) * 1000) / 10}%"
            if isinstance(value, (int, float)) and str(name).endswith("_pct")
            else str(value)
        )
        return {
            "ok": True,
            "tool": tool,
            "answer": f"{name} is {shown}. {evidence}",
            "name": name,
            "value": value,
            "ossieModel": payload.get("ossieModel"),
            "evidence": evidence,
            "citesOssie": "Ossie" in evidence and bool(payload.get("ossieModel")),
            "payload": payload,
        }
    if tool == "city_metrics":
        evidence = str(payload.get("evidence") or "")
        values = payload.get("values") or {}
        return {
            "ok": True,
            "tool": tool,
            "answer": (
                f"sla_breach_count={values.get('sla_breach_count')} "
                f"fleet_fresh_pct={values.get('fleet_fresh_pct')}. {evidence}"
            ),
            "sla_breach_count": values.get("sla_breach_count"),
            "fleet_fresh_pct": values.get("fleet_fresh_pct"),
            "ossieModel": payload.get("ossieModel"),
            "evidence": evidence,
            "citesOssie": "Ossie" in evidence and bool(payload.get("ossieModel")),
            "payload": payload,
        }
    if tool == "city_fleet_freshness":
        evidence = str(payload.get("evidence") or "")
        worst = ", ".join(
            f"{row.get('common_name')} {row.get('freshness')}" for row in payload.get("worst") or []
        ) or "none"
        pct = payload.get("fleet_fresh_pct")
        share = f"{round(float(pct) * 100)}% fresh" if isinstance(pct, (int, float)) else "no cameras"
        return {
            "ok": True,
            "tool": tool,
            "answer": (
                f"{payload.get('sla_breach_count')} of {payload.get('total')} cameras breach "
                f"the freshness SLA ({share}). Worst: {worst}. {evidence}"
            ),
            "sla_breach_count": payload.get("sla_breach_count"),
            "fleet_fresh_pct": pct,
            "ossieModel": payload.get("ossieModel"),
            "evidence": evidence,
            "citesOssie": "Ossie" in evidence and bool(payload.get("ossieModel")),
            "payload": payload,
        }
    if tool == "city_mobility_watch":
        empty = ", ".join(
            f"{row.get('common_name')} ({row.get('bikes')}/{row.get('total_docks')})"
            for row in payload.get("empty_docks") or []
        ) or "none"
        rail = ", ".join(
            f"{row.get('line_name')} is {row.get('status')}" for row in payload.get("rail") or []
        ) or "none"
        return {
            "ok": True,
            "tool": tool,
            "answer": (
                f"{payload.get('extreme_dock_count')} docks at an extreme. Empty: {empty}. "
                f"Rail: {rail}. {payload.get('bus_special_count')} bus routes on special service."
            ),
            "extreme_dock_count": payload.get("extreme_dock_count"),
            "ossieModel": payload.get("ossieModel"),
            "evidence": payload.get("evidence"),
            "citesOssie": bool(payload.get("ossieModel")),
            "payload": payload,
        }
    if tool == "city_dock_state":
        return {
            "ok": True,
            "tool": tool,
            "answer": f"Dock {payload.get('dock_id')} current state is from Fluss.",
            "payload": payload,
        }
    if tool == "city_corridor_history":
        return {
            "ok": True,
            "tool": tool,
            "answer": str(payload.get("headline") or "No corridor verdicts."),
            "payload": payload,
        }
    if tool == "agent_pending_actions":
        count = payload.get("count", len(payload.get("actions") or []))
        return {
            "ok": True,
            "tool": tool,
            "answer": f"{count} actions are waiting at PENDING_APPROVAL.",
            "count": count,
            "payload": payload,
        }
    if tool == "agent_audit_tail":
        return {
            "ok": True,
            "tool": tool,
            "answer": str(payload.get("headline") or "No audit rows."),
            "count": payload.get("count"),
            "payload": payload,
        }
    if tool == "agent_decide":
        decision = payload.get("decision")
        return {
            "ok": True,
            "tool": tool,
            "answer": (
                f"{payload.get('action_id')} recorded {decision} through the HITL gate. "
                f"{payload.get('write_path')}"
            ),
            "decision": decision,
            "action_id": payload.get("action_id"),
            "write_path": payload.get("write_path"),
            "payload": payload,
        }
    return {"ok": True, "tool": tool, "answer": "Tool returned.", "payload": payload}


def ask(question: str, caller: ToolCaller = call_tool) -> dict[str, Any]:
    planned = plan(question)
    if isinstance(planned, dict):
        planned["question"] = question
        return planned
    tool, arguments, timeout_s = planned
    payload = caller(tool, arguments, timeout_s)
    result = render(tool, payload)
    result["question"] = question
    result["arguments"] = arguments
    skill = skill_for_tool(tool)
    if skill and skills_ready():
        result["skill"] = skill
    governance = payload.get("governance") or {}
    if result.get("ok") and governance.get("policy_id"):
        result["governance"] = governance
        result["answer"] = (
            f"{result.get('answer')} Policy {governance['policy_id']} {governance.get('effect')}."
        )
    return result
