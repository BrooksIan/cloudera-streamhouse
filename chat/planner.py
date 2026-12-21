"""Keyless pull agent over the city MCP tools.

Questions map to one tool call. Camera answers must cite freshness and the
Ossie SLA. Approvals go through agent_decide, which is the only write.
"""

from __future__ import annotations

import re
from typing import Any, Callable

from mcp_client import call_tool

CAMERA_RE = re.compile(r"JamCams_[A-Za-z0-9._-]+")
DOCK_RE = re.compile(r"BikePoints_[A-Za-z0-9._-]+")
ACTION_RE = re.compile(r"\b((?:act|dock|route|corridor|replay)-[A-Za-z0-9]+)\b")
AS_OF_RE = re.compile(r"\b\d{1,2}:\d{2}\b")
NAMED_LINE_RE = re.compile(r"\b([a-z0-9][a-z0-9-]*)\s+line\b")
LINE_WORD_RE = re.compile(r"\bline\s+([a-z0-9][a-z0-9-]*)\b")
BUS_RE = re.compile(r"\bbus\s+(\d+[a-z]?)\b")
LINE_STOP = {"blocked", "status", "service", "disrupted", "delay", "delays", "running"}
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
    if "pending" in lowered or "approval" in lowered:
        return ("agent_pending_actions", {}, 15.0)
    if "audit" in lowered or "approved this week" in lowered:
        return ("agent_audit_tail", {"n": 5}, 180.0)
    return {
        "ok": False,
        "error": (
            "Ask about a camera id (JamCams_…), replay yesterday's freshness, "
            "a dock (BikePoints_…), a transit line (bakerloo, bus 214), "
            "the corridor at 14:05, pending approvals, the audit tail, "
            "or approve/reject an action id."
        ),
    }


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
    governance = payload.get("governance") or {}
    if result.get("ok") and governance.get("policy_id"):
        result["governance"] = governance
        result["answer"] = (
            f"{result.get('answer')} Policy {governance['policy_id']} {governance.get('effect')}."
        )
    return result
