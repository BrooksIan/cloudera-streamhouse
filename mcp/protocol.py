"""Minimal MCP JSON-RPC surface: initialize, tools/list, tools/call, prompts.

Stdlib only. Streamable HTTP and stdio share this dispatcher so any MCP host
can list the city tools and call them. prompts/list offers the ask-city
duty questions with the tool name and arguments.
"""

from __future__ import annotations

import json
from typing import Any

from city_tools import TOOL_SPECS, call_tool

PROTOCOL_VERSIONS = ("2025-03-26", "2024-11-05")
SERVER_INFO = {"name": "streamhouse-city", "version": "1.0.0"}
READ_TOOL_NAMES = frozenset({
    "city_camera_state",
    "city_camera_history",
    "city_road_watch",
    "city_fleet_freshness",
    "city_corridor_history",
    "agent_pending_actions",
    "agent_audit_tail",
})

# Ask-city duty questions. Each prompt names one tool and the arguments
# the pull agent already uses for that sentence.
PROMPT_SPECS = (
    {
        "name": "fleet-sla-breaches",
        "description": (
            "Which cameras breach the freshness SLA right now? "
            "Call city_fleet_freshness with {}."
        ),
        "tool": "city_fleet_freshness",
        "arguments": {},
    },
    {
        "name": "empty-docks-disrupted-lines",
        "description": (
            "Which docks are empty and which lines are disrupted? "
            "Call city_mobility_watch with {}."
        ),
        "tool": "city_mobility_watch",
        "arguments": {},
    },
    {
        "name": "pending-approvals",
        "description": (
            "Which actions are waiting at PENDING_APPROVAL? "
            "Call agent_pending_actions with {}."
        ),
        "tool": "agent_pending_actions",
        "arguments": {},
    },
    {
        "name": "corridor-14-05",
        "description": (
            "Why was the corridor blocked at 14:05? "
            "Call city_corridor_history with {\"as_of\": \"14:05\"}."
        ),
        "tool": "city_corridor_history",
        "arguments": {"as_of": "14:05"},
    },
)


def _prompt_list() -> list[dict[str, Any]]:
    return [
        {
            "name": spec["name"],
            "description": spec["description"],
            "arguments": [],
            "tool": spec["tool"],
            "toolArguments": spec["arguments"],
        }
        for spec in PROMPT_SPECS
    ]


def _prompt_get(name: str) -> dict[str, Any] | None:
    spec = next((row for row in PROMPT_SPECS if row["name"] == name), None)
    if spec is None:
        return None
    args = json.dumps(spec["arguments"], separators=(",", ":"))
    text = (
        f"{spec['description']} "
        f"Use tools/call name={spec['tool']} arguments={args}."
    )
    return {
        "description": spec["description"],
        "messages": [{
            "role": "user",
            "content": {"type": "text", "text": text},
        }],
        "tool": spec["tool"],
        "toolArguments": spec["arguments"],
    }


def _result(req_id: Any, result: dict[str, Any]) -> dict[str, Any]:
    return {"jsonrpc": "2.0", "id": req_id, "result": result}


def _error(req_id: Any, code: int, message: str) -> dict[str, Any]:
    return {"jsonrpc": "2.0", "id": req_id, "error": {"code": code, "message": message}}


def _tool_result(payload: dict[str, Any]) -> dict[str, Any]:
    is_error = payload.get("ok") is False
    return {
        "content": [{"type": "text", "text": json.dumps(payload, default=str)}],
        "isError": is_error,
        "structuredContent": payload,
    }


def handle_rpc(message: dict[str, Any], read_only: bool = False) -> dict[str, Any] | None:
    if not isinstance(message, dict) or message.get("jsonrpc") != "2.0":
        return _error(None, -32600, "invalid JSON-RPC request")
    method = message.get("method")
    req_id = message.get("id")
    params = message.get("params") or {}
    if method is None:
        return _error(req_id, -32600, "missing method")
    # Notifications have no id and need no response body.
    if req_id is None and str(method).startswith("notifications/"):
        return None
    if method == "initialize":
        requested = str((params or {}).get("protocolVersion") or PROTOCOL_VERSIONS[0])
        version = requested if requested in PROTOCOL_VERSIONS else PROTOCOL_VERSIONS[0]
        return _result(req_id, {
            "protocolVersion": version,
            "capabilities": {
                "tools": {"listChanged": False},
                "prompts": {"listChanged": False},
            },
            "serverInfo": SERVER_INFO,
            "instructions": (
                "Streamhouse city tools. Reads come from Fluss lookups and "
                "Iceberg history. agent_decide is the only write and goes "
                "through the HITL gate onto agent.control and agent.audit."
            ),
        })
    if method == "ping":
        return _result(req_id, {})
    if method == "tools/list":
        tools = TOOL_SPECS
        if read_only:
            tools = [spec for spec in TOOL_SPECS if spec.get("name") in READ_TOOL_NAMES]
        return _result(req_id, {"tools": tools})
    if method == "tools/call":
        name = str((params or {}).get("name") or "")
        arguments = (params or {}).get("arguments") or {}
        if not isinstance(arguments, dict):
            return _error(req_id, -32602, "arguments must be an object")
        if read_only and name not in READ_TOOL_NAMES:
            return _result(req_id, _tool_result({
                "ok": False,
                "error": f"tool '{name}' is not available on the read-only MCP path",
            }))
        payload = call_tool(name, arguments)
        return _result(req_id, _tool_result(payload))
    if method == "resources/list":
        return _result(req_id, {"resources": []})
    if method == "prompts/list":
        return _result(req_id, {"prompts": _prompt_list()})
    if method == "prompts/get":
        name = str((params or {}).get("name") or "")
        prompt = _prompt_get(name)
        if prompt is None:
            return _error(req_id, -32602, f"unknown prompt: {name}")
        return _result(req_id, prompt)
    return _error(req_id, -32601, f"method not found: {method}")


def handle_body(raw: bytes | str, read_only: bool = False) -> dict[str, Any] | list[Any] | None:
    try:
        message = json.loads(raw)
    except json.JSONDecodeError:
        return _error(None, -32700, "parse error")
    if isinstance(message, list):
        replies = [handle_rpc(item, read_only=read_only) for item in message]
        return [reply for reply in replies if reply is not None]
    if not isinstance(message, dict):
        return _error(None, -32600, "invalid JSON-RPC request")
    return handle_rpc(message, read_only=read_only)
