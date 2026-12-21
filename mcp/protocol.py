"""Minimal MCP JSON-RPC surface: initialize, tools/list, tools/call.

Stdlib only. Streamable HTTP and stdio share this dispatcher so any MCP host
can list the city tools and call them.
"""

from __future__ import annotations

import json
from typing import Any

from city_tools import TOOL_SPECS, call_tool

PROTOCOL_VERSIONS = ("2025-03-26", "2024-11-05")
SERVER_INFO = {"name": "streamhouse-city", "version": "1.0.0"}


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


def handle_rpc(message: dict[str, Any]) -> dict[str, Any] | None:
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
            "capabilities": {"tools": {"listChanged": False}},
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
        return _result(req_id, {"tools": TOOL_SPECS})
    if method == "tools/call":
        name = str((params or {}).get("name") or "")
        arguments = (params or {}).get("arguments") or {}
        if not isinstance(arguments, dict):
            return _error(req_id, -32602, "arguments must be an object")
        known = {spec["name"] for spec in TOOL_SPECS}
        if name not in known:
            return _result(req_id, _tool_result({"ok": False, "error": f"unknown tool {name}"}))
        payload = call_tool(name, arguments)
        return _result(req_id, _tool_result(payload))
    if method in ("resources/list", "prompts/list"):
        key = "resources" if method.startswith("resources") else "prompts"
        return _result(req_id, {key: []})
    return _error(req_id, -32601, f"method not found: {method}")


def handle_body(raw: bytes | str) -> dict[str, Any] | list[Any] | None:
    try:
        message = json.loads(raw)
    except json.JSONDecodeError:
        return _error(None, -32700, "parse error")
    if isinstance(message, list):
        replies = [handle_rpc(item) for item in message]
        return [reply for reply in replies if reply is not None]
    if not isinstance(message, dict):
        return _error(None, -32600, "invalid JSON-RPC request")
    return handle_rpc(message)
