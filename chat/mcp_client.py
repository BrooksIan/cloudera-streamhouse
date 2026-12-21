"""Minimal MCP client for the city tool server.

Stdlib HTTP so the pull agent and its tests need no extra packages.
"""

from __future__ import annotations

import json
import os
import urllib.error
import urllib.request
from typing import Any

DEFAULT_MCP = "http://mcp:8092/mcp"


def mcp_url() -> str:
    return (os.environ.get("MCP_URL") or DEFAULT_MCP).rstrip("/")


def call_tool(name: str, arguments: dict[str, Any] | None = None, timeout_s: float = 30.0) -> dict[str, Any]:
    body = {
        "jsonrpc": "2.0",
        "id": 1,
        "method": "tools/call",
        "params": {"name": name, "arguments": arguments or {}},
    }
    data = json.dumps(body).encode("utf-8")
    request = urllib.request.Request(
        mcp_url(),
        data=data,
        headers={
            "Content-Type": "application/json",
            "Accept": "application/json, text/event-stream",
        },
        method="POST",
    )
    try:
        with urllib.request.urlopen(request, timeout=timeout_s) as response:
            reply = json.loads(response.read().decode("utf-8"))
    except urllib.error.HTTPError as error:
        return {"ok": False, "error": error.read().decode("utf-8", "replace")[:300], "tool": name}
    except Exception as error:  # noqa: BLE001 — the chat answer must stay model-visible
        return {"ok": False, "error": str(error)[:200], "tool": name}
    if not isinstance(reply, dict) or "result" not in reply:
        message = (reply or {}).get("error", {}).get("message") if isinstance(reply, dict) else "bad MCP reply"
        return {"ok": False, "error": message or "bad MCP reply", "tool": name}
    content = (reply["result"].get("content") or [{}])[0].get("text") or "{}"
    try:
        payload = json.loads(content)
    except json.JSONDecodeError:
        payload = {"ok": False, "error": content[:300]}
    if not isinstance(payload, dict):
        payload = {"ok": True, "value": payload}
    payload.setdefault("tool", name)
    return payload
