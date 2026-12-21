"""OpenAI-compatible ReAct planner for the keyless demo.

Flink Agents talks to this process through the built-in OpenAI chat
connection. The first turn always requests a Fluss camera lookup; the
second turn drafts a recommendation from the tool result. That keeps a
real tool-call trace when MISTRAL_API_KEY is unset.
"""

from __future__ import annotations

import json
import os
import re
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

PORT = int(os.environ.get("PORT", "8090"))
CAMERA_RE = re.compile(r"JamCams_[0-9.]+|[A-Za-z0-9_.:-]{3,}")


def _field(messages: list[dict], name: str) -> str:
    blob = json.dumps(messages)
    match = re.search(rf"{name}[\"']?\s*[:=]\s*[\"']?([A-Za-z0-9_.:-]+)", blob)
    if match:
        return match.group(1)
    for message in messages:
        content = message.get("content")
        if isinstance(content, str):
            try:
                payload = json.loads(content)
            except ValueError:
                payload = None
            if isinstance(payload, dict) and payload.get(name):
                return str(payload[name])
    return ""


def _camera_id(messages: list[dict]) -> str:
    found = _field(messages, "camera_id")
    if found:
        return found
    blob = json.dumps(messages)
    match = re.search(r"JamCams_[0-9.]+", blob)
    if match:
        return match.group(0)
    match = CAMERA_RE.search(blob)
    return match.group(0) if match else "unknown"


def _has_tool_result(messages: list[dict]) -> bool:
    return any(message.get("role") == "tool" for message in messages)


def _tool_payload(messages: list[dict]) -> str:
    for message in reversed(messages):
        if message.get("role") == "tool":
            content = message.get("content")
            return content if isinstance(content, str) else json.dumps(content)
    return "{}"


def plan(body: dict) -> dict:
    messages = body.get("messages") or []
    tools = body.get("tools") or []
    model = body.get("model") or "streamhouse-react-stub"
    if tools and not _has_tool_result(messages):
        camera_id = _camera_id(messages)
        tool_name = "lookup_camera"
        for tool in tools:
            function = tool.get("function") or tool
            name = function.get("name")
            if name == "lookup_camera":
                tool_name = name
                break
            if name:
                tool_name = name
        message = {
            "role": "assistant",
            "content": None,
            "tool_calls": [{
                "id": "call_lookup_camera",
                "type": "function",
                "function": {
                    "name": tool_name,
                    "arguments": json.dumps({"camera_id": camera_id}),
                },
            }],
        }
        finish = "tool_calls"
    else:
        lookup = _tool_payload(messages)
        original = ""
        for message in messages:
            content = message.get("content")
            if isinstance(content, str) and "recommendation:" in content:
                original = content.split("recommendation:", 1)[1].strip()
        recommendation = original or (
            "Fluss lookup confirms the camera current state; hold the "
            "freshness ticket at the HITL gate for operator review."
        )
        content = json.dumps({
            "action_id": _field(messages, "action_id") or "unknown",
            "recommendation": recommendation,
            "lookup": lookup[:500],
        })
        message = {"role": "assistant", "content": content}
        finish = "stop"
    return {
        "id": "chatcmpl-streamhouse-stub",
        "object": "chat.completion",
        "model": model,
        "choices": [{
            "index": 0,
            "message": message,
            "finish_reason": finish,
        }],
        "usage": {"prompt_tokens": 1, "completion_tokens": 1, "total_tokens": 2},
    }


class Handler(BaseHTTPRequestHandler):
    def log_message(self, fmt: str, *args) -> None:
        print("[react-stub] " + (fmt % args), flush=True)

    def _send(self, code: int, payload: dict) -> None:
        raw = json.dumps(payload).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

    def do_GET(self) -> None:  # noqa: N802
        if self.path in ("/health", "/v1/health"):
            self._send(200, {"ok": True})
            return
        self._send(404, {"error": "not found"})

    def do_POST(self) -> None:  # noqa: N802
        length = int(self.headers.get("Content-Length") or 0)
        raw = self.rfile.read(length) if length else b"{}"
        try:
            body = json.loads(raw.decode() or "{}")
        except ValueError:
            self._send(400, {"error": "invalid json"})
            return
        if self.path.rstrip("/").endswith("/chat/completions"):
            self._send(200, plan(body if isinstance(body, dict) else {}))
            return
        self._send(404, {"error": "not found"})


def main() -> None:
    server = ThreadingHTTPServer(("0.0.0.0", PORT), Handler)
    print(f"[react-stub] listening on {PORT}", flush=True)
    server.serve_forever()


if __name__ == "__main__":
    main()
