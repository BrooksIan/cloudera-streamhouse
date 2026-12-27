"""OpenAI-compatible ReAct planner for the keyless demo.

Flink Agents talks to this process through the built-in OpenAI chat
connection. The planner walks the lookups that match the ticket kind,
then drafts a recommendation from the tool results. Write tools stay off
the loop. That keeps a real tool-call trace when MISTRAL_API_KEY is unset.
"""

from __future__ import annotations

import json
import os
import re
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import audit_memory
import risk_score

PORT = int(os.environ.get("PORT", "8090"))
CAMERA_RE = re.compile(r"JamCams_[0-9.]+|[A-Za-z0-9_.:-]{3,}")
TOOL_ORDER = (
    "lookup_camera",
    "lookup_disruption",
    "lookup_weather",
    "city_camera_state",
    "lookup_camera_history",
    "city_road_watch",
    "city_fleet_freshness",
    "agent_pending_actions",
    "agent_audit_tail",
)
KIND_TOOL_ORDER = {
    "dock-rebalance": ("lookup_dock", "lookup_transit", "lookup_weather"),
    "route-advisory": ("lookup_transit", "lookup_journey", "lookup_weather"),
    "corridor-blocked": (
        "lookup_appliance", "lookup_incident", "lookup_disruption",
        "lookup_weather", "lookup_corridor_history", "lookup_vision",
    ),
    "corridor-degraded": (
        "lookup_appliance", "lookup_incident", "lookup_disruption",
        "lookup_weather", "lookup_corridor_history", "lookup_vision",
    ),
    "replay-freshness": (
        "lookup_camera", "lookup_camera_history", "lookup_weather",
    ),
}
BLOCKED_TOOLS = frozenset({
    "agent_decide",
    "city_camera_replay",
    "load_skill",
    "bash",
})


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


def _kind(messages: list[dict]) -> str:
    return _field(messages, "kind")


def _prompt_line(messages: list[dict], name: str) -> str:
    """Read one `name: value` line from the city-ops user prompt.

    Match the field at the start of a line so `previous_recommendation`
    cannot be mistaken for `recommendation`. The chat model may prepend
    the unformatted prompt template, so keep the last match.
    """
    prefix = f"{name}:"
    found = ""
    for message in messages:
        content = message.get("content")
        if not isinstance(content, str):
            continue
        for line in content.splitlines():
            if line.startswith(prefix):
                found = line[len(prefix):].strip()
    return found


def _evidence(messages: list[dict]) -> dict:
    raw = _prompt_line(messages, "evidence")
    if not raw:
        blob = "\n".join(
            str(message.get("content") or "")
            for message in messages
            if isinstance(message.get("content"), str)
        )
        marker = "evidence:"
        if marker not in blob:
            return {}
        raw = blob.split(marker, 1)[1].strip()
        raw = raw.split("\nrecommendation:", 1)[0].strip()
    try:
        payload = json.loads(raw)
    except ValueError:
        return {}
    return payload if isinstance(payload, dict) else {}


def _line_id(messages: list[dict]) -> str:
    found = _field(messages, "line_id")
    if found:
        return found
    evidence = _evidence(messages)
    line_id = str(evidence.get("line") or evidence.get("line_id") or "")
    if line_id:
        return line_id
    camera_id = _field(messages, "camera_id")
    if camera_id.startswith("line:"):
        return camera_id.split(":", 1)[1]
    return ""


def _dock_id(messages: list[dict]) -> str:
    return _field(messages, "dock_id") or (
        _camera_id(messages) if _kind(messages) == "dock-rebalance" else ""
    )


def _appliance_id(messages: list[dict]) -> str:
    found = _field(messages, "appliance_id")
    if found:
        return found
    kind = _kind(messages)
    if kind.startswith("corridor-") or kind == "arrival-confirmed":
        return _camera_id(messages)
    return ""


def _seen_before(messages: list[dict]) -> bool:
    evidence = _evidence(messages)
    memory = evidence.get("memory") if isinstance(evidence.get("memory"), dict) else {}
    if memory.get("seen_before"):
        return True
    previous = _prompt_line(messages, "previous_kind")
    return bool(previous)


def _tool_order(messages: list[dict]) -> tuple[str, ...]:
    return KIND_TOOL_ORDER.get(_kind(messages), TOOL_ORDER)


def _available_tools(tools: list[dict]) -> list[str]:
    names = []
    for tool in tools:
        function = tool.get("function") or tool
        name = function.get("name")
        if name and str(name) not in BLOCKED_TOOLS:
            names.append(str(name))
    return names


def _called_tools(messages: list[dict]) -> list[str]:
    names = []
    for message in messages:
        if message.get("role") != "assistant":
            continue
        for call in message.get("tool_calls") or []:
            function = call.get("function") or call
            name = function.get("name")
            if name:
                names.append(str(name))
    return names


def _tool_payloads(messages: list[dict]) -> list[str]:
    payloads = []
    for message in messages:
        if message.get("role") != "tool":
            continue
        content = message.get("content")
        payloads.append(content if isinstance(content, str) else json.dumps(content))
    return payloads


def _next_tool(messages: list[dict], available: list[str]) -> str | None:
    called = set(_called_tools(messages))
    disruption_id = _field(messages, "disruption_id")
    line_id = _line_id(messages)
    incident_id = _field(messages, "incident_id")
    dock_id = _dock_id(messages)
    appliance_id = _appliance_id(messages)
    for name in _tool_order(messages):
        if available and name not in available:
            continue
        if name in called:
            continue
        if name == "lookup_disruption" and not disruption_id:
            continue
        if name in ("lookup_transit", "lookup_journey") and not line_id:
            continue
        if name == "lookup_incident" and not incident_id:
            continue
        if name == "lookup_dock" and not dock_id:
            continue
        if name == "lookup_appliance" and not appliance_id:
            continue
        if name == "lookup_corridor_history" and not appliance_id:
            continue
        if name == "lookup_vision" and not appliance_id and not _camera_id(messages).startswith("JamCams_"):
            continue
        if name == "agent_audit_tail" and not _seen_before(messages):
            continue
        return name
    if not called and available:
        return available[0]
    return None


def _tool_args(name: str, messages: list[dict]) -> dict:
    if name == "lookup_disruption":
        return {"disruption_id": _field(messages, "disruption_id") or "unknown"}
    if name == "lookup_weather":
        return {"location": "london"}
    if name == "lookup_dock":
        return {"dock_id": _dock_id(messages) or "unknown"}
    if name == "lookup_transit":
        return {"line_id": _line_id(messages) or "unknown"}
    if name == "lookup_journey":
        evidence = _evidence(messages)
        return {
            "line_id": _line_id(messages) or "unknown",
            "action_id": _field(messages, "action_id") or "",
            "line_name": str(evidence.get("line_name") or _field(messages, "line_name") or ""),
            "status": str(evidence.get("status") or ""),
            "reason": str(evidence.get("reason") or ""),
        }
    if name == "lookup_appliance":
        return {"appliance_id": _appliance_id(messages) or "unknown"}
    if name == "lookup_incident":
        return {"incident_id": _field(messages, "incident_id") or "unknown"}
    if name in ("city_road_watch", "city_fleet_freshness", "agent_pending_actions"):
        return {}
    if name == "city_corridor_history":
        return {}
    if name == "lookup_camera_history":
        return {"camera_id": _camera_id(messages)}
    if name == "lookup_corridor_history":
        return {"appliance_id": _appliance_id(messages)}
    if name == "lookup_vision":
        camera_id = _camera_id(messages)
        return {
            "camera_id": camera_id if str(camera_id).startswith("JamCams_") else "",
            "appliance_id": _appliance_id(messages) or "",
        }
    if name == "city_camera_history":
        return {"camera_id": _camera_id(messages)}
    if name == "agent_audit_tail":
        return {"n": 5}
    return {"camera_id": _camera_id(messages)}


def plan(body: dict) -> dict:
    messages = body.get("messages") or []
    tools = body.get("tools") or []
    model = body.get("model") or "streamhouse-react-stub"
    available = _available_tools(tools)
    next_tool = None if tools and not available else (
        _next_tool(messages, available) if tools else None
    )
    if next_tool:
        message = {
            "role": "assistant",
            "content": None,
            "tool_calls": [{
                "id": f"call_{next_tool}",
                "type": "function",
                "function": {
                    "name": next_tool,
                    "arguments": json.dumps(_tool_args(next_tool, messages)),
                },
            }],
        }
        finish = "tool_calls"
    else:
        lookups = _tool_payloads(messages)
        original = _prompt_line(messages, "recommendation")
        recommendation = original or (
            "Fluss lookup confirms the current state; hold the ticket "
            "at the HITL gate for operator review."
        )
        called = _called_tools(messages)
        for index, payload in enumerate(lookups):
            try:
                data = json.loads(payload)
            except ValueError:
                continue
            tool_name = called[index] if index < len(called) else ""
            if (
                isinstance(data, dict)
                and tool_name in ("lookup_camera_history", "lookup_corridor_history")
                and data.get("source") == "iceberg"
                and data.get("ok")
                and data.get("headline")
                and str(data["headline"]) not in recommendation
            ):
                recommendation = f"{recommendation} Yesterday: {data['headline']}"
                break
            if (
                isinstance(data, dict)
                and data.get("ok")
                and data.get("recommendation")
                and data.get("planner")
            ):
                recommendation = str(data["recommendation"])
                break
            if (
                isinstance(data, dict)
                and data.get("label") in ("clear", "queued", "blocked", "unreadable")
                and data.get("capture_age_ms") is not None
                and str(data["label"]) not in recommendation
            ):
                age_s = int(data["capture_age_ms"]) // 1000
                recommendation = (
                    f"{recommendation} Vision {data['label']} "
                    f"({age_s}s old)."
                )
                break
        used = _called_tools(messages) or (
            [_tool_order(messages)[0]] if lookups else []
        )
        content = json.dumps({
            "action_id": _field(messages, "action_id") or "unknown",
            "recommendation": recommendation,
            "tools": used,
            "lookup": (lookups[-1] if lookups else "{}")[:500],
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


def _usage() -> dict:
    return {
        "input_tokens": 1,
        "input_tokens_details": {"cache_write_tokens": 0, "cached_tokens": 0},
        "output_tokens": 1,
        "output_tokens_details": {"reasoning_tokens": 0},
        "total_tokens": 2,
    }


def embed(body: dict) -> dict:
    raw = body.get("input")
    if isinstance(raw, list):
        texts = [str(item) for item in raw]
    else:
        texts = [str(raw or "")]
    model = body.get("model") or "streamhouse-react-stub"
    return {
        "object": "list",
        "model": model,
        "data": [
            {
                "object": "embedding",
                "index": index,
                "embedding": audit_memory.embed_text(text),
            }
            for index, text in enumerate(texts)
        ],
        "usage": {"prompt_tokens": 1, "total_tokens": 1},
    }


def decide(body: dict) -> dict:
    text = body.get("input")
    if not isinstance(text, str):
        text = json.dumps(text or "")
    scored = risk_score.score_from_text(text)
    index = risk_score.LEVELS.index(scored["label"])
    probabilities = []
    for level, label in enumerate(risk_score.LEVELS):
        probabilities.append({
            "label": str(level),
            "value": level,
            "probability": 0.8 if level == index else 0.1,
        })
    answers = []
    for question in body.get("questions") or []:
        name = question.get("name") if isinstance(question, dict) else None
        qtype = (question.get("type") if isinstance(question, dict) else None) or "score"
        if qtype == "score":
            answers.append({
                "type": "score",
                "name": name,
                "score": float(index),
                "confidence": 0.8,
                "probabilities": probabilities,
            })
        elif qtype == "predicate":
            answers.append({
                "type": "predicate",
                "name": name,
                "probability": 0.2 if scored["label"] == "low" else 0.8,
            })
        else:
            answers.append({
                "type": "refusal",
                "name": name,
                "reason": "stub scores risk only",
            })
    return {
        "model": body.get("model") or "streamhouse-react-stub",
        "answers": answers,
        "usage": _usage(),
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
        payload = body if isinstance(body, dict) else {}
        path = self.path.rstrip("/")
        if path.endswith("/chat/completions"):
            self._send(200, plan(payload))
            return
        if path.endswith("/embeddings"):
            self._send(200, embed(payload))
            return
        if path.endswith("/decisions"):
            self._send(200, decide(payload))
            return
        self._send(404, {"error": "not found"})


def main() -> None:
    server = ThreadingHTTPServer(("0.0.0.0", PORT), Handler)
    print(f"[react-stub] listening on {PORT}", flush=True)
    server.serve_forever()


if __name__ == "__main__":
    main()
