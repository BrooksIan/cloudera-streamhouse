"""Flink Agents ReAct enrichment for gated city-ops proposals.

When the Agents runtime is on, city_ops_agent.CityOpsAgent owns classify,
throttle, and the HITL gate. Domain ReAct sub-agents draft camera, mobility,
transit, and emergency tickets. Each draft stamps a compact Trace Log on
the ticket evidence: model, sub-agents, tools, vision label, and draft time.
detector.py stays the pure SLA functions.
Tools are Fluss point lookups, Iceberg history lookups, the TfL Journey
Planner, JamCam vision labels, and the read-only city MCP toolkit. Arrival
records stay informational and skip the graph.
"""

from __future__ import annotations

import json
import os
from typing import Any

import mcp_tools
import ossie

try:
    from pydantic import BaseModel
except ImportError:  # host unit tests stay stdlib-only
    class BaseModel:  # type: ignore[no-redef]
        pass

REACT_TIMEOUT_MS = int(os.environ.get("REACT_TIMEOUT_MS", "180000"))
CAMERA_REACT_TOOLS = ["lookup_camera", "lookup_disruption", "lookup_weather"]
DOMAIN_REACT_TOOLS = [
    "lookup_dock",
    "lookup_transit",
    "lookup_appliance",
    "lookup_incident",
]
HISTORY_REACT_TOOLS = ["lookup_camera_history", "lookup_corridor_history"]
JOURNEY_REACT_TOOLS = ["lookup_journey"]
VISION_REACT_TOOLS = ["lookup_vision"]
FLUSS_REACT_TOOLS = (
    CAMERA_REACT_TOOLS + DOMAIN_REACT_TOOLS + HISTORY_REACT_TOOLS
    + JOURNEY_REACT_TOOLS + VISION_REACT_TOOLS
)
CAMERA_REACT_ALL_TOOLS = mcp_tools.react_tool_names(
    CAMERA_REACT_TOOLS + ["lookup_camera_history"]
)
REACT_ALL_TOOLS = mcp_tools.react_tool_names(FLUSS_REACT_TOOLS)
REACT_KINDS = frozenset({
    "camera-stale",
    "camera-dead",
    "infrastructure-fault",
    "dock-rebalance",
    "route-advisory",
    "corridor-blocked",
    "corridor-degraded",
    "replay-freshness",
})
SKIP_REACT_KINDS = frozenset({"arrival-confirmed"})


class ReactResult(BaseModel):
    action_id: str = ""
    recommendation: str = ""
    tools: list[str] = []


def agents_enabled() -> bool:
    if os.environ.get("FLUSS_SINK", "") != "1":
        return False
    runtime = (os.environ.get("AGENT_RUNTIME") or "agents").strip().lower()
    if runtime in ("framework", "off", "0", "false"):
        return False
    try:
        import flink_agents  # noqa: F401
    except ImportError:
        return False
    return True


def _evidence_dict(evidence_raw: str | None) -> dict:
    try:
        evidence = json.loads(evidence_raw or "{}")
    except (TypeError, ValueError):
        return {}
    return evidence if isinstance(evidence, dict) else {}


def first_disruption_id(evidence_raw: str | None) -> str:
    evidence = _evidence_dict(evidence_raw)
    direct = str(evidence.get("disruption_id") or "")
    if direct:
        return direct
    hits = ((evidence.get("correlation") or {}).get("disruptions") or [])
    if not hits or not isinstance(hits[0], dict):
        return ""
    return str(hits[0].get("disruption_id") or "")


def first_line_id(entity_id: str | None, evidence_raw: str | None) -> str:
    evidence = _evidence_dict(evidence_raw)
    line_id = str(evidence.get("line") or evidence.get("line_id") or "")
    if line_id:
        return line_id
    hits = ((evidence.get("correlation") or {}).get("disrupted_lines") or [])
    if hits and isinstance(hits[0], dict):
        correlated = str(hits[0].get("line_id") or "")
        if correlated:
            return correlated
    entity = str(entity_id or "")
    if entity.startswith("line:"):
        return entity.split(":", 1)[1]
    return ""


def tools_for_kind(kind: str | None) -> list[str]:
    name = str(kind or "")
    if name == "dock-rebalance":
        return ["lookup_dock", "lookup_transit", "lookup_weather"]
    if name == "route-advisory":
        return ["lookup_transit", "lookup_journey", "lookup_weather"]
    if name in ("corridor-blocked", "corridor-degraded"):
        return [
            "lookup_appliance", "lookup_incident", "lookup_disruption",
            "lookup_weather", "lookup_corridor_history", "lookup_vision",
        ]
    if name == "replay-freshness":
        return ["lookup_camera", "lookup_camera_history", "lookup_weather"]
    return list(CAMERA_REACT_TOOLS) + ["lookup_camera_history"]


def should_react(kind: str | None) -> bool:
    return str(kind or "") in REACT_KINDS


def action_from_row(row) -> dict:
    evidence = row[4]
    entity_id = row[1]
    kind = row[3]
    payload = _evidence_dict(evidence)
    return {
        "action_id": row[0],
        "camera_id": entity_id,
        "common_name": row[2],
        "kind": kind,
        "evidence": evidence,
        "recommendation": row[5],
        "status": row[6],
        "updated_ts": row[7],
        "disruption_id": first_disruption_id(evidence),
        "dock_id": entity_id if kind == "dock-rebalance" else str(payload.get("dock_id") or ""),
        "line_id": first_line_id(entity_id, evidence),
        "appliance_id": entity_id if (
            str(kind or "").startswith("corridor-") or kind == "arrival-confirmed"
        ) else "",
        "incident_id": str(payload.get("incident_id") or ""),
    }


def normalize_react(value: Any) -> dict:
    if hasattr(value, "model_dump"):
        value = value.model_dump()
    elif hasattr(value, "as_dict"):
        value = value.as_dict()
    if isinstance(value, str):
        try:
            value = json.loads(value)
        except ValueError:
            value = {"recommendation": value}
    if not isinstance(value, dict):
        value = {"recommendation": str(value)}
    tools = value.get("tools") or []
    if isinstance(tools, str):
        tools = [part.strip() for part in tools.split(",") if part.strip()]
    if not isinstance(tools, list):
        tools = []
    return {
        "action_id": str(value.get("action_id") or ""),
        "recommendation": str(value.get("recommendation") or value.get("text") or ""),
        "tools": [str(name) for name in tools if name],
    }


def merge_recommendation(action: dict, react: dict | None) -> dict:
    merged = dict(action)
    try:
        evidence = json.loads(action.get("evidence") or "{}")
        if not isinstance(evidence, dict):
            evidence = {"detail": action.get("evidence")}
    except (TypeError, ValueError):
        evidence = {"detail": action.get("evidence")}
    if react and react.get("recommendation"):
        tools = list(react.get("tools") or []) or tools_for_kind(action.get("kind"))
        evidence["react"] = {
            "runtime": "flink-agents",
            "tool": tools[0],
            "tools": tools,
            "camera_id": action.get("camera_id"),
            "disruption_id": action.get("disruption_id") or first_disruption_id(
                action.get("evidence")
            ),
        }
        subagents = [str(name) for name in (react.get("subagents") or []) if name]
        if subagents:
            evidence["react"]["subagents"] = subagents
        evidence["trace"] = compact_trace(action, react, evidence)
    recommendation = (react or {}).get("recommendation") or action.get("recommendation")
    merged["evidence"] = json.dumps(evidence)
    merged["recommendation"] = recommendation
    merged["status"] = action.get("status") or "PENDING_APPROVAL"
    return merged


def compact_trace(action: dict, react: dict, evidence: dict) -> dict:
    """Card-sized Trace Log: model, sub-agents, tools, vision label, draft time."""
    tools = list(react.get("tools") or []) or tools_for_kind(action.get("kind"))
    trace: dict = {
        "model": chat_model_name(),
        "tools": [str(name) for name in tools if name],
    }
    subagents = [str(name) for name in (react.get("subagents") or []) if name]
    if subagents:
        trace["subagents"] = subagents
    vision = evidence.get("vision")
    if isinstance(vision, dict):
        label = vision.get("label")
        if isinstance(label, str) and label.strip():
            trace["vision"] = label.strip()[:32]
        elif vision.get("visually_blind"):
            trace["vision"] = "blind"
    elapsed = react.get("elapsed_ms")
    if isinstance(elapsed, (int, float)) and elapsed >= 0:
        trace["elapsed_ms"] = int(elapsed)
    risk = react.get("risk")
    if isinstance(risk, str) and risk.strip():
        trace["risk"] = risk.strip()[:16]
    similar = react.get("similar")
    if isinstance(similar, str) and similar.strip():
        trace["similar"] = similar.strip()[:40]
    return trace


def chat_connection_descriptor():
    from flink_agents.api.resource import ResourceDescriptor, ResourceName

    key = (os.environ.get("MISTRAL_API_KEY") or "").strip()
    if key:
        base = (os.environ.get("MISTRAL_BASE_URL") or
                "https://api.mistral.cloudera-applied-ai.com").rstrip("/")
        if not base.endswith("/v1"):
            base = f"{base}/v1"
        return ResourceDescriptor(
            clazz=ResourceName.ChatModel.OPENAI_COMPLETIONS_CONNECTION,
            api_key=key,
            api_base_url=base,
            timeout=30.0,
        )
    stub = (os.environ.get("REACT_STUB_URL") or "http://react-stub:8090/v1").rstrip("/")
    return ResourceDescriptor(
        clazz=ResourceName.ChatModel.OPENAI_COMPLETIONS_CONNECTION,
        api_key="streamhouse-stub",
        api_base_url=stub,
        timeout=15.0,
    )


def chat_model_name() -> str:
    if (os.environ.get("MISTRAL_API_KEY") or "").strip():
        return "mistral-small-latest"
    return "streamhouse-react-stub"


def build_react_agent():
    from flink_agents.api.agents.react_agent import ReActAgent
    from flink_agents.api.chat_message import ChatMessage, MessageRole
    from flink_agents.api.prompts.prompt import Prompt
    from flink_agents.api.resource import ResourceDescriptor, ResourceName

    prompt = Prompt.from_messages(
        messages=[
            ChatMessage.of(
                MessageRole.SYSTEM,
                ossie.drafting_system_prompt(
                    "You are a city operations agent. Use the ticket kind to "
                    "choose lookups. For camera-stale, camera-dead, or "
                    "infrastructure-fault: call lookup_camera with camera_id, "
                    "lookup_disruption when disruption_id is set, lookup_weather "
                    "for london, lookup_camera_history with camera_id so the "
                    "draft can cite yesterday, and city_camera_state with "
                    "camera_id. For replay-freshness: call lookup_camera for "
                    "the live PK row, lookup_camera_history for yesterday, and "
                    "lookup_weather. Live camera state must stay on the current "
                    "capture. For dock-rebalance: call lookup_dock with dock_id and "
                    "lookup_weather, and lookup_transit when line_id is set. "
                    "For route-advisory: call lookup_transit "
                    "with line_id, lookup_journey with line_id and action_id "
                    "for the live TfL re-route, and lookup_weather. "
                    "For corridor-blocked or "
                    "corridor-degraded: call lookup_appliance with appliance_id, "
                    "lookup_incident with incident_id, lookup_disruption when "
                    "disruption_id is set, lookup_weather, "
                    "lookup_corridor_history with appliance_id, and "
                    "lookup_vision with appliance_id so the draft can cite a "
                    "JamCam still label and capture age. Do not approve "
                    "or reject any action. Copy action_id into the answer. "
                    "Reply with JSON only: "
                    '{"action_id":"...","recommendation":"...","tools":["lookup_camera"]}. '
                    "Keep the recommendation under 30 words and leave the HITL "
                    "gate in place."
                ),
            ),
            ChatMessage.of(
                MessageRole.USER,
                "action_id: {action_id}\n"
                "camera_id: {camera_id}\n"
                "dock_id: {dock_id}\n"
                "line_id: {line_id}\n"
                "appliance_id: {appliance_id}\n"
                "incident_id: {incident_id}\n"
                "disruption_id: {disruption_id}\n"
                "kind: {kind}\n"
                "evidence: {evidence}\n"
                "recommendation: {recommendation}",
            ),
        ],
    )
    return ReActAgent(
        chat_model=ResourceDescriptor(
            clazz=ResourceName.ChatModel.OPENAI_COMPLETIONS_SETUP,
            connection="mistral_connection",
            model=chat_model_name(),
            tools=list(REACT_ALL_TOOLS),
        ),
        prompt=prompt,
        output_schema=ReactResult,
    )


def configure_action_state_store(agents_env) -> None:
    """Kafka Action State Store so a restart reuses saved tool outcomes."""
    from flink_agents.api.core_options import AgentConfigOptions

    backend = (os.environ.get("ACTION_STATE_STORE_BACKEND") or "kafka").strip().lower()
    if backend in ("", "off", "none", "0", "false"):
        return
    config = agents_env.get_config()
    config.set(AgentConfigOptions.ACTION_STATE_STORE_BACKEND, backend)
    if backend == "kafka":
        brokers = (
            os.environ.get("KAFKA_ACTION_STATE_BROKERS")
            or os.environ.get("KAFKA_BROKERS")
            or "kafka:9092"
        )
        topic = (
            os.environ.get("KAFKA_ACTION_STATE_TOPIC")
            or "streamhouse-agent-action-state"
        )
        config.set(AgentConfigOptions.KAFKA_BOOTSTRAP_SERVERS, brokers)
        config.set(AgentConfigOptions.KAFKA_ACTION_STATE_TOPIC, topic)
        config.set(AgentConfigOptions.KAFKA_ACTION_STATE_TOPIC_NUM_PARTITIONS, 1)
        return
    if backend == "fluss":
        config.set(
            AgentConfigOptions.FLUSS_BOOTSTRAP_SERVERS,
            os.environ.get("FLUSS_BOOTSTRAP_SERVERS") or "fluss-coordinator:9123",
        )
        config.set(
            AgentConfigOptions.FLUSS_ACTION_STATE_DATABASE,
            os.environ.get("FLUSS_ACTION_STATE_DATABASE") or "flink_agents",
        )
        config.set(
            AgentConfigOptions.FLUSS_ACTION_STATE_TABLE,
            os.environ.get("FLUSS_ACTION_STATE_TABLE")
            or "streamhouse_agent_action_state",
        )


def register_react_resources(agents_env) -> None:
    from flink_agents.api.core_options import AgentExecutionOptions
    from flink_agents.api.resource import ResourceDescriptor, ResourceType
    from flink_agents.api.tools.tool import Tool

    import fluss_tools
    import history_tools
    import journey_tools
    import vision_tools

    agents_env.get_config().set(AgentExecutionOptions.NUM_ASYNC_THREADS, 4)
    configure_action_state_store(agents_env)
    agents_env.add_resource(
        "mistral_connection",
        ResourceType.CHAT_MODEL_CONNECTION,
        chat_connection_descriptor(),
    ).add_resource(
        "lookup_camera",
        ResourceType.TOOL,
        Tool.from_callable(fluss_tools.lookup_camera),
    ).add_resource(
        "lookup_disruption",
        ResourceType.TOOL,
        Tool.from_callable(fluss_tools.lookup_disruption),
    ).add_resource(
        "lookup_weather",
        ResourceType.TOOL,
        Tool.from_callable(fluss_tools.lookup_weather),
    ).add_resource(
        "lookup_dock",
        ResourceType.TOOL,
        Tool.from_callable(fluss_tools.lookup_dock),
    ).add_resource(
        "lookup_transit",
        ResourceType.TOOL,
        Tool.from_callable(fluss_tools.lookup_transit),
    ).add_resource(
        "lookup_appliance",
        ResourceType.TOOL,
        Tool.from_callable(fluss_tools.lookup_appliance),
    ).add_resource(
        "lookup_incident",
        ResourceType.TOOL,
        Tool.from_callable(fluss_tools.lookup_incident),
    ).add_resource(
        "lookup_camera_history",
        ResourceType.TOOL,
        Tool.from_callable(history_tools.lookup_camera_history),
    ).add_resource(
        "lookup_corridor_history",
        ResourceType.TOOL,
        Tool.from_callable(history_tools.lookup_corridor_history),
    ).add_resource(
        "lookup_journey",
        ResourceType.TOOL,
        Tool.from_callable(journey_tools.lookup_journey),
    ).add_resource(
        "lookup_vision",
        ResourceType.TOOL,
        Tool.from_callable(vision_tools.lookup_vision),
    ).add_resource(
        "city_mcp",
        ResourceType.MCP_SERVER,
        ResourceDescriptor(
            clazz=mcp_tools.READ_MCP_SERVER_CLAZZ,
            endpoint=mcp_tools.mcp_endpoint(),
        ),
    )
