"""Flink Agents ReAct enrichment for camera breach proposals.

The detector still classifies and throttles. When the Agents runtime is on,
each emitted camera action is keyed into a built-in ReActAgent whose tools
are Fluss point lookups plus the read-only city MCP toolkit. The join writes the drafted recommendation back
onto the same PENDING_APPROVAL record; a timer falls back to the detector
text if the ReAct turn does not return.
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

REACT_TIMEOUT_MS = int(os.environ.get("REACT_TIMEOUT_MS", "90000"))
CAMERA_REACT_TOOLS = ["lookup_camera", "lookup_disruption", "lookup_weather"]
CAMERA_REACT_ALL_TOOLS = mcp_tools.react_tool_names(CAMERA_REACT_TOOLS)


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


def first_disruption_id(evidence_raw: str | None) -> str:
    try:
        evidence = json.loads(evidence_raw or "{}")
    except (TypeError, ValueError):
        return ""
    if not isinstance(evidence, dict):
        return ""
    hits = ((evidence.get("correlation") or {}).get("disruptions") or [])
    if not hits or not isinstance(hits[0], dict):
        return ""
    return str(hits[0].get("disruption_id") or "")


def action_from_row(row) -> dict:
    evidence = row[4]
    return {
        "action_id": row[0],
        "camera_id": row[1],
        "common_name": row[2],
        "kind": row[3],
        "evidence": evidence,
        "recommendation": row[5],
        "status": row[6],
        "updated_ts": row[7],
        "disruption_id": first_disruption_id(evidence),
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
        tools = list(react.get("tools") or []) or list(CAMERA_REACT_TOOLS)
        evidence["react"] = {
            "runtime": "flink-agents",
            "tool": tools[0],
            "tools": tools,
            "camera_id": action.get("camera_id"),
            "disruption_id": action.get("disruption_id") or first_disruption_id(
                action.get("evidence")
            ),
        }
    recommendation = (react or {}).get("recommendation") or action.get("recommendation")
    merged["evidence"] = json.dumps(evidence)
    merged["recommendation"] = recommendation
    merged["status"] = "PENDING_APPROVAL"
    return merged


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
                    "You are a city traffic-operations agent. Call lookup_camera "
                    "with the camera_id before recommending. If disruption_id is "
                    "set, call lookup_disruption with that id. Call lookup_weather "
                    "for london. Call city_camera_state with the same camera_id "
                    "so the draft cites the governed MCP freshness stamp. Do not "
                    "approve or reject any action. Copy action_id into the answer. "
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
            tools=list(CAMERA_REACT_ALL_TOOLS),
        ),
        prompt=prompt,
        output_schema=ReactResult,
    )


def register_react_resources(agents_env) -> None:
    from flink_agents.api.core_options import AgentExecutionOptions
    from flink_agents.api.resource import ResourceDescriptor, ResourceType
    from flink_agents.api.tools.tool import Tool

    import fluss_tools

    agents_env.get_config().set(AgentExecutionOptions.NUM_ASYNC_THREADS, 4)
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
        "city_mcp",
        ResourceType.MCP_SERVER,
        ResourceDescriptor(
            clazz=mcp_tools.READ_MCP_SERVER_CLAZZ,
            endpoint=mcp_tools.mcp_endpoint(),
        ),
    )
