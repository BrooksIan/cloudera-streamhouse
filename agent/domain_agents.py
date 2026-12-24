"""Domain ReAct sub-agents for the 5.10 city-ops parent.

The parent classifies and gates. Each child owns one tool set: camera,
mobility, transit, or emergency. Corridor tickets also ask the camera
child for JamCam stills ahead.
"""

from __future__ import annotations

from typing import Any

import city_skill
import mcp_tools
import ossie
import react_enrich

CAMERA_TOOLS = mcp_tools.react_tool_names([
    "lookup_camera",
    "lookup_disruption",
    "lookup_weather",
    "lookup_camera_history",
    "lookup_vision",
])
MOBILITY_TOOLS = ["lookup_dock", "lookup_transit", "lookup_weather"]
TRANSIT_TOOLS = ["lookup_transit", "lookup_journey", "lookup_weather"]
EMERGENCY_TOOLS = [
    "lookup_appliance",
    "lookup_incident",
    "lookup_disruption",
    "lookup_weather",
    "lookup_corridor_history",
]

_TOOL_CALLABLES = {
    "lookup_camera": ("fluss_tools", "lookup_camera"),
    "lookup_disruption": ("fluss_tools", "lookup_disruption"),
    "lookup_weather": ("fluss_tools", "lookup_weather"),
    "lookup_dock": ("fluss_tools", "lookup_dock"),
    "lookup_transit": ("fluss_tools", "lookup_transit"),
    "lookup_appliance": ("fluss_tools", "lookup_appliance"),
    "lookup_incident": ("fluss_tools", "lookup_incident"),
    "lookup_camera_history": ("history_tools", "lookup_camera_history"),
    "lookup_corridor_history": ("history_tools", "lookup_corridor_history"),
    "lookup_journey": ("journey_tools", "lookup_journey"),
    "lookup_vision": ("vision_tools", "lookup_vision"),
}

CAMERA_PROMPT = ossie.drafting_system_prompt(
    "You are the camera operations sub-agent. For camera-stale, "
    "camera-dead, infrastructure-fault, or replay-freshness: call "
    "lookup_camera with camera_id, lookup_disruption when disruption_id "
    "is set, lookup_weather for london, lookup_camera_history with "
    "camera_id, and city_camera_state with camera_id. For corridor-blocked "
    "or corridor-degraded: call lookup_vision with appliance_id so the "
    "parent can cite a JamCam still ahead and its capture age. Live camera "
    "state must stay on the current capture. Do not approve or reject. "
    "Copy action_id into the answer. Reply with JSON only: "
    '{"action_id":"...","recommendation":"...","tools":["lookup_camera"]}. '
    "Keep the recommendation under 30 words."
)
MOBILITY_PROMPT = ossie.drafting_system_prompt(
    "You are the mobility sub-agent. For dock-rebalance: call lookup_dock "
    "with dock_id, lookup_weather for london, and lookup_transit when "
    "line_id is set. Do not approve or reject. Copy action_id into the "
    "answer. Reply with JSON only: "
    '{"action_id":"...","recommendation":"...","tools":["lookup_dock"]}. '
    "Keep the recommendation under 30 words."
)
TRANSIT_PROMPT = ossie.drafting_system_prompt(
    "You are the transit sub-agent. For route-advisory: call lookup_transit "
    "with line_id, lookup_journey with line_id and action_id, and "
    "lookup_weather for london. Do not approve or reject. Copy action_id "
    "into the answer. Reply with JSON only: "
    '{"action_id":"...","recommendation":"...","tools":["lookup_transit"]}. '
    "Keep the recommendation under 30 words."
)
EMERGENCY_PROMPT = ossie.drafting_system_prompt(
    "You are the emergency sub-agent. For corridor-blocked or "
    "corridor-degraded: call lookup_appliance with appliance_id, "
    "lookup_incident with incident_id, lookup_disruption when "
    "disruption_id is set, lookup_weather for london, and "
    "lookup_corridor_history with appliance_id. Do not approve or reject. "
    "Copy action_id into the answer. Reply with JSON only: "
    '{"action_id":"...","recommendation":"...","tools":["lookup_appliance"]}. '
    "Keep the recommendation under 30 words."
)

USER_PROMPT = (
    "action_id: {action_id}\n"
    "camera_id: {camera_id}\n"
    "dock_id: {dock_id}\n"
    "line_id: {line_id}\n"
    "appliance_id: {appliance_id}\n"
    "incident_id: {incident_id}\n"
    "disruption_id: {disruption_id}\n"
    "kind: {kind}\n"
    "previous_kind: {previous_kind}\n"
    "previous_recommendation: {previous_recommendation}\n"
    "evidence: {evidence}\n"
    "recommendation: {recommendation}"
)

DOMAINS = {
    "camera": {
        "prompt": CAMERA_PROMPT,
        "tools": CAMERA_TOOLS,
        "mcp": True,
        "description": "Looks up JamCam state, yesterday, and corridor stills.",
    },
    "mobility": {
        "prompt": MOBILITY_PROMPT,
        "tools": MOBILITY_TOOLS,
        "mcp": False,
        "description": "Looks up dock occupancy and nearby transit.",
    },
    "transit": {
        "prompt": TRANSIT_PROMPT,
        "tools": TRANSIT_TOOLS,
        "mcp": False,
        "description": "Looks up line status and the Journey Planner advisory.",
    },
    "emergency": {
        "prompt": EMERGENCY_PROMPT,
        "tools": EMERGENCY_TOOLS,
        "mcp": False,
        "description": "Looks up the appliance, incident, and corridor history.",
    },
}


def _callable(name: str):
    module_name, attr = _TOOL_CALLABLES[name]
    module = __import__(module_name)
    return getattr(module, attr)


def build_domain_agent(name: str):
    """Build one ReAct child and register its tools in that child scope."""
    from flink_agents.api.agents.react_agent import ReActAgent
    from flink_agents.api.chat_message import ChatMessage, MessageRole
    from flink_agents.api.prompts.prompt import Prompt
    from flink_agents.api.resource import ResourceDescriptor, ResourceName, ResourceType
    from flink_agents.api.tools.tool import Tool

    spec = DOMAINS[name]
    skill_line = city_skill.skill_instructions(name)
    prompt = Prompt.from_messages(
        messages=[
            ChatMessage.of(MessageRole.SYSTEM, f"{spec['prompt']} {skill_line}"),
            ChatMessage.of(MessageRole.USER, USER_PROMPT),
        ],
    )
    skills = None
    skill_root = city_skill.skill_dir()
    if city_skill.skills_ready() or (
        skill_root / city_skill.SKILL_NAME / "SKILL.md"
    ).is_file():
        from flink_agents.api.skills import Skills
        skills = Skills.from_local_dir(str(skill_root))
    agent = ReActAgent(
        chat_model=ResourceDescriptor(
            clazz=ResourceName.ChatModel.OPENAI_COMPLETIONS_SETUP,
            connection="mistral_connection",
            model=react_enrich.chat_model_name(),
            tools=list(spec["tools"]),
        ),
        prompt=prompt,
        output_schema=react_enrich.ReactResult,
        skills=skills,
    )
    agent.add_resource(
        "mistral_connection",
        ResourceType.CHAT_MODEL_CONNECTION,
        react_enrich.chat_connection_descriptor(),
    )
    for tool_name in spec["tools"]:
        if tool_name in mcp_tools.MCP_READ_TOOLS:
            continue
        agent.add_resource(
            tool_name,
            ResourceType.TOOL,
            Tool.from_callable(_callable(tool_name)),
        )
    if spec["mcp"]:
        agent.add_resource(
            "city_mcp",
            ResourceType.MCP_SERVER,
            ResourceDescriptor(
                clazz=mcp_tools.READ_MCP_SERVER_CLAZZ,
                endpoint=mcp_tools.mcp_endpoint(),
            ),
        )
    return agent


def subagent_text(result: Any) -> str:
    """Normalize a durable sub-agent result to the child's answer text."""
    if result is None:
        return ""
    value = getattr(result, "result", result)
    if isinstance(value, (list, tuple)) and value:
        value = value[0]
    if hasattr(value, "model_dump"):
        value = value.model_dump()
    if isinstance(value, dict):
        return str(value.get("recommendation") or value.get("text") or "")
    return str(value or "")
