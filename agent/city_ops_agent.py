"""City-ops Flink Agent: classify → draft → gate, keyed by entity.

Camera observations enter this agent. Classify and throttle use detector.py
and short-term memory. ReAct runs only for gated kinds. The output stays
PENDING_APPROVAL; the executor is still the only EXECUTED writer.
"""

from __future__ import annotations

import json
from typing import Any, cast

from flink_agents.api.agents.agent import Agent
from flink_agents.api.chat_message import ChatMessage, MessageRole
from flink_agents.api.decorators import action, chat_model_setup, prompt
from flink_agents.api.events.chat_event import ChatRequestEvent, ChatResponseEvent
from flink_agents.api.events.event import Event, InputEvent, OutputEvent
from flink_agents.api.events.event_type import EventType
from flink_agents.api.prompts.prompt import Prompt
from flink_agents.api.resource import ResourceDescriptor, ResourceName, ResourceType
from flink_agents.api.runner_context import RunnerContext

import city_ops
import ossie
import react_enrich

SYSTEM_PROMPT = ossie.drafting_system_prompt(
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
    "JamCam still label and capture age. If previous_kind is set, "
    "this key already had a ticket: keep the new draft consistent "
    "with that last recommendation unless the live lookup changed. "
    "Do not approve or reject any action. Copy action_id into the answer. "
    "Reply with JSON only: "
    '{"action_id":"...","recommendation":"...","tools":["lookup_camera"]}. '
    "Keep the recommendation under 30 words and leave the HITL "
    "gate in place."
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


def _read_memory(ctx: RunnerContext) -> dict[str, Any]:
    memory = ctx.short_term_memory
    return city_ops.memory_snapshot({
        "throttle_kind": memory.get("throttle_kind"),
        "throttle_emit_ms": memory.get("throttle_emit_ms"),
        "last_kind": memory.get("last_kind"),
        "last_recommendation": memory.get("last_recommendation"),
        "last_action_id": memory.get("last_action_id"),
    })


def _write_memory(ctx: RunnerContext, memory: dict[str, Any]) -> None:
    snapshot = city_ops.memory_snapshot(memory)
    store = ctx.short_term_memory
    store.set("throttle_kind", snapshot["throttle_kind"])
    store.set("throttle_emit_ms", snapshot["throttle_emit_ms"])
    store.set("last_kind", snapshot["last_kind"])
    store.set("last_recommendation", snapshot["last_recommendation"])
    store.set("last_action_id", snapshot["last_action_id"])


def _store_proposal(ctx: RunnerContext, action: dict[str, Any]) -> None:
    ctx.sensory_memory.set("action_json", json.dumps({
        "action_id": str(action.get("action_id") or ""),
        "camera_id": str(action.get("camera_id") or ""),
        "common_name": str(action.get("common_name") or ""),
        "kind": str(action.get("kind") or ""),
        "evidence": str(action.get("evidence") or "{}"),
        "recommendation": str(action.get("recommendation") or ""),
        "status": str(action.get("status") or "PENDING_APPROVAL"),
        "updated_ts": str(action.get("updated_ts") or ""),
    }))


def _load_proposal(ctx: RunnerContext) -> dict[str, Any]:
    raw = ctx.sensory_memory.get("action_json") or "{}"
    try:
        payload = json.loads(raw)
    except (TypeError, ValueError):
        payload = {}
    if not isinstance(payload, dict):
        payload = {}
    payload["status"] = str(payload.get("status") or "PENDING_APPROVAL")
    return payload


class CityOpsAgent(Agent):
    """One Agents path from camera observation, or a gated proposal, to the HITL ticket."""

    @prompt
    @staticmethod
    def city_ops_prompt() -> Prompt:
        return Prompt.from_messages(
            messages=[
                ChatMessage.of(MessageRole.SYSTEM, SYSTEM_PROMPT),
                ChatMessage.of(MessageRole.USER, USER_PROMPT),
            ],
        )

    @chat_model_setup
    @staticmethod
    def city_ops_model() -> ResourceDescriptor:
        return ResourceDescriptor(
            clazz=ResourceName.ChatModel.OPENAI_COMPLETIONS_SETUP,
            connection="mistral_connection",
            model=react_enrich.chat_model_name(),
            prompt="city_ops_prompt",
            tools=list(react_enrich.REACT_ALL_TOOLS),
        )

    @action(EventType.InputEvent)
    @staticmethod
    def classify(event: Event, ctx: RunnerContext) -> None:
        incoming = cast("InputEvent", event).input
        record = incoming if isinstance(incoming, dict) else {}
        memory = _read_memory(ctx)
        if record.get("record") == "observation":
            action, memory = city_ops.classify_camera_observation(
                record, city_ops.city_context(), memory
            )
            _write_memory(ctx, memory)
            if action is None:
                return
        else:
            action = city_ops.stamp_memory(city_ops.proposal_record(record), memory)
            action.pop("record", None)
        _store_proposal(ctx, action)
        if react_enrich.should_react(action.get("kind")):
            ctx.send_event(Event(type=city_ops.DRAFT_EVENT, attributes={"ready": True}))
            return
        ctx.send_event(OutputEvent(output=action))

    @action(city_ops.DRAFT_EVENT)
    @staticmethod
    def draft(event: Event, ctx: RunnerContext) -> None:
        action = _load_proposal(ctx)
        fields = city_ops.draft_prompt_fields(action, _read_memory(ctx))
        prompt_resource = cast("Prompt", ctx.get_resource("city_ops_prompt", ResourceType.PROMPT))
        messages = prompt_resource.format_messages(role=MessageRole.USER, **fields)
        ctx.send_event(
            ChatRequestEvent(
                model=city_ops.CHAT_MODEL,
                messages=messages,
            )
        )

    @action(EventType.ChatResponseEvent)
    @staticmethod
    def gate(event: Event, ctx: RunnerContext) -> None:
        chat_response = cast("ChatResponseEvent", event)
        action = _load_proposal(ctx)
        draft = None
        if chat_response.response is not None:
            draft = react_enrich.normalize_react(chat_response.response.text)
            if not draft.get("action_id"):
                draft["action_id"] = action.get("action_id") or ""
        merged = react_enrich.merge_recommendation(action, draft)
        merged["recommendation"] = city_ops.clip_recommendation(
            merged.get("recommendation")
        )
        merged["status"] = action.get("status") or "PENDING_APPROVAL"
        memory = city_ops.next_memory(
            _read_memory(ctx),
            str(merged.get("kind") or ""),
            0,
            emitted=False,
            record_ticket=True,
            update_throttle=False,
            recommendation=str(merged.get("recommendation") or ""),
            action_id=str(merged.get("action_id") or ""),
        )
        _write_memory(ctx, memory)
        ctx.send_event(OutputEvent(output=merged))


def action_from_agent_output(value: Any) -> dict[str, Any]:
    if hasattr(value, "model_dump"):
        value = value.model_dump()
    if isinstance(value, str):
        try:
            value = json.loads(value)
        except ValueError:
            return {}
    if not isinstance(value, dict):
        return {}
    if value.get("action_id") and value.get("kind"):
        value["status"] = value.get("status") or "PENDING_APPROVAL"
        return value
    return {}
