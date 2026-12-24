"""City-ops Flink Agent: classify → domain sub-agents → gate, keyed by entity.

Camera observations enter this parent. Classify and throttle use detector.py
and short-term memory. Drafting delegates to camera, mobility, transit, or
emergency ReAct sub-agents. Corridor tickets also ask the camera sub-agent
for stills ahead. The draft stamps a compact Trace Log. The output stays
PENDING_APPROVAL; the executor is still the only EXECUTED writer.
"""

from __future__ import annotations

import json
import time
from typing import Any, cast

from flink_agents.api.agents.agent import Agent
from flink_agents.api.decorators import action
from flink_agents.api.events.event import Event, InputEvent, OutputEvent
from flink_agents.api.events.event_type import EventType
from flink_agents.api.resource import ResourceType
from flink_agents.api.runner_context import RunnerContext
from flink_agents.api.subagent import InternalSubagentResourceDescriptorBuilder

import audit_memory
import city_ops
import domain_agents
import react_enrich
import risk_score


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


def _tools_from_draft(draft: dict[str, Any] | None, kind: str | None) -> list[str]:
    tools = list((draft or {}).get("tools") or [])
    if tools:
        return [str(name) for name in tools if name]
    return react_enrich.tools_for_kind(kind)


async def _ask_subagent(ctx: RunnerContext, name: str, fields: dict[str, str], action_id: str):
    child = ctx.get_resource(name, ResourceType.AGENT)
    print(f"[subagent] {name} {action_id} submit", flush=True)
    future = await child.submit(ctx, fields)
    result = await future
    print(
        f"[subagent] {name} {action_id} ok={bool(getattr(result, 'success', False))}",
        flush=True,
    )
    return result


def _draft_from_result(result: Any, action: dict[str, Any]) -> dict[str, Any] | None:
    if result is None or not getattr(result, "success", False):
        return None
    value = getattr(result, "result", None)
    if isinstance(value, (list, tuple)) and value:
        value = value[0]
    draft = react_enrich.normalize_react(value if value is not None else domain_agents.subagent_text(result))
    if not draft.get("recommendation"):
        text = domain_agents.subagent_text(result)
        if text:
            draft = react_enrich.normalize_react(text)
    if not draft.get("action_id"):
        draft["action_id"] = action.get("action_id") or ""
    return draft


class CityOpsAgent(Agent):
    """Parent path from camera observation, or a gated proposal, to the HITL ticket."""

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
    async def draft(event: Event, ctx: RunnerContext) -> None:
        action = _load_proposal(ctx)
        fields = city_ops.draft_prompt_fields(action, _read_memory(ctx))
        action_id = str(action.get("action_id") or "")
        domain = city_ops.domain_for_kind(action.get("kind"))
        subagents = [domain]
        tools: list[str] = []
        draft = None
        started = time.monotonic()
        try:
            result = await _ask_subagent(ctx, domain, fields, action_id)
            draft = _draft_from_result(result, action)
            tools.extend(_tools_from_draft(draft, action.get("kind")))
        except Exception as error:  # noqa: BLE001 — detector text stays the fallback
            print(f"[subagent] {domain} {action_id} failed {error}", flush=True)
        if city_ops.asks_camera_subagent(action.get("kind")):
            try:
                camera_result = await _ask_subagent(ctx, "camera", fields, action_id)
                camera_draft = _draft_from_result(camera_result, action)
                subagents.append("camera")
                for name in _tools_from_draft(camera_draft, "corridor-blocked"):
                    if name not in tools:
                        tools.append(name)
                camera_text = str((camera_draft or {}).get("recommendation") or "")
                if draft and camera_text and camera_text not in str(draft.get("recommendation") or ""):
                    draft["recommendation"] = (
                        f"{draft.get('recommendation') or action.get('recommendation') or ''} "
                        f"{camera_text}"
                    ).strip()
                elif draft is None and camera_draft:
                    draft = camera_draft
            except Exception as error:  # noqa: BLE001 — corridor draft can stand without vision
                print(f"[subagent] camera {action_id} failed {error}", flush=True)
        if draft is not None:
            draft["tools"] = tools or draft.get("tools") or []
            draft["subagents"] = subagents
            draft["elapsed_ms"] = int((time.monotonic() - started) * 1000)
        merged = react_enrich.merge_recommendation(action, draft)
        merged["recommendation"] = city_ops.clip_recommendation(
            merged.get("recommendation")
        )
        merged["status"] = action.get("status") or "PENDING_APPROVAL"
        merged = _stamp_risk_and_memory(merged, ctx)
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


def _stamp_risk_and_memory(action: dict, ctx: RunnerContext) -> dict:
    """Attach a typed risk score and one similar HITL note. Gate stays unchanged."""
    try:
        evidence = json.loads(action.get("evidence") or "{}")
        if not isinstance(evidence, dict):
            evidence = {"detail": action.get("evidence")}
    except (TypeError, ValueError):
        evidence = {"detail": action.get("evidence")}
    risk = risk_score.score_ticket(action, ctx)
    evidence["risk"] = risk
    similar = audit_memory.recall(
        str(action.get("camera_id") or ""),
        str(action.get("kind") or ""),
        str(action.get("recommendation") or ""),
    )
    if similar:
        evidence["ltm"] = similar
    trace = evidence.get("trace")
    if isinstance(trace, dict):
        trace["risk"] = risk.get("label")
        if similar:
            trace["similar"] = similar.get("action_id")
        evidence["trace"] = trace
    stamped = dict(action)
    stamped["evidence"] = json.dumps(evidence)
    stamped["status"] = action.get("status") or "PENDING_APPROVAL"
    audit_memory.remember({
        "action_id": action.get("action_id"),
        "camera_id": action.get("camera_id"),
        "kind": action.get("kind"),
        "status": stamped["status"],
        "recommendation": action.get("recommendation"),
    })
    return stamped


def build_city_ops_agent() -> CityOpsAgent:
    """Register the four domain ReAct children on the parent agent."""
    agent = CityOpsAgent()
    agent.add_resource(
        "risk_connection",
        ResourceType.DECISION_MODEL_CONNECTION,
        risk_score.decision_connection_descriptor(),
    )
    agent.add_resource(
        "risk_model",
        ResourceType.DECISION_MODEL,
        risk_score.decision_setup_descriptor(),
    )
    for name, spec in domain_agents.DOMAINS.items():
        agent.add_resource(
            name,
            ResourceType.AGENT,
            InternalSubagentResourceDescriptorBuilder()
            .agent(domain_agents.build_domain_agent(name))
            .description(spec["description"])
            .input_schema(
                '{"type":"object","properties":{'
                '"action_id":{"type":"string"},'
                '"camera_id":{"type":"string"},'
                '"dock_id":{"type":"string"},'
                '"line_id":{"type":"string"},'
                '"appliance_id":{"type":"string"},'
                '"incident_id":{"type":"string"},'
                '"disruption_id":{"type":"string"},'
                '"kind":{"type":"string"},'
                '"previous_kind":{"type":"string"},'
                '"previous_recommendation":{"type":"string"},'
                '"evidence":{"type":"string"},'
                '"recommendation":{"type":"string"}'
                '},"required":["action_id","kind"]}'
            )
            .build(),
        )
    return agent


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
