"""Typed ticket risk for the 5.12 decision-model pack.

The score is advisory. HITL remains the only write path. Ossie still owns
the freshness SLA; this module does not invent a stale threshold.
"""

from __future__ import annotations

import json
import os
from typing import Any

LEVELS = ("low", "medium", "high")
KIND_LEVEL = {
    "replay-freshness": "low",
    "camera-stale": "low",
    "route-advisory": "medium",
    "dock-rebalance": "medium",
    "camera-dead": "medium",
    "infrastructure-fault": "medium",
    "corridor-degraded": "medium",
    "corridor-blocked": "high",
}


def _evidence(action: dict[str, Any]) -> dict[str, Any]:
    raw = action.get("evidence") or "{}"
    if isinstance(raw, dict):
        return raw
    try:
        payload = json.loads(raw)
    except (TypeError, ValueError):
        return {}
    return payload if isinstance(payload, dict) else {}


def local_risk(action: dict[str, Any]) -> dict[str, Any]:
    """Deterministic typed score from ticket kind and vision label."""
    evidence = _evidence(action)
    kind = str(action.get("kind") or "")
    label = KIND_LEVEL.get(kind, "medium")
    vision = evidence.get("vision") if isinstance(evidence.get("vision"), dict) else {}
    vision_label = str(vision.get("label") or "")
    if kind.startswith("corridor") and vision_label == "blocked":
        label = "high"
    if kind.startswith("corridor") and vision.get("visually_blind"):
        label = "high" if kind == "corridor-blocked" else label
    score = float(LEVELS.index(label))
    return {
        "label": label,
        "score": score,
        "model": "local-risk",
        "source": "kind+vision",
    }


def decision_input(action: dict[str, Any]) -> str:
    evidence = _evidence(action)
    vision = evidence.get("vision") if isinstance(evidence.get("vision"), dict) else {}
    bits = [
        f"kind={action.get('kind') or ''}",
        f"camera_id={action.get('camera_id') or ''}",
        f"status={action.get('status') or ''}",
        f"vision={vision.get('label') or ''}",
        f"blind={bool(vision.get('visually_blind'))}",
        f"recommendation={str(action.get('recommendation') or '')[:240]}",
    ]
    return " ".join(bits)


def score_from_text(text: str) -> dict[str, Any]:
    blob = (text or "").lower()
    label = "medium"
    if "kind=corridor-blocked" in blob or "vision=blocked" in blob:
        label = "high"
    elif "kind=camera-stale" in blob or "kind=replay-freshness" in blob:
        label = "low"
    elif "kind=corridor-degraded" in blob or "blind=true" in blob:
        label = "medium" if "kind=corridor-degraded" in blob else "high"
    score = float(LEVELS.index(label))
    return {"label": label, "score": score, "model": "streamhouse-react-stub"}


def decision_model_name() -> str:
    if (os.environ.get("MISTRAL_API_KEY") or "").strip():
        return "mistral-small-latest"
    return "streamhouse-react-stub"


def decision_connection_descriptor():
    from flink_agents.api.resource import ResourceDescriptor, ResourceName

    key = (os.environ.get("MISTRAL_API_KEY") or "").strip()
    if key:
        base = (os.environ.get("MISTRAL_BASE_URL") or
                "https://api.mistral.cloudera-applied-ai.com").rstrip("/")
        if not base.endswith("/v1"):
            base = f"{base}/v1"
        return ResourceDescriptor(
            clazz=ResourceName.DecisionModel.OPENAI_CONNECTION,
            api_key=key,
            base_url=base,
            timeout=15.0,
        )
    stub = (os.environ.get("REACT_STUB_URL") or "http://react-stub:8090/v1").rstrip("/")
    return ResourceDescriptor(
        clazz=ResourceName.DecisionModel.OPENAI_CONNECTION,
        api_key="streamhouse-stub",
        base_url=stub,
        timeout=10.0,
    )


def decision_setup_descriptor():
    from flink_agents.api.resource import ResourceDescriptor, ResourceName

    return ResourceDescriptor(
        clazz=ResourceName.DecisionModel.OPENAI_SETUP,
        connection="risk_connection",
        model=decision_model_name(),
    )


def score_ticket(action: dict[str, Any], ctx: Any | None = None) -> dict[str, Any]:
    """Ask the Flink Agents decision model, then fall back to the local score."""
    fallback = local_risk(action)
    if ctx is None:
        return fallback
    try:
        from flink_agents.api.decision_models import DecisionRequest, ScoreQuestion
        from flink_agents.api.resource import ResourceType

        setup = ctx.get_resource("risk_model", ResourceType.DECISION_MODEL)
        result = setup.decide(
            DecisionRequest(
                input=decision_input(action),
                questions={
                    "risk": ScoreQuestion(
                        instructions=(
                            "Rate operational risk from low to high. "
                            "Do not approve or reject the ticket."
                        ),
                        criteria=[
                            "Low operational risk.",
                            "Medium operational risk.",
                            "High operational risk.",
                        ],
                    )
                },
            )
        )
        answer = (result.answers or {}).get("risk")
        score = float(getattr(answer, "score", fallback["score"]))
        index = min(len(LEVELS) - 1, max(0, int(round(score))))
        return {
            "label": LEVELS[index],
            "score": round(score, 3),
            "model": decision_model_name(),
            "source": "decision-model",
        }
    except Exception as error:  # noqa: BLE001 — local score keeps the ticket moving
        print(f"[risk] decision model fallback {error}", flush=True)
        fallback["model"] = "local-risk"
        return fallback
