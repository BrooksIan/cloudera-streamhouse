"""City-ops Skill packaging for Ossie SLA, HITL, and domain drafting."""

from __future__ import annotations

from pathlib import Path

SKILL_NAME = "city-ops"
SKILL_NAMES = (
    "city-ops",
    "camera-ops",
    "corridor-ops",
    "mobility-ops",
    "transit-ops",
    "history-ops",
    "mcp-read",
    "road-watch",
    "fleet-freshness",
    "audit-context",
)
DOMAIN_SKILLS = {
    "camera": (
        "city-ops", "camera-ops", "corridor-ops", "history-ops", "mcp-read",
        "road-watch", "fleet-freshness", "audit-context",
    ),
    "mobility": ("city-ops", "mobility-ops"),
    "transit": ("city-ops", "transit-ops"),
    "emergency": ("city-ops", "corridor-ops", "history-ops", "road-watch"),
}
DOMAIN_LINES = {
    "camera": (
        "Camera-ops Skill: cite the Ossie SLA, look up the live JamCam row, "
        "and keep replay on the current capture."
    ),
    "mobility": (
        "Mobility-ops Skill: look up the dock, nearby transit, and weather "
        "before the rebalance draft."
    ),
    "transit": (
        "Transit-ops Skill: look up the line and the durable Journey Planner "
        "advisory for this action_id."
    ),
    "emergency": (
        "Corridor-ops Skill: look up the appliance and incident. Vision stays "
        "with the camera sub-agent. Do not escalate a stub queued label."
    ),
}


def skill_dir() -> Path:
    """Resolve the skills root on the submitter and on the TaskManager worker."""
    here = Path(__file__).resolve().parent / "skills"
    candidates = [here, Path("/agent/skills")]
    tmp = Path("/tmp")
    if tmp.is_dir():
        candidates.extend(sorted(tmp.glob("flink-dist-cache-*/*/agent/skills")))
        candidates.extend(sorted(tmp.glob("flink-dist-cache-*/agent/skills")))
    for path in candidates:
        if (path / SKILL_NAME / "SKILL.md").is_file():
            return path
    return here


def skill_file(name: str = SKILL_NAME) -> Path:
    return skill_dir() / name / "SKILL.md"


def skill_text(name: str = SKILL_NAME) -> str:
    path = skill_file(name)
    if not path.is_file():
        return ""
    return path.read_text(encoding="utf-8")


def skill_names_for_domain(domain: str | None) -> tuple[str, ...]:
    return DOMAIN_SKILLS.get(str(domain or ""), (SKILL_NAME,))


def skills_ready() -> bool:
    return all(skill_file(name).is_file() for name in SKILL_NAMES)


def skill_instructions(domain: str | None = None) -> str:
    """Compact Ossie + HITL lines, plus the domain Skill, for the ReAct prompt."""
    lines = [
        "City-ops Skill: Ossie streamhouse_city owns the 600000 ms freshness SLA. "
        "Do not invent a stale threshold. Iceberg history stays the first history "
        "tool. Risk and one similar past HITL note are advisory. Every "
        "consequential action stays PENDING_APPROVAL until a human decides. "
        "Do not approve or reject. Keep the recommendation under 30 words."
    ]
    extra = DOMAIN_LINES.get(str(domain or ""))
    if extra:
        lines.append(extra)
    return " ".join(lines)
