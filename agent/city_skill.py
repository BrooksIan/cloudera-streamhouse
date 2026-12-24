"""City-ops Skill packaging for Ossie SLA and HITL instructions."""

from __future__ import annotations

from pathlib import Path

SKILL_NAME = "city-ops"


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


def skill_file() -> Path:
    return skill_dir() / SKILL_NAME / "SKILL.md"


def skill_text() -> str:
    path = skill_file()
    if not path.is_file():
        return ""
    return path.read_text(encoding="utf-8")


def skill_instructions() -> str:
    """Compact Ossie + HITL lines for the ReAct system prompt."""
    return (
        "City-ops Skill: Ossie streamhouse_city owns the 600000 ms freshness SLA. "
        "Do not invent a stale threshold. Iceberg history stays the first history "
        "tool. Every consequential action stays PENDING_APPROVAL until a human "
        "decides. Do not approve or reject."
    )
