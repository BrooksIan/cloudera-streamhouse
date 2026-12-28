"""Pull-agent Skill packaging for camera and city questions."""

from __future__ import annotations

from pathlib import Path

SKILL_NAMES = ("ask-camera", "ask-city")
TOOL_SKILLS = {
    "city_camera_state": "ask-camera",
    "city_camera_replay": "ask-city",
    "city_transit_state": "ask-city",
    "city_dock_state": "ask-city",
    "city_road_watch": "ask-city",
    "city_fleet_freshness": "ask-city",
    "city_metric": "ask-city",
    "city_metrics": "ask-city",
    "city_mobility_watch": "ask-city",
    "city_corridor_history": "ask-city",
    "agent_pending_actions": "ask-city",
    "agent_audit_tail": "ask-city",
}


def skill_dir() -> Path:
    here = Path(__file__).resolve().parent / "skills"
    candidates = [here, Path("/app/skills"), Path("/chat/skills")]
    for path in candidates:
        if (path / "ask-camera" / "SKILL.md").is_file():
            return path
    return here


def skill_file(name: str) -> Path:
    return skill_dir() / name / "SKILL.md"


def skill_text(name: str) -> str:
    path = skill_file(name)
    if not path.is_file():
        return ""
    return path.read_text(encoding="utf-8")


def skills_ready() -> bool:
    return all(skill_file(name).is_file() for name in SKILL_NAMES)


def skill_for_tool(tool: str | None) -> str | None:
    return TOOL_SKILLS.get(str(tool or ""))
