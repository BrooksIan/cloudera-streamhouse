"""First-match policy check for city tools and agent-action kinds.

The file is the local stand-in for a Ranger policy and an Atlas tag. MCP
refuses a tool that does not match an allow. The console stamps the same
decision on each agent card.
"""

from __future__ import annotations

import json
import os
from pathlib import Path
from typing import Any


def policy_path() -> Path:
    env = (os.environ.get("GOVERNANCE_POLICY_PATH") or "").strip()
    candidates = []
    if env:
        candidates.append(Path(env))
    here = Path(__file__).resolve().parent
    candidates.extend([
        Path("/governance/policies.json"),
        here / "policies.json",
        here.parent / "governance" / "policies.json",
    ])
    for path in candidates:
        if path.is_file():
            return path
    return candidates[0]


def load_policies(path: Path | None = None) -> list[dict[str, Any]]:
    file = path or policy_path()
    document = json.loads(file.read_text(encoding="utf-8"))
    policies = document.get("policies") if isinstance(document, dict) else None
    if not isinstance(policies, list) or not policies:
        raise ValueError(f"no policies in {file}")
    return policies


def evaluate(
    resource: str,
    operation: str,
    policies: list[dict[str, Any]] | None = None,
) -> dict[str, Any]:
    rules = policies if policies is not None else load_policies()
    resource = (resource or "").strip()
    operation = (operation or "").strip().lower()
    for rule in rules:
        operations = [str(item).lower() for item in (rule.get("operations") or [])]
        resources = [str(item) for item in (rule.get("resources") or [])]
        operation_ok = "*" in operations or operation in operations
        resource_ok = "*" in resources or resource in resources
        if not (operation_ok and resource_ok):
            continue
        effect = str(rule.get("effect") or "deny").lower()
        tags = [str(tag) for tag in (rule.get("tags") or [])]
        return {
            "allow": effect == "allow",
            "effect": effect,
            "policy_id": str(rule.get("id") or "unnamed"),
            "tags": tags,
            "resource": resource,
            "operation": operation,
        }
    return {
        "allow": False,
        "effect": "deny",
        "policy_id": "deny-default",
        "tags": ["ranger:default-deny"],
        "resource": resource,
        "operation": operation,
    }
