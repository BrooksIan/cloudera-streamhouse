"""Optional LLM drafting via the Mistral Applied AI deployment.

Stdlib only (urllib) so the agent image needs no extra dependencies. Returns
None on any problem — the caller falls back to the rule-based recommendation,
so the demo degrades deterministically instead of failing.
"""

import json
import os
import urllib.request

import ossie

DEFAULT_BASE = "https://api.mistral.cloudera-applied-ai.com"
MODEL = "mistral-small-latest"
SYSTEM_PROMPT = (
    "You are a city traffic-operations agent. Given a camera health event, "
    "draft ONE concise recommended action for a control-room operator "
    "(max 30 words). Respond ONLY with JSON: {\"recommendation\": \"...\"}"
)


def draft_with_mistral(kind: str, evidence: dict, timeout_s: float = 8.0) -> str | None:
    key = (os.environ.get("MISTRAL_API_KEY") or "").strip()
    if not key:
        return None
    base = (os.environ.get("MISTRAL_BASE_URL") or DEFAULT_BASE).strip().rstrip("/")
    body = json.dumps({
        "model": MODEL,
        "messages": [
            {"role": "system", "content": ossie.drafting_system_prompt(SYSTEM_PROMPT)},
            {"role": "user", "content": json.dumps({"kind": kind, "evidence": evidence})},
        ],
        "temperature": 0.2,
        "max_tokens": 120,
    }).encode()
    request = urllib.request.Request(
        f"{base}/v1/chat/completions",
        data=body,
        headers={"Authorization": f"Bearer {key}", "Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(request, timeout=timeout_s) as response:
            payload = json.loads(response.read().decode())
        content = payload["choices"][0]["message"]["content"]
        try:
            return str(json.loads(content)["recommendation"])
        except (ValueError, KeyError):
            return str(content).strip()
    except Exception:
        return None
