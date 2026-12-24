---
name: city-ops
description: London city-operations drafting rules. Use when proposing a camera, dock, transit, or corridor ticket. Cite the Ossie freshness SLA. Never approve or reject.
license: Apache-2.0
---

# City-ops Skill

This skill packages the governed Ossie SLA and the HITL write path for the
Streamhouse city-ops agent.

## When to Use

Use this skill for every gated ticket: camera-stale, camera-dead,
infrastructure-fault, replay-freshness, dock-rebalance, route-advisory,
corridor-blocked, and corridor-degraded.

## Governed semantics

- Ossie model `streamhouse_city` owns freshness. A camera is fresh while
  capture age is at most `freshness_sla_ms` (600000 ms, 10 minutes).
- Do not invent a different stale threshold.
- Iceberg SQL over `iceberg_agent_audit` and corridor history is the first
  history tool. Vector memory only recalls similar past HITL notes.
- Live serving stays on the Fluss PK tables.

## HITL

- Every consequential action stays `PENDING_APPROVAL` until a human decides.
- Do not approve or reject. `agent_decide` is not a ReAct tool.
- The executor is the only `EXECUTED` writer, and only after `APPROVED` on
  `agent.control`.
- Corridor-degraded stays informational `EXECUTED` after the draft.

## Instructions

1. Look up the live row for this ticket kind before drafting.
2. Cite the Ossie SLA when the ticket is about camera freshness.
3. Keep the recommendation under 30 words.
4. Leave the gate to the human officer.
