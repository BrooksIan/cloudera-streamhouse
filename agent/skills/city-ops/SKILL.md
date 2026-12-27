---
name: city-ops
description: London city-operations drafting rules. Use when proposing a camera, dock, transit, or corridor ticket. Cite the Ossie freshness SLA. Treat risk and similar past notes as advisory. Never approve or reject.
license: Apache-2.0
---

# City-ops Skill

This skill packages the governed Ossie SLA, the HITL write path, and the
advisory 5.12 stamps for the Streamhouse city-ops agent.

## When to Use

Use this skill for every gated ticket: camera-stale, camera-dead,
infrastructure-fault, replay-freshness, dock-rebalance, route-advisory,
corridor-blocked, and corridor-degraded.

Skip drafting for `arrival-confirmed`. That record stays informational
`EXECUTED` and does not enter ReAct.

## Governed semantics

- Ossie model `streamhouse_city` owns freshness. A camera is fresh while
  capture age is at most `freshness_sla_ms` (600000 ms, 10 minutes).
- Do not invent a different stale threshold.
- Iceberg SQL over `iceberg_agent_audit` and corridor history is the first
  history tool. Vector memory only recalls one similar past HITL note.
  History-ops, MCP-read, road-watch, fleet-freshness, and audit-context
  carry the lookup rules for those tools.
- Live serving stays on the Fluss PK tables.
- Replay cites yesterday and the live PK. It does not write
  `jamcam.observations`.

## Lookups

Look up the live row for this ticket kind before drafting.

- Camera kinds: `lookup_camera`, `lookup_weather`, `lookup_camera_history`,
  and `city_camera_state`. Add `lookup_disruption` when `disruption_id` is set.
- Dock-rebalance: `lookup_dock`, `lookup_transit`, `lookup_weather`.
- Route-advisory: `lookup_transit`, `lookup_journey`, `lookup_weather`.
- Corridor tickets: `lookup_appliance`, `lookup_incident`,
  `lookup_disruption`, `lookup_weather`, `lookup_corridor_history`, and
  `lookup_vision`.

A keyless stub still has to make those real tool calls.

## Corridor vision

- Cite the JamCam still ahead, capture age, and
  `clear | queued | blocked | unreadable`.
- If no fresh camera is ahead, say the corridor is visually blind.
- Do not escalate a stub `queued` label to `blocked`.
- Corridor-degraded stays informational `EXECUTED` after the draft.
- Corridor-blocked stays `PENDING_APPROVAL`. Approve is what requests the
  OSRM avoid; reject leaves the original route.

## Advisory stamps

- The decision model may stamp `low`, `medium`, or `high` risk. That score
  does not change the gate.
- One similar past HITL note may appear on the card. Use it as context only.
- High risk is not approval.

## HITL

- Every consequential action stays `PENDING_APPROVAL` until a human decides.
- Do not approve or reject. `agent_decide` is not a ReAct tool.
- The executor is the only `EXECUTED` writer, and only after `APPROVED` on
  `agent.control`.
- Infrastructure-fault raises one correlated ticket with nearby works.

## Instructions

1. Look up the live row for this ticket kind before drafting.
2. Cite the Ossie SLA when the ticket is about camera freshness.
3. Keep the recommendation under 30 words so the Kafka ticket stays card-sized.
4. Leave the gate to the human officer.
