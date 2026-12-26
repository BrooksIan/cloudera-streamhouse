---
name: corridor-ops
description: Fire-corridor drafting rules. Use for corridor-blocked and corridor-degraded. Cite appliance, incident, stills ahead, capture age, and vision label. Never approve or reject.
license: Apache-2.0
---

# Corridor-ops Skill

## When to Use

Use this skill for corridor-blocked and corridor-degraded tickets.

## Lookups

- Call `lookup_appliance` with `appliance_id`.
- Call `lookup_incident` with `incident_id`.
- Call `lookup_disruption` when `disruption_id` is set.
- Road-watch owns the duty-case picture. Camera ReAct calls `city_road_watch`.
- Call `lookup_weather` for london.
- Call `lookup_corridor_history` with `appliance_id`.
- The camera sub-agent calls `lookup_vision` for a fresh JamCam ahead.

A keyless stub still has to make those real tool calls.

## Vision

- Cite the still ahead, capture age, and
  `clear | queued | blocked | unreadable`.
- If no fresh camera is ahead, say the corridor is visually blind.
- Do not escalate a stub `queued` label to `blocked`.
- Do not use a camera behind the truck or a stale capture.

## Gate

- Corridor-degraded stays informational `EXECUTED` after the draft.
- Corridor-blocked stays `PENDING_APPROVAL`.
- Approve is what requests the OSRM avoid. Reject leaves the original route.
- Keep the recommendation under 30 words.
