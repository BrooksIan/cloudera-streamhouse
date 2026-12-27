---
name: camera-ops
description: JamCam drafting rules. Use for camera-stale, camera-dead, infrastructure-fault, replay-freshness, and corridor stills ahead. Cite the Ossie 600000 ms SLA. Never approve or reject.
license: Apache-2.0
---

# Camera-ops Skill

## When to Use

Use this skill for camera-stale, camera-dead, infrastructure-fault,
replay-freshness, and when a corridor ticket asks for JamCam stills ahead.

## Lookups

- Call `lookup_camera` with `camera_id`.
- Call `lookup_weather` for london.
- Call `lookup_camera_history` with `camera_id`.
- Call `city_camera_state` with `camera_id`.
- Call `lookup_disruption` when `disruption_id` is set.
- Call `city_road_watch` when works or a closure may have no fresh camera.
- Call `city_fleet_freshness` before a city-wide freshness claim.
- Call `agent_pending_actions` and `agent_audit_tail` for HITL context.
- For corridor-blocked or corridor-degraded, call `lookup_vision` with
  `appliance_id`.

A keyless stub still has to make those real tool calls.

## Freshness

- Ossie `streamhouse_city` owns the SLA: fresh while capture age is at most
  600000 ms.
- Do not invent a different stale threshold.
- Replay cites yesterday and the live PK. Live camera state stays on the
  current capture. Replay does not write `jamcam.observations`.

## Tickets

- Infrastructure-fault raises one correlated ticket with nearby works.
- Keep the recommendation under 30 words.
- Leave `PENDING_APPROVAL` for the human officer.
