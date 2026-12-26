---
name: road-watch
description: Duty-case drafting rules for watched roads. Use when works or a closure may have no fresh camera. Call city_road_watch on camera ReAct. Never approve or reject.
license: Apache-2.0
---

# Road-watch Skill

## When to Use

Use this skill for infrastructure-fault tickets, and when a camera or
corridor ticket may involve works or a closure with no fresh JamCam.

## Duty-case picture

- Camera ReAct calls `city_road_watch` with no arguments.
- Cite `blind_count` for closures with no camera within the correlation
  radius.
- Cite `on_dead_camera_count` for closures beside a stale or dead camera.
- Cite `dead_cluster_count` when two or more dead cameras share a road.
- Do not invent a closure from the nearest disruption alone.

## Domain split

- Camera ReAct owns the MCP road-watch read.
- Emergency ReAct still calls `lookup_disruption` when `disruption_id`
  is set. Vision stays with the camera sub-agent.
- A keyless stub still has to make a real `city_road_watch` call on
  camera tickets.

## Tickets

- Keep the recommendation under 30 words.
- Leave `PENDING_APPROVAL` for the human officer.
- Do not call `agent_decide`.
