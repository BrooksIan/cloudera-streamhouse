---
name: mcp-read
description: Read-only city MCP rules for the push agent. Use on camera ReAct. Call the /mcp/read tools. Never call agent_decide or city_camera_replay.
license: Apache-2.0
---

# MCP-read Skill

## When to Use

Use this skill on the camera ReAct child. That child registers the city
MCP server on `/mcp/read`.

## Allowed reads

- `city_camera_state` with `camera_id` after the Fluss camera lookup.
- `city_camera_history` with `camera_id` when the ticket should cite
  yesterday.
- `city_road_watch` when works or a closure may have no fresh camera.
  Road-watch carries the duty-case rules for that read.
- `city_fleet_freshness` when the draft needs the Ossie fleet SLA count.
  Fleet-freshness carries the Ossie count rules for that read.
- `city_corridor_history` for a corridor post-mortem.
- `agent_pending_actions` and `agent_audit_tail` as read-only HITL context.
  Audit-context carries the pending-queue and last-decision rules.

A keyless stub still has to make a real MCP read. Camera tickets call
`city_camera_state`.

## Blocked writes

- Do not call `agent_decide`. The push agent cannot approve itself.
- Do not call `city_camera_replay` from this MCP view.
- A decide on `/mcp/read` is refused.

## Governance

- Keep the MCP governance stamp. Reads of current state are allowed.
- HITL remains the only write path.
- Keep the recommendation under 30 words.
