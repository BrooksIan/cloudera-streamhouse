---
name: ask-city
description: Pull-agent city questions. Map transit, docks, road watch, fleet freshness, corridor 14:05, replay, pending, and audit each to one MCP tool.
license: Apache-2.0
---

# Ask-city Skill

## When to Use

Use this skill for pull-agent questions that are not a single live camera
freshness lookup.

## One question, one tool

- Transit line or `bus <route>`: `city_transit_state`.
- Dock id: `city_dock_state`.
- Which roads are closed or have no camera: `city_road_watch`.
- Which cameras breach the SLA: `city_fleet_freshness`.
- A named Ossie metric such as `fleet_fresh_pct`: `city_metric`.
- Empty docks or disrupted lines: `city_mobility_watch`.
- Corridor at 14:05: `city_corridor_history`.
- Replay yesterday's camera freshness: `city_camera_replay`.
- Pending approvals: `agent_pending_actions`.
- Audit tail: `agent_audit_tail`.

## Answers

- Fleet answers cite Ossie `sla_breach_count` and `fleet_fresh_pct` from the
  evaluated metric SQL.
- Replay cites yesterday and leaves the live camera PK on the current
  capture.
- Keep the governance stamp when the tool returns one.

## Writes

- `approve` or `reject` plus an action id still goes through `agent_decide`
  and the HITL gate. That write is not this skill.
