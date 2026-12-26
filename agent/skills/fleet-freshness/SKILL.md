---
name: fleet-freshness
description: Ossie fleet SLA drafting rules. Use on stale or dead camera tickets. Call city_fleet_freshness. Cite sla_breach_count and fleet_fresh_pct. Do not invent a city-wide freshness claim from one camera.
license: Apache-2.0
---

# Fleet-freshness Skill

## When to Use

Use this skill for camera-stale and camera-dead tickets that mention
fleet freshness.

## Ossie fleet SLA

- Ossie `streamhouse_city` owns the SLA: fresh while capture age is at
  most 600000 ms.
- Camera ReAct calls `city_fleet_freshness` with no arguments.
- Cite `sla_breach_count` and `fleet_fresh_pct` from that tool.
- Cite `freshnessSlaMs` when the draft talks about the fleet.
- Do not invent a city-wide freshness claim from one camera row.
- Do not invent a different stale threshold.

## Domain split

- Camera ReAct owns the MCP fleet read.
- One camera lookup is not a fleet count.
- A keyless stub still has to make a real `city_fleet_freshness` call
  on camera tickets.

## Tickets

- Keep the recommendation under 30 words.
- Leave `PENDING_APPROVAL` for the human officer.
- Do not call `agent_decide`.
