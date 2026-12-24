---
name: mobility-ops
description: Dock-rebalance drafting rules. Use for full or empty cycle-hire docks. Look up dock occupancy, nearby transit, and weather. Never approve or reject.
license: Apache-2.0
---

# Mobility-ops Skill

## When to Use

Use this skill for dock-rebalance tickets.

## Lookups

- Call `lookup_dock` with `dock_id`.
- Call `lookup_weather` for london.
- Call `lookup_transit` when `line_id` is set.

A keyless stub still has to make those real tool calls.

## Tickets

- A full dock needs bikes moved out so returning riders can dock.
- An empty dock needs bikes moved in from surplus docks nearby.
- Cite disrupted transit when it is diverting riders.
- Keep the recommendation under 30 words.
- Leave `PENDING_APPROVAL` for the human officer.
