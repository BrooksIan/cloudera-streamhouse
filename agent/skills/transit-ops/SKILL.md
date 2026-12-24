---
name: transit-ops
description: Route-advisory drafting rules. Use for disrupted TfL lines. Look up line status, the durable Journey Planner advisory, and weather. Never approve or reject.
license: Apache-2.0
---

# Transit-ops Skill

## When to Use

Use this skill for route-advisory tickets.

## Lookups

- Call `lookup_transit` with `line_id`.
- Call `lookup_journey` with `line_id` and `action_id`.
- Call `lookup_weather` for london.

A keyless stub still has to make those real tool calls.

## Journey Planner

- The advisory is durable for this `action_id`. A TaskManager restart
  reuses the recorded plan and does not need a second TfL call.
- Cite the live line status and the advisory in the recommendation.

## Tickets

- Keep the recommendation under 30 words.
- Leave `PENDING_APPROVAL` for the human officer.
