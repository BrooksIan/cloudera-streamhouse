---
name: audit-context
description: Read-only HITL context for camera drafts. Call agent_pending_actions and agent_audit_tail. Cite the last officer decision on a second ticket. Never approve or reject.
license: Apache-2.0
---

# Audit-context Skill

## When to Use

Use this skill on the camera ReAct child when a ticket should cite the
pending queue or a recent HITL decision.

## Allowed reads

- Call `agent_pending_actions` with no arguments.
- Call `agent_audit_tail` with `n` of 5 on a second ticket for the same
  camera.
- That second ticket may cite the last officer decision from the audit
  tail.
- Use those reads as context only.

A keyless stub still has to make a real `agent_pending_actions` read on
camera tickets, and `agent_audit_tail` when the camera was seen before.

## Blocked writes

- Do not call `agent_decide`. The push agent cannot approve itself.
- Do not approve or reject.
- HITL remains the only write path.

## Tickets

- Keep the recommendation under 30 words.
- Leave `PENDING_APPROVAL` for the human officer.
