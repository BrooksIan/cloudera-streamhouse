---
name: history-ops
description: Iceberg history drafting rules. Use when a camera or corridor ticket should cite yesterday. Iceberg SQL is the first history tool. Vector memory is one similar HITL note. Replay does not rewrite the live PK.
license: Apache-2.0
---

# History-ops Skill

## When to Use

Use this skill for camera-stale, camera-dead, infrastructure-fault,
replay-freshness, corridor-blocked, and corridor-degraded tickets that
can cite yesterday.

## First history tool

- Iceberg SQL over observation and corridor history is the first history
  tool.
- Call `lookup_camera_history` with `camera_id` for camera tickets.
- Call `lookup_corridor_history` with `appliance_id` for corridor tickets.
- Camera ReAct may also call `city_camera_history`.
- Live serving stays on the Fluss PK tables.

## Vector memory

- One similar past HITL note may appear on the card.
- Use that note as context only.
- Do not treat recall as a substitute for the Iceberg lookup.

## Replay

- Replay cites yesterday and the live PK.
- Live camera state stays on the current capture.
- Replay does not write `jamcam.observations`.

## Tickets

- Cite the Iceberg headline when the lookup returns one.
- Keep the recommendation under 30 words.
- Leave `PENDING_APPROVAL` for the human officer.
