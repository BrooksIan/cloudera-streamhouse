---
name: ask-camera
description: Pull-agent camera question. Map one JamCam id to city_camera_state. Cite the Ossie SLA and show the governance stamp. Same live row the push agent looks up.
license: Apache-2.0
---

# Ask-camera Skill

## When to Use

Use this skill when `:8093/ask` or console Ask names one camera id.

## Mapping

- One camera question maps to `city_camera_state` with `camera_id`.
- Cite freshness and the Ossie `streamhouse_city` SLA.
- Show the MCP governance stamp when the tool returns one.
- The live row is the same Fluss PK the push agent looks up.

## Replay

- A replay or yesterday question is ask-city, not this skill.
- Replay uses `city_camera_replay` and does not rewrite the live PK.

## Writes

- This skill does not approve or reject.
- `agent_decide` is not part of a camera freshness question.
