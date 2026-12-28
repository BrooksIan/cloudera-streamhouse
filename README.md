# Cloudera Blueprint: Streamhouse Current-State Demo (Smart City)

[![Author-Ian%20Brooks](https://img.shields.io/badge/Author-Ian%20Brooks-555555)](https://github.com/BrooksIan)
[![License](https://img.shields.io/badge/License-Apache%202.0-blue.svg)](#license)
[![TypeScript](https://img.shields.io/badge/TypeScript-5.x-blue.svg)](console/package.json)
[![Flink](https://img.shields.io/badge/Flink-2.3-orange.svg)](agent/Dockerfile)
[![Cloudera Blueprint](https://img.shields.io/badge/Cloudera-Blueprint-f96702.svg)](METADATA.yaml)
[![Stars](https://img.shields.io/github/stars/BrooksIan/cloudera-streamhouse?logo=github&cacheSeconds=300)](https://github.com/BrooksIan/cloudera-streamhouse/stargazers)
[![Forks](https://img.shields.io/github/forks/BrooksIan/cloudera-streamhouse?logo=github&cacheSeconds=300)](https://github.com/BrooksIan/cloudera-streamhouse/network/members)

> A working Streamhouse demo on **live London open data**. Cameras, buses, bike docks, roadworks, and rail feed Kafka. Flink keeps the current state of every entity. A PyFlink watchdog drafts actions and holds each consequential write at a human-in-the-loop gate. The board is a TypeScript map. On the Fluss profile that current state lives in Fluss PK tables, history lives in Iceberg, and Ossie, MCP, and a keyless pull agent share the same governed numbers.

## Table of Contents

- [Overview](#overview)
- [Use Case](#use-case)
- [Key Features](#key-features)
- [Quickstart](#quickstart)
- [Architecture / Software Components](#architecture)
- [Target Audience](#target-audience)
- [Repository Structure](#repository-structure)
- [Prerequisites](#prerequisites)
- [Hardware Requirements](#hardware-requirements)
- [Documentation](#documentation)

## Overview

Streamhouse architectures capture, transport, transform, govern, and serve the **current state** of the business continuously, so production applications and agents can act on it. This blueprint runs that path on live Transport for London open data: about 900 traffic cameras, BODS bus GPS, cycle-hire docks, roadworks, and rail statuses. Flink SQL and a PyFlink agent collapse those feeds into one newest-wins row per entity. A stale camera next to active roadworks becomes one infrastructure-fault ticket.

Two Compose stacks share that topology:

- **Kafka-only** (`docker compose up`) keeps current state on compacted `*_state` topics. This is the smaller local stack.
- **Fluss profile** (`--profile fluss`, with `FLUSS_SINK=1` and `CAMERA_STATE_SOURCE=fluss`) is the current demo. Flink upserts Fluss PK tables, the console follows their changelogs, and Iceberg on MinIO keeps observation, corridor, and HITL history. Ossie, MCP, and the pull agent run on this profile.

The same topics, Flink jobs, and Iceberg tables are the Cloudera Streaming and Analytics mapping. NiFi capture and Ranger/Atlas governance stay in the platform plan in [`docs/design.md`](docs/design.md).

Phases 0–6, Ossie 7.0–7.5, MCP entity buttons (9.0), duty question chips (9.1), MCP prompts (9.2), the tool inspector (9.3), replay yesterday (9.4), the MCP server, the pull agent, and the Flink Agents pack (5.0–5.12) are in the demo. Open work is a second EU city, in design §13.

## Use Case

**Smart-city operations on a streamhouse.** Transport, environment, and works feeds live in different systems. This demo puts them on one governed stream: every entity has a current row and a freshness SLA, and the agent correlates cross-domain evidence (stale camera, roadworks within 600 m, disrupted bus routes) into one recommended action. The officer's approve or reject is itself an event on the stream. The same shape fits fleet, grid, network, or supply-chain current state.

## Key Features

- **Live current state** — newest row per camera, dock, bus, train, and appliance, pushed over SSE to a MapLibre board. Fluss keeps those rows in PK tables. Kafka-only keeps compacted topics.
- **Flink Agents job** — on the Fluss profile, camera observations enter a Flink Agents 0.4 `@action` graph. A city-ops parent classifies, throttles, and remembers the last ticket, then delegates to a camera, mobility, transit, or emergency ReAct sub-agent. Corridor tickets also ask the camera sub-agent for the still ahead. Each draft stamps a Trace Log: model, sub-agents, tools, vision label, draft time, typed risk, and one similar past HITL note. Tools are Fluss lookups, Iceberg history, the TfL Journey Planner, JamCam vision, and the read-only MCP toolkit. A local stub drives that loop when `MISTRAL_API_KEY` is unset. `AGENT_RUNTIME=framework` restores the pre-Agents wrapper.
- **Human-in-the-loop gate** — recommendations land on `agent.actions` as `PENDING_APPROVAL`. Only `APPROVED` events on `agent.control` reach the executor. Every outcome lands on `agent.audit`. The board opens as the London duty desk with the gate on. **HUMAN IN THE LOOP** can let arriving actions execute; Approve and Reject still record a named officer.
- **Governed freshness** — `semantics/city-semantics.ossie.yaml` owns the 10-minute SLA and the metric SQL. The SLA clock, the fleet strip, MCP `city_metric`, and the pull agent cite the same `fleet_fresh_pct` and `sla_breach_count`. `OSSIE_EVAL=0` restores the metric name list.
- **Board** — React + MapLibre, Express BFF, camera image proxy with TfL attribution. **Ask about this camera**, **Ask about this dock**, **Ask about this line**, **Ask about this corridor**, **Ask approval audit**, **ROAD WATCH**, the SLA clock, the duty chips **SLA breaches**, **Empty docks**, **Pending approvals**, and **Corridor 14:05**, **TOOLS**, and **Replay yesterday** call MCP. Each answer shows the governance stamp. **TOOLS** lists the MCP catalog, takes typed arguments, and shows the JSON. **Replay yesterday** publishes one `replay-freshness` proposal; the live camera row stays on the current capture. **HISTORY** runs the corridor post-mortem and the approval audit from Iceberg.
- **MCP and pull agent** — `:8092/mcp` exposes the city tools to any MCP host. `prompts/list` offers the fleet, mobility, pending, and 14:05 duty questions with the tool name and arguments. `:8092/mcp/read` is the subset the Flink agent may call; it refuses `agent_decide` and `city_camera_replay`. `:8093/ask` maps one sentence to one tool. `agent_decide` is the only write, and it goes through the HITL gate.
- **Iceberg history** — a Flink SQL append job lands day-partitioned observations, corridor verdicts, and HITL audit on MinIO. The live board still reads Fluss. Fluss lake tiering stays unused.
- **Cloudera mapping** — design §3–5 maps capture, transport, transform, Iceberg, and SDX governance onto Cloudera Data Flow, Streams Messaging, Streaming Analytics, and the platform.

## Quickstart

Kafka-only stack:

```bash
git clone https://github.com/BrooksIan/cloudera-streamhouse.git
cd cloudera-streamhouse
cp .env.example .env          # optional TfL, BODS, and Mistral keys; the demo runs keyless with reduced feeds
docker compose up -d          # kafka + flink + ingest + agent + console
./tools/e2e-check.sh          # prints E2E PASS
open http://localhost:8200
```

Fluss profile. This is the path for History, Ossie, MCP, and chat. `.env` does not set the two serving flags; export them before Compose or a recreate falls back to Kafka.

```bash
export FLUSS_SINK=1 CAMERA_STATE_SOURCE=fluss
docker compose --profile fluss up -d --build
./tools/e2e-check.sh
./tools/iceberg-timetravel.sh   # yesterday's corridor verdicts
./tools/validate-ossie.sh       # Ossie spec validator
./tools/ossie-bi.py             # one Iceberg metric from the Ossie YAML
cam=$(curl -s http://localhost:8200/api/state | python3 -c 'import json,sys; print(json.load(sys.stdin)["cameras"][0]["camera_id"])')
./tools/mcp-call.sh city_camera_state "{\"camera_id\":\"$cam\"}"
./tools/ask-city.sh "What is the freshness of $cam?"
./tools/ask-city.sh "Which cameras breach the SLA?"
./tools/ask-city.sh "Replay yesterday's freshness of $cam"
```

On that profile, Flink SQL upserts the PK tables, the lookup sidecar serves them on the Compose network, and the BFF follows changelogs after one cold scan. The agent reads the camera PK snapshot and changelog, and looks up city context from Fluss at event time. Weather and air stay on a 10-second scan. Iceberg consumes history. What this adds over compacted Kafka, and the rollback flag for each path, is in [`docs/fluss.md`](docs/fluss.md) and [`docs/design.md`](docs/design.md) §12.

On the board: open a `PENDING_APPROVAL` card, **Approve** or **Reject**, and follow `agent.control` → executor → `agent.audit`. **Ask approval audit** reads the Iceberg tail without deciding. Open a dock, a rail line, or a duty case and use the matching Ask button. Click **SLA breaches**, **Empty docks**, **Pending approvals**, or **Corridor 14:05** for the same MCP tool the pull agent chooses for that sentence. Open a camera and click **Replay yesterday** to publish one replay card. Open **HISTORY** for **Corridor post-mortem** (`Why was the corridor blocked at 14:05?`) and **Approval audit**. Click the **SLA** clock for the live Ossie metrics. Point an MCP host at `http://localhost:8092/mcp` and pick a duty prompt, or run `python mcp/server.py --stdio`.

## Architecture

```mermaid
flowchart LR
    subgraph Sources["Live London open data"]
        CAM["TfL JamCams<br/>~900 cameras"]
        BUS["BODS bus GPS"]
        DOCKS["Cycle-hire docks"]
        DISR["Roadworks & rail"]
    end
    subgraph Capture["ingest/ — TypeScript poller"]
        ING["Poll · enrich · publish"]
    end
    K([Kafka topics<br/>obs · health · GPS · agent.*])
    subgraph Transform["Flink 2.3 cluster"]
        SQL["Flink SQL<br/>latest row per entity"]
        AGENT["Flink Agents<br/>city-ops parent → domain sub-agents → HITL"]
        ICE["Iceberg append<br/>observations · corridor · audit"]
    end
    FLUSS[("Fluss PK tables<br/>current state")]
    LAKE[("Iceberg on MinIO<br/>history")]
    subgraph Serve["console/ — TypeScript"]
        BFF["Express BFF<br/>changelog follow or Kafka · SSE"]
        UI["React + MapLibre<br/>duty board"]
    end
    HUMAN(["Officer<br/>Approve / Reject"])

    CAM & BUS & DOCKS & DISR --> ING --> K
    K --> SQL
    SQL --> FLUSS
    SQL -. "Kafka-only *_state" .-> BFF
    FLUSS --> BFF
    K --> AGENT
    FLUSS --> AGENT
    K --> ICE --> LAKE
    AGENT -- "agent.actions" --> BFF
    BFF -- "agent.control" --> HUMAN
    HUMAN -- "APPROVED / REJECTED" --> AGENT
    AGENT -- "agent.audit" --> K
    BFF --> UI
```

The Fluss profile uses the solid Fluss path. Kafka-only uses the `*_state` path.

| Component | Role |
| --- | --- |
| `ingest/` | TypeScript pollers for TfL JamCams (S3 `Last-Modified` enrichment), BODS bus GPS, docks, and disruptions |
| Kafka | Raw observation, health, GPS, and `agent.actions` / `agent.control` / `agent.audit`. Kafka-only also keeps compacted current-state topics |
| Flink SQL | Latest row per entity. Fluss profile upserts PK tables (`job-fluss.sql`). Kafka-only writes compacted topics (`job.sql`) |
| Fluss | PK current state for cameras, docks, buses, trains, disruptions, transit, weather, air, appliances, incidents, actions, and corridor verdicts |
| Lookup sidecar | Point lookup, prefix lookup, scan, changelog follow, changelog tail, and a bounded live-action cache (`:8088`, Compose network only) |
| Iceberg on MinIO | Day-partitioned observation, corridor, and HITL audit history. The append job reads Kafka. History queries read Iceberg |
| Flink Agents | Freshness detector, city-ops parent, camera / mobility / transit / emergency ReAct sub-agents, Trace Log, Skills, Fluss lookups, MCP reads, JamCam vision, HITL gate, executor |
| MCP | Streamable HTTP on `:8092/mcp`: entity lookups, Ossie metrics, road watch, fleet freshness, mobility, history, replay, pending actions, audit tail, and HITL `agent_decide`. `:8092/mcp/read` is the agent subset |
| Pull agent | Keyless `:8093/ask`. One sentence, one MCP tool. Camera answers cite the Ossie SLA |
| Governance | `governance/policies.json`: default deny, read allow, `agent_decide` as the only write. The same stamp is on each agent card |
| Console | Operator duty board: map, entity cards, approval buttons, SLA clock, road watch, camera ask, History |

On Cloudera, capture maps to Cloudera Flow Management (NiFi), transport to Streams Messaging, transform to Streaming Analytics, and history plus governance to Iceberg, Impala, and SDX. See [docs/design.md §3–5](docs/design.md).

## Target Audience

- **Data engineers** — Kafka and Flink current-state patterns, with Fluss PK serving and Iceberg history beside them
- **AI and agent engineers** — a checkpointed agent job, governed MCP tools, and an auditable HITL control stream
- **Solution architects** — the Cloudera Streamhouse story in a vertical that demos in about 10 minutes

## Repository Structure

| Path | Description |
| --- | --- |
| `ingest/` | TypeScript pollers for JamCams, BODS, docks, and disruptions |
| `flink/` | Current-state SQL (`job.sql`, `job-fluss.sql`), Iceberg append, submit scripts |
| `fluss/` | Lookup sidecar and the Phase 0 PK spike |
| `iceberg/query/` | History sidecar for the console History panel and Ossie history metrics |
| `semantics/` | Ossie model: SLA, metric SQL, and agent `ai_context` |
| `governance/` | Local allow and deny policy stamped on MCP calls and agent cards |
| `mcp/` | City MCP server |
| `chat/` | Keyless pull agent and ask-camera / ask-city Skills |
| `agent/` | Watchdog: detector, city-ops parent, domain sub-agents, HITL gate, executor |
| `console/` | React + MapLibre UI, Express BFF, shared types |
| `tools/` | `e2e-check.sh`, `iceberg-timetravel.sh`, `validate-ossie.sh`, `ossie-bi.py`, `mcp-call.sh`, `ask-city.sh`, `fluss-baseline.sh` |
| `docs/` | Design, what Fluss adds, measured baseline, and the demo script |
| `assets/` | Diagrams and screenshots |
| `docker-compose.yml` | Local stack. Fluss, Iceberg, MCP, and chat are the `fluss` profile |
| `METADATA.yaml` | Catalog metadata for the blueprint site |

## Prerequisites

- **Docker + Docker Compose v2.** The local demo needs no Cloudera entitlement.
- **Optional API keys**, free registration:
  - [TfL Unified API](https://api-portal.tfl.gov.uk/) — `TFL_APP_KEY` for camera images, disruptions, and TrackerNet
  - [BODS](https://data.bus-data.dft.gov.uk/) — `BODS_API_KEY` for bus GPS
  - [Mistral](https://console.mistral.ai/) — `MISTRAL_API_KEY` for model-written recommendations. The agent uses the local stub without it
- **Tooling:** `git` and a current browser. Node 20+ only when developing the console outside Docker.
- **Cloudera deployment:** Streaming, Flow, and Analytics entitlements. The mapping is in `docs/design.md`.

## Hardware Requirements

| Deployment | Minimum |
| --- | --- |
| Local demo | 4 CPU · 16 GB RAM. The Fluss profile gives the TaskManager 6 GB and also stores PK tablets and the Iceberg warehouse, so leave disk headroom for Docker |
| Cloudera Streaming / Analytics | Sized to the cluster. Current state in Fluss PK tables or compacted Kafka topics. The agent is one checkpointed job |

## Documentation

- [`docs/design.md`](docs/design.md) — Streamhouse definition, Cloudera mapping, reference architecture, run guide, and the implemented Ossie, MCP, Flink Agents (§11), and Fluss (§10 and §12) tracks. §13 is the open work: remaining MCP operator surfaces and the EU city profile.
- [`docs/fluss.md`](docs/fluss.md) — what the Fluss profile adds: PK current state, lookups, changelog serving, restart behaviour, measured gains, and the paths that stay on Kafka or Iceberg.
- [`docs/fluss-baseline.md`](docs/fluss-baseline.md) — phase 6.0 numbers and the 6.1–6.8 results, plus retain, log TTL, prefix lookup, changelog tail, and the leftover probe. Re-measure with `./tools/fluss-baseline.sh`.
- [`docs/demo-script.md`](docs/demo-script.md) — presenter cuts and the live duty walkthrough.
- Data sources: [TfL JamCams](https://www.tfl.gov.uk/info-for/open-data-users/), [BODS](https://data.bus-data.dft.gov.uk/), [TfL Open Data licence](https://tfl.gov.uk/corporate/terms-and-conditions/open-data-policy). The console shows *Contains TfL Open Data (JamCams)*.

## License

Apache License 2.0 — see [LICENSE](LICENSE).
