# Cloudera Blueprint: Streamhouse Current-State Demo (Smart City)

[![Author-Ian%20Brooks](https://img.shields.io/badge/Author-Ian%20Brooks-555555)](https://github.com/BrooksIan)
[![License](https://img.shields.io/badge/License-Apache%202.0-blue.svg)](#license)
[![TypeScript](https://img.shields.io/badge/TypeScript-5.x-blue.svg)](console/package.json)
[![Flink](https://img.shields.io/badge/Flink-2.3-orange.svg)](agent/Dockerfile)
[![Cloudera Blueprint](https://img.shields.io/badge/Cloudera-Blueprint-f96702.svg)](METADATA.yaml)
[![Stars](https://img.shields.io/github/stars/BrooksIan/cloudera-streamhouse?logo=github&cacheSeconds=300)](https://github.com/BrooksIan/cloudera-streamhouse/stargazers)
[![Forks](https://img.shields.io/github/forks/BrooksIan/cloudera-streamhouse?logo=github&cacheSeconds=300)](https://github.com/BrooksIan/cloudera-streamhouse/network/members)

> A working Streamhouse demo on **live London open data**: cameras, buses, bike docks, roadworks and rail feed Kafka; Flink computes the *current state* of every entity; a PyFlink watchdog agent reasons over freshness SLAs and drafts actions — every consequential action held at a human-in-the-loop gate, every decision an auditable stream event. Served as a real-time TypeScript map console. The Fluss profile stores that current state in Fluss PK tables and keeps Iceberg as the history tier.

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

Streamhouse architectures capture, transport, transform, govern, and serve the **current state** of the business continuously — so production applications and agents can act on it. This blueprint proves the pattern end-to-end on live Transport for London open data: ~900 traffic cameras, BODS bus GPS, cycle-hire docks, roadworks and rail statuses stream through Kafka, Flink SQL and PyFlink jobs collapse them into a newest-wins current-state layer, and a governance-gated agent watches the stream — correlating a stale camera with nearby roadworks into one infrastructure-fault ticket instead of three. The default Compose stack keeps that current state on compacted Kafka topics. The Fluss profile upserts the same entities into Fluss PK tables, serves the console from those tables, and appends observation, corridor, and HITL history into Iceberg on MinIO. The demo is fully local (Docker Compose) and maps 1:1 onto Cloudera Data Flow, Cloudera Streaming, and Cloudera on cloud: the same topics, Flink jobs, Iceberg tables and Ranger/Atlas governance run on the platform unchanged. The full design rationale lives in [`docs/design.md`](docs/design.md).

## Use Case

**Smart-city operations on a streamhouse.** A city's transport, environment and works feeds live in different systems with different owners; operations teams triage them as separate tickets. This demo shows a single governed stream where every entity has a continuously current state and an SLA, and an agent that correlates cross-domain evidence (stale camera + active roadworks 600 m away + disrupted bus routes) into one recommended action — with the human approval decision itself captured as an auditable event on the stream. The same pattern applies to any "operations room" domain: fleet, grid, network, or supply-chain current state.

## Key Features

- **Live current state per entity** — newest-wins per camera, dock, bus, train, and appliance, computed by Flink and served over SSE to a real-time map (no batch refresh). The Fluss profile keeps that state in PK tables; Kafka-only keeps compacted `*_state` topics.
- **Agent as a stream job, not a bystander** — the watchdog runs on the same Flink cluster, keyed by entity, checkpointed. In Fluss mode camera observations enter a Flink Agents 0.4 `@action` graph that classifies, throttles, and remembers the last ticket per camera, then delegates to a camera, mobility, transit, or emergency ReAct sub-agent. Corridor tickets also ask the camera sub-agent for stills ahead. Each draft stamps a compact Trace Log on the ticket: model, sub-agents, tools, vision label, draft time, typed risk, and one similar past HITL note. Opening a pending card shows how the recommendation was produced. Dock, route, corridor, and replay proposals join that graph. Tools are Fluss lookups, Iceberg history, the durable TfL Journey Planner, JamCam vision, and the read-only city MCP toolkit; arrival records skip the graph. Without a Mistral key a local stub still drives the tool loop. Corridor events carry a vision label and capture age from that stub when no vision model is configured. The corridor card shows the still ahead of the truck, capture age, and caption, or marks the route visually blind when no fresh JamCam is ahead. After HITL Approve on corridor-blocked, ingest re-asks OSRM around the blocked segment and the appliance follows the new polyline; Reject leaves the original route.
- **Human-in-the-loop gate on the stream** — recommendations land on `agent.actions` as `PENDING_APPROVAL`; only human `APPROVED` events on `agent.control` reach the executor; every outcome lands on `agent.audit`.
- **TypeScript-only console** — React + MapLibre London map with Express BFF (no Streamlit), filter chips on the agent activity feed, camera image proxy with enforced TfL attribution.
- **Fully local, fully open** — `docker compose up -d` runs Kafka, Flink, ingest, agent and console; `--profile fluss` adds Fluss, MinIO, Iceberg, MCP, and the pull agent. A cold-start e2e check verifies the whole path.
- **History stays on Iceberg** — the Flink SQL append job lands day-partitioned observations, corridor verdicts, and HITL audit on MinIO. Phase 6.8 left Fluss lake tiering unused; the console History panel still queries `iceberg.history.*`.
- **Cloudera mapping included** — the design doc maps each demo component to Cloudera Data Flow (NiFi), Streams Messaging, Streaming Analytics, Iceberg, and SDX governance.

## Quickstart

```bash
git clone https://github.com/BrooksIan/cloudera-streamhouse.git
cd cloudera-streamhouse
cp .env.example .env          # optional: add TfL/BODS/Mistral keys (demo works keyless with reduced feeds)
docker compose up -d          # kafka + flink + ingest + agent + console
./tools/e2e-check.sh          # cold-start verification — should print E2E PASS
open http://localhost:8200    # city current-state board
```

The Fluss profile is the current-state path for History, MCP, Ossie, and chat. Export the two serving flags before Compose: `.env` does not set them, and a recreate without them falls back to Kafka.

```bash
export FLUSS_SINK=1 CAMERA_STATE_SOURCE=fluss
docker compose --profile fluss up -d --build
./tools/e2e-check.sh
./tools/iceberg-timetravel.sh   # yesterday's corridor verdicts from Iceberg
./tools/validate-ossie.sh       # Apache Ossie spec validator
cam=$(curl -s http://localhost:8200/api/state | python3 -c 'import json,sys; print(json.load(sys.stdin)["cameras"][0]["camera_id"])')
./tools/mcp-call.sh city_camera_state "{\"camera_id\":\"$cam\"}"
./tools/ask-city.sh "What is the freshness of $cam?"
./tools/ask-city.sh "What is the status of the bakerloo line?"
./tools/ask-city.sh "Which roads are closed with no camera?"
./tools/ask-city.sh "Which cameras breach the SLA?"
./tools/ask-city.sh "Replay yesterday's freshness of $cam"
```

On that profile:

- Flink SQL (`flink/sql/job-fluss.sql`) upserts Fluss PK tables from the raw Kafka feeds. Compacted Kafka `*_state` topics stay on the Kafka-only `job.sql` path. Restore `flink/sql/job-fluss-dual.sql` to dual-write again.
- The lookup sidecar serves those tables on the Compose network (`:8088`). After a cold scan the BFF follows changelogs for cameras, docks, actions, buses, trains, disruptions, transit, appliances, and incidents. Weather and air stay on the 10 s scan. Lookup `/health` counts cameras without scanning the action table, and `/tables/actions/live` serves a changelog-backed cache. `fluss_entity_action` keeps the same tickets under primary key `(camera_id, action_id)` so `/prefix/actions/{id}` can return every ticket for one camera, dock, line, or appliance without scanning `fluss_agent_action`. `GET /changelog/{name}/tail` returns recent PK changelog records with insert, update, and delete change types. A retain loop deletes stale GPS rows, resolved incidents, and action keys outside the live window; `FLUSS_RETAIN=0` disables it. Ingest drops bus GPS fixes older than three minutes so those deletes stay gone. PK changelogs keep one day of history (`table.log.ttl`) and two hours of local segments (`table.log.local-ttl`); current KV rows stay. `FLUSS_SERVE=scan` restores the full-table poll. `CAMERA_STATE_SOURCE=kafka` is the serving rollback. The BFF caches History beats for 60 s and JamCam stills for the same 30 s bucket the UI already uses.
- Bus and train GPS stay on Kafka as the raw feed. Flink upserts the latest ping into Fluss, so a console restart does not wait on a GPS replay.
- The agent reads the `fluss_camera_state` snapshot and changelog. `AGENT_CAMERA_SOURCE=kafka` restores `jamcam.observations` replay. City context comes from Fluss at event time; `AGENT_CONTEXT=broadcast` restores the Kafka broadcast cache.
- ReAct tools look up Fluss from the TaskManager. `FLUSS_LOOKUP_MODE=sidecar` restores the HTTP hop. The BFF, MCP, and pull agent keep the lookup sidecar.
- Camera rows split writers by column: SQL upserts identity and capture, the agent upserts last ticket and correlation, and vision upserts the still label. `FLUSS_PARTIAL=0` restores full-row upserts.
- Iceberg consumes history. The live console still reads Fluss. Open **HISTORY** on the board to run the corridor post-mortem and approval-audit beats from Flink SQL.
- Freshness SLA, metric SQL, and agent `ai_context` live in `semantics/city-semantics.ossie.yaml`. Click the **SLA** clock to show that governed definition and the live metric values. Any MCP host can call `city_metric` or `city_fleet_freshness` on `:8092/mcp` and cite the same `fleet_fresh_pct`; `agent_decide` still goes through the HITL gate. The pull agent on `:8093/ask` is a keyless host over those same tools. `OSSIE_EVAL=0` restores the metric name list.
- `AGENT_RUNTIME=framework` keeps the pre-Agents wrapper.

What this path adds over compacted Kafka current state is in [`docs/fluss.md`](docs/fluss.md). Measured serving, checkpoint, and restart numbers are in [`docs/fluss-baseline.md`](docs/fluss-baseline.md).

To exercise the agent loop: watch the **Agent Activity** panel for a `PENDING_APPROVAL` recommendation (e.g. a stale camera), click **Approve** or **Reject**, and see the decision flow through `agent.control` → executor → `agent.audit`. Then open **HISTORY** and run **Corridor post-mortem** (`Why was the corridor blocked at 14:05?`) and **Approval audit** (`Show every action the officer approved this week`). Click the **SLA** clock for the Ossie governance beat: the freshness threshold is the versioned `streamhouse_city` model, and the drawer lists live `sla_breach_count` and `fleet_fresh_pct` from the same metric SQL MCP uses. For the MCP beat, point any MCP host at `http://localhost:8092/mcp` (or run `python mcp/server.py --stdio`) and ask about a camera: the tool returns live Fluss state plus Ossie freshness evidence. Approvals from that host still land on `agent.audit`.

## Architecture / Software Components

Demo dataflow (this repo):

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
        SQL["Flink SQL<br/>latest-wins per entity"]
        AGENT["Flink Agents watchdog<br/>city-ops parent → domain sub-agents → HITL gate → executor"]
        ICE["Iceberg append<br/>observations · corridor · audit"]
    end
    FLUSS[("Fluss PK tables<br/>current state")]
    LAKE[("Iceberg on MinIO<br/>history")]
    subgraph Serve["console/ — TypeScript"]
        BFF["Express BFF<br/>Fluss lookups / Kafka · SSE · SLA math"]
        UI["React + MapLibre map"]
    end
    HUMAN(["Human decision<br/>Approve / Reject"])

    CAM & BUS & DOCKS & DISR --> ING --> K
    K --> SQL
    SQL --> FLUSS
    SQL -. "Kafka-only *_state" .-> BFF
    FLUSS --> BFF
    K --> AGENT
    FLUSS --> AGENT
    K --> ICE --> LAKE
    AGENT -- "agent.actions (PENDING_APPROVAL)" --> BFF
    BFF -- "agent.control" --> HUMAN
    HUMAN -- "APPROVED/REJECTED" --> AGENT
    AGENT -- "agent.audit" --> K
    BFF --> UI
```

The Fluss profile uses the solid Fluss path. The default Compose stack uses the Kafka-only `*_state` path.

| Component | Role |
| --- | --- |
| `ingest/` | TypeScript pollers: TfL JamCams (with S3 `Last-Modified` enrichment), BODS bus GPS, docks, disruptions → Kafka topics |
| Kafka | Raw observation, health, GPS, and `agent.actions` / `agent.control` / `agent.audit` topics. Kafka-only also keeps compacted current-state topics |
| Flink SQL | Latest observation per entity. Fluss profile upserts PK tables; Kafka-only writes compacted topics |
| Fluss | Current-state PK tables for cameras, docks, buses, trains, actions, and the other city entities |
| Lookup sidecar | HTTP point lookup, prefix lookup, scan, changelog follow, changelog tail, and a bounded live-action cache over those PK tables (`:8088`, Compose network only) |
| Iceberg on MinIO | Day-partitioned observation, corridor, and HITL audit history. The append job reads Kafka; History queries read Iceberg |
| Flink Agents watchdog | Freshness-SLA detector, city-ops parent with camera, mobility, transit, and emergency ReAct sub-agents, compact Trace Log with typed risk and similar past HITL notes, city-ops plus camera, corridor, mobility, transit, history, MCP-read, road-watch, fleet-freshness, and audit-context Skills, Fluss lookups plus MCP reads and JamCam vision, Mistral-backed (or stub/rule) recommender, HITL gate, executor |
| MCP city tools | Streamable HTTP on `:8092/mcp`: camera/dock/transit lookups, Ossie `city_metric`, corridor history, pending actions, HITL decide, audit tail |
| Pull agent | Keyless chat on `:8093/ask` over those MCP tools; ask-camera and ask-city Skills; camera answers cite the Ossie SLA |
| Camera replay | One Iceberg observation, classified by the agent detector, enters the ReAct join as a `replay-freshness` proposal |
| Governance stamp | `governance/policies.json`: MCP default-deny, and the same allow/tag on each agent card |
| Camera ask | Detail panel button calls MCP `city_camera_state` and shows freshness, Ossie, and the policy stamp |
| Express BFF + React/MapLibre | Real-time board: map, entity cards, agent activity with approval buttons |

On Cloudera, the same topology maps to Cloudera Flow Management (NiFi) for capture, Streams Messaging for transport, Streaming Analytics for transform, and Iceberg + Impala + SDX for serving and governance — see [docs/design.md §3–5](docs/design.md).

## Target Audience

- **Data engineers** — Kafka + Flink current-state patterns, CDC and enrichment
- **AI/agent engineers** — agents as stream jobs with auditable HITL control
- **Solution architects / SEs** — the Cloudera Streamhouse story in a vertical they can demo in 10 minutes

## Repository Structure

| Path | Description |
| --- | --- |
| `ingest/` | TypeScript pollers: TfL JamCams, BODS bus GPS, docks, disruptions → Kafka (unit-tested) |
| `flink/` | Flink SQL current-state jobs (`job.sql`, `job-fluss.sql`), Iceberg history append, submit scripts |
| `fluss/` | Fluss lookup sidecar and the Phase 0 PK spike |
| `iceberg/query/` | Flink SQL history sidecar for the console History panel |
| `semantics/` | Apache Ossie city model: governed SLA, metrics, and agent `ai_context` |
| `mcp/` | City MCP server: Fluss/Iceberg reads, HITL `agent_decide` write |
| `chat/` | Keyless pull agent over the MCP city tools |
| `agent/` | Watchdog agent: detector, city-ops parent, domain ReAct sub-agents, HITL gate, executor (+ Dockerfile, tests) |
| `console/` | TypeScript console: React + MapLibre UI, Express BFF, shared types (+ Dockerfile) |
| `tools/` | `e2e-check.sh`, `iceberg-timetravel.sh`, `validate-ossie.sh`, `mcp-call.sh`, `ask-city.sh`, and `fluss-baseline.sh` |
| `docs/` | Extended design documentation (`design.md`), what Fluss brings (`fluss.md`), the Fluss/Flink baseline (`fluss-baseline.md`), and the demo script (`demo-script.md`) |
| `assets/` | Diagrams and screenshots |
| `docker-compose.yml` | Full local stack: Kafka, Flink, ingest, agent, console |
| `METADATA.yaml` | Catalog metadata for the Cloudera blueprint website |

## Prerequisites

- **Docker + Docker Compose** (v2) — the entire stack is containerized; no Cloudera entitlement needed for the local demo.
- **API keys (all optional, free registration):**
  - [TfL Unified API](https://api-portal.tfl.gov.uk/) — `TFL_APP_KEY` (camera images, disruptions, TrackerNet)
  - [BODS](https://data.bus-data.dft.gov.uk/) — `BODS_API_KEY` (bus GPS)
  - [Mistral API](https://console.mistral.ai/) — `MISTRAL_API_KEY` (LLM-backed recommendations; the agent falls back to rule-based reasoning without it)
- **Tooling:** `git`, a modern browser; Node 20+ only if developing the console outside Docker.
- **For the Cloudera deployment path:** Cloudera on cloud with Streaming/Flow/Analytics entitlements — the mapping and migration plan are in `docs/design.md`.

## Hardware Requirements

| Deployment | Minimum |
| --- | --- |
| Local demo (Docker Compose) | 4 CPU · 16 GB RAM · 10 GB disk. The Fluss profile runs a 6 GB Flink TaskManager; leave headroom for Docker |
| Production (Cloudera Streaming/Analytics) | Right-sized per cluster; current state in Fluss PK tables or compacted Kafka topics, agent is a single checkpointed job |

## Documentation

- [`docs/design.md`](docs/design.md) — full design: Streamhouse definition distilled, gap analysis, Cloudera pillar mapping, reference architecture, Flink-Agents framing, demo program, run guide, Ossie semantic layer, the project MCP server, the §11 Flink Agents plan, the §12 Fluss/Flink performance track, and the §13 next phase for Ossie evaluation and the EU smart-city profile.
- [`docs/fluss.md`](docs/fluss.md) — what Fluss brings to this project: PK current state, lookups, changelog serving, restart behaviour, measured gains, and the paths that stayed on Kafka or Iceberg.
- [`docs/fluss-baseline.md`](docs/fluss-baseline.md) — phase 6.0 Fluss/Flink serving, checkpoint, and restart numbers, plus the 6.1–6.8 results: native lookups, Fluss GPS tables, changelog serving, camera PK changelog, PK-only SQL, event-time city context, partial updates, the lake-tiering decision, retain, log TTL, prefix lookup, changelog tail, and the remaining-leftover probe. Re-measure with `./tools/fluss-baseline.sh`.
- [`docs/demo-script.md`](docs/demo-script.md) — presenter recording cuts and a live duty walkthrough of the board.
- Data sources: [TfL JamCams](https://www.tfl.gov.uk/info-for/open-data-users/), [BODS](https://data.bus-data.dft.gov.uk/), [TfL Open Data licence](https://tfl.gov.uk/corporate/terms-and-conditions/open-data-policy) — console displays *Contains TfL Open Data (JamCams)* attribution.

## License

Apache License 2.0 — see [LICENSE](LICENSE).
