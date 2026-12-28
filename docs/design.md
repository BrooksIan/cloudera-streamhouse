# Cloudera Streamhouse

**Status:** Proposal draft · **Created:** December 2026 · **Owner:** Ian Brooks

> A reference architecture and demo program showing how **Cloudera Data Flow**, **Cloudera Streaming**, and the **Cloudera Data Platform (Public Cloud / anywhere)** satisfy the vendor-neutral **Streamhouse** definition — capture, transport, transform, govern, and serve the *current state* of the business continuously, at production service levels, where the data already lives.

---

## 1. The Streamhouse definition, distilled

Per the Streamhouse Working Group (Sept 15, 2026), a Streamhouse architecture:

| # | Requirement | What it means in practice |
|---|-------------|---------------------------|
| 1 | **Capture** | Change data capture from operational systems as events occur |
| 2 | **Transport** | Reliable, replayable event streams |
| 3 | **Transform** | Continuous stream processing — not periodic batch refresh |
| 4 | **Govern** | Policies, lineage, and quality applied continuously, everywhere |
| 5 | **Serve** | Low-latency serving of the *current state* to apps, analytics, and **agents** |
| 6 | **Production-native** | Engineered to production SLAs because critical systems depend on it |
| 7 | **Decentralized** | Meets data where it lives — no forced consolidation into a monolith |
| 8 | **Open** | Built on open source projects and open standards; no single vendor defines it |

The strategic hook: **requirement 5 names agents explicitly.** The current state of the business must be served to AI agents continuously — this connects the Streamhouse directly to the agentic work we've already built (agentic-360, once-only demo, governed agent tooling).

---

## 2. Gap analysis: why enterprises can't do this today

Most organizations run a **lambda-ish** estate:

- **Batch lakehouse** (nightly ETL → warehouse) — data is hours/days stale
- **Point-solution streaming** (Kafka cluster, single-use Flink jobs) — no governance, no catalog, no serving layer, unmanaged
- **CDC bolted on** as a one-off project per system — no shared lineage
- **Agents fed by RAG over stale snapshots** — the agent reasons about *yesterday's* business

The gap is not any single component — it's that capture, transport, transform, govern, and serve live in **five different products from four different vendors**, with governance either absent or retrofitted. That is precisely the space Cloudera occupies: one platform that spans all five stages, on-prem and cloud.

---

## 3. Cloudera mapping: every pillar, one platform

| Streamhouse pillar | Cloudera capability | Why it fits |
|---|---|---|
| **1. Capture (CDC)** | **Cloudera Flow Management (Apache NiFi)** — CDC processors for Oracle, SQL Server, Postgres, MySQL, mainframe; MiNiFi for edge devices | NiFi *goes to the data* (decentralization, req. 7): point captures at source, including edge and legacy, without disturbing the source system |
| **2. Transport** | **Cloudera Streams Messaging (Apache Kafka)** + Schema Registry + Streams Replication Manager | Replayable, schema-governed streams; SRM replicates topics across clusters/data centers/clouds — decentralized by design |
| **3. Transform** | **Cloudera Streaming Analytics (Apache Flink / Flink SQL)** | Exactly-once continuous processing; Flink SQL Iceberg sink lands *current state* into open tables — not a proprietary compute silo |
| **4. Govern** | **Shared Data Experience (SDX)** — Ranger (policy), Atlas (lineage), shared catalog | Governance follows the data across every cluster, environment, and cloud — this is Cloudera's unique answer to a decentralized architecture; no competitor governs streaming + batch + lake uniformly across hybrid |
| **5. Store (open formats)** | **Apache Iceberg** on Cloudera Observability/Ozone/HMS, Iceberg REST catalog | Open table format = open standard; CDC upserts give the table a *continuously current* state; no vendor lock on the data |
| **6. Serve** | **Impala** on Iceberg (low-latency SQL), **Cloudera Semantic Search**, materialized views, and Kafka consumers for apps; **AI Inference Service** for agents | Same governed table serves BI, search, and agents — no copies, no divergence |
| **7. Production SLAs** | CDP services with HA, autoscaling, Kubernetes-based delivery, unified operations | The same operational fabric runs streaming, batch, and serving — one SLA story |
| **8. Anywhere** | CDP Public Cloud + Private Cloud + data center — one control plane | "Meets data where it lives" is literally the Cloudera hybrid model |

---

## 4. Reference architecture

```mermaid
flowchart LR
    subgraph Sources["Where data lives (decentralized)"]
        DB[("Operational DBs<br/>Oracle / Postgres / SQL Server")]
        EDGE["Edge & IoT<br/>MiNiFi agents"]
        SAAS["SaaS / external feeds"]
    end

    subgraph Capture["1 · Capture — Cloudera Flow Management (NiFi)"]
        NIFI["CDC + route + enrich<br/>continuous ingestion"]
    end

    subgraph Transport["2 · Transport — Streams Messaging"]
        K[(Kafka topics<br/>Schema Registry)]
    end

    subgraph Transform["3 · Transform — Streaming Analytics"]
        FLINK["Flink SQL jobs<br/>joins · windows · dedupe"]
    end

    subgraph Govern["4 · Govern — SDX (everywhere)"]
        RANGER["Ranger policies"]
        ATLAS["Atlas lineage"]
        CATALOG["Iceberg REST catalog"]
    end

    subgraph Serve["5 · Serve current state — open formats"]
        ICEBERG[("Apache Iceberg<br/>continuously current tables")]
        IMPALA["Impala<br/>low-latency SQL"]
        SEARCH["Semantic Search"]
    end

    subgraph Consumers["Production apps & agents"]
        APPS["Business apps"]
        BI["Analytics / BI"]
        AGENT["AI agents<br/>Inference Service"]
    end

    DB --> NIFI
    EDGE --> NIFI
    SAAS --> NIFI
    NIFI --> K
    K --> FLINK
    FLINK --> ICEBERG
    K --> APPS
    RANGER -.-> NIFI & K & FLINK & ICEBERG & IMPALA
    ATLAS -.-> NIFI & K & FLINK & ICEBERG
    CATALOG -.-> ICEBERG
    ICEBERG --> IMPALA --> BI
    ICEBERG --> SEARCH --> AGENT
    IMPALA --> AGENT
    AGENT --> APPS
```

The key property: **one governed path from event to agent.** A row updated in Oracle at T+0ms is a CDC event, a Kafka message, a Flink-computed upsert, an Iceberg row, and an answer an agent can act on — under the same Ranger policy and Atlas lineage the whole way.

---

## 4b. Flink Agents: the agent as a stream job, not a bystander

Prior art (`campossalex/streamhouse`, reviewed Dec 2026) runs the agent *outside* the pipeline: Claude connects over MCP and **pulls** from Fluss/Trino on demand. That works for exploration, but the agent is a bystander — it only sees events when someone asks.

**Ratatoskr** (`FlinkDockerWithAgents` — our Cloudera Blueprint for Apache Flink Agents) shows the other model: agents defined as `@action` / `@tool` graphs **running as Flink jobs inside the data plane** — event-driven, stateful (keyed state, checkpoints, exactly-once), always-on. In the Streamhouse this becomes:

```mermaid
flowchart LR
    K[(Kafka stream<br/>current-state events)] --> FA["Flink Agent job<br/>@action: classify → decide → act"]
    FA -->|keyed state| ST["Checkpoints / savepoints<br/>production SLA"]
    FA -->|tool: enrich| LLM["LLM tool call<br/>Inference Service"]
    FA -->|decision event| D[(Kafka topic<br/>agent decisions)]
    FA -->|audit row| I[("Iceberg<br/>append-only decision log")]
    D --> APP["Production apps<br/>/ console / HITL gate"]
```

Why this is the differentiator for the Cloudera story:

1. **Agents meet the definition's SLA bar.** A Flink Agent job is just a job on the same runtime, ops fabric, and SDX governance as every other stream — checkpointed, restartable, monitored. A pull-based MCP agent is a pet process; a Flink Agent is production-native (requirement 6).
2. **Event-driven, not poll-driven.** The agent reacts to the QC-status change within milliseconds of the CDC event — no RAG-over-a-snapshot, no cron.
3. **The Ratatoskr patterns carry over directly**: phased/gated actions with human-in-the-loop approval (recommend → approve → heal), agent catalog + manifest, Control API, and the Agent Designer/Studio dashboard — reuse as the streamhouse console.
4. **Hybrid agents.** Both models coexist: Flink Agents act on streams (push); the governed chat agent (agentic-360 pattern) serves users on demand (pull) — over the same governed tables. The MCP lab from the community workshop is the pull-side sketch.

Phase 2.5 landed the first cut: camera proposals rewrite through ReActAgent with Fluss lookups. Shared MCP reads, four-domain ReAct, Iceberg history tools, corridor vision, the 5.9 `@action` graph, 5.10 domain sub-agents, the 5.11 console Trace Log, and the 5.12 decision-model / vector-memory / Skill pack are in §11.

**Lab translation map** (community workshop → this project):

| Community lab (open source) | This project (Cloudera) |
|---|---|
| Fluss PK tables (current state) | HBase/Phoenix current-state serving (agentic-360 pattern) or Flink keyed state |
| Fluss log → Iceberg tiering | Flink SQL Iceberg sink / managed Iceberg tables |
| Polaris REST catalog | Cloudera Iceberg REST catalog |
| Trino / CloudBeaver | Impala |
| Claude via MCP (pull) | Governed chat agent (pull) **+ Flink Agents (push)** |
| — (no governance lab) | **SDX: Ranger policy + Atlas lineage across the whole path** |
| — (no production story) | **Flink Agents as checkpointed jobs with gated actions (Ratatoskr)** |

---

## 5. Why Cloudera (not just a Kafka + Flink stack)

1. **Governance is the moat.** Anyone can run Kafka + Flink + Iceberg. Nobody else runs SDX governance uniformly across streaming, batch, and serving, across hybrid clouds. For regulated industries (public sector, finance, healthcare — our SE focus), requirement 4 is the deal-breaker that point stacks fail.
2. **Decentralized is native, not aspirational.** NiFi/MiNiFi at the edge, Kafka replication across environments, one catalog over dispersed data — "meet data where it lives" without a big-bang consolidation.
3. **Open where it matters.** Kafka, Flink, NiFi, Iceberg, Ranger, Atlas are all Apache projects. We can honestly claim alignment with the vendor-neutral definition — the working group would expect nothing less.
4. **Agents are first-class consumers.** Inference Service + Semantic Search + governed tables = agents acting on the *current* state, with audit and scope control — extending our agentic-360 and once-only patterns from static tables to live streams.

---

## 6. Proposed demo program

Follow the AMP-demo playbook we've used successfully (once-only, agentic-360):

| Phase | Deliverable |
|---|---|
| **0** | Proposal + this architecture doc; align terminology with the working-group definition |
| **1** | Local Docker pipeline: NiFi (CDC from a sample Postgres) → Kafka → Flink SQL → Iceberg table; prove sub-second staleness |
| **2** | Serving layer: Impala/Spark queries over the live Iceberg table; staleness dashboard (batch vs stream) |
| **3** | Agent on top: governed chat agent for on-demand questions (pull) **plus a Ratatoskr-pattern Flink Agent job reacting to stream events (push)** — scope-enforced tools, gated actions, audit trail |
| **4** | SDX story: Ranger policies + Atlas lineage over the whole path (screenshots/docs for SE enablement) |
| **5** | AMP packaging: `cloudera-streamhouse` demo project with catalog metadata, runbook, 6-language console where applicable |

### Example end-to-end demo scenario
A vehicle-manufacturing thread (consistent with our 360 use case): **a QC status changes on the line → CDC event → Kafka → Flink recomputes "vehicles currently quarantined" → Iceberg upsert. Two agents light up: a Flink Agent job reacts to the event in-line (classifies the failure, drafts a disposition, holds it at a HITL gate) and the chat agent answers "which GT builds are quarantined right now?" with a freshness guarantee** — versus the same question answered from a nightly batch (stale, wrong).

---

## 6b. Demo console: the city current-state board (TypeScript-only)

The console's single job is to let the audience watch one causal chain happen live:
**stream event → agent decision → governance check → human approval → action**.
Everything on screen answers: *does the agent see the city's current state, governed, in real time?*

Streamlit is deliberately **not** part of this project. The once-only demo needed it only
because CML engine images ship no Node.js; this demo runs where we control the runtime
(and the Step 1 Node-provisioning code from the once-only demo drops in unchanged if we
ever target a hardened engine). One stack, `npm run dev`, one build artifact.

### Stack

| Layer | Choice | Why |
|---|---|---|
| Frontend | React 18 + TypeScript + Vite | same toolchain as the once-only console — proven |
| Map | MapLibre GL JS (OSS, no token) | 889 cameras as a GeoJSON source; city-scale scatter |
| BFF | Node/Express | owns current-state reads (Fluss lookups on the Fluss profile, Kafka consumers on the default stack), freshness math, license enforcement, HITL path |
| Real-time | SSE from BFF (`EventSource`) | ~1 event/5 min per camera + agent events; simpler than WebSockets |
| Shared types | `packages/types` workspace | feed cards / HITL gates type-checked against actual Kafka payload schemas |
| Charts | uPlot or hand-rolled SVG | fleet sparklines; 889 points is trivial |

### Main screen — one operational view, three panels

```
┌─────────────────────────────────────────────────────────────┐
│  HEADER: corridor filter · SLA clock · live/paused toggle   │
├──────────────────────────┬──────────────────────────────────┤
│                          │  AGENT ACTIVITY FEED             │
│  MAP (889 cameras)       │  event → evidence → suggested    │
│  color = freshness state │  action → [Approve] [Reject]     │
│  green fresh / amber     │  reasoning trace (collapsible)   │
│  stale >10m / red dead   │  governance stamp per card       │
│  click → camera detail   │                                  │
├──────────────────────────┴──────────────────────────────────┤
│  FRESHNESS / SLA STRIP: fleet % fresh · p95 staleness ·     │
│  SLA-breaching cameras (live sparklines)                    │
└─────────────────────────────────────────────────────────────┘
```

**Map panel** — the Fluss/HBase current-state table rendered. Color encodes *freshness
state*, not traffic volume. Click a camera → detail: live JPEG (via BFF proxy), capture
age ticking live, view direction, observation sparkline.

**Agent activity feed** — every Flink Agent action as a card: structured facts first
(camera id, timestamps, SLA rule triggered), reasoning collapsible below, and the
**governance stamp** (which Atlas tags / Ranger policies were evaluated). Consequential
actions hold at a **HITL gate** (recommend → approve → act, the Ratatoskr phasing).
Agents speak in evidence, not prose — public-sector reviewers trust receipts, not chatty LLMs.

**Freshness/SLA strip** — the one number that proves the architecture: fleet % within
freshness SLA, p95 staleness, cameras breaching. This is the screen you point at when
someone asks "why not just batch?" (It replaces the community workshop's Grafana board
with something an executive reads.)

### Topic → UI bindings

| Stream / table | UI element |
|---|---|
| `jamcam.observations` (Kafka) | raw camera feed; Kafka-only serving still consumes compacted `camera_state` |
| `fluss_camera_state` (Fluss PK) | map dot color, camera detail capture-age on the Fluss profile |
| `jamcam.health` (Kafka) | red/amber states, SLA strip breach count |
| current-state table (PK = camera_id) | initial map paint on page load |
| Iceberg observations | sparklines, corridor trend overlay |
| `agent.actions` (Kafka) | activity feed cards |
| `agent.control` (Kafka) | Approve/Reject writes — the human decision is itself a stream event |

### What the BFF must own (why the UI never talks to Kafka directly)

1. **Image proxy** — attaches the TfL attribution header and can refuse requests that
   violate a license tag. Governance visible in the network tab.
2. **HITL path** — Approve/Reject publishes to `agent.control`, which the Flink Agent
   job consumes. Approval, rejection, and actor identity are auditable stream events,
   not UI state.

### Design rules

- Dark, dense, TMC control-room aesthetic — reads as production, not prototype
  (the production-SLA pillar, made visible).
- No video playback. Stills with a ticking age counter make staleness visceral;
  video hides it.
- Every state change animates in stream order: map dot flips first, feed card second —
  the audience sees data → decision → governance → approval as one chain.

---

## 7. Open questions

1. Target audience first: public-sector/federal (our kit focus) or manufacturing/360 (our demo data)?
2. Demo data volume — is the FLATROCK seed data reusable, or do we need a change-data generator?
3. Should the agent layer surface the **staleness/freshness** metadata itself (a trust feature worth demoing)?
4. Which Cloudera runtime do we demo on — CDF in CDP Public Cloud, or a pure local Docker stack for Phase 1–3?

---

## 8. References

- Streamhouse Working Group definition (approved 2026-09-15) — vendor-neutral, open term
- Cloudera: Flow Management (NiFi), Streams Messaging (Kafka), Streaming Analytics (Flink), SDX, Iceberg + Iceberg REST catalog, Impala, AI Inference Service
- Prior art in this workspace: `agentic-360`, `cloudera-once-only-demo`, `governed-agent-toolkit`, `CDF_SensorAlert`, `FlinkDockerWithAgents`

---

## 9. Running the demo (this repo)

A fully local smart-city stack is in this repository: real TfL JamCam data →
Kafka → Flink SQL → current state → console. The default Compose file is
Kafka-only. The Fluss profile is the current-state path for History, MCP,
Ossie, and chat.

```
docker compose up -d        # kafka + flink + ingest + agent + console
./tools/e2e-check.sh        # end-to-end verification (should print E2E PASS)
open http://localhost:8200  # city current-state board
```

Fluss profile. Export the serving flags first: `.env` does not set them.

```
export FLUSS_SINK=1 CAMERA_STATE_SOURCE=fluss
docker compose --profile fluss up -d --build
./tools/e2e-check.sh        # also asserts BFF restart preserves camera state
./tools/iceberg-timetravel.sh   # Phase 3: yesterday's corridor verdicts
# Phase 4: open http://localhost:8200 → HISTORY → Corridor post-mortem / Approval audit
# Ossie: click the SLA clock → governed streamhouse_city definition
./tools/validate-ossie.sh
```

Components:

| Path | What it is |
|---|---|
| `ingest/` | TypeScript poller: TfL JamCam API → `jamcam.observations` / `jamcam.health` (Kafka). Enriches every observation with the image's S3 `Last-Modified` — the API's `modified` stamp is sticky and does not track captures. Unit-tested (`npm test`). |
| `flink/sql/job.sql` | Kafka-only Flink SQL job: latest observation per camera → `camera_state` (compacted topic = current state). Submitted by `flink/submit-job.sh`. |
| `flink/sql/job-fluss.sql` | Fluss-profile Flink SQL job: upserts PK tables from the raw Kafka feeds. `FLUSS_PARTIAL=0` selects `job-fluss-full.sql`. |
| `fluss/lookup/` | HTTP lookup, prefix lookup, scan, changelog follow, and changelog tail sidecar over the Fluss PK tables. |
| `console/` | TypeScript-only console (React + MapLibre + Express BFF, no Streamlit). On the Fluss profile the BFF reads Fluss through the lookup sidecar and follows changelogs after the cold scan. Kafka-only keeps the Kafka consumers. The BFF still owns freshness/SLA math, SSE push, and the TfL image proxy with enforced attribution. |
| `tools/e2e-check.sh` | Cold-start verification: broker health, ingest flow, Flink current state, BFF fleet stats + SLA math, SSE, image proxy. |

Data notes (verified live 2026-12-16): 889 cameras, ~764 available, all geo-coded,
images refresh ~5 min. Freshness SLA default 10 min, governed in
`semantics/city-semantics.ossie.yaml` (`FRESHNESS_SLA_MS` remains an override).

### Phase 3 (implemented): the watchdog agent

`agent/` adds the agent as a stream job on the same Flink cluster (PyFlink 2.3,
checkpointed, single StatementSet job with three Kafka sinks):

- **Detector** (keyed by camera): classifies freshness-SLA breaches against the live
  observation stream, throttles per camera, drafts a recommendation (Mistral when
  `MISTRAL_API_KEY` is set, rule-based otherwise), and holds every consequential
  action at a HITL gate on `agent.actions` (`PENDING_APPROVAL`).
- **Executor**: consumes `agent.control`; only APPROVED decisions execute (→
  `EXECUTED` + audit record on `agent.audit`). REJECTED decisions are recorded, never
  acted on. The agent cannot act without a human approval event — the Ratatoskr
  recommend → approve → act phasing.
- **Console**: the agent-activity panel is now live — cards with evidence, the
  governance-visible recommendation, and Approve/Reject buttons. The decision is
  published to `agent.control` by the BFF, so the human decision is itself an
  auditable stream event.

Framework note: Phase 5.12 is implemented. With `FLUSS_SINK=1` camera
observations run through Apache Flink Agents 0.4.0 (`CityOpsAgent`): classify
and throttle in short-term memory, then a camera, mobility, transit, or
emergency ReAct sub-agent drafts the ticket. Corridor tickets also ask the
camera sub-agent for stills ahead. Each draft stamps a typed risk score from
the decision model and one similar HITL note from Chroma. The city-ops Skill
packages the Ossie SLA and the HITL write path. Camera, corridor, mobility,
transit, history, MCP-read, road-watch, fleet-freshness, and audit-context Skills sit beside it on the ReAct children. Detector, executor, and the
HITL gate stay in the framework-free modules; `AGENT_RUNTIME=framework`
restores the pre-2.5 wrapper.
Without `MISTRAL_API_KEY` a local OpenAI-compatible stub still drives the ReAct
tool loop so the keyless demo produces a real lookup trace.

### Phase 3 (implemented): Iceberg history tier

`--profile fluss` now also starts MinIO, a Postgres JDBC catalog, and a Flink
SQL append job. Kafka observations, corridor verdicts, and HITL audit rows land
in day-partitioned Iceberg tables on the warehouse. `tools/iceberg-timetravel.sh`
queries yesterday's corridor verdicts. The live console still reads Fluss.
The warehouse keeps yesterday and today, expires snapshots after an hour, and
rewrites the tables on submit so streaming commits do not pile up metadata.
Phase 6.8 tried Fluss 1.0 lake tiering into this warehouse and kept the append
job: the lake plugin is pinned to Iceberg 1.10.1, History runs Iceberg 1.12.0,
and the live Fluss tables are current-state PK rows rather than an observation
log. Details are in [`fluss-baseline.md`](fluss-baseline.md).

### Phase 4 (implemented): console History panel

`--profile fluss` also starts `iceberg-query`, a Flink SQL sidecar on the same
cluster. The BFF proxies `/api/history/*` to that sidecar. The console History
panel runs the two scripted beats without typing SQL: corridor post-mortem
("Why was the corridor blocked at 14:05?") and approval audit ("Show every
action the officer approved this week"). Camera and corridor 24 h queries use
the same path. The sidecar caches a successful payload for 60 s so camera
ReAct `agent_audit_tail` reads and the History beats share one Flink SQL
client run. Iceberg still consumes history; the live board still reads Fluss.
No Trino sidecar in this cut.

### Ossie (implemented): governed semantic layer

`semantics/city-semantics.ossie.yaml` is the Apache Ossie 0.3.0.dev0 model over
the Fluss current-state tables and Iceberg history tables. It declares the
freshness SLA, corridor verdicts, and HITL audit metrics once. The agent
detector, Mistral/ReAct drafting prompts, console SLA strip, MCP, and pull
agent evaluate that file. `freshness_sla_breach` uses `freshness_sla_ms()`.
`./tools/validate-ossie.sh` runs the spec validator. Click the SLA clock
on the board for the governance beat: the drawer shows live metric values
from the same SQL MCP `city_metric` returns. No new containers.

---

## 10. Next phase: Fluss current-state tier + Iceberg history tier

**Status:** Phases 0–4, Ossie, MCP, and the §12 Fluss/Flink performance track implemented · **Owner:** Ian Brooks · **Created:** December 2026

### 10.1 Motivation

The demo's core trick is "current state per entity" — newest-wins per camera,
dock, appliance, agent action. Today that is implemented three separate ways,
each with a structural weakness:

| Concern | Today | Problem |
|---|-------|---------|
| Current state for Flink jobs | compacted Kafka topics | no point lookups, no partial updates, TTL by hand |
| Current state for the BFF | in-memory `Map`s | lost on restart; unbounded replays OOM'd the BFF twice |
| History / audit | raw topics retained on disk | not queryable with SQL, no compaction, no time travel |

**Apache Fluss** (streaming storage: primary-key tables with upserts, point
lookups, Flink-native reads/writes) addresses rows 1–2 natively. **Iceberg**
(compacted, partitioned, time-travel-able tables on S3/MinIO) addresses row 3.
The serving and architecture summary is in [`fluss.md`](fluss.md).
Together they complete the streamhouse story this demo argues for: *Fluss is
the operational current-state store, Iceberg is the analytical lakehouse, one
Flink pipeline writes both* — the streaming-plus-lakehouse, one-copy-of-truth
architecture the platform sells, demonstrated live.

### 10.2 Proposed tables

**Fluss (current-state tier, primary-key tables)** — Flink jobs upsert, BFF
point-reads:

```sql
fluss_camera_state    (camera_id PRIMARY KEY, common_name, lat, lon,
                       freshness, staleness_ms, updated_ts)
fluss_corridor_state  (segment_id PRIMARY KEY, verdict, verdict_age_ms,
                       disruption_id, workzone_dist_m, updated_ts)
fluss_appliance_state (appliance_id PRIMARY KEY, call_sign, lat, lon,
                       status, incident_id, speed_kph, updated_ts)
fluss_incident_state  (incident_id PRIMARY KEY, type, address, lat, lon,
                       assigned, status, opened_at)
fluss_dock_state      (dock_id PRIMARY KEY, bikes, empty_docks, total_docks,
                       state, updated_ts)
fluss_transit_state   (line_id PRIMARY KEY, status, reason, disrupted,
                       updated_ts)
fluss_agent_action    (action_id PRIMARY KEY, entity_id, kind, evidence,
                       recommendation, status, actor, updated_ts)
```

**Iceberg (history tier)** — a Flink append job lands the
same streams as Iceberg tables on local MinIO/S3. Phase 6.8 left Fluss lake
tiering unused. The tables are:

```sql
iceberg_camera_observations  -- every observation, partitioned by day
iceberg_corridor_history     -- every verdict transition, partitioned by day
iceberg_agent_audit          -- the immutable HITL trail, partitioned by day
```

### 10.3 What changes where

- **Flink jobs** — current-state INSERT sinks become Fluss upserts (connector
  swap; detector logic untouched). Agent job dual-writes
  `agent.actions`/`agent.audit` into `fluss_agent_action`.
- **BFF** — in-memory Maps replaced by Fluss point lookups with a short cache.
  Deletes the entire bounded-store/prune/supersede machinery built for the OOM
  fix, and removes the replay-blast-radius bug class. Biggest LOC reduction.
- **Ingest** — unchanged; raw events stay in Kafka. Fluss only takes over the
  state tables, so a Fluss outage cannot take down the ingest path.
- **New containers** — fluss-coordinator, fluss-tablet-server, MinIO (~+2 GB
  RAM local budget; single tablet server).
- **Console** — History panel: "this camera's state" / "corridor verdicts,
  last 24 h" via Flink SQL over Iceberg, plus the corridor post-mortem and
  approval-audit beats. No new query engine in the first cut (Trino sidecar
  is a follow-up if needed).

### 10.4 Demo beats this unlocks

- *"Why was the corridor blocked at 14:05?"* → time-travel query on
  `iceberg_corridor_history`.
- *"Show every reroute the officer approved this week"* → SQL over
  `iceberg_agent_audit`.
- *"Replay yesterday's camera freshness through the agent"* → Iceberg read
  back into the stream.

### 10.5 Build plan (phased; demo stays intact at every boundary)

Each phase lands something demonstrable and commits. The stack runs
Kafka-only until each phase flips its switch; every phase ends with
`e2e-check.sh` PASS and a clean `docker compose up -d` from scratch.

| Phase | Scope | Effort | Exit criteria |
|---|-------|--------|---------------|
| **0 — Spike** | Fluss coordinator + tablet containers; stock connector on our Flink 1.20 arm64 cluster; scratch PK table round-trip | ½ d | upsert + point lookup work on the existing cluster, jobs fit in 2 slots. **Decision gate: if the connector cannot run, stop here and record why** |
| **1 — Vertical slice** | **Implemented.** `fluss_camera_state` end-to-end: current-state job dual-writes (Kafka + Fluss), BFF reads via the lookup sidecar behind `CAMERA_STATE_SOURCE=fluss\|kafka` | 1 d | e2e PASS; BFF restart preserves camera state; console indistinguishable |
| **1.5 — Flink 2.x bump** | **Implemented.** Cluster upgraded 1.20 → 2.3.1: `agent/Dockerfile` (`flink:2.3.1`, `apache-flink==2.3.1`, Python 3.12), connector pins in `init-lib.sh` (Kafka `5.1.0-2.3`, Fluss `fluss-flink-2.3-1.0.0`), compose image tags. Kafka-only e2e stayed separate from the Fluss spike. Flink 2.3 keeps the first row when one `INSERT ... VALUES` repeats a primary key, so `fluss/spike.sql` writes the two CAM-1 upserts as sequential statements | ½ d | SPIKE PASS on Flink 2.3.1; Kafka-only e2e PASS; 65 agent tests green |
| **2 — Full migration** | **Implemented.** Remaining PK tables dual-written to Fluss (disruption, weather, air, dock, transit, appliance, incident, agent_action, corridor). BFF reads those tables through the lookup sidecar when `CAMERA_STATE_SOURCE=fluss`; live GPS and rail geometry stay on Kafka. Kafka replay prune remains on the rollback path. Fluss action serving keeps live pending decisions plus the newest `MAX_AGENT_ACTIONS` resolved rows | 1 d | e2e PASS; BFF restart preserves camera/dock/transit/appliance state; corridor loop PASS; BFF memory ~52 MiB |
| **2.5 — Flink Agents adoption** | **Implemented.** Camera proposals run under Apache Flink Agents 0.4.0: `pip install flink-agents==0.4.0` in the PyFlink image, built-in `ReActAgent`, Fluss `lookup_camera` / `lookup_weather` tools, Mistral via the OpenAI-compatible chat connection. PyFlink jobs register the Agents JARs themselves; the fat dist JAR stays out of `lib` because it shadows Fluss catalog classes. `classloader.parent-first-patterns.additional: org.apache.fluss.` keeps the cluster Fluss connector and the Agents-bundled Fluss classes on one loader. Keyless mode uses `react-stub`. HITL gate unchanged: the terminal act stays a `PENDING_APPROVAL` proposal on `agent.actions`. `AGENT_RUNTIME=framework` keeps the pre-2.5 wrapper | ½ d | agent job runs under the Flink Agents runtime; ReAct trace shows real Fluss lookups as tool calls; 72 tests green; e2e PASS; approval flow unchanged end to end |
| **3 — Iceberg tier** | **Implemented.** MinIO-compatible warehouse (`pgsty/minio`, official `minio/minio` images are unpublished) + JDBC catalog; Flink SQL append job lands `iceberg_camera_observations`, `iceberg_corridor_history`, and `iceberg_agent_audit` from Kafka. Fluss 1.0 lake tiering stays unused: it is pinned to Iceberg 1.10.1, needs `table.datalake.enabled` on the current-state PK tables, and would not produce the append-history tables in §10.2. Phase 6.8 retried that lake path and kept this append job. Day partitions, yesterday+today data window, 1-hour snapshot retention, compact rewrite on submit. A just-started demo seeds yesterday's corridor verdicts so the time-travel exit can run on day one. Iceberg consumes, never serves | 1 d | time-travel query returns yesterday's corridor verdicts |
| **4 — Demo surface** | **Implemented.** Console History panel (camera/corridor → 24 h of changes); scripted beats: corridor post-mortem, approval audit. Flink SQL sidecar `iceberg-query` serves the beats; BFF proxies `/api/history/*`. Live console still reads Fluss. No Trino in this cut | ½ d | both beats run from the console without typing SQL |
| **Ossie — semantic layer** | **Implemented.** `semantics/city-semantics.ossie.yaml` over the Fluss and Iceberg tables; spec validator; `ai_context` loaded into Mistral/ReAct drafting; SLA strip and detector share the governed 10-minute threshold. No new containers | ½ d | validator PASS; `/api/semantics` serves the model; SLA clock opens the governance beat |

**Total:** ~4½ days, 6 commits.

**Rollback at every layer:** `CAMERA_STATE_SOURCE`-style flags mean phases 1–2
revert with an env var; phases 3–4 are purely additive (Iceberg consumes,
never serves).

**Explicitly out of scope:** Kafka topic re-architecture, agent detector logic
changes, multi-node deployments, Trino.

### 10.6 Known risks

- Fluss docker images + Flink connector version pinning; arm64 image
  availability (the PyFlink wheel pain we already know) — de-risked by Phase 0
  and the Phase 1.5 Flink 2.3.1 bump (`fluss-flink-2.3-1.0.0`, Kafka `5.1.0-2.3`).
- Local memory budget: +3 containers (~2 GB). Mitigation: single tablet
  server, minimal MinIO. Phase 3 raises the TaskManager to 4 slots / 6 GB and
  stores checkpoints on a shared filesystem volume so ReAct state can exceed
  the 5 MB JobManager checkpoint cap.
- Fluss tiering coverage of the audit stream may be partial → fallback is the
  explicit Flink append job in Phase 3. Phase 3 uses that append job for all
  three history tables. Phase 6.8 confirmed the lake plugin cannot share this
  cluster's Iceberg 1.12.0 History runtime, so the append job stays.

### 10.7 Apache Ossie semantic layer

**Status:** Implemented · **Source:** https://ossie.apache.org/ —
formerly Open Semantic Interchange, Apache Incubator since July 2026.

Ossie is a vendor-neutral **specification** (declarative YAML, not runtime
infrastructure) for semantic metadata — datasets, fields, metrics, dimensions,
relationships — with an explicit `ai_context` block designed for LLM grounding.
Its premise: agents hallucinate when they guess at business logic, so
definitions should be governed, versioned, and shared rather than buried in
application code.

The agent's semantics used to be implicit — "what counts as stale" lived in
`detector.py` and an env var. The Fluss/Iceberg tables of §10 now have an Ossie
model that points at them. The sketch below is the original proposal; the
landed model uses the actual table columns and portable `DATEDIFF` expressions:

```yaml
datasets:
  - name: camera_state
    source: fluss.fluss_camera_state
    ai_context:
      instructions: "Live freshness state of TfL traffic cameras; use for corridor checks"
    fields:
      - name: staleness
        expression: { sql: staleness_ms }
      - name: freshness_sla_breach
        expression: { sql: staleness_ms > 600000 }
    metrics:
      - name: fleet_fresh_pct
        expression: { sql: AVG(CASE WHEN freshness = 'fresh' THEN 1.0 ELSE 0 END) }
```

What that buys:

1. **One definition everywhere** — "SLA breach" is defined once; the agent, the
   console SLA strip, and any BI tool inherit it. No drift between what the
   agent flags and what the dashboard shows.
2. **Agent portability** — swap the Mistral-backed drafting for another model
   or vendor agent; it reads the same governed `ossie.yaml`. Reinforces the
   no-lock-in pillar of the streamhouse argument.
3. **A governance demo beat** — "the agent doesn't invent what *stale* means;
   here is the governed, versioned, auditable definition, shared with the BI
   layer."

**Landed:** `semantics/city-semantics.ossie.yaml` over the §10 tables (seven
metrics), validated with the spec validator (`./tools/validate-ossie.sh`),
`ai_context` loaded into the Mistral/ReAct drafting prompt, SLA read by the
agent and console from the same file, governance beat on the SLA clock. No new
containers. Query-engine compliance tests in the Ossie repo apply to engines,
not to this model document. Further Ossie use — evaluating those metrics,
widening the model, and grounding History and chat — is §13.

**Ordering:** strictly after §10 Phases 3–4 — the semantic layer needs the
Fluss/Iceberg tables to point at.

### 10.8 Project MCP server: the city as tools

**Status:** Implemented · **Source idea:** December 2026

Give the project its own MCP (Model Context Protocol) server so ANY MCP host —
this coding agent, Claude, Agent Studio agents, a customer's copilot — gets the
city as governed tools, instead of scraping the console's HTTP API or querying
Kafka by hand:

- `city_camera_state(camera_id)` — Fluss point lookup, live freshness state, and prefix lookup of that camera's action tickets
- `city_dock_state` / `city_transit_state` — same pattern, remaining PK tables
- `city_corridor_history(segment_id, as_of)` — Iceberg time-travel query
- `agent_pending_actions()` — open `PENDING_APPROVAL` proposals with evidence
- `agent_decide(action_id, approve, reason)` — writes the human decision to
  `agent.control` (the ONLY write tool; every call lands on `agent.audit`)
- `agent_audit_tail(n)` — recent HITL decisions for the audit story

Design notes:

1. **One sidecar, two consumers.** The Phase 1 point-lookup problem (BFF is
   TypeScript; Fluss clients are Java/Python) is solved by `fluss/lookup`,
   a Python HTTP sidecar over the PK table. The MCP server can reuse those
   same handlers (stdio/SSE) — MCP is a thin schema layer over the sidecar.
2. **Governance stays in the data plane.** Read tools are broad and cheap;
   the single write tool routes through the existing HITL gate, so an external
   agent can propose or approve nothing that bypasses `agent.audit`. This is
   the governed-agent-toolkit pattern (scope-enforced tools, typed refusals,
   audit trail) applied to the streamhouse.
3. **Demo beat it unlocks:** "ask any MCP-connected agent about camera X" —
   the model answers from live current state, cites staleness evidence, and
   the approval it requests is auditable like every other decision. No console
   required.

**Landed:** `mcp/` Streamable HTTP server on `:8092/mcp` (stdio via
`python server.py --stdio`). Tools call `fluss/lookup` and `iceberg/query`.
`agent_decide` posts to the BFF HITL gate, which publishes `agent.control`;
the executor still writes `agent.audit`. `--profile fluss` starts the sidecar.
`./tools/mcp-call.sh city_camera_state '{"camera_id":"..."}'` is the demo beat:
ask any MCP-connected agent about camera X.

**Effort:** ~1 day after Phase 2 (the sidecar exists; MCP framing + tool
schemas + governance beat are incremental).

### 10.9 Pull / chat agent

**Status:** Implemented

A keyless host on `:8093/ask` is the pull side of the hybrid agent model. It
does not talk to Fluss or Iceberg itself. Each question maps to one MCP tool.
The ask-camera Skill maps one JamCam question to `city_camera_state`. The
ask-city Skill maps transit, docks, road watch, fleet freshness, corridor
14:05, replay, pending, and audit each to one MCP tool. Camera answers cite
freshness and the Ossie SLA. A rail line name, `line <id>`,
or `bus <route>` calls `city_transit_state`. Three read-only scans sit on the
same lookup sidecar. `city_road_watch` names closures with no camera within
750 m, closures on a dead or stale camera, and roads with two or more dead
cameras. `city_metrics` and `city_metric` evaluate the Ossie metric SQL.
`city_fleet_freshness` cites those same `sla_breach_count` and `fleet_fresh_pct`
values and names the five oldest cameras. `city_metric` stays off `/mcp/read`.
`city_mobility_watch`
lists empty and full docks, disrupted rail lines, and a short bus-diversion
count. The console ROAD WATCH button calls `city_road_watch`. `approve` /
`reject` plus an action id calls `agent_decide`, so the write still lands on
`agent.control` and `agent.audit`.

```bash
./tools/ask-city.sh "What is the freshness of JamCams_00001.01403?"
```

### 10.10 Replay yesterday's camera freshness

**Status:** Implemented

One Iceberg observation is classified with the same detector the Flink agent uses (`staleness = ingested_at − capture_ts` against the Ossie SLA) and published as a single `replay-freshness` proposal. In the Fluss profile the proposal enters `agent.replay`, the Agents job looks up the live camera PK and yesterday's Iceberg row, then writes `agent.actions` and `fluss_agent_action`. Kafka-only still writes `agent.actions` directly. It is not written back onto `jamcam.observations`, so the live camera PK row stays on the current capture.

Yesterday's latest row is preferred. If that partition is empty, the earliest row in the history window is used. The pull agent asks for it:

```bash
./tools/ask-city.sh "Replay yesterday's freshness of JamCams_00001.01403"
```

### 10.11 Governance stamp

**Status:** Implemented

`governance/policies.json` is the local Ranger policy and Atlas tag set. First match wins, and the last rule is default deny. MCP evaluates the tool name before it runs: reads of current state, Iceberg history, and the HITL queue are allowed; `agent_decide` is the only write. Anything else returns `denied by policy deny-default` and does not call a sidecar.

The console stamps the same decision on every agent card (`ALLOW city-current-read`, `ALLOW city-history-read`, and the Atlas tags). The stamp is computed when the feed is served. It is not a new column on the Fluss action table.

### 10.12 Camera ask on the console

**Status:** Implemented

The camera detail panel has one read-only button, **Ask about this camera**. The BFF calls MCP `city_camera_state` and shows freshness, the Ossie citation, and the governance stamp. There is no free-text box and no path that triggers the Flink agent or writes `agent.control`. Compose points the BFF at `http://mcp:8092/mcp`. If that service is down, the button reports the failure and the rest of the console keeps serving.

### 10.13 Bus route for the open vehicle

**Status:** Implemented

Opening a bus draws that line only. The BODS poll asks for Greater London, so buses appear across the same city extent as the cameras. BODS `LineRef` is the operator id and does not match the TfL route, so the GPS record stores `PublishedLineName` as `line_id`. When the GPS feed is on, the same poll also reads TfL arrivals at the eight interchange stops and copies `timeToStation` onto the GPS record with the same vehicle id. The position stays the GPS fix. A bus that is not approaching one of those stops keeps an empty countdown. The BFF calls TfL `Line/{id}/Route/Sequence` for inbound and outbound, caches the paths, and the map paints them in the bus colour above the camera fleet and under the bus triangles. The arrival countdown stays `time_to_station_s` from the arrivals feed. A line TfL does not publish shows "no route published". Closing the panel clears the line. Other bus routes stay off the map.

### 10.14 Response route and camera stills

**Status:** Implemented

Opening an assigned appliance, or the incident it is attending, draws the driving polyline the simulator already follows. The ingest feed fetches that path from OSRM and publishes it on the appliance ping. Fluss keeps the appliance position; the BFF reads the polyline from `fleet.appliances` even when current state comes from Fluss. An available appliance draws nothing. If the driving fetch has not returned, the map draws the straight line from the appliance to the incident and the panel says so. The panel lists up to four fresh cameras within 750 m of the path, each with the still the image proxy already serves. Road watch shows the nearest fresh camera still for each listed closure. Closing the panel clears the line. The fleet remains the simulated London Fire Brigade stand-in.

### 10.15 Line and station disruptions

**Status:** Implemented

The fusion poll reads TfL line disruptions and station disruptions for tube, Overground, DLR, and the Elizabeth line, and publishes them on `city.line-disruptions` and `city.station-disruptions`. Repeated rows for the same notice collapse to one record. A notice that disappears on the next successful poll is marked inactive and leaves the board. A failed fetch leaves the previous notices in place. These feeds are not Fluss tables, so the BFF reads them from Kafka in both profiles. The TRANSIT chip opens the notices: rail line status, a count of disrupted bus routes, line disruption text, and station closures and interchange messages, with part closures listed first. The board keeps the newest poll only, so a restart does not leave an older copy of the same notice. A line can still show Good Service while a station lift is out.

### 10.16 Car parks and charge points

**Status:** Implemented

The fusion poll reads TfL `Place/Type/CarPark` and publishes the station car parks on `city.car-parks`. It also calls `Occupancy/CarPark` and joins free and occupied bays when that feed answers. The occupancy endpoint currently returns HTTP 500, so the board shows capacity and open or closed, and the park panel says the occupancy feed is unavailable. TfL retired `Occupancy/ChargeConnector`, so charge-point status comes from the Qwello open dataset, filtered to Greater London, on `city.charge-points`. That feed reports available, charging, occupied, and blocked. The map draws every car park and the charge points that are in use or blocked. A click on those markers opens the park or charge panel even when a bus or camera sits on the same pixel. The PARKS and CHARGE chips carry the counts. These feeds are not Fluss tables, so the BFF reads them from Kafka in both profiles.

### 10.17 Road status and air pollutant bands

**Status:** Implemented

The fusion poll reads TfL `Road/all/Status` and publishes one record per watched corridor on `city.road-status`. `GET /Road` can lag that status, so the board uses the Status feed. The ROADS chip counts corridors whose severity is not Good. Opening it lists every watched road, disrupted first. The map draws the published envelope of each disrupted corridor. The same fusion poll already reads `AirQuality`. The air record now keeps NO2, ozone, PM10, PM2.5, and SO2 for today and tomorrow. The AIR chip still shows today's overall band. Opening it shows both days and the pollutant bands. Flink and Fluss keep the overall band and summary. The BFF reads the raw `city.air` record in both profiles so the pollutant bands stay on the board. Road status is not a Fluss table, so the BFF reads `city.road-status` from Kafka in both profiles.

### 10.18 Corridor duty cases

**Status:** Implemented

When a watched road leaves Good, the BFF opens one duty case for that corridor. The case joins TIMS works whose road label carries the same A-road token, such as `[A10]`. A10 does not pick up A1010 or A102. Cameras join when the JamCam name carries that A-road token. The case is blind when no joined camera is fresh. It records a fire crossing when an open incident, an assigned appliance, or that appliance’s route is within 750 m of a linked camera or worksite. The CASES chip opens the inbox. Opening a case fits the map to the corridor and lists the linked works and cameras. A camera name in the case opens the camera panel. The inbox is read-only. Writes stay on the HITL gate.

### 10.19 Map layers and watch drawer

**Status:** Implemented

The map carries a LAYERS control. Each city feature can be turned off: cameras, pending rings, road works, disrupted-road envelopes, bike docks, car parks, charge points, buses, the open bus route, rail lines, trains, fire appliances, open incidents, and the open response route. A hidden layer leaves the map and stops taking clicks. Focus rings and the open case envelope stay visible. Camera state can be limited to fresh, stale, or dead. DUTY shows stale and dead cameras, pending rings, works, road envelopes, appliances, and incidents. MOBILITY shows docks, parks, charge points, buses, rail, and trains. ALL restores every layer. The last choice is kept in the browser.

AIR, CASES, ROADS, TRANSIT, ROAD WATCH, HISTORY, and the Ossie SLA note open in a side drawer in place of the agent feed. The map stays on screen while a watch is open. Closing the drawer returns the feed. One watch is open at a time.

### 10.20 Header chips, clusters, and hover names

**Status:** Implemented

The header groups chips as DUTY, MOBILITY, and AIR. CASES, ROADS, TRANSIT, and AIR still open the watch drawer. DISRUPTIONS, DOCKS, PARKS, CHARGE, BUSES, and TRAINS toggle the matching map layer. A chip for a hidden layer is dimmed. TRANSIT counts disrupted rail lines and disrupted bus routes separately, then station notices. The freshness strip adds open cases, disrupted watched roads, and pending HITL rings.

At city zoom, cameras, buses, and bike docks cluster. Clicking a cluster zooms in until the individual markers appear. Dock squares draw after the cluster zoom. A compact legend under LAYERS lists the layers that are currently on. Hovering a marker shows its name, or the cluster count.

### 10.21 Operator desk

**Status:** Implemented

The board opens in operator mode. The header reads LONDON DUTY BOARD. Map layers start on DUTY. The feed shows pending duty tickets first: corridor blocked, infrastructure fault, dead camera, corridor slow, stale camera. Dock and route cards stay behind the kind chips. **CREATE INCIDENT** stays on the operator desk so a fire can be handed to the nearest appliance. **HUMAN IN THE LOOP** is a button on the same desk: ON holds writes for Approve or Reject; OFF lets arriving actions execute without a click. Approve and Reject need a named officer; that name is the audit actor. The BFF feed omits superseded pending rows so the desk is not served tens of thousands of replaced tickets. HITL remains the only write.

---

## 11. Next phase: Flink Agents as the city operations job

**Status:** 5.0–5.12 implemented · **Owner:** Ian Brooks · **Created:** 22 December 2026

Phase 2.5 proved Apache Flink Agents 0.4.0 on this cluster. Camera
observations enter a custom `@action` graph keyed by camera. Classify and
throttle use `detector.py` and short-term memory. The parent then delegates
to a camera, mobility, transit, or emergency ReAct sub-agent. Corridor
tickets also ask the camera sub-agent for stills ahead. Dock, route, corridor,
and replay proposals join the same graph. Arrival records stay informational
`EXECUTED` and skip it. The pull agent stays outside Agents.

This section turns every Flink Agents idea from that review into a phased
build. Each phase lands a demo beat, keeps the HITL gate, and leaves
`AGENT_RUNTIME=framework` as the rollback.

### 11.1 What stays true

| Invariant | Rule |
|---|---|
| Ossie owns *stale* | The detector and console share `freshness_sla_ms`. The model drafts prose. It does not invent the SLA. |
| HITL is the only write | ReAct and vision emit `PENDING_APPROVAL`. `agent_decide` stays a human or MCP-host action. |
| Timeout falls back | `REACT_TIMEOUT_MS` already emits detector text. Tool or model failure keeps that path. |
| Keyless demo still looks up | `react-stub` must keep producing a real Fluss (or MCP) tool call with no Mistral key. |
| Thin Agents JARs | The fat dist JAR stays out of `lib`. Fluss remains parent-first. |
| Pull stays pull | `:8093/ask` and console Ask buttons stay request/response over MCP. The Flink job stays the always-on push agent. |
| Fire routing sees blockage | JamCam stills verify whether the committed corridor is passable. OSRM stays the path engine. |

### 11.2 Idea coverage

Every idea maps to a phase. Deferred items stay named so they are not lost.

| Idea | Phase |
|---|---|
| Register `lookup_disruption`; key ReAct by camera; inject ids; drop the double Mistral draft; stamp the real tool list | 5.1 |
| Show the tool trace on the agent card | 5.1 |
| City MCP read tools on the push agent | 5.2 |
| Dock, transit, and corridor tickets through ReAct | 5.3 |
| Iceberg history tools; replay proposals through ReAct | 5.4 |
| Durable TfL Journey Planner tool | 5.5 |
| JamCam stills and clips as corridor evidence for fire routing | 5.6–5.8 |
| Custom `@action` graph: classify → draft → gate | 5.9 |
| Short-term memory per camera or appliance | 5.9 |
| Domain sub-agents | 5.10 |
| Trace Log and Agents metrics on the console | 5.11 |
| Decision models, long-term vector memory, Skills packaging | 5.12 |
| Model routing (Java API only) | Out of scope for this PyFlink job |
| `agent_decide` as a ReAct tool | Out of scope: the job would approve itself |

### 11.3 Demo beats this unlocks

- A stale-camera card shows `lookup_camera` and `lookup_disruption`, cites the Ossie SLA, and remembers the last ticket for that camera.
- The push agent and the pull agent cite the same Fluss row through the same MCP tools.
- A full dock during a Bakerloo disruption gets a ReAct draft that looked up the line.
- A corridor-blocked card shows the JamCam still ahead of the truck, capture age, and a `clear | queued | blocked | unreadable` label.
- Approving that card re-asks OSRM with an avoid on the blocked segment. The truck follows the new polyline.
- History: the live ticket cites yesterday's freshness or the 14:05 corridor verdict from Iceberg.

### 11.4 Build plan (phased; demo stays intact at every boundary)

Each phase ends with `e2e-check.sh` PASS, the HITL approve/reject path
unchanged, and a keyless run that still shows a real tool call. Fluss profile
stays the Agents path (`FLUSS_SINK=1`). Kafka-only keeps the framework
detectors.

| Phase | Scope | Effort | Exit criteria |
|---|---|---|---|
| **5.0 — Tooling spike** | **Implemented.** From the TaskManager, `lookup_disruption` and MCP `city_camera_state` ran; MCP discovery against `http://mcp:8092/mcp` listed the city tools; `flink_agents` exposes `MCP_SERVER`. Agent checkpoint after the 5.1 job was ~2.4 MB. | ½ d | SPIKE PASS. **Decision gate cleared: MCP discovery and the extra lookup run inside the existing job.** |
| **5.1 — Honest camera ReAct** | **Implemented.** `lookup_disruption` registered. Agents stream keyed by `camera_id`. Prompt injects `camera_id` / `disruption_id`. Pre-ReAct Mistral draft skipped when Agents is on. `evidence.react.tools` stamps the tools actually used. Keyless stub walks camera → disruption → weather. Agent card renders `ReAct · flink-agents · …`. | ½ d | Pending stale cards show `lookup_camera, lookup_weather`. Infra-fault cards add `lookup_disruption`. HITL approve still leaves the gate; timeout still falls back to detector text. |
| **5.2 — Shared MCP toolkit** | **Implemented.** Camera ReAct registers the city MCP server on `/mcp/read`. The job sees only `city_camera_state`, `city_road_watch`, `city_fleet_freshness`, `city_corridor_history`, `agent_pending_actions`, and `agent_audit_tail`. `agent_decide` stays on the pull-host `/mcp` path. Keyless stub calls `city_camera_state` after the Fluss lookups. Governance stamp stays in MCP. | ½ d | Pending camera cards show `city_camera_state` on the ReAct trace. A decide on `/mcp/read` is refused. Pull agent answers unchanged. |
| **5.3 — Four-domain ReAct** | **Implemented.** Dock-rebalance, route-advisory, and corridor-blocked / corridor-degraded tickets share the camera ReAct join. Per-kind prompt and Fluss tools: dock, transit, appliance, incident, disruption, weather. `arrival-confirmed` stays informational `EXECUTED` and skips ReAct. Corridor-degraded keeps `EXECUTED` after the draft. | 1 d | Each gated kind can land a ReAct draft. Arrival still skips the gate. HITL approve/reject unchanged. |
| **5.4 — History tools** | **Implemented.** Iceberg lookups `lookup_camera_history` and `lookup_corridor_history` run on the ReAct join. MCP `/mcp/read` adds `city_camera_history`. Live camera tickets can cite yesterday. `replay-freshness` enters `agent.replay` and the same join, looking up the live PK and yesterday's Iceberg row. Replay still does not write `jamcam.observations`. Live pending card `act-99c6affd4842` for `JamCams_00001.04277` cited `Yesterday: 80 observations for JamCams_00001.04277 on 2026-12-22`. Replay `replay-bfc6b3524c11` entered ReAct with `lookup_camera` and `lookup_camera_history`; the live PK `capture_ts` stayed `2026-12-23T15:35:43+00:00`. | ½ d | A live ticket can cite yesterday. Replay still does not write `jamcam.observations`. |
| **5.5 — Durable Journey Planner** | **Implemented.** `lookup_journey` wraps `journey.route_advisory_for_line` as a ReAct tool. Agents runtime leaves the TfL call to that tool. Kafka Action State Store plus a per-`action_id` journal reuse the recorded advisory after a TaskManager restart. Framework runtime still plans on the detector. | ½ d | Route-advisory still reaches the gate. Restart does not require a second TfL call for the same event. |
| **5.6 — Vision spike** | **Implemented.** From the TaskManager, JamCam `JamCams_00001.01403` returned a 352×288 JPEG and a clip HEAD in about 2 s. The keyless stub labeled that still `queued` with caption and confidence. Corridor-degraded events, including `cor-e5425c4104a5`, carry `evidence.vision.label` and `capture_age_ms`. `VISION_MODEL` and `MISTRAL_API_KEY` were unset, so this run stayed on the stub. `lookup_vision` is on the corridor ReAct tool list. `VISION_CORRIDOR=0` skips the stamp. | ½ d | One corridor event carries a vision label and capture age. **Decision gate cleared: the stub labels a 352×288 still inside the job budget, so 5.7–5.8 stay in scope.** |
| **5.7 — Corridor vision on the gate** | **Implemented.** Corridor tickets select fresh cameras ahead on the remaining polyline, using `view` and freshness, with no fallback to a camera behind or a stale capture. TIMS, TfL road status, weather, and vision fuse into `fused_kind`. Live corridor-degraded `cor-83cf9c45ecdb` showed JamCam `JamCams_00001.04214` still, label `queued`, capture age 301 s, view, and caption; the ReAct trace included `lookup_vision`. Blind corridor `cor-fe669beefa40` said visually blind with no fresh JamCam ahead. `VISION_MODEL` stayed unset, so the stub labeled stills `queued` and did not escalate to corridor-blocked. HITL stayed enforced; pending infra-fault cards still showed Approve/Reject. Corridor-degraded remains informational `EXECUTED`. | 1 d | Corridor card shows the still and the label. Blind corridors say so. HITL still required to reroute. |
| **5.8 — Approved reroute** | **Implemented.** After APPROVED on a vision- or TIMS-blocked corridor, the executor publishes `fleet.reroute` and ingest re-asks OSRM with an avoid on the blocked segment. The simulator follows the new polyline. REJECTED leaves the original route. Live reject `cor-ee70c38f1b27` kept E422 on 235 route points; audit recorded officer `live-5.8-reject` and `recommendation rejected`. Live approve `cor-17025d56bfa1` published `fleet.reroute` for E422, ingest logged `reroute for E422: 88 road points (OSRM avoid)`, and the drawn route changed from 235 to 88 points. Audit recorded officer `live-5.8-approve` and `OSRM reroute requested around the blocked segment`. HITL stayed enforced. | 1 d | Approve changes the drawn route. Reject does not. Audit records the officer and the outcome. |
| **5.9 — `@action` graph and short-term memory** | **Implemented.** `detector.py` stays the pure functions. `CityOpsAgent` classifies and throttles camera observations in `@action` methods keyed by camera. Short-term memory holds throttle state plus the last kind and last recommendation. ReAct runs only on stale, dead, infrastructure-fault, dock extreme, route-advisory, corridor blockage, and replay. The gate still emits `PENDING_APPROVAL`; corridor-degraded stays informational `EXECUTED`. A bounded two-observation run on `JamCams_00001.01403` produced `act-b91be357f28a` then `act-cb50b9cb4b03` with `evidence.memory.seen_before` true and `last_action_id` of the first ticket. Live job `7aa269bb` stayed RUNNING; pending camera tickets kept `evidence.memory` and the ReAct tool trace, and a second breach on the same camera set `seen_before`. Last recommendations stay card-sized so the Kafka Action State Store records remain under the broker limit. | 1 d | One Agents path owns the camera key from observation to pending ticket. Memory survives a second breach on the same camera. |
| **5.10 — Domain sub-agents** | **Implemented.** Parent `CityOpsAgent` delegates to camera, mobility, transit, and emergency ReAct sub-agents in the same job. Camera kinds go to camera, dock-rebalance to mobility, route-advisory to transit, and corridor tickets to emergency, which then asks the camera sub-agent for stills ahead. `evidence.react.subagents` records that lineage. Live job `bc01de72` stayed RUNNING. Corridor-degraded `cor-8efde6877c2d` and `cor-607ca241f9f4` showed `emergency → camera` and `lookup_vision`. After a TaskManager restart the job restored from checkpoint and those action ids were not submitted to the sub-agents again. HITL approve `act-e4d0fc604a3e` reached `EXECUTED`; reject `act-23f49f8e8393` reached `REJECTED`. `MISTRAL_API_KEY` stayed unset, so the stub still produced real lookups. `e2e-check.sh` printed E2E PASS in 520s; the injected corridor `cor-e8d52b362814` also carried `emergency → camera` and `lookup_vision`. | 1 d | Emergency ticket shows a camera sub-agent lookup. Checkpoint restore reuses the recorded sub-agent result. |
| **5.11 — Trace Log on the console** | **Implemented.** Each draft stamps `evidence.trace` with the model, sub-agents, tools, vision label, and draft time. The agent card shows that lineage under Trace Log / Why this was proposed. Live job `7d4a767e` stayed RUNNING. Pending corridor-blocked `B332 [Poplar]` opened to `Model streamhouse-react-stub`, `Sub-agent emergency → camera`, `lookup_vision`, `Vision queued`, and draft time. Camera ticket `act-41ceb8323f4c` approved to `EXECUTED`; `act-82cb42422e38` rejected to `REJECTED`. `MISTRAL_API_KEY` stayed unset, so the stub still produced real lookups. `e2e-check.sh` printed E2E PASS in 759s; injected corridor `cor-77050eb40c4d` carried the same Trace Log. Checkpoint later settled to 1.16 MB / 39 ms. | ½ d | Opening a pending card shows how the recommendation was produced. |
| **5.12 — Decision models, vector memory, Skills** | **Implemented.** Each draft stamps `evidence.risk` from the Flink Agents decision model (`low` / `medium` / `high`) and `evidence.ltm` from Chroma over compact HITL notes. The city-ops Skill packages the Ossie 600000 ms SLA and the HITL write path onto the ReAct children. History-ops keeps Iceberg as the first history tool. MCP-read keeps `/mcp/read` lookups and refuses `agent_decide`. Road-watch cites `city_road_watch` duty-case counts. Fleet-freshness cites Ossie `sla_breach_count` and `fleet_fresh_pct`. SQL over `iceberg_agent_audit` remains the first history tool. Ossie YAML remains the governed definition. Live job `d3dca084` stayed RUNNING. Pending corridor-blocked `E422 [Euston]` opened to `Risk high` and `Similar past decision cor-e9d5fa2caeba`. Camera ticket `act-a77b6a923a4a` approved to `EXECUTED`; `act-d33cbf6a4c24` rejected to `REJECTED`. `MISTRAL_API_KEY` stayed unset, so the stub still produced real lookups and `POST /v1/decisions`. `e2e-check.sh` printed E2E PASS in 1061s; injected corridor `cor-17634d96f54a` carried `emergency → camera`, `lookup_vision`, and a medium risk stamp. Checkpoint later settled to 1.17 MB / 62 ms. History-ops and MCP-read Skills later landed on live job `869d56e7`; camera cards cited `lookup_camera_history` and `city_camera_state`, HITL stayed on, and `e2e-check.sh` printed E2E PASS in 1035s. Checkpoint settled to 1.26 MB / 34 ms. Road-watch and fleet-freshness Skills later landed on live job `a5ec9892`; camera cards cited `city_road_watch` and `city_fleet_freshness`, HITL stayed on, approve `act-dbc1df83556c` reached `EXECUTED`, reject `act-55fc106ca1b3` reached `REJECTED`, and `e2e-check.sh` printed E2E PASS in 392s. Checkpoint settled to 1.25 MB / 142 ms. Audit-context, ask-camera, and ask-city Skills later landed on live job `c50fd13e`; camera cards cited `agent_pending_actions` and `agent_audit_tail`, pull `/ask` stamped `ask-camera` and `ask-city`, HITL stayed on, approve `act-3b6a2f55d4bf` reached `EXECUTED`, reject `act-ab4ebc113d75` reached `REJECTED`, and `e2e-check.sh` printed E2E PASS in 647s. Checkpoint later settled to 1.37 MB / 283 s. | ½ d | Opening a pending card shows the typed risk and one similar past HITL note. HITL still required. |

**Total for 5.0–5.12:** ~9 days.

**Rollback:** `AGENT_RUNTIME=framework` skips every Agents phase.
`VISION_CORRIDOR=0` skips 5.6–5.8 and leaves stills as console-only evidence.
`CAMERA_STATE_SOURCE` stays the Fluss/Kafka serving switch.

**Out of scope:** replacing OSRM with a vision router, city-wide traffic
forecasts from 5-minute stills, letting the stream job call `agent_decide`,
collapsing the pull chat agent into the Flink job, Java model routing,
NiFi / Ranger / Atlas / AMP packaging.

### 11.5 Corridor vision notes

JamCam stills are about 352×288, refresh on the order of 3–5 minutes, and
each camera also publishes a short clip. That is enough to verify the
corridor the truck is committing to now. A single still cannot separate a
red light from a jam; the clip is the motion check. Cameras sit on TfL
roads, so last-mile streets may be visually blind.

For a fire appliance the useful label is physical blockage: closed
carriageway, crash across lanes, flooding, a vehicle stuck across a
junction. Slow traffic is weaker evidence, because blue lights can often
proceed. The first vision cut therefore scores blockage and queue, and
leaves ETA prediction for later.

`mistral-small-latest` may not accept images. Phase 5.6 recorded that this
keyless run stayed on the stub labeler: `VISION_MODEL` was empty and no
Mistral key was set. The stub still reads JPEG size and returns
`clear | queued | blocked | unreadable`.

### 11.6 Known risks

- Checkpoint size already forced filesystem checkpoints and a 4-slot / 6 GB
  TaskManager in Phase 2.5. Measure again before 5.3, 5.7, and 5.10.
- MCP retries are documented for the Java SDK. The Python job must tolerate
  sidecar timeouts and fall back to detector text.
- Vision payloads and four-domain ReAct raise concurrent model calls. Cap
  in-flight turns; keep `NUM_ASYNC_THREADS` explicit.
- OSRM avoid-and-reroute in 5.8 changes the simulator contract. Keep the
  straight-line fallback when the driving fetch fails.
- A wrong `blocked` label on a fire route is an operational lie. The HITL
  gate stays mandatory, and the card must show the still the model saw.

---

## 12. Fluss / Flink performance track

**Status:** 6.0–6.8 implemented · **Owner:** Ian Brooks · **Created:** 23 December 2026

This track measured the warm Fluss profile and then changed serving and
compute so Fluss and Flink share current state more directly. Kafka-only
`job.sql` stayed unchanged, including `scan.startup.mode=earliest-offset`.
HITL stayed the only write path. History stayed on the Iceberg append job.
What Fluss brings to the demo is in [`fluss.md`](fluss.md). Numbers and
rollback flags are in [`fluss-baseline.md`](fluss-baseline.md).

| Phase | What landed |
|---|---|
| **6.0** | Baseline: lookup, BFF poll, checkpoints, restarts, 4-slot / 6 GB TaskManager limits |
| **6.1** | ReAct lookups talk to Fluss from the TaskManager. `FLUSS_LOOKUP_MODE=sidecar` restores the HTTP hop |
| **6.2** | Bus and train current state in Fluss PK tables. Kafka remains the raw GPS feed |
| **6.3** | BFF follows Fluss PK changelogs after the cold scan. `FLUSS_SERVE=scan` restores the full-table poll. Follow later covered disruptions, transit, appliances, and incidents; weather and air stay on the scan loop |
| **6.4** | Agent reads the `fluss_camera_state` snapshot and changelog. `AGENT_CAMERA_SOURCE=kafka` restores `jamcam.observations` replay |
| **6.5** | Fluss SQL writes PK tables only and checkpoints. Dual-write rollback is `job-fluss-dual.sql` |
| **6.6** | Agent looks up disruption, weather, air, transit, and incident context from Fluss at event time. `AGENT_CONTEXT=broadcast` restores the Kafka cache |
| **6.7** | Camera and corridor PK rows split writers by column. `FLUSS_PARTIAL=0` restores full-row upserts |
| **6.8** | Decision gate: Fluss lake tiering did not produce queryable History. The Iceberg append job stays |
| **serving retain** | Lookup deletes stale GPS, resolved incidents, and action keys outside the live window. `FLUSS_RETAIN=0` disables the loop. Ingest drops bus GPS older than three minutes so republished stale fixes cannot restore deleted rows. New bus/train tables set `table.kv.ttl`. PK changelogs keep one day of history and two hours of local segments; current KV rows stay. `fluss_entity_action` uses primary key `(camera_id, action_id)` and bucket key `camera_id` so prefix lookup returns every ticket for one entity. `GET /changelog/{name}/tail` returns recent changelog records with change types through pyfluss so History keeps the spare Flink slot |
| **leftover probe** | Versioned merge, aggregation merge, and log tables work on new Fluss 1.0 tables. Live GPS stays last-row: merge engine cannot be ALTERed, timestamps are STRING, and those engines ignore retain deletes. Lake tiering, Fluss log ingest, and a native TypeScript client stay unused |

**Rollback:** `CAMERA_STATE_SOURCE=kafka` returns serving to the Kafka-only
stack. The flags above restore each Fluss-profile change on its own.

---

## 13. Next phase: Ossie evaluation + EU smart-city profile + MCP operator surfaces

**Status:** In progress · **Owner:** Ian Brooks · **Created:** 27 December 2026

Phases 0–6, Ossie 7.0–7.5, MCP 9.0–9.4, the pull agent, and the Flink Agents pack
are in the demo. London already serves live current state, HITL, Iceberg
history, and a governed freshness SLA. The remaining work uses that stack in
two tracks: a second EU city plus the Living-in.EU / NAPCORE standards sit
on the same Kafka, Fluss, Iceberg, MCP, and HITL path.

London stays the default board. `CITY=london` keeps TfL and BODS ingest.
Ossie stays a YAML specification. Fluss, Iceberg SQL, MCP, and the console
remain the runtimes that evaluate it. HITL stays the only write path. A third
track opens the MCP tools the board does not call yet, without a free-text
box that starts the Flink agent.

### 13.1 Motivation

Ossie already owns the 10-minute freshness SLA and the agent `ai_context`.
The YAML also declares seven metrics, three camera relationships, synonyms,
and example questions. The highest-leverage next use is to evaluate those
metrics: the SLA clock, MCP, and pull agent now evaluate those Ossie
expressions. History queries still have hand-written Iceberg SQL beside the
governed metric path. Phases 7.2–7.5 then widened the model, wired
history and chat names, added operator labels, and landed the Iceberg BI beat.

EU city programmes in 2026 buy a different proof. Living-in.EU MIMs Plus v9
asks for open APIs, shared models, linked context, catalogued sharing,
interoperable AI, and local digital twins. NAPCORE and the ITS Delegated
Regulations publish DATEX II, GTFS-RT / SIRI, and GBFS on National Access
Points. The EU Cities Mission scores climate operations with mobility: heat,
flood, air, and transport together. A London-only TfL board does not show
that the Streamhouse is city-portable.

### 13.2 What stays true

- Fluss PK tables remain live current state. Iceberg remains history.
- HITL approve/reject, `agent.control`, and `agent.audit` stay unchanged.
- `AGENT_RUNTIME=framework` remains the Agents rollback.
- Kafka-only `job.sql` stays the `CAMERA_STATE_SOURCE=kafka` path.
- Ossie YAML remains the governed definition. A second semantic server is
  out of scope.
- The London duty board, JamCam attribution, and keyless ReAct stub stay.

### 13.3 Ossie evaluation track

**Highest-leverage next use: evaluate the metrics.** Phases 7.0–7.5 landed
that evaluation and the follow-on Ossie track. The SLA clock, MCP, and pull
agent share one metric SQL. The EU track starts at 8.0.

| Phase | Scope | Effort | Exit criteria |
|---|---|---|---|
| **7.0 — Evaluate declared metrics** | **Implemented.** MCP evaluates live Ossie metrics on Fluss rows and history metrics through Iceberg SQL. The SLA drawer and fleet strip show those values. `city_fleet_freshness` cites the same `sla_breach_count` and `fleet_fresh_pct`. MCP `city_metric` is on `/mcp` and stays off `/mcp/read`. `OSSIE_EVAL=0` restores the name list and Python fleet counts | ½ d | SLA drawer shows live metric values. MCP and the pull agent cite the same `fleet_fresh_pct` as the board |
| **7.1 — One SLA number** | **Implemented.** `freshness_sla_breach` uses `freshness_sla_ms()`. Detector, console, MCP, and metric SQL read `freshness_sla_ms` from the STREAMHOUSE extension, with `FRESHNESS_SLA_MS` as the process override | ¼ d | A model-version bump of the SLA changes the detector, console, MCP, and YAML expression together |
| **7.2 — Widen the model** | **Implemented.** Fluss datasets now cover disruption, weather, air, transit, appliance, incident, bus, and train. GPS TTL, dock empty/full, air poor bands, vision capture age, and weather rain/wind thresholds load from the STREAMHOUSE extension | 1 d | Validator PASS. Those thresholds load from the YAML. Climate and mobility questions have governed fields |
| **7.3 — History and chat from the model** | **Implemented.** Camera history and replay cite `observation_to_camera`. HITL audit cites `audit_to_camera`. The corridor post-mortem cites `corridor_history`. The pull agent resolves `jamcams`, `sla compliance`, and the three `ai_context` example questions | ½ d | A History beat and a pull-agent answer resolve through Ossie names. Replay still does not write `jamcam.observations` |
| **7.4 — Operator display metadata** | **Implemented.** Metrics carry `display_name` and `desired_direction`. STREAMHOUSE `group_labels` name Capture age, Waiting at gate, Fleet fresh, and SLA breaches | ¼ d | Operator SLA drawer uses Ossie labels. Presenter mode still shows the model name and version |
| **7.5 — Cloudera BI beat** | **Implemented.** `./tools/ossie-bi.py` reads `approved_decision_count` from Iceberg using the YAML SQL. The same expression is what Impala would run | ½ d | One governed metric returns from the demo Iceberg tables |

**Ossie rollback:** `OSSIE_EVAL=0` restores the current SLA-clock name list
and the Python fleet-freshness counts. The YAML file stays.

### 13.4 MCP operator surfaces

The board already calls MCP from **Ask about this camera**
(`city_camera_state`), **ROAD WATCH** (`city_road_watch`), the SLA clock
(`city_metrics`), and the 9.0 entity buttons: **Ask about this dock**
(`city_dock_state`), **Ask about this line** (`city_transit_state`),
**Ask about this corridor** (`city_corridor_history`), and **Ask approval
audit** (`agent_audit_tail`). Duty chips ask the same four sentences the
pull agent already maps to one tool: SLA breaches (`city_fleet_freshness`),
empty docks and disrupted lines (`city_mobility_watch`), pending approvals
(`agent_pending_actions`), and the corridor at 14:05 (`city_corridor_history`).
**TOOLS** lists `tools/list`, takes the typed arguments for the selected
tool, and shows the JSON plus the governance stamp. The camera panel
gains **Replay yesterday**, which calls `city_camera_replay`. The same
tools remain reachable from an MCP host, `./tools/mcp-call.sh`, and
`./tools/ask-city.sh`. `prompts/list` returns the four duty questions
with the tool name and arguments. `resources/list` stays empty.

These phases keep one tool per click. They do not add a free-text box, and
they do not start the Flink agent except for the replay button in 9.4.
`agent_decide` stays on the existing Approve/Reject card. `/mcp/read` stays
the push-agent subset and still refuses `agent_decide` and
`city_camera_replay`.

| Phase | Scope | Effort | Exit criteria |
|---|---|---|---|
| **9.0 — Entity MCP buttons** | **Implemented.** Dock, open rail line, corridor, and pending card each get one read-only button in the same pattern as **Ask about this camera**. Tools: `city_dock_state`, `city_transit_state`, `city_corridor_history`, `agent_audit_tail`. Each answer shows the governance stamp. Corridor ask calls `city_corridor_history` with no `segment_id`, because that history key is an appliance id | ½ d | Opening a dock, a line, a corridor, and a pending card returns that MCP payload. The rest of the board keeps serving if MCP is down |
| **9.1 — Duty question chips** | **Implemented.** Chips for the ask-city questions already mapped to one tool: cameras breaching the SLA (`city_fleet_freshness`), empty docks and disrupted lines (`city_mobility_watch`), pending approvals (`agent_pending_actions`), corridor at 14:05 (`city_corridor_history`). No chat box | ½ d | Each chip returns the same tool the pull agent chooses for that sentence |
| **9.2 — MCP prompts** | **Implemented.** `prompts/list` returns those ask-city questions with the tool name and arguments. A desktop host can offer them without the operator learning tool names | ¼ d | `prompts/list` on `:8092/mcp` includes the fleet, mobility, pending, and 14:05 prompts. `tools/call` behaviour is unchanged |
| **9.3 — Tool inspector** | **Implemented.** **TOOLS** lists `tools/list`, takes the typed arguments for the selected tool, and shows the JSON plus the governance stamp. `agent_decide` stays behind the existing Approve/Reject card. `city_camera_replay` stays off the inspector; the camera panel owns that button | 1 d | An operator can call a read tool from the inspector and see the stamp. Approve and reject still go through the HITL card |
| **9.4 — Replay yesterday** | **Implemented.** The camera panel gains **Replay yesterday**, which calls `city_camera_replay`. The proposal enters `agent.replay`. The live camera PK row stays on the current capture | ½ d | One replay card appears. `jamcam.observations` is unchanged |

**MCP-surface rollback:** the new buttons and chips are read-only proxies.
Removing them returns the board to the three MCP calls it has now. Prompts
are additive. Replay stays off the inspector.

### 13.5 EU smart-city track

Helsinki is the first second city: HSL GTFS-RT vehicle positions update every
second, City Bikes publishes GBFS, and both feeds are documented. Amsterdam /
NDW DATEX II follows, including DATEX II v3 before the February 2027 v2.3
cutover. NGSI-LD and DCAT-AP are serving facades over Fluss and Iceberg.
Climate-ops tickets use the weather and air tables already in Fluss, with EEA
hourly AQI as the second-city backfill.

| Phase | Scope | Effort | Exit criteria |
|---|---|---|---|
| **8.0 — Helsinki spike** | Poll HSL GTFS-RT vehicle positions, trip updates, and service alerts, plus Helsinki City Bikes GBFS. Map them onto existing bus, train, dock, and disruption topics | ½ d | SPIKE PASS: one Helsinki bus, one train or tram, and one bike station land on Kafka. **Decision gate: if the feeds need a key the demo cannot hold, stop and record why** |
| **8.1 — Second-city profile** | `CITY=helsinki` selects ingest, map centre, and attribution. Same Flink current-state job, Fluss tables, HITL gate, and console. London remains `CITY=london` | 1 d | Helsinki board shows live vehicles and docks. London e2e still PASS with `CITY=london` |
| **8.2 — NGSI-LD context facade** | Read-only NGSI-LD over Fluss: Camera, Vehicle, BikeHireDockingStation, AirQualityObserved, with Smart Data Model `@context` | 1 d | `GET` of one camera entity returns the same Fluss row MCP `city_camera_state` returns |
| **8.3 — DCAT-AP catalog** | Publish Fluss and Iceberg datasets with license, Ossie SLA, update cadence, and source terms | ½ d | Catalog lists camera current state and Iceberg audit with freshness and terms |
| **8.4 — Climate-ops tickets** | Weather + air (+ EEA AQI on a second city) open HITL cards for poor-air or heat corridors. Detector cites Ossie air and weather fields from 7.2 | 1 d | One climate ticket reaches `PENDING_APPROVAL`. Approve/reject unchanged |
| **8.5 — Climate City KPI strip** | Board strip from current-state tables: fleet fresh percent, air band, charge availability, dock extremes | ½ d | Strip values match Ossie metrics from 7.0 |
| **8.6 — Corridor local twin** | One watched road: Fluss now, Iceberg replay, JamCam still, HITL reroute. MIM8 beat on the existing corridor path | ½ d | Twin view shows live verdict, yesterday’s Iceberg row, and the still ahead |
| **8.7 — Amsterdam DATEX II** | NDW DATEX II v3 speeds, travel times, and situation feed mapped onto disruption / road-status. Keep a v2.3 reader until the February 2027 cutover | 1 d | Amsterdam or NDW road state lands on the same disruption path London uses |

**EU rollback:** `CITY=london` restores TfL/BODS ingest. `NGSI_LD=0` and
`DCAT_AP=0` hide the facades. Climate-ops tickets stay off until 8.4 lands.

### 13.6 Demo beats this unlocks

- Click the SLA clock and read live `fleet_fresh_pct` and `sla_breach_count`
  from the Ossie expressions the agent also uses.
- Ask the pull agent “Which cameras breach the freshness SLA right now?” and
  get the governed metric, with the Ossie citation.
- Flip `CITY=helsinki` and watch HSL vehicles and City Bikes docks on the
  same duty board.
- Fetch one camera as an NGSI-LD entity and the same row through MCP.
- Open the DCAT-AP catalog and read the camera dataset license and SLA.
- A poor-air corridor drafts a HITL ticket that cites the Ossie air field.
- Open one corridor twin: live Fluss verdict, yesterday’s Iceberg row, still
  ahead, HITL reroute.
- Open a dock, a line, or a pending card and read the MCP answer with the
  governance stamp.
- Click a duty chip for SLA breaches, empty docks, pending approvals, or the
  14:05 corridor.
- From Cursor or Claude, pick an MCP prompt instead of naming the tool.
- Open **TOOLS**, call a read tool with typed arguments, and read the JSON
  plus the governance stamp.
- Replay yesterday from the camera panel and watch one proposal enter
  `agent.replay` while the live capture stays put.

### 13.7 Ordering

7.0–7.5 have landed: metric evaluation, one SLA number, the wider model,
history and chat names, operator labels, and the Iceberg BI beat. 9.0 has
landed: dock, rail line, corridor, and pending-card MCP buttons. 9.1 has
landed: duty chips for SLA breaches, empty docks, pending approvals, and the
14:05 corridor. 9.2 has landed: MCP prompts for those same questions. 9.3
has landed: the board tool inspector. 9.4 has landed: Replay yesterday on
the camera panel. 8.4 climate-ops tickets can cite the 7.2 air and weather
fields. 9.4 is the only MCP-surface phase that publishes a proposal for
the Flink agent. 8.0 is the Helsinki decision gate before 8.1. 8.2 and 8.3 can follow
8.1 or run on London Fluss rows alone. 8.7 waits until DATEX II v3 ingest is
in the spike notes. Each phase ends with `e2e-check.sh` PASS on
`CITY=london`, HITL approve/reject unchanged, and a keyless run that still
shows a real tool call.

**Total for 7.0–7.5, 8.0–8.7, and 9.0–9.4:** ~12¼ days.

### 13.8 Known risks

- Ossie metric SQL uses `DATEDIFF` and `CURRENT_TIMESTAMP`. Evaluate on the
  same clock the detector uses, or the SLA clock and the agent will drift.
- Helsinki Digitransit routing needs an API key. GTFS-RT endpoints do not.
  Keep Journey Planner on the London TfL path until a keyless Helsinki
  router is proven.
- DATEX II payloads are large. Cap NDW ingest to the Amsterdam metro bbox.
- NGSI-LD and DCAT-AP are read facades. Writes stay on `agent.control`.
- Climate-ops tickets must not invent an air threshold. 7.2 puts that
  definition in the YAML first.
- A second city doubles ingest chatter. Keep London Compose memory limits;
  do not run both cities in one TaskManager without a new measurement.
- A free-text board box would blur the pull agent and the Flink agent. 9.1
  stays on chips. 9.4 publishes one replay proposal and does not write
  `jamcam.observations`.

**Out of scope:** replacing London as the default city, a full FIWARE stack,
citizen identity wallets, MIM4 personal-data stores, building-energy twins,
a free-text dialog that starts the Flink agent, and letting any facade call
`agent_decide`.
