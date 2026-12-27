# What Fluss brings to this project

Fluss is the operational current-state store on the Fluss profile. Kafka still
captures and transports the raw feeds. Flink still computes newest-wins state.
Iceberg still keeps observation, corridor, and HITL history. HITL is still the
only write path.

The Kafka-only stack keeps that current state on compacted `*_state` topics and
in BFF memory. Fluss keeps the same entities in primary-key tables that Flink
can upsert, look up, and follow as changelogs.

Measured numbers live in [`fluss-baseline.md`](fluss-baseline.md). Phase notes
and rollback flags live in [`design.md`](design.md) §10 and §12.

## The serving problem Fluss solves

The demo's core claim is current state per entity: one live row per camera,
dock, bus, train, appliance, incident, and agent ticket. Compacted Kafka topics
can hold that latest row, with three structural limits:

| Concern | Kafka-only path | What Fluss adds |
|---|---|---|
| Current state for Flink jobs | compacted Kafka topics | PK upserts, point lookups, prefix lookups, partial column writes |
| Current state for the board | BFF in-memory maps rebuilt from Kafka | lookup sidecar plus changelog follow; state survives a BFF restart |
| Agent restart | earliest-offset replay of `jamcam.observations` | camera PK snapshot, then the camera changelog |
| GPS restart | replay of tens of millions of `city.bus-gps` records | latest ping already stored in `fluss_bus_state` / `fluss_train_state` |

History stays on Iceberg. A Fluss PK lake table would keep the latest row,
which is a different shape from the day-partitioned append tables the console,
MCP, and Ossie already query.

## What landed

On `--profile fluss` with `FLUSS_SINK=1` and `CAMERA_STATE_SOURCE=fluss`:

- Flink SQL upserts 13 PK tables: cameras, disruptions, weather, air, docks,
  transit, appliances, incidents, buses, trains, agent actions, entity-action
  prefix rows, and corridor verdicts.
- The lookup sidecar on `:8088` serves point lookup, prefix lookup, scan,
  changelog follow, and changelog tail on the Compose network.
- After one cold scan the BFF follows changelogs for cameras, docks, actions,
  buses, trains, disruptions, transit, appliances, and incidents. Weather and
  air stay on the 10 s scan.
- ReAct tools look up Fluss from the TaskManager. MCP, chat, and the BFF keep
  the lookup sidecar.
- The agent reads the `fluss_camera_state` snapshot and changelog, and looks up
  disruption, weather, air, transit, and incident context at event time.
- Camera and corridor rows split writers by column: SQL writes identity and
  capture, the agent writes the last ticket, and vision writes the still label.
- Lookup retain deletes stale GPS, resolved incidents, and action keys outside
  the live window. PK changelogs keep one day of history and two hours of local
  segments.

`CAMERA_STATE_SOURCE=kafka` returns serving to the Kafka-only stack. Kafka-only
`job.sql` is unchanged, including `scan.startup.mode=earliest-offset`.

## Measured improvements

These are the warm-profile results from the 6.0 baseline through the later
serving work.

| Path | Kafka / 6.0 baseline | Fluss profile |
|---|---|---|
| ReAct `lookup_camera` p95 under board poll | 0.74–2.17 s sidecar hop | **133 ms** native lookup |
| BFF recreate to live buses | 0 buses for ≥178 s; about **5 min** to recover | **17.7 s** from `fluss_bus_state` |
| BFF serving loop | full poll **4.8–15.8 s** every 10 s | changelog follow; idle poll about **203 ms** |
| BFF process | 100–166% CPU, 1.0–2.0 GiB | **3–12% CPU**, **0.17–0.46 GiB** |
| Agent restart | about **4 h** replay of 2.10 million observations | PK snapshot, then changelog; no `jamcam.observations` replay |
| Agent cancel → RUNNING | **89 s** | **43.7 s** |
| SQL job recovery | no checkpoint; TaskManager loss froze cameras | checkpoint about **858 KB**, restore from checkpoint |
| Agent checkpoint with city context | broadcast cache **48–52 MB** | event-time Fluss lookups, **1.75–3.52 MB** |
| Lookup `/health` | **4.1–7.4 s**, scanned 507,446 action keys | **64–124 ms** from the live-action cache |
| Live action read | `/tables/actions` **5.9–9.2 s** | `/tables/actions/live` **106–267 ms**, 6,000 rows |
| Tickets for one camera | full action scan **1,674 ms**, 21,000 rows | prefix lookup p50 **102–111 ms** |
| Changelog tail | `$changelog` SQL **24.82 s**, spare Flink slot occupied | lookup `/changelog/{name}/tail` **0.06–0.15 s** |
| Tablet local disk after log TTL | **8.7G** | **4.5G** |

Changelog follow also made the board fresher: a new pending card reached
`/api/agent-events` **1.57 s** after the Fluss upsert, and camera `capture_ts`
advanced from the changelog without a camera table scan.

## Architecture gains

Performance is only half of the change. Fluss also made current state a store
the rest of the demo can share:

- **Point lookup.** MCP `city_camera_state`, ReAct `lookup_camera`, and the
  corridor detector can fetch one PK row instead of scanning a compacted topic.
- **Prefix lookup.** `fluss_entity_action` stores each ticket under
  `(camera_id, action_id)` so one camera, dock, line, or appliance can return
  its tickets without scanning `fluss_agent_action`.
- **Changelog follow.** The board applies changed rows after the cold scan.
  `FLUSS_SERVE=scan` restores the full-table poll.
- **Partial updates.** SQL ingest no longer clears ticket and vision stamps
  when a new capture arrives. `FLUSS_PARTIAL=0` restores full-row upserts.
- **Event-time context.** The agent looks up city context from Fluss when a
  detector fires. `AGENT_CONTEXT=broadcast` restores the Kafka broadcast cache.
- **Restart without replay.** Console and agent restarts read current PK rows.
  Kafka remains the raw feed; Fluss holds the latest state.
- **SQL checkpoints.** `job-fluss.sql` upserts PK tables only and checkpoints
  every 10 s. Dual-write rollback is `job-fluss-dual.sql`.

## What stayed outside Fluss

| Path | Why it stayed |
|---|---|
| Kafka ingest | JamCam, BODS, docks, disruptions, GPS, and HITL topics remain the transport |
| Iceberg History | Day-partitioned observations, corridor verdicts, and audit need append history and time travel |
| HITL | Writes still go `agent.control` → executor → `agent.audit` |
| Kafka-only rollback | `CAMERA_STATE_SOURCE=kafka` keeps the compacted-topic stack working |
| Lake tiering | Fluss 1.0 lake plugin is Iceberg 1.10.1; History runs Iceberg 1.12.0 |
| Versioned / aggregation merge | Live GPS stays last-row: merge engine cannot be ALTERed, timestamps are STRING, and those engines ignore retain deletes |
| Fluss log tables | Ingest is Kafka; a standing log sink would take the spare Flink slot |
| Native TypeScript client | Fluss 1.0 has no official TypeScript client; Gateway 1.0 cannot read records |

## How to read the rest

- [`fluss-baseline.md`](fluss-baseline.md) — phase-by-phase measurements
- [`design.md`](design.md) — Streamhouse mapping, Fluss/Iceberg table plan, §12 track, §13 Ossie and EU smart-city next phase
- [`demo-script.md`](demo-script.md) — live board walkthrough on this serving path
