---
title: "The Smart-City Streamhouse"
author: "Ian Brooks - Cloudera"
date: "December 2026"
---

## Agenda

- The economics of the city operating room
- The streamhouse pattern: current state as a product
- A working demo on live London open data
- Use cases: fault correlation and multimodal street view
- The governance gate: agents that prove themselves
- Reference architecture and roadmap
- Why Cloudera - and why not the competition

## Executive Summary

- Cities already own the sensors of a smart city: **889 live traffic cameras** stream from Transport for London alone, **~764 available** at any moment (TfL JamCam API probe, December 2026).
- The streamhouse pattern turns that sensor estate into a **continuously current, governed picture of the city** - and lets an AI agent reason over it at production service levels.
- The working demo in this blueprint fuses **four live data domains** - cameras, bus GPS, bike docks, and roadworks - through Kafka and Flink, and proves the governance story end to end.
- Every consequential agent action is held at a **human approval gate that is itself an event on the stream** - the AI Act's human-oversight requirement as architecture, not policy prose.

## The Economics of the City Operating Room

- A city does not sell products; it sells **outcomes per budget euro**: minutes saved, incidents cleared, citizens served.
- Cost levers are operational: dispatch rolls, maintenance crews, congestion drag on the local economy, and penalty exposure under GDPR, the AI Act, and NIS2.
- The disruptive forces are already here: sensor estates grow faster than control-room headcount, citizen expectations are set by consumer apps, and EU law makes AI decisions explainable and appealable.
- The binding constraint is no longer sensing - it is **turning continuous signals into governed, accountable action**.

## The Challenge: Sensors Without Situational Awareness

- Each domain is monitored by its own system: cameras in one console, buses in another, roadworks in a third.
- A stale camera feed is triaged as a camera problem - even when the real cause is a fibre cut by roadworks 600 metres away.
- The result: **three separate tickets, three dispatches, and no shared evidence** for what is one infrastructure fault.
- Batch refresh makes it worse: by the time a nightly pipeline notices, the fault has cost hours, not minutes.

## The Solution: Current State on the Stream

- The streamhouse pattern: capture, transport, transform, govern, and serve the **current state** of the city continuously - newest-wins per camera, dock, bus line, and appliance.
- Flink collapses live feeds into a current-state layer that is always queryable; serving is push, not batch refresh.
- An agent runs **on the same stream as a first-class job** - watching freshness SLAs and cross-domain signals, not querying cold tables.
- One governed path from sensor event to recommended action, under the same policy and lineage the whole way.

## The Demo: A Working City Streamhouse

- Fully local blueprint repo, up with **one command** (`docker compose up -d`): Kafka, Flink, ingest, agent, and a real-time TypeScript map console.
- Ingests **four live domains** from London open data: JamCam cameras, BODS bus GPS, cycle-hire docks, and roadworks - fused in one stream, not four consoles.
- Flink computes latest-wins current state per entity; the console serves it over push with per-entity freshness SLAs on a live London map.
- Cold-start verification covers broker health, ingest flow, Flink current state, agent decisioning, and console serving in a single end-to-end check.

## Use Case: One Fault, One Ticket

- When a camera breaches its freshness SLA - **images refresh about every five minutes against a ten-minute SLA** (TfL JamCam probe, December 2026) - the agent checks the stream, not the vendor.
- If active roadworks sit within 600 metres, the agent correlates: one shared-infrastructure fault, one ticket to the works promoter, **instead of three separate dispatches**.
- The recommendation arrives as evidence: staleness measurements, the nearby works record, and the proposed action.
- The cost lever is direct: fewer truck rolls, faster mean time to repair, and a maintenance budget aimed at causes instead of symptoms.

## Use Case: Seeing the Whole Street

- The same current state answers citizen-facing questions: is my bus running, is there a dock to return my bike, why is this junction snarled.
- Cross-domain reasoning surfaces what no single console shows: disrupted bus routes diverting riders onto full bike docks.
- The agent flags the rebalancing action - move bikes out before the dock jams - with the disruption evidence attached.
- One platform, one pattern: change the use case, not the architecture.

## The Challenge: Agents That Cannot Prove Themselves

- Public sector cannot adopt agents that see everything and prove nothing: the AI Act makes human oversight of high-risk systems law, not preference.
- Decisions about city operations must be explainable, appealable, and auditable - "the model decided" is not a defence.
- Ad-hoc agent integrations bolt oversight on afterwards, where it is unverifiable.
- Auditors ask one question: **show me the record of who approved what, and when.**

## The Solution: The Human Gate Is an Event

- Every consequential agent action lands on `agent.actions` as a pending proposal - **three dedicated stream topics** carry proposals, human decisions, and audit records (`agent.actions`, `agent.control`, `agent.audit`).
- The executor consumes decisions: only a human `APPROVED` event executes an action; a rejection is recorded and never acted on.
- The human decision is itself an auditable stream event - the control room's approve button writes the record auditors ask for.
- The agent cannot act without a human approval event, by construction: the gate is in the data plane, not the interface.

## Reference Architecture

| Layer | Components | Role |
| --- | --- | --- |
| Capture | Cloudera Flow Management (NiFi) | CDC and continuous ingestion where data lives |
| Transport | Cloudera Streaming (Kafka, Schema Registry) | Observation, health, and agent topics |
| Transform | Cloudera Streaming Analytics (Flink) | Current state plus the agent as a stream job |
| Serve and govern | Iceberg, Impala, SDX (Ranger, Atlas) | Open formats, policy, lineage, audit |

- The demo runs the identical topology on Docker Compose; the Cloudera mapping is a migration, not a rewrite.
- Mistral models in a Cloudera-managed runtime power the recommendations, with rule-based fallback.

## Implementation Roadmap

- **0 - 3 months:** harden current-state topics with Apache Fluss; add the Iceberg history tier for replay and audit.
- **3 - 6 months:** governed chat agent on the pull side; SDX policy pack for the citizen-service queries.
- **6 - 12 months:** migrate capture to NiFi and transport to Streams Messaging on Cloudera, in the member state's jurisdiction of choice.
- **12 - 24 months:** Apache Ossie semantic layer so agents answer against certified business definitions; scale from one city to the estate.

## Expected Outcomes

- **Operational cost down:** one correlated infrastructure ticket replaces three uncoordinated dispatches, cutting truck rolls and duplicate diagnosis.
- **Faster repair:** SLA breaches surface at the earliest signal on the stream, not at the next batch window - hours of avoidable downtime per incident become minutes.
- **Audit cost down:** the approval trail is a queryable stream topic, not a reconstruction project for every review.
- **Platform cost avoided:** one governed streamhouse serves every future use case - transport today, environment and energy tomorrow - with no new stack per domain.

## Why Cloudera

- **Sovereign AI:** Mistral models tuned on the city's own data, running on the city's own Cloudera platform, in jurisdiction.
- **In-place execution:** open formats and in-place processing on the sensor estate's data - no export jobs, no egress tax.
- **Hybrid, anywhere deployment:** bare metal, private cloud, or any public cloud - the same platform in every jurisdiction.
- **Custom model development:** the city's rules and vocabulary tuned into its own sovereign model, not a shared black box.

## Why Cloudera - Competitors Fall Short

- **Snowflake:** storage relies on proprietary micro-partitions, and exiting means heavy SQL unload jobs, warehouse compute on the way out, and steep egress charges - with no bare-metal option at all.
- **Databricks:** compute runtimes and Unity Catalog governance are bound to US public clouds; governance metadata does not travel with the workload.
- **Hyperscalers:** leaving a closed PaaS means batch extract tools and CLI converters that dump data into flat files, losing fidelity and momentum.
- **Cloudera runs where the data lives** - on-prem, private cloud, or any public cloud - so sovereignty is an architectural fact, not a roadmap promise.

## Call to Action

1. **Assess:** inventory the city's existing sensor and event estates against the streamhouse pattern.
2. **Identify pilots:** pick one corridor - cameras plus roadworks is enough to prove fault correlation.
3. **Build the roadmap:** start with current state and the human gate; add history, semantics, and scale.
4. **Partner with Cloudera:** bring the platform into the jurisdiction the regulator requires.

## Sources

- Transport for London JamCam API live probe, December 2026 (camera counts, availability, refresh cadence)
- cloudera-streamhouse blueprint repository - demo implementation and end-to-end verification (github.com/BrooksIan/cloudera-streamhouse)
- EU Public Sector AI Use Cases, Cloudera + Mistral AI, November 2026
- Public Sector AI Use Cases - The Sales Engineer Playbook, Cloudera + Mistral AI, November 2026
- Cloudera Competitive Differences 2026, Cloudera, November 2026
