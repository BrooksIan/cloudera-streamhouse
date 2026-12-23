# Fluss / Flink performance baseline (phase 6.0)

Measured 23 Dec 2026 on the warm Fluss profile (`FLUSS_SINK=1`, `CAMERA_STATE_SOURCE=fluss`). Later phases cite these numbers. No serving or compute path changed in 6.0. Phase 6.1 numbers are at the end of this page.

Stack at measurement: 889 cameras, ~5,500–6,000 live buses, `fluss_agent_action` 233,766 keys, `jamcam.observations` 2.11 million records, `city.bus-gps` 21.2 million records. BFF poll interval is `FLUSS_POLL_MS=10000`.

## Serving

| Path | Result |
|---|---|
| Lookup point `GET /tables/cameras/{id}` (sidecar local, n=30) | p50 103 ms · **p95 108 ms** |
| Lookup camera scan `GET /tables/cameras` (n=10, 889 rows, 370 KB) | p50 19 ms · **p95 35 ms** idle |
| Lookup actions scan `GET /tables/actions` (233,766–237,053 rows, **263–267 MB**) | **4.9–6.0 s** |
| ReAct `lookup_camera` hop TaskManager → sidecar (BFF polling) | p50 105–108 ms · **p95 0.74–2.17 s** |
| BFF Fluss poll of 9 tables in parallel | **4.8–15.8 s**, dominated by the actions scan |
| BFF `GET /api/state` | **2.21–2.29 MB**, host 1.3–4.6 s |
| BFF process | ~1.0–2.0 GiB, 100–166% CPU while polling |

The 8 s camera-scan timeout and 30 s actions timeout sit close to these poll costs. A later `./tools/fluss-baseline.sh` run aborted the camera fetch at 8 s while the actions scan took 15.8 s. Refresh failures (`TimeoutError`) showed up whenever the actions scan overlapped the next poll.

## Flink

| Job | Checkpoint | Sink / busy |
|---|---|---|
| Current-state SQL dual-write | **none** (`job-fluss.sql` never sets checkpointing; 0 completed) | After catch-up: camera Fluss writer 2,107,819 records, busy 0–3 ms/s. During replay: camera Fluss writer busy **406 ms/s**; Kafka `camera_state` path busy **862 ms/s** |
| Agent | **2.4–7.0 MB** during earliest-offset replay, duration 20–163 s against a 10 s interval | Observation source backpressured **947–986 ms/s**. ReAct operator busy **999–1000 ms/s** |
| Iceberg append | **3.2 KB**, ~100 ms | History `SELECT` jobs take cluster slots while they run |

SQL replay of 2.1 million observations finished in about 1–2 minutes when the TaskManager stayed up (~5k–37k records/s depending on contention). The SQL job has no restart strategy recovery: a TaskManager loss fails it, and cameras freeze until the job is submitted again.

## Restarts

| Event | Result |
|---|---|
| Agent cancel → RUNNING | **89 s** (includes submitter sleep and Fluss wait) |
| Agent observation replay from earliest offset | **~144 records/s** after restart; 2.10 million records ⇒ **about 4 hours** to catch up |
| BFF recreate → `/api/health` | **14 s** |
| BFF recreate → 889 cameras from Fluss | **22 s** |
| BFF recreate → buses from Kafka | **0 buses for ≥178 s**; first recovered count 3,724 at about **5 min**; 5,065 buses shortly after. Cause: `fromBeginning` replay of 21.2 million `city.bus-gps` records with a 3-minute TTL |

## Cluster limits seen during the run

- TaskManager **OOMKilled (exit 137)** repeatedly while the agent replayed earliest offset and issued Iceberg history lookups. Docker VM RAM is 15.84 GiB; TaskManager process size is 6 GB.
- Cluster has **4 slots**. Two concurrent Iceberg `SELECT` jobs plus the agent and Iceberg append left no slot for the SQL job (`NoResourceAvailableException`).
- Agent checkpoint failures accumulated across TaskManager losses (139 failed vs 8 completed on one job id).

## What later phases must beat

- **6.1** ReAct lookup p95 2.17 s under poll load, 108 ms idle point lookup.
- **6.2** BFF bus recovery ~5 min and 21.2 million GPS records replayed from Kafka.
- **6.3** BFF poll 4.8–15.8 s and 263–267 MB actions scan every 10 s.
- **6.4** Agent earliest-offset replay ~4 hours at ~144 records/s.
- **6.5** SQL dual-write busy time (camera Kafka path 862 ms/s during replay) and the missing SQL checkpoint.

Re-measure with `./tools/fluss-baseline.sh`. Restart timings stay manual: cancel/resubmit the agent, then recreate the BFF.

## Phase 6.1 — native Fluss lookups in the agent

Measured 23 Dec 2026 after the TaskManager Python image gained `pyfluss==1.0.0`. ReAct tools look up Fluss from the TaskManager. `FLUSS_LOOKUP_MODE=sidecar` restores the HTTP hop. The BFF, MCP, and pull agent still use the lookup sidecar. Host tests stay stdlib-only (126 tests). `pyfluss` declares `pandas>=2.3.1`; the Flink image restores `pandas==2.2.3` so Apache Flink 2.3.1 keeps its pandas pin.

| Path | Result |
|---|---|
| Native `lookup_camera` from TaskManager, 20 warm samples, BFF polling | p50 **102 ms** · p95 **104 ms** |
| Native `lookup_camera` over 25 s covering BFF polls (n=229) | p50 **105 ms** · **p95 133 ms** · max 242 ms |
| Sidecar hop TaskManager → lookup over the same 25 s window (n=54) | p50 106 ms · **p95 2.45 s** · max 4.38 s |
| 6.0 ReAct hop under poll | p95 **0.74–2.17 s** |

Pending camera cards still showed `lookup_camera`. HITL approve of `act-64e817692836` reached `EXECUTED`. Sidecar rollback on the TaskManager still returned the camera row.

`./tools/e2e-check.sh` reached the ReAct `lookup_camera` and HITL execute steps on each run. Full `E2E PASS` did not land: the TaskManager OOMKilled (exit 137) during earliest-offset agent replay plus Iceberg history queries, the same 4-slot / 6 GB cluster limit recorded in 6.0.
