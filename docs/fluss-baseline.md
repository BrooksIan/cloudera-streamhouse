# Fluss / Flink performance baseline (phase 6.0)

Measured 23 Dec 2026 on the warm Fluss profile (`FLUSS_SINK=1`, `CAMERA_STATE_SOURCE=fluss`). Later phases cite these numbers. No serving or compute path changed in 6.0. Phase 6.1 through 6.8 numbers, then the serving retain, changelog log TTL, prefix lookup, changelog tail, and remaining-leftover probe results, are at the end of this page. The serving and architecture summary is in [`fluss.md`](fluss.md).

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
- **6.2** BFF bus recovery ~5 min and 21.2 million GPS records replayed from Kafka. Phase 6.2 result is below.
- **6.3** BFF poll 4.8–15.8 s and 263–267 MB actions scan every 10 s. Phase 6.3 result is below.
- **6.4** Agent earliest-offset replay ~4 hours at ~144 records/s.
- **6.5** SQL dual-write busy time (camera Kafka path 862 ms/s during replay) and the missing SQL checkpoint.
- **6.6** Agent broadcast cache held the city on every detector subtask. Pre-6.6 live checkpoints were **~48–52 MB**.
- **6.7** Full-row camera upserts cleared ticket and vision stamps. Phase 6.7 result is below.
- **6.8** History needed queryable Iceberg observation, corridor, and audit tables. Phase 6.8 kept the Kafka append job.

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

## Phase 6.2 — bus and train current state in Fluss

Measured 23 Dec 2026. Kafka `city.bus-gps` and `city.train-gps` stay the raw feed. Flink upserts the latest ping into `fluss_bus_state` (4 buckets) and `fluss_train_state`. The BFF reads those tables when `CAMERA_STATE_SOURCE=fluss` and still applies the 3-minute GPS TTL on serve. Kafka-only serving still keeps the in-memory GPS maps. GPS sources use `latest-offset` because the topics are unbounded append logs (`city.bus-gps` was 24.6 million records at measurement). `job.sql` is unchanged, including `scan.startup.mode=earliest-offset`.

| Path | Result |
|---|---|
| Lookup bus scan `GET /tables/buses` | **334 ms**, 8,201 PK rows, 1.94 MB; **3,332** live after the 3-minute TTL |
| Lookup train scan `GET /tables/trains` | **15 ms**, 342 PK rows; **134** live |
| BFF restart → cameras, buses, trains from Fluss | **17.7 s** (889 cameras, 3,325 buses, 138 trains) |
| 6.0 BFF recreate → buses from Kafka | **0 buses for ≥178 s**; first recovered count 3,724 at about **5 min** |
| e2e BFF restart | map buses **3,420** = Fluss live **3,420**; trains 145 |

The Fluss PK tables keep every vehicle id ever upserted. The BFF TTL drops stale rows so the map count matches live Fluss, not the raw table size. Kafka-only `job.sql` and the Kafka GPS consumer path were left in place for rollback.

`./tools/e2e-check.sh` passed the new bus/train restart checks on each run that reached BFF restart. Full `E2E PASS` did not land: the TaskManager OOMKilled (exit 137) during Iceberg history queries, the same 4-slot / 6 GB cluster limit recorded in 6.0 and 6.1.

## Phase 6.3 — BFF follows Fluss PK changelogs

Measured 24 Dec 2026. Cold start still captures latest changelog offsets, scans the PK tables once, then catches up. After that the BFF follows cameras, docks, actions, buses, and trains. Disruptions, weather, air, transit, appliances, and incidents still scan every `FLUSS_POLL_MS=10000`. `FLUSS_SERVE=scan` restores the full-table poll. pyfluss `poll()` returns at most 500 records from one bucket, so the lookup sidecar drains every bucket and collapses each poll to the latest row per key.

| Path | Result |
|---|---|
| Lookup changelog poll from latest, idle (`timeout_ms=200`) | **~203 ms** p50 for cameras, docks, actions, buses, trains |
| Lookup lagged camera changelog, 20,000 records behind on all 4 buckets | **556 ms**, collapsed to **889** camera rows, all buckets caught up |
| Actions scan `GET /tables/actions` (311,003–322,376 rows, **345 MB**) | **5.3 s** — MCP/health still pay this; the BFF follow loop does not |
| BFF lookup mix after follow starts | changelog polls for the five tables; no `/tables/cameras` or `/tables/actions` |
| New pending card on `/api/agent-events` | **1.57 s** after a Fluss upsert (`replay-1e4e50b1d841`) |
| Camera `capture_ts` on the board | advanced **01:42:28 → 01:45:46** from the changelog, without a camera table scan |
| BFF process while following | **3–12% CPU**, **0.17–0.46 GiB** (6.0 poll: 100–166% CPU, 1.0–2.0 GiB) |
| BFF recreate → cameras, buses, trains from Fluss | **21.7 s** (889 cameras, 738 buses, 3 trains) |
| `FLUSS_SERVE=scan` rollback | health `flussServe=scan`; lookup logs returned to `/tables/cameras` and `/tables/actions` |

The console strip showed 889 cameras, 675 buses, 3 trains, 797 docks, and the replay pending card. Live trains were sparse at 01:48 London time. The TaskManager later OOMKilled (exit 137) at **6.66 GiB**, the same 6 GB cluster limit as earlier phases. `docker start streamhouse-flink-taskmanager-1` restored the TaskManager; the SQL job was submitted again.

`./tools/fluss-baseline.sh` now also times idle changelog polls and records `FLUSS_SERVE`.

## Phase 6.4 — agent reads the camera PK changelog

Measured 24 Dec 2026. In the Fluss profile the detector consumes `fluss_camera_state` with `scan.startup.mode=full`: current PK snapshot, then the changelog. Insert and update-after rows become observation records; freshness stays `ingested_at − capture_ts` against the Ossie SLA. Kafka-only, and `AGENT_CAMERA_SOURCE=kafka`, still read `jamcam.observations` from earliest offset. Flink keeps throttle and HITL state only. Replay still publishes `agent.replay` and does not write `jamcam.observations`. PK snapshot reads need `fluss-fs-s3-1.0.0.jar` on the Flink lib volume.

| Path | Result |
|---|---|
| Agent cancel → RUNNING | **43.7 s** (6.0: **89 s**) |
| Camera PK snapshot, 4 buckets | buckets 0–2 finished **~52 s** after cancel; bucket 3 finished **~87 s** after cancel |
| Observation replay after restart | **none**. `flink-agent-detector` stayed at offset **2,369,185** with no active members while `jamcam.observations` grew with ingest |
| 6.0 earliest-offset replay | **~144 records/s**; 2.10 million records ⇒ **about 4 hours** |
| Stale camera after restart | pending card `act-f726649fc4d9` / `JamCams_00001.06742` at snapshot time |
| Replay freshness | `replay-2808aa1e1741` on `agent.replay`; live PK `capture_ts` stayed `2026-12-24T14:00:27+00:00`; last observation record was a live JamCam row |

`./tools/e2e-check.sh 1200` printed **E2E PASS in 549s**. Host tests: 126 OK. The TaskManager stayed up (`oom=false`) for the restart sample and the e2e run.

## Phase 6.5 — Fluss SQL writes PK tables only

Measured 24 Dec 2026. `job-fluss.sql` upserts Fluss PK tables from the raw Kafka feeds and no longer writes compacted `camera_state`, `city_disruption_state`, `city_weather_state`, `city_air_state`, `city_bike_state`, or `city_transit_state`. Those topics stay on Kafka-only `job.sql`, which is unchanged, including `scan.startup.mode=earliest-offset`. Restore `flink/sql/job-fluss-dual.sql` to dual-write again. The Fluss SQL job now checkpoints every 10 s (`EXACTLY_ONCE`); SQL client jobs do not inherit the JobManager interval.

| Path | Result |
|---|---|
| SQL job graph | `insert-into_fluss.fluss.fluss_camera_state,...`; no `camera_state[` Kafka sink |
| Compacted `camera_state` log end | froze at **122,403,360** after the dual-write job stopped |
| SQL checkpoint after catch-up | **857,792 bytes**, **41–243 ms**, 122 completed |
| 6.0 SQL checkpoint | **none** (0 completed) |
| Camera Fluss writer busy after catch-up | **2 ms/s** |
| 6.0 camera Kafka path busy during replay | **862 ms/s** |
| Console / MCP / agent | BFF 889 cameras, changelog follow; MCP `city_camera_state` returned a live Fluss row; agent still opened HITL cards |
| SQL TaskManager restore | checkpoint **21** restored after `docker start streamhouse-flink-taskmanager-1` |

The first e2e attempt hit the same TaskManager **OOMKilled (exit 137)** cluster limit as earlier phases, during an Iceberg history `SELECT` plus the checkpointed SQL job. After the TaskManager restart, SQL recovered from its checkpoint. `./tools/e2e-check.sh 1200` then printed **E2E PASS in 778s**. Kafka-only `job.sql` was left unchanged for `CAMERA_STATE_SOURCE=kafka`.

## Phase 6.6 — agent looks up city context from Fluss

Measured 24 Dec 2026. In the Fluss profile the camera, dock, and corridor detectors look up disruption, weather, air, transit, and incident rows from Fluss at event time. Nearby-works correlation scans the disruption PK table; weather and air are one-row lookups; the corridor detector PK-looks up the incident named on the appliance GPS ping. A 2 s process-local scan cache keeps dock ticks from rescanning transit once per BikePoint. That cache is not Flink state. Kafka-only, and `AGENT_CONTEXT=broadcast`, keep the fused Kafka broadcast cache. Async native lookups stay on.

| Path | Result |
|---|---|
| Agent job graph | four `KEYED PROCESS` detectors; no `Keyed-Co-Process-Broadcast` |
| Agent checkpoint after catch-up | **1.75–3.52 MB**, **54–489 ms**, 59 completed |
| Pre-6.6 broadcast agent checkpoint | **~48–52 MB**, duration 20–33 s against a 10 s interval |
| 6.0 agent checkpoint during earliest-offset replay | **2.4–7.0 MB** |
| Native `city_context` scan from the TaskManager | **662 ms** cold, **30–33 ms** warm; 59 active disruptions |
| Infra-fault card | `act-a06a337aecb3` / `JamCams_00001.06550` cited `TIMS-224034` at **605 m** |
| HITL | approve of `dock-5f553c5a1740` reached `EXECUTED`; corridor `cor-8ce10b1038fe` reroute changed the drawn route |
| `jamcam.observations` consumer | `flink-agent-detector` stayed idle; offset **2,369,185** |

The first e2e attempt hit the same TaskManager **OOMKilled (exit 137)** cluster limit as earlier phases. After `docker start streamhouse-flink-taskmanager-1`, a second run raised a corridor card after the appliance had already left `en-route`, so the approved reroute was skipped. The corridor detector then PK-looked up the GPS `incident_id` instead of scanning every incident. `./tools/e2e-check.sh 1200` printed **E2E PASS in 467s**. Host tests: 128 OK.

## Phase 6.7 — split Fluss writers by column

Measured 24 Dec 2026. Camera and corridor PK tables gained nullable stamp columns. Current-state SQL upserts camera identity and capture only. The agent upserts last ticket and correlation. Vision upserts the still label. Fluss LastRow merge keeps unspecified columns. Changelog still emits the full merged row, so lookup and the BFF keep replacing the served camera. `CaptureChangeFilter` drops changelog rows whose capture signature is unchanged, so ticket and vision stamps do not re-fire detectors. `FLUSS_PARTIAL=0` restores `job-fluss-full.sql`, which writes the whole camera row and clears the stamps. Kafka-only `job.sql` is unchanged, including `scan.startup.mode=earliest-offset`.

| Path | Result |
|---|---|
| SQL camera insert | identity and capture columns only; camera writer running on `680f596a` |
| Live camera schema | **19** columns after `ALTER TABLE ... ADD` |
| Ticket stamp | `JamCams_00001.01429` kept `Grt Cambridge Rd/Bullsmore Ln` / lat **51.6799** with `act-3ac1b0fa484d` |
| Vision stamp | same camera kept identity, capture, and ticket after `vision_label=queued`; later SQL ingest moved `ingested_at` to **15:56:49** and left the stamps in place |
| Corridor verdict | `E422` wrote `corridor-blocked` with `disruption_id=TIMS-LIVE-58-REJECT3`; vision then stamped `JamCams_00001.01401` without clearing verdict or disruption |
| Live stamp counts after e2e | **615** cameras with `last_action_id`, **189** with correlation, **4** with `vision_label` |
| Agent camera ticket sink | partial `INSERT` into `fluss_camera_state` (`fluss_camera_state` writer on job `5c5c97e0`) |
| SQL checkpoint after catch-up | **860,944 bytes**, **110 ms** |
| Agent checkpoint after restore and e2e | **51.1 MB**, **24 s** |
| HITL | approve of `cor-965edb93fbe4` reached `EXECUTED` and changed the drawn route; `hitlEnforced` stayed true |
| Console | BFF 889 cameras, `cameraStateSource=fluss`, changelog follow |

The first e2e attempt hit the same TaskManager **OOMKilled (exit 137)** cluster limit as earlier phases, during BFF recreate plus Iceberg history lookups. After `docker start streamhouse-flink-taskmanager-1`, the delayed corridor card arrived after the appliance had already left `en-route`, so the approved reroute was skipped. `./tools/e2e-check.sh 1200` then printed **E2E PASS in 638s**. Host tests: 130 OK.

## Phase 6.8 — Fluss lake tiering decision gate

Measured 24 Dec 2026. The spike tried Fluss 1.0 lake tiering into Iceberg on MinIO and kept the Kafka append job `flink/sql/job-iceberg.sql`. History still reads `iceberg.history.iceberg_camera_observations`, `iceberg_corridor_history`, and `iceberg_agent_audit`. Union read of lake history and the existing History queries did not pass, so the append job stays.

Live Fluss tables remain the 12 current-state PK tables. There is no Fluss log of `jamcam.observations`. A PK lake table would keep the latest row, which is a different shape from the day-partitioned append history the console, MCP, and Ossie already query.

| Check | Result |
|---|---|
| Cluster datalake | Dynamic `datalake.enabled=true`, Iceberg JDBC catalog, warehouse `s3://iceberg/fluss-lake-spike`. History warehouse stayed `s3://iceberg/warehouse` |
| Probe | Log table `lake_obs_probe` with two rows: `JamCams_probe` at **2026-12-23T14:05:00Z** and **2026-12-24T16:38:00Z** |
| Union read | Returned those **2** Fluss rows when `fluss-lake-iceberg-1.0.0.jar` was on the SQL client classpath |
| Lake-only `` `lake_obs_probe$lake` `` | Failed: `FlinkCatalogFactory.createCatalog(String, Map)` — Fluss lake plugin is Iceberg **1.10.1**; the History cluster runtime is Iceberg **1.12.0** |
| S3 tiering job `de20a627` | Assigned the probe split (`startingOffset=-2`, `stoppingOffset=2`) and stayed RUNNING. MinIO kept only the 972 B table metadata. **0** data files |
| Lake writer | Retried `ApplyUserAgentInterceptor` / `ExecutionInterceptor` while Iceberg AWS **1.10.1** sat beside the History **1.12.0** bundle |
| Shared lib mix | The same 1.10.1 jars on `flink-lib` made History `SELECT` fail with `InvalidClassException` on `SupportsIndexProjection`. Camera History returned **502** until the spike jars were removed |
| Slots | Tiering took the last of **4** slots. SQL, agent, and Iceberg append stayed RUNNING |
| Hadoop local warehouse | Coordinator wrote metadata under `/tmp/fluss-lake-spike`. Flink could not load `fluss.lake_obs_probe` from that coordinator-local path |

After the jars came off the shared volume, `/api/history/camera/JamCams_00001.01429` returned **80** rows and the corridor post-mortem returned the **ICEBERG-SEED** 14:05 verdict. Iceberg append job `ef092bcd` stayed RUNNING (checkpoint **145**, 5,895 bytes). BFF stayed at **889** cameras, `cameraStateSource=fluss`, changelog follow. Lookup listed 889 cameras. The probe table was dropped, `datalake.enabled` set back to `false`, and the spike prefix was removed from MinIO. `flink/init-lib.sh` now drops leftover lake and Iceberg 1.10.1 jars so a persisted volume cannot mix those runtimes with History 1.12.0.

The TaskManager then **OOMKilled (exit 137)** during a History `SELECT`, the same 4-slot / 6 GB cluster limit recorded in 6.0. After `docker start streamhouse-flink-taskmanager-1`, SQL `680f596a`, agent `5c5c97e0`, and Iceberg append `ef092bcd` recovered to RUNNING from their checkpoints.

## Remaining scan tables and action-cache serving

Measured 24 Dec 2026 evening on the warm Fluss profile. After the cold scan the BFF now follows changelogs for disruptions, transit, appliances, and incidents as well as cameras, docks, actions, buses, and trains. Weather and air stay on the 10 s scan. Lookup `/health` counts cameras and the small tables and reads the action count from a changelog-backed cache. `/tables/actions/live` serves that cache after one warmup scan. MCP pending-action fallback uses `/tables/actions/live`. Kafka still overlays live appliance and incident rows. `FLUSS_SERVE=scan` remains the full-table poll rollback.

| Path | Before | After |
|---|---|---|
| Lookup `/health` | **4.1–7.4 s**, scanned 507,446 action keys | **64–124 ms**, 890 cameras, action count from cache |
| `GET /tables/actions/live` | **5.9–9.2 s**, still scanned every action key | **106–267 ms**, 6,000 live rows |
| BFF follow set | cameras, docks, actions, buses, trains | those five plus disruptions, transit, appliances, incidents |
| BFF scan loop | six tables every 10 s | weather and air only |
| BFF process | 3.7% CPU, 82 MiB | **3.2% CPU**, **82 MiB** |
| Injected fire `INC-my25by8t` | — | reached `/api/state` as `STAINES ROAD (near works)` |

The lookup sidecar rose from about 443 MiB to **966 MiB** while holding the 510k action-id set and the 6,000-row live cache. HITL stayed enforced.

## Retain loop and History / JamCam caches

Measured 24 Dec 2026 evening on the warm Fluss profile. Lookup now deletes bus and train rows older than three minutes, resolved incidents older than ten minutes, and action keys outside the live window: pending tickets among the newest 20,000 or updated in the last six hours, plus the newest 1,000 resolved rows. `FLUSS_RETAIN=0` disables the loop. Existing PK tables cannot take `table.kv.ttl` by ALTER, so that option is set only on new bus and train CREATE TABLE statements. BODS republishes stale bus fixes, so ingest now drops GPS older than three minutes; otherwise Flink would rewrite the deleted rows.

| Path | Before | After |
|---|---|---|
| `fluss_bus_state` | **8,942** rows, 5,824 stale | **3,083** rows after retain; ingest published **3,078–3,099** live fixes |
| `fluss_train_state` | **506** rows, 422 stale | **75–80** rows |
| `fluss_incident_state` | **703** rows, 700 resolved | **3–5** live rows |
| `fluss_agent_action` | **510,720** keys | **59,905** keys after two retain passes |
| History `/api/history/corridor` | **25.3 s** every read | first read **25.3 s**, repeat within 60 s **3 ms** (`X-History-Cache: hit`) |
| History `/api/history/audit` | **45.9 s** every read | first read **45.9 s**, repeat **4 ms** |
| JamCam `/api/camera-image/:id` | **336–352 ms** every fetch | first fetch **336–352 ms**, same 30 s bucket **2 ms** (`X-Image-Cache: hit`) |

The duty board stayed LIVE with 890 cameras, about 3,000 buses, HITL on, and pending corridor cards. Lookup memory was **1.63 GiB** after the first 510k-key action scan and retain pass. After that table shrank, a lookup recreate scanned 60,000 remaining keys and settled at **300 MiB**. Warmup and retain now drop the scan list and collect garbage so a later large pass does not keep that spike. BFF stayed at **81 MiB**.

## Changelog log TTL

Measured 24 Dec 2026 evening on the warm Fluss profile. Live PK tables now keep one day of changelog (`table.log.ttl`) and two hours of local segments (`table.log.local-ttl`). Remote log storage is already on, so expired local copies stay readable from the remote tier until the one-day log TTL. Current KV rows are unchanged. `ALTER TABLE ... SET` applied the options on the 12 live tables without dropping them. New clusters get the same WITH options from `job-fluss.sql`, `job-fluss-full.sql`, `job-fluss-dual.sql`, and the agent action/corridor CREATE TABLE statements. `flink/submit-job.sh` re-applies the ALTER on Fluss submit.

| Path | Before | After |
|---|---|---|
| Tablet `/tmp/fluss/data` | **8.7G** | **4.5G** |
| `fluss_camera_state` local dir | **5.9G** | **1.9G** |
| `fluss_agent_action` local dir | **592M** | **414M** |
| Lookup `/health` | 890 cameras | **890** cameras, 3,013 buses, 32,820 action keys |
| Board | LIVE, HITL on | LIVE, HITL on, 24 executed `route-advisory` cards |

`./tools/e2e-check.sh 900` printed **E2E PASS in 797s**. Domain ReAct showed `dock-rebalance=1 route-advisory=1 corridor=1`. SQL `680f596a`, agent `94b1b342`, and Iceberg append `ef092bcd` stayed RUNNING. Lookup RSS was **676 MiB**. BFF was **69 MiB**.

## Prefix lookup

Measured 26 Dec 2026 on the warm Fluss profile. `fluss_agent_action` stays keyed by `action_id`. A second PK table, `fluss_entity_action`, stores the same ticket under `(camera_id, action_id)` with `'bucket.key' = 'camera_id'`. Lookup backfills that table from the action scan, then follows the action changelog. `GET /prefix/actions/{id}` is a native Fluss prefix lookup. MCP `city_camera_state` attaches those tickets. The live `fluss_agent_action` table was not dropped.

| Path | Result |
|---|---|
| Full `GET /tables/actions` | **1,674 ms**, 21,000 rows |
| Prefix lookup for `JamCams_00001.09080` | **376** rows, matching the full-scan filter; p50 **111 ms** |
| Prefix lookup for `JamCams_00001.06850` after TaskManager recovery | **38** rows, p50 **102 ms** |
| MCP `city_camera_state` `JamCams_00001.01403` | `actionLookup=prefix`, **10** tickets |

The TaskManager had OOMKilled (exit 137) about six hours earlier, the same 6 GB limit recorded in 6.0. After `docker start streamhouse-flink-taskmanager-1`, SQL `680f596a`, agent `94b1b342`, and Iceberg append `ef092bcd` returned to RUNNING. Lookup then listed **4,115** buses and **140** trains. HITL stayed on.

## Changelog tail

Measured 26 Dec 2026 on the warm Fluss profile. Flink SQL can read `fluss_agent_action$changelog` and `$binlog` as batch virtual tables. Those jobs take the last Flink slot, so History cannot query while they run. Lookup `GET /changelog/{name}/tail` reads the same PK changelog through pyfluss and returns each record with its change type. Serving follow still collapses to the latest row per key. No live PK table was dropped, and no standing `$changelog` job was submitted.

| Path | Result |
|---|---|
| `$changelog` earliest LIMIT 8 | **24.82 s**, 8 insert rows; spare slot occupied |
| `$binlog` earliest LIMIT 6 | **103.91 s**, 6 insert rows with `before`/`after` |
| Lookup `/changelog/cameras/tail?limit=8` | **0.06–0.12 s**, 4 `update_before` and 4 `update_after` |
| Lookup `/changelog/buses/tail?limit=8` | **0.15 s**, 8 retain `delete` records |
| Lookup `/changelog/actions/tail?limit=8` | **0.05–0.09 s**, retain deletes plus one insert |

After the Docker restart that followed a full host disk, the agent plan had grown to 65,701 bytes and Java `writeUTF` rejected it. Domain children already register the lookup tools, so the environment copies were removed. The live plan measured 56,298 bytes and agent job `e8bc58e4` submitted. The TaskManager then exited 127 after a chromadb native SIGSEGV. The LTM persist dir had grown to **46G** (`link_lists.bin` apparent size **3.7T**). The 512 MiB cap now runs before Chroma opens and again after each remember. After the oversized index was removed, `docker start streamhouse-flink-taskmanager-1` brought SQL `f3ef7932`, agent `e8bc58e4`, and Iceberg append `5b4b12d7` back to RUNNING. Lookup then listed **890** cameras, **3,991** buses, and **134** trains. The board stayed LIVE with HITL on and 776 pending cards.

## Remaining leftover probe

Measured 26 Dec 2026 on the warm Fluss profile. Versioned merge, aggregation merge, and log tables work on new Fluss 1.0 tables. Live serving stays on the last-row PK tables. Merge engine and `table.kv.ttl` cannot be ALTERed onto the live GPS tables, GPS timestamps are STRING, and versioned/aggregation tables ignore deletes, so retain could not drop stale keys. The last 1,600 bus changelog records and 200 train records had **0** timestamp regressions. Probe tables were dropped. The 13 live `fluss` tables stayed in place.

| Path | Result |
|---|---|
| Last-row probe, newer then older | kept the older row (`fix_ms=1000`) |
| Versioned probe, newer then older | kept the newer row (`fix_ms=2000`) |
| Versioned CREATE with STRING `timestamp` | rejected: version column must be INT, BIGINT, TIMESTAMP, or TIMESTAMP_LTZ |
| `ALTER TABLE ... SET ('table.merge-engine' = 'versioned')` | rejected: option cannot be altered |
| `ALTER TABLE ... SET ('table.kv.ttl' = '5 min')` | rejected: option cannot be altered |
| Aggregation probe, three `pending=1` writes | `pending=3` |
| SQL `DELETE` on versioned / aggregation | rejected |
| pyfluss `delete` on versioned / aggregation | returned success; lookup still found the row |
| Log table probe, two JamCam observations | both rows remained readable |
| Live `fluss_bus_state` / `fluss_train_state` | last-row, no `table.kv.ttl`, no merge-engine |
| Lake / Gateway / TypeScript client | Fluss 1.0.0, History Iceberg 1.12.0, no lake jars, no Gateway service, no official TypeScript client |

SQL `f3ef7932`, agent `869d56e7`, and Iceberg append `5b4b12d7` stayed RUNNING. History camera query returned **80** rows in **23.7 s**. Lookup listed **890** cameras, **3,914** buses, and **146** trains. The board stayed LIVE with HITL on.
