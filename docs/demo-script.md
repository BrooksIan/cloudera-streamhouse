# Streamhouse demo script

Presenter script for the live London board at [http://localhost:8200](http://localhost:8200).

Three cuts:

| Cut | Length | Use |
|---|---|---|
| Full recording | 10–12 min | SE / architecture walkthrough |
| Short cut | 3 min | Title card, map, one correlated ticket, HITL, fire, close |
| Live duty | 15 min | Operators in the room |

Speak the **Say** lines. Do the **Do** lines. Hold each shot for the time in **Hold**.

The Fluss profile is the recording stack. Current state is in Fluss PK tables. History is Iceberg. The SLA clock, the fleet strip, MCP, and the pull agent share one Ossie metric SQL. The board calls those MCP tools from Ask buttons, duty chips, **TOOLS**, and **Replay yesterday**. Approve and Reject stay on the HITL card.

---

## Before you record

Start the Fluss stack and wait until the board is live:

```bash
export FLUSS_SINK=1 CAMERA_STATE_SOURCE=fluss
docker compose --profile fluss up -d
./tools/e2e-check.sh
open http://localhost:8200
```

The board opens in **OPERATOR** mode. Click **PRESENTER** before the recording cuts so **INJECT INCIDENT** and **HITL GATE** are on screen. The operator desk uses **CREATE INCIDENT** for the same fire beat, and **HUMAN IN THE LOOP** to turn the gate off or on.

Record only when all of these are true:

- Header shows **● LIVE**
- **PRESENTER** is selected for the recording cuts
- **HITL GATE: ENFORCED**. If it reads **AUTO-EXECUTE**, click it once
- Freshness strip **fleet % fresh** is well above 0, and **newest capture age** is minutes, not hours
- **SLA** clock reads `Ossie streamhouse_city`
- Header shows **ASK** chips: **SLA breaches**, **Empty docks**, **Pending approvals**, **Corridor 14:05**
- Header shows **TOOLS**
- Agent feed has at least one **PENDING_APPROVAL** card, preferably **INFRA FAULT · MULTI-DOMAIN**
- Browser zoom 100%, window about 1440×900 or 1920×1080, bookmarks bar hidden
- Buses hidden: **BUSES** chip dimmed, no purple bus clusters on the map
- Watch drawer closed, no leftover camera or incident panel

If every camera is **DEAD** and capture age is hours old, stop. The current-state job is not serving fresh JamCam rows. Do not record that board.

Optional terminal, already open off-camera, for the MCP beat:

```bash
cam=$(curl -s http://localhost:8200/api/state | python3 -c 'import json,sys; print(json.load(sys.stdin)["cameras"][0]["camera_id"])')
./tools/ask-city.sh "What is the freshness of $cam?"
./tools/ask-city.sh "Which cameras breach the freshness SLA right now?"
```

Do not flip **HITL GATE** to AUTO-EXECUTE. Do not bounce Flink during the take.

---

## Full recording (10–12 min)

### 0. Title (0:00–0:20)

**Shot:** Title card, or the repo README header.

**Say:** This is a working Streamhouse on live London open data. Kafka carries the feeds. Flink keeps the current state of the city in Fluss. A Flink agent watches that state, and every consequential action waits for a human.

**Hold:** 8s on the title, then cut to the board.

### 1. The live board (0:20–1:30)

**Do:** Open [http://localhost:8200](http://localhost:8200). Pause on the full board. Move the cursor across the header groups **DUTY**, **MOBILITY**, **AIR**, then the **ASK** chips.

**Say:** This is the city current-state board. Cameras, docks, roadworks, rail, air, and fire appliances share one map. The numbers are live. Nothing here is a nightly refresh.

**Hold:** 15s on the map at city zoom. Point at camera clusters, then the freshness strip.

**Say:** Freshness is a governed SLA: a camera is fresh only if its last capture is within ten minutes. The strip is the fleet view of that SLA. Fleet percent fresh and SLA breaches are the Ossie metrics `fleet_fresh_pct` and `sla_breach_count`.

**Do:** Click **SLA breaches**. Read the breach count and the fresh percent off the answer. Close the answer if it covers the map.

**Say:** That chip asks the same MCP tool the pull agent uses for “which cameras breach the freshness SLA right now?”

**Do:** Click **CASES**. Open one disrupted road, for example **A40**. Let the map fit the corridor. Click **Ask about this corridor**. Read the headline. Close the drawer.

**Say:** When a watched road leaves Good, the board opens one duty case. The case joins nearby works and cameras. A case with no fresh camera is blind. Ask about this corridor reads yesterday’s Iceberg verdicts for that history path and shows the governance stamp.

### 2. Map as the operating picture (1:30–2:20)

**Do:** Click **DUTY**. Pause. Click **MOBILITY**. Pause. Click **PRESENTER** so the recording picture returns, with buses still hidden.

**Say:** Duty hides the mobility layers and keeps stale cameras, works, and fire. Mobility does the reverse. The officer chooses the picture; the stream stays the same.

**Do:** Click **LAYERS**, uncheck **Bike docks**, check it again, close the panel.

**Say:** Every city layer can leave the map without leaving the stream.

### 3. One fault, one ticket (2:20–4:20)

**Do:** On the agent feed click **INFRA FAULT**, then **PENDING ONLY**. Open one **INFRA FAULT · MULTI-DOMAIN** card. Click the camera name so the map flies to it.

**Say:** A stale camera is not always a camera fault. If roadworks sit a few hundred metres away, the agent correlates one infrastructure ticket instead of three dispatches.

**Hold:** On the card. Point at the recommendation, the works distance, the governance stamp, and the ReAct tool line if it is present.

**Say:** The card carries the evidence: how stale the frame is, which works are nearby, and which lookups the Flink agent actually ran. The recommendation is a proposal. It is not an action.

**Do:** If the ReAct line is visible, read two tool names aloud, for example `lookup_camera` and `lookup_disruption`.

**Say:** The agent is a Flink job on the same cluster as current state. It looks up the live row, then drafts. The human still decides.

### 4. The human gate (4:20–5:20)

**Do:** Click **Approve** on that infra-fault card. Wait until the card shows **EXECUTED** or leaves the pending filter. Click **PENDING ONLY** off, then on again if needed.

**Say:** Approve writes a human decision onto the stream. The executor acts only on that event. Reject is recorded and never acted on. The gate is in the data plane, not only on the button.

**Hold:** 8s on the executed card or the updated feed.

**Say:** HITL stays enforced for the demo. The agent cannot approve itself.

### 5. Camera evidence and governed metrics (5:20–6:40)

**Do:** Click a camera on the map, preferably a fresh one. Show the JamCam still. Click **Ask about this camera**. Wait for the Ossie citation and the governance stamp.

**Say:** The still is the live frame, proxied with TfL attribution. Ask about this camera reads the same current-state row the agent uses, and cites the Ossie model `streamhouse_city`. This path is read-only. It does not open a write.

**Do:** Click **Replay yesterday** on that same camera. Wait for the replay line. Leave the new card pending.

**Say:** Replay yesterday publishes one proposal from an Iceberg observation. The live capture stays on the current frame. The proposal still waits at the gate.

**Do:** Close the camera panel. Click the **SLA** clock. Read `fleet_fresh_pct` and `sla_breach_count`. Close the drawer.

**Say:** The agent does not invent what stale means. The console, the detector, MCP, and the drafting prompt share one versioned SLA, and the drawer lists the live metric values from that SQL.

### 6. Fire corridor (6:40–8:10)

**Do:** Close any detail panel. Click **INJECT INCIDENT**. Wait for **incident dispatched**. Watch the map for the appliance route. Open the incident or appliance. If a **corridor-blocked** card appears, point at the still, capture age, and caption.

**Say:** Injecting an incident assigns the nearest appliance and draws the driving route. The agent checks the corridor the truck is committing to: works, road status, and a JamCam still ahead when one is fresh. A blocked corridor still waits at the gate. The truck does not reroute until a human approves.

**Do:** If a corridor card is pending and the reroute should appear on camera, click **Approve** once.

**Hold:** On the route and the card. If no corridor card appears within 20 seconds, stay on the map and narrate the route; do not wait in silence.

**Say:** Leave this fire running. The appliance stays on scene for two minutes. We will come back after History.

### 7. History, road watch, and MCP tools (8:10–9:50)

**Do:** Click **HISTORY**. Click **Corridor post-mortem**. If rows appear, hold 8s. If the panel is still querying after 20 seconds, skip to **Approval audit**. Then run **Approval audit** with the same skip rule.

**Say:** The live board reads Fluss current state. History is Iceberg, landed by the Kafka append job. The post-mortem asks why the corridor was blocked at 14:05. The audit asks what the officer approved. Those answers are queries over the lake, not a reconstruction from logs.

**Hold:** On each result table for 8s.

**Do:** Close HISTORY. Click **Corridor 14:05**. Read the headline. Close the answer.

**Say:** The duty chip asks that same 14:05 question through MCP `city_corridor_history`.

**Do:** Click **ROAD WATCH**. Pause on the closures with no camera, or on a dead camera. Close the drawer.

**Say:** Road watch is the pull side of the same city tools: which closures have no camera, and which cameras have gone dark on a closed road.

**Do:** Click **TOOLS**. Select `city_fleet_freshness`. Call it. Point at the JSON and the governance stamp. Close the drawer.

**Say:** TOOLS is the MCP catalog on the board. A read tool returns JSON and the same allow stamp. Approve and reject stay on the HITL card. Replay yesterday stays on the camera panel.

### 8. Fire stands down (9:50–10:40)

**Do:** Close the drawer. Return to the map. Click the injected incident if it is still open, or the returning appliance if the fire has already cleared.

**Say:** After two minutes on scene the fire is out. The incident leaves the board. The appliance status becomes returning, the route home is drawn, and the truck parks at its station.

**Hold:** If the truck is still on scene, hold on the incident and narrate the stand-down. If it is already returning, follow the route home. Read the station off the panel.

### 9. Close (10:40–11:20)

**Do:** Close panels. Return to the full map on **PRESENTER**, buses still hidden. Hold on **● LIVE** and **HITL GATE: ENFORCED**.

**Say:** Capture, transport, transform, govern, serve. Current state is the product. The agent works on that state. The human decision is itself an event. The same topology maps onto Cloudera Flow Management, Streams Messaging, Streaming Analytics, Iceberg, and SDX. This recording is the local blueprint of that path.

**Hold:** 6s on the board. Cut.

---

## Short cut (3 min)

Speak the **Say** lines. Point at the **On screen** items while you talk. Read every number, camera name, works distance, and call sign off the board. Do not invent them.

Value arc for this cut: one live city picture, one duty case from many feeds, one correlated ticket, a human gate, a fire on the same map, and an approval trail in Iceberg.

### 1. Live board (0:00–0:25)

**On screen:** Title **STREAMHOUSE · CITY CURRENT-STATE BOARD**. **PRESENTER** selected. **● LIVE**. SLA clock `fresh ≤ 10 min · Ossie streamhouse_city`. Map at city zoom: camera clusters, dock squares, works, rail, fire triangles. Buses hidden. Bottom strip: **fleet % fresh**, **p95 staleness**, **SLA breaches**, **fleet size**, **newest capture age**, **open cases**, **disrupted roads**, **pending rings**. Right rail: **Agent activity · HITL gates**, **INJECT INCIDENT**, **HITL GATE: ENFORCED**.

**Do:** Hold on the full board. Move the cursor across the map, then the freshness strip, then **HITL GATE: ENFORCED**.

**Say:** This is live London, not a nightly dashboard. Cameras, docks, roadworks, rail, and fire share one current-state map. A camera is fresh only if its last capture is within ten minutes. The strip is that SLA for the whole fleet: percent fresh, breach count, newest capture age. The agent on the right is already watching this state. Every consequential action waits at the human gate.

**Hold:** 8s on the map and strip.

**Value:** The audience sees one operating picture. Current state is the product. Freshness is governed. The agent and the human gate sit on the same board as the city.

### 2. Duty case (0:25–0:50)

**On screen:** Header chip **CASES** with the open-case count. Drawer **Duty cases**. Each row is a watched road, severity, fresh-camera count, and works count. Opening a case fits the corridor on the map. Detail shows camera count, dead cameras, linked works with severity, and the corridor cameras with freshness.

**Do:** Click **CASES**. Open one disrupted road, for example **A40**. Let the map zoom the corridor. Point at the joined works and cameras. Close the drawer.

**Say:** When a watched road leaves Good, the board opens one duty case. The case joins nearby works and the cameras that can see that corridor. A case with no fresh camera is blind. The officer does not hunt three screens for one road.

**Hold:** 6s on the zoomed corridor.

**Value:** Disruption, works, and cameras become one case. The map zooms to the road the officer actually has to work.

### 3. One fault, one ticket (0:50–1:30)

**On screen:** Feed chips **INFRA FAULT** and **PENDING ONLY**. Card title **INFRA FAULT · MULTI-DOMAIN**. Camera name with ⌖. Line **stale by N min vs 10 min SLA**. **Trace Log** with tools such as `lookup_camera` and `lookup_disruption`. Governance stamp **ALLOW city-current-read**. Recommendation naming nearby works and a TIMS reference. Status **PENDING_APPROVAL**. **Approve** and **Reject**. Map flies to the camera. Camera panel: still, **state**, **capture age**, **available**. Pulsing rings mark pending breaches.

**Do:** Click **INFRA FAULT**, then **PENDING ONLY**. Open one multi-domain card. Click the camera name so the map flies in. Point at stale age, works distance, Trace Log, and the recommendation. Leave the camera panel open through Approve, or close it if it covers the card.

**Say:** A stale camera is not always a camera fault. This card is the Flink agent reading live current state. The frame is past the ten-minute SLA, and roadworks sit a few hundred metres away. The agent raises one infrastructure ticket, with the evidence on the card: how stale, which works, which lookups it ran. The recommendation is a proposal. It is not an action.

**Hold:** 8s on the card and the zoomed camera.

**Value:** Correlation beats three separate dispatches. The audience sees the evidence, the tools, and the governance stamp. The ticket waits for a person.

### 4. Human gate (1:30–1:55)

**On screen:** **HITL GATE: ENFORCED**. **Approve** on the same card. After the click, status moves to **EXECUTED**, or the card leaves the pending filter. Pending rings on the map drop for that camera.

**Do:** Click **Approve** once. Wait. Do not click twice. If the card is still **PENDING_APPROVAL** after five seconds, wait again and keep talking. Do not click Approve a second time.

**Say:** Approve writes a human decision onto the stream. The executor acts only on that event. Reject is recorded and never acted on. The gate is in the data plane, not only on the button. The agent cannot approve itself.

**Hold:** 6s on the executed card or the updated feed.

**Value:** The audience sees that a proposal is not a dispatch. The human decision is itself an event.

### 5. Fire corridor (1:55–2:25)

**On screen:** **INJECT INCIDENT**, then **DISPATCHING…**. A red incident ring on the map. A fire triangle with a call sign. Incident or appliance panel: **assigned**, **status**, **route** reading **driving route drawn**. The map fits the route. JamCam stills along the path when a fresh camera is within 750 m. If a truck is already returning, its panel shows **returning to station**.

**Do:** Close leftover panels. If a fire from earlier is already returning, click that truck and zoom the route home. Otherwise click **INJECT INCIDENT**. Wait for the route. Open the incident or the assigned appliance. Read the call sign and station off the panel. If no route appears after 15 seconds, stay on the map, narrate the open incident, and go to History.

**Say:** Injecting an incident assigns the nearest appliance and draws the driving route on the same city map. The agent checks the corridor the truck is committing to. When the fire is out, the incident clears and the truck returns to station. If this fire is still open, the appliance is on scene.

**Hold:** 6s on the route.

**Value:** Emergency response uses the same current-state board as cameras and works. The audience sees assign, route, and the live corridor, not a separate CAD screen.

### 6. Approval audit (2:25–2:45)

**On screen:** **HISTORY** drawer. Lead line: **Iceberg time-travel over Flink SQL. The live board still reads Fluss.** Button **Approval audit**. Result: question, headline, **Ossie audit_to_camera**, table columns `action_id`, `camera_id`, `decision`, `actor`, `outcome`, `updated_ts`.

**Do:** Close the fire panel. Click **HISTORY**, then **Approval audit**. If rows appear, point at the newest decision, actor, and timestamp. If the panel is still **Querying…** after 15 seconds, close it and skip to the close.

**Say:** The live board reads Fluss current state. History is Iceberg. This audit asks what the officer approved. The answer is a query over the lake, not a slide and not a reconstruction from logs. The decision we just made is an event that can be read back.

**Hold:** 6s on the table if it returns.

**Value:** Accountability is queryable. Current state and history are two serving paths on the same city.

### 7. Close (2:45–3:00)

**On screen:** Full map, city zoom, **PRESENTER**, buses hidden, **● LIVE**, **HITL GATE: ENFORCED**, freshness strip still moving.

**Do:** Close drawers. Return to the map. Hold on LIVE and the gate.

**Say:** Current state, a Flink agent, and a human gate. Capture, govern, serve. That is the Streamhouse.

**Hold:** 6s on the board. Cut.

**Value:** Leave the audience with the three things the tool is for: live city state, an agent that proposes from that state, and a human decision that executes.

---

## Live duty (15 min)

Use this cut when people are in the room.

1. Start in **OPERATOR**. Same map, duty language: **CREATE INCIDENT**, **HUMAN IN THE LOOP**, **YESTERDAY**, **late cameras**, **FRESH ≤ 10 MIN**.
2. Click **SLA breaches**, then **Empty docks**. Read the counts off the answers.
3. Open one dock and click **Ask about this dock**. Open **TRANSIT**, open one line, and click **Ask about this line**.
4. Work one infra-fault card as the duty officer. Type a name in **Officer**, then Approve or Reject. **Ask approval audit** reads the Iceberg tail; it does not decide.
5. Click **CREATE INCIDENT**. Watch assign, drive, on-scene, stand-down, and return. This cut can wait the two minutes on scene.
6. Switch to **PRESENTER** for **HISTORY**, the **SLA** clock, **Ask about this camera**, **Replay yesterday**, and **TOOLS**.
7. Optional off-camera terminal: `./tools/ask-city.sh "What is the freshness of $cam?"`, `./tools/ask-city.sh "Which cameras breach the freshness SLA right now?"`, and `./tools/ossie-bi.py` for one Iceberg metric from the same YAML.

**Say:** The duty desk and the architecture board are the same stream. The officer acts on current state. The recording labels name the platform pieces.

---

## If something fails on camera

| What you see | What to do |
|---|---|
| **○ connecting…** | Wait. Do not refresh more than once. |
| Fleet 0% fresh, capture age in hours | Stop recording. Current state is stale. |
| **HITL GATE: AUTO-EXECUTE** | Click the gate until it reads **ENFORCED** before the take. |
| No pending infra-fault card | Use **FRAME STALE** or **DOCKS**. Keep **PENDING ONLY** on. |
| Approve does nothing | Confirm **HITL GATE: ENFORCED**. Wait five seconds. Do not click twice. |
| Inject incident draws no route | Wait 15s. If still missing, skip to HISTORY. |
| Fire still open at the close | Narrate on-scene. Do not wait past the close. |
| History says querying, then errors | Skip the beat. Do not debug on camera. |
| Ask about this camera, dock, line, or corridor fails | Show the still, the SLA clock, or **ROAD WATCH** instead. |
| A duty chip fails | Click **SLA breaches** only if the first chip failed. Otherwise skip to the SLA clock. |
| **TOOLS** fails to list | Close the drawer. The Ask buttons and chips are the same MCP tools. |
| **Replay yesterday** fails | Stay on the still and the SLA clock. Do not retry on camera. |
| SLA drawer lists metric names and no values | The Ossie evaluator is off. Read the ten-minute limit and move on. |
| A drawer covers the feed | Close it. One watch at a time. |

---

## Narration notes

- Say **current state**, **SLA**, **Ossie**, **HITL**, **Flink agent**, **MCP**, **Iceberg**. Skip Kafka partition talk unless the audience is engineers.
- Prefer **INFRA FAULT** over a plain stale camera. That is the one-fault-one-ticket beat.
- Read evidence off the card. Do not invent distances or camera names.
- Read fleet percent and breach count off the strip, the chip, or the SLA drawer. Do not invent them.
- Read appliance call sign and station off the panel. Do not invent them.
- TfL attribution stays visible on the map. Do not crop it out.
- JamCam stills are small. Zoom the browser only if the still is unreadable, then restore 100%.
- An MCP host picking a duty prompt, and the Cloudera mapping slides, are optional engineer extras after the close.
