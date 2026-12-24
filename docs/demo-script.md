# Streamhouse demo video script

Presenter script for a screen recording of the live London board at [http://localhost:8200](http://localhost:8200).

Two cuts:

| Cut | Length | Use |
|---|---|---|
| Full demo | 9–11 min | SE / architecture walkthrough |
| Short cut | 3 min | Title card, map, one correlated ticket, HITL, close |

Speak the **Say** lines. Do the **Do** lines. Hold each shot for the time in **Hold**.

---

## Before you record

Start the Fluss stack and wait until the board is live:

```bash
export FLUSS_SINK=1 CAMERA_STATE_SOURCE=fluss
docker compose --profile fluss up -d
./tools/e2e-check.sh
open http://localhost:8200
```

The board opens in **OPERATOR** mode. Click **PRESENTER** before this architecture walkthrough so **INJECT INCIDENT** and **HITL GATE** are on screen. The operator desk uses **CREATE INCIDENT** for the same fire beat, and **HUMAN IN THE LOOP** to turn the gate off or on.

Record only when all of these are true:

- Header shows **● LIVE**
- **PRESENTER** is selected
- **HITL GATE: ENFORCED**
- Freshness strip **fleet % fresh** is well above 0, and **newest capture age** is minutes, not hours
- **BUSES** is in the thousands and purple clusters reach outer London
- Agent feed has at least one **PENDING_APPROVAL** card, preferably **INFRA FAULT · MULTI-DOMAIN**
- Browser zoom 100%, window about 1440×900 or 1920×1080, bookmarks bar hidden
- Map layers on **ALL**, watch drawer closed, no leftover camera or incident panel

If every camera is **DEAD** and capture age is hours old, stop. The current-state job is not serving fresh JamCam rows. Do not record that board.

Optional terminal, already open off-camera, for the MCP beat:

```bash
cam=$(curl -s http://localhost:8200/api/state | python3 -c 'import json,sys; print(json.load(sys.stdin)["cameras"][0]["camera_id"])')
./tools/ask-city.sh "What is the freshness of $cam?"
```

Do not flip **HITL GATE** to AUTO-EXECUTE. Do not bounce Flink during the take.

---

## Full demo (9–11 min)

### 0. Title (0:00–0:20)

**Shot:** Title card, or the repo README header.

**Say:** This is a working Streamhouse on live London open data. Kafka carries the feeds. Flink keeps the current state of the city. A Flink agent watches that state, and every consequential action waits for a human.

**Hold:** 8s on the title, then cut to the board.

### 1. The live board (0:20–1:20)

**Do:** Open [http://localhost:8200](http://localhost:8200). Pause on the full board. Move the cursor across the header groups **DUTY**, **MOBILITY**, **AIR**.

**Say:** This is the city current-state board. Cameras, buses, docks, roadworks, rail, air, and fire appliances share one map. The numbers are live. Nothing here is a nightly refresh.

**Hold:** 15s on the map at city zoom. Point at camera clusters, then bus clusters, then the freshness strip.

**Say:** Freshness is a governed SLA: a camera is fresh only if its last capture is within ten minutes. The strip is the fleet view of that SLA.

**Do:** Click **CASES**. Open one disrupted road, for example **A40**. Let the map fit the corridor. Close the drawer.

**Say:** When a watched road leaves Good, the board opens one duty case. The case joins nearby works and cameras. A case with no fresh camera is blind.

### 2. Map as the operating picture (1:20–2:20)

**Do:** Click **DUTY**. Pause. Click **MOBILITY**. Pause. Click **ALL**.

**Say:** Duty hides the mobility layers and keeps stale cameras, works, and fire. Mobility does the reverse. The officer chooses the picture; the stream stays the same.

**Do:** Click the **BUSES** chip to hide buses, then click it again to restore them. Hover a bus cluster, then zoom into central London until individual buses appear. Click one bus so the route draws. Close the panel.

**Say:** Buses are live GPS across Greater London. At city zoom they cluster. Open one vehicle and the board draws that line only.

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

### 5. Camera evidence (5:20–6:20)

**Do:** Click a camera on the map, preferably a fresh one. Show the JamCam still. Click **Ask about this camera**. Wait for the Ossie citation and the governance stamp.

**Say:** The still is the live frame, proxied with TfL attribution. Ask about this camera reads the same current-state row the agent uses, and cites the Ossie model `streamhouse_city`. This path is read-only. It does not open a write.

**Do:** Click the **SLA** clock. Read the governed definition. Close the drawer.

**Say:** The agent does not invent what stale means. The console, the detector, and the drafting prompt share one versioned SLA.

### 6. Fire corridor (6:20–7:40)

**Do:** Close any detail panel. Click **INJECT INCIDENT**. Wait for **incident dispatched**. Watch the map for the appliance route. Open the corridor or incident card if one appears. If a vision label is on the card, point at it.

**Say:** Injecting an incident assigns the nearest appliance and draws the driving route. The agent checks the corridor the truck is committing to: works, road status, and a JamCam still ahead when one is fresh. A blocked corridor still waits at the gate. The truck does not reroute until a human approves.

**Hold:** On the route and the card. If no corridor card appears within 20 seconds, stay on the map and narrate the route; do not wait in silence.

### 7. History and audit (7:40–9:00)

**Do:** Click **HISTORY**. Click **Corridor post-mortem**. Wait for the Iceberg rows. Then click **Approval audit**.

**Say:** The live board reads Fluss current state. History is Iceberg, landed by the Kafka append job. The post-mortem asks why the corridor was blocked at 14:05. The audit asks what the officer approved. Those answers are queries over the lake, not a reconstruction from logs.

**Hold:** On each result table for 8s.

**Do:** Close HISTORY. Click **ROAD WATCH**. Pause on the closures with no camera, or on a dead camera.

**Say:** Road watch is the pull side of the same city tools: which closures have no camera, and which cameras have gone dark on a closed road.

### 8. Close (9:00–10:00)

**Do:** Close the drawer. Return to the full map on **ALL**. Hold on **● LIVE** and **HITL GATE: ENFORCED**.

**Say:** Capture, transport, transform, govern, serve. Current state is the product. The agent works on that state. The human decision is itself an event. The same topology maps onto Cloudera Flow Management, Streams Messaging, Streaming Analytics, Iceberg, and SDX. This recording is the local blueprint of that path.

**Hold:** 6s on the board. Cut.

---

## Short cut (3 min)

1. **0:00–0:25** Board at city zoom.  
   **Say:** Live London current state: cameras, buses, docks, works, and rail on one governed stream.

2. **0:25–0:50** Click **CASES**, open one corridor, close.  
   **Say:** A disrupted road becomes one duty case, with works and cameras joined.

3. **0:50–1:40** **INFRA FAULT** + **PENDING ONLY**, open one card, fly to the camera.  
   **Say:** A stale camera next to roadworks becomes one infrastructure ticket, with the evidence on the card.

4. **1:40–2:10** **Approve**.  
   **Say:** The agent proposes. A human decision on the stream is what executes.

5. **2:10–2:40** **HISTORY** → **Approval audit**.  
   **Say:** The approval trail is an Iceberg query, not a slide.

6. **2:40–3:00** Back to the map.  
   **Say:** Current state, a Flink agent, and a human gate. That is the Streamhouse.

---

## If something fails on camera

| What you see | What to do |
|---|---|
| **○ connecting…** | Wait. Do not refresh more than once. |
| Fleet 0% fresh, capture age in hours | Stop recording. Current state is stale. |
| No pending infra-fault card | Use **FRAME STALE** or **DOCKS**. Keep **PENDING ONLY** on. |
| Approve does nothing | Confirm **HITL GATE: ENFORCED**. Wait five seconds. Do not click twice. |
| Inject incident draws no route | Wait 15s. If still missing, skip to HISTORY. |
| History says querying, then errors | Skip the beat. Do not debug on camera. |
| Ask about this camera fails | Show the still and the SLA clock instead. |
| A drawer covers the feed | Close it. One watch at a time. |

---

## Narration notes

- Say **current state**, **SLA**, **HITL**, **Flink agent**, **Iceberg**. Skip Kafka partition talk unless the audience is engineers.
- Prefer **INFRA FAULT** over a plain stale camera. That is the one-fault-one-ticket beat.
- Read evidence off the card. Do not invent distances or camera names.
- TfL attribution stays visible on the map. Do not crop it out.
- JamCam stills are small. Zoom the browser only if the still is unreadable, then restore 100%.
