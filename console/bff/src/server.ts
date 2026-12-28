/**
 * Demo console BFF.
 *
 * Owns everything the UI must not touch directly:
 *  - current state from Kafka compacted topics, or Fluss PK lookups when
 *    CAMERA_STATE_SOURCE=fluss (including latest bus/train GPS)
 *  - Fluss changelog follow after the cold scan, unless FLUSS_SERVE=scan.
 *    Weather and air stay on the scan loop; Kafka still overlays live fire state.
 *  - Kafka GPS maps remain the rollback path when CAMERA_STATE_SOURCE=kafka
 *  - freshness/SLA computation from the Ossie model (SLA strip + /api/semantics)
 *  - the TfL image proxy, which enforces attribution (license governance made
 *    visible in the network tab)
 *  - SSE push of state snapshots
 */

import { existsSync, readFileSync } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import express, { type Response } from "express";
import { Kafka } from "kafkajs";
import { evaluate } from "./policy.js";
import type {
  AgentAction,
  CameraState,
  CameraView,
  CityAir,
  CityBikeDock,
  CityAppliance,
  CityBus,
  CityDisruption,
  CityIncident,
  CityTrain,
  CityTransitLine,
  CityLineDisruption,
  CityStationDisruption,
  CityCarPark,
  CityChargePoint,
  CityRoadStatus,
  CityWeather,
  FleetStats,
  RailLine,
  StateDelta,
  StateSnapshot,
  StateTick,
} from "@streamhouse/types";
import { loadOssieSummary } from "./ossie.js";
import { corridorCases } from "./cases.js";
import { injectScene } from "./inject.js";

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const PORT = Number(process.env.PORT ?? 8200);
const BROKERS = (process.env.KAFKA_BROKERS ?? "localhost:9092").split(",");
const STATE_TOPIC = "camera_state";
/** kafka = replay compacted topics; fluss = lookup sidecar over PK tables. */
const CAMERA_STATE_SOURCE = (process.env.CAMERA_STATE_SOURCE ?? "kafka").toLowerCase();
const FLUSS_LOOKUP_URL = (process.env.FLUSS_LOOKUP_URL ?? "http://fluss-lookup:8088").replace(/\/$/, "");
const HISTORY_QUERY_URL = (process.env.HISTORY_QUERY_URL ?? "").replace(/\/$/, "");
const HISTORY_CACHE_MS = Number(process.env.HISTORY_CACHE_MS ?? 60_000);
const IMAGE_CACHE_MS = Number(process.env.IMAGE_CACHE_MS ?? 30_000);
const IMAGE_CACHE_MAX = Number(process.env.IMAGE_CACHE_MAX ?? 64);
const MCP_URL = (process.env.MCP_URL ?? "").replace(/\/$/, "");
const CAMERA_ID_RE = /^JamCams_[A-Za-z0-9._-]+$/;
const ROW_ID_RE = /^[A-Za-z0-9._:-]+$/;
const FLUSS_POLL_MS = Number(process.env.FLUSS_POLL_MS ?? 2000);
const FLUSS_CHANGELOG_MS = Number(process.env.FLUSS_CHANGELOG_MS ?? 1000);
const FLUSS_SERVE = (process.env.FLUSS_SERVE ?? "changelog").toLowerCase();
const USE_FLUSS = CAMERA_STATE_SOURCE === "fluss";
const USE_FLUSS_CHANGELOG = USE_FLUSS && FLUSS_SERVE !== "scan";
const CHANGELOG_TABLES = [
  "cameras", "docks", "actions", "buses", "trains",
  "disruptions", "transit", "appliances", "incidents",
] as const;
type ChangelogTable = (typeof CHANGELOG_TABLES)[number];
type ChangelogRecord = { change: string; row: Record<string, unknown> };
const DISRUPTIONS_TOPIC = "city_disruption_state";
const WEATHER_TOPIC = "city_weather_state";
const AIR_TOPIC = "city_air_state";
const BIKES_TOPIC = "city_bike_state";
const TRANSIT_TOPIC = "city_transit_state";
// Raw (uncompacted) pseudo-GPS feed: ingest emits one record per vehicle per
// 30 s tick; the BFF keeps the newest record per vehicle in memory.
const BUS_GPS_TOPIC = "city.bus-gps";
const TRAIN_GPS_TOPIC = "city.train-gps";
const FLEET_TOPIC = "fleet.appliances";
const INCIDENTS_TOPIC = "city.incidents";
const RAIL_GEOMETRY_TOPIC = "city.transit-geometry";
const LINE_DISRUPTIONS_TOPIC = "city.line-disruptions";
const STATION_DISRUPTIONS_TOPIC = "city.station-disruptions";
const CAR_PARKS_TOPIC = "city.car-parks";
const CHARGE_POINTS_TOPIC = "city.charge-points";
const ROAD_STATUS_TOPIC = "city.road-status";
const AIR_RAW_TOPIC = "city.air";
const AGENT_ACTIONS_TOPIC = "agent.actions";
const AGENT_REPLAY_TOPIC = "agent.replay";
const AGENT_CONTROL_TOPIC = "agent.control";
/** Freshness SLA: a camera is "fresh" while its capture is younger than this. */
const OSSIE = loadOssieSummary();
const FRESHNESS_SLA_MS = OSSIE.freshnessSlaMs;
const STALE_FACTOR = OSSIE.staleFactor;
/** Buses not seen again within this window drop off the map. */
const BUS_GPS_TTL_MS = OSSIE.gpsTtlMs;

const cameras = new Map<string, CameraState>();
const agentActions = new Map<string, AgentAction>();
// Live pending decision per camera|kind — the supersede index.
const pendingByEntity = new Map<string, string>();
// Bounded agent-action store: the Flink job's startup replays the whole
// retained agent.actions history, and an unbounded Map OOMs the BFF. Keep
// every live pending decision plus the newest MAX_AGENT_ACTIONS resolved
// ones. Corridor, dock, route, and arrival rows count toward that cap —
// the UI only renders the top 30.
const MAX_AGENT_ACTIONS = Number(process.env.MAX_AGENT_ACTIONS ?? 1000);
// Demo and e2e cards that must survive a dock/camera resolved flood.
const PINNED_ACTION_KINDS = new Set([
  "route-advisory",
  "replay-freshness",
  "corridor-blocked",
  "corridor-degraded",
  "arrival-confirmed",
]);
const PINNED_ACTION_PER_KIND = 5;

function isLivePending(action: AgentAction): boolean {
  return action.status === "PENDING_APPROVAL" && !action.superseded_by;
}

function boundAgentActions(rows: Iterable<AgentAction>): Map<string, AgentAction> {
  const ranked = [...rows].sort((a, b) => (a.updated_ts < b.updated_ts ? 1 : -1));
  const kept = new Map<string, AgentAction>();
  const pinned = new Map<string, number>();
  let keptResolved = 0;
  for (const action of ranked) {
    if (isLivePending(action)) {
      kept.set(action.action_id, action);
      continue;
    }
    // Superseded pending rows are hidden on the feed. Counting them as
    // resolved fills the cap and drops older executed route/replay cards.
    if (action.status === "PENDING_APPROVAL") continue;
    const pinCount = pinned.get(action.kind) ?? 0;
    const pin = PINNED_ACTION_KINDS.has(action.kind) && pinCount < PINNED_ACTION_PER_KIND;
    if (keptResolved < MAX_AGENT_ACTIONS || pin) {
      kept.set(action.action_id, action);
      if (keptResolved < MAX_AGENT_ACTIONS) keptResolved += 1;
      if (pin) pinned.set(action.kind, pinCount + 1);
    }
  }
  return kept;
}

function pruneAgentActions(): void {
  const kept = boundAgentActions(agentActions.values());
  if (kept.size === agentActions.size) return;
  agentActions.clear();
  for (const [id, action] of kept) agentActions.set(id, action);
}
const cityDisruptions = new Map<string, CityDisruption>();
let cityWeather: CityWeather | null = null;
let cityAir: CityAir | null = null;
let kafkaAir: CityAir | null = null;
const cityBikes = new Map<string, CityBikeDock>();
const cityTransit = new Map<string, CityTransitLine>();
const cityLineDisruptions = new Map<string, CityLineDisruption>();
const cityStationDisruptions = new Map<string, CityStationDisruption>();
const cityCarParks = new Map<string, CityCarPark>();
const cityChargePoints = new Map<string, CityChargePoint>();
const cityRoadStatus = new Map<string, CityRoadStatus>();
const cityBuses = new Map<string, CityBus>();
const cityTrains = new Map<string, CityTrain>();
const cityAppliances = new Map<string, CityAppliance>();
/** Driving polylines ride the Kafka ping. Fluss appliance rows do not store them. */
const applianceRoutes = new Map<string, [number, number][]>();
const cityIncidents = new Map<string, CityIncident>();
/** Latest Kafka fire lifecycle rows. Changelog follow still overlays these so a
 *  lagging Fluss upsert cannot put a stale truck or open incident back on the board. */
const kafkaAppliances = new Map<string, CityAppliance>();
const kafkaIncidents = new Map<string, CityIncident>();
const imageCache = new Map<string, { at: number; type: string; body: Buffer }>();
const railLines = new Map<string, RailLine>();
let controlProducer: { send(args: { topic: string; messages: { key: string; value: string }[] }): Promise<unknown> } | null = null;
/**
 * HITL enforcement switch. Enforced (default): actions wait at the gate for a
 * human decision. Off: the BFF auto-approves arriving actions — the executor
 * still runs, and the audit trail records the auto-approval with a distinct
 * actor, so turning the gate off is itself a governed, visible event.
 */
let hitlEnforced = true;
const AUTO_ACTOR = "auto-execute (HITL gate off)";

async function publishDecision(action: AgentAction, decision: "APPROVED" | "REJECTED", actor: string): Promise<void> {
  if (!controlProducer) throw new Error("control producer not ready");
  await controlProducer.send({
    topic: AGENT_CONTROL_TOPIC,
    messages: [{
      key: action.action_id,
      value: JSON.stringify({
        decision,
        action_id: action.action_id,
        camera_id: action.camera_id,
        common_name: action.common_name,
        kind: action.kind,
        evidence: action.evidence,
        recommendation: action.recommendation,
        actor,
        ts: new Date().toISOString(),
      }),
    }],
  });
}

// ---------------------------------------------------------------------------
// Current-state consumer
// ---------------------------------------------------------------------------

async function startConsumer(): Promise<void> {
  const kafka = new Kafka({ clientId: "streamhouse-bff", brokers: BROKERS });
  // Retry while Kafka/topic topology settles (topics-init races container
  // start); without this a cold start leaves the console permanently empty.
  for (let attempt = 1; ; attempt += 1) {
    try {
      // Unique group per boot: the compacted topic is replayed from the
      // beginning to rebuild current state; committed offsets from previous
      // boots are meaningless for a materialized view.
      const consumer = kafka.consumer({
        groupId: `streamhouse-bff-state-${Date.now().toString(36)}`,
      });
      await consumer.connect();
      if (!USE_FLUSS) {
        await consumer.subscribe({ topic: STATE_TOPIC, fromBeginning: true });
        await consumer.subscribe({ topic: AGENT_ACTIONS_TOPIC, fromBeginning: true });
        await consumer.subscribe({ topic: DISRUPTIONS_TOPIC, fromBeginning: true });
        await consumer.subscribe({ topic: WEATHER_TOPIC, fromBeginning: true });
        await consumer.subscribe({ topic: AIR_TOPIC, fromBeginning: true });
        await consumer.subscribe({ topic: BIKES_TOPIC, fromBeginning: true });
        await consumer.subscribe({ topic: TRANSIT_TOPIC, fromBeginning: true });
        await consumer.subscribe({ topic: FLEET_TOPIC, fromBeginning: true });
        await consumer.subscribe({ topic: INCIDENTS_TOPIC, fromBeginning: true });
      } else {
        // Appliance pings and incident lifecycle stay on Kafka so a fire
        // that stands down leaves the board, and the truck can drive home,
        // before the next Fluss scan.
        await consumer.subscribe({ topic: FLEET_TOPIC, fromBeginning: true });
        await consumer.subscribe({ topic: INCIDENTS_TOPIC, fromBeginning: true });
      }
      if (!USE_FLUSS) {
        await consumer.subscribe({ topic: BUS_GPS_TOPIC, fromBeginning: true });
        await consumer.subscribe({ topic: TRAIN_GPS_TOPIC, fromBeginning: true });
      }
      await consumer.subscribe({ topic: RAIL_GEOMETRY_TOPIC, fromBeginning: true });
      // These notices are not Fluss tables. Both profiles read them from Kafka.
      await consumer.subscribe({ topic: LINE_DISRUPTIONS_TOPIC, fromBeginning: true });
      await consumer.subscribe({ topic: STATION_DISRUPTIONS_TOPIC, fromBeginning: true });
      await consumer.subscribe({ topic: CAR_PARKS_TOPIC, fromBeginning: true });
      await consumer.subscribe({ topic: CHARGE_POINTS_TOPIC, fromBeginning: true });
      await consumer.subscribe({ topic: ROAD_STATUS_TOPIC, fromBeginning: true });
      // Raw air keeps the pollutant bands. Flink and Fluss store the overall band.
      await consumer.subscribe({ topic: AIR_RAW_TOPIC, fromBeginning: true });
      await consumer.run({
        eachMessage: async ({ topic, message }) => {
          if (!message.value) return;
          try {
            if (topic === FLEET_TOPIC) {
              const appliance = JSON.parse(message.value.toString()) as CityAppliance;
              if (appliance.appliance_id) {
                if (Array.isArray(appliance.route) && appliance.route.length > 1) {
                  applianceRoutes.set(appliance.appliance_id, appliance.route);
                } else {
                  applianceRoutes.delete(appliance.appliance_id);
                }
                kafkaAppliances.set(appliance.appliance_id, appliance);
                cityAppliances.set(appliance.appliance_id, appliance);
                if (!USE_FLUSS) {
                  const now = Date.now();
                  for (const [aid, a] of cityAppliances) {
                    if (now - Date.parse(a.timestamp) > BUS_GPS_TTL_MS) cityAppliances.delete(aid);
                  }
                }
                dirty.scan = true;
              }
              return;
            }
            if (topic === INCIDENTS_TOPIC) {
              const incident = JSON.parse(message.value.toString()) as CityIncident;
              if (incident.incident_id) {
                if (incident.status === "resolved" && incident.resolved_at
                    && Date.now() - Date.parse(incident.resolved_at) > 10 * 60_000) {
                  kafkaIncidents.delete(incident.incident_id);
                  cityIncidents.delete(incident.incident_id);
                } else {
                  kafkaIncidents.set(incident.incident_id, incident);
                  cityIncidents.set(incident.incident_id, incident);
                }
                dirty.scan = true;
              }
              return;
            }
            if (topic === TRAIN_GPS_TOPIC) {
              const train = JSON.parse(message.value.toString()) as CityTrain;
              if (train.train_id) {
                cityTrains.set(train.train_id, train);
                markDirty("trains", train.train_id);
                const now = Date.now();
                for (const [tid, t] of cityTrains) {
                  if (now - Date.parse(t.timestamp) > BUS_GPS_TTL_MS) {
                    cityTrains.delete(tid);
                    markDirty("removedTrains", tid);
                  }
                }
              }
              return;
            }
            if (topic === RAIL_GEOMETRY_TOPIC) {
              // Static route geometry; the ingest producer keys with the
              // plain line_id string (not a Flink upsert key JSON).
              const line = JSON.parse(message.value.toString()) as RailLine;
              if (line.line_id) {
                railLines.set(line.line_id, line);
              }
              return;
            }
            if (topic === CAR_PARKS_TOPIC) {
              const park = JSON.parse(message.value.toString()) as CityCarPark;
              if (park.car_park_id) {
                cityCarParks.set(park.car_park_id, park);
                dirty.scan = true;
              }
              return;
            }
            if (topic === CHARGE_POINTS_TOPIC) {
              const point = JSON.parse(message.value.toString()) as CityChargePoint;
              if (point.charge_id) {
                cityChargePoints.set(point.charge_id, point);
                dirty.scan = true;
              }
              return;
            }
            if (topic === ROAD_STATUS_TOPIC) {
              const road = JSON.parse(message.value.toString()) as CityRoadStatus;
              if (road.road_id) {
                cityRoadStatus.set(road.road_id, road);
                dirty.scan = true;
              }
              return;
            }
            if (topic === AIR_RAW_TOPIC) {
              const air = JSON.parse(message.value.toString()) as CityAir;
              if (air.location) {
                kafkaAir = air;
                dirty.scan = true;
              }
              return;
            }
            if (topic === LINE_DISRUPTIONS_TOPIC || topic === STATION_DISRUPTIONS_TOPIC) {
              const notice = JSON.parse(message.value.toString()) as {
                disruption_id?: string;
                active?: boolean;
              };
              const id = notice.disruption_id ?? message.key?.toString();
              if (!id) return;
              if (topic === LINE_DISRUPTIONS_TOPIC) {
                if (notice.active === false) cityLineDisruptions.delete(id);
                else cityLineDisruptions.set(id, notice as CityLineDisruption);
              } else if (notice.active === false) {
                cityStationDisruptions.delete(id);
              } else {
                cityStationDisruptions.set(id, notice as CityStationDisruption);
              }
              dirty.scan = true;
              return;
            }
            if (topic === BUS_GPS_TOPIC) {
              // Raw bus pseudo-GPS: the key is the plain vehicle_id string
              // (kafkajs producer from ingest, not a Flink upsert sink).
              const bus = JSON.parse(message.value.toString()) as CityBus;
              if (bus.vehicle_id) {
                cityBuses.set(bus.vehicle_id, bus);
                markDirty("buses", bus.vehicle_id);
                // TTL prune: drop vehicles the feed stopped reporting.
                const now = Date.now();
                for (const [vid, b] of cityBuses) {
                  if (now - Date.parse(b.timestamp) > BUS_GPS_TTL_MS) {
                    cityBuses.delete(vid);
                    markDirty("removedBuses", vid);
                  }
                }
              }
              return;
            }
            if (
              topic === DISRUPTIONS_TOPIC || topic === WEATHER_TOPIC || topic === AIR_TOPIC ||
              topic === BIKES_TOPIC || topic === TRANSIT_TOPIC
            ) {
              // City-domain upsert topics: the key carries disruption_id,
              // location, dock_id or line_id (value.fields-include = EXCEPT_KEY).
              const key = message.key
                ? (JSON.parse(message.key.toString()) as {
                    disruption_id?: string; location?: string; dock_id?: string; line_id?: string;
                  })
                : undefined;
              const id = key?.disruption_id ?? key?.location ?? key?.dock_id ?? key?.line_id;
              if (!id) return;
              const value = JSON.parse(message.value.toString());
              if (topic === DISRUPTIONS_TOPIC) {
                cityDisruptions.set(id, { ...(value as CityDisruption), disruption_id: id });
                dirty.scan = true;
              } else if (topic === WEATHER_TOPIC) {
                cityWeather = { ...(value as CityWeather), location: id };
                dirty.scan = true;
              } else if (topic === AIR_TOPIC) {
                cityAir = { ...(value as CityAir), location: id };
                dirty.scan = true;
              } else if (topic === BIKES_TOPIC) {
                cityBikes.set(id, { ...(value as CityBikeDock), dock_id: id });
                markDirty("bikes", id);
              } else {
                cityTransit.set(id, { ...(value as CityTransitLine), line_id: id });
                dirty.scan = true;
              }
              return;
            }
            if (topic === AGENT_ACTIONS_TOPIC) {
              // Status transitions arrive as new records for the same
              // action_id; keep the newest by updated_ts.
              const action = JSON.parse(message.value.toString()) as AgentAction;
              const existing = agentActions.get(action.action_id);
              if (!existing || existing.updated_ts <= action.updated_ts) {
                agentActions.set(action.action_id, action);
                if (action.status === "PENDING_APPROVAL") {
                  // Supersede: an older pending action for the same
                  // camera+kind is replaced by this arrival — one camera,
                  // one live decision. Indexed O(1): a full scan per arrival
                  // is quadratic and OOMs during a job-startup replay burst.
                  const entityKey = `${action.camera_id}|${action.kind}`;
                  const previousId = pendingByEntity.get(entityKey);
                  if (previousId && previousId !== action.action_id) {
                    const previous = agentActions.get(previousId);
                    if (previous && previous.status === "PENDING_APPROVAL") {
                      previous.superseded_by = action.action_id;
                    }
                  }
                  pendingByEntity.set(entityKey, action.action_id);
                }
                // Gate off: auto-approve arrivals so the executor runs them
                // without a human decision (audited under AUTO_ACTOR).
                // Superseded actions are skipped — only the live decision
                // executes. Stale replayed pendings (job startup replays the
                // whole retained history) are skipped: auto-approving them
                // storms agent.control with a decision per historical action.
                const actionAgeMs = Date.now() - Date.parse(action.updated_ts);
                if (
                  !hitlEnforced &&
                  action.status === "PENDING_APPROVAL" &&
                  !action.superseded_by &&
                  actionAgeMs < 5 * 60_000
                ) {
                  void publishDecision(action, "APPROVED", AUTO_ACTOR).catch((error) =>
                    console.error(`[hitl] auto-approve failed: ${String(error).slice(0, 120)}`));
                }
                pruneAgentActions();
                dirty.agents = true;
              }
              return;
            }
            if (USE_FLUSS) return;
            // The Flink upsert-kafka sink omits the key field from the value
            // (value.fields-include = EXCEPT_KEY); camera_id lives in the key.
            const key = message.key
              ? (JSON.parse(message.key.toString()) as { camera_id?: string }).camera_id
              : undefined;
            const state = JSON.parse(message.value.toString()) as CameraState;
            if (key) {
              cameras.set(key, { ...state, camera_id: key });
              markDirty("cameras", key);
            }
          } catch (error) {
            console.error(`[state] bad record skipped: ${String(error)}`);
          }
          scheduleLivePush();
        },
      });
      console.log(`[state] consuming ${USE_FLUSS ? "appliance routes + rail geometry" : "camera_state + agent.actions + city domains + live GPS"} from ${BROKERS.join(",")}`);
      return;
    } catch (error) {
      console.error(`[state] consumer start failed (attempt ${attempt}): ${String(error).slice(0, 160)}`);
      await new Promise((resolve) => setTimeout(resolve, 5_000));
    }
  }
}

async function fetchFlussTable<T>(name: string, timeoutMs = 8_000): Promise<T[]> {
  const response = await fetch(`${FLUSS_LOOKUP_URL}/tables/${name}`, {
    signal: AbortSignal.timeout(timeoutMs),
  });
  if (!response.ok) {
    throw new Error(`lookup ${name} HTTP ${response.status}`);
  }
  const body = (await response.json()) as { rows?: T[] };
  return body.rows ?? [];
}

async function fetchLiveActions(): Promise<AgentAction[]> {
  const response = await fetch(
    `${FLUSS_LOOKUP_URL}/tables/actions/live?resolved_limit=${MAX_AGENT_ACTIONS}`,
    { signal: AbortSignal.timeout(30_000) },
  );
  if (!response.ok) {
    throw new Error(`lookup actions live HTTP ${response.status}`);
  }
  const body = (await response.json()) as { rows?: AgentAction[] };
  return body.rows ?? [];
}

function encodeOffsets(offsets: Record<string, number>): string {
  return Object.entries(offsets).map(([bucket, offset]) => `${bucket}:${offset}`).join(",");
}

async function fetchChangelogOffsets(name: ChangelogTable): Promise<Record<string, number>> {
  const response = await fetch(`${FLUSS_LOOKUP_URL}/changelog/${name}/offsets`, {
    signal: AbortSignal.timeout(8_000),
  });
  if (!response.ok) {
    throw new Error(`changelog offsets ${name} HTTP ${response.status}`);
  }
  const body = (await response.json()) as { offsets?: Record<string, number> };
  return body.offsets ?? {};
}

async function fetchChangelog(
  name: ChangelogTable,
  offsets: Record<string, number>,
): Promise<{ records: ChangelogRecord[]; offsets: Record<string, number> }> {
  const query = new URLSearchParams({
    offsets: encodeOffsets(offsets),
    timeout_ms: String(Math.max(200, FLUSS_CHANGELOG_MS)),
  });
  const timeoutMs = name === "actions" ? 30_000 : 15_000;
  const response = await fetch(`${FLUSS_LOOKUP_URL}/changelog/${name}?${query}`, {
    signal: AbortSignal.timeout(timeoutMs),
  });
  if (!response.ok) {
    throw new Error(`changelog ${name} HTTP ${response.status}`);
  }
  const body = (await response.json()) as {
    records?: ChangelogRecord[];
    offsets?: Record<string, number>;
  };
  return { records: body.records ?? [], offsets: body.offsets ?? offsets };
}

function applyKeyChange<T extends object>(
  target: Map<string, T>,
  record: ChangelogRecord,
  keyOf: (row: T) => string | undefined,
): void {
  const row = record.row as T;
  const key = keyOf(row);
  if (!key) return;
  if (record.change === "-D") {
    target.delete(key);
    return;
  }
  if (record.change === "-U") return;
  target.set(key, row);
}

function replaceMap<T>(target: Map<string, T>, rows: T[], keyOf: (row: T) => string | undefined): void {
  const next = new Map<string, T>();
  for (const row of rows) {
    const key = keyOf(row);
    if (key) next.set(key, row);
  }
  target.clear();
  for (const [key, row] of next) target.set(key, row);
}

function overlayKafkaFireState(): void {
  const now = Date.now();
  for (const row of kafkaAppliances.values()) {
    const current = cityAppliances.get(row.appliance_id);
    const liveTs = Date.parse(row.timestamp ?? "");
    const currentTs = Date.parse(current?.timestamp ?? "");
    if (!current || (Number.isFinite(liveTs) && (!Number.isFinite(currentTs) || liveTs >= currentTs))) {
      cityAppliances.set(row.appliance_id, row);
    }
  }
  for (const row of kafkaIncidents.values()) {
    if (row.status === "resolved" && row.resolved_at
        && now - Date.parse(row.resolved_at) > 10 * 60_000) {
      cityIncidents.delete(row.incident_id);
      continue;
    }
    cityIncidents.set(row.incident_id, row);
  }
}

/** Keep a Kafka-resolved incident off the board while Fluss still has the open row. */
function mergeIncidentScan(rows: CityIncident[]): void {
  replaceMap(cityIncidents, rows, (row) => row.incident_id);
  overlayKafkaFireState();
}

/** Keep a newer Kafka appliance ping when the Fluss scan is behind. */
function mergeApplianceScan(rows: CityAppliance[]): void {
  replaceMap(cityAppliances, rows, (row) => row.appliance_id);
  overlayKafkaFireState();
}

function gpsFresh(timestamp: string | undefined, now = Date.now()): boolean {
  const ts = Date.parse(timestamp ?? "");
  return Number.isFinite(ts) && now - ts <= BUS_GPS_TTL_MS;
}

function liveGps<T extends { timestamp: string }>(rows: T[]): T[] {
  const now = Date.now();
  return rows.filter((row) => gpsFresh(row.timestamp, now));
}

function indexPendingActions(rows: AgentAction[]): void {
  pendingByEntity.clear();
  const ordered = [...rows].sort((a, b) => (a.updated_ts < b.updated_ts ? -1 : 1));
  const next = new Map<string, AgentAction>();
  for (const raw of ordered) {
    const action = { ...raw };
    next.set(action.action_id, action);
    if (action.status === "PENDING_APPROVAL") {
      const entityKey = `${action.camera_id}|${action.kind}`;
      const previousId = pendingByEntity.get(entityKey);
      if (previousId && previousId !== action.action_id) {
        const previous = next.get(previousId);
        if (previous && previous.status === "PENDING_APPROVAL") {
          previous.superseded_by = action.action_id;
        }
      }
      pendingByEntity.set(entityKey, action.action_id);
    }
    const actionAgeMs = Date.now() - Date.parse(action.updated_ts);
    if (
      !hitlEnforced &&
      action.status === "PENDING_APPROVAL" &&
      !action.superseded_by &&
      actionAgeMs < 5 * 60_000
    ) {
      void publishDecision(action, "APPROVED", AUTO_ACTOR).catch((error) =>
        console.error(`[hitl] auto-approve failed: ${String(error).slice(0, 120)}`));
    }
  }
  const kept = boundAgentActions(next.values());
  agentActions.clear();
  for (const [id, action] of kept) agentActions.set(id, action);
}

async function refreshScanTables(): Promise<void> {
  const [weatherRows, airRows] = await Promise.all([
    fetchFlussTable<CityWeather>("weather"),
    fetchFlussTable<CityAir>("air"),
  ]);
  cityWeather = weatherRows[0] ?? null;
  cityAir = airRows[0] ?? null;
  dirty.scan = true;
  scheduleLivePush();
}

async function refreshFromFluss(): Promise<void> {
  const [
    cameraRows, disruptionRows, weatherRows, airRows, dockRows,
    transitRows, applianceRows, incidentRows, busRows, trainRows, actionRows,
  ] = await Promise.all([
    fetchFlussTable<CameraState>("cameras"),
    fetchFlussTable<CityDisruption>("disruptions"),
    fetchFlussTable<CityWeather>("weather"),
    fetchFlussTable<CityAir>("air"),
    fetchFlussTable<CityBikeDock>("docks"),
    fetchFlussTable<CityTransitLine>("transit"),
    fetchFlussTable<CityAppliance>("appliances"),
    fetchFlussTable<CityIncident>("incidents"),
    fetchFlussTable<CityBus>("buses"),
    fetchFlussTable<CityTrain>("trains"),
    fetchLiveActions(),
  ]);
  replaceMap(cameras, cameraRows, (row) => row.camera_id);
  replaceMap(cityDisruptions, disruptionRows, (row) => row.disruption_id);
  replaceMap(cityBikes, dockRows, (row) => row.dock_id);
  replaceMap(cityTransit, transitRows, (row) => row.line_id);
  mergeApplianceScan(applianceRows);
  mergeIncidentScan(incidentRows);
  replaceMap(cityBuses, liveGps(busRows), (row) => row.vehicle_id);
  replaceMap(cityTrains, liveGps(trainRows), (row) => row.train_id);
  cityWeather = weatherRows[0] ?? null;
  cityAir = airRows[0] ?? null;
  indexPendingActions(actionRows);
  dirty.all = true;
  dirty.agents = true;
  scheduleLivePush();
}

function pruneGpsMaps(): void {
  const now = Date.now();
  for (const [vid, bus] of cityBuses) {
    if (!gpsFresh(bus.timestamp, now)) {
      cityBuses.delete(vid);
      markDirty("removedBuses", vid);
    }
  }
  for (const [tid, train] of cityTrains) {
    if (!gpsFresh(train.timestamp, now)) {
      cityTrains.delete(tid);
      markDirty("removedTrains", tid);
    }
  }
}

async function catchUpChangelog(
  offsets: Record<ChangelogTable, Record<string, number>>,
): Promise<void> {
  for (let round = 0; round < 200; round += 1) {
    const polls = await Promise.all(CHANGELOG_TABLES.map(async (name) => {
      const result = await fetchChangelog(name, offsets[name]);
      return [name, result] as const;
    }));
    let moved = 0;
    for (const [name, result] of polls) {
      applyChangelogRecords(name, result.records);
      offsets[name] = result.offsets;
      moved += result.records.length;
    }
    if (moved === 0) return;
  }
  scheduleLivePush();
}

function applyChangelogRecords(name: ChangelogTable, records: ChangelogRecord[]): void {
  if (records.length === 0) return;
  if (name === "cameras") {
    for (const record of records) {
      const id = typeof record.row.camera_id === "string" ? record.row.camera_id : undefined;
      applyKeyChange(cameras, record, (row) => row.camera_id);
      if (id) markDirty(record.change === "-D" ? "removedCameras" : "cameras", id);
    }
    return;
  }
  if (name === "docks") {
    for (const record of records) {
      const id = typeof record.row.dock_id === "string" ? record.row.dock_id : undefined;
      applyKeyChange(cityBikes, record, (row) => row.dock_id);
      if (id) markDirty(record.change === "-D" ? "removedBikes" : "bikes", id);
    }
    return;
  }
  if (name === "buses") {
    for (const record of records) {
      const id = typeof record.row.vehicle_id === "string" ? record.row.vehicle_id : undefined;
      applyKeyChange(cityBuses, record, (row) => row.vehicle_id);
      if (id) markDirty(record.change === "-D" ? "removedBuses" : "buses", id);
    }
    pruneGpsMaps();
    return;
  }
  if (name === "trains") {
    for (const record of records) {
      const id = typeof record.row.train_id === "string" ? record.row.train_id : undefined;
      applyKeyChange(cityTrains, record, (row) => row.train_id);
      if (id) markDirty(record.change === "-D" ? "removedTrains" : "trains", id);
    }
    pruneGpsMaps();
    return;
  }
  if (name === "disruptions") {
    for (const record of records) applyKeyChange(cityDisruptions, record, (row) => row.disruption_id);
    dirty.scan = true;
    return;
  }
  if (name === "transit") {
    for (const record of records) applyKeyChange(cityTransit, record, (row) => row.line_id);
    dirty.scan = true;
    return;
  }
  if (name === "appliances") {
    for (const record of records) applyKeyChange(cityAppliances, record, (row) => row.appliance_id);
    overlayKafkaFireState();
    dirty.scan = true;
    return;
  }
  if (name === "incidents") {
    for (const record of records) applyKeyChange(cityIncidents, record, (row) => row.incident_id);
    overlayKafkaFireState();
    dirty.scan = true;
    return;
  }
  const next = new Map(agentActions);
  for (const record of records) applyKeyChange(next, record, (row) => row.action_id);
  indexPendingActions([...next.values()]);
  dirty.agents = true;
}

async function startFlussPoll(): Promise<void> {
  for (let attempt = 1; ; attempt += 1) {
    try {
      if (USE_FLUSS_CHANGELOG) {
        const captured = {} as Record<ChangelogTable, Record<string, number>>;
        await Promise.all(CHANGELOG_TABLES.map(async (name) => {
          captured[name] = await fetchChangelogOffsets(name);
        }));
        await refreshFromFluss();
        await catchUpChangelog(captured);
        console.log(`[state] loaded ${cameras.size} cameras, ${cityBuses.size} buses, ${cityTrains.size} trains from Fluss lookup`);
        console.log(`[state] following Fluss changelog for ${CHANGELOG_TABLES.join(",")}`);
        const offsets = captured;
        const follow = async () => {
          try {
            await catchUpChangelog(offsets);
            pruneGpsMaps();
            scheduleLivePush();
          } catch (error) {
            console.error(`[state] Fluss changelog follow failed: ${String(error).slice(0, 160)}`);
          } finally {
            setTimeout(() => { void follow(); }, 100);
          }
        };
        void follow();
      } else {
        await refreshFromFluss();
        console.log(`[state] loaded ${cameras.size} cameras, ${cityBuses.size} buses, ${cityTrains.size} trains from Fluss lookup`);
      }
      break;
    } catch (error) {
      console.error(`[state] Fluss load failed (attempt ${attempt}): ${String(error).slice(0, 160)}`);
      await new Promise((resolve) => setTimeout(resolve, 2_000));
    }
  }
  setInterval(() => {
    const refresh = USE_FLUSS_CHANGELOG ? refreshScanTables() : refreshFromFluss();
    void refresh.catch((error) =>
      console.error(`[state] Fluss refresh failed: ${String(error).slice(0, 160)}`));
  }, FLUSS_POLL_MS);
}

async function startControlProducer(): Promise<void> {
  const kafka = new Kafka({ clientId: "streamhouse-bff-control", brokers: BROKERS });
  const producer = kafka.producer();
  for (let attempt = 1; ; attempt += 1) {
    try {
      await producer.connect();
      controlProducer = producer;
      console.log(`[control] producer ready for ${AGENT_CONTROL_TOPIC}`);
      return;
    } catch (error) {
      console.error(`[control] producer connect failed (attempt ${attempt}): ${String(error).slice(0, 160)}`);
      await new Promise((resolve) => setTimeout(resolve, 5_000));
    }
  }
}

// ---------------------------------------------------------------------------
// Freshness / SLA
// ---------------------------------------------------------------------------

function freshnessView(camera: CameraState, now: number): CameraView {
  const ageMs = camera.capture_ts ? Math.max(0, now - Date.parse(camera.capture_ts)) : null;
  const freshness =
    !camera.available ? "dead"
    : ageMs === null || ageMs > FRESHNESS_SLA_MS * STALE_FACTOR ? "dead"
    : ageMs > FRESHNESS_SLA_MS ? "stale"
    : "fresh";
  return { ...camera, freshness, ageMs };
}

export function computeStats(views: CameraView[], now: number): FleetStats {
  const ages = views.map((v) => v.ageMs).filter((a): a is number => a !== null).sort((a, b) => a - b);
  const p95 = ages.length ? ages[Math.min(ages.length - 1, Math.floor(ages.length * 0.95))] : null;
  return {
    total: views.length,
    available: views.filter((v) => v.available).length,
    fresh: views.filter((v) => v.freshness === "fresh").length,
    stale: views.filter((v) => v.freshness === "stale").length,
    slaBreaches: views.filter((v) => v.freshness !== "fresh").length,
    p95StalenessMs: p95,
    newestObservationAgeMs: ages.length ? ages[0] : null,
  };
}

/** An ingest restart loses the in-memory id set, so vanished notices are not
 *  tombstoned. Keep only the newest poll generation. */
function currentGeneration<T extends { ingested_at: string }>(rows: Map<string, T>): T[] {
  let newest = 0;
  for (const row of rows.values()) {
    const ts = Date.parse(row.ingested_at);
    if (Number.isFinite(ts) && ts > newest) newest = ts;
  }
  if (newest === 0) return [...rows.values()];
  return [...rows.values()].filter((row) => Date.parse(row.ingested_at) >= newest - 5_000);
}

type DirtyKey =
  | "cameras" | "bikes" | "buses" | "trains"
  | "removedCameras" | "removedBikes" | "removedBuses" | "removedTrains";

const dirty = {
  all: false,
  scan: false,
  agents: false,
  cameras: new Set<string>(),
  bikes: new Set<string>(),
  buses: new Set<string>(),
  trains: new Set<string>(),
  removedCameras: new Set<string>(),
  removedBikes: new Set<string>(),
  removedBuses: new Set<string>(),
  removedTrains: new Set<string>(),
};

function markDirty(key: DirtyKey, id: string): void {
  dirty[key].add(id);
}

function clearDirty(): void {
  dirty.all = false;
  dirty.scan = false;
  dirty.agents = false;
  dirty.cameras.clear();
  dirty.bikes.clear();
  dirty.buses.clear();
  dirty.trains.clear();
  dirty.removedCameras.clear();
  dirty.removedBikes.clear();
  dirty.removedBuses.clear();
  dirty.removedTrains.clear();
}

function snapshot(): StateSnapshot {
  const now = Date.now();
  const views = [...cameras.values()].map((c) => freshnessView(c, now));
  const chargePoints = currentGeneration(cityChargePoints);
  const disruptions = [...cityDisruptions.values()].filter((d) => d.active);
  const roadStatus = currentGeneration(cityRoadStatus);
  const appliances = [...cityAppliances.values()].map((appliance) => ({
    ...appliance,
    route: applianceRoutes.get(appliance.appliance_id) ?? appliance.route ?? null,
  }));
  const incidents = [...cityIncidents.values()].filter((i) => i.status === "open");
  return {
    cameras: views,
    stats: computeStats(views, now),
    serverTime: new Date(now).toISOString(),
    freshnessSlaMs: FRESHNESS_SLA_MS,
    disruptions,
    weather: cityWeather,
    air: kafkaAir ?? cityAir,
    bikes: [...cityBikes.values()],
    transit: [...cityTransit.values()],
    lineDisruptions: currentGeneration(cityLineDisruptions),
    stationDisruptions: currentGeneration(cityStationDisruptions),
    carParks: currentGeneration(cityCarParks),
    roadStatus,
    cases: corridorCases(roadStatus, disruptions, views, appliances, incidents),
    chargeAlerts: chargePoints.filter((point) => point.status !== "AVAILABLE"),
    chargeTotal: chargePoints.length,
    chargeAvailable: chargePoints.filter((point) => point.status === "AVAILABLE").length,
    buses: liveGps([...cityBuses.values()]),
    trains: liveGps([...cityTrains.values()]),
    appliances,
    incidents,
  };
}

const LIVE_PUSH_MS = Number(process.env.LIVE_PUSH_MS ?? 150);
const sseClients = new Set<Response>();
let livePushTimer: ReturnType<typeof setTimeout> | null = null;

function scheduleLivePush(): void {
  if (sseClients.size === 0 || livePushTimer) return;
  livePushTimer = setTimeout(() => {
    livePushTimer = null;
    broadcastLive();
  }, LIVE_PUSH_MS);
}

function writeSse(res: Response, event: string, payload: unknown): void {
  res.write(`event: ${event}\ndata: ${JSON.stringify(payload)}\n\n`);
}

let lastScanSig = "";

function rememberScan(snap: StateSnapshot): void {
  lastScanSig = JSON.stringify(scanFields(snap));
}

function scanFields(snap: StateSnapshot): Pick<
  StateDelta,
  | "disruptions" | "weather" | "air" | "transit" | "lineDisruptions"
  | "stationDisruptions" | "carParks" | "roadStatus" | "cases"
  | "chargeAlerts" | "chargeTotal" | "chargeAvailable" | "appliances" | "incidents"
> {
  return {
    disruptions: snap.disruptions,
    weather: snap.weather,
    air: snap.air,
    transit: snap.transit,
    lineDisruptions: snap.lineDisruptions,
    stationDisruptions: snap.stationDisruptions,
    carParks: snap.carParks,
    roadStatus: snap.roadStatus,
    cases: snap.cases,
    chargeAlerts: snap.chargeAlerts,
    chargeTotal: snap.chargeTotal,
    chargeAvailable: snap.chargeAvailable,
    appliances: snap.appliances,
    incidents: snap.incidents,
  };
}

function buildDelta(): StateDelta | null {
  const snap = snapshot();
  const delta: StateDelta = {
    serverTime: snap.serverTime,
    stats: snap.stats,
    freshnessSlaMs: snap.freshnessSlaMs,
  };
  let changed = false;
  if (dirty.all) {
    delta.cameras = snap.cameras;
    delta.bikes = snap.bikes;
    delta.buses = snap.buses;
    delta.trains = snap.trains;
    Object.assign(delta, scanFields(snap));
    changed = true;
  } else {
    if (dirty.cameras.size) {
      delta.cameras = snap.cameras.filter((row) => dirty.cameras.has(row.camera_id));
      changed = true;
    }
    if (dirty.bikes.size) {
      delta.bikes = snap.bikes.filter((row) => dirty.bikes.has(row.dock_id));
      changed = true;
    }
    if (dirty.buses.size) {
      delta.buses = snap.buses.filter((row) => dirty.buses.has(row.vehicle_id));
      changed = true;
    }
    if (dirty.trains.size) {
      delta.trains = snap.trains.filter((row) => dirty.trains.has(row.train_id));
      changed = true;
    }
    if (dirty.scan) {
      const fields = scanFields(snap);
      const sig = JSON.stringify(fields);
      if (sig !== lastScanSig) {
        lastScanSig = sig;
        Object.assign(delta, fields);
        changed = true;
      }
    }
  }
  const removed = {
    cameras: [...dirty.removedCameras],
    bikes: [...dirty.removedBikes],
    buses: [...dirty.removedBuses],
    trains: [...dirty.removedTrains],
  };
  if (removed.cameras.length || removed.bikes.length || removed.buses.length || removed.trains.length) {
    delta.removed = removed;
    changed = true;
  }
  return changed ? delta : null;
}

function buildTick(): StateTick {
  const now = Date.now();
  const views = [...cameras.values()].map((c) => freshnessView(c, now));
  return {
    serverTime: new Date(now).toISOString(),
    stats: computeStats(views, now),
    cameras: views.map((row) => ({
      camera_id: row.camera_id,
      freshness: row.freshness,
      ageMs: row.ageMs,
    })),
  };
}

function broadcastLive(): void {
  if (sseClients.size === 0) {
    clearDirty();
    return;
  }
  const full = dirty.all;
  const delta = full ? null : buildDelta();
  const agents = dirty.agents;
  clearDirty();
  if (!full && !delta && !agents) return;
  const snap = full ? snapshot() : null;
  if (snap) rememberScan(snap);
  const agentPayload = agents ? agentEventPayload() : null;
  for (const client of sseClients) {
    if (snap) writeSse(client, "snapshot", snap);
    if (delta) writeSse(client, "delta", delta);
    if (agentPayload) writeSse(client, "agent", agentPayload);
  }
}

function broadcastTick(): void {
  if (sseClients.size === 0) return;
  const tick = buildTick();
  for (const client of sseClients) writeSse(client, "tick", tick);
}

// ---------------------------------------------------------------------------
// HTTP
// ---------------------------------------------------------------------------

const app = express();
app.use(express.json());

app.get("/api/health", (_req, res) => {
  res.json({
    ok: true,
    cameras: cameras.size,
    brokers: BROKERS,
    cameraStateSource: CAMERA_STATE_SOURCE,
    flussServe: USE_FLUSS ? (USE_FLUSS_CHANGELOG ? "changelog" : "scan") : "off",
    historyQuery: HISTORY_QUERY_URL ? "iceberg" : "off",
  });
});

const historyCache = new Map<string, { at: number; status: number; body: unknown }>();

async function proxyHistory(path: string, res: Response): Promise<void> {
  if (!HISTORY_QUERY_URL) {
    res.status(503).json({ error: "Iceberg history tier is not enabled" });
    return;
  }
  const cached = historyCache.get(path);
  if (cached && Date.now() - cached.at < HISTORY_CACHE_MS) {
    res.setHeader("X-History-Cache", "hit");
    res.status(cached.status).json(cached.body);
    return;
  }
  try {
    const upstream = await fetch(`${HISTORY_QUERY_URL}${path}`, {
      signal: AbortSignal.timeout(90_000),
    });
    const body = await upstream.json().catch(() => ({ error: `history HTTP ${upstream.status}` }));
    if (upstream.ok) {
      historyCache.set(path, { at: Date.now(), status: upstream.status, body });
    }
    res.setHeader("X-History-Cache", "miss");
    res.status(upstream.status).json(body);
  } catch (error) {
    res.status(502).json({ error: `history query failed: ${String(error).slice(0, 160)}` });
  }
}

app.get("/api/history/corridor", (_req, res) => {
  void proxyHistory("/corridor", res);
});
app.get("/api/history/corridor/postmortem", (_req, res) => {
  void proxyHistory("/corridor/postmortem", res);
});
app.get("/api/history/audit", (_req, res) => {
  void proxyHistory("/audit", res);
});
app.get("/api/history/camera/:id", (req, res) => {
  void proxyHistory(`/camera/${encodeURIComponent(req.params.id)}`, res);
});

/** Read-only camera question. Proxies the MCP city_camera_state tool so the
 *  detail panel shows the same freshness, Ossie citation, and policy stamp
 *  an MCP host sees. It does not approve or inject anything. */
app.get("/api/camera-ask/:id", async (req, res) => {
  const cameraId = req.params.id;
  if (!CAMERA_ID_RE.test(cameraId)) {
    return res.status(400).json({ error: "invalid camera_id" });
  }
  if (!MCP_URL) {
    return res.status(503).json({ error: "MCP city tools are not enabled" });
  }
  try {
    const upstream = await fetch(MCP_URL, {
      method: "POST",
      headers: {
        "Content-Type": "application/json",
        Accept: "application/json, text/event-stream",
      },
      body: JSON.stringify({
        jsonrpc: "2.0",
        id: 1,
        method: "tools/call",
        params: { name: "city_camera_state", arguments: { camera_id: cameraId } },
      }),
      signal: AbortSignal.timeout(20_000),
    });
    const reply = await upstream.json() as {
      result?: { content?: { text?: string }[] };
    };
    const text = reply.result?.content?.[0]?.text;
    if (!text) return res.status(502).json({ error: "MCP returned no tool result" });
    const payload = JSON.parse(text) as { ok?: boolean; skill?: string };
    if (payload.ok !== false) payload.skill = "ask-camera";
    res.status(payload.ok === false ? 422 : 200).json(payload);
  } catch (error) {
    res.status(502).json({ error: `camera ask failed: ${String(error).slice(0, 160)}` });
  }
});

/** One read-only MCP tools/call. The board uses this for the entity buttons
 *  so a dock, line, corridor, or pending card sees the same payload and
 *  governance stamp an MCP host sees. It does not approve or inject. */
async function callMcpTool(
  name: string,
  args: Record<string, unknown>,
  timeoutMs: number,
): Promise<{ status: number; body: Record<string, unknown> }> {
  if (!MCP_URL) {
    return { status: 503, body: { ok: false, error: "MCP city tools are not enabled" } };
  }
  try {
    const upstream = await fetch(MCP_URL, {
      method: "POST",
      headers: {
        "Content-Type": "application/json",
        Accept: "application/json, text/event-stream",
      },
      body: JSON.stringify({
        jsonrpc: "2.0",
        id: 1,
        method: "tools/call",
        params: { name, arguments: args },
      }),
      signal: AbortSignal.timeout(timeoutMs),
    });
    const reply = await upstream.json() as {
      result?: { content?: { text?: string }[] };
    };
    const text = reply.result?.content?.[0]?.text;
    if (!text) return { status: 502, body: { ok: false, error: "MCP returned no tool result" } };
    const payload = JSON.parse(text) as Record<string, unknown>;
    return { status: payload.ok === false ? 422 : 200, body: payload };
  } catch (error) {
    return {
      status: 502,
      body: { ok: false, error: `${name} failed: ${String(error).slice(0, 160)}` },
    };
  }
}

app.get("/api/dock-ask/:id", async (req, res) => {
  const dockId = req.params.id;
  if (!ROW_ID_RE.test(dockId)) {
    return res.status(400).json({ ok: false, error: "invalid dock_id" });
  }
  const reply = await callMcpTool("city_dock_state", { dock_id: dockId }, 20_000);
  res.status(reply.status).json(reply.body);
});

app.get("/api/transit-ask/:id", async (req, res) => {
  const lineId = req.params.id;
  if (!ROW_ID_RE.test(lineId)) {
    return res.status(400).json({ ok: false, error: "invalid line_id" });
  }
  const reply = await callMcpTool("city_transit_state", { line_id: lineId }, 20_000);
  res.status(reply.status).json(reply.body);
});

app.get("/api/corridor-ask", async (req, res) => {
  const segment = typeof req.query.segment_id === "string" ? req.query.segment_id.trim() : "";
  const asOf = typeof req.query.as_of === "string" ? req.query.as_of.trim() : "";
  if (segment && !ROW_ID_RE.test(segment)) {
    return res.status(400).json({ ok: false, error: "invalid segment_id" });
  }
  const args: Record<string, unknown> = {};
  if (segment) args.segment_id = segment;
  if (asOf) args.as_of = asOf;
  const reply = await callMcpTool("city_corridor_history", args, 180_000);
  res.status(reply.status).json({ ...reply.body, tool: "city_corridor_history" });
});

app.get("/api/audit-ask", async (req, res) => {
  const raw = typeof req.query.n === "string" ? Number(req.query.n) : 5;
  const n = Number.isFinite(raw) ? Math.max(1, Math.min(80, Math.trunc(raw))) : 5;
  const reply = await callMcpTool("agent_audit_tail", { n }, 180_000);
  res.status(reply.status).json(reply.body);
});

/** Replay yesterday for one camera. Proxies MCP city_camera_replay so the
 *  camera panel publishes the same replay-freshness proposal an MCP host
 *  would. The live camera PK row stays on the current capture. */
app.post("/api/camera-replay/:id", async (req, res) => {
  const cameraId = req.params.id;
  if (!CAMERA_ID_RE.test(cameraId)) {
    return res.status(400).json({ ok: false, error: "invalid camera_id" });
  }
  const reply = await callMcpTool("city_camera_replay", { camera_id: cameraId }, 360_000);
  res.status(reply.status).json({ ...reply.body, tool: "city_camera_replay" });
});

/** Duty chips: one ask-city sentence, one MCP tool, no chat box. */
async function sendDutyAsk(
  res: Response,
  tool: string,
  args: Record<string, unknown>,
  timeoutMs: number,
) {
  const reply = await callMcpTool(tool, args, timeoutMs);
  res.status(reply.status).json({ ...reply.body, tool });
}

app.get("/api/fleet-ask", async (_req, res) => {
  await sendDutyAsk(res, "city_fleet_freshness", {}, 90_000);
});

app.get("/api/mobility-ask", async (_req, res) => {
  await sendDutyAsk(res, "city_mobility_watch", {}, 90_000);
});

app.get("/api/pending-ask", async (_req, res) => {
  await sendDutyAsk(res, "agent_pending_actions", {}, 20_000);
});

const TOOL_NAME_RE = /^[a-z][a-z0-9_]*$/;
const INSPECTOR_BLOCKED = new Set(["agent_decide", "city_camera_replay"]);
const HISTORY_TOOLS = new Set([
  "city_camera_history",
  "city_corridor_history",
  "agent_audit_tail",
  "city_metrics",
]);

async function mcpRpc(
  method: string,
  params: Record<string, unknown>,
  timeoutMs: number,
): Promise<{ status: number; body: Record<string, unknown> }> {
  if (!MCP_URL) {
    return { status: 503, body: { ok: false, error: "MCP city tools are not enabled" } };
  }
  try {
    const upstream = await fetch(MCP_URL, {
      method: "POST",
      headers: {
        "Content-Type": "application/json",
        Accept: "application/json, text/event-stream",
      },
      body: JSON.stringify({ jsonrpc: "2.0", id: 1, method, params }),
      signal: AbortSignal.timeout(timeoutMs),
    });
    const reply = await upstream.json() as {
      result?: Record<string, unknown>;
      error?: { message?: string };
    };
    if (reply.error) {
      return { status: 502, body: { ok: false, error: reply.error.message ?? "MCP error" } };
    }
    return { status: 200, body: reply.result ?? {} };
  } catch (error) {
    return {
      status: 502,
      body: { ok: false, error: `${method} failed: ${String(error).slice(0, 160)}` },
    };
  }
}

/** Inspector catalog. Same tools/list an MCP host sees. */
app.get("/api/mcp/tools", async (_req, res) => {
  const reply = await mcpRpc("tools/list", {}, 20_000);
  if (reply.status !== 200) {
    res.status(reply.status).json(reply.body);
    return;
  }
  const tools = Array.isArray(reply.body.tools) ? reply.body.tools : [];
  res.json({ ok: true, tools });
});

/** Inspector call. Read tools only. Approve and reject stay on the HITL card. */
app.post("/api/mcp/call", async (req, res) => {
  const name = typeof req.body?.name === "string" ? req.body.name.trim() : "";
  const args = req.body?.arguments;
  if (!TOOL_NAME_RE.test(name)) {
    res.status(400).json({ ok: false, error: "invalid tool name" });
    return;
  }
  if (args !== undefined && (typeof args !== "object" || args === null || Array.isArray(args))) {
    res.status(400).json({ ok: false, error: "arguments must be an object" });
    return;
  }
  if (name === "agent_decide") {
    res.status(403).json({
      ok: false,
      error: "Approve and reject stay on the HITL card",
    });
    return;
  }
  if (INSPECTOR_BLOCKED.has(name)) {
    res.status(403).json({
      ok: false,
      error: `${name} is not callable from the inspector`,
    });
    return;
  }
  const timeoutMs = HISTORY_TOOLS.has(name) ? 180_000 : 90_000;
  const reply = await callMcpTool(name, (args ?? {}) as Record<string, unknown>, timeoutMs);
  res.status(reply.status).json({ ...reply.body, tool: name });
});

/** Read-only road watch. Proxies MCP city_road_watch so the board can state
 *  closures with no camera, closures on a dead camera, and dead-camera clusters.
 *  It does not approve or inject anything. */
app.get("/api/road-watch", async (_req, res) => {
  if (!MCP_URL) {
    return res.status(503).json({ error: "MCP city tools are not enabled" });
  }
  try {
    const upstream = await fetch(MCP_URL, {
      method: "POST",
      headers: {
        "Content-Type": "application/json",
        Accept: "application/json, text/event-stream",
      },
      body: JSON.stringify({
        jsonrpc: "2.0",
        id: 1,
        method: "tools/call",
        params: { name: "city_road_watch", arguments: {} },
      }),
      signal: AbortSignal.timeout(90_000),
    });
    const reply = await upstream.json() as {
      result?: { content?: { text?: string }[] };
    };
    const text = reply.result?.content?.[0]?.text;
    if (!text) return res.status(502).json({ error: "MCP returned no tool result" });
    const payload = JSON.parse(text) as { ok?: boolean };
    res.status(payload.ok === false ? 422 : 200).json(payload);
  } catch (error) {
    res.status(502).json({ error: `road watch failed: ${String(error).slice(0, 160)}` });
  }
});

app.get("/api/state", (_req, res) => {
  res.json(snapshot());
});

// Rail line geometry is static and ~1 MB: served on demand once per page
// load, deliberately outside the hot SSE snapshot stream.
app.get("/api/transit-geometry", (_req, res) => {
  res.json({ lines: [...railLines.values()] });
});

const BUS_LINE_RE = /^[A-Za-z0-9]{1,6}$/;
const busRoutes = new Map<string, { line_id: string; line_name: string; paths: number[][][] }>();

function collectRoutePoints(node: unknown, out: number[][]): void {
  if (!Array.isArray(node)) return;
  if (typeof node[0] === "number" && typeof node[1] === "number") {
    out.push([node[0], node[1]]);
    return;
  }
  for (const child of node) collectRoutePoints(child, out);
}

async function fetchBusDirection(
  lineId: string,
  direction: "inbound" | "outbound",
): Promise<{ lineName: string; paths: number[][][] }> {
  const key = process.env.TFL_APP_KEY?.trim();
  const params = key ? `?app_key=${encodeURIComponent(key)}` : "";
  const url = `https://api.tfl.gov.uk/Line/${encodeURIComponent(lineId)}/Route/Sequence/${direction}${params}`;
  const upstream = await fetch(url, { signal: AbortSignal.timeout(15_000) });
  if (!upstream.ok) return { lineName: lineId, paths: [] };
  const body = await upstream.json() as { lineName?: string; lineStrings?: unknown[] };
  const paths: number[][][] = [];
  for (const entry of body.lineStrings ?? []) {
    let parsed: unknown = entry;
    if (typeof entry === "string") {
      try {
        parsed = JSON.parse(entry);
      } catch {
        continue;
      }
    }
    const points: number[][] = [];
    collectRoutePoints(parsed, points);
    if (points.length > 1) paths.push(points);
  }
  return { lineName: body.lineName || lineId, paths };
}

/** One bus line, both directions. Fetched when a bus is opened and cached.
 *  The countdown stays on the bus record; this is only the route shape. */
app.get("/api/bus-route/:lineId", async (req, res) => {
  const lineId = req.params.lineId;
  if (!BUS_LINE_RE.test(lineId)) {
    return res.status(400).json({ error: "invalid line_id" });
  }
  const cached = busRoutes.get(lineId);
  if (cached) return res.json(cached);
  try {
    const [outbound, inbound] = await Promise.all([
      fetchBusDirection(lineId, "outbound"),
      fetchBusDirection(lineId, "inbound"),
    ]);
    const paths = [...outbound.paths, ...inbound.paths];
    if (paths.length === 0) {
      return res.status(404).json({ error: "no route geometry" });
    }
    const route = {
      line_id: lineId,
      line_name: outbound.lineName || inbound.lineName,
      paths,
    };
    busRoutes.set(lineId, route);
    res.json(route);
  } catch (error) {
    res.status(502).json({ error: `bus route failed: ${String(error).slice(0, 160)}` });
  }
});

function agentEventPayload() {
  const actions = [...agentActions.values()]
    .filter((action) => !action.superseded_by)
    .sort((a, b) => (a.updated_ts < b.updated_ts ? 1 : -1))
    .map((action) => ({ ...action, governance: evaluate(action.kind, "read") }));
  return { actions, hitlEnforced };
}

app.get("/api/agent-events", (_req, res) => {
  res.json(agentEventPayload());
});

app.post("/api/emergency/incident", async (_req, res) => {
  // Operator-injected incident: pin it on real works so the corridor check
  // has a blockage or slowdown to find. LIVE 5.8 canary closures stay off
  // the scene name. Fall back to a central-London street when none remain.
  const scene = injectScene([...cityDisruptions.values()]);
  const seed = {
    type: scene.type,
    address: scene.address,
    lat: scene.lat,
    lon: scene.lon,
  };
  try {
    if (!controlProducer) throw new Error("producer not ready");
    await controlProducer.send({
      topic: "emergency.inject",
      messages: [{ key: `inject-${Date.now()}`, value: JSON.stringify(seed) }],
    });
    res.json({ ok: true, incident: seed, pinned_to_works: scene.pinned_to_works });
  } catch (error) {
    res.status(503).json({ error: String(error).slice(0, 200) });
  }
});

app.get("/api/hitl", (_req, res) => {
  res.json({ hitlEnforced });
});

app.put("/api/hitl", (req, res) => {
  hitlEnforced = Boolean(req.body?.hitlEnforced);
  console.log(`[hitl] enforcement ${hitlEnforced ? "ON" : "OFF"}`);
  dirty.agents = true;
  scheduleLivePush();
  res.json({ hitlEnforced });
});

/**
 * HITL gate: the browser decision becomes a stream event on agent.control,
 * which the Flink agent's executor pipeline consumes. Approval, rejection and
 * actor identity are auditable stream events, not UI state.
 */
const REPLAY_ID_RE = /^replay-[a-f0-9]{12}$/;
const REPLAY_CAMERA_RE = /^JamCams_[A-Za-z0-9._-]+$/;

/**
 * One historical freshness proposal. The detector already classified the
 * Iceberg row. In the Fluss profile the proposal enters agent.replay so the
 * Agents job can look up yesterday and the live camera PK, then publish the
 * gated ticket. Kafka-only still writes agent.actions directly. Neither path
 * approves anything or touches live camera state.
 */
app.post("/api/agent-actions/replay", async (req, res) => {
  const action = (req.body?.action ?? {}) as AgentAction;
  if (action.kind !== "replay-freshness" || action.status !== "PENDING_APPROVAL") {
    return res.status(400).json({ error: "only replay-freshness proposals are accepted" });
  }
  if (!REPLAY_ID_RE.test(action.action_id) || !REPLAY_CAMERA_RE.test(action.camera_id)) {
    return res.status(400).json({ error: "invalid replay action" });
  }
  if (!action.evidence || !action.updated_ts) {
    return res.status(400).json({ error: "replay proposal needs evidence and updated_ts" });
  }
  if (!controlProducer) return res.status(503).json({ error: "control producer not ready" });
  try {
    if (USE_FLUSS) {
      await controlProducer.send({
        topic: AGENT_REPLAY_TOPIC,
        messages: [{ key: action.action_id, value: JSON.stringify(action) }],
      });
      return res.json({
        ok: true,
        action_id: action.action_id,
        write_path: "iceberg camera observations → detector → agent.replay → ReAct join → agent.actions + fluss_agent_action",
      });
    }
    await controlProducer.send({
      topic: AGENT_ACTIONS_TOPIC,
      messages: [{ key: action.action_id, value: JSON.stringify(action) }],
    });
    const existing = agentActions.get(action.action_id);
    if (!existing || existing.updated_ts <= action.updated_ts) {
      agentActions.set(action.action_id, action);
      const entityKey = `${action.camera_id}|${action.kind}`;
      const previousId = pendingByEntity.get(entityKey);
      if (previousId && previousId !== action.action_id) {
        const previous = agentActions.get(previousId);
        if (previous && previous.status === "PENDING_APPROVAL") {
          previous.superseded_by = action.action_id;
        }
      }
      pendingByEntity.set(entityKey, action.action_id);
      pruneAgentActions();
    }
    res.json({
      ok: true,
      action_id: action.action_id,
      write_path: "iceberg camera observations → detector → agent.actions + fluss_agent_action",
    });
  } catch (error) {
    res.status(502).json({ error: `replay publish failed: ${String(error).slice(0, 160)}` });
  }
});

app.post("/api/agent-actions/:id/decision", async (req, res) => {
  const action = agentActions.get(req.params.id);
  if (!action) return res.status(404).json({ error: "unknown action" });
  if (action.superseded_by) {
    return res.status(409).json({
      error: `superseded by ${action.superseded_by} — decide on the newest action for this camera`,
    });
  }
  if (action.status !== "PENDING_APPROVAL") {
    return res.status(409).json({ error: `action already ${action.status}` });
  }
  const decision = String(req.body?.decision ?? "").toUpperCase();
  if (decision !== "APPROVED" && decision !== "REJECTED") {
    return res.status(400).json({ error: "decision must be APPROVED or REJECTED" });
  }
  const actor = String(req.body?.actor ?? "console-operator").slice(0, 80);
  if (!controlProducer) return res.status(503).json({ error: "control producer not ready" });
  try {
    await publishDecision(action, decision, actor);
    res.json({ ok: true, decision, action_id: action.action_id });
  } catch (error) {
    res.status(502).json({ error: `control publish failed: ${String(error).slice(0, 120)}` });
  }
});

app.get("/api/events", (req, res) => {
  res.writeHead(200, {
    "Content-Type": "text/event-stream",
    "Cache-Control": "no-cache",
    Connection: "keep-alive",
  });
  const snap = snapshot();
  rememberScan(snap);
  writeSse(res, "snapshot", snap);
  writeSse(res, "agent", agentEventPayload());
  sseClients.add(res);
  req.on("close", () => sseClients.delete(res));
});

/**
 * TfL image proxy. The BFF, not the browser, talks to TfL's S3 so the
 * attribution header is always attached and license-tagged content can be
 * refused centrally. Attribution: TfL open data (jamcams.tfl.gov.uk).
 */
const TfL_IMAGE_HOST = "s3-eu-west-1.amazonaws.com";
app.get("/api/camera-image/:id", async (req, res) => {
  const camera = cameras.get(req.params.id);
  if (!camera?.image_url) return res.status(404).json({ error: "unknown camera" });
  let url: URL;
  try {
    url = new URL(camera.image_url);
  } catch {
    return res.status(502).json({ error: "camera has malformed image url" });
  }
  if (url.host !== TfL_IMAGE_HOST) {
    // Only hosts whitelisted by policy may be proxied.
    return res.status(403).json({ error: "image host not permitted by license policy" });
  }
  const bucket = typeof req.query.t === "string" ? req.query.t : "";
  const cacheKey = `${req.params.id}:${bucket || camera.image_url}`;
  const cached = imageCache.get(cacheKey);
  if (cached && Date.now() - cached.at < IMAGE_CACHE_MS) {
    res.setHeader("Content-Type", cached.type);
    res.setHeader("X-Attribution", "Transport for London Open Data (JamCams)");
    res.setHeader("X-Image-Cache", "hit");
    res.send(cached.body);
    return;
  }
  try {
    const upstream = await fetch(url, { signal: AbortSignal.timeout(10_000) });
    if (!upstream.ok) return res.status(502).json({ error: `upstream HTTP ${upstream.status}` });
    const type = upstream.headers.get("content-type") ?? "image/jpeg";
    const buffer = Buffer.from(await upstream.arrayBuffer());
    imageCache.set(cacheKey, { at: Date.now(), type, body: buffer });
    if (imageCache.size > IMAGE_CACHE_MAX) {
      const oldest = imageCache.keys().next().value;
      if (oldest) imageCache.delete(oldest);
    }
    res.setHeader("Content-Type", type);
    res.setHeader("X-Attribution", "Transport for London Open Data (JamCams)");
    res.setHeader("X-Image-Cache", "miss");
    res.send(buffer);
  } catch (error) {
    res.status(502).json({ error: `upstream fetch failed: ${String(error).slice(0, 120)}` });
  }
});

// Static UI (built by the console Dockerfile / npm run build --workspace ui).
const uiDist = path.resolve(__dirname, "../../ui/dist");
if (existsSync(uiDist)) {
  app.use(express.static(uiDist));
  app.get(/^\/(?!api\/).*/, (_req, res) => res.sendFile(path.join(uiDist, "index.html")));
} else {
  app.get("/", (_req, res) =>
    res
      .status(200)
      .send("streamhouse console: UI not built in this environment; API lives under /api"),
  );
}

const versionFile = path.resolve(__dirname, "../../version.txt");
app.get("/api/about", (_req, res) => {
  res.json({
    version: existsSync(versionFile) ? readFileSync(versionFile, "utf8").trim() : "dev",
    freshnessSlaMs: FRESHNESS_SLA_MS,
    ossieModel: OSSIE.name ?? null,
    ossieVersion: OSSIE.version ?? null,
    attribution: "Contains TfL Open Data (JamCams), licensed under the TfL Open Data Licence",
  });
});

app.get("/api/semantics", (_req, res) => {
  res.json(OSSIE);
});

/** Live Ossie metric values. Proxies MCP city_metrics so the SLA drawer,
 *  MCP hosts, and the pull agent share one evaluated number. */
app.get("/api/metrics", async (req, res) => {
  if ((process.env.OSSIE_EVAL ?? "1").trim() === "0") {
    return res.status(503).json({ error: "Ossie metric evaluation is off", ossieEval: false });
  }
  if (!MCP_URL) {
    return res.status(503).json({ error: "MCP city tools are not enabled" });
  }
  const scope = String(req.query.scope ?? "live");
  try {
    const upstream = await fetch(MCP_URL, {
      method: "POST",
      headers: {
        "Content-Type": "application/json",
        Accept: "application/json, text/event-stream",
      },
      body: JSON.stringify({
        jsonrpc: "2.0",
        id: 1,
        method: "tools/call",
        params: { name: "city_metrics", arguments: { scope } },
      }),
      signal: AbortSignal.timeout(scope === "live" ? 90_000 : 180_000),
    });
    const reply = await upstream.json() as {
      result?: { content?: { text?: string }[] };
    };
    const text = reply.result?.content?.[0]?.text;
    if (!text) return res.status(502).json({ error: "MCP returned no tool result" });
    const payload = JSON.parse(text) as { ok?: boolean };
    res.status(payload.ok === false ? 422 : 200).json(payload);
  } catch (error) {
    res.status(502).json({ error: `Ossie metrics failed: ${String(error).slice(0, 160)}` });
  }
});

startConsumer().catch((error) => {
  console.error(`[bff] Kafka consumer failed to start: ${String(error)}`);
  // Keep serving /api/health so failure is diagnosable; snapshots stay empty.
});
if (USE_FLUSS) {
  startFlussPoll().catch((error) => {
    console.error(`[bff] Fluss poll failed to start: ${String(error)}`);
  });
}
startControlProducer().catch((error) => {
  console.error(`[bff] control producer failed: ${String(error)}`);
});
setInterval(broadcastTick, 5_000);
app.listen(PORT, () => console.log(`[bff] listening on :${PORT}`));
