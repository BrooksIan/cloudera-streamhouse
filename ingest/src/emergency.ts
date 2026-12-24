/**
 * Emergency-response feed: simulated LFB fire-appliance fleet + incidents.
 *
 * Real blue-light vehicle GPS is not public, so this stands in for the
 * fleet telematics feed of the reference architecture — same event shapes a
 * real AVL (automatic vehicle location) publisher would emit.
 *
 * Topics:
 *   fleet.appliances  — GPS pings per appliance, keyed by appliance_id
 *   city.incidents    — incident lifecycle, keyed by incident_id
 *                       (resolved:true tombstones let consumers clear state)
 *
 * Lifecycle: an incident spawns near a fire station's response area, the
 * nearest available appliance is assigned and drives toward it (~30 mph),
 * reports on-scene within the arrival geofence, stands down after a few
 * minutes, the incident resolves, and the appliance drives back to station.
 * Movement follows the OSRM polyline.
 * After HITL APPROVED on corridor-blocked, ingest re-asks OSRM with an
 * avoid on the blocked segment. REJECTED leaves the original route.
 * Straight-line fallback stays when the driving fetch fails.
 */

import { Kafka, type Consumer, type Producer } from "kafkajs";

export const INJECT_TOPIC = "emergency.inject";
export const REROUTE_TOPIC = "fleet.reroute";

export const FLEET_TOPIC = "fleet.appliances";
export const INCIDENTS_TOPIC = "city.incidents";

const AVOID_RADIUS_M = 90;
const AVOID_VIA_M = 280;

const FLEET_TICK_MS = 5_000;
const INCIDENT_SPAWN_MS = Number(process.env.EMERGENCY_INCIDENT_SPAWN_MS ?? 45_000);
const SPEED_MPS = 13; // ~30 mph through central London
const ARRIVAL_RADIUS_M = 120;
const ON_SCENE_MS = 120_000;

/** Three appliances at real LFB stations, spread across central London. */
const APPLIANCES = [
  { appliance_id: "A222", call_sign: "A222 [Soho]", station: "Soho", lat: 51.5136, lon: -0.1365 },
  { appliance_id: "B332", call_sign: "B332 [Poplar]", station: "Poplar", lat: 51.5075, lon: -0.0195 },
  { appliance_id: "E422", call_sign: "E422 [Euston]", station: "Euston", lat: 51.5280, lon: -0.1337 },
];

/** Incident seeds across the same response areas. */
const INCIDENT_SEEDS = [
  { type: "Dwelling fire", address: "Denmark St, Camden", lat: 51.5190, lon: -0.1310 },
  { type: "Flat fire", address: "Commercial St, Spitalfields", lat: 51.5180, lon: -0.0730 },
  { type: "Road traffic collision", address: "Euston Rd, Kings Cross", lat: 51.5300, lon: -0.1230 },
  { type: "Fire in commercial building", address: "Southwark St, Bankside", lat: 51.5050, lon: -0.0980 },
  { type: "Refuse fire", address: "Bethnal Green Rd, Tower Hamlets", lat: 51.5250, lon: -0.0640 },
];

export interface Appliance {
  appliance_id: string;
  call_sign: string;
  station: string;
  lat: number;
  lon: number;
  bearing: number;
  speed_kph: number;
  status: "available" | "en-route" | "on-scene" | "returning";
  incident_id: string | null;
  incident_type: string | null;
  /** Driving polyline the appliance is following, [lon, lat]. Null when available. */
  route: [number, number][] | null;
  timestamp: string;
}

export interface EmergencyIncident {
  incident_id: string;
  type: string;
  address: string;
  lat: number;
  lon: number;
  assigned: string | null;
  status: "open" | "resolved";
  opened_at: string;
  resolved_at: string | null;
}

export function distanceM(lat1: number, lon1: number, lat2: number, lon2: number): number {
  const rad = Math.PI / 180;
  const a =
    Math.sin(((lat2 - lat1) * rad) / 2) ** 2 +
    Math.cos(lat1 * rad) * Math.cos(lat2 * rad) * Math.sin(((lon2 - lon1) * rad) / 2) ** 2;
  return 6_371_000 * 2 * Math.atan2(Math.sqrt(a), Math.sqrt(1 - a));
}

function bearingDeg(lat1: number, lon1: number, lat2: number, lon2: number): number {
  const rad = Math.PI / 180;
  const y = Math.sin((lon2 - lon1) * rad) * Math.cos(lat2 * rad);
  const x =
    Math.cos(lat1 * rad) * Math.sin(lat2 * rad) -
    Math.sin(lat1 * rad) * Math.cos(lat2 * rad) * Math.cos((lon2 - lon1) * rad);
  return (Math.atan2(y, x) / rad + 360) % 360;
}

function stepToward(pos: { lat: number; lon: number }, target: { lat: number; lon: number }, meters: number): void {
  const d = distanceM(pos.lat, pos.lon, target.lat, target.lon);
  if (d <= meters) {
    pos.lat = target.lat;
    pos.lon = target.lon;
    return;
  }
  const f = meters / d;
  pos.lat += (target.lat - pos.lat) * f;
  pos.lon += (target.lon - pos.lon) * f;
}

type ProduceFn = (records: { topic: string; key: string; value: unknown }[]) => Promise<void>;

export interface EmergencyState {
  appliances: Map<string, Appliance>;
  /** Road-following route per en-route appliance: TfL Journey Planner
   *  polyline ([lon, lat] pairs) + current segment index. */
  routes: Map<string, { points: [number, number][]; seg: number }>;
  incidents: Map<string, EmergencyIncident>;
  /** Per-appliance on-scene timer (incident_id -> resolved-at epoch ms). */
  sceneUntil: Map<string, number>;
  nextIncidentIdx: number;
  lastSpawnMs: number;
}

export function newEmergencyState(): EmergencyState {
  const appliances = new Map<string, Appliance>();
  for (const a of APPLIANCES) {
    appliances.set(a.appliance_id, { ...a, bearing: 0, speed_kph: 0, status: "available", incident_id: null, incident_type: null, route: null, timestamp: "" });
  }
  return { appliances, incidents: new Map(), routes: new Map(), sceneUntil: new Map(), nextIncidentIdx: 0, lastSpawnMs: 0 };
}

/** Create an incident and assign the nearest available appliance. */
export function spawnIncident(
  state: EmergencyState,
  seed: { type: string; address: string; lat: number; lon: number },
  now = Date.now(),
): EmergencyIncident {
  const incident: EmergencyIncident = {
    incident_id: `INC-${now.toString(36)}`,
    type: seed.type,
    address: seed.address,
    lat: seed.lat,
    lon: seed.lon,
    assigned: null,
    status: "open",
    opened_at: new Date(now).toISOString(),
    resolved_at: null,
  };
  assignNearest(state, incident);
  state.incidents.set(incident.incident_id, incident);
  return incident;
}

function assignNearest(state: EmergencyState, incident: EmergencyIncident): void {
  if (incident.assigned || incident.status !== "open") return;
  let best: Appliance | null = null;
  let bestD = Infinity;
  for (const a of state.appliances.values()) {
    if (a.status !== "available") continue;
    const d = distanceM(a.lat, a.lon, incident.lat, incident.lon);
    if (d < bestD) {
      best = a;
      bestD = d;
    }
  }
  if (!best) return;
  incident.assigned = best.appliance_id;
  best.status = "en-route";
  best.incident_id = incident.incident_id;
  best.incident_type = incident.type;
  queueRoute(state, best, incident);
}

function stationHome(appliance: Appliance): { lat: number; lon: number } {
  const home = APPLIANCES.find((row) => row.appliance_id === appliance.appliance_id);
  return { lat: home?.lat ?? appliance.lat, lon: home?.lon ?? appliance.lon };
}

function queueReturnRoute(state: EmergencyState, appliance: Appliance): void {
  const home = stationHome(appliance);
  void fetchDrivingRoute(appliance, home)
    .then((points) => {
      if (appliance.status !== "returning") return;
      state.routes.set(appliance.appliance_id, { points, seg: 0 });
      appliance.route = thinRoute(points);
      console.log(`[emergency] return route for ${appliance.appliance_id}: ${points.length} road points (OSRM)`);
    })
    .catch((error) => {
      console.error(`[emergency] return route failed for ${appliance.appliance_id} ` +
        `(straight-line fallback): ${String(error).slice(0, 120)}`);
    });
}

/** Fire is out: drop the incident and send the appliance back to station. */
export function standDown(state: EmergencyState, appliance: Appliance, now = Date.now()): void {
  const incident = appliance.incident_id ? state.incidents.get(appliance.incident_id) : undefined;
  if (incident && incident.status === "open") {
    incident.status = "resolved";
    incident.resolved_at = new Date(now).toISOString();
  }
  appliance.status = "returning";
  appliance.incident_id = null;
  appliance.incident_type = null;
  appliance.speed_kph = Math.round(SPEED_MPS * 3.6);
  state.sceneUntil.delete(appliance.appliance_id);
  state.routes.delete(appliance.appliance_id);
  appliance.route = null;
  queueReturnRoute(state, appliance);
}

export function arriveHome(state: EmergencyState, appliance: Appliance): void {
  const home = stationHome(appliance);
  appliance.lat = home.lat;
  appliance.lon = home.lon;
  appliance.bearing = 0;
  appliance.speed_kph = 0;
  appliance.status = "available";
  appliance.incident_id = null;
  appliance.incident_type = null;
  appliance.route = null;
  state.routes.delete(appliance.appliance_id);
}

/**
 * Road network: fetch a driving route from TfL's Journey Planner (keyless
 * endpoint, app_key tolerated) so appliances follow streets instead of
 * floating over buildings and the Thames. On failure the appliance falls
 * back to straight-line movement (logged, rare).
 */
function geometryPoints(coordinates: [number, number][] | undefined): [number, number][] {
  return (coordinates ?? [])
    .filter(([lon, lat]) => Number.isFinite(lon) && Number.isFinite(lat))
    .map(([lon, lat]) => [lon, lat] as [number, number]);
}

/** True when any vertex of the driving path sits inside the avoid radius. */
export function routeHitsAvoid(
  points: [number, number][],
  avoid: { lat: number; lon: number },
  radiusM = AVOID_RADIUS_M,
): boolean {
  return points.some(([lon, lat]) => distanceM(lat, lon, avoid.lat, avoid.lon) <= radiusM);
}

/** Prefer an OSRM alternative that stays outside the blocked segment. */
export function pickAvoidingRoute(
  routes: [number, number][][],
  avoid: { lat: number; lon: number } | null,
): [number, number][] | null {
  const usable = routes.filter((points) => points.length >= 2);
  if (!usable.length) return null;
  if (!avoid) return usable[0];
  return usable.find((points) => !routeHitsAvoid(points, avoid)) ?? null;
}

/** Offset a via point perpendicular to the appliance→incident line, away from the blockage. */
export function viaAroundAvoid(
  from: { lat: number; lon: number },
  to: { lat: number; lon: number },
  avoid: { lat: number; lon: number },
  offsetM = AVOID_VIA_M,
): { lat: number; lon: number } {
  const latRad = (avoid.lat * Math.PI) / 180;
  const dLat = to.lat - from.lat;
  const dLon = (to.lon - from.lon) * Math.cos(latRad);
  const norm = Math.hypot(dLat, dLon) || 1;
  // Perpendicular unit vector in local metres.
  const pLat = -dLon / norm;
  const pLon = dLat / norm;
  const metersPerDegLat = 111_320;
  const metersPerDegLon = 111_320 * Math.cos(latRad) || 1;
  const candidate = {
    lat: avoid.lat + (pLat * offsetM) / metersPerDegLat,
    lon: avoid.lon + (pLon * offsetM) / metersPerDegLon,
  };
  const other = {
    lat: avoid.lat - (pLat * offsetM) / metersPerDegLat,
    lon: avoid.lon - (pLon * offsetM) / metersPerDegLon,
  };
  // Keep the via on the side farther from the original straight line through the blockage.
  const side = distanceM(from.lat, from.lon, candidate.lat, candidate.lon)
    + distanceM(candidate.lat, candidate.lon, to.lat, to.lon);
  const otherSide = distanceM(from.lat, from.lon, other.lat, other.lon)
    + distanceM(other.lat, other.lon, to.lat, to.lon);
  return side >= otherSide ? candidate : other;
}

async function fetchOsrmRoutes(
  coords: string,
  alternatives: boolean,
): Promise<[number, number][][]> {
  const url =
    `https://router.project-osrm.org/route/v1/driving/` +
    `${coords}?overview=full&geometries=geojson` +
    (alternatives ? "&alternatives=3" : "");
  const response = await fetch(url, {
    headers: { Accept: "application/json" },
    signal: AbortSignal.timeout(20_000),
  });
  if (!response.ok) throw new Error(`OSRM HTTP ${response.status}`);
  const data = (await response.json()) as {
    routes?: { geometry?: { coordinates?: [number, number][] } }[];
  };
  return (data.routes ?? [])
    .map((route) => geometryPoints(route.geometry?.coordinates))
    .filter((points) => points.length >= 2);
}

async function fetchDrivingRoute(
  from: { lat: number; lon: number },
  to: { lat: number; lon: number },
  avoid?: { lat: number; lon: number } | null,
): Promise<[number, number][]> {
  // OSRM demo server: real driving geometry over OpenStreetMap. One call
  // per incident assignment — trivially inside its fair-use envelope.
  const direct = `${from.lon},${from.lat};${to.lon},${to.lat}`;
  if (!avoid || !Number.isFinite(avoid.lat) || !Number.isFinite(avoid.lon)) {
    const routes = await fetchOsrmRoutes(direct, false);
    const points = routes[0] ?? [];
    if (points.length < 2) throw new Error("empty route geometry");
    return points;
  }
  const alternatives = await fetchOsrmRoutes(direct, true);
  const picked = pickAvoidingRoute(alternatives, avoid);
  if (picked) return picked;
  const via = viaAroundAvoid(from, to, avoid);
  const viaRoutes = await fetchOsrmRoutes(
    `${from.lon},${from.lat};${via.lon},${via.lat};${to.lon},${to.lat}`,
    false,
  );
  const viaPicked = pickAvoidingRoute(viaRoutes, avoid) ?? viaRoutes[0];
  if (!viaPicked || viaPicked.length < 2) throw new Error("empty avoid route geometry");
  return viaPicked;
}

/** Keep the published polyline small. Movement still uses the full OSRM path. */
export function thinRoute(points: [number, number][], cap = 400): [number, number][] {
  if (points.length <= cap) return points;
  const step = Math.ceil(points.length / cap);
  const out = points.filter((_, i) => i % step === 0);
  const last = points[points.length - 1];
  const tail = out[out.length - 1];
  if (!tail || tail[0] !== last[0] || tail[1] !== last[1]) out.push(last);
  return out;
}

function queueRoute(
  state: EmergencyState,
  appliance: Appliance,
  incident: { lat: number; lon: number },
): void {
  const incidentId = appliance.incident_id;
  void fetchDrivingRoute(appliance, incident)
    .then((points) => {
      if (appliance.status !== "en-route" || appliance.incident_id !== incidentId) return;
      state.routes.set(appliance.appliance_id, { points, seg: 0 });
      appliance.route = thinRoute(points);
      console.log(`[emergency] route for ${appliance.appliance_id}: ${points.length} road points (OSRM)`);
    })
    .catch((error) => {
      console.error(`[emergency] route fetch failed for ${appliance.appliance_id} ` +
        `(straight-line fallback): ${String(error).slice(0, 120)}`);
    });
}

/** Advance an appliance `meters` along its road polyline. */
function stepAlongRoute(
  appliance: Appliance,
  route: { points: [number, number][]; seg: number },
  meters: number,
): void {
  let remaining = meters;
  while (remaining > 0 && route.seg < route.points.length - 1) {
    const [lon1, lat1] = route.points[route.seg];
    const [lon2, lat2] = route.points[route.seg + 1];
    const here = { lat: appliance.lat, lon: appliance.lon };
    const segLen = distanceM(lat1, lon1, lat2, lon2);
    const leftOnSeg = distanceM(here.lat, here.lon, lat2, lon2);
    if (remaining < leftOnSeg) {
      // Interpolate within the current segment toward its end point.
      const f = remaining / (leftOnSeg || 1);
      appliance.lat += (lat2 - here.lat) * f;
      appliance.lon += (lon2 - here.lon) * f;
      appliance.bearing = bearingDeg(here.lat, here.lon, lat2, lon2);
      return;
    }
    // Reach the segment end; carry the remainder into the next segment.
    appliance.lat = lat2;
    appliance.lon = lon2;
    appliance.bearing = bearingDeg(lat1, lon1, lat2, lon2);
    remaining -= leftOnSeg;
    route.seg += 1;
  }
}

/** One simulation tick: spawn/incubate incidents, move appliances, publish. */
export async function emergencyTick(
  producer: Producer,
  state: EmergencyState,
  now = Date.now(),
): Promise<{ pings: number; incidents: number }> {
  for (const incident of state.incidents.values()) {
    if (incident.status === "open" && !incident.assigned) assignNearest(state, incident);
  }

  // Spawn a new open incident (keep at most 2 live).
  const liveIncidents = [...state.incidents.values()].filter((i) => i.status === "open");
  if (liveIncidents.length < 2 && now - state.lastSpawnMs > INCIDENT_SPAWN_MS) {
    state.lastSpawnMs = now;
    const seed = INCIDENT_SEEDS[state.nextIncidentIdx % INCIDENT_SEEDS.length];
    state.nextIncidentIdx += 1;
    spawnIncident(state, seed, now);
  }

  // Move en-route appliances; stand down on-scene appliances; drive home.
  for (const a of state.appliances.values()) {
    if (a.status === "available") continue;
    if (a.status === "returning") {
      const home = stationHome(a);
      const route = state.routes.get(a.appliance_id);
      if (route) {
        stepAlongRoute(a, route, SPEED_MPS * (FLEET_TICK_MS / 1_000));
      } else {
        stepToward(a, home, SPEED_MPS * (FLEET_TICK_MS / 1_000));
        a.bearing = bearingDeg(a.lat, a.lon, home.lat, home.lon);
      }
      a.speed_kph = Math.round(SPEED_MPS * 3.6);
      const toStation = distanceM(a.lat, a.lon, home.lat, home.lon);
      const routeDone = route && route.seg >= route.points.length - 1;
      if (toStation <= ARRIVAL_RADIUS_M || (route && routeDone && toStation <= 500)) {
        arriveHome(state, a);
      }
      continue;
    }
    const incident = a.incident_id ? state.incidents.get(a.incident_id) : undefined;
    if (!incident || incident.status === "resolved") {
      standDown(state, a, now);
      continue;
    }
    if (a.status === "en-route") {
      const route = state.routes.get(a.appliance_id);
      if (route) {
        stepAlongRoute(a, route, SPEED_MPS * (FLEET_TICK_MS / 1_000));
      } else {
        // Route still fetching (or fetch failed): straight-line fallback.
        stepToward(a, incident, SPEED_MPS * (FLEET_TICK_MS / 1_000));
        a.bearing = bearingDeg(a.lat, a.lon, incident.lat, incident.lon);
      }
      a.speed_kph = Math.round(SPEED_MPS * 3.6);
      const toIncident = distanceM(a.lat, a.lon, incident.lat, incident.lon);
      // Arrived: within the geofence, or the road route is exhausted (the
      // itinerary ends at the kerb, which can sit past the geofence).
      const routeDone = route && route.seg >= route.points.length - 1;
      if (toIncident <= ARRIVAL_RADIUS_M || (route && routeDone && toIncident <= 500)) {
        a.status = "on-scene";
        a.speed_kph = 0;
        // Keep the driven path on the record until the appliance stands down.
        state.routes.delete(a.appliance_id);
        state.sceneUntil.set(a.appliance_id, now + ON_SCENE_MS);
      }
    } else if (a.status === "on-scene" && now > (state.sceneUntil.get(a.appliance_id) ?? 0)) {
      standDown(state, a, now);
    }
  }

  // Publish GPS pings + incident lifecycle records; tombstone resolved
  // incidents after a grace window so consumers can clear state.
  const records: { topic: string; key: string; value: unknown }[] = [];
  for (const a of state.appliances.values()) {
    const value = { ...a, timestamp: new Date(now).toISOString() };
    records.push({ topic: FLEET_TOPIC, key: a.appliance_id, value });
  }
  for (const i of state.incidents.values()) {
    records.push({ topic: INCIDENTS_TOPIC, key: i.incident_id, value: i });
  }
  for (const [id, i] of state.incidents) {
    if (i.status === "resolved" && i.resolved_at && now - Date.parse(i.resolved_at) > 10 * 60_000) {
      state.incidents.delete(id);
    }
  }
  await emergencyProduce(producer, records);
  return { pings: state.appliances.size, incidents: [...state.incidents.values()].filter((i) => i.status === "open").length };
}

async function emergencyProduce(producer: Producer, records: { topic: string; key: string; value: unknown }[]): Promise<void> {
  if (!records.length) return;
  await producer.send({
    topic: records[0].topic,
    messages: records.filter((r) => r.topic === records[0].topic).map((r) => ({
      key: r.key,
      value: JSON.stringify(r.value),
    })),
  });
  const rest = records.filter((r) => r.topic !== records[0].topic);
  if (rest.length) await emergencyProduce(producer, rest);
}

const BROKERS = (process.env.KAFKA_BROKERS ?? "localhost:9092").split(",");

/** Consume operator-injected incidents (POST /api/emergency/incident -> the
 *  BFF publishes to emergency.inject) and run them through the same
 *  assignment + movement logic as autonomous spawns. */
export async function startInjectConsumer(state: EmergencyState): Promise<Consumer> {
  const consumer = new Kafka({ clientId: "emergency-injector", brokers: BROKERS }).consumer({
    groupId: `emergency-injector-${Date.now()}`,
  });
  await consumer.connect();
  await consumer.subscribe({ topic: INJECT_TOPIC, fromBeginning: false });
  await consumer.run({
    eachMessage: async ({ message }) => {
      if (!message.value) return;
      try {
        const seed = JSON.parse(message.value.toString()) as {
          type: string; address: string; lat: number; lon: number;
        };
        if (typeof seed.lat !== "number" || typeof seed.lon !== "number") return;
        spawnIncident(state, seed);
        console.log(`[emergency] injected incident at ${seed.address}`);
      } catch (error) {
        console.error(`[emergency] inject failed: ${String(error).slice(0, 160)}`);
      }
    },
  });
  return consumer;
}

export interface RerouteCommand {
  appliance_id: string;
  action_id?: string;
  incident_id?: string;
  disruption_id?: string;
  avoid_lat?: number | null;
  avoid_lon?: number | null;
  actor?: string;
  ts?: string;
}

/** Replace the committed polyline after HITL APPROVED on corridor-blocked. */
export async function applyReroute(
  state: EmergencyState,
  command: RerouteCommand,
): Promise<boolean> {
  const appliance = state.appliances.get(command.appliance_id);
  if (!appliance || appliance.status !== "en-route" || !appliance.incident_id) return false;
  if (command.incident_id && command.incident_id !== appliance.incident_id) return false;
  const incident = state.incidents.get(appliance.incident_id);
  if (!incident || incident.status !== "open") return false;
  const avoid = (typeof command.avoid_lat === "number" && typeof command.avoid_lon === "number")
    ? { lat: command.avoid_lat, lon: command.avoid_lon }
    : null;
  const incidentId = appliance.incident_id;
  const points = await fetchDrivingRoute(appliance, incident, avoid);
  if (appliance.status !== "en-route" || appliance.incident_id !== incidentId) return false;
  state.routes.set(appliance.appliance_id, { points, seg: 0 });
  appliance.route = thinRoute(points);
  console.log(`[emergency] reroute for ${appliance.appliance_id}: ${points.length} road points` +
    (avoid ? " (OSRM avoid)" : " (OSRM)"));
  return true;
}

/** Consume APPROVED corridor-blocked reroute commands from the agent executor. */
export async function startRerouteConsumer(state: EmergencyState): Promise<Consumer> {
  const consumer = new Kafka({ clientId: "emergency-reroute", brokers: BROKERS }).consumer({
    groupId: `emergency-reroute-${Date.now()}`,
  });
  await consumer.connect();
  await consumer.subscribe({ topic: REROUTE_TOPIC, fromBeginning: false });
  await consumer.run({
    eachMessage: async ({ message }) => {
      if (!message.value) return;
      try {
        const command = JSON.parse(message.value.toString()) as RerouteCommand;
        if (!command.appliance_id) return;
        const applied = await applyReroute(state, command);
        if (!applied) {
          console.log(`[emergency] reroute skipped for ${command.appliance_id}`);
        }
      } catch (error) {
        console.error(`[emergency] reroute failed: ${String(error).slice(0, 160)}`);
      }
    },
  });
  return consumer;
}

/** Latest city.incidents row per id, used to close leftovers after a restart. */
export async function latestIncidentsFromKafka(): Promise<Map<string, EmergencyIncident>> {
  const kafka = new Kafka({ clientId: "emergency-incident-replay", brokers: BROKERS });
  const admin = kafka.admin();
  await admin.connect();
  const ends = await admin.fetchTopicOffsets(INCIDENTS_TOPIC);
  await admin.disconnect();
  const pending = new Map<number, number>();
  for (const part of ends) {
    const high = Number(part.high);
    if (high > 0) pending.set(part.partition, high - 1);
  }
  const latest = new Map<string, EmergencyIncident>();
  if (pending.size === 0) return latest;

  const consumer = kafka.consumer({ groupId: `emergency-incident-replay-${Date.now()}` });
  await consumer.connect();
  await consumer.subscribe({ topic: INCIDENTS_TOPIC, fromBeginning: true });
  await new Promise<void>((resolve, reject) => {
    const timer = setTimeout(() => resolve(), 15_000);
    void consumer.run({
      eachMessage: async ({ partition, message }) => {
        if (message.value) {
          try {
            const row = JSON.parse(message.value.toString()) as EmergencyIncident;
            if (row.incident_id) latest.set(row.incident_id, row);
          } catch {
            // skip a bad historical record
          }
        }
        const end = pending.get(partition);
        if (end !== undefined && Number(message.offset) >= end) pending.delete(partition);
        if (pending.size === 0) {
          clearTimeout(timer);
          resolve();
        }
      },
    }).catch(reject);
  });
  await consumer.disconnect();
  return latest;
}

/** Resolve open incidents the restarted simulator is no longer running. */
export async function closeOrphanIncidents(
  producer: Producer,
  liveIds: Set<string>,
  now = Date.now(),
): Promise<number> {
  const latest = await latestIncidentsFromKafka();
  const resolvedAt = new Date(now).toISOString();
  const records: { topic: string; key: string; value: unknown }[] = [];
  for (const row of latest.values()) {
    if (row.status !== "open" || liveIds.has(row.incident_id)) continue;
    records.push({
      topic: INCIDENTS_TOPIC,
      key: row.incident_id,
      value: { ...row, status: "resolved", resolved_at: resolvedAt },
    });
  }
  if (records.length) {
    await producer.send({
      topic: INCIDENTS_TOPIC,
      messages: records.map((record) => ({
        key: record.key,
        value: JSON.stringify(record.value),
      })),
    });
  }
  return records.length;
}

/** Start the emergency feed loop; returns its interval for shutdown. */
export function startEmergencyFeed(producer: Producer): NodeJS.Timeout {
  const state = newEmergencyState();
  const tick = async () => {
    try {
      const { pings, incidents } = await emergencyTick(producer, state);
      console.log(`[emergency] ${pings} appliance pings; ${incidents} open incidents`);
    } catch (error) {
      console.error(`[emergency] tick failed: ${String(error).slice(0, 160)}`);
    }
  };
  void (async () => {
    try {
      const closed = await closeOrphanIncidents(producer, new Set(state.incidents.keys()));
      if (closed) console.log(`[emergency] closed ${closed} leftover open incidents`);
    } catch (error) {
      console.error(`[emergency] leftover incident close failed: ${String(error).slice(0, 160)}`);
    }
    void startInjectConsumer(state).catch((error) =>
      console.error(`[emergency] inject consumer failed: ${String(error).slice(0, 160)}`));
    void startRerouteConsumer(state).catch((error) =>
      console.error(`[emergency] reroute consumer failed: ${String(error).slice(0, 160)}`));
    void tick();
  })();
  return setInterval(tick, FLEET_TICK_MS);
}
