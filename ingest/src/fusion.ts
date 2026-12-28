/**
 * Multi-domain fusion ingest: TfL road disruptions, road status, line and
 * station disruptions, car parks, charge points, London weather and the city
 * air-quality forecast, produced to the `city.*` Kafka topics alongside the
 * JamCam observation stream.
 *
 * Field names are the contract with the Flink SQL state job (flink/sql/job.sql)
 * and the agent (agent/agent_job.py) — keep them in sync. Disruption records
 * carry an `active` flag so the current-state sinks learn about removals
 * (upsert semantics); weather and air are single keyed records that replace.
 */

import { readFileSync } from "node:fs";

export interface TfLDisruption {
  id?: string;
  point?: string;
  severity?: string;
  category?: string;
  subCategory?: string;
  location?: string;
  status?: string;
  startDateTime?: string;
  endDateTime?: string;
  comments?: string;
  // Registered-tier fields (keyless feed omits or sparsely fills these).
  hasClosures?: boolean;
  levelOfInterest?: string;
  isProvisional?: boolean;
  url?: string;
}

export interface DisruptionEvent {
  disruption_id: string;
  road: string | null;
  category: string | null;
  subcategory: string | null;
  severity: string | null;
  lat: number | null;
  lon: number | null;
  start_ts: string | null;
  end_ts: string | null;
  comments: string | null;
  active: boolean;
  /** Registered-tier enrichment (false/null on the keyless tier). */
  has_closures: boolean;
  level_of_interest: string | null;
  is_provisional: boolean;
  url: string | null;
  ingested_at: string;
}

export interface WeatherEvent {
  location: string;
  temperature_c: number | null;
  precipitation_mm: number | null;
  wind_kph: number | null;
  observed_at: string;
}

export interface AirEvent {
  location: string;
  forecast_band: string | null;
  forecast_summary: string | null;
  no2_band: string | null;
  o3_band: string | null;
  pm10_band: string | null;
  pm25_band: string | null;
  so2_band: string | null;
  tomorrow_band: string | null;
  tomorrow_summary: string | null;
  tomorrow_no2_band: string | null;
  tomorrow_o3_band: string | null;
  tomorrow_pm10_band: string | null;
  tomorrow_pm25_band: string | null;
  tomorrow_so2_band: string | null;
  updated_at: string;
}

// --- Citizen mobility domains: cycle-hire docks + transit line status -----

interface TfLBikePoint {
  id?: string;
  commonName?: string;
  lat?: number;
  lon?: number;
  additionalProperties?: { key?: string; value?: string }[];
}

export interface BikeDockEvent {
  dock_id: string;
  common_name: string;
  lat: number | null;
  lon: number | null;
  bikes: number | null;
  empty_docks: number | null;
  total_docks: number | null;
  installed: boolean;
  ingested_at: string;
}

interface TfLLineStatus {
  id?: string;
  name?: string;
  modeName?: string;
  lineStatuses?: {
    statusSeverity?: number;
    statusSeverityDescription?: string;
    reason?: string;
  }[];
}

export interface TransitLineEvent {
  line_id: string;
  line_name: string;
  mode: string;
  status: string;
  reason: string | null;
  disrupted: boolean;
  ingested_at: string;
}

export function transformBikeDocks(
  raw: TfLBikePoint[],
  ingestedAt: Date = new Date(),
): BikeDockEvent[] {
  return raw
    .filter((b) => b.id)
    .map((b) => {
      const props = new Map(
        (b.additionalProperties ?? []).map((p) => [p.key ?? "", p.value ?? ""]),
      );
      const num = (key: string): number | null => {
        const v = Number(props.get(key));
        return Number.isFinite(v) ? v : null;
      };
      return {
        dock_id: b.id!,
        common_name: b.commonName ?? b.id!,
        lat: typeof b.lat === "number" ? b.lat : null,
        lon: typeof b.lon === "number" ? b.lon : null,
        bikes: num("NbBikes"),
        empty_docks: num("NbEmptyDocks"),
        total_docks: num("NbDocks"),
        installed: props.get("Installed") === "true",
        ingested_at: ingestedAt.toISOString(),
      };
    });
}

export function transformTransitLines(
  raw: TfLLineStatus[],
  ingestedAt: Date = new Date(),
): TransitLineEvent[] {
  return raw
    .filter((l) => l.id && l.lineStatuses && l.lineStatuses.length > 0)
    .map((l) => {
      const status = l.lineStatuses![0];
      const description = status.statusSeverityDescription ?? "Unknown";
      return {
        line_id: l.id!,
        line_name: l.name ?? l.id!,
        mode: l.modeName ?? "unknown",
        status: description,
        reason: status.reason ?? null,
        disrupted: description !== "Good Service",
        ingested_at: ingestedAt.toISOString(),
      };
    });
}

/** "[-0.15332,51.504823]" -> {lon, lat} (TfL writes geo order lon,lat). */
export function parsePoint(point: string | undefined): { lat: number | null; lon: number | null } {
  if (!point) return { lat: null, lon: null };
  const parts = point.replace(/[[\]\s]/g, "").split(",").map(Number);
  if (parts.length !== 2 || parts.some((n) => !Number.isFinite(n))) {
    return { lat: null, lon: null };
  }
  return { lat: parts[1], lon: parts[0] };
}

export function transformDisruptions(
  raw: TfLDisruption[],
  ingestedAt: Date = new Date(),
): DisruptionEvent[] {
  return raw
    .filter((d) => d.id)
    .map((d) => ({
      disruption_id: d.id!,
      road: d.location ?? null,
      category: d.category ?? null,
      subcategory: d.subCategory ?? null,
      severity: d.severity ?? null,
      ...parsePoint(d.point),
      start_ts: d.startDateTime ?? null,
      end_ts: d.endDateTime ?? null,
      comments: d.comments ?? null,
      active: true,
      has_closures: d.hasClosures === true,
      level_of_interest: d.levelOfInterest ?? null,
      is_provisional: d.isProvisional === true,
      url: d.url ?? null,
      ingested_at: ingestedAt.toISOString(),
    }));
}

/** Records for disruptions that vanished from the API since `previous` ran:
 *  they are over, not lost — tombstone them so the state store clears. */
export function tombstonesFor(
  previous: Set<string>,
  current: Set<string>,
  ingestedAt: Date = new Date(),
): DisruptionEvent[] {
  return [...previous]
    .filter((id) => !current.has(id))
    .map((id) => ({
      disruption_id: id,
      road: null,
      category: null,
      subcategory: null,
      severity: null,
      lat: null,
      lon: null,
      start_ts: null,
      end_ts: null,
      comments: null,
      active: false,
      has_closures: false,
      level_of_interest: null,
      is_provisional: false,
      url: null,
      ingested_at: ingestedAt.toISOString(),
    }));
}

export function transformWeather(
  raw: {
    current?: {
      temperature_2m?: number;
      precipitation?: number;
      wind_speed_10m?: number;
      time?: string;
    };
  },
  observedAt: Date = new Date(),
): WeatherEvent {
  const current = raw.current ?? {};
  return {
    location: "london",
    temperature_c: current.temperature_2m ?? null,
    precipitation_mm: current.precipitation ?? null,
    wind_kph: current.wind_speed_10m ?? null,
    observed_at: current.time ?? observedAt.toISOString(),
  };
}

interface TfLAirForecastRow {
  forecastType?: string;
  forecastBand?: string;
  forecastSummary?: string;
  nO2Band?: string;
  o3Band?: string;
  pM10Band?: string;
  pM25Band?: string;
  sO2Band?: string;
}

interface TfLAirForecast {
  currentForecast?: TfLAirForecastRow[];
}

function airRow(
  rows: TfLAirForecastRow[] | undefined,
  kind: "Current" | "Future",
): TfLAirForecastRow {
  const list = rows ?? [];
  return list.find((row) => row.forecastType === kind)
    ?? (kind === "Current" ? list[0] : list[1])
    ?? {};
}

export function transformAir(
  raw: TfLAirForecast,
  updatedAt: Date = new Date(),
): AirEvent {
  const current = airRow(raw.currentForecast, "Current");
  const tomorrow = airRow(raw.currentForecast, "Future");
  return {
    location: "london",
    forecast_band: current.forecastBand ?? null,
    forecast_summary: current.forecastSummary ?? null,
    no2_band: current.nO2Band ?? null,
    o3_band: current.o3Band ?? null,
    pm10_band: current.pM10Band ?? null,
    pm25_band: current.pM25Band ?? null,
    so2_band: current.sO2Band ?? null,
    tomorrow_band: tomorrow.forecastBand ?? null,
    tomorrow_summary: tomorrow.forecastSummary ?? null,
    tomorrow_no2_band: tomorrow.nO2Band ?? null,
    tomorrow_o3_band: tomorrow.o3Band ?? null,
    tomorrow_pm10_band: tomorrow.pM10Band ?? null,
    tomorrow_pm25_band: tomorrow.pM25Band ?? null,
    tomorrow_so2_band: tomorrow.sO2Band ?? null,
    updated_at: updatedAt.toISOString(),
  };
}

interface TfLRoadCorridor {
  id?: string;
  displayName?: string;
  group?: string;
  statusSeverity?: string;
  statusSeverityDescription?: string;
  envelope?: string;
}

export interface RoadStatusEvent {
  road_id: string;
  name: string;
  group: string | null;
  severity: string;
  severity_description: string | null;
  envelope: [number, number][];
  disrupted: boolean;
  ingested_at: string;
}

function parseEnvelope(raw: string | undefined): [number, number][] {
  if (!raw) return [];
  try {
    const parsed = JSON.parse(raw) as unknown;
    if (!Array.isArray(parsed)) return [];
    return parsed.flatMap((pair) => {
      if (!Array.isArray(pair) || pair.length < 2) return [];
      const lon = Number(pair[0]);
      const lat = Number(pair[1]);
      return Number.isFinite(lon) && Number.isFinite(lat) ? [[lon, lat] as [number, number]] : [];
    });
  } catch {
    return [];
  }
}

export function transformRoadStatus(
  raw: TfLRoadCorridor[],
  ingestedAt: Date = new Date(),
): RoadStatusEvent[] {
  return raw
    .filter((road) => road.id)
    .map((road) => {
      const severity = road.statusSeverity ?? "Unknown";
      return {
        road_id: road.id!,
        name: road.displayName ?? road.id!,
        group: road.group ?? null,
        severity,
        severity_description: road.statusSeverityDescription ?? null,
        envelope: parseEnvelope(road.envelope),
        disrupted: severity.toLowerCase() !== "good",
        ingested_at: ingestedAt.toISOString(),
      };
    });
}

// Read at poll time (not module load) so tests can redirect the feeds.
const disruptionsUrl = () => process.env.TFL_DISRUPTIONS_URL ?? "https://api.tfl.gov.uk/Road/all/disruption";
const weatherUrl = () =>
  process.env.WEATHER_URL ??
  "https://api.open-meteo.com/v1/forecast?latitude=51.507&longitude=-0.105&current=temperature_2m,precipitation,wind_speed_10m";
const airUrl = () => process.env.TFL_AIR_URL ?? "https://api.tfl.gov.uk/AirQuality";
const bikesUrl = () =>
  process.env.TFL_BIKES_URL ?? "https://api.tfl.gov.uk/BikePoint";
const transitUrl = () =>
  process.env.TFL_TRANSIT_URL ??
  "https://api.tfl.gov.uk/Line/Mode/tube,overground,dlr,elizabeth-line,bus/Status";
const lineDisruptionsUrl = () =>
  process.env.TFL_LINE_DISRUPTIONS_URL ??
  "https://api.tfl.gov.uk/Line/Mode/tube,overground,dlr,elizabeth-line/Disruption";
const stationDisruptionsUrl = () =>
  process.env.TFL_STATION_DISRUPTIONS_URL ??
  "https://api.tfl.gov.uk/StopPoint/Mode/tube,overground,dlr,elizabeth-line/Disruption";
const carParksUrl = () =>
  process.env.TFL_CARPARKS_URL ?? "https://api.tfl.gov.uk/Place/Type/CarPark";
const carParkOccupancyUrl = () =>
  process.env.TFL_CARPARK_OCCUPANCY_URL ?? "https://api.tfl.gov.uk/Occupancy/CarPark";
const chargeLocationsUrl = () =>
  process.env.CHARGE_LOCATIONS_URL ??
  "https://api.qwello.eu/springspinne/v1/locations_groups?format=PUBLIC_DATA_FORMAT_FULL&country=gbr";
const roadStatusUrl = () =>
  process.env.TFL_ROAD_STATUS_URL ?? "https://api.tfl.gov.uk/Road/all/Status";

interface TfLPlace {
  id?: string;
  commonName?: string;
  lat?: number;
  lon?: number;
  additionalProperties?: { key?: string; value?: string }[];
}

interface TfLCarParkOccupancy {
  id?: string;
  bays?: { bayType?: string; bayCount?: number; free?: number; occupied?: number }[];
}

export interface CarParkEvent {
  car_park_id: string;
  name: string;
  lat: number | null;
  lon: number | null;
  spaces: number | null;
  disabled_bays: number | null;
  open: boolean;
  free: number | null;
  occupied: number | null;
  occupancy_known: boolean;
  ingested_at: string;
}

interface QwelloFeed {
  groupsFull?: {
    uuid?: string;
    latitude?: number;
    longitude?: number;
    address?: { city?: string; street?: string };
    locations?: { name?: string; evses?: { status?: string; updateAt?: string }[] }[];
  }[];
}

export interface ChargePointEvent {
  charge_id: string;
  name: string;
  borough: string;
  lat: number;
  lon: number;
  status: string;
  busy_evses: number;
  total_evses: number;
  updated_at: string | null;
  ingested_at: string;
}

function placeProp(place: TfLPlace, key: string): string | undefined {
  return place.additionalProperties?.find((row) => row.key === key)?.value;
}

function bayTotal(occupancy: TfLCarParkOccupancy | undefined, field: "free" | "occupied"): number | null {
  if (!occupancy?.bays?.length) return null;
  let total = 0;
  let seen = false;
  for (const bay of occupancy.bays) {
    const value = bay[field];
    if (typeof value === "number" && Number.isFinite(value)) {
      total += value;
      seen = true;
    }
  }
  return seen ? total : null;
}

/** Station car parks. Live bay counts join when the occupancy feed answers. */
export function transformCarParks(
  places: TfLPlace[],
  occupancy: TfLCarParkOccupancy[] = [],
  ingestedAt: Date = new Date(),
): CarParkEvent[] {
  const byId = new Map(occupancy.filter((row) => row.id).map((row) => [row.id!, row]));
  return places
    .filter((place) => place.id)
    .map((place) => {
      const live = byId.get(place.id!);
      const spaces = Number(placeProp(place, "NumberOfSpaces"));
      const disabled = Number(placeProp(place, "NumberOfDisabledBays"));
      const free = bayTotal(live, "free");
      const occupied = bayTotal(live, "occupied");
      return {
        car_park_id: place.id!,
        name: place.commonName ?? place.id!,
        lat: typeof place.lat === "number" ? place.lat : null,
        lon: typeof place.lon === "number" ? place.lon : null,
        spaces: Number.isFinite(spaces) ? spaces : null,
        disabled_bays: Number.isFinite(disabled) ? disabled : null,
        open: (placeProp(place, "Open") ?? "True").toLowerCase() === "true",
        free,
        occupied,
        occupancy_known: free !== null || occupied !== null,
        ingested_at: ingestedAt.toISOString(),
      };
    });
}

const LONDON = { south: 51.28, north: 51.7, west: -0.52, east: 0.34 };

function chargeStatus(raw: string | undefined): "AVAILABLE" | "IN_USE" | "BLOCKED" {
  const status = (raw ?? "").toUpperCase();
  if (status.includes("BLOCKED") || status.includes("UNAVAILABLE") || status.includes("FAULTED")) return "BLOCKED";
  if (status.includes("CHARGING") || status.includes("OCCUPIED") || status.includes("RESERVED")) return "IN_USE";
  return "AVAILABLE";
}

/** One Qwello location group. Busy means charging, occupied, or blocked. */
export function transformChargePoints(
  raw: QwelloFeed,
  ingestedAt: Date = new Date(),
): ChargePointEvent[] {
  const out: ChargePointEvent[] = [];
  for (const group of raw.groupsFull ?? []) {
    const lat = Number(group.latitude);
    const lon = Number(group.longitude);
    if (!group.uuid || !Number.isFinite(lat) || !Number.isFinite(lon)) continue;
    if (lat < LONDON.south || lat > LONDON.north || lon < LONDON.west || lon > LONDON.east) continue;
    const evses = (group.locations ?? []).flatMap((location) => location.evses ?? []);
    const states = evses.map((evse) => chargeStatus(evse.status));
    const blocked = states.filter((status) => status === "BLOCKED").length;
    const busy = states.filter((status) => status !== "AVAILABLE").length;
    const updated = evses.map((evse) => evse.updateAt).filter(Boolean).sort().at(-1) ?? null;
    const name = group.locations?.[0]?.name || group.address?.street || group.uuid;
    out.push({
      charge_id: group.uuid,
      name,
      borough: group.address?.city ?? "",
      lat,
      lon,
      status: blocked > 0 ? "BLOCKED" : busy > 0 ? "IN_USE" : "AVAILABLE",
      busy_evses: busy,
      total_evses: evses.length,
      updated_at: updated,
      ingested_at: ingestedAt.toISOString(),
    });
  }
  return out;
}

export interface TfLLineDisruption {
  category?: string;
  type?: string;
  description?: string;
  affectedRoutes?: { id?: string; name?: string }[];
}

export interface TfLStationDisruption {
  atcoCode?: string;
  stationAtcoCode?: string;
  commonName?: string;
  description?: string;
  type?: string;
  mode?: string;
  fromDate?: string;
  toDate?: string;
}

export interface LineDisruptionEvent {
  disruption_id: string;
  category: string;
  description: string;
  lines: string;
  active: boolean;
  ingested_at: string;
}

export interface StationDisruptionEvent {
  disruption_id: string;
  station: string;
  kind: string;
  mode: string;
  description: string;
  from_ts: string | null;
  to_ts: string | null;
  active: boolean;
  ingested_at: string;
}

function shortId(prefix: string, text: string): string {
  let hash = 2166136261;
  for (let i = 0; i < text.length; i += 1) {
    hash ^= text.charCodeAt(i);
    hash = Math.imul(hash, 16777619);
  }
  return `${prefix}-${(hash >>> 0).toString(16)}`;
}

function lineNamesIn(description: string): string[] {
  const prefix = description.match(/^(.{2,40}?)\s+Line:/i);
  if (prefix) {
    const name = prefix[1].trim();
    return [name === "Hammersmith and City" ? "Hammersmith & City" : name];
  }
  if (/Paddington and Abbey Wood|Elizabeth line/i.test(description)) return ["Elizabeth line"];
  return [];
}

/** Line notices. TfL repeats the same description once per affected row. */
export function transformLineDisruptions(
  raw: TfLLineDisruption[],
  ingestedAt: Date = new Date(),
): LineDisruptionEvent[] {
  const seen = new Set<string>();
  const out: LineDisruptionEvent[] = [];
  for (const row of raw) {
    const description = (row.description ?? "").trim();
    if (!description) continue;
    const category = row.category ?? "Unknown";
    const key = `${category}|${description}`;
    if (seen.has(key)) continue;
    seen.add(key);
    const named = [...new Set((row.affectedRoutes ?? []).map((r) => r.name || r.id).filter(Boolean))];
    const lines = (named.length > 0 ? named : lineNamesIn(description)).join(", ");
    out.push({
      disruption_id: shortId("line", key),
      category,
      description: description.slice(0, 280),
      lines,
      active: true,
      ingested_at: ingestedAt.toISOString(),
    });
  }
  return out;
}

/** Station closures and interchange messages. Duplicate stop rows collapse. */
export function transformStationDisruptions(
  raw: TfLStationDisruption[],
  ingestedAt: Date = new Date(),
): StationDisruptionEvent[] {
  const grouped = new Map<string, StationDisruptionEvent>();
  for (const row of raw) {
    const description = (row.description ?? "").trim();
    const station = (row.commonName ?? row.stationAtcoCode ?? row.atcoCode ?? "").trim();
    if (!description || !station) continue;
    const kind = row.type ?? "Information";
    const key = `${kind}|${description}`;
    const existing = grouped.get(key);
    if (existing) {
      if (!existing.station.split(", ").includes(station)) {
        existing.station = `${existing.station}, ${station}`;
      }
      continue;
    }
    grouped.set(key, {
      disruption_id: shortId("stop", key),
      station,
      kind,
      mode: row.mode ?? "",
      description: description.slice(0, 280),
      from_ts: row.fromDate ?? null,
      to_ts: row.toDate ?? null,
      active: true,
      ingested_at: ingestedAt.toISOString(),
    });
  }
  return [...grouped.values()];
}

/** Registered-tier auth: append app_id/app_key when env vars are set. The
 *  keyless anonymous tier works but is rate-throttled; registration at
 *  api-portal.tfl.gov.uk lifts the cap and unlocks the richer feeds. */
export function tflAuthParams(): string {
  const params = new URLSearchParams();
  const appId = process.env.TFL_APP_ID?.trim();
  const appKey = process.env.TFL_APP_KEY?.trim();
  if (appId) params.set("app_id", appId);
  if (appKey) params.set("app_key", appKey);
  const q = params.toString();
  return q ? `?${q}` : "";
}

async function fetchJson<T>(url: string): Promise<T> {
  const response = await fetch(url, {
    headers: { Accept: "application/json" },
    signal: AbortSignal.timeout(30_000),
  });
  if (!response.ok) {
    const safeUrl = url.replace(/([?&]app_(?:id|key)=)[^&]*/g, "$1redacted");
    throw new Error(`${safeUrl} returned HTTP ${response.status}`);
  }
  return (await response.json()) as T;
}

/** One fusion poll: fetch all three domains and produce them. Never throws —
 *  a single feed failing must not stop the others (the correlation agent
 *  degrades gracefully on missing domains). */
export async function pollFusion(
  produce: (records: { topic: string; key: string; value: unknown }[]) => Promise<void>,
  feeds: { lineDisruptionsOk: boolean; stationDisruptionsOk: boolean } = { lineDisruptionsOk: false, stationDisruptionsOk: false },
): Promise<void> {
  const [disruptions, weather, air, bikes, transit, lineDisruptions, stationDisruptions, carParks, carParkOccupancy, chargePoints, roadStatus] = await Promise.allSettled([
    fetchJson<TfLDisruption[]>(disruptionsUrl() + tflAuthParams()),
    fetchJson<Parameters<typeof transformWeather>[0]>(weatherUrl()),
    fetchJson<TfLAirForecast>(airUrl()),
    fetchJson<TfLBikePoint[]>(bikesUrl() + tflAuthParams()),
    fetchJson<TfLLineStatus[]>(transitUrl() + tflAuthParams()),
    fetchJson<TfLLineDisruption[]>(lineDisruptionsUrl() + tflAuthParams()),
    fetchJson<TfLStationDisruption[]>(stationDisruptionsUrl() + tflAuthParams()),
    fetchJson<TfLPlace[]>(carParksUrl() + tflAuthParams()),
    fetchJson<TfLCarParkOccupancy[]>(carParkOccupancyUrl() + tflAuthParams()),
    fetchJson<QwelloFeed>(chargeLocationsUrl()),
    fetchJson<TfLRoadCorridor[]>(roadStatusUrl() + tflAuthParams()),
  ]);

  const records: { topic: string; key: string; value: unknown }[] = [];
  if (disruptions.status === "fulfilled") {
    const events = transformDisruptions(disruptions.value);
    records.push(...events.map((e) => ({ topic: "city.disruptions", key: e.disruption_id, value: e })));
  } else {
    console.error(`[fusion] disruptions fetch failed: ${disruptions.reason}`);
  }
  if (weather.status === "fulfilled") {
    records.push({ topic: "city.weather", key: "london", value: transformWeather(weather.value) });
  } else {
    console.error(`[fusion] weather fetch failed: ${weather.reason}`);
  }
  if (air.status === "fulfilled") {
    records.push({ topic: "city.air", key: "london", value: transformAir(air.value) });
  } else {
    console.error(`[fusion] air fetch failed: ${air.reason}`);
  }
  // Array feeds: a malformed (non-array) response counts as a failed feed,
  // not a crash — the whole point of per-domain fault isolation.
  if (bikes.status === "fulfilled" && Array.isArray(bikes.value)) {
    const events = transformBikeDocks(bikes.value);
    records.push(...events.map((e) => ({ topic: "city.bikes", key: e.dock_id, value: e })));
  } else if (bikes.status === "rejected") {
    console.error(`[fusion] bikes fetch failed: ${bikes.reason}`);
  } else {
    console.error("[fusion] bikes feed malformed (non-array response)");
  }
  if (transit.status === "fulfilled" && Array.isArray(transit.value)) {
    const events = transformTransitLines(transit.value);
    records.push(...events.map((e) => ({ topic: "city.transit", key: e.line_id, value: e })));
  } else if (transit.status === "rejected") {
    console.error(`[fusion] transit fetch failed: ${transit.reason}`);
  } else {
    console.error("[fusion] transit feed malformed (non-array response)");
  }
  if (lineDisruptions.status === "fulfilled" && Array.isArray(lineDisruptions.value)) {
    const events = transformLineDisruptions(lineDisruptions.value);
    records.push(...events.map((e) => ({ topic: "city.line-disruptions", key: e.disruption_id, value: e })));
  } else if (lineDisruptions.status === "rejected") {
    console.error(`[fusion] line disruptions fetch failed: ${lineDisruptions.reason}`);
  } else {
    console.error("[fusion] line disruptions feed malformed (non-array response)");
  }
  if (stationDisruptions.status === "fulfilled" && Array.isArray(stationDisruptions.value)) {
    const events = transformStationDisruptions(stationDisruptions.value);
    records.push(...events.map((e) => ({ topic: "city.station-disruptions", key: e.disruption_id, value: e })));
  } else if (stationDisruptions.status === "rejected") {
    console.error(`[fusion] station disruptions fetch failed: ${stationDisruptions.reason}`);
  } else {
    console.error("[fusion] station disruptions feed malformed (non-array response)");
  }
  if (carParks.status === "fulfilled" && Array.isArray(carParks.value)) {
    const occupancy = carParkOccupancy.status === "fulfilled" && Array.isArray(carParkOccupancy.value)
      ? carParkOccupancy.value
      : [];
    if (carParkOccupancy.status === "rejected") {
      console.error(`[fusion] car park occupancy fetch failed: ${carParkOccupancy.reason}`);
    }
    const events = transformCarParks(carParks.value, occupancy);
    records.push(...events.map((e) => ({ topic: "city.car-parks", key: e.car_park_id, value: e })));
  } else if (carParks.status === "rejected") {
    console.error(`[fusion] car parks fetch failed: ${carParks.reason}`);
  } else {
    console.error("[fusion] car parks feed malformed (non-array response)");
  }
  if (chargePoints.status === "fulfilled" && Array.isArray(chargePoints.value.groupsFull)) {
    const events = transformChargePoints(chargePoints.value);
    records.push(...events.map((e) => ({ topic: "city.charge-points", key: e.charge_id, value: e })));
  } else if (chargePoints.status === "rejected") {
    console.error(`[fusion] charge points fetch failed: ${chargePoints.reason}`);
  } else {
    console.error("[fusion] charge points feed malformed (missing groupsFull)");
  }
  if (roadStatus.status === "fulfilled" && Array.isArray(roadStatus.value)) {
    const events = transformRoadStatus(roadStatus.value);
    records.push(...events.map((e) => ({ topic: "city.road-status", key: e.road_id, value: e })));
  } else if (roadStatus.status === "rejected") {
    console.error(`[fusion] road status fetch failed: ${roadStatus.reason}`);
  } else {
    console.error("[fusion] road status feed malformed (non-array response)");
  }
  feeds.lineDisruptionsOk = lineDisruptions.status === "fulfilled" && Array.isArray(lineDisruptions.value);
  feeds.stationDisruptionsOk = stationDisruptions.status === "fulfilled" && Array.isArray(stationDisruptions.value);
  await produce(records);
}

// ---------------------------------------------------------------------------
// Live bus arrivals (pseudo-GPS): central interchange stops
//
// TfL's raw iBus vehicle-positions feed needs API registration; the public
// arrivals API is keyless and stable. We track a fixed set of central London
// interchange stops (one small request each) and emit one record per vehicle:
// stop coordinates + bearing + arrival countdown. Not true GPS — the dot sits
// at the stop the bus is approaching — but it is live and cheap.
// ---------------------------------------------------------------------------

interface TfLBusArrival {
  vehicleId?: string;
  naptanId?: string;
  stationName?: string;
  lineId?: string;
  destinationName?: string;
  timeToStation?: number;
  bearing?: string;
}

export interface BusGpsEvent {
  vehicle_id: string;
  line_id: string;
  destination: string;
  stop_id: string;
  stop_name: string;
  lat: number;
  lon: number;
  bearing: number | null;
  time_to_station_s: number | null;
  source: "arrivals";
  timestamp: string;
}

/** Drop GPS fixes the console already treats as stale. BODS republishes
 *  vehicles whose RecordedAtTime is older than this, and rewriting those
 *  rows would undo Fluss retain deletes. The window comes from Ossie
 *  gps_ttl_ms when the model file is mounted. */
function loadGpsFreshMs(): number {
  const env = (process.env.GPS_TTL_MS ?? "").trim();
  if (env) return Number(env);
  const candidates = [
    (process.env.OSSIE_MODEL_PATH ?? "").trim(),
    "/semantics/city-semantics.ossie.yaml",
  ].filter(Boolean);
  for (const modelPath of candidates) {
    try {
      const text = readFileSync(modelPath, "utf8");
      const match = text.match(/gps_ttl_ms:\s*([0-9.]+)/);
      if (match) return Number(match[1]);
    } catch {
      /* fall through to the governed default */
    }
  }
  return 3 * 60_000;
}

export const GPS_FRESH_MS = loadGpsFreshMs();

export function gpsFixFresh(timestamp: string | undefined, now = Date.now()): boolean {
  const ts = Date.parse(timestamp ?? "");
  return Number.isFinite(ts) && now - ts <= GPS_FRESH_MS;
}

export function keepFreshGps<T extends { timestamp: string }>(rows: T[], now = Date.now()): T[] {
  return rows.filter((row) => gpsFixFresh(row.timestamp, now));
}

/** Curated central-London interchange stops (ids verified against the API). */
export const BUS_STOPS: { id: string; name: string; lat: number; lon: number }[] = [
  { id: "490000254Z", name: "Waterloo Station", lat: 51.50365, lon: -0.11543 },
  { id: "490000129D", name: "King's Cross Station", lat: 51.53045, lon: -0.12328 },
  { id: "490G000691", name: "Oxford Circus Station / Gt Titchfield St", lat: 51.51547, lon: -0.13992 },
  { id: "490000138E", name: "Liverpool Street Station", lat: 51.51801, lon: -0.0801 },
  { id: "490000248G", name: "Victoria Station", lat: 51.49653, lon: -0.1435 },
  { id: "490000235C", name: "Tottenham Court Road Station", lat: 51.51769, lon: -0.13155 },
  { id: "490G00002446", name: "Cannon St Stn / Bank Station", lat: 51.51135, lon: -0.08918 },
  { id: "490000139R", name: "London Bridge Station", lat: 51.50598, lon: -0.08703 },
];

const arrivalsUrl = (stopId: string) =>
  `https://api.tfl.gov.uk/StopPoint/${stopId}/Arrivals`;

export async function fetchBusArrivals(): Promise<TfLBusArrival[]> {
  const settled = await Promise.allSettled(
    BUS_STOPS.map((s) => fetchJson<TfLBusArrival[]>(arrivalsUrl(s.id) + tflAuthParams())),
  );
  return settled.flatMap((r) =>
    r.status === "fulfilled" && Array.isArray(r.value) ? r.value : [],
  );
}

export function transformBusGps(
  raw: TfLBusArrival[],
  ingestedAt: Date = new Date(),
): BusGpsEvent[] {
  const stopById = new Map(BUS_STOPS.map((s) => [s.id, s]));
  const byVehicle = new Map<string, BusGpsEvent>();
  for (const p of raw) {
    if (!p.vehicleId) continue;
    const stop = stopById.get(p.naptanId ?? "");
    if (!stop) continue;
    const tts = typeof p.timeToStation === "number" ? p.timeToStation : null;
    const existing = byVehicle.get(p.vehicleId);
    // A vehicle can appear at several stops (current + upcoming); keep the
    // soonest arrival so the dot tracks the stop it is actually reaching.
    if (
      existing &&
      existing.time_to_station_s !== null &&
      tts !== null &&
      existing.time_to_station_s <= tts
    ) {
      continue;
    }
    const bearing =
      p.bearing && /^\d+$/.test(p.bearing) ? Number(p.bearing) : null;
    byVehicle.set(p.vehicleId, {
      vehicle_id: p.vehicleId,
      line_id: p.lineId ?? "",
      destination: p.destinationName ?? "",
      stop_id: stop.id,
      stop_name: p.stationName ?? stop.name,
      lat: stop.lat,
      lon: stop.lon,
      bearing,
      time_to_station_s: tts,
      source: "arrivals",
      timestamp: ingestedAt.toISOString(),
    });
  }
  return [...byVehicle.values()];
}

/** Copy the soonest TfL countdown onto a GPS vehicle with the same id.
 *  Position stays the GPS fix. Vehicles with no arrival keep a null countdown. */
export function joinBusArrivals<T extends {
  vehicle_id: string;
  stop_id: string | null;
  stop_name: string | null;
  time_to_station_s: number | null;
}>(vehicles: T[], arrivals: BusGpsEvent[]): T[] {
  const byVehicle = new Map(arrivals.map((row) => [row.vehicle_id.trim().toUpperCase(), row]));
  return vehicles.map((vehicle) => {
    const hit = byVehicle.get(vehicle.vehicle_id.trim().toUpperCase());
    if (!hit) return vehicle;
    return {
      ...vehicle,
      stop_id: hit.stop_id,
      stop_name: hit.stop_name,
      time_to_station_s: hit.time_to_station_s,
    };
  });
}

/** One bus-GPS poll: fetch arrivals for the curated stops and produce one
 *  record per tracked vehicle to `city.bus-gps`. Never throws. */
export async function pollBusGps(
  produce: (records: { topic: string; key: string; value: unknown }[]) => Promise<void>,
): Promise<void> {
  try {
    const arrivals = await fetchBusArrivals();
    const events = keepFreshGps(transformBusGps(arrivals));
    if (events.length > 0) {
      await produce(
        events.map((e) => ({ topic: "city.bus-gps", key: e.vehicle_id, value: e })),
      );
    }
  } catch (error) {
    console.error(`[bus-gps] poll failed: ${String(error)}`);
  }
}

// ---------------------------------------------------------------------------
// Rail: line geometry (static) + live train arrivals (pseudo-GPS)
//
// Geometry comes from /Line/{id}/Route/Sequence/outbound (keyless, ~50 KB per
// line, fetched rarely). Train "positions" reuse the bus cheat: arrivals for
// 5 curated interchange stations, one dot per train at the station it is
// approaching, with platform and currentLocation from the feed.
// ---------------------------------------------------------------------------

export interface RailLineDef {
  id: string;
  name: string;
  color: string;
}

/** TfL line palette; overground sub-lines use their 2024 named-service hues. */
export const RAIL_LINES: RailLineDef[] = [
  { id: "bakerloo", name: "Bakerloo", color: "#B36305" },
  { id: "central", name: "Central", color: "#E32017" },
  { id: "circle", name: "Circle", color: "#FFD300" },
  { id: "district", name: "District", color: "#00782A" },
  { id: "hammersmith-city", name: "Hammersmith & City", color: "#F3A9BB" },
  { id: "jubilee", name: "Jubilee", color: "#A0A5A9" },
  { id: "metropolitan", name: "Metropolitan", color: "#9B0056" },
  { id: "northern", name: "Northern", color: "#000000" },
  { id: "piccadilly", name: "Piccadilly", color: "#003688" },
  { id: "victoria", name: "Victoria", color: "#0098D4" },
  { id: "waterloo-city", name: "Waterloo & City", color: "#95CDBA" },
  { id: "elizabeth", name: "Elizabeth line", color: "#6950A1" },
  { id: "dlr", name: "DLR", color: "#00AFAD" },
  { id: "mildmay", name: "Overground · Mildmay", color: "#6BC4B7" },
  { id: "windrush", name: "Overground · Windrush", color: "#84CAE5" },
  { id: "liberty", name: "Overground · Liberty", color: "#1C3F94" },
  { id: "lioness", name: "Overground · Lioness", color: "#E8A33D" },
  { id: "suffragette", name: "Overground · Suffragette", color: "#66C010" },
  { id: "weaver", name: "Overground · Weaver", color: "#EF4F23" },
];

export interface RailLineEvent {
  line_id: string;
  line_name: string;
  color: string;
  /** Independent polylines in [lon, lat] pairs. */
  paths: number[][][];
  timestamp: string;
}

/** Curated rail interchange stations (ids verified against the API). */
export const RAIL_STATIONS: { id: string; name: string; lat: number; lon: number }[] = [
  { id: "940GZZLUKSX", name: "King's Cross St Pancras", lat: 51.531683, lon: -0.123538 },
  { id: "940GZZLUBNK", name: "Bank", lat: 51.513395, lon: -0.089095 },
  { id: "940GZZLUWLO", name: "Waterloo", lat: 51.503299, lon: -0.11478 },
  { id: "940GZZLUOXC", name: "Oxford Circus", lat: 51.515224, lon: -0.141903 },
  { id: "940GZZLULNB", name: "London Bridge", lat: 51.505721, lon: -0.088873 },
];

interface TfLRailArrival extends TfLBusArrival {
  platformName?: string;
  currentLocation?: string;
}

export interface TrainGpsEvent {
  train_id: string;
  line_id: string;
  destination: string;
  station_id: string;
  station_name: string;
  lat: number;
  lon: number;
  platform: string | null;
  current_location: string | null;
  time_to_station_s: number | null;
  timestamp: string;
}

/** Collect [lon, lat] points in order from the arbitrarily nested
 *  lineString JSON (branches concatenate along the main path). */
function collectPoints(node: unknown, out: number[][]): void {
  if (!Array.isArray(node)) return;
  if (typeof node[0] === "number" && typeof node[1] === "number") {
    out.push([node[0], node[1]]);
    return;
  }
  for (const child of node) collectPoints(child, out);
}

async function fetchRailLine(def: RailLineDef): Promise<RailLineEvent> {
  const raw = await fetchJson<{ lineStrings?: string[] }>(
    `https://api.tfl.gov.uk/Line/${def.id}/Route/Sequence/outbound${tflAuthParams()}`,
  );
  const paths: number[][][] = [];
  for (const s of raw.lineStrings ?? []) {
    // lineStrings entries are JSON-encoded strings, not arrays.
    let parsed: unknown;
    try {
      parsed = JSON.parse(s);
    } catch {
      continue;
    }
    const points: number[][] = [];
    collectPoints(parsed, points);
    if (points.length > 1) paths.push(points);
  }
  return {
    line_id: def.id,
    line_name: def.name,
    color: def.color,
    paths,
    timestamp: new Date().toISOString(),
  };
}

/** One geometry sweep: fetch every rail line once. Never throws — lines that
 *  fail simply stay absent until the next sweep. */
export async function pollRailGeometry(
  produce: (records: { topic: string; key: string; value: unknown }[]) => Promise<void>,
): Promise<number> {
  const settled = await Promise.allSettled(RAIL_LINES.map(fetchRailLine));
  const events = settled
    .filter((r): r is PromiseFulfilledResult<RailLineEvent> => r.status === "fulfilled")
    .map((r) => r.value)
    .filter((e) => e.paths.length > 0);
  if (events.length > 0) {
    await produce(
      events.map((e) => ({ topic: "city.transit-geometry", key: e.line_id, value: e })),
    );
  }
  const failed = RAIL_LINES.length - events.length;
  if (failed > 0) console.error(`[rail-geometry] ${failed} lines failed this sweep`);
  return events.length;
}

async function fetchRailArrivals(): Promise<TfLRailArrival[]> {
  const settled = await Promise.allSettled(
    RAIL_STATIONS.map((s) => fetchJson<TfLRailArrival[]>(`https://api.tfl.gov.uk/StopPoint/${s.id}/Arrivals${tflAuthParams()}`)),
  );
  return settled.flatMap((r) =>
    r.status === "fulfilled" && Array.isArray(r.value) ? r.value : [],
  );
}

export function transformTrainGps(
  raw: TfLRailArrival[],
  ingestedAt: Date = new Date(),
): TrainGpsEvent[] {
  const stationById = new Map(RAIL_STATIONS.map((s) => [s.id, s]));
  const byTrain = new Map<string, TrainGpsEvent>();
  for (const p of raw) {
    if (!p.vehicleId || !p.lineId) continue;
    const station = stationById.get(p.naptanId ?? "");
    if (!station) continue;
    const tts = typeof p.timeToStation === "number" ? p.timeToStation : null;
    const trainId = `${p.lineId}-${p.vehicleId}`;
    const existing = byTrain.get(trainId);
    if (
      existing &&
      existing.time_to_station_s !== null &&
      tts !== null &&
      existing.time_to_station_s <= tts
    ) {
      continue;
    }
    byTrain.set(trainId, {
      train_id: trainId,
      line_id: p.lineId,
      destination: p.destinationName ?? "",
      station_id: station.id,
      station_name: p.stationName ?? station.name,
      lat: station.lat,
      lon: station.lon,
      platform: p.platformName ?? null,
      current_location: p.currentLocation ?? null,
      time_to_station_s: tts,
      timestamp: ingestedAt.toISOString(),
    });
  }
  return [...byTrain.values()];
}

/** One train-GPS poll: fetch arrivals for the curated stations and produce
 *  one record per train to `city.train-gps`. Never throws. */
export async function pollTrains(
  produce: (records: { topic: string; key: string; value: unknown }[]) => Promise<void>,
): Promise<void> {
  try {
    const arrivals = await fetchRailArrivals();
    const events = transformTrainGps(arrivals);
    if (events.length > 0) {
      await produce(
        events.map((e) => ({ topic: "city.train-gps", key: e.train_id, value: e })),
      );
    }
  } catch (error) {
    console.error(`[train-gps] poll failed: ${String(error)}`);
  }
}
