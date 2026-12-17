/**
 * Multi-domain fusion ingest: TfL road disruptions, London weather and the
 * city air-quality index, produced to the `city.*` Kafka topics alongside the
 * JamCam observation stream.
 *
 * Field names are the contract with the Flink SQL state job (flink/sql/job.sql)
 * and the agent (agent/agent_job.py) — keep them in sync. Disruption records
 * carry an `active` flag so the current-state sinks learn about removals
 * (upsert semantics); weather and air are single keyed records that replace.
 */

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

interface TfLAirForecast {
  currentForecast?: {
    forecastBand?: string;
    forecastSummary?: string;
  }[];
}

export function transformAir(
  raw: TfLAirForecast,
  updatedAt: Date = new Date(),
): AirEvent {
  const current = raw.currentForecast?.[0] ?? {};
  return {
    location: "london",
    forecast_band: current.forecastBand ?? null,
    forecast_summary: current.forecastSummary ?? null,
    updated_at: updatedAt.toISOString(),
  };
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

async function fetchJson<T>(url: string): Promise<T> {
  const response = await fetch(url, {
    headers: { Accept: "application/json" },
    signal: AbortSignal.timeout(30_000),
  });
  if (!response.ok) throw new Error(`${url} returned HTTP ${response.status}`);
  return (await response.json()) as T;
}

/** One fusion poll: fetch all three domains and produce them. Never throws —
 *  a single feed failing must not stop the others (the correlation agent
 *  degrades gracefully on missing domains). */
export async function pollFusion(produce: (records: { topic: string; key: string; value: unknown }[]) => Promise<void>): Promise<void> {
  const [disruptions, weather, air, bikes, transit] = await Promise.allSettled([
    fetchJson<TfLDisruption[]>(disruptionsUrl()),
    fetchJson<Parameters<typeof transformWeather>[0]>(weatherUrl()),
    fetchJson<TfLAirForecast>(airUrl()),
    fetchJson<TfLBikePoint[]>(bikesUrl()),
    fetchJson<TfLLineStatus[]>(transitUrl()),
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
  timestamp: string;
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

async function fetchBusArrivals(): Promise<TfLBusArrival[]> {
  const settled = await Promise.allSettled(
    BUS_STOPS.map((s) => fetchJson<TfLBusArrival[]>(arrivalsUrl(s.id))),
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
      timestamp: ingestedAt.toISOString(),
    });
  }
  return [...byVehicle.values()];
}

/** One bus-GPS poll: fetch arrivals for the curated stops and produce one
 *  record per tracked vehicle to `city.bus-gps`. Never throws. */
export async function pollBusGps(
  produce: (records: { topic: string; key: string; value: unknown }[]) => Promise<void>,
): Promise<void> {
  try {
    const arrivals = await fetchBusArrivals();
    const events = transformBusGps(arrivals);
    if (events.length > 0) {
      await produce(
        events.map((e) => ({ topic: "city.bus-gps", key: e.vehicle_id, value: e })),
      );
    }
  } catch (error) {
    console.error(`[bus-gps] poll failed: ${String(error)}`);
  }
}
