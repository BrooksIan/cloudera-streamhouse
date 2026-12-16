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
  const [disruptions, weather, air] = await Promise.allSettled([
    fetchJson<TfLDisruption[]>(disruptionsUrl()),
    fetchJson<Parameters<typeof transformWeather>[0]>(weatherUrl()),
    fetchJson<TfLAirForecast>(airUrl()),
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
  await produce(records);
}
