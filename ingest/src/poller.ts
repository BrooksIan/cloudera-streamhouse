/**
 * Streamhouse ingest: poll the TfL JamCam API on an interval and produce
 * observation + fleet-health events to Kafka.
 *
 * This stands in for the NiFi flow of the reference architecture for the
 * local Phase 1 stack; the event schema is the same one NiFi will emit.
 */

import { Kafka, type Producer } from "kafkajs";
import { transformPlaces, type TfLPlace } from "./transform.js";
import { fetchBusArrivals, joinBusArrivals, keepFreshGps, pollBusGps, pollFusion, pollRailGeometry, pollTrains, tflAuthParams, tombstonesFor, transformBusGps } from "./fusion.js";
import { fetchBodsVehicles } from "./bods.js";
import { startEmergencyFeed } from "./emergency.js";

const BROKERS = (process.env.KAFKA_BROKERS ?? "localhost:9092").split(",");
const OBSERVATIONS_TOPIC = "jamcam.observations";
const HEALTH_TOPIC = "jamcam.health";
const POLL_INTERVAL_MS = Number(process.env.POLL_INTERVAL_MS ?? 60_000);
const FUSION_INTERVAL_MS = Number(process.env.FUSION_INTERVAL_MS ?? 300_000);
// Bus arrivals move on second scales; the pseudo-GPS tick is deliberately
// much faster than the other fusion feeds (8 small API calls per tick).
const BUS_GPS_INTERVAL_MS = Number(process.env.BUS_GPS_INTERVAL_MS ?? 30_000);
const API_URL =
  process.env.TFL_JAMCAM_URL ?? "https://api.tfl.gov.uk/Place/Type/JamCam";

export async function fetchPlaces(url = API_URL): Promise<TfLPlace[]> {
  const response = await fetch(url + tflAuthParams(), {
    headers: { Accept: "application/json" },
    signal: AbortSignal.timeout(30_000),
  });
  if (!response.ok) {
    throw new Error(`TfL API returned HTTP ${response.status}`);
  }
  return (await response.json()) as TfLPlace[];
}

/**
 * The JamCam API's `modified` stamp is sticky: it only changes when a camera's
 * availability changes, not when a new frame is captured. The true capture
 * time is the image object's Last-Modified in TfL's S3 bucket, so every
 * observation is enriched with a HEAD probe (fallback: the API stamp).
 */
export async function fetchLastModified(url: string): Promise<string | null> {
  try {
    const response = await fetch(url, {
      method: "HEAD",
      signal: AbortSignal.timeout(10_000),
    });
    const lastModified = response.headers.get("last-modified");
    if (!lastModified) return null;
    const parsed = new Date(lastModified);
    return Number.isNaN(parsed.getTime()) ? null : parsed.toISOString();
  } catch {
    return null;
  }
}

export async function enrichCaptureTimestamps(
  observations: { image_url: string | null; capture_ts: string | null }[],
  head: (url: string) => Promise<string | null> = fetchLastModified,
  concurrency = 30,
): Promise<void> {
  let cursor = 0;
  const worker = async () => {
    while (cursor < observations.length) {
      const observation = observations[cursor++];
      if (!observation.image_url) continue;
      const captureTs = await head(observation.image_url);
      if (captureTs) observation.capture_ts = captureTs;
    }
  };
  await Promise.all(
    Array.from({ length: Math.min(concurrency, observations.length) }, worker),
  );
}

/**
 * City-fusion poll: refresh the multi-domain context feeds and tombstone
 * disruptions that disappeared since the previous poll (they ended, not
 * vanished — the current-state sinks need the explicit inactive record).
 */
function inactiveTombstones(
  topic: string,
  seen: Set<string>,
  current: Set<string>,
): { topic: string; key: string; value: unknown }[] {
  const gone = [...seen].filter((id) => !current.has(id));
  seen.clear();
  for (const id of current) seen.add(id);
  return gone.map((id) => ({
    topic,
    key: id,
    value: { disruption_id: id, active: false },
  }));
}

export async function pollFusionOnce(
  producer: Producer,
  seen: Set<string>,
  seenLines: Set<string> = new Set(),
  seenStations: Set<string> = new Set(),
): Promise<void> {
  const feeds = { lineDisruptionsOk: false, stationDisruptionsOk: false };
  await pollFusion(async (records) => {
    const current = new Set(
      records.filter((r) => r.topic === "city.disruptions").map((r) => r.key),
    );
    // Full records, not bare flags: the Flink JSON parser skips records with
    // missing fields, so tombstones must carry the whole schema.
    const tombstones = tombstonesFor(seen, current).map((t) => ({
      topic: "city.disruptions",
      key: t.disruption_id,
      value: t as unknown,
    }));
    seen.clear();
    for (const id of current) seen.add(id);
    const lineCurrent = new Set(
      records.filter((r) => r.topic === "city.line-disruptions").map((r) => r.key),
    );
    const stationCurrent = new Set(
      records.filter((r) => r.topic === "city.station-disruptions").map((r) => r.key),
    );
    // A failed fetch leaves the previous notices. A successful empty feed clears them.
    const lineGone = feeds.lineDisruptionsOk ? inactiveTombstones("city.line-disruptions", seenLines, lineCurrent) : [];
    const stationGone = feeds.stationDisruptionsOk ? inactiveTombstones("city.station-disruptions", seenStations, stationCurrent) : [];

    const byTopic = new Map<string, { key: string; value: unknown }[]>();
    for (const r of [...records, ...tombstones, ...lineGone, ...stationGone]) {
      const batch = byTopic.get(r.topic) ?? [];
      batch.push({ key: r.key, value: r.value });
      byTopic.set(r.topic, batch);
    }
    await Promise.all(
      [...byTopic].map(([topic, batch]) => produceBatch(producer, topic, batch)),
    );
    console.log(`[fusion] produced domains: ${[...byTopic.keys()].join(", ")}; disruptions tracked: ${seen.size}`);
  }, feeds);
}

async function produceBatch(
  producer: Producer,
  topic: string,
  records: { key: string; value: unknown }[],
): Promise<void> {
  if (records.length === 0) return;
  // Charge-point polls are thousands of records. One send of the whole
  // batch exceeds the broker message limit, so produce in chunks.
  const chunkSize = 250;
  for (let i = 0; i < records.length; i += chunkSize) {
    const chunk = records.slice(i, i + chunkSize);
    await producer.send({
      topic,
      messages: chunk.map((r) => ({
        key: r.key,
        value: JSON.stringify(r.value),
      })),
    });
  }
}

export async function pollOnce(producer: Producer): Promise<{
  ingested: number;
  available: number;
}> {
  const places = await fetchPlaces();
  const { observations, health } = transformPlaces(places);
  await enrichCaptureTimestamps(observations);
  await produceBatch(
    producer,
    OBSERVATIONS_TOPIC,
    observations.map((o) => ({ key: o.camera_id, value: o })),
  );
  await produceBatch(producer, HEALTH_TOPIC, [
    { key: "fleet", value: health },
  ]);
  console.log(
    `[poll] ingested=${health.total} available=${health.available} unavailable=${health.unavailable}`,
  );
  return { ingested: health.total, available: health.available };
}

export async function runLoop(): Promise<void> {
  const kafka = new Kafka({ clientId: "jamcam-ingest", brokers: BROKERS });
  const producer = kafka.producer();
  await producer.connect();
  console.log(`[ingest] connected to ${BROKERS.join(",")}; polling every ${POLL_INTERVAL_MS}ms`);

  let stopped = false;
  const tick = async () => {
    try {
      await pollOnce(producer);
    } catch (error) {
      // Transient TfL API hiccups are expected; log and keep the stream alive.
      console.error(`[poll] failed, will retry: ${String(error)}`);
    }
  };

  void tick();
  const timer = setInterval(tick, POLL_INTERVAL_MS);

  // Multi-domain context feeds run on their own cadence; a disruption
  // snapshot refresh every FUSION_INTERVAL_MS is plenty.
  const seenDisruptions = new Set<string>();
  const seenLineDisruptions = new Set<string>();
  const seenStationDisruptions = new Set<string>();
  const fusionTick = async () => {
    try {
      await pollFusionOnce(producer, seenDisruptions, seenLineDisruptions, seenStationDisruptions);
    } catch (error) {
      console.error(`[fusion] failed, will retry: ${String(error)}`);
    }
  };
  void fusionTick();
  const fusionTimer = setInterval(fusionTick, FUSION_INTERVAL_MS);

  // Bus positions: real GPS via BODS SIRI-VM when a key is configured,
  // otherwise the keyless arrivals-derived pseudo-GPS for curated stops.
  const produceRecords = async (records: { topic: string; key: string; value: unknown }[]) => {
    const byTopic = new Map<string, { key: string; value: unknown }[]>();
    for (const r of records) {
      const batch = byTopic.get(r.topic) ?? [];
      batch.push({ key: r.key, value: r.value });
      byTopic.set(r.topic, batch);
    }
    await Promise.all(
      [...byTopic].map(([topic, batch]) => produceBatch(producer, topic, batch)),
    );
  };
  const bodsTick = async () => {
    try {
      const vehicles = await fetchBodsVehicles();
      if (!vehicles) return;
      const now = new Date().toISOString();
      // GPS stays the position. The countdown is TfL timeToStation at the
      // eight interchange stops, joined back by vehicle id.
      let arrivals: ReturnType<typeof transformBusGps> = [];
      try {
        arrivals = transformBusGps(await fetchBusArrivals());
      } catch (error) {
        console.error(`[bus-gps] arrival join failed: ${String(error).slice(0, 160)}`);
      }
      const joined = keepFreshGps(joinBusArrivals(
        vehicles.map((v) => ({
          vehicle_id: v.vehicle_id,
          line_id: v.line_id,
          destination: v.destination,
          stop_id: null as string | null,
          stop_name: null as string | null,
          lat: v.lat,
          lon: v.lon,
          bearing: v.bearing,
          time_to_station_s: null as number | null,
          source: "bods" as const,
          timestamp: v.recorded_at || now,
        })),
        arrivals,
      ));
      await produceRecords(
        joined.map((v) => ({
          topic: "city.bus-gps",
          key: v.vehicle_id,
          value: v,
        })),
      );
      const withEta = joined.filter((v) => v.time_to_station_s !== null).length;
      console.log(`[bus-gps] produced ${joined.length} vehicles (BODS GPS, ${withEta} with countdown)`);
    } catch (error) {
      console.error(`[bus-gps] BODS poll failed: ${String(error).slice(0, 160)}`);
    }
  };
  const busGpsTick = process.env.BODS_API_KEY?.trim()
    ? bodsTick
    : async () => {
        await pollBusGps(async (records) => {
          await produceRecords(records);
          console.log(`[bus-gps] produced ${records.length} vehicles`);
        });
      };
  void busGpsTick();
  const busGpsTimer = setInterval(busGpsTick, BUS_GPS_INTERVAL_MS);

  // Rail line geometry is static: sweep at startup with retries until the
  // full network is in, then refresh hourly to pick up TfL route changes.
  let railGeometryTimer: NodeJS.Timeout | null = null;
  const railGeometrySweep = async () => {
    const count = await pollRailGeometry(produceRecords);
    console.log(`[rail-geometry] produced ${count}/${19} lines`);
    if (count === 19 && railGeometryTimer) {
      clearInterval(railGeometryTimer);
      railGeometryTimer = setInterval(railGeometrySweep, 3_600_000);
    }
  };
  void railGeometrySweep();
  railGeometryTimer = setInterval(railGeometrySweep, 60_000);

  // Live train arrivals at curated interchanges, same cadence as buses.
  const trainsTick = async () => {
    await pollTrains(produceRecords);
  };
  void trainsTick();
  const trainsTimer = setInterval(trainsTick, BUS_GPS_INTERVAL_MS);

  // Emergency response: simulated fire-appliance fleet + incidents.
  const emergencyTimer = startEmergencyFeed(producer);

  const shutdown = async () => {
    if (stopped) return;
    stopped = true;
    clearInterval(timer);
    clearInterval(fusionTimer);
    clearInterval(busGpsTimer);
    if (railGeometryTimer) clearInterval(railGeometryTimer);
    clearInterval(trainsTimer);
    clearInterval(emergencyTimer);
    await producer.disconnect();
    process.exit(0);
  };
  process.on("SIGINT", shutdown);
  process.on("SIGTERM", shutdown);
}

if (import.meta.url === `file://${process.argv[1]}`) {
  runLoop().catch((error) => {
    console.error(`[ingest] fatal: ${String(error)}`);
    process.exit(1);
  });
}
