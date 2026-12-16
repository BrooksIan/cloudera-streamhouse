/**
 * Demo console BFF.
 *
 * Owns everything the UI must not touch directly:
 *  - the Kafka consumer over the Flink-maintained current state (`camera_state`)
 *  - freshness/SLA computation (single source of truth for the SLA strip)
 *  - the TfL image proxy, which enforces attribution (license governance made
 *    visible in the network tab)
 *  - SSE push of state snapshots
 */

import { existsSync, readFileSync } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import express from "express";
import { Kafka } from "kafkajs";
import type { CameraState, CameraView, FleetStats, StateSnapshot } from "@streamhouse/types";

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const PORT = Number(process.env.PORT ?? 8200);
const BROKERS = (process.env.KAFKA_BROKERS ?? "localhost:9092").split(",");
const STATE_TOPIC = "camera_state";
/** Freshness SLA: a camera is "fresh" while its capture is younger than this. */
const FRESHNESS_SLA_MS = Number(process.env.FRESHNESS_SLA_MS ?? 10 * 60_000);
const STALE_FACTOR = 2;

const cameras = new Map<string, CameraState>();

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
      await consumer.subscribe({ topic: STATE_TOPIC, fromBeginning: true });
      await consumer.run({
        eachMessage: async ({ topic, partition, message }) => {
          if (!message.value) return;
          try {
            // The Flink upsert-kafka sink omits the key field from the value
            // (value.fields-include = EXCEPT_KEY); camera_id lives in the key.
            const key = message.key
              ? (JSON.parse(message.key.toString()) as { camera_id?: string }).camera_id
              : undefined;
            const state = JSON.parse(message.value.toString()) as CameraState;
            if (key) cameras.set(key, { ...state, camera_id: key });
            else if (partition !== undefined && topic) {
              console.error("[state] record without usable key skipped");
            }
          } catch (error) {
            console.error(`[state] bad record skipped: ${String(error)}`);
          }
        },
      });
      console.log(`[state] consuming ${STATE_TOPIC} from ${BROKERS.join(",")}`);
      return;
    } catch (error) {
      console.error(`[state] consumer start failed (attempt ${attempt}): ${String(error).slice(0, 160)}`);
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

function snapshot(): StateSnapshot {
  const now = Date.now();
  const views = [...cameras.values()].map((c) => freshnessView(c, now));
  return {
    cameras: views,
    stats: computeStats(views, now),
    serverTime: new Date(now).toISOString(),
    freshnessSlaMs: FRESHNESS_SLA_MS,
  };
}

// ---------------------------------------------------------------------------
// HTTP
// ---------------------------------------------------------------------------

const app = express();
app.use(express.json());

app.get("/api/health", (_req, res) => {
  res.json({ ok: true, cameras: cameras.size, brokers: BROKERS });
});

app.get("/api/state", (_req, res) => {
  res.json(snapshot());
});

app.get("/api/events", (req, res) => {
  res.writeHead(200, {
    "Content-Type": "text/event-stream",
    "Cache-Control": "no-cache",
    Connection: "keep-alive",
  });
  const send = () => res.write(`event: snapshot\ndata: ${JSON.stringify(snapshot())}\n\n`);
  send();
  const timer = setInterval(send, 5_000);
  req.on("close", () => clearInterval(timer));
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
  try {
    const upstream = await fetch(url, { signal: AbortSignal.timeout(10_000) });
    if (!upstream.ok) return res.status(502).json({ error: `upstream HTTP ${upstream.status}` });
    res.setHeader("Content-Type", upstream.headers.get("content-type") ?? "image/jpeg");
    res.setHeader("X-Attribution", "Transport for London Open Data (JamCams)");
    const buffer = Buffer.from(await upstream.arrayBuffer());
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
    attribution: "Contains TfL Open Data (JamCams), licensed under the TfL Open Data Licence",
  });
});

startConsumer().catch((error) => {
  console.error(`[bff] Kafka consumer failed to start: ${String(error)}`);
  // Keep serving /api/health so failure is diagnosable; snapshots stay empty.
});
app.listen(PORT, () => console.log(`[bff] listening on :${PORT}`));
