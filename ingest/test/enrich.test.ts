import assert from "node:assert/strict";
import { test } from "node:test";
import { enrichCaptureTimestamps, type ObservationEvent } from "../src/transform-head.js";
import type { ObservationEvent as Obs } from "../src/transform.js";

const BASE = "2026-12-16T19:48:00Z";
// The real fetchLastModified normalizes via toISOString; the fixture must too.
const BASE_ISO = new Date(BASE).toISOString();

function observation(imageUrl: string | null, apiStamp: string | null): ObservationEvent {
  return {
    camera_id: "JamCams_00002.00865",
    common_name: "A406 Billet Upass E",
    lat: 51.6,
    lon: -0.01,
    available: true,
    view: "West",
    image_url: imageUrl,
    video_url: null,
    capture_ts: apiStamp,
    ingested_at: "2026-12-16T20:00:00Z",
  };
}

test("capture_ts is replaced by the image Last-Modified", async () => {
  const events = [observation("https://s3/jamcam.jpg", "2026-12-16T16:15:32Z")];
  await enrichCaptureTimestamps(events, async () => BASE_ISO);
  assert.equal(events[0].capture_ts, BASE_ISO);
});

test("HEAD failure keeps the API stamp as fallback", async () => {
  const events = [observation("https://s3/jamcam.jpg", "2026-12-16T16:15:32Z")];
  await enrichCaptureTimestamps(events, async () => null);
  assert.equal(events[0].capture_ts, "2026-12-16T16:15:32Z");
});

test("no image url leaves the record untouched", async () => {
  const events = [observation(null, "2026-12-16T16:15:32Z")];
  await enrichCaptureTimestamps(events, async () => BASE_ISO);
  assert.equal(events[0].capture_ts, "2026-12-16T16:15:32Z");
});

test("fleet of many cameras is processed under the concurrency bound", async () => {
  const events = Array.from({ length: 100 }, (_, i) => observation(`https://s3/${i}.jpg`, null));
  let inFlight = 0;
  let peak = 0;
  await enrichCaptureTimestamps(
    events,
    async () => {
      inFlight += 1;
      peak = Math.max(peak, inFlight);
      await new Promise((r) => setTimeout(r, 5));
      inFlight -= 1;
      return BASE_ISO;
    },
    10,
  );
  assert.equal(peak <= 10, true, `concurrency bound exceeded: ${peak}`);
  assert.equal(events.every((e) => e.capture_ts === BASE_ISO), true);
});

test("type shape unchanged", () => {
  const e: Obs = observation(null, null);
  assert.equal(typeof e.camera_id, "string");
});
