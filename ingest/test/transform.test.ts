import assert from "node:assert/strict";
import { test } from "node:test";
import { transformPlace, transformPlaces, type TfLPlace } from "../src/transform.js";

const NOW = new Date("2026-12-16T17:00:00Z");

function place(overrides: Partial<TfLPlace> = {}): TfLPlace {
  return {
    id: "JamCams_00002.00865",
    commonName: "A406 Billet Upass E",
    placeType: "JamCam",
    lat: 51.60067,
    lon: -0.01594,
    additionalProperties: [
      { category: "payload", key: "available", value: "true", modified: "2026-12-16T16:15:32.727Z" },
      { category: "payload", key: "imageUrl", value: "https://s3-eu-west-1.amazonaws.com/jamcams.tfl.gov.uk/00002.00865.jpg", modified: "2026-12-16T16:15:32.727Z" },
      { category: "payload", key: "videoUrl", value: "https://s3-eu-west-1.amazonaws.com/jamcams.tfl.gov.uk/00002.00865.mp4", modified: "2026-12-16T16:15:32.727Z" },
      { category: "cameraView", key: "view", value: "West", modified: "2026-12-16T16:15:32.727Z" },
    ],
    ...overrides,
  };
}

test("transforms a full JamCam place into an observation event", () => {
  const event = transformPlace(place(), NOW);
  assert.equal(event?.camera_id, "JamCams_00002.00865");
  assert.equal(event?.common_name, "A406 Billet Upass E");
  assert.equal(event?.lat, 51.60067);
  assert.equal(event?.available, true);
  assert.equal(event?.view, "West");
  assert.equal(event?.capture_ts, "2026-12-16T16:15:32.727Z");
  assert.equal(event?.ingested_at, NOW.toISOString());
});

test("unavailable camera maps to available=false", () => {
  const p = place();
  p.additionalProperties![0].value = "false";
  const event = transformPlace(p, NOW);
  assert.equal(event?.available, false);
});

test("missing available property defaults to unavailable", () => {
  const p = place();
  p.additionalProperties = p.additionalProperties!.filter((a) => a.key !== "available");
  const event = transformPlace(p, NOW);
  assert.equal(event?.available, false);
  assert.equal(event?.capture_ts, null);
});

test("non-JamCam place types are rejected", () => {
  assert.equal(transformPlace(place({ placeType: "CarPark" }), NOW), null);
  assert.equal(transformPlace(place({ id: "" }), NOW), null);
});

test("fleet health aggregates availability counts", () => {
  const p1 = place();
  const p2 = place({ id: "JamCams_00001.00001" });
  p2.additionalProperties![0].value = "false";
  const { observations, health } = transformPlaces([p1, p2], NOW);
  assert.equal(observations.length, 2);
  assert.equal(health.total, 2);
  assert.equal(health.available, 1);
  assert.equal(health.unavailable, 1);
  assert.equal(health.ts, NOW.toISOString());
});

test("empty fleet produces an empty health event, not a crash", () => {
  const { observations, health } = transformPlaces([], NOW);
  assert.equal(observations.length, 0);
  assert.equal(health.total, 0);
});
