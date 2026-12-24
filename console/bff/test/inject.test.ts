import assert from "node:assert/strict";
import { test } from "node:test";
import type { CityDisruption } from "@streamhouse/types";
import {
  injectScene,
  isTestDisruption,
  pickInjectWorks,
  sceneRoadName,
} from "../src/inject.js";

function disruption(partial: Partial<CityDisruption> & Pick<CityDisruption, "disruption_id">): CityDisruption {
  return {
    road: null,
    category: null,
    subcategory: null,
    severity: null,
    lat: 51.51,
    lon: -0.13,
    start_ts: null,
    end_ts: null,
    comments: null,
    active: true,
    has_closures: false,
    ingested_at: "2026-12-24T00:00:00.000Z",
    ...partial,
  };
}

test("LIVE 5.8 canary closures are test disruptions", () => {
  assert.equal(isTestDisruption({
    disruption_id: "TIMS-LIVE-58-APPROVE5",
    road: "LIVE 5.8 CLOSURE",
  }), true);
  assert.equal(isTestDisruption({
    disruption_id: "TIMS-231246",
    road: "[A4200] EVERSHOLT STREET (NW1 ) (Camden)",
  }), false);
});

test("sceneRoadName keeps the street and drops the TfL suffix", () => {
  assert.equal(
    sceneRoadName("[A4200] EVERSHOLT STREET (NW1 ) (Camden)"),
    "EVERSHOLT STREET",
  );
  assert.equal(sceneRoadName("LIVE 5.8 CLOSURE"), "nearby road");
});

test("inject skips LIVE 5.8 closures and pins to real works", () => {
  const rows = [
    disruption({
      disruption_id: "TIMS-LIVE-58-APPROVE5",
      road: "LIVE 5.8 CLOSURE",
      has_closures: true,
      lat: 51.50157,
      lon: -0.02594,
    }),
    disruption({
      disruption_id: "TIMS-231246",
      road: "[A4200] EVERSHOLT STREET (NW1 ) (Camden)",
      has_closures: false,
      lat: 51.531213,
      lon: -0.135065,
    }),
  ];
  const picked = pickInjectWorks(rows, () => 0);
  assert.equal(picked?.disruption_id, "TIMS-231246");
  const scene = injectScene(rows, () => 0);
  assert.equal(scene.address, "EVERSHOLT STREET (near works)");
  assert.equal(scene.lat, 51.531213);
  assert.equal(scene.pinned_to_works, true);
});

test("inject prefers a real closure over ordinary works", () => {
  const rows = [
    disruption({
      disruption_id: "TIMS-REAL-CLOSE",
      road: "OLD STREET (EC1V) (Islington)",
      has_closures: true,
    }),
    disruption({
      disruption_id: "TIMS-WORKS",
      road: "CHEAPSIDE (EC2V) (City of London)",
      has_closures: false,
    }),
  ];
  assert.equal(pickInjectWorks(rows, () => 0)?.disruption_id, "TIMS-REAL-CLOSE");
});

test("inject falls back when every closure is a canary", () => {
  const scene = injectScene([
    disruption({
      disruption_id: "TIMS-LIVE-58-REJECT",
      road: "LIVE 5.8 REJECT CLOSURE",
      has_closures: true,
    }),
  ]);
  assert.equal(scene.address, "Shaftesbury Ave, West End");
  assert.equal(scene.pinned_to_works, false);
});
