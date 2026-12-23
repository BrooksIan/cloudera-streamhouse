import assert from "node:assert/strict";
import { test } from "node:test";
import { pickAvoidingRoute, routeHitsAvoid, thinRoute, viaAroundAvoid } from "../src/emergency.js";

test("thinRoute keeps a short driving path intact", () => {
  const points: [number, number][] = [[-0.13, 51.51], [-0.12, 51.52], [-0.11, 51.53]];
  assert.deepEqual(thinRoute(points), points);
});

test("thinRoute caps a long path and keeps the destination", () => {
  const points: [number, number][] = Array.from({ length: 1000 }, (_, i) => [-0.2 + i * 0.0001, 51.5]);
  const thin = thinRoute(points, 50);
  assert.ok(thin.length <= 51);
  assert.deepEqual(thin[0], points[0]);
  assert.deepEqual(thin[thin.length - 1], points[points.length - 1]);
});

test("routeHitsAvoid flags a path through the blocked segment", () => {
  const avoid = { lat: 51.5071, lon: -0.1220 };
  const through: [number, number][] = [[-0.1300, 51.5071], [-0.1220, 51.5071], [-0.1100, 51.5071]];
  const around: [number, number][] = [[-0.1300, 51.5120], [-0.1220, 51.5120], [-0.1100, 51.5120]];
  assert.equal(routeHitsAvoid(through, avoid), true);
  assert.equal(routeHitsAvoid(around, avoid), false);
});

test("pickAvoidingRoute keeps the original path when no avoid is set", () => {
  const first: [number, number][] = [[-0.13, 51.51], [-0.12, 51.51]];
  const second: [number, number][] = [[-0.13, 51.52], [-0.12, 51.52]];
  assert.deepEqual(pickAvoidingRoute([first, second], null), first);
});

test("pickAvoidingRoute chooses the alternative that misses the blockage", () => {
  const avoid = { lat: 51.5071, lon: -0.1220 };
  const blocked: [number, number][] = [[-0.1300, 51.5071], [-0.1220, 51.5071], [-0.1100, 51.5071]];
  const clear: [number, number][] = [[-0.1300, 51.5120], [-0.1220, 51.5120], [-0.1100, 51.5120]];
  assert.deepEqual(pickAvoidingRoute([blocked, clear], avoid), clear);
  assert.equal(pickAvoidingRoute([blocked], avoid), null);
});

test("viaAroundAvoid sits off the blocked point", () => {
  const from = { lat: 51.5075, lon: -0.1400 };
  const to = { lat: 51.5075, lon: -0.1000 };
  const avoid = { lat: 51.5075, lon: -0.1220 };
  const via = viaAroundAvoid(from, to, avoid);
  assert.ok(Math.abs(via.lat - avoid.lat) > 0.001 || Math.abs(via.lon - avoid.lon) > 0.001);
  assert.equal(routeHitsAvoid([[via.lon, via.lat]], avoid, 90), false);
});
