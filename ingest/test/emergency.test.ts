import assert from "node:assert/strict";
import { test } from "node:test";
import { thinRoute } from "../src/emergency.js";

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
