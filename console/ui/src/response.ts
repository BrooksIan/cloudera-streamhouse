import type { CameraView, CityAppliance, CityIncident } from "@streamhouse/types";

/** Same radius the road-watch join uses for "a camera can see this". */
export const RESPONSE_RADIUS_M = 750;

export function distanceM(lat1: number, lon1: number, lat2: number, lon2: number): number {
  const rad = Math.PI / 180;
  const a =
    Math.sin(((lat2 - lat1) * rad) / 2) ** 2 +
    Math.cos(lat1 * rad) * Math.cos(lat2 * rad) * Math.sin(((lon2 - lon1) * rad) / 2) ** 2;
  return 6_371_000 * 2 * Math.atan2(Math.sqrt(a), Math.sqrt(1 - a));
}

/** Shortest distance from a point to a [lon, lat] polyline, in metres. */
export function distanceToPathM(lat: number, lon: number, path: number[][]): number {
  let best = Infinity;
  for (let i = 0; i < path.length - 1; i += 1) {
    const [lon1, lat1] = path[i];
    const [lon2, lat2] = path[i + 1];
    if (![lon1, lat1, lon2, lat2].every(Number.isFinite)) continue;
    // Local metres: good enough over one London street segment.
    const mx = 111_320 * Math.cos((lat * Math.PI) / 180);
    const my = 110_540;
    const ax = (lon1 - lon) * mx;
    const ay = (lat1 - lat) * my;
    const bx = (lon2 - lon) * mx;
    const by = (lat2 - lat) * my;
    const dx = bx - ax;
    const dy = by - ay;
    const len2 = dx * dx + dy * dy;
    const t = len2 === 0 ? 0 : Math.max(0, Math.min(1, -(ax * dx + ay * dy) / len2));
    const dist = Math.hypot(ax + t * dx, ay + t * dy);
    if (dist < best) best = dist;
  }
  return best;
}

export interface ResponsePath {
  points: number[][];
  kind: "road" | "straight";
  applianceId: string;
  incidentId: string;
}

/** Path for the open appliance or incident. An available truck has none. */
export function responsePath(
  appliance: CityAppliance | null,
  incident: CityIncident | null,
  appliances: CityAppliance[],
  incidents: CityIncident[],
): ResponsePath | null {
  const truck = appliance
    ?? (incident?.assigned
      ? appliances.find((row) => row.appliance_id === incident.assigned) ?? null
      : null);
  if (truck?.status === "returning" && truck.route && truck.route.length > 1) {
    return {
      points: truck.route,
      kind: "road",
      applianceId: truck.appliance_id,
      incidentId: truck.incident_id ?? "",
    };
  }
  if (!truck?.incident_id) return null;
  const fire = incident
    ?? incidents.find((row) => row.incident_id === truck.incident_id)
    ?? null;
  if (!fire || fire.incident_id !== truck.incident_id) return null;
  if (fire.assigned && fire.assigned !== truck.appliance_id) return null;
  const route = truck.route;
  if (route && route.length > 1) {
    return {
      points: route,
      kind: "road",
      applianceId: truck.appliance_id,
      incidentId: fire.incident_id,
    };
  }
  return {
    points: [[truck.lon, truck.lat], [fire.lon, fire.lat]],
    kind: "straight",
    applianceId: truck.appliance_id,
    incidentId: fire.incident_id,
  };
}

/** Fresh cameras within the response radius of the path, nearest first. */
export function camerasAlongPath(
  cameras: CameraView[],
  path: number[][],
  cap = 4,
): { camera: CameraView; distance_m: number }[] {
  if (path.length < 2) return [];
  const hits: { camera: CameraView; distance_m: number }[] = [];
  for (const camera of cameras) {
    if (camera.freshness !== "fresh" || camera.lat === null || camera.lon === null) continue;
    const distance = distanceToPathM(camera.lat, camera.lon, path);
    if (distance <= RESPONSE_RADIUS_M) hits.push({ camera, distance_m: Math.round(distance) });
  }
  hits.sort((a, b) => a.distance_m - b.distance_m);
  return hits.slice(0, cap);
}

/** Nearest fresh camera to a closure. Null when none has coordinates. */
export function nearestFreshCamera(
  cameras: CameraView[],
  lat: number,
  lon: number,
): { camera: CameraView; distance_m: number } | null {
  let best: { camera: CameraView; distance_m: number } | null = null;
  for (const camera of cameras) {
    if (camera.freshness !== "fresh" || camera.lat === null || camera.lon === null) continue;
    const distance = Math.round(distanceM(lat, lon, camera.lat, camera.lon));
    if (!best || distance < best.distance_m) best = { camera, distance_m: distance };
  }
  return best;
}
