import type {
  CameraView,
  CityAppliance,
  CityCorridorCase,
  CityDisruption,
  CityIncident,
  CityRoadStatus,
} from "@streamhouse/types";

const LINK_CAP = 6;
const FIRE_RADIUS_M = 750;

function roadToken(road: CityRoadStatus): string {
  const id = road.road_id.trim();
  if (/^a\d+$/i.test(id)) return id.toUpperCase();
  return road.name;
}

function labelledRoad(label: string): string | null {
  const match = label.toUpperCase().match(/\[(A\d+)\]/);
  return match?.[1] ?? null;
}

function disruptionOnRoad(disruption: CityDisruption, road: CityRoadStatus): boolean {
  const token = roadToken(road);
  const label = disruption.road ?? "";
  if (/^A\d+$/.test(token)) return labelledRoad(label) === token;
  if (label.toLowerCase().includes(road.name.toLowerCase())) return true;
  if (disruption.lat === null || disruption.lon === null) return false;
  return inEnvelope(disruption.lon, disruption.lat, road.envelope);
}

function cameraOnRoad(camera: CameraView, road: CityRoadStatus): boolean {
  const token = roadToken(road);
  const name = (camera.common_name ?? "").trim();
  if (/^A\d+$/.test(token)) return new RegExp(`(?:^|\\b)${token}(?!\\d)`, "i").test(name);
  if (name.toLowerCase().includes(road.name.toLowerCase())) return true;
  if (camera.lat === null || camera.lon === null) return false;
  return inEnvelope(camera.lon, camera.lat, road.envelope);
}

function distanceM(lat1: number, lon1: number, lat2: number, lon2: number): number {
  const toRad = (deg: number) => (deg * Math.PI) / 180;
  const dLat = toRad(lat2 - lat1);
  const dLon = toRad(lon2 - lon1);
  const a = Math.sin(dLat / 2) ** 2
    + Math.cos(toRad(lat1)) * Math.cos(toRad(lat2)) * Math.sin(dLon / 2) ** 2;
  return 2 * 6371000 * Math.asin(Math.min(1, Math.sqrt(a)));
}

function nearAny(
  lat: number,
  lon: number,
  points: { lat: number | null; lon: number | null }[],
): boolean {
  return points.some((point) =>
    point.lat !== null && point.lon !== null
    && distanceM(lat, lon, point.lat, point.lon) <= FIRE_RADIUS_M);
}

function inEnvelope(lon: number, lat: number, envelope: [number, number][]): boolean {
  if (envelope.length < 4) return false;
  let inside = false;
  for (let i = 0, j = envelope.length - 1; i < envelope.length; j = i, i += 1) {
    const [xi, yi] = envelope[i];
    const [xj, yj] = envelope[j];
    const crosses = yi > lat !== yj > lat
      && lon < ((xj - xi) * (lat - yi)) / ((yj - yi) || Number.EPSILON) + xi;
    if (crosses) inside = !inside;
  }
  return inside;
}

function fireOnRoad(
  appliances: CityAppliance[],
  incidents: CityIncident[],
  cameras: CameraView[],
  disruptions: CityDisruption[],
): string[] {
  const anchors = [
    ...cameras.map((camera) => ({ lat: camera.lat, lon: camera.lon })),
    ...disruptions.map((disruption) => ({ lat: disruption.lat, lon: disruption.lon })),
  ];
  if (anchors.length === 0) return [];
  const ids = new Set<string>();
  for (const incident of incidents) {
    if (incident.status !== "open") continue;
    if (nearAny(incident.lat, incident.lon, anchors)) ids.add(incident.incident_id);
  }
  for (const appliance of appliances) {
    if (appliance.status === "available" || appliance.status === "returning") continue;
    if (nearAny(appliance.lat, appliance.lon, anchors)) {
      ids.add(appliance.incident_id ?? appliance.appliance_id);
    }
    for (const point of appliance.route ?? []) {
      if (nearAny(point[1], point[0], anchors)) {
        ids.add(appliance.incident_id ?? appliance.appliance_id);
        break;
      }
    }
  }
  return [...ids];
}

function caseRank(row: CityCorridorCase): number {
  if (row.fire_crossing) return 0;
  if (row.blind) return 1;
  return 2;
}

/** One open case per watched road that is not Good, joined to works, cameras, and fire. */
export function corridorCases(
  roads: CityRoadStatus[],
  disruptions: CityDisruption[],
  cameras: CameraView[],
  appliances: CityAppliance[],
  incidents: CityIncident[],
): CityCorridorCase[] {
  const open = incidents.filter((incident) => incident.status === "open");
  return roads
    .filter((road) => road.disrupted)
    .map((road) => {
      const linkedDisruptions = disruptions.filter((disruption) => disruption.active && disruptionOnRoad(disruption, road));
      const linkedCameras = cameras.filter((camera) => cameraOnRoad(camera, road));
      const fireIds = fireOnRoad(appliances, open, linkedCameras, linkedDisruptions);
      const fresh = linkedCameras.filter((camera) => camera.freshness === "fresh");
      return {
        case_id: `case:${road.road_id}`,
        road_id: road.road_id,
        name: road.name,
        severity: road.severity,
        blind: fresh.length === 0,
        fire_crossing: fireIds.length > 0,
        disruption_count: linkedDisruptions.length,
        closure_count: linkedDisruptions.filter((disruption) => disruption.has_closures).length,
        camera_count: linkedCameras.length,
        fresh_camera_count: fresh.length,
        dead_camera_count: linkedCameras.filter((camera) => camera.freshness === "dead").length,
        disruptions: linkedDisruptions.slice(0, LINK_CAP).map((disruption) => ({
          disruption_id: disruption.disruption_id,
          road: disruption.road,
          severity: disruption.severity,
          has_closures: Boolean(disruption.has_closures),
        })),
        cameras: linkedCameras.slice(0, LINK_CAP).map((camera) => ({
          camera_id: camera.camera_id,
          common_name: camera.common_name,
          freshness: camera.freshness,
        })),
        fire_ids: fireIds,
        envelope: road.envelope,
      };
    })
    .sort((a, b) => caseRank(a) - caseRank(b) || a.name.localeCompare(b.name));
}
