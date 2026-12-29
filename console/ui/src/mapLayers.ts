import type { CameraView } from "@streamhouse/types";

export type CameraFreshnessFilter = {
  fresh: boolean;
  stale: boolean;
  dead: boolean;
};

export type MapLayerState = {
  cameras: boolean;
  cameraFreshness: CameraFreshnessFilter;
  pending: boolean;
  disruptions: boolean;
  roadStatus: boolean;
  bikes: boolean;
  carParks: boolean;
  charge: boolean;
  buses: boolean;
  busRoute: boolean;
  rail: boolean;
  trains: boolean;
  appliances: boolean;
  incidents: boolean;
  responseRoute: boolean;
};

export type MapLayerPreset = "duty" | "mobility" | "all" | "custom";

const STORAGE_KEY = "streamhouse.mapLayers";

export const ALL_FRESHNESS: CameraFreshnessFilter = {
  fresh: true,
  stale: true,
  dead: true,
};

export const ALL_LAYERS: MapLayerState = {
  cameras: true,
  cameraFreshness: { ...ALL_FRESHNESS },
  pending: true,
  disruptions: true,
  roadStatus: true,
  bikes: true,
  carParks: true,
  charge: true,
  buses: true,
  busRoute: true,
  rail: true,
  trains: true,
  appliances: true,
  incidents: true,
  responseRoute: true,
};

/** Recording picture: every city layer except live buses, which crowd city zoom. */
export const PRESENTER_LAYERS: MapLayerState = {
  ...ALL_LAYERS,
  cameraFreshness: { ...ALL_FRESHNESS },
  buses: false,
  busRoute: false,
};

export const DUTY_LAYERS: MapLayerState = {
  cameras: true,
  cameraFreshness: { fresh: false, stale: true, dead: true },
  pending: true,
  disruptions: true,
  roadStatus: true,
  bikes: false,
  carParks: false,
  charge: false,
  buses: false,
  busRoute: true,
  rail: false,
  trains: false,
  appliances: true,
  incidents: true,
  responseRoute: true,
};

export const MOBILITY_LAYERS: MapLayerState = {
  cameras: false,
  cameraFreshness: { ...ALL_FRESHNESS },
  pending: false,
  disruptions: false,
  roadStatus: false,
  bikes: true,
  carParks: true,
  charge: true,
  buses: true,
  busRoute: true,
  rail: true,
  trains: true,
  appliances: false,
  incidents: false,
  responseRoute: true,
};

export const LAYER_MAP_IDS: Record<Exclude<keyof MapLayerState, "cameraFreshness">, string[]> = {
  cameras: ["camera-dots", "camera-clusters", "camera-cluster-count"],
  pending: ["camera-pending"],
  disruptions: ["disruption-marks"],
  roadStatus: ["road-status-fill", "road-status-outline"],
  bikes: ["bike-dock-squares", "bike-dock-outline", "bike-dock-clusters", "bike-dock-cluster-count"],
  carParks: ["car-park-squares"],
  charge: ["charge-fault-dots"],
  buses: ["bus-arrows", "bus-clusters", "bus-cluster-count"],
  busRoute: ["bus-route-path"],
  rail: ["rail-line-paths"],
  trains: ["train-dots"],
  appliances: ["appliance-arrows"],
  incidents: ["incident-rings"],
  responseRoute: ["response-route-path"],
};

function sameFreshness(a: CameraFreshnessFilter, b: CameraFreshnessFilter): boolean {
  return a.fresh === b.fresh && a.stale === b.stale && a.dead === b.dead;
}

export function sameLayers(a: MapLayerState, b: MapLayerState): boolean {
  return (
    a.cameras === b.cameras
    && sameFreshness(a.cameraFreshness, b.cameraFreshness)
    && a.pending === b.pending
    && a.disruptions === b.disruptions
    && a.roadStatus === b.roadStatus
    && a.bikes === b.bikes
    && a.carParks === b.carParks
    && a.charge === b.charge
    && a.buses === b.buses
    && a.busRoute === b.busRoute
    && a.rail === b.rail
    && a.trains === b.trains
    && a.appliances === b.appliances
    && a.incidents === b.incidents
    && a.responseRoute === b.responseRoute
  );
}

export function presetOf(layers: MapLayerState): MapLayerPreset {
  if (sameLayers(layers, DUTY_LAYERS)) return "duty";
  if (sameLayers(layers, MOBILITY_LAYERS)) return "mobility";
  if (sameLayers(layers, ALL_LAYERS)) return "all";
  return "custom";
}

export function cameraVisible(camera: CameraView, layers: MapLayerState): boolean {
  if (!layers.cameras) return false;
  return layers.cameraFreshness[camera.freshness];
}

function isFreshness(value: unknown): value is CameraFreshnessFilter {
  if (!value || typeof value !== "object") return false;
  const row = value as CameraFreshnessFilter;
  return typeof row.fresh === "boolean" && typeof row.stale === "boolean" && typeof row.dead === "boolean";
}

function isLayerState(value: unknown): value is MapLayerState {
  if (!value || typeof value !== "object") return false;
  const row = value as MapLayerState;
  return (
    typeof row.cameras === "boolean"
    && isFreshness(row.cameraFreshness)
    && typeof row.pending === "boolean"
    && typeof row.disruptions === "boolean"
    && typeof row.roadStatus === "boolean"
    && typeof row.bikes === "boolean"
    && typeof row.carParks === "boolean"
    && typeof row.charge === "boolean"
    && typeof row.buses === "boolean"
    && typeof row.busRoute === "boolean"
    && typeof row.rail === "boolean"
    && typeof row.trains === "boolean"
    && typeof row.appliances === "boolean"
    && typeof row.incidents === "boolean"
    && typeof row.responseRoute === "boolean"
  );
}

export function loadMapLayers(fallback: MapLayerState = ALL_LAYERS): MapLayerState {
  const defaults = { ...fallback, cameraFreshness: { ...fallback.cameraFreshness } };
  try {
    const raw = localStorage.getItem(STORAGE_KEY);
    if (!raw) return defaults;
    const parsed: unknown = JSON.parse(raw);
    if (!isLayerState(parsed)) return defaults;
    return {
      ...parsed,
      cameraFreshness: { ...parsed.cameraFreshness },
    };
  } catch {
    return defaults;
  }
}

export function saveMapLayers(layers: MapLayerState): void {
  try {
    localStorage.setItem(STORAGE_KEY, JSON.stringify(layers));
  } catch {
    /* private mode can refuse storage; the board still works for this session */
  }
}
