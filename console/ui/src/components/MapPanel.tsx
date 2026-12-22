import { useEffect, useMemo, useRef, useState } from "react";
import maplibregl, { type Map as MapLibreMap } from "maplibre-gl";
import type {
  CameraView,
  CityBikeDock,
  CityCarPark,
  CityChargePoint,
  CityRoadStatus,
  CityAppliance,
  CityBus,
  CityDisruption,
  CityIncident,
  CityTrain,
  RailLine,
} from "@streamhouse/types";
import type { BusRoute } from "../api";
import {
  ALL_LAYERS,
  cameraVisible,
  LAYER_MAP_IDS,
  type MapLayerState,
} from "../mapLayers";

const STATE_COLOR: Record<CameraView["freshness"], string> = {
  fresh: "#3fb96f",
  stale: "#e0a83a",
  dead: "#e05555",
};

const SEVERITY_COLOR: Record<string, string> = {
  Serious: "#e05555",
  Severe: "#e05555",
};

/** Dock occupancy color: empty/full = red (can't take/leave a bike). */
function dockColor(dock: CityBikeDock): string {
  if (!dock.installed || dock.total_docks === null || dock.bikes === null) return "#7d8b9a";
  if (dock.bikes === 0) return "#e05555";
  if (dock.empty_docks === 0) return "#e05555";
  const occupancy = dock.bikes / Math.max(1, dock.total_docks);
  if (occupancy <= 0.15 || occupancy >= 0.85) return "#e0a83a";
  return "#4da3ff";
}

/** Dock state label for the detail panel. */
export function dockState(dock: CityBikeDock): string {
  if (!dock.installed) return "UNINSTALLED";
  if (dock.bikes === null || dock.total_docks === null) return "UNKNOWN";
  if (dock.bikes === 0) return "EMPTY";
  if (dock.empty_docks === 0) return "FULL";
  return "AVAILABLE";
}

/** Half-size in degrees of the ~45 m square drawn for a dock. */
const DOCK_SQUARE_HALF_LAT = 0.0002;

/** Line color for a train dot; fallback violet when geometry hasn't loaded. */
function railLineColor(lines: RailLine[], lineId: string): string {
  return lines.find((l) => l.line_id === lineId)?.color ?? "#b07cff";
}

/** Bus triangle icon (points north; the symbol layer rotates it by bearing). */
const PENTAGON_COLORS = new Set<string>();

/** Regular 5-sided pentagon marker for cameras; a distinct silhouette so
 *  cameras, docks (squares), buses and appliances (triangles) never blur
 *  together on the map. One cached icon per freshness color. */
function cameraPentagonIcon(color: string): ImageData {
  const size = 18;
  const canvas = document.createElement("canvas");
  canvas.width = size;
  canvas.height = size;
  const ctx = canvas.getContext("2d")!;
  const r = size / 2 - 2;
  ctx.beginPath();
  for (let i = 0; i < 5; i += 1) {
    const angle = (Math.PI * 2 * i) / 5 - Math.PI / 2;
    const x = size / 2 + r * Math.cos(angle);
    const y = size / 2 + r * Math.sin(angle);
    if (i === 0) ctx.moveTo(x, y);
    else ctx.lineTo(x, y);
  }
  ctx.closePath();
  ctx.fillStyle = color;
  ctx.strokeStyle = "#0b0f14";
  ctx.lineWidth = 1.5;
  ctx.fill();
  ctx.stroke();
  return ctx.getImageData(0, 0, size, size);
}

function busTriangleIcon(): ImageData {
  const size = 16;
  const canvas = document.createElement("canvas");
  canvas.width = size;
  canvas.height = size;
  const ctx = canvas.getContext("2d")!;
  ctx.beginPath();
  ctx.moveTo(size / 2, 1);
  ctx.lineTo(size - 1.5, size - 1.5);
  ctx.lineTo(size / 2, size - 4);
  ctx.lineTo(1.5, size - 1.5);
  ctx.closePath();
  ctx.fillStyle = "#b07cff";
  ctx.strokeStyle = "#0b0f14";
  ctx.lineWidth = 1.5;
  ctx.fill();
  ctx.stroke();
  return ctx.getImageData(0, 0, size, size);
}

function applianceTriangleIcon(): ImageData {
  const size = 16;
  const canvas = document.createElement("canvas");
  canvas.width = size;
  canvas.height = size;
  const ctx = canvas.getContext("2d")!;
  ctx.beginPath();
  ctx.moveTo(size / 2, 1);
  ctx.lineTo(size - 1.5, size - 1.5);
  ctx.lineTo(size / 2, size - 4);
  ctx.lineTo(1.5, size - 1.5);
  ctx.closePath();
  ctx.fillStyle = "#e63946";
  ctx.strokeStyle = "#ffffff";
  ctx.lineWidth = 1.5;
  ctx.fill();
  ctx.stroke();
  return ctx.getImageData(0, 0, size, size);
}

/** Square GeoJSON polygon around a dock point (lon corrected by latitude). */
function dockSquare(lon: number, lat: number): number[][][] {
  const halfLat = DOCK_SQUARE_HALF_LAT;
  const halfLon = halfLat / Math.max(0.3, Math.cos((lat * Math.PI) / 180));
  return [[
    [lon - halfLon, lat - halfLat],
    [lon + halfLon, lat - halfLat],
    [lon + halfLon, lat + halfLat],
    [lon - halfLon, lat + halfLat],
    [lon - halfLon, lat - halfLat],
  ]];
}

/** Rough ~60 m circle around a raw coordinate, for the point-focus ring. */
function coordinateRing(lon: number, lat: number, points = 20): number[][][] {
  const radiusLat = 60 / 111_320;
  const radiusLon = radiusLat / Math.max(0.3, Math.cos((lat * Math.PI) / 180));
  const ring: number[][] = [];
  for (let i = 0; i <= points; i++) {
    const angle = (i / points) * 2 * Math.PI;
    ring.push([lon + radiusLon * Math.cos(angle), lat + radiusLat * Math.sin(angle)]);
  }
  return [ring];
}

// OpenFreeMap Liberty: proper city detail (streets, boroughs, POIs), free,
// no token. Camera dots overlay the TLRN road network they sit on.
const LONDON_STYLE = "https://tiles.openfreemap.org/styles/liberty";
const LONDON_CENTER: [number, number] = [-0.105, 51.507];
const LONDON_ZOOM = 10.2;
const CLUSTER_MAX_ZOOM = 13;
const CLUSTER_RADIUS = 48;
const HOVER_LAYERS = [
  "camera-dots",
  "camera-clusters",
  "camera-cluster-count",
  "bike-dock-squares",
  "bike-dock-clusters",
  "bike-dock-cluster-count",
  "car-park-squares",
  "charge-fault-dots",
  "bus-arrows",
  "bus-clusters",
  "bus-cluster-count",
  "train-dots",
  "appliance-arrows",
  "incident-rings",
  "disruption-marks",
];

export function MapPanel({
  cameras,
  onSelect,
  focusCamera,
  pendingCameraIds,
  disruptions,
  focusFault,
  focusWorkzones,
  bikes,
  carParks,
  roadStatus,
  chargeAlerts,
  buses,
  busRoute,
  responseRoute,
  responseKey,
  trains,
  appliances,
  incidents,
  railLines,
  onDockSelect,
  onCarParkSelect,
  onChargeSelect,
  focusDock,
  focusPoint,
  focusEnvelope,
  layers = ALL_LAYERS,
  onBusSelect,
  onTrainSelect,
  onApplianceSelect,
  onIncidentSelect,
}: {
  cameras: CameraView[];
  onSelect: (cameraId: string) => void;
  /** Camera the rest of the UI is looking at (agent-card click); the map
   *  flies to it and marks it. */
  focusCamera?: CameraView | null;
  /** Cameras with an open PENDING_APPROVAL action; drawn as pulsing rings
   *  so "where the agent is asking for a human" is visible spatially. */
  pendingCameraIds?: string[];
  /** Fused city domain: active TfL road disruptions. */
  disruptions?: CityDisruption[];
  /** Focused event is a correlated infrastructure fault — the focus ring
   *  turns red and pulses to read as "fault site", not "looking at". */
  focusFault?: boolean;
  /** Correlated work sites for the focused fault event; drawn as labeled
   *  red zone rings and included in the fly-to framing. */
  focusWorkzones?: CityDisruption[];
  /** Citizen mobility: cycle-hire dock occupancy. */
  bikes?: CityBikeDock[];
  carParks?: CityCarPark[];
  roadStatus?: CityRoadStatus[];
  chargeAlerts?: CityChargePoint[];
  /** Citizen mobility: live buses at central interchanges (pseudo-GPS). */
  buses?: CityBus[];
  /** Route geometry for the open bus line. Empty when no bus is selected. */
  busRoute?: BusRoute | null;
  /** Driving path for the open appliance or incident. [lon, lat] pairs. */
  responseRoute?: number[][] | null;
  /** Changes when a different response is opened, so the map fits once. */
  responseKey?: string;
  /** Live trains at rail interchanges (pseudo-GPS). */
  trains?: CityTrain[];
  /** Emergency response: simulated fire-appliance GPS. */
  appliances?: CityAppliance[];
  /** Emergency response: open LFB incidents. */
  incidents?: CityIncident[];
  /** Static rail line route geometry (fetched once via /api/transit-geometry). */
  railLines?: RailLine[];
  /** Dock square clicked on the map. */
  onDockSelect?: (dockId: string) => void;
  onCarParkSelect?: (carParkId: string) => void;
  onChargeSelect?: (chargeId: string) => void;
  /** Dock the detail panel is showing; ringed on the map. */
  focusDock?: CityBikeDock | null;
  /** Raw coordinates from an agent event's evidence (used when the event's
   *  entity is not in the live snapshot); the map flies to and rings it. */
  focusPoint?: { lat: number; lon: number } | null;
  /** Envelope of the open duty case. The map fits to it once per case. */
  focusEnvelope?: [number, number][] | null;
  /** Which map features are drawn and clickable. */
  layers?: MapLayerState;
  /** Bus dot clicked on the map. */
  onBusSelect?: (vehicleId: string) => void;
  /** Train dot clicked on the map. */
  onTrainSelect?: (trainId: string) => void;
  /** Appliance triangle clicked on the map. */
  onApplianceSelect?: (applianceId: string) => void;
  /** Incident ring clicked on the map. */
  onIncidentSelect?: (incidentId: string) => void;
}) {
  const container = useRef<HTMLDivElement>(null);
  const mapRef = useRef<MapLibreMap | null>(null);
  const rafRef = useRef(0);
  const focusFaultRef = useRef(false);
  focusFaultRef.current = Boolean(focusFault);
  // Dock clicks reach the handler through a ref so a new inline callback
  // per render never re-tears the map (same discipline as onSelect).
  const onDockSelectRef = useRef(onDockSelect);
  onDockSelectRef.current = onDockSelect;
  const onCarParkSelectRef = useRef(onCarParkSelect);
  onCarParkSelectRef.current = onCarParkSelect;
  const onChargeSelectRef = useRef(onChargeSelect);
  onChargeSelectRef.current = onChargeSelect;
  const onBusSelectRef = useRef(onBusSelect);
  onBusSelectRef.current = onBusSelect;
  const onTrainSelectRef = useRef(onTrainSelect);
  onTrainSelectRef.current = onTrainSelect;
  const onApplianceSelectRef = useRef(onApplianceSelect);
  onApplianceSelectRef.current = onApplianceSelect;
  const onIncidentSelectRef = useRef(onIncidentSelect);
  onIncidentSelectRef.current = onIncidentSelect;
  const lastFocusSigRef = useRef("");
  const layersRef = useRef(layers);
  layersRef.current = layers;
  const [hover, setHover] = useState<{ x: number; y: number; label: string } | null>(null);

  useEffect(() => {
    if (!container.current || mapRef.current) return;
    const map = new maplibregl.Map({
      container: container.current,
      style: LONDON_STYLE,
      center: LONDON_CENTER,
      zoom: LONDON_ZOOM,
    });
    map.on("load", () => {
      // Test hook: lets headless checks assert fly-to behaviour.
      (window as unknown as { __map?: maplibregl.Map }).__map = map;
      for (const color of Object.values(STATE_COLOR)) {
        if (!PENTAGON_COLORS.has(color)) {
          map.addImage(`camera-pentagon-${color}`, cameraPentagonIcon(color));
          PENTAGON_COLORS.add(color);
        }
      }
      map.addSource("road-status", { type: "geojson", data: emptyCollection() });
      map.addLayer({
        id: "road-status-fill",
        type: "fill",
        source: "road-status",
        paint: {
          "fill-color": ["get", "color"],
          "fill-opacity": 0.12,
        },
      });
      map.addLayer({
        id: "road-status-outline",
        type: "line",
        source: "road-status",
        paint: {
          "line-color": ["get", "color"],
          "line-width": 1.5,
          "line-opacity": 0.7,
        },
      });
      // Rail network drawn first so every marker layer stacks above it.
      map.addSource("rail-lines", { type: "geojson", data: emptyCollection() });
      map.addLayer({
        id: "rail-line-paths",
        type: "line",
        source: "rail-lines",
        paint: {
          "line-color": ["get", "color"],
          "line-width": 2.5,
          "line-opacity": 0.55,
        },
      });
      map.addSource("bus-route", { type: "geojson", data: emptyCollection() });
      map.addLayer({
        id: "bus-route-path",
        type: "line",
        source: "bus-route",
        paint: {
          "line-color": "#b07cff",
          "line-width": 4,
          "line-opacity": 0.95,
        },
      });
      map.addSource("response-route", { type: "geojson", data: emptyCollection() });
      map.addLayer({
        id: "response-route-path",
        type: "line",
        source: "response-route",
        paint: {
          "line-color": "#e63946",
          "line-width": 4,
          "line-opacity": 0.95,
        },
      });
      map.addSource("cameras", {
        type: "geojson",
        data: emptyCollection(),
        cluster: true,
        clusterRadius: CLUSTER_RADIUS,
        clusterMaxZoom: CLUSTER_MAX_ZOOM,
      });
      addClusterLayers(map, "cameras", "camera-clusters", "camera-cluster-count", "#e05555");
      map.addLayer({
        id: "camera-dots",
        type: "symbol",
        source: "cameras",
        filter: ["!", ["has", "point_count"]],
        layout: {
          "icon-image": ["concat", "camera-pentagon-", ["get", "color"]],
          "icon-allow-overlap": true,
          "icon-ignore-placement": true,
        },
      });
      // Focus marker: a bright ring over the camera the UI is looking at.
      map.addSource("focus", { type: "geojson", data: emptyCollection() });
      map.addLayer({
        id: "camera-focus",
        type: "circle",
        source: "focus",
        paint: {
          "circle-radius": 12,
          "circle-color": "rgba(0,0,0,0)",
          "circle-stroke-width": 3,
          "circle-stroke-color": "#4da3ff",
        },
      });
      // Pending-HITL rings: pulse where the agent awaits a human decision.
      map.addSource("pending", { type: "geojson", data: emptyCollection() });
      map.addLayer({
        id: "camera-pending",
        type: "circle",
        source: "pending",
        paint: {
          "circle-radius": 9,
          "circle-color": "#e0a83a",
          "circle-opacity": 0.12,
          "circle-stroke-width": 2.5,
          "circle-stroke-color": "#e0a83a",
        },
      });
      // Fused city domain: active TfL road disruptions (larger hollow marks).
      map.addSource("disruptions", { type: "geojson", data: emptyCollection() });
      map.addLayer({
        id: "disruption-marks",
        type: "circle",
        source: "disruptions",
        paint: {
          "circle-radius": 6,
          "circle-color": ["get", "color"],
          "circle-opacity": 0.25,
          "circle-stroke-width": 1.5,
          "circle-stroke-color": ["get", "color"],
        },
      });
      // Work zones correlated with the focused fault event: filled red zones
      // with the works reference as a label.
      map.addSource("workzone", { type: "geojson", data: emptyCollection() });
      map.addLayer({
        id: "workzone-ring",
        type: "circle",
        source: "workzone",
        paint: {
          "circle-radius": 18,
          "circle-color": "#e05555",
          "circle-opacity": 0.18,
          "circle-stroke-width": 2.5,
          "circle-stroke-color": "#e05555",
        },
      });
      map.addLayer({
        id: "workzone-label",
        type: "symbol",
        source: "workzone",
        layout: {
          "text-field": ["get", "disruption_id"],
          "text-font": ["Noto Sans Regular"],
          "text-size": 10,
          "text-offset": [0, 2.2],
        },
        paint: {
          "text-color": "#e05555",
          "text-halo-color": "#0b0f14",
          "text-halo-width": 1.5,
        },
      });
      // Citizen mobility: cycle-hire docks as occupancy-colored squares
      // (squares read as "docking stations", distinct from camera dots).
      map.addSource("bike-docks", { type: "geojson", data: emptyCollection() });
      map.addSource("bike-dock-points", {
        type: "geojson",
        data: emptyCollection(),
        cluster: true,
        clusterRadius: CLUSTER_RADIUS,
        clusterMaxZoom: CLUSTER_MAX_ZOOM,
      });
      addClusterLayers(map, "bike-dock-points", "bike-dock-clusters", "bike-dock-cluster-count", "#4da3ff");
      map.addLayer({
        id: "bike-dock-squares",
        type: "fill",
        source: "bike-docks",
        minzoom: CLUSTER_MAX_ZOOM + 0.1,
        paint: {
          "fill-color": ["get", "color"],
          "fill-opacity": 0.75,
        },
      });
      map.addLayer({
        id: "bike-dock-outline",
        type: "line",
        source: "bike-docks",
        minzoom: CLUSTER_MAX_ZOOM + 0.1,
        paint: {
          "line-color": "#0b0f14",
          "line-width": 1,
        },
      });
      // Ring around the dock shown in the detail panel.
      map.addSource("dock-focus", { type: "geojson", data: emptyCollection() });
      map.addLayer({
        id: "dock-focus-ring",
        type: "line",
        source: "dock-focus",
        paint: {
          "line-color": "#ffffff",
          "line-width": 2.5,
        },
      });
      // Ring around a raw agent-event coordinate (entity not in the snapshot).
      map.addSource("point-focus", { type: "geojson", data: emptyCollection() });
      map.addLayer({
        id: "point-focus-ring",
        type: "line",
        source: "point-focus",
        paint: {
          "line-color": "#ffd166",
          "line-width": 2.5,
        },
      });
      const hitsLayer = (point: maplibregl.PointLike, layers: string[]) =>
        map.queryRenderedFeatures(point, { layers }).length > 0;
      // Sparse occupancy markers sit under the bus fleet in the centre, so a
      // click on a park or charge point must win over the denser layers.
      const emergencyUnderClick = (point: maplibregl.PointLike) =>
        hitsLayer(point, ["incident-rings", "appliance-arrows"]);
      const occupancyUnderClick = (point: maplibregl.PointLike) =>
        hitsLayer(point, ["charge-fault-dots", "car-park-squares"]);
      map.on("click", "camera-dots", (event) => {
        if (emergencyUnderClick(event.point) || occupancyUnderClick(event.point)) return;
        const id = event.features?.[0]?.properties?.camera_id;
        if (typeof id === "string") onSelect(id);
      });
      map.on("click", "bike-dock-squares", (event) => {
        if (emergencyUnderClick(event.point) || occupancyUnderClick(event.point)) return;
        const id = event.features?.[0]?.properties?.dock_id;
        if (typeof id === "string") onDockSelectRef.current?.(id);
      });
      bindClusterZoom(map, "camera-clusters", "cameras");
      bindClusterZoom(map, "bike-dock-clusters", "bike-dock-points");
      map.addSource("car-parks", { type: "geojson", data: emptyCollection() });
      map.addLayer({
        id: "car-park-squares",
        type: "fill",
        source: "car-parks",
        paint: {
          "fill-color": ["get", "color"],
          "fill-opacity": 0.85,
        },
      });
      map.addSource("charge-faults", { type: "geojson", data: emptyCollection() });
      map.addLayer({
        id: "charge-fault-dots",
        type: "circle",
        source: "charge-faults",
        paint: {
          "circle-radius": 5,
          "circle-color": ["get", "color"],
          "circle-stroke-width": 1,
          "circle-stroke-color": "#0b0f14",
        },
      });
      map.on("click", "car-park-squares", (event) => {
        if (emergencyUnderClick(event.point) || hitsLayer(event.point, ["charge-fault-dots"])) return;
        const id = event.features?.[0]?.properties?.car_park_id;
        if (typeof id === "string") onCarParkSelectRef.current?.(id);
      });
      map.on("click", "charge-fault-dots", (event) => {
        if (emergencyUnderClick(event.point)) return;
        const id = event.features?.[0]?.properties?.charge_id;
        if (typeof id === "string") onChargeSelectRef.current?.(id);
      });
      // Live buses: violet triangles pointing along their bearing. With
      // ~1000 GPS-positioned vehicles the line-number labels were noise,
      // so direction now carries the information.
      map.addImage("bus-triangle", busTriangleIcon());
      map.addSource("bus-gps", {
        type: "geojson",
        data: emptyCollection(),
        cluster: true,
        clusterRadius: CLUSTER_RADIUS,
        clusterMaxZoom: CLUSTER_MAX_ZOOM,
      });
      addClusterLayers(map, "bus-gps", "bus-clusters", "bus-cluster-count", "#b07cff");
      map.addLayer({
        id: "bus-arrows",
        type: "symbol",
        source: "bus-gps",
        filter: ["!", ["has", "point_count"]],
        layout: {
          "icon-image": "bus-triangle",
          "icon-size": 0.85,
          "icon-rotate": ["coalesce", ["get", "bearing"], 0],
          "icon-rotation-alignment": "map",
          "icon-allow-overlap": true,
          "icon-ignore-placement": true,
        },
      });
      bindClusterZoom(map, "bus-clusters", "bus-gps");
      // Above the camera fleet, under the bus triangles, so the open
      // route stays readable once the map fits the whole line.
      map.moveLayer("bus-route-path", "bus-arrows");
      map.on("click", "bus-arrows", (event) => {
        if (emergencyUnderClick(event.point) || occupancyUnderClick(event.point)) return;
        const id = event.features?.[0]?.properties?.vehicle_id;
        if (typeof id === "string") onBusSelectRef.current?.(id);
      });
      // Live trains at rail interchanges: dots colored by line, above buses.
      map.addSource("train-gps", { type: "geojson", data: emptyCollection() });
      map.addLayer({
        id: "train-dots",
        type: "circle",
        source: "train-gps",
        paint: {
          "circle-radius": 5,
          "circle-color": ["get", "color"],
          "circle-stroke-width": 1.5,
          "circle-stroke-color": "#ffffff",
        },
      });
      map.on("click", "train-dots", (event) => {
        if (emergencyUnderClick(event.point) || occupancyUnderClick(event.point)) return;
        const id = event.features?.[0]?.properties?.train_id;
        if (typeof id === "string") onTrainSelectRef.current?.(id);
      });
      // Emergency response: fire appliances as red bearing triangles, open
      // incidents as red rings. Above buses/trains so blue-light traffic
      // reads first.
      map.addImage("appliance-triangle", applianceTriangleIcon());
      map.addSource("fleet-gps", { type: "geojson", data: emptyCollection() });
      map.addLayer({
        id: "appliance-arrows",
        type: "symbol",
        source: "fleet-gps",
        layout: {
          "icon-image": "appliance-triangle",
          "icon-size": 1.1,
          "icon-rotate": ["coalesce", ["get", "bearing"], 0],
          "icon-rotation-alignment": "map",
          "icon-allow-overlap": true,
          "icon-ignore-placement": true,
        },
      });
      // Above the camera fleet, under the appliance triangles.
      map.moveLayer("response-route-path", "appliance-arrows");
      map.on("click", "appliance-arrows", (event) => {
        const id = event.features?.[0]?.properties?.appliance_id;
        if (typeof id === "string") onApplianceSelectRef.current?.(id);
      });
      map.addSource("incidents", { type: "geojson", data: emptyCollection() });
      map.addLayer({
        id: "incident-rings",
        type: "circle",
        source: "incidents",
        paint: {
          "circle-radius": 9,
          "circle-color": "rgba(230, 57, 70, 0.35)",
          "circle-stroke-width": 2.5,
          "circle-stroke-color": "#e63946",
        },
      });
      map.on("click", "incident-rings", (event) => {
        const id = event.features?.[0]?.properties?.incident_id;
        if (typeof id === "string") onIncidentSelectRef.current?.(id);
      });
      map.on("mousemove", (event) => {
        const layers = HOVER_LAYERS.filter((id) => {
          if (!map.getLayer(id)) return false;
          return map.getLayoutProperty(id, "visibility") !== "none";
        });
        if (layers.length === 0) {
          setHover(null);
          map.getCanvas().style.cursor = "";
          return;
        }
        const features = map.queryRenderedFeatures(event.point, { layers });
        const feature = features[0];
        const label = feature ? hoverLabel((feature.properties ?? {}) as Record<string, unknown>, feature.layer.id) : "";
        if (!label) {
          setHover(null);
          map.getCanvas().style.cursor = "";
          return;
        }
        map.getCanvas().style.cursor = "pointer";
        setHover({ x: event.point.x + 12, y: event.point.y + 12, label });
      });
      const clearHover = () => {
        setHover(null);
        map.getCanvas().style.cursor = "";
      };
      map.on("mouseout", clearHover);
      const canvas = map.getCanvas();
      canvas.addEventListener("mouseleave", clearHover);
      // Drive the pulses by animating ring radii; paint-property updates
      // are cheap and independent of React re-renders.
      const animate = (time: number) => {
        const pulse = 9 + 5 * (0.5 + 0.5 * Math.sin(time / 350));
        map.setPaintProperty("camera-pending", "circle-radius", pulse);
        const wave = 0.5 + 0.5 * Math.sin(time / 350);
        map.setPaintProperty(
          "camera-focus",
          "circle-radius",
          focusFaultRef.current ? 14 + 4 * wave : 12,
        );
        rafRef.current = requestAnimationFrame(animate);
      };
      rafRef.current = requestAnimationFrame(animate);
      applyLayerVisibility(map, layersRef.current);
    });
    mapRef.current = map;
    const resize = () => map.resize();
    const observer = new ResizeObserver(resize);
    if (container.current) observer.observe(container.current);
    return () => {
      observer.disconnect();
      cancelAnimationFrame(rafRef.current);
      map.remove();
      mapRef.current = null;
    };
  }, [onSelect]);

  useEffect(() => {
    const map = mapRef.current;
    if (!map) return;
    applyLayerVisibility(map, layers);
  }, [layers]);

  const geojson = useMemo(
    () => ({
      type: "FeatureCollection" as const,
      features: cameras
        .filter((c) => c.lat !== null && c.lon !== null && cameraVisible(c, layers))
        .map((c) => ({
          type: "Feature" as const,
          geometry: { type: "Point" as const, coordinates: [c.lon!, c.lat!] },
          properties: {
            camera_id: c.camera_id,
            name: c.common_name,
            color: STATE_COLOR[c.freshness],
          },
        })),
    }),
    [cameras, layers],
  );

  useEffect(() => {
    const source = mapRef.current?.getSource("cameras");
    if (source && "setData" in source) {
      (source as maplibregl.GeoJSONSource).setData(geojson as never);
    }
  }, [geojson]);

  // Rings over cameras with an open agent action. Recomputed whenever the
  // live feed pushes; setData is a no-op visually when ids are unchanged.
  const pendingGeojson = useMemo(
    () => {
      const ids = new Set(pendingCameraIds ?? []);
      if (ids.size === 0) return emptyCollection();
      return {
        type: "FeatureCollection" as const,
        features: cameras
          .filter((c) => ids.has(c.camera_id) && c.lat !== null && c.lon !== null)
          .map((c) => ({
            type: "Feature" as const,
            geometry: { type: "Point" as const, coordinates: [c.lon!, c.lat!] },
            properties: { camera_id: c.camera_id },
          })),
      };
    },
    [cameras, pendingCameraIds],
  );

  useEffect(() => {
    const source = mapRef.current?.getSource("pending");
    if (source && "setData" in source) {
      (source as maplibregl.GeoJSONSource).setData(pendingGeojson as never);
    }
  }, [pendingGeojson]);

  const disruptionGeojson = useMemo(
    () => ({
      type: "FeatureCollection" as const,
      features: (disruptions ?? [])
        .filter((d) => d.lat !== null && d.lon !== null)
        .map((d) => ({
          type: "Feature" as const,
          geometry: { type: "Point" as const, coordinates: [d.lon!, d.lat!] },
          properties: {
            disruption_id: d.disruption_id,
            name: d.road ?? d.disruption_id,
            color: SEVERITY_COLOR[d.severity ?? ""] ?? "#e0a83a",
          },
        })),
    }),
    [disruptions],
  );

  useEffect(() => {
    const source = mapRef.current?.getSource("disruptions");
    if (source && "setData" in source) {
      (source as maplibregl.GeoJSONSource).setData(disruptionGeojson as never);
    }
  }, [disruptionGeojson]);

  const bikeGeojson = useMemo(
    () => ({
      type: "FeatureCollection" as const,
      features: (bikes ?? [])
        .filter((d) => d.lat !== null && d.lon !== null)
        .map((d) => ({
          type: "Feature" as const,
          geometry: {
            type: "Polygon" as const,
            coordinates: dockSquare(d.lon!, d.lat!),
          },
          properties: { dock_id: d.dock_id, name: d.common_name, color: dockColor(d) },
        })),
    }),
    [bikes],
  );

  useEffect(() => {
    const source = mapRef.current?.getSource("bike-docks");
    if (source && "setData" in source) {
      (source as maplibregl.GeoJSONSource).setData(bikeGeojson as never);
    }
  }, [bikeGeojson]);

  const bikePointGeojson = useMemo(
    () => ({
      type: "FeatureCollection" as const,
      features: (bikes ?? [])
        .filter((d) => d.lat !== null && d.lon !== null)
        .map((d) => ({
          type: "Feature" as const,
          geometry: { type: "Point" as const, coordinates: [d.lon!, d.lat!] },
          properties: { dock_id: d.dock_id, name: d.common_name, color: dockColor(d) },
        })),
    }),
    [bikes],
  );

  useEffect(() => {
    const source = mapRef.current?.getSource("bike-dock-points");
    if (source && "setData" in source) {
      (source as maplibregl.GeoJSONSource).setData(bikePointGeojson as never);
    }
  }, [bikePointGeojson]);

  const roadStatusGeojson = useMemo(
    () => ({
      type: "FeatureCollection" as const,
      features: (roadStatus ?? [])
        .filter((road) => road.disrupted && road.envelope.length >= 4)
        .map((road) => ({
          type: "Feature" as const,
          geometry: { type: "Polygon" as const, coordinates: [road.envelope] },
          properties: {
            road_id: road.road_id,
            color: road.severity.toLowerCase() === "serious" || road.severity.toLowerCase() === "severe"
              ? "#e05555"
              : "#e0a83a",
          },
        })),
    }),
    [roadStatus],
  );

  useEffect(() => {
    const source = mapRef.current?.getSource("road-status");
    if (source && "setData" in source) {
      (source as maplibregl.GeoJSONSource).setData(roadStatusGeojson as never);
    }
  }, [roadStatusGeojson]);

  const carParkGeojson = useMemo(
    () => ({
      type: "FeatureCollection" as const,
      features: (carParks ?? [])
        .filter((park) => park.lat !== null && park.lon !== null)
        .map((park) => ({
          type: "Feature" as const,
          geometry: {
            type: "Polygon" as const,
            coordinates: dockSquare(park.lon!, park.lat!),
          },
          properties: {
            car_park_id: park.car_park_id,
            name: park.name,
            color: park.open ? "#c9a227" : "#e05555",
          },
        })),
    }),
    [carParks],
  );

  useEffect(() => {
    const source = mapRef.current?.getSource("car-parks");
    if (source && "setData" in source) {
      (source as maplibregl.GeoJSONSource).setData(carParkGeojson as never);
    }
  }, [carParkGeojson]);

  const chargeGeojson = useMemo(
    () => ({
      type: "FeatureCollection" as const,
      features: (chargeAlerts ?? []).map((point) => ({
        type: "Feature" as const,
        geometry: { type: "Point" as const, coordinates: [point.lon, point.lat] },
        properties: {
          charge_id: point.charge_id,
          name: point.name,
          color: point.status === "BLOCKED" ? "#e05555" : "#e0a83a",
        },
      })),
    }),
    [chargeAlerts],
  );

  useEffect(() => {
    const source = mapRef.current?.getSource("charge-faults");
    if (source && "setData" in source) {
      (source as maplibregl.GeoJSONSource).setData(chargeGeojson as never);
    }
  }, [chargeGeojson]);

  const busGeojson = useMemo(
    () => ({
      type: "FeatureCollection" as const,
      features: (buses ?? []).map((b) => ({
        type: "Feature" as const,
        geometry: { type: "Point" as const, coordinates: [b.lon, b.lat] },
        properties: { vehicle_id: b.vehicle_id, line: b.line_id, name: `Bus ${b.line_id}` },
      })),
    }),
    [buses],
  );

  useEffect(() => {
    const source = mapRef.current?.getSource("bus-gps");
    if (source && "setData" in source) {
      (source as maplibregl.GeoJSONSource).setData(busGeojson as never);
    }
  }, [busGeojson]);

  const busRouteGeojson = useMemo(
    () => ({
      type: "FeatureCollection" as const,
      features: busRoute && busRoute.paths.length > 0
        ? [{
            type: "Feature" as const,
            geometry: { type: "MultiLineString" as const, coordinates: busRoute.paths },
            properties: { line_id: busRoute.line_id },
          }]
        : [],
    }),
    [busRoute],
  );

  useEffect(() => {
    const map = mapRef.current;
    const source = map?.getSource("bus-route");
    if (!map || !source || !("setData" in source)) return;
    (source as maplibregl.GeoJSONSource).setData(busRouteGeojson as never);
    if (!busRoute || busRoute.paths.length === 0) return;
    const bounds = new maplibregl.LngLatBounds();
    for (const path of busRoute.paths) {
      for (const [lon, lat] of path) {
        if (Number.isFinite(lon) && Number.isFinite(lat)) bounds.extend([lon, lat]);
      }
    }
    if (!bounds.isEmpty()) {
      map.fitBounds(bounds, { padding: 48, maxZoom: 13, duration: 600 });
    }
  }, [busRoute, busRouteGeojson]);

  const responseGeojson = useMemo(
    () => ({
      type: "FeatureCollection" as const,
      features: responseRoute && responseRoute.length > 1
        ? [{
            type: "Feature" as const,
            geometry: { type: "LineString" as const, coordinates: responseRoute },
            properties: {},
          }]
        : [],
    }),
    [responseRoute],
  );

  useEffect(() => {
    const map = mapRef.current;
    const source = map?.getSource("response-route");
    if (!map || !source || !("setData" in source)) return;
    (source as maplibregl.GeoJSONSource).setData(responseGeojson as never);
  }, [responseGeojson]);

  useEffect(() => {
    const map = mapRef.current;
    if (!map || !responseKey || !responseRoute || responseRoute.length < 2) return;
    const bounds = new maplibregl.LngLatBounds();
    for (const [lon, lat] of responseRoute) {
      if (Number.isFinite(lon) && Number.isFinite(lat)) bounds.extend([lon, lat]);
    }
    if (!bounds.isEmpty()) {
      map.fitBounds(bounds, { padding: 48, maxZoom: 13, duration: 600 });
    }
    // Fit once per opened response. The polyline itself can gain points
    // when the driving route arrives, and that should not yank the map again
    // after the operator has panned. responseKey is the opened assignment.
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [responseKey]);

  // Rail line geometry: rebuilt when the (rarely fetched) geometry loads.
  const railGeojson = useMemo(
    () => ({
      type: "FeatureCollection" as const,
      features: (railLines ?? [])
        .filter((l) => l.paths.length > 0)
        .map((l) => ({
          type: "Feature" as const,
          geometry: {
            type: "MultiLineString" as const,
            coordinates: l.paths,
          },
          properties: { line_id: l.line_id, color: l.color },
        })),
    }),
    [railLines],
  );

  useEffect(() => {
    const source = mapRef.current?.getSource("rail-lines");
    if (source && "setData" in source) {
      (source as maplibregl.GeoJSONSource).setData(railGeojson as never);
    }
  }, [railGeojson]);

  const trainGeojson = useMemo(
    () => ({
      type: "FeatureCollection" as const,
      features: (trains ?? []).map((t) => ({
        type: "Feature" as const,
        geometry: { type: "Point" as const, coordinates: [t.lon, t.lat] },
        properties: {
          train_id: t.train_id,
          name: `${t.line_id} · ${t.station_name}`,
          color: railLineColor(railLines ?? [], t.line_id),
        },
      })),
    }),
    [trains, railLines],
  );

  useEffect(() => {
    const source = mapRef.current?.getSource("train-gps");
    if (source && "setData" in source) {
      (source as maplibregl.GeoJSONSource).setData(trainGeojson as never);
    }
  }, [trainGeojson]);

  const applianceGeojson = useMemo(
    () => ({
      type: "FeatureCollection" as const,
      features: (appliances ?? []).map((a) => ({
        type: "Feature" as const,
        geometry: { type: "Point" as const, coordinates: [a.lon, a.lat] },
        properties: {
          appliance_id: a.appliance_id,
          call_sign: a.call_sign,
          status: a.status,
          bearing: a.bearing,
        },
      })),
    }),
    [appliances],
  );

  useEffect(() => {
    const source = mapRef.current?.getSource("fleet-gps");
    if (source && "setData" in source) {
      (source as maplibregl.GeoJSONSource).setData(applianceGeojson as never);
    }
  }, [applianceGeojson]);

  const incidentGeojson = useMemo(
    () => ({
      type: "FeatureCollection" as const,
      features: (incidents ?? [])
        .filter((i) => i.status === "open")
        .map((i) => ({
          type: "Feature" as const,
          geometry: { type: "Point" as const, coordinates: [i.lon, i.lat] },
          properties: { incident_id: i.incident_id, type: i.type, name: i.address || i.type },
        })),
    }),
    [incidents],
  );

  useEffect(() => {
    const source = mapRef.current?.getSource("incidents");
    if (source && "setData" in source) {
      (source as maplibregl.GeoJSONSource).setData(incidentGeojson as never);
    }
  }, [incidentGeojson]);

  // White ring around the dock selected in the detail panel; fly to it once.
  const focusDockSigRef = useRef("");
  useEffect(() => {
    const map = mapRef.current;
    if (!map) return;
    const source = map.getSource("dock-focus");
    if (!source || !("setData" in source)) return;
    if (!focusDock || focusDock.lat === null || focusDock.lon === null) {
      (source as maplibregl.GeoJSONSource).setData(emptyCollection());
      focusDockSigRef.current = "";
      return;
    }
    const ring = dockSquare(focusDock.lon, focusDock.lat);
    (source as maplibregl.GeoJSONSource).setData({
      type: "FeatureCollection",
      features: [{
        type: "Feature",
        geometry: { type: "Polygon", coordinates: ring },
        properties: { dock_id: focusDock.dock_id },
      }],
    } as never);
    const sig = focusDock.dock_id;
    if (sig !== focusDockSigRef.current) {
      focusDockSigRef.current = sig;
      map.flyTo({
        center: [focusDock.lon, focusDock.lat],
        zoom: 15,
        speed: 1.2,
        essential: true,
      });
    }
  }, [focusDock]);

  // Raw evidence-coordinate focus (agent event whose entity left the live
  // snapshot — e.g. a route advisory's corridor hub): fly to it and ring it.
  const focusPointSigRef = useRef("");
  useEffect(() => {
    const map = mapRef.current;
    if (!map) return;
    const source = map.getSource("point-focus");
    if (!source || !("setData" in source)) return;
    if (!focusPoint) {
      (source as maplibregl.GeoJSONSource).setData(emptyCollection());
      focusPointSigRef.current = "";
      return;
    }
    (source as maplibregl.GeoJSONSource).setData({
      type: "FeatureCollection",
      features: [{
        type: "Feature",
        geometry: {
          type: "Polygon",
          coordinates: coordinateRing(focusPoint.lon, focusPoint.lat),
        },
        properties: {},
      }],
    } as never);
    const sig = `${focusPoint.lat},${focusPoint.lon}`;
    if (sig !== focusPointSigRef.current) {
      focusPointSigRef.current = sig;
      map.flyTo({
        center: [focusPoint.lon, focusPoint.lat],
        zoom: 15,
        speed: 1.2,
        essential: true,
      });
    }
  }, [focusPoint]);

  const focusEnvelopeSigRef = useRef("");
  useEffect(() => {
    const map = mapRef.current;
    if (!map) return;
    if (!focusEnvelope || focusEnvelope.length < 4) {
      focusEnvelopeSigRef.current = "";
      return;
    }
    const sig = focusEnvelope.map((pair) => pair.join(",")).join(";");
    if (sig === focusEnvelopeSigRef.current) return;
    focusEnvelopeSigRef.current = sig;
    const bounds = new maplibregl.LngLatBounds();
    for (const [lon, lat] of focusEnvelope) {
      if (Number.isFinite(lon) && Number.isFinite(lat)) bounds.extend([lon, lat]);
    }
    if (!bounds.isEmpty()) {
      map.fitBounds(bounds, { padding: 48, maxZoom: 13, duration: 600 });
    }
  }, [focusEnvelope]);

  // Fly to and mark the focused camera (agent-card click → map location).
  useEffect(() => {    const map = mapRef.current;
    if (!map) return;
    const focusSource = map.getSource("focus");
    if (!focusSource || !("setData" in focusSource)) return;
    const workzoneSource = map.getSource("workzone");
    const workzoneFeatures = (focusWorkzones ?? [])
      .filter((w) => w.lat !== null && w.lon !== null)
      .map((w) => ({
        type: "Feature" as const,
        geometry: { type: "Point" as const, coordinates: [w.lon!, w.lat!] },
        properties: { disruption_id: w.disruption_id },
      }));
    if (workzoneSource && "setData" in workzoneSource) {
      (workzoneSource as maplibregl.GeoJSONSource).setData({
        type: "FeatureCollection",
        features: workzoneFeatures,
      } as never);
    }
    if (!focusCamera || focusCamera.lat === null || focusCamera.lon === null) {
      (focusSource as maplibregl.GeoJSONSource).setData(emptyCollection());
      lastFocusSigRef.current = "";
      return;
    }
    (focusSource as maplibregl.GeoJSONSource).setData({
      type: "FeatureCollection",
      features: [{
        type: "Feature",
        geometry: { type: "Point", coordinates: [focusCamera.lon, focusCamera.lat] },
        properties: { camera_id: focusCamera.camera_id },
      }],
    });
    // Fault events ring red; everything else keeps the neutral accent blue.
    map.setPaintProperty(
      "camera-focus",
      "circle-stroke-color",
      focusFault ? "#e05555" : "#4da3ff",
    );
    // Re-frame only when the focused target actually changed — never on
    // every snapshot push, or panning away would be impossible.
    const sig = `${focusCamera.camera_id}:${workzoneFeatures.map((f) => f.properties.disruption_id).join(",")}`;
    const changed = sig !== lastFocusSigRef.current;
    lastFocusSigRef.current = sig;
    if (!changed) return;
    if (workzoneFeatures.length > 0) {
      const bounds = new maplibregl.LngLatBounds(
        [focusCamera.lon, focusCamera.lat],
        [focusCamera.lon, focusCamera.lat],
      );
      for (const f of workzoneFeatures) {
        const [lon, lat] = f.geometry.coordinates;
        bounds.extend([lon, lat]);
      }
      map.fitBounds(bounds, { padding: 100, maxZoom: 15, duration: 1500 });
    } else {
      map.flyTo({
        center: [focusCamera.lon, focusCamera.lat],
        zoom: 14,
        speed: 1.2,
        essential: true,
      });
    }
  }, [focusCamera, focusFault, focusWorkzones]);

  return (
    <>
      <div ref={container} className="maplibregl-map" aria-label="Camera current-state map" />
      {hover ? (
        <div className="map-hover" style={{ left: hover.x, top: hover.y }}>
          {hover.label}
        </div>
      ) : null}
    </>
  );
}

function addClusterLayers(
  map: MapLibreMap,
  source: string,
  clusterId: string,
  countId: string,
  color: string,
) {
  map.addLayer({
    id: clusterId,
    type: "circle",
    source,
    filter: ["has", "point_count"],
    maxzoom: CLUSTER_MAX_ZOOM + 0.1,
    paint: {
      "circle-color": color,
      "circle-radius": ["step", ["get", "point_count"], 14, 25, 18, 80, 24],
      "circle-opacity": 0.82,
      "circle-stroke-width": 1.5,
      "circle-stroke-color": "#0b0f14",
    },
  });
  map.addLayer({
    id: countId,
    type: "symbol",
    source,
    filter: ["has", "point_count"],
    maxzoom: CLUSTER_MAX_ZOOM + 0.1,
    layout: {
      "text-field": ["get", "point_count_abbreviated"],
      "text-font": ["Noto Sans Regular"],
      "text-size": 11,
    },
    paint: {
      "text-color": "#ffffff",
      "text-halo-color": "#0b0f14",
      "text-halo-width": 1,
    },
  });
}

function bindClusterZoom(map: MapLibreMap, layerId: string, sourceId: string) {
  map.on("click", layerId, (event) => {
    const feature = event.features?.[0];
    const clusterId = feature?.properties?.cluster_id;
    const source = map.getSource(sourceId);
    if (!feature || feature.geometry.type !== "Point" || typeof clusterId !== "number") return;
    if (!source || !("getClusterExpansionZoom" in source)) return;
    const center = feature.geometry.coordinates as [number, number];
    void (source as maplibregl.GeoJSONSource).getClusterExpansionZoom(clusterId).then((zoom) => {
      map.easeTo({
        center,
        zoom,
      });
    });
  });
}

function hoverLabel(properties: Record<string, unknown>, layerId: string): string {
  if (typeof properties.point_count === "number") {
    if (layerId.startsWith("camera")) return `${properties.point_count} cameras`;
    if (layerId.startsWith("bus")) return `${properties.point_count} buses`;
    if (layerId.startsWith("bike")) return `${properties.point_count} docks`;
    return `${properties.point_count} sites`;
  }
  if (typeof properties.name === "string" && properties.name) return properties.name;
  if (typeof properties.common_name === "string" && properties.common_name) return properties.common_name;
  if (typeof properties.call_sign === "string" && properties.call_sign) return properties.call_sign;
  if (typeof properties.disruption_id === "string") return properties.disruption_id;
  if (typeof properties.incident_id === "string") return properties.incident_id;
  if (typeof properties.train_id === "string") return properties.train_id;
  return "";
}

function applyLayerVisibility(map: MapLibreMap, layers: MapLayerState) {
  for (const [key, ids] of Object.entries(LAYER_MAP_IDS) as [
    Exclude<keyof MapLayerState, "cameraFreshness">,
    string[],
  ][]) {
    const visibility = layers[key] ? "visible" : "none";
    for (const id of ids) {
      if (map.getLayer(id)) map.setLayoutProperty(id, "visibility", visibility);
    }
  }
}

function emptyCollection() {
  return { type: "FeatureCollection" as const, features: [] };
}
