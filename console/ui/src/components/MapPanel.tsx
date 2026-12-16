import { useEffect, useMemo, useRef } from "react";
import maplibregl, { type Map as MapLibreMap } from "maplibre-gl";
import type { CameraView } from "@streamhouse/types";

const STATE_COLOR: Record<CameraView["freshness"], string> = {
  fresh: "#3fb96f",
  stale: "#e0a83a",
  dead: "#e05555",
};

// OpenFreeMap Liberty: proper city detail (streets, boroughs, POIs), free,
// no token. Camera dots overlay the TLRN road network they sit on.
const LONDON_STYLE = "https://tiles.openfreemap.org/styles/liberty";
const LONDON_CENTER: [number, number] = [-0.105, 51.507];
const LONDON_ZOOM = 10.2;

export function MapPanel({
  cameras,
  onSelect,
  focusCamera,
}: {
  cameras: CameraView[];
  onSelect: (cameraId: string) => void;
  /** Camera the rest of the UI is looking at (agent-card click); the map
   *  flies to it and marks it. */
  focusCamera?: CameraView | null;
}) {
  const container = useRef<HTMLDivElement>(null);
  const mapRef = useRef<MapLibreMap | null>(null);

  useEffect(() => {
    if (!container.current || mapRef.current) return;
    const map = new maplibregl.Map({
      container: container.current,
      style: LONDON_STYLE,
      center: LONDON_CENTER,
      zoom: LONDON_ZOOM,
    });
    map.on("load", () => {
      map.addSource("cameras", { type: "geojson", data: emptyCollection() });
      map.addLayer({
        id: "camera-dots",
        type: "circle",
        source: "cameras",
        paint: {
          "circle-radius": 4,
          "circle-color": ["get", "color"],
          "circle-stroke-width": 0.5,
          "circle-stroke-color": "#0b0f14",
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
      map.on("click", "camera-dots", (event) => {
        const id = event.features?.[0]?.properties?.camera_id;
        if (typeof id === "string") onSelect(id);
      });
    });
    mapRef.current = map;
    return () => {
      map.remove();
      mapRef.current = null;
    };
  }, [onSelect]);

  const geojson = useMemo(
    () => ({
      type: "FeatureCollection" as const,
      features: cameras
        .filter((c) => c.lat !== null && c.lon !== null)
        .map((c) => ({
          type: "Feature" as const,
          geometry: { type: "Point" as const, coordinates: [c.lon!, c.lat!] },
          properties: { camera_id: c.camera_id, color: STATE_COLOR[c.freshness] },
        })),
    }),
    [cameras],
  );

  useEffect(() => {
    const source = mapRef.current?.getSource("cameras");
    if (source && "setData" in source) {
      (source as maplibregl.GeoJSONSource).setData(geojson as never);
    }
  }, [geojson]);

  // Fly to and mark the focused camera (agent-card click → map location).
  useEffect(() => {
    const map = mapRef.current;
    if (!map) return;
    const focusSource = map.getSource("focus");
    if (!focusSource || !("setData" in focusSource)) return;
    if (!focusCamera || focusCamera.lat === null || focusCamera.lon === null) {
      (focusSource as maplibregl.GeoJSONSource).setData(emptyCollection());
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
    map.flyTo({
      center: [focusCamera.lon, focusCamera.lat],
      zoom: 14,
      speed: 1.2,
      essential: true,
    });
  }, [focusCamera]);

  return <div ref={container} className="maplibregl-map" aria-label="Camera current-state map" />;
}

function emptyCollection() {
  return { type: "FeatureCollection" as const, features: [] };
}
