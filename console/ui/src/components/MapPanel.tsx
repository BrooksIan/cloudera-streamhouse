import { useEffect, useMemo, useRef } from "react";
import maplibregl, { type Map as MapLibreMap } from "maplibre-gl";
import type { CameraView } from "@streamhouse/types";

const STATE_COLOR: Record<CameraView["freshness"], string> = {
  fresh: "#3fb96f",
  stale: "#e0a83a",
  dead: "#e05555",
};

const DEMO_STYLE = "https://demotiles.maplibre.org/style.json";

export function MapPanel({
  cameras,
  onSelect,
}: {
  cameras: CameraView[];
  onSelect: (cameraId: string) => void;
}) {
  const container = useRef<HTMLDivElement>(null);
  const mapRef = useRef<MapLibreMap | null>(null);

  useEffect(() => {
    if (!container.current || mapRef.current) return;
    const map = new maplibregl.Map({
      container: container.current,
      style: DEMO_STYLE,
      center: [-0.1, 51.5],
      zoom: 10,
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

  return <div ref={container} className="maplibregl-map" aria-label="Camera current-state map" />;
}

function emptyCollection() {
  return { type: "FeatureCollection" as const, features: [] };
}
