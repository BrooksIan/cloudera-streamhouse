import { useState } from "react";
import {
  ALL_LAYERS,
  DUTY_LAYERS,
  MOBILITY_LAYERS,
  presetOf,
  type MapLayerState,
} from "../mapLayers";

export type MapLayerCounts = {
  cameras: number;
  pending: number;
  disruptions: number;
  roadStatus: number;
  bikes: number;
  carParks: number;
  charge: number;
  buses: number;
  trains: number;
  appliances: number;
  incidents: number;
};

const ROWS: {
  key: Exclude<keyof MapLayerState, "cameraFreshness">;
  label: string;
  swatch: string;
  count?: keyof MapLayerCounts;
}[] = [
  { key: "cameras", label: "Cameras", swatch: "#e05555", count: "cameras" },
  { key: "pending", label: "Pending rings", swatch: "#e0a83a", count: "pending" },
  { key: "disruptions", label: "Road works", swatch: "#e0a83a", count: "disruptions" },
  { key: "roadStatus", label: "Road envelopes", swatch: "#e05555", count: "roadStatus" },
  { key: "bikes", label: "Bike docks", swatch: "#4da3ff", count: "bikes" },
  { key: "carParks", label: "Car parks", swatch: "#c9a227", count: "carParks" },
  { key: "charge", label: "Charge points", swatch: "#e0a83a", count: "charge" },
  { key: "buses", label: "Buses", swatch: "#b07cff", count: "buses" },
  { key: "busRoute", label: "Open bus route", swatch: "#b07cff" },
  { key: "rail", label: "Rail lines", swatch: "#7d8b9a" },
  { key: "trains", label: "Trains", swatch: "#4da3ff", count: "trains" },
  { key: "appliances", label: "Fire appliances", swatch: "#e63946", count: "appliances" },
  { key: "incidents", label: "Incidents", swatch: "#e63946", count: "incidents" },
  { key: "responseRoute", label: "Response route", swatch: "#e63946" },
];

export function MapLayers({
  layers,
  counts,
  onChange,
}: {
  layers: MapLayerState;
  counts: MapLayerCounts;
  onChange: (next: MapLayerState) => void;
}) {
  const [open, setOpen] = useState(false);
  const preset = presetOf(layers);

  const setLayer = (key: Exclude<keyof MapLayerState, "cameraFreshness">, value: boolean) => {
    onChange({ ...layers, [key]: value });
  };

  return (
    <div className="map-layers">
      <div className="map-layers-bar">
        <button
          type="button"
          className={`map-layers-toggle ${open ? "active" : ""}`}
          onClick={() => setOpen((value) => !value)}
          aria-expanded={open}
        >
          LAYERS
        </button>
        <button
          type="button"
          className={preset === "duty" ? "active" : ""}
          onClick={() => onChange({ ...DUTY_LAYERS, cameraFreshness: { ...DUTY_LAYERS.cameraFreshness } })}
        >
          DUTY
        </button>
        <button
          type="button"
          className={preset === "mobility" ? "active" : ""}
          onClick={() => onChange({ ...MOBILITY_LAYERS, cameraFreshness: { ...MOBILITY_LAYERS.cameraFreshness } })}
        >
          MOBILITY
        </button>
        <button
          type="button"
          className={preset === "all" ? "active" : ""}
          onClick={() => onChange({ ...ALL_LAYERS, cameraFreshness: { ...ALL_LAYERS.cameraFreshness } })}
        >
          ALL
        </button>
      </div>
      {!open && (
        <div className="map-legend" aria-label="Visible map layers">
          {ROWS.filter((row) => layers[row.key]).map((row) => (
            <span key={row.key} className="map-legend-item" title={row.label}>
              <span className="map-layers-swatch" style={{ background: row.swatch }} />
              {row.label}
            </span>
          ))}
        </div>
      )}
      {open && (
        <div className="map-layers-panel">
          {ROWS.map((row) => (
            <label key={row.key} className="map-layers-row">
              <input
                type="checkbox"
                checked={layers[row.key]}
                onChange={(event) => setLayer(row.key, event.target.checked)}
              />
              <span className="map-layers-swatch" style={{ background: row.swatch }} />
              <span>{row.label}</span>
              {row.count ? <span className="map-layers-count">{counts[row.count]}</span> : null}
            </label>
          ))}
          <div className="map-layers-freshness">
            <span>Camera state</span>
            {(["fresh", "stale", "dead"] as const).map((state) => (
              <label key={state} className="map-layers-row">
                <input
                  type="checkbox"
                  checked={layers.cameraFreshness[state]}
                  disabled={!layers.cameras}
                  onChange={(event) =>
                    onChange({
                      ...layers,
                      cameraFreshness: {
                        ...layers.cameraFreshness,
                        [state]: event.target.checked,
                      },
                    })
                  }
                />
                <span>{state}</span>
              </label>
            ))}
          </div>
        </div>
      )}
    </div>
  );
}
