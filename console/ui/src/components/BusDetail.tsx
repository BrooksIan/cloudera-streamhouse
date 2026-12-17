import type { CityBus } from "@streamhouse/types";

function fmtEta(s: number | null): string {
  if (s === null) return "—";
  if (s < 45) return "due";
  return `${Math.round(s / 60)} min`;
}

export function BusDetail({ bus, onClose }: { bus: CityBus; onClose: () => void }) {
  return (
    <>
      <h2>
        Live bus{" "}
        <button className="ghost" style={{ float: "right", font: "inherit", cursor: "pointer", color: "inherit", background: "none", border: "none" }} onClick={onClose}>
          ✕
        </button>
      </h2>
      <div className="kv"><span className="k">vehicle</span><span>{bus.vehicle_id}</span></div>
      <div className="kv"><span className="k">line</span><span>{bus.line_id || "—"}</span></div>
      <div className="kv"><span className="k">destination</span><span>{bus.destination || "—"}</span></div>
      <div className="kv"><span className="k">approaching</span><span>{bus.stop_name}</span></div>
      <div className="kv"><span className="k">eta</span><span>{fmtEta(bus.time_to_station_s)}</span></div>
      <div className="kv"><span className="k">bearing</span><span>{bus.bearing !== null ? `${bus.bearing}°` : "—"}</span></div>
      <div className="kv" style={{ marginTop: 8 }}>
        <span className="k" style={{ fontSize: 10 }}>
          Position derived from TfL bus arrivals at central interchanges (not raw GPS) · Contains TfL Open Data
        </span>
      </div>
    </>
  );
}
