import type { CityBus } from "@streamhouse/types";

function fmtEta(s: number | null): string {
  if (s === null) return "—";
  if (s < 45) return "due";
  return `${Math.round(s / 60)} min`;
}

export function BusDetail({
  bus,
  routeName,
  routeStatus,
  onClose,
}: {
  bus: CityBus;
  routeName?: string | null;
  routeStatus?: "loading" | "missing";
  onClose: () => void;
}) {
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
      {bus.stop_name && (
        <div className="kv"><span className="k">approaching</span><span>{bus.stop_name}</span></div>
      )}
      <div className="kv">
        <span className="k">position</span>
        <span>
          {bus.lat.toFixed(5)}, {bus.lon.toFixed(5)}
          {bus.bearing !== null ? ` · ${bus.bearing}°` : ""}
        </span>
      </div>
      {bus.time_to_station_s !== null && (
        <div className="kv"><span className="k">eta</span><span>{fmtEta(bus.time_to_station_s)}</span></div>
      )}
      <div className="kv">
        <span className="k">route</span>
        <span>
          {routeName
            ? `${routeName} drawn`
            : routeStatus === "missing"
              ? "no route published"
              : "loading route"}
        </span>
      </div>
      <div className="kv" style={{ marginTop: 8 }}>
        <span className="k" style={{ fontSize: 10 }}>
          {bus.source === "arrivals" || (bus.source !== "bods" && bus.time_to_station_s !== null)
            ? "Position derived from TfL bus arrivals at central interchanges (not raw GPS)"
            : bus.time_to_station_s !== null
              ? "Real GPS position via the DfT Bus Open Data Service (SIRI-VM). Countdown is TfL time to the named stop"
              : "Real GPS position via the DfT Bus Open Data Service (SIRI-VM)"}{" "}
          · Contains TfL Open Data
        </span>
      </div>
    </>
  );
}
