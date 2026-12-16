import type { CityBikeDock } from "@streamhouse/types";
import { dockState } from "./MapPanel";

function occupancy(dock: CityBikeDock): string {
  if (dock.bikes === null || dock.total_docks === null || dock.total_docks === 0) return "—";
  return `${Math.round((dock.bikes / dock.total_docks) * 100)}%`;
}

export function DockDetail({ dock, onClose }: { dock: CityBikeDock; onClose: () => void }) {
  const state = dockState(dock);
  return (
    <>
      <h2>
        Docking station{" "}
        <button className="ghost" style={{ float: "right", font: "inherit", cursor: "pointer", color: "inherit", background: "none", border: "none" }} onClick={onClose}>
          ✕
        </button>
      </h2>
      <div className="kv"><span className="k">id</span><span>{dock.dock_id}</span></div>
      <div className="kv"><span className="k">name</span><span>{dock.common_name}</span></div>
      <div className="kv">
        <span className="k">state</span>
        <span
          style={{
            color: state === "EMPTY" || state === "FULL" ? "#e05555" : state === "AVAILABLE" ? "#3fb96f" : "#e0a83a",
            fontWeight: 700,
          }}
        >
          {state}
        </span>
      </div>
      <div className="kv"><span className="k">bikes available</span><span>{dock.bikes ?? "—"}</span></div>
      <div className="kv"><span className="k">free docks</span><span>{dock.empty_docks ?? "—"}</span></div>
      <div className="kv"><span className="k">total docks</span><span>{dock.total_docks ?? "—"}</span></div>
      <div className="kv"><span className="k">occupancy</span><span>{occupancy(dock)}</span></div>
      <div className="kv"><span className="k">installed</span><span>{String(dock.installed)}</span></div>
      <div className="kv" style={{ marginTop: 8 }}>
        <span className="k" style={{ fontSize: 10 }}>
          Contains TfL Open Data (BikePoints)
        </span>
      </div>
    </>
  );
}
