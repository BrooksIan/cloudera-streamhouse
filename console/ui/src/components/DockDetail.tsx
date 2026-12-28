import { useEffect, useState } from "react";
import type { CityBikeDock } from "@streamhouse/types";
import { askDock, type McpAsk } from "../api";
import { dockState } from "./MapPanel";
import { McpAnswer } from "./McpAnswer";

function occupancy(dock: CityBikeDock): string {
  if (dock.bikes === null || dock.total_docks === null || dock.total_docks === 0) return "—";
  return `${Math.round((dock.bikes / dock.total_docks) * 100)}%`;
}

export function DockDetail({ dock, onClose }: { dock: CityBikeDock; onClose: () => void }) {
  const state = dockState(dock);
  const [asking, setAsking] = useState(false);
  const [answer, setAnswer] = useState<McpAsk | null>(null);

  useEffect(() => {
    setAnswer(null);
  }, [dock.dock_id]);

  const ask = async () => {
    setAsking(true);
    setAnswer(await askDock(dock.dock_id));
    setAsking(false);
  };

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
      <button className="ask" disabled={asking} onClick={ask}>
        {asking ? "Asking…" : "Ask about this dock"}
      </button>
      {answer && (
        <McpAnswer
          answer={answer}
          summary={
            answer.ok === false
              ? ""
              : `${answer.common_name ?? dock.common_name}: ${answer.bikes ?? "—"} bikes, ${typeof answer.empty_docks === "number" ? answer.empty_docks : "—"} free docks`
          }
        />
      )}
      <div className="kv" style={{ marginTop: 8 }}>
        <span className="k" style={{ fontSize: 10 }}>
          Contains TfL Open Data (BikePoints)
        </span>
      </div>
    </>
  );
}
