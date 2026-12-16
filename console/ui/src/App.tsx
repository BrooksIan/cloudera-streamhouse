import { useEffect, useMemo, useState } from "react";
import type { AgentAction, CameraView, StateSnapshot } from "@streamhouse/types";
import { MapPanel } from "./components/MapPanel";
import { CameraDetail } from "./components/CameraDetail";
import { FreshnessStrip } from "./components/FreshnessStrip";
import { AgentFeed } from "./components/AgentFeed";
import { useConsoleState } from "./api";

/** Max pulsing rings on the map: the N most-stale pending breaches. */
const MAP_PENDING_CAP = 25;

export function App() {
  const { snapshot, agentActions, hitlEnforced } = useConsoleState();
  const [selected, setSelected] = useState<string | null>(null);

  const selectedCamera: CameraView | null = useMemo(
    () => snapshot?.cameras.find((c) => c.camera_id === selected) ?? null,
    [snapshot, selected],
  );

  // Ring only the worst breaches: full backlog (~186 cameras) drowns the map.
  // Rank by staleness from the action's evidence bag, dead first.
  const pendingCameraIds = useMemo(() => {
    const staleness = (evidence: string): number => {
      try {
        return JSON.parse(evidence).staleness_ms ?? -1;
      } catch {
        return -1;
      }
    };
    return agentActions
      .filter((a) => a.status === "PENDING_APPROVAL")
      .sort((a, b) => staleness(b.evidence) - staleness(a.evidence))
      .slice(0, MAP_PENDING_CAP)
      .map((a) => a.camera_id);
  }, [agentActions]);

  return (
    <>
      <header className="header">
        <h1>STREAMHOUSE · CITY CURRENT-STATE BOARD</h1>
        <span className="context-chip" title="Open-Meteo current conditions, fused into the streamhouse">
          {snapshot?.weather
            ? `${snapshot.weather.temperature_c?.toFixed(1) ?? "–"}°C · ${snapshot.weather.precipitation_mm?.toFixed(1) ?? "0"} mm/h · ${Math.round(snapshot.weather.wind_kph ?? 0)} km/h`
            : "weather …"}
        </span>
        <span className="context-chip" title="TfL daily air-quality forecast band">
          AIR {snapshot?.air?.forecast_band?.toUpperCase() ?? "…"}
        </span>
        <span className="context-chip" title="Active TfL road disruptions in the current-state store">
          DISRUPTIONS {snapshot ? snapshot.disruptions.length : "…"}
        </span>
        <span className="sla-clock">
          SLA: fresh ≤ {snapshot ? Math.round(snapshot.freshnessSlaMs / 60_000) : 10} min
        </span>
        <span className="live">{snapshot ? "● LIVE" : "○ connecting…"}</span>
      </header>
      <div className="main">
        <div className="map-panel">
          <MapPanel
            cameras={snapshot?.cameras ?? []}
            onSelect={setSelected}
            focusCamera={selectedCamera}
            pendingCameraIds={pendingCameraIds}
            disruptions={snapshot?.disruptions ?? []}
          />
        </div>
        {selectedCamera && (
          <aside className="detail">
            <CameraDetail camera={selectedCamera} onClose={() => setSelected(null)} />
          </aside>
        )}
        <aside className="feed">
          <AgentFeed
            actions={agentActions}
            onLocate={(cameraId) => setSelected(cameraId)}
            hitlEnforced={hitlEnforced}
          />
        </aside>
      </div>
      <footer className="freshness-strip">
        <FreshnessStrip stats={snapshot?.stats ?? null} />
      </footer>
    </>
  );
}

export type { StateSnapshot, AgentAction };
