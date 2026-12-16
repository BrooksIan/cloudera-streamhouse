import { useEffect, useMemo, useState } from "react";
import type { AgentAction, CameraView, StateSnapshot } from "@streamhouse/types";
import { MapPanel } from "./components/MapPanel";
import { CameraDetail } from "./components/CameraDetail";
import { FreshnessStrip } from "./components/FreshnessStrip";
import { AgentFeed } from "./components/AgentFeed";
import { useConsoleState } from "./api";

export function App() {
  const { snapshot, agentActions, hitlEnforced } = useConsoleState();
  const [selected, setSelected] = useState<string | null>(null);

  const selectedCamera: CameraView | null = useMemo(
    () => snapshot?.cameras.find((c) => c.camera_id === selected) ?? null,
    [snapshot, selected],
  );

  const pendingCameraIds = useMemo(
    () => agentActions.filter((a) => a.status === "PENDING_APPROVAL").map((a) => a.camera_id),
    [agentActions],
  );

  return (
    <>
      <header className="header">
        <h1>STREAMHOUSE · CITY CURRENT-STATE BOARD</h1>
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
