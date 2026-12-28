import { useEffect, useState } from "react";
import type { CityCorridorCase } from "@streamhouse/types";
import { askCorridor, type McpAsk } from "../api";
import { McpAnswer } from "./McpAnswer";

function flags(row: CityCorridorCase): string {
  const bits = [
    row.severity,
    row.blind ? "no fresh camera" : `${row.fresh_camera_count} fresh cameras`,
    row.disruption_count > 0 ? `${row.disruption_count} works` : "no linked works",
    row.closure_count > 0 ? `${row.closure_count} closures` : "",
    row.fire_crossing ? "fire route crosses" : "",
  ].filter(Boolean);
  return bits.join(" · ");
}

/** Duty inbox: one open case per watched road that is not Good. */
export function CaseInbox({
  cases,
  selectedId,
  onOpen,
  onCamera,
}: {
  cases: CityCorridorCase[];
  selectedId: string | null;
  onOpen: (row: CityCorridorCase) => void;
  onCamera: (cameraId: string) => void;
}) {
  const selected = cases.find((row) => row.case_id === selectedId) ?? null;
  const [asking, setAsking] = useState(false);
  const [answer, setAnswer] = useState<McpAsk | null>(null);

  useEffect(() => {
    setAnswer(null);
  }, [selectedId]);

  const ask = async () => {
    if (!selected) return;
    setAsking(true);
    // Iceberg corridor history is keyed by appliance, not the watched-road
    // case id. The post-mortem call still returns the governed MCP payload.
    setAnswer(await askCorridor());
    setAsking(false);
  };

  return (
    <aside className="semantics-banner case-inbox">
      <p>
        <strong>Duty cases</strong>
        {" · "}
        {cases.length === 0 ? "No watched road is disrupted" : `${cases.length} open`}
      </p>
      {cases.length === 0 ? null : (
        <ul className="case-list">
          {cases.map((row) => (
            <li key={row.case_id}>
              <button
                className={`case-open ${selectedId === row.case_id ? "active" : ""}`}
                onClick={() => onOpen(row)}
              >
                <strong>{row.name}</strong>
                {" · "}
                {flags(row)}
              </button>
            </li>
          ))}
        </ul>
      )}
      {selected && (
        <div className="case-detail">
          <p>
            <strong>{selected.name}</strong>
            {" · "}
            {selected.camera_count} cameras, {selected.dead_camera_count} dead
          </p>
          {selected.disruptions.length > 0 && (
            <ul>
              {selected.disruptions.map((disruption) => (
                <li key={disruption.disruption_id}>
                  {disruption.road ?? disruption.disruption_id}
                  {disruption.severity ? ` · ${disruption.severity}` : ""}
                  {disruption.has_closures ? " · closure" : ""}
                </li>
              ))}
            </ul>
          )}
          <button className="mcp-ask" disabled={asking} onClick={() => void ask()}>
            {asking ? "Asking…" : "Ask about this corridor"}
          </button>
          {answer && (
            <McpAnswer
              answer={answer}
              summary={answer.ok === false ? "" : (answer.headline ?? `${answer.count ?? 0} corridor verdicts`)}
            />
          )}
          {selected.cameras.length > 0 && (
            <ul>
              {selected.cameras.map((camera) => (
                <li key={camera.camera_id}>
                  <button className="case-camera" onClick={() => onCamera(camera.camera_id)}>
                    {camera.common_name}
                    {" · "}
                    {camera.freshness}
                  </button>
                </li>
              ))}
            </ul>
          )}
        </div>
      )}
    </aside>
  );
}
