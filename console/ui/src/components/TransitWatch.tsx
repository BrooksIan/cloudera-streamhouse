import { useEffect, useState } from "react";
import type { CityLineDisruption, CityStationDisruption, CityTransitLine } from "@streamhouse/types";
import { askTransit, type McpAsk } from "../api";
import { McpAnswer } from "./McpAnswer";

const KIND_ORDER = ["Part Closure", "Interchange Message", "Information"];

function kindRank(kind: string): number {
  const index = KIND_ORDER.indexOf(kind);
  return index === -1 ? KIND_ORDER.length : index;
}

/** Line status plus the station notices that line status does not carry. */
export function TransitWatch({
  transit,
  lineDisruptions,
  stationDisruptions,
}: {
  transit: CityTransitLine[];
  lineDisruptions: CityLineDisruption[];
  stationDisruptions: CityStationDisruption[];
}) {
  const [selectedId, setSelectedId] = useState<string | null>(null);
  const [asking, setAsking] = useState(false);
  const [answer, setAnswer] = useState<McpAsk | null>(null);
  const disrupted = transit.filter((line) => line.disrupted);
  const rail = disrupted.filter((line) => line.mode !== "bus");
  const buses = disrupted.filter((line) => line.mode === "bus");
  const openLines = [...transit]
    .filter((line) => line.mode !== "bus")
    .sort((a, b) => a.line_name.localeCompare(b.line_name));
  const selected = openLines.find((line) => line.line_id === selectedId) ?? null;
  const stations = [...stationDisruptions].sort((a, b) => {
    const rank = kindRank(a.kind) - kindRank(b.kind);
    return rank !== 0 ? rank : a.station.localeCompare(b.station);
  });
  const lineStatus = [
    ...rail.map((line) => `${line.line_name}: ${line.status}`),
    buses.length > 0 ? `${buses.length} bus routes disrupted` : "",
  ].filter(Boolean).join(" · ");

  useEffect(() => {
    setAnswer(null);
  }, [selectedId]);

  const ask = async () => {
    if (!selected) return;
    setAsking(true);
    setAnswer(await askTransit(selected.line_id));
    setAsking(false);
  };

  return (
    <aside className="semantics-banner transit-watch">
      <p>
        <strong>Line status</strong>
        {" · "}
        {lineStatus || "Good service on the tracked lines"}
      </p>
      <div className="transit-lines">
        <strong>Open a rail line</strong>
        <ul>
          {openLines.map((line) => (
            <li key={line.line_id}>
              <button
                type="button"
                className={selectedId === line.line_id ? "active" : ""}
                onClick={() => setSelectedId(line.line_id)}
              >
                {line.line_name}
                {" · "}
                {line.status}
              </button>
            </li>
          ))}
        </ul>
      </div>
      {selected && (
        <div className="transit-line-detail">
          <p>
            <strong>{selected.line_name}</strong>
            {" · "}
            {selected.status}
            {selected.reason ? ` · ${selected.reason}` : ""}
          </p>
          <button className="mcp-ask" disabled={asking} onClick={() => void ask()}>
            {asking ? "Asking…" : "Ask about this line"}
          </button>
          {answer && (
            <McpAnswer
              answer={answer}
              summary={
                answer.ok === false
                  ? ""
                  : `${answer.line_name ?? selected.line_name}: ${answer.status ?? selected.status}${answer.reason ? ` · ${answer.reason}` : ""}`
              }
            />
          )}
        </div>
      )}
      <div className="transit-stations">
        <strong>Line notices</strong>
        {lineDisruptions.length === 0 ? (
          <p>None.</p>
        ) : (
          <ul>
            {lineDisruptions.map((row) => (
              <li key={row.disruption_id}>
                <span>{row.category}</span>
                {row.lines ? ` · ${row.lines}` : ""}
                {" · "}
                {row.description}
              </li>
            ))}
          </ul>
        )}
      </div>
      <div className="transit-stations">
        <strong>Stations</strong>
        {stations.length === 0 ? (
          <p>No station notices.</p>
        ) : (
          <ul>
            {stations.map((row) => (
              <li key={row.disruption_id}>
                <span>{row.station}</span>
                {" · "}
                <span>{row.kind}</span>
                {" · "}
                {row.description}
              </li>
            ))}
          </ul>
        )}
      </div>
    </aside>
  );
}
