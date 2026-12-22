import type { CityLineDisruption, CityStationDisruption, CityTransitLine } from "@streamhouse/types";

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
  const disrupted = transit.filter((line) => line.disrupted);
  const rail = disrupted.filter((line) => line.mode !== "bus");
  const buses = disrupted.filter((line) => line.mode === "bus");
  const stations = [...stationDisruptions].sort((a, b) => {
    const rank = kindRank(a.kind) - kindRank(b.kind);
    return rank !== 0 ? rank : a.station.localeCompare(b.station);
  });
  const lineStatus = [
    ...rail.map((line) => `${line.line_name}: ${line.status}`),
    buses.length > 0 ? `${buses.length} bus routes disrupted` : "",
  ].filter(Boolean).join(" · ");

  return (
    <aside className="semantics-banner transit-watch">
      <p>
        <strong>Line status</strong>
        {" · "}
        {lineStatus || "Good service on the tracked lines"}
      </p>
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
