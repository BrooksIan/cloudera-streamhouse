import type { CityRoadStatus } from "@streamhouse/types";

function severityRank(severity: string): number {
  const value = severity.toLowerCase();
  if (value === "severe" || value === "closure") return 0;
  if (value === "serious") return 1;
  if (value === "moderate") return 2;
  if (value === "minimal") return 3;
  if (value === "good") return 5;
  return 4;
}

/** TfL watched-road severity. Disrupted corridors are listed first. */
export function RoadStatusWatch({ roads }: { roads: CityRoadStatus[] }) {
  const ordered = [...roads].sort((a, b) => {
    const rank = severityRank(a.severity) - severityRank(b.severity);
    return rank !== 0 ? rank : a.name.localeCompare(b.name);
  });
  const disrupted = ordered.filter((road) => road.disrupted);
  return (
    <aside className="semantics-banner road-status-watch">
      <p>
        <strong>Road status</strong>
        {" · "}
        {disrupted.length === 0
          ? `Good service on ${roads.length} watched roads`
          : `${disrupted.length} of ${roads.length} watched roads disrupted`}
      </p>
      <div className="transit-stations">
        {ordered.length === 0 ? (
          <p>No road status yet.</p>
        ) : (
          <ul>
            {ordered.map((road) => (
              <li key={road.road_id}>
                <span>{road.name}</span>
                {" · "}
                <span>{road.severity}</span>
                {road.severity_description && road.severity_description !== road.severity
                  ? ` · ${road.severity_description}`
                  : ""}
              </li>
            ))}
          </ul>
        )}
      </div>
    </aside>
  );
}
