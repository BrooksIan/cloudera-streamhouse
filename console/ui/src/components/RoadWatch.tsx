import type { RoadWatchReport } from "../api";

/** The map draws cameras and closures as separate layers. This panel states
 *  the join: a closure with no camera, a closure on a dead camera, a cluster. */
export function RoadWatch({
  loading,
  report,
}: {
  loading: boolean;
  report: RoadWatchReport | null;
}) {
  return (
    <aside className="semantics-banner road-watch">
      {loading && <p>Reading current cameras and disruptions…</p>}
      {!loading && report?.ok === false && <p>{report.error ?? "Road watch failed."}</p>}
      {!loading && report && report.ok !== false && (
        <>
          <p>
            <strong>Blind</strong>
            {" · "}
            {(report.blind ?? []).map((row) => row.road).filter(Boolean).join(", ") || "none"}
          </p>
          <p>
            <strong>On a dead camera</strong>
            {" · "}
            {(report.on_dead_camera ?? []).map((row) => (
              `${row.road ?? "unnamed"} (${row.camera?.common_name ?? "camera"} ${row.camera?.freshness ?? ""})`
            )).join(", ") || "none"}
          </p>
          <p>
            <strong>Dead clusters</strong>
            {" · "}
            {(report.dead_clusters ?? []).map((row) => `${row.road} (${row.count})`).join(", ") || "none"}
          </p>
          {report.cause ? <p>Weather cause: {report.cause}.</p> : null}
          {report.governance?.policy_id ? (
            <p>{`${(report.governance.effect ?? "allow").toUpperCase()} ${report.governance.policy_id}`}</p>
          ) : null}
        </>
      )}
    </aside>
  );
}
