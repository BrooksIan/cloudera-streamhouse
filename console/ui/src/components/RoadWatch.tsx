import type { CameraView, CityDisruption } from "@streamhouse/types";
import type { RoadWatchReport } from "../api";
import { nearestFreshCamera } from "../response";

/** The map draws cameras and closures as separate layers. This panel states
 *  the join: a closure with no camera, a closure on a dead camera, a cluster. */
export function RoadWatch({
  loading,
  report,
  cameras,
  disruptions,
  serverTime,
}: {
  loading: boolean;
  report: RoadWatchReport | null;
  cameras: CameraView[];
  disruptions: CityDisruption[];
  serverTime?: string;
}) {
  const bucket = Math.floor(Date.parse(serverTime ?? new Date().toISOString()) / 30_000);
  const roads = [
    ...(report?.blind ?? []).map((row) => row.road),
    ...(report?.on_dead_camera ?? []).map((row) => row.road),
  ].filter((road): road is string => Boolean(road));
  const stills = roads.flatMap((road) => {
    const site = disruptions.find((row) => row.road === road && row.lat !== null && row.lon !== null);
    if (!site || site.lat === null || site.lon === null) return [];
    const nearest = nearestFreshCamera(cameras, site.lat, site.lon);
    if (!nearest) return [];
    return [{ road, ...nearest }];
  });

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
          {stills.length > 0 && (
            <div className="still-row">
              {stills.map(({ road, camera, distance_m }) => (
                <figure key={`${road}-${camera.camera_id}`}>
                  <img
                    src={`/api/camera-image/${encodeURIComponent(camera.camera_id)}?t=${bucket}`}
                    alt={`Latest JamCam frame for ${camera.common_name}`}
                  />
                  <figcaption>{road} · {camera.common_name} · {distance_m} m</figcaption>
                </figure>
              ))}
            </div>
          )}
          {report.cause ? <p>Weather cause: {report.cause}.</p> : null}
          {report.governance?.policy_id ? (
            <p>{`${(report.governance.effect ?? "allow").toUpperCase()} ${report.governance.policy_id}`}</p>
          ) : null}
        </>
      )}
    </aside>
  );
}
