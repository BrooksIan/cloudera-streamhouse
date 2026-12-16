import type { CameraView } from "@streamhouse/types";

function fmtDuration(ms: number | null): string {
  if (ms === null) return "unknown";
  const s = Math.floor(ms / 1000);
  const m = Math.floor(s / 60);
  return m > 0 ? `${m}m ${s % 60}s` : `${s}s`;
}

export function CameraDetail({ camera, onClose }: { camera: CameraView; onClose: () => void }) {
  return (
    <>
      <h2>
        Camera detail{" "}
        <button className="ghost" style={{ float: "right", font: "inherit", cursor: "pointer", color: "inherit", background: "none", border: "none" }} onClick={onClose}>
          ✕
        </button>
      </h2>
      <img
        src={`/api/camera-image/${encodeURIComponent(camera.camera_id)}`}
        alt={`Latest JamCam frame for ${camera.common_name}`}
      />
      <div className="kv"><span className="k">id</span><span>{camera.camera_id}</span></div>
      <div className="kv"><span className="k">name</span><span>{camera.common_name}</span></div>
      <div className="kv"><span className="k">view</span><span>{camera.view ?? "—"}</span></div>
      <div className="kv"><span className="k">state</span><span>{camera.freshness.toUpperCase()}</span></div>
      <div className="kv"><span className="k">capture age</span><span>{fmtDuration(camera.ageMs)}</span></div>
      <div className="kv"><span className="k">available</span><span>{String(camera.available)}</span></div>
      <div className="kv" style={{ marginTop: 8 }}>
        <span className="k" style={{ fontSize: 10 }}>
          Contains TfL Open Data (JamCams)
        </span>
      </div>
    </>
  );
}
