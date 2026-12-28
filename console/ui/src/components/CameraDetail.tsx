import { useEffect, useState } from "react";
import type { CameraView } from "@streamhouse/types";
import { askCamera, replayCamera, type CameraAsk, type McpAsk } from "../api";
import { McpAnswer } from "./McpAnswer";

function fmtDuration(ms: number | null): string {
  if (ms === null) return "unknown";
  const s = Math.floor(ms / 1000);
  const m = Math.floor(s / 60);
  return m > 0 ? `${m}m ${s % 60}s` : `${s}s`;
}

export function CameraDetail({
  camera,
  onClose,
  serverTime,
  operatorMode = false,
}: {
  camera: CameraView;
  onClose: () => void;
  /** Snapshot time; buckets the frame URL so a failed load is retried as the
   *  live state moves, instead of a permanently cached broken image. */
  serverTime?: string;
  operatorMode?: boolean;
}) {
  const [failed, setFailed] = useState(false);
  const [asking, setAsking] = useState(false);
  const [answer, setAnswer] = useState<CameraAsk | null>(null);
  const [replaying, setReplaying] = useState(false);
  const [replay, setReplay] = useState<McpAsk | null>(null);
  // 30s bucket: refreshes without hammering the proxy every SSE push.
  const bucket = Math.floor(
    Date.parse(serverTime ?? new Date().toISOString()) / 30_000,
  );
  const src = `/api/camera-image/${encodeURIComponent(camera.camera_id)}?t=${bucket}`;

  useEffect(() => {
    setFailed(false);
  }, [src]);

  useEffect(() => {
    setAnswer(null);
    setReplay(null);
  }, [camera.camera_id]);

  const ask = async () => {
    setAsking(true);
    setAnswer(await askCamera(camera.camera_id));
    setAsking(false);
  };

  const runReplay = async () => {
    setReplaying(true);
    setReplay(await replayCamera(camera.camera_id));
    setReplaying(false);
  };

  return (
    <>
      <h2>
        Camera detail{" "}
        <button className="ghost" style={{ float: "right", font: "inherit", cursor: "pointer", color: "inherit", background: "none", border: "none" }} onClick={onClose}>
          ✕
        </button>
      </h2>
      {failed ? (
        <div className="img-error">
          frame unavailable (upstream error) — retrying on next refresh
        </div>
      ) : (
        <img
          src={src}
          alt={`Latest JamCam frame for ${camera.common_name}`}
          onError={() => setFailed(true)}
        />
      )}
      <div className="kv"><span className="k">id</span><span>{camera.camera_id}</span></div>
      <div className="kv"><span className="k">name</span><span>{camera.common_name}</span></div>
      <div className="kv"><span className="k">view</span><span>{camera.view ?? "—"}</span></div>
      <div className="kv"><span className="k">state</span><span>{camera.freshness.toUpperCase()}</span></div>
      <div className="kv"><span className="k">capture age</span><span>{fmtDuration(camera.ageMs)}</span></div>
      <div className="kv"><span className="k">available</span><span>{String(camera.available)}</span></div>
      <button className="ask" disabled={asking || replaying} onClick={ask}>
        {asking ? "Asking…" : "Ask about this camera"}
      </button>
      {answer && (
        <div className="ask-result">
          {answer.ok === false
            ? (answer.error ?? "ask failed")
            : (
              <>
                <div>
                  {answer.freshness}
                  {!operatorMode && answer.ossieModel ? ` · Ossie ${answer.ossieModel}` : ""}
                </div>
                <div>{answer.evidence}</div>
                {!operatorMode && answer.skill && (
                  <div>Skill {answer.skill}</div>
                )}
                {!operatorMode && answer.governance?.policy_id && (
                  <div>
                    {(answer.governance.effect ?? "allow").toUpperCase()} {answer.governance.policy_id}
                  </div>
                )}
              </>
            )}
        </div>
      )}
      <button className="ask" disabled={asking || replaying} onClick={runReplay}>
        {replaying ? "Replaying…" : "Replay yesterday"}
      </button>
      {replay && (
        <McpAnswer
          answer={replay}
          summary={
            replay.ok === false
              ? ""
              : `${replay.action_id ?? "replay"} · ${replay.freshness ?? "classified"} on ${replay.replay_day ?? "yesterday"}. Live capture unchanged.`
          }
        />
      )}
      <div className="kv" style={{ marginTop: 8 }}>
        <span className="k" style={{ fontSize: 10 }}>
          Contains TfL Open Data (JamCams)
        </span>
      </div>
    </>
  );
}
