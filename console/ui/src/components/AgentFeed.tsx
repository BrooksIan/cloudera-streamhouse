import { useState } from "react";
import type { AgentAction } from "@streamhouse/types";
import { decide } from "../api";

const KIND_LABEL: Record<string, string> = {
  "camera-dead": "CAMERA DEAD",
  "camera-stale": "FRAME STALE",
};

function evidenceSummary(evidenceJson: string): string {
  try {
    const ev = JSON.parse(evidenceJson) as { staleness_ms?: number; freshness_sla_ms?: number };
    if (ev.staleness_ms === undefined || ev.staleness_ms === null) return "capture timestamp missing";
    return `stale by ${Math.max(0, Math.round(ev.staleness_ms / 60_000))} min vs ${Math.round((ev.freshness_sla_ms ?? 0) / 60_000)} min SLA`;
  } catch {
    return "";
  }
}

function AgentCard({ action, onLocate }: { action: AgentAction; onLocate: (cameraId: string) => void }) {
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<string | null>(null);

  const gate = async (decision: "APPROVED" | "REJECTED") => {
    setBusy(true);
    setError(null);
    const result = await decide(action.action_id, decision);
    if (!result.ok) setError(result.error ?? "decision failed");
    setBusy(false);
  };

  return (
    <div className="agent-card">
      <div className="kind">{KIND_LABEL[action.kind] ?? action.kind}</div>
      <button
        className="camera locate"
        title="Locate on map"
        onClick={() => onLocate(action.camera_id)}
      >
        {action.common_name} ⌖
      </button>
      <div className="evidence">{evidenceSummary(action.evidence)}</div>
      <div className="recommendation">{action.recommendation}</div>
      <div className={`status ${action.status}`}>{action.status}</div>
      {action.outcome && <div className="evidence">{action.outcome}</div>}
      {action.status === "PENDING_APPROVAL" && (
        <div className="actions">
          <button disabled={busy} onClick={() => gate("APPROVED")}>Approve</button>
          <button className="ghost" disabled={busy} onClick={() => gate("REJECTED")}>Reject</button>
        </div>
      )}
      {error && <div className="evidence error">{error}</div>}
    </div>
  );
}

export function AgentFeed({ actions, onLocate }: { actions: AgentAction[]; onLocate: (cameraId: string) => void }) {
  return (
    <>
      <h2>Agent activity · HITL gates</h2>
      <div className="cards">
        {actions.length === 0 ? (
          <div className="empty">
            Waiting for the watchdog agent to raise its first breach…
          </div>
        ) : (
          actions.slice(0, 30).map((action) => (
            <AgentCard key={action.action_id} action={action} onLocate={onLocate} />
          ))
        )}
      </div>
    </>
  );
}
