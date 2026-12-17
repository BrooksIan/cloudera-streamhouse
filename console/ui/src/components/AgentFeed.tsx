import { useState } from "react";
import type { AgentAction } from "@streamhouse/types";
import { decide, injectIncident, setHitl } from "../api";

const KIND_LABEL: Record<string, string> = {
  "camera-dead": "CAMERA DEAD",
  "camera-stale": "FRAME STALE",
  "infrastructure-fault": "INFRA FAULT · MULTI-DOMAIN",
  "dock-rebalance": "DOCK REBALANCE · CITIZEN MOBILITY",
  "route-advisory": "ROUTE ADVISORY · JOURNEY PLANNER",
};

function evidenceSummary(evidenceJson: string): string {
  try {
    const ev = JSON.parse(evidenceJson) as {
      staleness_ms?: number; freshness_sla_ms?: number;
      bikes?: number; empty_docks?: number; total_docks?: number;
      from?: string; to?: string; duration_min?: number;
      legs?: { mode?: string; line?: string; duration_min?: number }[];
    };
    if (ev.legs !== undefined && ev.from !== undefined) {
      const via = (ev.legs ?? [])
        .filter((leg) => leg.mode !== "walking")
        .map((leg) => leg.line || leg.mode)
        .join(" + ");
      return `${ev.from} → ${ev.to} · ${ev.duration_min ?? "?"} min via ${via || "direct"}`;
    }
    if (ev.bikes !== undefined && ev.total_docks !== undefined) {
      return `${ev.bikes} bikes · ${ev.empty_docks} free of ${ev.total_docks} docks`;
    }
    if (ev.staleness_ms === undefined || ev.staleness_ms === null) return "capture timestamp missing";
    return `stale by ${Math.max(0, Math.round(ev.staleness_ms / 60_000))} min vs ${Math.round((ev.freshness_sla_ms ?? 0) / 60_000)} min SLA`;
  } catch {
    return "";
  }
}

/** Emission-time coordinates from the evidence bag: every agent event
 * carries them, so clicking locates the event even if the entity (camera,
 * dock, corridor hub) is not in the live snapshot. */
function evidencePoint(evidenceJson: string): { lat: number; lon: number } | null {
  try {
    const ev = JSON.parse(evidenceJson) as { lat?: number | null; lon?: number | null };
    if (typeof ev.lat === "number" && typeof ev.lon === "number") {
      return { lat: ev.lat, lon: ev.lon };
    }
  } catch {
    /* no coordinates in the evidence */
  }
  return null;
}

function AgentCard({
  action,
  onLocate,
}: {
  action: AgentAction;
  onLocate: (cameraId: string, kind?: string, correlations?: string[],
    point?: { lat: number; lon: number }) => void;
}) {
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<string | null>(null);

  /** Works references from the evidence bag, so the map can ring the zones. */
  const correlate = (): string[] => {
    try {
      const parsed = JSON.parse(action.evidence) as {
        correlation?: { disruptions?: { disruption_id: string }[] };
      };
      return (parsed.correlation?.disruptions ?? []).map((d) => d.disruption_id);
    } catch {
      return [];
    }
  };
  const locate = () => onLocate(action.camera_id, action.kind, correlate(), evidencePoint(action.evidence) ?? undefined);

  const gate = async (decision: "APPROVED" | "REJECTED") => {
    setBusy(true);
    setError(null);
    const result = await decide(action.action_id, decision);
    if (!result.ok) setError(result.error ?? "decision failed");
    setBusy(false);
  };

  return (
    <div className="agent-card" onClick={locate}>
      <div className="kind">{KIND_LABEL[action.kind] ?? action.kind}</div>
      <button
        className="camera locate"
        title="Locate on map"
        onClick={(e) => {
          e.stopPropagation();
          locate();
        }}
      >
        {action.common_name} ⌖
      </button>
      <div className="evidence">{evidenceSummary(action.evidence)}</div>
      <div className="recommendation">{action.recommendation}</div>
      <div className={`status ${action.status}`}>
        {action.superseded_by ? "SUPERSEDED" : action.status}
      </div>
      {action.superseded_by && (
        <div className="evidence">decide on action {action.superseded_by.slice(0, 12)}…</div>
      )}
      {action.outcome && <div className="evidence">{action.outcome}</div>}
      {action.status === "PENDING_APPROVAL" && !action.superseded_by && (
        <div className="actions" onClick={(e) => e.stopPropagation()}>
          <button disabled={busy} onClick={() => gate("APPROVED")}>Approve</button>
          <button className="ghost" disabled={busy} onClick={() => gate("REJECTED")}>Reject</button>
        </div>
      )}
      {error && <div className="evidence error">{error}</div>}
    </div>
  );
}

function HitlSwitch({ enforced }: { enforced: boolean }) {
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<string | null>(null);

  const flip = async () => {
    setBusy(true);
    setError(null);
    const result = await setHitl(!enforced);
    if (!result.ok) setError(result.error ?? "gate change failed");
    setBusy(false);
  };

  return (
    <div className="hitl-switch">
      <InjectButton />
      <button
        className={`hitl-toggle ${enforced ? "enforced" : "auto"}`}
        disabled={busy}
        onClick={flip}
        title={
          enforced
            ? "HITL enforced: arriving actions hold at PENDING_APPROVAL for a human decision"
            : "HITL off: arriving actions are auto-approved and executed; transitions are tracked here and audited"
        }
      >
        HITL GATE: {enforced ? "ENFORCED" : "AUTO-EXECUTE"}
      </button>
      {error && <span className="evidence error">{error}</span>}
    </div>
  );
}

function InjectButton() {
  const [busy, setBusy] = useState(false);
  const [note, setNote] = useState<string | null>(null);
  const fire = async () => {
    setBusy(true);
    setNote(null);
    const result = await injectIncident();
    setNote(result.ok ? "incident dispatched" : (result.error ?? "inject failed"));
    setBusy(false);
    if (result.ok) setTimeout(() => setNote(null), 4000);
  };
  return (
    <>
      <button className="hitl-toggle enforced" disabled={busy} onClick={fire}
        title="Publish a demo incident to emergency.inject: the nearest appliance is assigned and the agent verifies its corridor live">
        {busy ? "DISPATCHING…" : "INJECT INCIDENT"}
      </button>
      {note && <span className="evidence">{note}</span>}
    </>
  );
}

export function AgentFeed({
  actions,
  onLocate,
  hitlEnforced,
}: {
  actions: AgentAction[];
  onLocate: (cameraId: string, kind?: string, correlations?: string[],
    point?: { lat: number; lon: number }) => void;
  hitlEnforced: boolean;
}) {
  return (
    <>
      <h2>Agent activity · HITL gates</h2>
      <HitlSwitch enforced={hitlEnforced} />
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
