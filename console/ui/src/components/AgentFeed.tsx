import { useEffect, useMemo, useState } from "react";
import type { AgentAction } from "@streamhouse/types";
import { askAudit, decide, injectIncident, setHitl, type McpAsk } from "../api";
import { McpAnswer } from "./McpAnswer";
import { DUTY_KINDS, dutyRank, loadOfficer, saveOfficer } from "../operatorMode";

const KIND_LABEL: Record<string, string> = {
  "camera-dead": "CAMERA DEAD",
  "camera-stale": "FRAME STALE",
  "infrastructure-fault": "INFRA FAULT · MULTI-DOMAIN",
  "dock-rebalance": "DOCK REBALANCE · CITIZEN MOBILITY",
  "route-advisory": "ROUTE ADVISORY · JOURNEY PLANNER",
};

const KIND_CHIP: Record<string, string> = {
  "camera-dead": "CAMERA DEAD",
  "camera-stale": "FRAME STALE",
  "infrastructure-fault": "INFRA FAULT",
  "dock-rebalance": "DOCKS",
  "route-advisory": "ROUTE",
  "corridor-blocked": "CORRIDOR BLOCKED",
  "corridor-degraded": "CORRIDOR SLOW",
  "arrival-confirmed": "ARRIVAL",
};

/** Filter chips over the agent activity feed: kind groups (with live
 *  counts) plus a pending-only gate. Client-side over the already-loaded
 *  action set; defaults to everything. */
function FeedFilters({
  kindCounts,
  selected,
  onToggle,
  pendingOnly,
  onPendingToggle,
}: {
  kindCounts: [string, number][];
  selected: string[] | null;
  onToggle: (kind: string) => void;
  pendingOnly: boolean;
  onPendingToggle: () => void;
}) {
  if (kindCounts.length === 0) return null;
  return (
    <div className="feed-chips">
      <button
        className={`feed-chip ${selected === null && !pendingOnly ? "active" : ""}`}
        onClick={() => onToggle("__all__")}
        title="Show every agent event"
      >
        ALL
      </button>
      {kindCounts.map(([kind, count]) => (
        <button
          key={kind}
          className={`feed-chip ${selected?.includes(kind) ? "active" : ""}`}
          onClick={() => onToggle(kind)}
          title={`Show only ${kind} events`}
        >
          {KIND_CHIP[kind] ?? kind.toUpperCase()} · {count}
        </button>
      ))}
      <button
        className={`feed-chip pending ${pendingOnly ? "active" : ""}`}
        onClick={onPendingToggle}
        title="Show only decisions waiting for the officer"
      >
        PENDING ONLY
      </button>
    </div>
  );
}

type TraceSlice = {
  model?: string;
  tools?: string[];
  subagents?: string[];
  vision?: string;
  elapsed_ms?: number;
  risk?: string;
  similar?: string;
};

function parseTrace(evidenceJson: string): TraceSlice | null {
  try {
    const ev = JSON.parse(evidenceJson) as {
      trace?: TraceSlice;
      react?: {
        runtime?: string;
        tool?: string;
        tools?: string[];
        subagents?: string[];
      };
      vision?: { label?: string; visually_blind?: boolean };
      risk?: { label?: string };
      ltm?: { action_id?: string; note?: string };
    };
    if (ev.trace && (ev.trace.tools?.length || ev.trace.subagents?.length || ev.trace.model)) {
      return {
        ...ev.trace,
        risk: ev.trace.risk || ev.risk?.label,
        similar: ev.trace.similar || ev.ltm?.action_id,
      };
    }
    const react = ev.react;
    if (!react) return null;
    const tools = (react.tools && react.tools.length > 0)
      ? react.tools
      : (react.tool ? [react.tool] : []);
    const subagents = (react.subagents ?? []).filter(Boolean);
    if (tools.length === 0 && subagents.length === 0) return null;
    const vision = ev.vision?.label
      || (ev.vision?.visually_blind ? "blind" : undefined);
    return {
      model: react.runtime,
      tools,
      subagents,
      vision,
      risk: ev.risk?.label,
      similar: ev.ltm?.action_id,
    };
  } catch {
    return null;
  }
}

function traceLines(evidenceJson: string, operatorMode: boolean): string[] {
  const trace = parseTrace(evidenceJson);
  if (!trace) return [];
  const lines: string[] = [];
  if (trace.model) {
    lines.push(operatorMode ? `Model ${trace.model}` : `model ${trace.model}`);
  }
  const subagents = (trace.subagents ?? []).filter(Boolean);
  if (subagents.length > 0) {
    lines.push(operatorMode
      ? `Sub-agent ${subagents.join(" → ")}`
      : `sub-agent ${subagents.join(" → ")}`);
  }
  const tools = (trace.tools ?? []).filter(Boolean);
  if (tools.length > 0) {
    lines.push(operatorMode
      ? `Looked up ${tools.join(", ")}`
      : `tools ${tools.join(", ")}`);
  }
  if (trace.vision) {
    lines.push(operatorMode ? `Vision ${trace.vision}` : `vision ${trace.vision}`);
  }
  if (typeof trace.elapsed_ms === "number" && Number.isFinite(trace.elapsed_ms)) {
    const ms = Math.max(0, Math.round(trace.elapsed_ms));
    lines.push(operatorMode ? `Draft ${ms} ms` : `draft ${ms} ms`);
  }
  if (trace.risk) {
    lines.push(operatorMode ? `Risk ${trace.risk}` : `risk ${trace.risk}`);
  }
  if (trace.similar) {
    lines.push(operatorMode
      ? `Similar past decision ${trace.similar}`
      : `similar ${trace.similar}`);
  }
  return lines;
}

function corridorVision(evidenceJson: string): {
  camera_id?: string; label?: string; caption?: string; capture_age_ms?: number;
  visually_blind?: boolean; view?: string;
} | null {
  try {
    const ev = JSON.parse(evidenceJson) as { vision?: Record<string, unknown> };
    const vision = ev.vision;
    if (!vision || typeof vision !== "object") return null;
    return {
      camera_id: typeof vision.camera_id === "string" ? vision.camera_id : undefined,
      label: typeof vision.label === "string" ? vision.label : undefined,
      caption: typeof vision.caption === "string" ? vision.caption : undefined,
      capture_age_ms: typeof vision.capture_age_ms === "number" ? vision.capture_age_ms : undefined,
      visually_blind: Boolean(vision.visually_blind),
      view: typeof vision.view === "string" ? vision.view : undefined,
    };
  } catch {
    return null;
  }
}

function evidenceSummary(evidenceJson: string, operatorMode: boolean): string {
  try {
    const ev = JSON.parse(evidenceJson) as {
      staleness_ms?: number; freshness_sla_ms?: number;
      bikes?: number; empty_docks?: number; total_docks?: number;
      from?: string; to?: string; duration_min?: number;
      legs?: { mode?: string; line?: string; duration_min?: number }[];
      vision?: { label?: string; capture_age_ms?: number; visually_blind?: boolean };
    };
    if (ev.vision?.visually_blind) {
      return "visually blind · no fresh JamCam ahead";
    }
    if (ev.vision?.label) {
      const age = ev.vision.capture_age_ms;
      const ageLabel = age === undefined ? "age unknown" : `${Math.max(0, Math.round(age / 1000))}s old`;
      return `vision ${ev.vision.label} · ${ageLabel}`;
    }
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
    const staleMin = Math.max(0, Math.round(ev.staleness_ms / 60_000));
    const slaMin = Math.round((ev.freshness_sla_ms ?? 0) / 60_000);
    return operatorMode
      ? `stale by ${staleMin} min · freshness limit ${slaMin} min`
      : `stale by ${staleMin} min vs ${slaMin} min SLA`;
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
  operatorMode,
  officer,
}: {
  action: AgentAction;
  onLocate: (cameraId: string, kind?: string, correlations?: string[],
    point?: { lat: number; lon: number }) => void;
  operatorMode: boolean;
  officer: string;
}) {
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [asking, setAsking] = useState(false);
  const [audit, setAudit] = useState<McpAsk | null>(null);
  const named = officer.trim();
  const canDecide = !operatorMode || named.length > 0;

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

  const ask = async () => {
    setAsking(true);
    setAudit(await askAudit(5));
    setAsking(false);
  };

  const gate = async (decision: "APPROVED" | "REJECTED") => {
    if (!canDecide) {
      setError("Enter the officer name before a decision");
      return;
    }
    setBusy(true);
    setError(null);
    const result = await decide(action.action_id, decision, named || "console-operator");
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
      <div className="evidence">{evidenceSummary(action.evidence, operatorMode)}</div>
      {(() => {
        const vision = corridorVision(action.evidence);
        if (!vision) return null;
        if (vision.visually_blind) {
          return <div className="evidence">visually blind · no fresh JamCam ahead</div>;
        }
        if (!vision.camera_id) return null;
        const bucket = Math.floor(Date.now() / 30_000);
        const age = vision.capture_age_ms;
        return (
          <figure className="corridor-still" onClick={(e) => e.stopPropagation()}>
            <img
              src={`/api/camera-image/${encodeURIComponent(vision.camera_id)}?t=${bucket}`}
              alt={`JamCam still ${vision.camera_id}`}
            />
            <figcaption>
              {vision.label ?? "unlabeled"}
              {age !== undefined ? ` · ${Math.max(0, Math.round(age / 1000))}s` : ""}
              {vision.view ? ` · ${vision.view}` : ""}
              {vision.caption ? ` · ${vision.caption}` : ""}
            </figcaption>
          </figure>
        );
      })()}
      {traceLines(action.evidence, operatorMode).length > 0 && (
        <details className="react-trace" open={!operatorMode}>
          <summary>{operatorMode ? "Why this was proposed" : "Trace Log"}</summary>
          {traceLines(action.evidence, operatorMode).map((line) => (
            <div key={line} className="evidence">{line}</div>
          ))}
        </details>
      )}
      {!operatorMode && action.governance && (
        <div className="governance" title={action.governance.tags.join(" ")}>
          {action.governance.effect.toUpperCase()} {action.governance.policy_id}
          {action.governance.tags.length ? ` · ${action.governance.tags.join(" ")}` : ""}
        </div>
      )}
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
          <button disabled={busy || !canDecide} onClick={() => gate("APPROVED")}>Approve</button>
          <button className="ghost" disabled={busy || !canDecide} onClick={() => gate("REJECTED")}>Reject</button>
          <button className="ghost" disabled={asking} onClick={() => void ask()}>
            {asking ? "Asking…" : "Ask approval audit"}
          </button>
        </div>
      )}
      {audit && (
        <div onClick={(e) => e.stopPropagation()}>
          <McpAnswer
            answer={audit}
            summary={
              audit.ok === false
                ? ""
                : (audit.rows ?? []).some((row) => row.camera_id === action.camera_id)
                  ? `${audit.headline ?? "Approval audit"} · this camera is in the tail`
                  : (audit.headline ?? `${audit.count ?? 0} approved decisions`)
            }
          />
        </div>
      )}
      {error && <div className="evidence error">{error}</div>}
    </div>
  );
}

function HitlSwitch({
  enforced,
  operatorMode,
  officer,
  onOfficer,
}: {
  enforced: boolean;
  operatorMode: boolean;
  officer: string;
  onOfficer: (name: string) => void;
}) {
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [shown, setShown] = useState(enforced);

  useEffect(() => {
    setShown(enforced);
  }, [enforced]);

  const flip = async () => {
    setBusy(true);
    setError(null);
    const result = await setHitl(!shown);
    if (!result.ok) setError(result.error ?? "gate change failed");
    else if (typeof result.hitlEnforced === "boolean") setShown(result.hitlEnforced);
    setBusy(false);
  };

  if (operatorMode) {
    return (
      <div className="hitl-switch">
        <InjectButton operatorMode />
        <button
          type="button"
          className={`hitl-toggle ${shown ? "enforced" : "auto"}`}
          disabled={busy}
          onClick={flip}
          title={
            shown
              ? "Human in the loop is on: arriving actions wait for Approve or Reject"
              : "Human in the loop is off: arriving actions execute without a click"
          }
        >
          {shown ? "HUMAN IN THE LOOP: ON" : "HUMAN IN THE LOOP: OFF"}
        </button>
        <label className="officer-label">
          Officer
          <input
            className="officer-input"
            value={officer}
            maxLength={80}
            placeholder="Name on the decision"
            onChange={(event) => onOfficer(event.target.value)}
          />
        </label>
        {error && <span className="evidence error">{error}</span>}
      </div>
    );
  }

  return (
    <div className="hitl-switch">
      <InjectButton />
      <button
        className={`hitl-toggle ${shown ? "enforced" : "auto"}`}
        disabled={busy}
        onClick={flip}
        title={
          shown
            ? "HITL enforced: arriving actions hold at PENDING_APPROVAL for a human decision"
            : "HITL off: arriving actions are auto-approved and executed; transitions are tracked here and audited"
        }
      >
        HITL GATE: {shown ? "ENFORCED" : "AUTO-EXECUTE"}
      </button>
      {error && <span className="evidence error">{error}</span>}
    </div>
  );
}

function InjectButton({ operatorMode = false }: { operatorMode?: boolean }) {
  const [busy, setBusy] = useState(false);
  const [note, setNote] = useState<string | null>(null);
  const fire = async () => {
    setBusy(true);
    setNote(null);
    const result = await injectIncident();
    setNote(
      result.ok
        ? (operatorMode ? "incident created" : "incident dispatched")
        : (result.error ?? "incident failed"),
    );
    setBusy(false);
    if (result.ok) setTimeout(() => setNote(null), 4000);
  };
  return (
    <>
      <button className="hitl-toggle enforced" disabled={busy} onClick={fire}
        title="Create a fire incident: the nearest appliance is assigned and the agent verifies its corridor live">
        {busy
          ? (operatorMode ? "CREATING…" : "DISPATCHING…")
          : (operatorMode ? "CREATE INCIDENT" : "INJECT INCIDENT")}
      </button>
      {note && <span className="evidence">{note}</span>}
    </>
  );
}

export function AgentFeed({
  actions,
  onLocate,
  hitlEnforced,
  operatorMode = true,
}: {
  actions: AgentAction[];
  onLocate: (cameraId: string, kind?: string, correlations?: string[],
    point?: { lat: number; lon: number }) => void;
  hitlEnforced: boolean;
  operatorMode?: boolean;
}) {
  const [selectedKinds, setSelectedKinds] = useState<string[] | null>(
    operatorMode ? [...DUTY_KINDS] : null,
  );
  const [pendingOnly, setPendingOnly] = useState(operatorMode);
  const [officer, setOfficer] = useState(() => loadOfficer());
  const live = useMemo(
    () => actions.filter((action) => !action.superseded_by),
    [actions],
  );
  const kindCounts = useMemo(() => {
    const counts = new Map<string, number>();
    for (const a of live) {
      if (pendingOnly && a.status !== "PENDING_APPROVAL") continue;
      counts.set(a.kind, (counts.get(a.kind) ?? 0) + 1);
    }
    return [...counts.entries()].sort((a, b) => {
      if (operatorMode) {
        const rank = dutyRank(a[0]) - dutyRank(b[0]);
        if (rank !== 0) return rank;
      }
      return b[1] - a[1];
    });
  }, [live, operatorMode, pendingOnly]);
  const filtered = useMemo(() => {
    const rows = live.filter((a) =>
      (!pendingOnly || a.status === "PENDING_APPROVAL")
      && (selectedKinds === null || selectedKinds.includes(a.kind)));
    if (!operatorMode) return rows;
    return [...rows].sort((a, b) => {
      const pendingFirst = Number(b.status === "PENDING_APPROVAL") - Number(a.status === "PENDING_APPROVAL");
      if (pendingFirst !== 0) return pendingFirst;
      const rank = dutyRank(a.kind) - dutyRank(b.kind);
      if (rank !== 0) return rank;
      return Date.parse(b.updated_ts) - Date.parse(a.updated_ts);
    });
  }, [live, selectedKinds, pendingOnly, operatorMode]);
  const pendingShown = filtered.filter((action) => action.status === "PENDING_APPROVAL").length;
  const toggleKind = (kind: string) => {
    if (kind === "__all__") {
      setSelectedKinds(null);
      return;
    }
    setSelectedKinds((prev) => {
      if (prev === null) return [kind];
      return prev.includes(kind)
        ? prev.filter((k) => k !== kind)
        : [...prev, kind];
    });
  };
  return (
    <>
      <h2>
        {operatorMode
          ? `Pending decisions · ${pendingShown}`
          : "Agent activity · HITL gates"}
      </h2>
      <HitlSwitch
        enforced={hitlEnforced}
        operatorMode={operatorMode}
        officer={officer}
        onOfficer={(name) => {
          setOfficer(name);
          saveOfficer(name);
        }}
      />
      <FeedFilters
        kindCounts={kindCounts}
        selected={selectedKinds}
        onToggle={toggleKind}
        pendingOnly={pendingOnly}
        onPendingToggle={() => setPendingOnly((v) => !v)}
      />
      <div className="cards">
        {filtered.length === 0 ? (
          <div className="empty">
            {live.length === 0
              ? "Waiting for the watchdog agent to raise its first breach…"
              : "No events match the current filter."}
          </div>
        ) : (
          filtered.slice(0, 30).map((action) => (
            <AgentCard
              key={action.action_id}
              action={action}
              onLocate={onLocate}
              operatorMode={operatorMode}
              officer={officer}
            />
          ))
        )}
      </div>
    </>
  );
}
