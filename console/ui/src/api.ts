import { useEffect, useState } from "react";
import type { AgentAction, AgentEventsFrame, StateSnapshot } from "@streamhouse/types";

/**
 * Live state over SSE with a fetch fallback. The BFF recomputes freshness on
 * every push, so the UI never holds staleness logic of its own.
 */
export function useConsoleState(): {
  snapshot: StateSnapshot | null;
  agentActions: AgentAction[];
  hitlEnforced: boolean;
} {
  const [snapshot, setSnapshot] = useState<StateSnapshot | null>(null);
  const [agentActions, setAgentActions] = useState<AgentAction[]>([]);
  const [hitlEnforced, setHitlEnforced] = useState(true);
  const applyAgent = (data: AgentEventsFrame) => {
    setAgentActions(data.actions);
    setHitlEnforced(data.hitlEnforced);
  };

  useEffect(() => {
    let cancelled = false;
    const safe = <T,>(fn: (data: T) => void) => (data: T) => {
      if (!cancelled) fn(data);
    };
    const pushAgent = safe(applyAgent);
    const applySnapshot = safe((data: StateSnapshot) => setSnapshot(data));

    fetch("/api/state")
      .then((r) => (r.ok ? r.json() : null))
      .then((initial) => initial && applySnapshot(initial))
      .catch(() => undefined);
    fetch("/api/agent-events")
      .then((r) => (r.ok ? r.json() : null))
      .then((initial) => initial && pushAgent(initial))
      .catch(() => undefined);
    fetch("/api/hitl")
      .then((r) => (r.ok ? r.json() : null))
      .then((initial) => {
        if (initial && typeof initial.hitlEnforced === "boolean" && !cancelled) {
          setHitlEnforced(initial.hitlEnforced);
        }
      })
      .catch(() => undefined);

    const source = new EventSource("/api/events");
    source.addEventListener("snapshot", (event) => {
      try {
        applySnapshot(JSON.parse((event as MessageEvent).data) as StateSnapshot);
      } catch {
        // ignore malformed frames; next push will correct
      }
    });
    source.addEventListener("agent", (event) => {
      try {
        pushAgent(JSON.parse((event as MessageEvent).data));
      } catch {
        // ignore malformed frames; next push will correct
      }
    });
    source.onerror = () => undefined; // EventSource auto-reconnects

    return () => {
      cancelled = true;
      source.close();
    };
  }, []);

  return { snapshot, agentActions, hitlEnforced };
}

/** HITL gate: publish the human decision as a stream event. */
export async function decide(
  actionId: string,
  decision: "APPROVED" | "REJECTED",
  actor = "console-operator",
): Promise<{ ok: boolean; error?: string }> {
  const response = await fetch(`/api/agent-actions/${encodeURIComponent(actionId)}/decision`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ decision, actor: actor.trim() || "console-operator" }),
  });
  if (response.ok) return { ok: true };
  const body = await response.json().catch(() => ({}));
  return { ok: false, error: body.error ?? `HTTP ${response.status}` };
}

/** Inject a demo incident: the simulator assigns the nearest appliance and
 *  drives it; the pin targets an active closure so the corridor check bites. */
export async function injectIncident(): Promise<{ ok: boolean; error?: string }> {
  const response = await fetch("/api/emergency/incident", { method: "POST" });
  if (response.ok) return { ok: true };
  const body = await response.json().catch(() => ({}));
  return { ok: false, error: body.error ?? `HTTP ${response.status}` };
}

export interface CameraAsk {
  ok?: boolean;
  error?: string;
  freshness?: string;
  evidence?: string;
  ossieModel?: string;
  governance?: { effect?: string; policy_id?: string; tags?: string[] };
}

export interface RoadWatchCamera {
  camera_id?: string;
  common_name?: string;
  freshness?: string;
  distance_m?: number;
}

export interface RoadWatchReport {
  ok?: boolean;
  error?: string;
  cause?: string;
  blind?: { road?: string; severity?: string; comments?: string }[];
  on_dead_camera?: { road?: string; camera?: RoadWatchCamera }[];
  dead_clusters?: { road?: string; count?: number; cameras?: RoadWatchCamera[] }[];
  governance?: { effect?: string; policy_id?: string };
}

/** Read-only join of closures and cameras. Same MCP tool an external host calls. */
export async function askRoadWatch(): Promise<RoadWatchReport> {
  const response = await fetch("/api/road-watch");
  const body = await response.json().catch(() => ({}));
  if (!response.ok && !body.error) return { ok: false, error: `HTTP ${response.status}` };
  return body as RoadWatchReport;
}

export interface BusRoute {
  line_id: string;
  line_name: string;
  paths: number[][][];
}

/** Route shape for the open bus. Cached on the BFF. The arrival countdown
 *  stays on the bus record. */
export async function fetchBusRoute(lineId: string): Promise<BusRoute> {
  const response = await fetch(`/api/bus-route/${encodeURIComponent(lineId)}`);
  const body = await response.json().catch(() => ({}));
  if (!response.ok) {
    throw new Error(typeof body.error === "string" ? body.error : `HTTP ${response.status}`);
  }
  return body as BusRoute;
}

/** Read-only question about one camera. Same MCP tool an external host calls. */
export async function askCamera(cameraId: string): Promise<CameraAsk> {
  const response = await fetch(`/api/camera-ask/${encodeURIComponent(cameraId)}`);
  const body = await response.json().catch(() => ({}));
  if (!response.ok && !body.error) return { ok: false, error: `HTTP ${response.status}` };
  return body as CameraAsk;
}

/** Flip the HITL enforcement gate. When off, arriving actions auto-execute. */
export async function setHitl(enforced: boolean): Promise<{ ok: boolean; error?: string }> {
  const response = await fetch("/api/hitl", {
    method: "PUT",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ hitlEnforced: enforced }),
  });
  if (response.ok) return { ok: true };
  const body = await response.json().catch(() => ({}));
  return { ok: false, error: body.error ?? `HTTP ${response.status}` };
}
