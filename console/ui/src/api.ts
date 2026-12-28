import { useEffect, useState } from "react";
import type {
  AgentAction,
  AgentEventsFrame,
  StateDelta,
  StateSnapshot,
  StateTick,
} from "@streamhouse/types";

function upsertBy<T>(
  rows: T[],
  changed: T[] | undefined,
  key: (row: T) => string,
  removed?: string[],
): T[] {
  if ((!changed || changed.length === 0) && (!removed || removed.length === 0)) return rows;
  const next = new Map(rows.map((row) => [key(row), row]));
  for (const id of removed ?? []) next.delete(id);
  for (const row of changed ?? []) next.set(key(row), row);
  return [...next.values()];
}

function applyDelta(prev: StateSnapshot, delta: StateDelta): StateSnapshot {
  return {
    ...prev,
    serverTime: delta.serverTime,
    stats: delta.stats,
    freshnessSlaMs: delta.freshnessSlaMs,
    cameras: upsertBy(prev.cameras, delta.cameras, (row) => row.camera_id, delta.removed?.cameras),
    bikes: upsertBy(prev.bikes, delta.bikes, (row) => row.dock_id, delta.removed?.bikes),
    buses: upsertBy(prev.buses, delta.buses, (row) => row.vehicle_id, delta.removed?.buses),
    trains: upsertBy(prev.trains, delta.trains, (row) => row.train_id, delta.removed?.trains),
    disruptions: delta.disruptions ?? prev.disruptions,
    weather: delta.weather !== undefined ? delta.weather : prev.weather,
    air: delta.air !== undefined ? delta.air : prev.air,
    transit: delta.transit ?? prev.transit,
    lineDisruptions: delta.lineDisruptions ?? prev.lineDisruptions,
    stationDisruptions: delta.stationDisruptions ?? prev.stationDisruptions,
    carParks: delta.carParks ?? prev.carParks,
    roadStatus: delta.roadStatus ?? prev.roadStatus,
    cases: delta.cases ?? prev.cases,
    chargeAlerts: delta.chargeAlerts ?? prev.chargeAlerts,
    chargeTotal: delta.chargeTotal ?? prev.chargeTotal,
    chargeAvailable: delta.chargeAvailable ?? prev.chargeAvailable,
    appliances: delta.appliances ?? prev.appliances,
    incidents: delta.incidents ?? prev.incidents,
  };
}

function applyTick(prev: StateSnapshot, tick: StateTick): StateSnapshot {
  const ages = new Map(tick.cameras.map((row) => [row.camera_id, row]));
  return {
    ...prev,
    serverTime: tick.serverTime,
    stats: tick.stats,
    cameras: prev.cameras.map((camera) => {
      const next = ages.get(camera.camera_id);
      return next ? { ...camera, freshness: next.freshness, ageMs: next.ageMs } : camera;
    }),
  };
}

/**
 * Live state over SSE with a fetch fallback. The first SSE frame is a full
 * snapshot; later frames are deltas and freshness ticks. The BFF recomputes
 * freshness on every push, so the UI never holds staleness logic of its own.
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
    source.addEventListener("delta", (event) => {
      try {
        const delta = JSON.parse((event as MessageEvent).data) as StateDelta;
        if (!cancelled) {
          setSnapshot((prev) => (prev ? applyDelta(prev, delta) : prev));
        }
      } catch {
        // ignore malformed frames; next push will correct
      }
    });
    source.addEventListener("tick", (event) => {
      try {
        const tick = JSON.parse((event as MessageEvent).data) as StateTick;
        if (!cancelled) {
          setSnapshot((prev) => (prev ? applyTick(prev, tick) : prev));
        }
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
  skill?: string;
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

export interface McpAsk {
  ok?: boolean;
  error?: string;
  tool?: string;
  headline?: string;
  evidence?: string;
  status?: string;
  reason?: string | null;
  common_name?: string;
  line_name?: string;
  bikes?: number | null;
  empty_docks?: number | { common_name?: string; bikes?: number | null; total_docks?: number | null }[] | null;
  count?: number;
  total?: number;
  sla_breach_count?: number;
  fleet_fresh_pct?: number | null;
  extreme_dock_count?: number;
  rail?: { line_name?: string; status?: string }[];
  bus_special_count?: number;
  ossieDataset?: string;
  camera_id?: string;
  freshness?: string;
  replay_day?: string;
  action_id?: string;
  published?: boolean;
  write_path?: string;
  governance?: { effect?: string; policy_id?: string; tags?: string[] };
  rows?: { camera_id?: string; decision?: string; actor?: string; updated_ts?: string }[];
  actions?: { action_id?: string; kind?: string; camera_id?: string }[];
}

async function readMcpAsk(path: string): Promise<McpAsk> {
  const response = await fetch(path);
  const body = await response.json().catch(() => ({}));
  if (!response.ok && !body.error) return { ok: false, error: `HTTP ${response.status}` };
  return body as McpAsk;
}

/** Read-only dock lookup. Same MCP tool an external host calls. */
export async function askDock(dockId: string): Promise<McpAsk> {
  return readMcpAsk(`/api/dock-ask/${encodeURIComponent(dockId)}`);
}

/** Read-only rail or bus line lookup. Same MCP tool an external host calls. */
export async function askTransit(lineId: string): Promise<McpAsk> {
  return readMcpAsk(`/api/transit-ask/${encodeURIComponent(lineId)}`);
}

/** Read-only corridor history. Same MCP tool an external host calls. */
export async function askCorridor(segmentId?: string, asOf?: string): Promise<McpAsk> {
  const params = new URLSearchParams();
  if (segmentId) params.set("segment_id", segmentId);
  if (asOf) params.set("as_of", asOf);
  const query = params.toString() ? `?${params.toString()}` : "";
  return readMcpAsk(`/api/corridor-ask${query}`);
}

/** Duty chip: cameras breaching the Ossie freshness SLA. */
export async function askFleet(): Promise<McpAsk> {
  return readMcpAsk("/api/fleet-ask");
}

/** Duty chip: empty docks and disrupted lines. */
export async function askMobility(): Promise<McpAsk> {
  return readMcpAsk("/api/mobility-ask");
}

/** Duty chip: tickets waiting at the HITL gate. */
export async function askPending(): Promise<McpAsk> {
  return readMcpAsk("/api/pending-ask");
}

/** Read-only approval audit. Same MCP tool an external host calls. */
export async function askAudit(n = 5): Promise<McpAsk> {
  return readMcpAsk(`/api/audit-ask?n=${encodeURIComponent(String(n))}`);
}

/** Replay yesterday for one camera. Same MCP tool the pull agent calls. */
export async function replayCamera(cameraId: string): Promise<McpAsk> {
  const response = await fetch(`/api/camera-replay/${encodeURIComponent(cameraId)}`, {
    method: "POST",
  });
  const body = await response.json().catch(() => ({}));
  if (!response.ok && !body.error) return { ok: false, error: `HTTP ${response.status}` };
  return body as McpAsk;
}

export interface McpToolSpec {
  name: string;
  description?: string;
  inputSchema?: {
    type?: string;
    properties?: Record<string, { type?: string; description?: string }>;
    required?: string[];
  };
}

/** MCP tools/list for the board inspector. */
export async function listMcpTools(): Promise<McpToolSpec[]> {
  const response = await fetch("/api/mcp/tools");
  const body = await response.json().catch(() => ({}));
  if (!response.ok) {
    throw new Error(typeof body.error === "string" ? body.error : `HTTP ${response.status}`);
  }
  return Array.isArray(body.tools) ? body.tools as McpToolSpec[] : [];
}

/** Read-only inspector call. Same MCP tools/call an external host uses. */
export async function callMcpTool(
  name: string,
  args: Record<string, unknown>,
): Promise<Record<string, unknown>> {
  const response = await fetch("/api/mcp/call", {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ name, arguments: args }),
  });
  const body = await response.json().catch(() => ({}));
  if (!response.ok && body.ok !== false && !body.error) {
    return { ok: false, error: `HTTP ${response.status}` };
  }
  return body as Record<string, unknown>;
}

/** Flip the HITL enforcement gate. When off, arriving actions auto-execute. */
export async function setHitl(
  enforced: boolean,
): Promise<{ ok: boolean; hitlEnforced?: boolean; error?: string }> {
  const response = await fetch("/api/hitl", {
    method: "PUT",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ hitlEnforced: enforced }),
  });
  const body = await response.json().catch(() => ({}));
  if (response.ok) {
    return {
      ok: true,
      hitlEnforced: typeof body.hitlEnforced === "boolean" ? body.hitlEnforced : enforced,
    };
  }
  return { ok: false, error: body.error ?? `HTTP ${response.status}` };
}
