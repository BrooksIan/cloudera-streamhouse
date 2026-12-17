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
): Promise<{ ok: boolean; error?: string }> {
  const response = await fetch(`/api/agent-actions/${encodeURIComponent(actionId)}/decision`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ decision, actor: "console-operator" }),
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
