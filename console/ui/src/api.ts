import { useEffect, useState } from "react";
import type { AgentAction, StateSnapshot } from "@streamhouse/types";

/**
 * Live state over SSE with a fetch fallback. The BFF recomputes freshness on
 * every push, so the UI never holds staleness logic of its own.
 */
export function useConsoleState(): {
  snapshot: StateSnapshot | null;
  agentActions: AgentAction[];
} {
  const [snapshot, setSnapshot] = useState<StateSnapshot | null>(null);
  const [agentActions, setAgentActions] = useState<AgentAction[]>([]);

  useEffect(() => {
    let cancelled = false;
    const applySnapshot = (data: StateSnapshot) => {
      if (!cancelled) setSnapshot(data);
    };
    const applyAgent = (data: { actions: AgentAction[] }) => {
      if (!cancelled) setAgentActions(data.actions);
    };

    fetch("/api/state")
      .then((r) => (r.ok ? r.json() : null))
      .then((initial) => initial && applySnapshot(initial))
      .catch(() => undefined);
    fetch("/api/agent-events")
      .then((r) => (r.ok ? r.json() : null))
      .then((initial) => initial && applyAgent(initial))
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
        applyAgent(JSON.parse((event as MessageEvent).data));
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

  return { snapshot, agentActions };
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
