import { useEffect, useState } from "react";
import type { StateSnapshot } from "@streamhouse/types";

/**
 * Live state over SSE with a fetch fallback. The BFF recomputes freshness on
 * every push, so the UI never holds staleness logic of its own.
 */
export function useSnapshot(): StateSnapshot | null {
  const [snapshot, setSnapshot] = useState<StateSnapshot | null>(null);

  useEffect(() => {
    let cancelled = false;
    const apply = (data: StateSnapshot) => {
      if (!cancelled) setSnapshot(data);
    };

    fetch("/api/state")
      .then((r) => (r.ok ? r.json() : null))
      .then((initial) => initial && apply(initial))
      .catch(() => undefined);

    const source = new EventSource("/api/events");
    source.addEventListener("snapshot", (event) => {
      try {
        apply(JSON.parse((event as MessageEvent).data) as StateSnapshot);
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

  return snapshot;
}
