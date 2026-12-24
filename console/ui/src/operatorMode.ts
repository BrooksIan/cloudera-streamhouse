export type BoardMode = "operator" | "presenter";

const MODE_KEY = "streamhouse.boardMode";
const OFFICER_KEY = "streamhouse.officer";

export const DUTY_KINDS = [
  "corridor-blocked",
  "corridor-degraded",
  "infrastructure-fault",
  "camera-dead",
  "camera-stale",
  "replay-freshness",
] as const;

const KIND_RANK: Record<string, number> = {
  "corridor-blocked": 0,
  "infrastructure-fault": 1,
  "camera-dead": 2,
  "corridor-degraded": 3,
  "camera-stale": 4,
  "replay-freshness": 5,
  "route-advisory": 6,
  "dock-rebalance": 7,
  "arrival-confirmed": 8,
};

export function loadBoardMode(): BoardMode {
  try {
    return localStorage.getItem(MODE_KEY) === "presenter" ? "presenter" : "operator";
  } catch {
    return "operator";
  }
}

export function saveBoardMode(mode: BoardMode): void {
  try {
    localStorage.setItem(MODE_KEY, mode);
  } catch {
    /* private mode */
  }
}

export function loadOfficer(): string {
  try {
    return (localStorage.getItem(OFFICER_KEY) ?? "").slice(0, 80);
  } catch {
    return "";
  }
}

export function saveOfficer(name: string): void {
  try {
    localStorage.setItem(OFFICER_KEY, name.slice(0, 80));
  } catch {
    /* private mode */
  }
}

export function dutyRank(kind: string): number {
  return KIND_RANK[kind] ?? 9;
}
