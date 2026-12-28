import { useState } from "react";
import {
  askCorridor,
  askFleet,
  askMobility,
  askPending,
  type McpAsk,
} from "../api";
import { McpAnswer } from "./McpAnswer";

type DutyChipId = "fleet" | "mobility" | "pending" | "corridor";

const CHIPS: {
  id: DutyChipId;
  label: string;
  title: string;
  tool: string;
}[] = [
  {
    id: "fleet",
    label: "SLA breaches",
    title: "Which cameras breach the freshness SLA right now?",
    tool: "city_fleet_freshness",
  },
  {
    id: "mobility",
    label: "Empty docks",
    title: "Which docks are empty and which lines are disrupted?",
    tool: "city_mobility_watch",
  },
  {
    id: "pending",
    label: "Pending approvals",
    title: "Which actions are waiting at PENDING_APPROVAL?",
    tool: "agent_pending_actions",
  },
  {
    id: "corridor",
    label: "Corridor 14:05",
    title: "Why was the corridor blocked at 14:05?",
    tool: "city_corridor_history",
  },
];

function emptyDockCount(answer: McpAsk): number | null {
  return Array.isArray(answer.empty_docks) ? answer.empty_docks.length : null;
}

function summaryFor(id: DutyChipId, answer: McpAsk): string {
  if (answer.ok === false) return "";
  if (id === "fleet") {
    const pct = answer.fleet_fresh_pct;
    const share = typeof pct === "number" ? `${Math.round(pct * 100)}% fresh` : "no cameras";
    return `${answer.sla_breach_count ?? "?"} of ${answer.total ?? "?"} cameras breach the freshness SLA (${share}).`;
  }
  if (id === "mobility") {
    const empty = emptyDockCount(answer);
    const rail = (answer.rail ?? [])
      .map((row) => `${row.line_name ?? "line"} is ${row.status ?? "disrupted"}`)
      .join(", ") || "none";
    return `${answer.extreme_dock_count ?? empty ?? "?"} docks at an extreme. Empty docks: ${empty ?? "?"}. Rail: ${rail}. ${answer.bus_special_count ?? 0} bus routes on special service.`;
  }
  if (id === "pending") {
    return `${answer.count ?? answer.actions?.length ?? 0} actions are waiting at PENDING_APPROVAL.`;
  }
  return answer.headline ?? `${answer.count ?? 0} corridor verdicts`;
}

async function runChip(id: DutyChipId): Promise<McpAsk> {
  if (id === "fleet") return askFleet();
  if (id === "mobility") return askMobility();
  if (id === "pending") return askPending();
  return askCorridor(undefined, "14:05");
}

/** Ask-city duty questions as one-click chips. Each chip calls one MCP tool. */
export function DutyChips() {
  const [active, setActive] = useState<DutyChipId | null>(null);
  const [asking, setAsking] = useState<DutyChipId | null>(null);
  const [answer, setAnswer] = useState<McpAsk | null>(null);

  const click = async (id: DutyChipId) => {
    setActive(id);
    setAsking(id);
    setAnswer(null);
    try {
      setAnswer(await runChip(id));
    } catch (error) {
      setAnswer({ ok: false, error: String(error).slice(0, 160) });
    } finally {
      setAsking(null);
    }
  };

  const chip = CHIPS.find((row) => row.id === active) ?? null;

  return (
    <div className="duty-chips">
      <div className="header-group">
        <span className="header-group-label">ASK</span>
        {CHIPS.map((row) => (
          <button
            key={row.id}
            type="button"
            className={`context-chip duty-chip ${active === row.id ? "active" : ""}`}
            title={row.title}
            disabled={asking !== null}
            onClick={() => void click(row.id)}
          >
            {asking === row.id ? "Asking…" : row.label}
          </button>
        ))}
      </div>
      {chip && answer && (
        <McpAnswer
          answer={answer}
          summary={`${chip.tool}: ${summaryFor(chip.id, answer)}`}
        />
      )}
    </div>
  );
}
