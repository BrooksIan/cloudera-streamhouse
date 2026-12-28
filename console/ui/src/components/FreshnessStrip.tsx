import type { FleetStats, OssieMetricReport } from "@streamhouse/types";

function fmtP95(ms: number | null): string {
  if (ms === null) return "—";
  return `${Math.round(ms / 60_000)}m`;
}

export function FreshnessStrip({
  stats,
  cases,
  disruptedRoads,
  pending,
  operatorMode = false,
  ossieMetrics = null,
}: {
  stats: FleetStats | null;
  cases: number;
  disruptedRoads: number;
  pending: number;
  operatorMode?: boolean;
  ossieMetrics?: OssieMetricReport | null;
}) {
  if (!stats || stats.total === 0) {
    return <div className="metric"><div className="label">fleet</div><div className="value">waiting for stream…</div></div>;
  }
  const ossiePct = ossieMetrics?.values?.fleet_fresh_pct;
  const ossieBreaches = ossieMetrics?.values?.sla_breach_count;
  const freshPct = typeof ossiePct === "number"
    ? Math.round(ossiePct * 100)
    : Math.round((stats.fresh / stats.total) * 100);
  const slaBreaches = typeof ossieBreaches === "number" ? ossieBreaches : stats.slaBreaches;
  const grade = freshPct >= 90 ? "good" : freshPct >= 70 ? "warn" : "bad";
  return (
    <>
      <div className="metric">
        <div className="label">fleet % fresh</div>
        <div className={`value ${grade}`}>{freshPct}%</div>
      </div>
      <div className="metric">
        <div className="label">p95 staleness</div>
        <div className="value">{fmtP95(stats.p95StalenessMs)}</div>
      </div>
      <div className="metric">
        <div className="label">{operatorMode ? "late cameras" : "SLA breaches"}</div>
        <div className={`value ${slaBreaches === 0 ? "good" : "bad"}`}>{slaBreaches}</div>
      </div>
      <div className="metric">
        <div className="label">fleet size</div>
        <div className="value">{stats.total}</div>
      </div>
      <div className="metric">
        <div className="label">newest capture age</div>
        <div className="value">{fmtP95(stats.newestObservationAgeMs)}</div>
      </div>
      <div className="metric">
        <div className="label">open cases</div>
        <div className={`value ${cases === 0 ? "good" : "bad"}`}>{cases}</div>
      </div>
      <div className="metric">
        <div className="label">disrupted roads</div>
        <div className={`value ${disruptedRoads === 0 ? "good" : "warn"}`}>{disruptedRoads}</div>
      </div>
      <div className="metric">
        <div className="label">pending rings</div>
        <div className={`value ${pending === 0 ? "good" : "warn"}`}>{pending}</div>
      </div>
    </>
  );
}
