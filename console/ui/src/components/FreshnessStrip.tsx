import type { FleetStats } from "@streamhouse/types";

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
}: {
  stats: FleetStats | null;
  cases: number;
  disruptedRoads: number;
  pending: number;
  operatorMode?: boolean;
}) {
  if (!stats || stats.total === 0) {
    return <div className="metric"><div className="label">fleet</div><div className="value">waiting for stream…</div></div>;
  }
  const freshPct = Math.round((stats.fresh / stats.total) * 100);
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
        <div className={`value ${stats.slaBreaches === 0 ? "good" : "bad"}`}>{stats.slaBreaches}</div>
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
