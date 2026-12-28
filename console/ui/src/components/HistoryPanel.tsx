import { useState } from "react";
import type { HistoryBeat, HistoryRow } from "@streamhouse/types";

async function loadBeat(path: string): Promise<HistoryBeat> {
  const response = await fetch(path);
  const body = (await response.json().catch(() => ({}))) as HistoryBeat & { error?: string };
  if (!response.ok) {
    throw new Error(body.error ?? `HTTP ${response.status}`);
  }
  return body;
}

function cell(row: HistoryRow, key: string): string {
  const value = row[key];
  return value == null || value === "" ? "–" : String(value);
}

export function HistoryPanel({
  cameraId,
  onClose,
  operatorMode = false,
}: {
  cameraId: string | null;
  onClose: () => void;
  operatorMode?: boolean;
}) {
  const [beat, setBeat] = useState<HistoryBeat | null>(null);
  const [busy, setBusy] = useState<string | null>(null);
  const [error, setError] = useState<string | null>(null);

  const run = async (label: string, path: string) => {
    setBusy(label);
    setError(null);
    try {
      setBeat(await loadBeat(path));
    } catch (err) {
      setBeat(null);
      setError(err instanceof Error ? err.message : String(err));
    } finally {
      setBusy(null);
    }
  };

  const columns = beat?.rows[0] ? Object.keys(beat.rows[0]) : [];

  return (
    <aside className="history">
      <h2>
        {operatorMode ? "Yesterday" : "History"}{" "}
        <button className="ghost history-close" onClick={onClose}>
          ✕
        </button>
      </h2>
      <p className="history-lead">
        {operatorMode
          ? "Yesterday's corridor verdicts and the officer approval trail."
          : "Iceberg time-travel over Flink SQL. The live board still reads Fluss."}
      </p>
      <div className="history-beats">
        <button
          disabled={busy !== null}
          onClick={() => run("postmortem", "/api/history/corridor/postmortem")}
        >
          {busy === "postmortem" ? "Querying…" : "Corridor post-mortem"}
        </button>
        <button
          disabled={busy !== null}
          onClick={() => run("audit", "/api/history/audit")}
        >
          {busy === "audit" ? "Querying…" : "Approval audit"}
        </button>
        <button
          disabled={busy !== null}
          onClick={() => run("corridor", "/api/history/corridor")}
        >
          {busy === "corridor" ? "Querying…" : "Corridor · last 24 h"}
        </button>
        {cameraId && (
          <button
            disabled={busy !== null}
            onClick={() => run("camera", `/api/history/camera/${encodeURIComponent(cameraId)}`)}
          >
            {busy === "camera" ? "Querying…" : "This camera · 24 h"}
          </button>
        )}
      </div>
      {error && <p className="history-error">{error}</p>}
      {beat && (
        <>
          {beat.question && <p className="history-question">{beat.question}</p>}
          {beat.headline && <p className="history-headline">{beat.headline}</p>}
          {beat.ossieRelationship || beat.ossieDataset ? (
            <p className="history-ossie">
              Ossie {beat.ossieRelationship ?? beat.ossieDataset}
            </p>
          ) : null}
          <div className="history-table-wrap">
            <table className="history-table">
              <thead>
                <tr>
                  {columns.map((col) => (
                    <th key={col}>{col}</th>
                  ))}
                </tr>
              </thead>
              <tbody>
                {beat.rows.map((row, idx) => (
                  <tr key={`${cell(row, "updated_ts")}-${idx}`}>
                    {columns.map((col) => (
                      <td key={col} title={cell(row, col)}>
                        {cell(row, col)}
                      </td>
                    ))}
                  </tr>
                ))}
              </tbody>
            </table>
            {beat.rows.length === 0 && (
              <p className="empty">
                {operatorMode ? "No rows for this beat." : "No Iceberg rows for this beat."}
              </p>
            )}
          </div>
        </>
      )}
    </aside>
  );
}
