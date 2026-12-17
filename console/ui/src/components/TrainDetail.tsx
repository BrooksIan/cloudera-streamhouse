import type { CityTrain } from "@streamhouse/types";

function fmtEta(s: number | null): string {
  if (s === null) return "—";
  if (s < 45) return "due";
  return `${Math.round(s / 60)} min`;
}

export function TrainDetail({ train, onClose }: { train: CityTrain; onClose: () => void }) {
  return (
    <>
      <h2>
        Live train{" "}
        <button className="ghost" style={{ float: "right", font: "inherit", cursor: "pointer", color: "inherit", background: "none", border: "none" }} onClick={onClose}>
          ✕
        </button>
      </h2>
      <div className="kv"><span className="k">train</span><span>{train.train_id}</span></div>
      <div className="kv"><span className="k">line</span><span>{train.line_id}</span></div>
      <div className="kv"><span className="k">destination</span><span>{train.destination || "—"}</span></div>
      <div className="kv"><span className="k">approaching</span><span>{train.station_name}</span></div>
      <div className="kv"><span className="k">platform</span><span>{train.platform ?? "—"}</span></div>
      <div className="kv"><span className="k">position</span><span>{train.current_location ?? "—"}</span></div>
      <div className="kv"><span className="k">eta</span><span>{fmtEta(train.time_to_station_s)}</span></div>
      <div className="kv" style={{ marginTop: 8 }}>
        <span className="k" style={{ fontSize: 10 }}>
          Position derived from TfL arrivals at rail interchanges (not raw GPS) · Contains TfL Open Data
        </span>
      </div>
    </>
  );
}
