import type { CityChargePoint } from "@streamhouse/types";

export function ChargeDetail({ point, onClose }: { point: CityChargePoint; onClose: () => void }) {
  const color = point.status === "BLOCKED" ? "#e05555" : point.status === "IN_USE" ? "#e0a83a" : "#3fb96f";
  return (
    <>
      <h2>
        Charge point{" "}
        <button className="ghost" style={{ float: "right", font: "inherit", cursor: "pointer", color: "inherit", background: "none", border: "none" }} onClick={onClose}>
          ✕
        </button>
      </h2>
      <div className="kv"><span className="k">name</span><span>{point.name}</span></div>
      <div className="kv"><span className="k">area</span><span>{point.borough || "—"}</span></div>
      <div className="kv">
        <span className="k">status</span>
        <span style={{ color, fontWeight: 700 }}>{point.status}</span>
      </div>
      <div className="kv"><span className="k">busy connectors</span><span>{point.busy_evses} / {point.total_evses}</span></div>
      <div className="kv"><span className="k">updated</span><span>{point.updated_at ?? "—"}</span></div>
      <div className="kv" style={{ marginTop: 8 }}>
        <span className="k" style={{ fontSize: 10 }}>
          Qwello open charge-point data. Status is available, in use, or blocked.
        </span>
      </div>
    </>
  );
}
