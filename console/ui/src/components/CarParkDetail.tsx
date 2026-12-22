import type { CityCarPark } from "@streamhouse/types";

export function CarParkDetail({ park, onClose }: { park: CityCarPark; onClose: () => void }) {
  return (
    <>
      <h2>
        Car park{" "}
        <button className="ghost" style={{ float: "right", font: "inherit", cursor: "pointer", color: "inherit", background: "none", border: "none" }} onClick={onClose}>
          ✕
        </button>
      </h2>
      <div className="kv"><span className="k">name</span><span>{park.name}</span></div>
      <div className="kv"><span className="k">open</span><span>{park.open ? "yes" : "no"}</span></div>
      <div className="kv"><span className="k">spaces</span><span>{park.spaces ?? "—"}</span></div>
      <div className="kv"><span className="k">disabled bays</span><span>{park.disabled_bays ?? "—"}</span></div>
      <div className="kv">
        <span className="k">free</span>
        <span>{park.occupancy_known ? (park.free ?? "—") : "occupancy feed unavailable"}</span>
      </div>
      <div className="kv"><span className="k">occupied</span><span>{park.occupancy_known ? (park.occupied ?? "—") : "—"}</span></div>
      <div className="kv" style={{ marginTop: 8 }}>
        <span className="k" style={{ fontSize: 10 }}>
          Contains TfL Open Data (Car parks)
        </span>
      </div>
    </>
  );
}
