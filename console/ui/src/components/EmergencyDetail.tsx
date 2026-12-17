import type { CityAppliance, CityIncident } from "@streamhouse/types";

/** Detail panel for the emergency-response layer: a selected appliance
 *  (with its live assignment) or a selected open incident. */
export function EmergencyDetail({
  appliance,
  incident,
  onClose,
}: {
  appliance?: CityAppliance | null;
  incident?: CityIncident | null;
  onClose: () => void;
}) {
  const close = (
    <button
      className="ghost"
      style={{ float: "right", font: "inherit", cursor: "pointer", color: "inherit", background: "none", border: "none" }}
      onClick={onClose}
    >
      ✕
    </button>
  );
  if (appliance) {
    return (
      <>
        <h2>Fire appliance {close}</h2>
        <div className="kv"><span className="k">call sign</span><span>{appliance.call_sign}</span></div>
        <div className="kv"><span className="k">station</span><span>{appliance.station}</span></div>
        <div className="kv"><span className="k">status</span><span>{appliance.status}</span></div>
        <div className="kv"><span className="k">speed</span><span>{appliance.speed_kph} kph</span></div>
        <div className="kv"><span className="k">assigned</span><span>{appliance.incident_id ?? "—"}</span></div>
        {appliance.incident_type && (
          <div className="kv"><span className="k">incident</span><span>{appliance.incident_type}</span></div>
        )}
        <div className="kv" style={{ marginTop: 8 }}>
          <span className="k" style={{ fontSize: 10 }}>
            Simulated blue-light fleet (LFB AVL stand-in) · corridor verdicts on agent feed
          </span>
        </div>
      </>
    );
  }
  if (incident) {
    return (
      <>
        <h2>Incident {close}</h2>
        <div className="kv"><span className="k">id</span><span>{incident.incident_id}</span></div>
        <div className="kv"><span className="k">type</span><span>{incident.type}</span></div>
        <div className="kv"><span className="k">address</span><span>{incident.address}</span></div>
        <div className="kv"><span className="k">assigned</span><span>{incident.assigned ?? "—"}</span></div>
        <div className="kv"><span className="k">opened</span><span>{new Date(incident.opened_at).toLocaleTimeString()}</span></div>
        <div className="kv" style={{ marginTop: 8 }}>
          <span className="k" style={{ fontSize: 10 }}>
            Simulated LFB incident feed · agent verifies the response corridor live
          </span>
        </div>
      </>
    );
  }
  return null;
}
