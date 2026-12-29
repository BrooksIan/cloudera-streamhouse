import { useCallback, useEffect, useMemo, useState } from "react";
import type {
  AgentAction,
  CameraView,
  CityBikeDock,
  CityBus,
  CityCarPark,
  CityChargePoint,
  CityCorridorCase,
  CityTrain,
  RailLine,
  OssieMetricReport,
  OssieSemantics,
  StateSnapshot,
} from "@streamhouse/types";
import { MapPanel } from "./components/MapPanel";
import { MapLayers } from "./components/MapLayers";
import { CameraDetail } from "./components/CameraDetail";
import { DockDetail } from "./components/DockDetail";
import { CarParkDetail } from "./components/CarParkDetail";
import { ChargeDetail } from "./components/ChargeDetail";
import { BusDetail } from "./components/BusDetail";
import { EmergencyDetail } from "./components/EmergencyDetail";
import { TrainDetail } from "./components/TrainDetail";
import { FreshnessStrip } from "./components/FreshnessStrip";
import { AgentFeed } from "./components/AgentFeed";
import { HistoryPanel } from "./components/HistoryPanel";
import { RoadWatch } from "./components/RoadWatch";
import { TransitWatch } from "./components/TransitWatch";
import { AirWatch } from "./components/AirWatch";
import { RoadStatusWatch } from "./components/RoadStatusWatch";
import { CaseInbox } from "./components/CaseInbox";
import { DutyChips } from "./components/DutyChips";
import { ToolInspector } from "./components/ToolInspector";
import { askRoadWatch, fetchBusRoute, useConsoleState, type BusRoute, type RoadWatchReport } from "./api";
import { camerasAlongPath, responsePath } from "./response";
import { DUTY_LAYERS, ALL_LAYERS, PRESENTER_LAYERS, loadMapLayers, saveMapLayers, type MapLayerState } from "./mapLayers";
import {
  loadBoardMode,
  saveBoardMode,
  type BoardMode,
} from "./operatorMode";

type WatchDrawer = "air" | "cases" | "roads" | "transit" | "roadWatch" | "history" | "semantics" | "tools";

/** Max pulsing rings on the map: the N most-stale pending breaches. */
const MAP_PENDING_CAP = 25;

export function App() {
  const { snapshot, agentActions, hitlEnforced } = useConsoleState();
  const [selected, setSelected] = useState<string | null>(null);
  // Docking station opened from a map square click; mutually exclusive with
  // the camera detail panel.
  const [selectedDock, setSelectedDock] = useState<string | null>(null);
  const [selectedCarPark, setSelectedCarPark] = useState<string | null>(null);
  const [selectedCharge, setSelectedCharge] = useState<string | null>(null);
  // Bus dot opened from the map; third mutually-exclusive detail panel.
  const [selectedBus, setSelectedBus] = useState<string | null>(null);
  // Train dot opened from the map; fourth mutually-exclusive detail panel.
  const [selectedTrain, setSelectedTrain] = useState<string | null>(null);
  // Emergency layer: appliance triangle or incident ring clicked on the map.
  const [selectedEmergency, setSelectedEmergency] = useState<
    { kind: "appliance" | "incident"; id: string } | null
  >(null);
  // Static rail route geometry, fetched once — never rides the SSE snapshot.
  const [railLines, setRailLines] = useState<RailLine[]>([]);
  const [drawer, setDrawer] = useState<WatchDrawer | null>(null);
  const [selectedCase, setSelectedCase] = useState<string | null>(null);
  const [boardMode, setBoardMode] = useState<BoardMode>(() => loadBoardMode());
  const operatorMode = boardMode === "operator";
  const [mapLayers, setMapLayers] = useState<MapLayerState>(() =>
    loadMapLayers(loadBoardMode() === "operator" ? DUTY_LAYERS : PRESENTER_LAYERS),
  );
  const [roadWatchLoading, setRoadWatchLoading] = useState(false);
  const [roadWatch, setRoadWatch] = useState<RoadWatchReport | null>(null);
  const [busRoute, setBusRoute] = useState<BusRoute | null>(null);
  const [busRouteStatus, setBusRouteStatus] = useState<"loading" | "missing" | "idle">("idle");
  const [semantics, setSemantics] = useState<OssieSemantics | null>(null);
  const [ossieMetrics, setOssieMetrics] = useState<OssieMetricReport | null>(null);
  const toggleDrawer = (id: WatchDrawer) => {
    setDrawer((current) => (current === id ? null : id));
  };
  const updateMapLayers = (next: MapLayerState) => {
    setMapLayers(next);
    saveMapLayers(next);
  };
  const switchBoardMode = (next: BoardMode) => {
    setBoardMode(next);
    saveBoardMode(next);
    const layers = next === "operator" ? DUTY_LAYERS : PRESENTER_LAYERS;
    setMapLayers({ ...layers, cameraFreshness: { ...layers.cameraFreshness } });
    saveMapLayers(layers);
  };
  useEffect(() => {
    let cancelled = false;
    fetch("/api/semantics")
      .then((r) => (r.ok ? r.json() : null))
      .then((data: OssieSemantics | null) => {
        if (!cancelled && data) setSemantics(data);
      })
      .catch(() => undefined);
    const loadMetrics = () => {
      fetch("/api/metrics?scope=live")
        .then((r) => (r.ok ? r.json() : null))
        .then((data: OssieMetricReport | null) => {
          if (cancelled || !data?.ok) return;
          setOssieMetrics((current) => {
            const history = (current?.metrics ?? []).filter((metric) => metric.scope === "history");
            const historyValues = Object.fromEntries(
              history.filter((metric) => metric.ok).map((metric) => [metric.name, metric.value]),
            );
            return {
              ...data,
              metrics: [...(data.metrics ?? []), ...history],
              values: { ...(data.values ?? {}), ...historyValues },
            };
          });
        })
        .catch(() => undefined);
    };
    loadMetrics();
    const timer = window.setInterval(loadMetrics, 30_000);
    return () => {
      cancelled = true;
      window.clearInterval(timer);
    };
  }, []);
  useEffect(() => {
    if (drawer !== "semantics") return;
    let cancelled = false;
    fetch("/api/metrics?scope=history")
      .then((r) => (r.ok ? r.json() : null))
      .then((data: OssieMetricReport | null) => {
        if (cancelled || !data?.ok) return;
        setOssieMetrics((current) => {
          const live = (current?.metrics ?? []).filter((metric) => metric.scope !== "history");
          return {
            ...(current ?? data),
            ok: true,
            metrics: [...live, ...(data.metrics ?? [])],
            values: { ...(current?.values ?? {}), ...(data.values ?? {}) },
          };
        });
      })
      .catch(() => undefined);
    return () => {
      cancelled = true;
    };
  }, [drawer]);
  useEffect(() => {
    let cancelled = false;
    fetch("/api/transit-geometry")
      .then((r) => (r.ok ? r.json() : Promise.reject(new Error(`HTTP ${r.status}`))))
      .then((d: { lines: RailLine[] }) => {
        if (!cancelled) setRailLines(d.lines ?? []);
      })
      .catch(() => {
        /* map simply renders without the network overlay */
      });
    return () => {
      cancelled = true;
    };
  }, []);
  // Kind of the agent event that focused the map (null when the map itself
  // was clicked) — drives the red fault ring.
  const [selectedKind, setSelectedKind] = useState<string | null>(null);
  // Correlated works references from the focused event's evidence; the map
  // rings and frames them next to the camera.
  const [selectedCorrelations, setSelectedCorrelations] = useState<string[]>([]);
  // Stable identity: MapPanel's init effect depends on onSelect, and a fresh
  // inline closure per render would tear the map down on every SSE push.
  const selectFromMap = useCallback((cameraId: string) => {
    setFocusPoint(null);
    setSelected(cameraId);
    setSelectedDock(null);
    setSelectedCarPark(null);
    setSelectedCharge(null);
    setSelectedBus(null);
    setSelectedTrain(null);
    setSelectedKind(null);
    setSelectedCorrelations([]);
  }, []);
  const selectDockFromMap = useCallback((dockId: string) => {
    setFocusPoint(null);
    setSelected(null);
    setSelectedKind(null);
    setSelectedCorrelations([]);
    setSelectedDock(dockId);
    setSelectedCarPark(null);
    setSelectedCharge(null);
    setSelectedBus(null);
    setSelectedTrain(null);
    setSelectedEmergency(null);
  }, [])
  const selectCarParkFromMap = useCallback((carParkId: string) => {
    setFocusPoint(null);
    setSelected(null);
    setSelectedKind(null);
    setSelectedCorrelations([]);
    setSelectedDock(null);
    setSelectedCarPark(carParkId);
    setSelectedCharge(null);
    setSelectedBus(null);
    setSelectedTrain(null);
    setSelectedEmergency(null);
  }, []);
  const selectChargeFromMap = useCallback((chargeId: string) => {
    setFocusPoint(null);
    setSelected(null);
    setSelectedKind(null);
    setSelectedCorrelations([]);
    setSelectedDock(null);
    setSelectedCarPark(null);
    setSelectedCharge(chargeId);
    setSelectedBus(null);
    setSelectedTrain(null);
    setSelectedEmergency(null);
  }, []);
  const selectBusFromMap = useCallback((vehicleId: string) => {
    setFocusPoint(null);
    setSelected(null);
    setSelectedKind(null);
    setSelectedCorrelations([]);
    setSelectedDock(null);
    setSelectedCarPark(null);
    setSelectedCharge(null);
    setSelectedBus(vehicleId);
    setSelectedTrain(null);
  setSelectedEmergency(null);
  }, []);
  const selectTrainFromMap = useCallback((trainId: string) => {
    setFocusPoint(null);
    setSelected(null);
    setSelectedKind(null);
    setSelectedCorrelations([]);
    setSelectedDock(null);
    setSelectedBus(null);
    setSelectedCarPark(null);
    setSelectedCharge(null);
    setSelectedTrain(trainId);
  setSelectedEmergency(null);
  }, []);
  const selectEmergencyFromMap = useCallback((kind: "appliance" | "incident", id: string) => {
    setFocusPoint(null);
    setSelected(null);
    setSelectedKind(null);
    setSelectedCorrelations([]);
    setSelectedDock(null);
    setSelectedBus(null);
    setSelectedTrain(null);
    setSelectedCarPark(null);
    setSelectedCharge(null);
    setSelectedEmergency({ kind, id });
  }, []);
  // Raw map focus for events whose entity is not in the live snapshot
  // (e.g. a route advisory's corridor hub, or a dock that left the feed):
  // fly to the emission-time coordinates carried in the evidence.
  const [focusPoint, setFocusPoint] = useState<{ lat: number; lon: number } | null>(null);
  const locateFromFeed = useCallback(
    (cameraId: string, kind?: string, correlations?: string[],
     point?: { lat: number; lon: number }) => {
    const focusCoordinates = () => {
      if (point) {
        setSelected(null);
        setSelectedDock(null);
        setSelectedCarPark(null);
        setSelectedCharge(null);
        setSelectedBus(null);
        setSelectedTrain(null);
        setSelectedKind(null);
        setSelectedCorrelations([]);
        setFocusPoint(point);
      }
    };
    // Dock-rebalance actions carry the dock_id in camera_id: route them to
    // the dock focus (ring + fly-to + docking status panel), not the camera.
    if (kind === "dock-rebalance" || snapshot?.bikes.some((d) => d.dock_id === cameraId)) {
      const dock = snapshot?.bikes.find((d) => d.dock_id === cameraId);
      if (dock) {
        setSelected(null);
        setSelectedBus(null);
        setSelectedTrain(null);
        setSelectedCarPark(null);
        setSelectedCharge(null);
        setSelectedKind(null);
        setSelectedCorrelations([]);
        setFocusPoint(null);
        setSelectedDock(cameraId);
        return;
      }
      focusCoordinates();
      return;
    }
    const camera = snapshot?.cameras.find((c) => c.camera_id === cameraId);
    if (camera) {
      setFocusPoint(null);
      setSelected(cameraId);
      setSelectedDock(null);
      setSelectedCarPark(null);
      setSelectedCharge(null);
      setSelectedBus(null);
      setSelectedTrain(null);
      setSelectedKind(kind ?? null);
      setSelectedCorrelations(correlations ?? []);
      return;
    }
    focusCoordinates();
  }, [snapshot]);

  // Correlated work sites for the focused event: full disruption records
  // (with coordinates) joined against the live fusion domain.
  const focusWorkzones = useMemo(() => {
    if (selectedCorrelations.length === 0 || !snapshot) return [];
    const ids = new Set(selectedCorrelations);
    return snapshot.disruptions.filter((d) => ids.has(d.disruption_id));
  }, [selectedCorrelations, snapshot]);

  const selectedCamera: CameraView | null = useMemo(
    () => snapshot?.cameras.find((c) => c.camera_id === selected) ?? null,
    [snapshot, selected],
  );

  const selectedDockData: CityBikeDock | null = useMemo(
    () => snapshot?.bikes.find((d) => d.dock_id === selectedDock) ?? null,
    [snapshot, selectedDock],
  );
  const selectedCarParkData: CityCarPark | null = useMemo(
    () => snapshot?.carParks?.find((park) => park.car_park_id === selectedCarPark) ?? null,
    [snapshot, selectedCarPark],
  );
  const selectedChargeData: CityChargePoint | null = useMemo(
    () => snapshot?.chargeAlerts?.find((point) => point.charge_id === selectedCharge) ?? null,
    [snapshot, selectedCharge],
  );

  const selectedBusData: CityBus | null = useMemo(
    () => snapshot?.buses.find((b) => b.vehicle_id === selectedBus) ?? null,
    [snapshot, selectedBus],
  );
  const openBusLine = selectedBusData?.line_id ?? "";
  useEffect(() => {
    if (!openBusLine) {
      setBusRoute(null);
      setBusRouteStatus("idle");
      return;
    }
    let cancelled = false;
    setBusRoute(null);
    setBusRouteStatus("loading");
    fetchBusRoute(openBusLine)
      .then((route) => {
        if (cancelled) return;
        setBusRoute(route);
        setBusRouteStatus("idle");
      })
      .catch(() => {
        if (cancelled) return;
        setBusRoute(null);
        setBusRouteStatus("missing");
      });
    return () => {
      cancelled = true;
    };
  }, [openBusLine]);

  const selectedTrainData: CityTrain | null = useMemo(
    () => snapshot?.trains.find((t) => t.train_id === selectedTrain) ?? null,
    [snapshot, selectedTrain],
  );

  const selectedApplianceData = useMemo(
    () => snapshot?.appliances.find((a) => a.appliance_id === selectedEmergency?.id) ?? null,
    [snapshot, selectedEmergency],
  );
  const selectedIncidentData = useMemo(
    () => snapshot?.incidents.find((i) => i.incident_id === selectedEmergency?.id) ?? null,
    [snapshot, selectedEmergency],
  );
  const openResponse = useMemo(
    () => responsePath(
      selectedEmergency?.kind === "appliance" ? selectedApplianceData : null,
      selectedEmergency?.kind === "incident" ? selectedIncidentData : null,
      snapshot?.appliances ?? [],
      snapshot?.incidents ?? [],
    ),
    [selectedEmergency, selectedApplianceData, selectedIncidentData, snapshot],
  );
  const responseCameras = useMemo(
    () => (openResponse ? camerasAlongPath(snapshot?.cameras ?? [], openResponse.points) : []),
    [openResponse, snapshot],
  );

  // Ring only cameras that BOTH have an open decision AND are currently
  // breaching: rank by the camera's live staleness (not the frozen evidence
  // staleness), so a recovered camera drops out of the rings while its
  // action still waits in the feed. Superseded duplicates never ring, and
  // the newest action per camera+kind stands for the camera.
  const pendingCameraIds = useMemo(() => {
    if (!snapshot) return [];
    const byId = new Map(snapshot.cameras.map((c) => [c.camera_id, c]));
    const newest = new Map<string, AgentAction>();
    for (const a of agentActions) {
      if (a.status !== "PENDING_APPROVAL" || a.superseded_by) continue;
      const key = `${a.camera_id}|${a.kind}`;
      const current = newest.get(key);
      if (!current || a.updated_ts > current.updated_ts) newest.set(key, a);
    }
    const seen = new Set<string>();
    const ranked: { id: string; age: number }[] = [];
    for (const action of newest.values()) {
      if (seen.has(action.camera_id)) continue;
      seen.add(action.camera_id);
      const camera = byId.get(action.camera_id);
      if (!camera || camera.freshness === "fresh") continue;
      ranked.push({ id: action.camera_id, age: camera.ageMs ?? Number.MAX_SAFE_INTEGER });
    }
    ranked.sort((a, b) => b.age - a.age);
    return ranked.slice(0, MAP_PENDING_CAP).map((r) => r.id);
  }, [agentActions, snapshot]);

  return (
    <>
      <header className="header">
        <h1>{operatorMode ? "LONDON DUTY BOARD" : "STREAMHOUSE · CITY CURRENT-STATE BOARD"}</h1>
        <div className="board-mode">
          <button
            type="button"
            className={`hitl-toggle ${operatorMode ? "enforced" : ""}`}
            onClick={() => switchBoardMode("operator")}
          >
            OPERATOR
          </button>
          <button
            type="button"
            className={`hitl-toggle ${!operatorMode ? "enforced" : ""}`}
            onClick={() => switchBoardMode("presenter")}
          >
            PRESENTER
          </button>
        </div>
        <div className="header-group">
          <span className="header-group-label">DUTY</span>
          <button
            className={`context-chip transit-toggle ${drawer === "cases" ? "active" : ""}`}
            onClick={() => toggleDrawer("cases")}
            title="Open duty cases for watched roads that are not Good"
          >
            CASES {snapshot ? (snapshot.cases ?? []).length : "…"}
          </button>
          <button
            className={`context-chip transit-toggle ${drawer === "roads" ? "active" : ""}`}
            onClick={() => toggleDrawer("roads")}
            title="TfL watched-road severity for the A roads, circulars, tunnels, and central red routes"
          >
            ROADS{" "}
            {snapshot
              ? `${(snapshot.roadStatus ?? []).filter((road) => road.disrupted).length} DISRUPTED / ${(snapshot.roadStatus ?? []).length}`
              : "…"}
          </button>
          <button
            className={`context-chip transit-toggle ${mapLayers.disruptions ? "" : "off"}`}
            onClick={() => updateMapLayers({ ...mapLayers, disruptions: !mapLayers.disruptions })}
            title="Show or hide road works on the map"
          >
            DISRUPTIONS {snapshot ? snapshot.disruptions.length : "…"}
          </button>
          <button
            className={`context-chip transit-toggle ${drawer === "transit" ? "active" : ""}`}
            onClick={() => toggleDrawer("transit")}
            title="Rail delays, disrupted bus routes, and station notices"
          >
            TRANSIT{" "}
            {snapshot
              ? `${snapshot.transit.filter((line) => line.disrupted && line.mode !== "bus").length} RAIL · ${snapshot.transit.filter((line) => line.disrupted && line.mode === "bus").length} BUS`
              : "…"}
            {snapshot && (snapshot.stationDisruptions?.length ?? 0) > 0
              ? ` · ${snapshot.stationDisruptions.length} STATIONS`
              : ""}
          </button>
        </div>
        <div className="header-group">
          <span className="header-group-label">MOBILITY</span>
          <button
            className={`context-chip transit-toggle ${mapLayers.bikes ? "" : "off"}`}
            onClick={() => updateMapLayers({ ...mapLayers, bikes: !mapLayers.bikes })}
            title="Show or hide cycle-hire docks on the map"
          >
            DOCKS{" "}
            {snapshot
              ? `${snapshot.bikes.filter((b) => b.bikes !== null && (b.bikes === 0 || b.empty_docks === 0)).length} EXTREME / ${snapshot.bikes.length}`
              : "…"}
          </button>
          <button
            className={`context-chip transit-toggle ${mapLayers.carParks ? "" : "off"}`}
            onClick={() => updateMapLayers({ ...mapLayers, carParks: !mapLayers.carParks })}
            title="Show or hide station car parks on the map"
          >
            PARKS{" "}
            {snapshot
              ? `${(snapshot.carParks ?? []).filter((park) => !park.open).length} CLOSED / ${(snapshot.carParks ?? []).length}`
              : "…"}
          </button>
          <button
            className={`context-chip transit-toggle ${mapLayers.charge ? "" : "off"}`}
            onClick={() => updateMapLayers({ ...mapLayers, charge: !mapLayers.charge })}
            title="Show or hide busy and blocked charge points on the map"
          >
            CHARGE{" "}
            {snapshot
              ? `${snapshot.chargeAlerts?.length ?? 0} BUSY / ${snapshot.chargeTotal ?? 0}`
              : "…"}
          </button>
          <button
            className={`context-chip transit-toggle ${mapLayers.buses ? "" : "off"}`}
            onClick={() => updateMapLayers({ ...mapLayers, buses: !mapLayers.buses })}
            title="Show or hide live buses on the map"
          >
            BUSES {snapshot ? snapshot.buses.length : "…"}
          </button>
          <button
            className={`context-chip transit-toggle ${mapLayers.trains ? "" : "off"}`}
            onClick={() => updateMapLayers({ ...mapLayers, trains: !mapLayers.trains })}
            title="Show or hide live trains on the map"
          >
            TRAINS {snapshot ? snapshot.trains.length : "…"}
          </button>
        </div>
        <div className="header-group">
          <span className="header-group-label">AIR</span>
          <span className="context-chip" title="Open-Meteo current conditions, fused into the streamhouse">
            {snapshot?.weather
              ? `${snapshot.weather.temperature_c?.toFixed(1) ?? "–"}°C · ${snapshot.weather.precipitation_mm?.toFixed(1) ?? "0"} mm/h · ${Math.round(snapshot.weather.wind_kph ?? 0)} km/h`
              : "weather …"}
          </span>
          <button
            className={`context-chip transit-toggle ${drawer === "air" ? "active" : ""}`}
            onClick={() => toggleDrawer("air")}
            title="Today and tomorrow pollutant bands from the TfL air-quality forecast"
          >
            AIR {snapshot?.air?.forecast_band?.toUpperCase() ?? "…"}
          </button>
        </div>
        <button
          className={`sla-clock semantics-toggle ${drawer === "semantics" ? "active" : ""}`}
          onClick={() => toggleDrawer("semantics")}
          title={
            operatorMode
              ? "A camera is fresh while its capture is younger than this limit"
              : (semantics?.instructions ?? "Governed freshness SLA from the Ossie semantic model")
          }
        >
          {operatorMode
            ? `FRESH ≤ ${snapshot ? Math.round(snapshot.freshnessSlaMs / 60_000) : 10} MIN`
            : `SLA: fresh ≤ ${snapshot ? Math.round(snapshot.freshnessSlaMs / 60_000) : 10} min${semantics?.name ? ` · Ossie ${semantics.name}` : ""}`}
        </button>
        <span className="live">{snapshot ? "● LIVE" : "○ connecting…"}</span>
        <button
          className={`history-toggle ${drawer === "roadWatch" ? "active" : ""}`}
          onClick={() => {
            if (drawer === "roadWatch") {
              setDrawer(null);
              return;
            }
            setDrawer("roadWatch");
            setRoadWatchLoading(true);
            setRoadWatch(null);
            void askRoadWatch()
              .then((report) => setRoadWatch(report))
              .catch((error: unknown) => setRoadWatch({
                ok: false,
                error: String(error).slice(0, 160),
              }))
              .finally(() => setRoadWatchLoading(false));
          }}
          title="Closures with no camera, closures on a dead camera, and dead-camera clusters"
        >
          ROAD WATCH
        </button>
        <button
          className={`history-toggle ${drawer === "history" ? "active" : ""}`}
          onClick={() => toggleDrawer("history")}
          title={operatorMode ? "Yesterday's corridor verdicts and officer approvals" : "Iceberg history: corridor post-mortem and approval audit"}
        >
          {operatorMode ? "YESTERDAY" : "HISTORY"}
        </button>
        <button
          className={`history-toggle ${drawer === "tools" ? "active" : ""}`}
          onClick={() => toggleDrawer("tools")}
          title="List MCP tools, call a read tool, and read the governance stamp"
        >
          TOOLS
        </button>
        <DutyChips />
      </header>
      <div className="main">
        <div className="map-panel">
          <MapLayers
            layers={mapLayers}
            counts={{
              cameras: snapshot?.cameras.length ?? 0,
              pending: pendingCameraIds.length,
              disruptions: snapshot?.disruptions.length ?? 0,
              roadStatus: (snapshot?.roadStatus ?? []).filter((road) => road.disrupted).length,
              bikes: snapshot?.bikes.length ?? 0,
              carParks: snapshot?.carParks?.length ?? 0,
              charge: snapshot?.chargeAlerts?.length ?? 0,
              buses: snapshot?.buses.length ?? 0,
              trains: snapshot?.trains.length ?? 0,
              appliances: snapshot?.appliances.length ?? 0,
              incidents: (snapshot?.incidents ?? []).filter((row) => row.status === "open").length,
            }}
            onChange={updateMapLayers}
          />
          <MapPanel
            cameras={snapshot?.cameras ?? []}
            onSelect={selectFromMap}
            focusCamera={selectedCamera}
            pendingCameraIds={pendingCameraIds}
            disruptions={snapshot?.disruptions ?? []}
            focusFault={selectedKind === "infrastructure-fault"}
            focusWorkzones={focusWorkzones}
            bikes={snapshot?.bikes ?? []}
            carParks={snapshot?.carParks ?? []}
            roadStatus={snapshot?.roadStatus ?? []}
            focusEnvelope={
              (snapshot?.cases ?? []).find((row) => row.case_id === selectedCase)?.envelope ?? null
            }
            chargeAlerts={snapshot?.chargeAlerts ?? []}
            buses={snapshot?.buses ?? []}
            busRoute={busRoute}
            responseRoute={openResponse?.points ?? null}
            responseKey={openResponse ? `${openResponse.applianceId}|${openResponse.incidentId}` : ""}
            trains={snapshot?.trains ?? []}
            railLines={railLines}
            onDockSelect={selectDockFromMap}
            onCarParkSelect={selectCarParkFromMap}
            onChargeSelect={selectChargeFromMap}
            focusDock={selectedDockData}
            focusPoint={focusPoint}
            onBusSelect={selectBusFromMap}
            onTrainSelect={selectTrainFromMap}
            appliances={snapshot?.appliances ?? []}
            incidents={snapshot?.incidents ?? []}
            onApplianceSelect={(id) => selectEmergencyFromMap("appliance", id)}
            onIncidentSelect={(id) => selectEmergencyFromMap("incident", id)}
            layers={mapLayers}
          />
        </div>
        {selectedCamera && (
          <aside className="detail">
            <CameraDetail
              camera={selectedCamera}
              onClose={() => setSelected(null)}
              serverTime={snapshot?.serverTime}
              operatorMode={operatorMode}
            />
          </aside>
        )}
        {!selectedCamera && !selectedDockData && !selectedCarParkData && !selectedChargeData && !selectedBusData && !selectedTrainData
          && selectedApplianceData && (
          <aside className="detail">
            <EmergencyDetail
              appliance={selectedApplianceData}
              path={openResponse}
              cameras={responseCameras}
              serverTime={snapshot?.serverTime}
              onClose={() => setSelectedEmergency(null)}
            />
          </aside>
        )}
        {!selectedCamera && !selectedDockData && !selectedCarParkData && !selectedChargeData && !selectedBusData && !selectedTrainData
          && !selectedApplianceData && selectedIncidentData && (
          <aside className="detail">
            <EmergencyDetail
              incident={selectedIncidentData}
              path={openResponse}
              cameras={responseCameras}
              serverTime={snapshot?.serverTime}
              onClose={() => setSelectedEmergency(null)}
            />
          </aside>
        )}
        {!selectedCamera && selectedDockData && (
          <aside className="detail">
            <DockDetail
              dock={selectedDockData}
              onClose={() => setSelectedDock(null)}
            />
          </aside>
        )}
        {!selectedCamera && !selectedDockData && selectedCarParkData && (
          <aside className="detail">
            <CarParkDetail
              park={selectedCarParkData}
              onClose={() => setSelectedCarPark(null)}
            />
          </aside>
        )}
        {!selectedCamera && !selectedDockData && !selectedCarParkData && selectedChargeData && (
          <aside className="detail">
            <ChargeDetail
              point={selectedChargeData}
              onClose={() => setSelectedCharge(null)}
            />
          </aside>
        )}
        {!selectedCamera && !selectedDockData && !selectedCarParkData && !selectedChargeData && selectedBusData && (
          <aside className="detail">
            <BusDetail
              bus={selectedBusData}
              routeName={busRoute?.line_id === selectedBusData.line_id ? busRoute.line_name : null}
              routeStatus={busRouteStatus === "idle" ? undefined : busRouteStatus}
              onClose={() => setSelectedBus(null)}
            />
          </aside>
        )}
        {!selectedCamera && !selectedDockData && !selectedCarParkData && !selectedChargeData && !selectedBusData && selectedTrainData && (
          <aside className="detail">
            <TrainDetail
              train={selectedTrainData}
              onClose={() => setSelectedTrain(null)}
            />
          </aside>
        )}
        {drawer ? (
          <aside className="watch-drawer">
            <div className="watch-drawer-head">
              <h2>{drawerTitle(drawer, operatorMode)}</h2>
              <button type="button" className="history-close" onClick={() => setDrawer(null)}>
                ✕
              </button>
            </div>
            {drawer === "transit" && (
              <TransitWatch
                transit={snapshot?.transit ?? []}
                lineDisruptions={snapshot?.lineDisruptions ?? []}
                stationDisruptions={snapshot?.stationDisruptions ?? []}
              />
            )}
            {drawer === "air" && <AirWatch air={snapshot?.air ?? null} />}
            {drawer === "roads" && <RoadStatusWatch roads={snapshot?.roadStatus ?? []} />}
            {drawer === "cases" && (
              <CaseInbox
                cases={snapshot?.cases ?? []}
                selectedId={selectedCase}
                onOpen={(row: CityCorridorCase) => {
                  setSelectedCase(row.case_id);
                  setFocusPoint(null);
                }}
                onCamera={(cameraId) => selectFromMap(cameraId)}
              />
            )}
            {drawer === "roadWatch" && (
              <RoadWatch
                loading={roadWatchLoading}
                report={roadWatch}
                cameras={snapshot?.cameras ?? []}
                disruptions={snapshot?.disruptions ?? []}
                serverTime={snapshot?.serverTime}
              />
            )}
            {drawer === "semantics" && (
              <div className="semantics-banner">
                <strong>{operatorMode ? "Freshness limit" : "Governed semantics"}</strong>
                {" · "}
                {operatorMode
                  ? `A camera is fresh for ${snapshot ? Math.round(snapshot.freshnessSlaMs / 60_000) : 10} minutes after capture.`
                  : semantics?.loaded
                    ? `${semantics.name} ${semantics.version ?? ""} · model ${semantics.modelVersion ?? "unversioned"}`
                    : "Ossie model not loaded; SLA falls back to the process default"}
                <p>
                  {operatorMode
                    ? "The duty board and the watchdog use the same limit."
                    : (semantics?.instructions ??
                      "The agent and console share one freshness SLA definition.")}
                </p>
                {ossieMetrics?.metrics?.length ? (
                  <ul className="semantics-metrics">
                    {ossieMetrics.metrics.map((metric) => {
                      const label = operatorMode
                        ? (semantics?.metricLabels?.[metric.name]?.displayName ?? metric.name)
                        : metric.name;
                      const direction = semantics?.metricLabels?.[metric.name]?.desiredDirection;
                      return (
                        <li key={metric.name}>
                          <strong>{label}</strong>
                          {" = "}
                          {metric.value === null || metric.value === undefined
                            ? "—"
                            : metric.name.endsWith("_pct")
                              ? `${Math.round(Number(metric.value) * 1000) / 10}%`
                              : String(metric.value)}
                          {operatorMode && direction
                            ? ` · ${direction === "higher_is_better" ? "up" : "down"}`
                            : ""}
                        </li>
                      );
                    })}
                  </ul>
                ) : semantics?.metrics?.length ? (
                  <p className="semantics-metrics">Metrics: {semantics.metrics.join(" · ")}</p>
                ) : null}
              </div>
            )}
            {drawer === "history" && (
              <HistoryPanel
                cameraId={selected}
                onClose={() => setDrawer(null)}
                operatorMode={operatorMode}
              />
            )}
            {drawer === "tools" && <ToolInspector />}
          </aside>
        ) : (
          <aside className="feed">
            <AgentFeed
              key={boardMode}
              actions={agentActions}
              onLocate={locateFromFeed}
              hitlEnforced={hitlEnforced}
              operatorMode={operatorMode}
            />
          </aside>
        )}
      </div>
      <footer className="freshness-strip">
        <FreshnessStrip
          stats={snapshot?.stats ?? null}
          cases={(snapshot?.cases ?? []).length}
          disruptedRoads={(snapshot?.roadStatus ?? []).filter((road) => road.disrupted).length}
          pending={pendingCameraIds.length}
          operatorMode={operatorMode}
          ossieMetrics={ossieMetrics}
        />
      </footer>
    </>
  );
}

function drawerTitle(drawer: WatchDrawer, operatorMode: boolean): string {
  if (drawer === "air") return "Air quality";
  if (drawer === "cases") return "Duty cases";
  if (drawer === "roads") return "Road status";
  if (drawer === "transit") return "Transit";
  if (drawer === "roadWatch") return "Road watch";
  if (drawer === "history") return operatorMode ? "Yesterday" : "History";
  if (drawer === "tools") return "MCP tools";
  return operatorMode ? "Freshness limit" : "Governed semantics";
}

export type { StateSnapshot, AgentAction };
