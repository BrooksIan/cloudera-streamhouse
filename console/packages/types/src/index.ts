/**
 * Shared contracts between the pipeline (Kafka events), the BFF, and the UI.
 * Field names of CameraState mirror the Flink camera_state schema (snake_case,
 * Flink JSON is case-sensitive — keep in sync with flink/sql/job.sql).
 */

export interface CameraState {
  camera_id: string;
  common_name: string;
  lat: number | null;
  lon: number | null;
  available: boolean;
  view: string | null;
  image_url: string | null;
  video_url: string | null;
  capture_ts: string | null;
  ingested_at: string;
}

export interface FleetHealthEvent {
  ts: string;
  total: number;
  available: number;
  unavailable: number;
}

export type FreshnessState = "fresh" | "stale" | "dead";

export interface FleetStats {
  total: number;
  available: number;
  fresh: number;
  stale: number;
  slaBreaches: number;
  p95StalenessMs: number | null;
  /** Age in ms of the freshest observation in the fleet. */
  newestObservationAgeMs: number | null;
}

/** One fused city domain: TfL road disruptions (current-state, active flag). */
export interface CityDisruption {
  disruption_id: string;
  road: string | null;
  category: string | null;
  subcategory: string | null;
  severity: string | null;
  lat: number | null;
  lon: number | null;
  start_ts: string | null;
  end_ts: string | null;
  comments: string | null;
  active: boolean;
  /** Registered-tier enrichment (absent on the keyless tier). */
  has_closures?: boolean;
  level_of_interest?: string | null;
  is_provisional?: boolean;
  url?: string | null;
  ingested_at: string;
}

/** Open-Meteo current conditions for the city centre. */
export interface CityWeather {
  location: string;
  temperature_c: number | null;
  precipitation_mm: number | null;
  wind_kph: number | null;
  observed_at: string;
}

/** TfL daily air-quality forecast band. */
export interface CityAir {
  location: string;
  forecast_band: string | null;
  forecast_summary: string | null;
  no2_band?: string | null;
  o3_band?: string | null;
  pm10_band?: string | null;
  pm25_band?: string | null;
  so2_band?: string | null;
  tomorrow_band?: string | null;
  tomorrow_summary?: string | null;
  tomorrow_no2_band?: string | null;
  tomorrow_o3_band?: string | null;
  tomorrow_pm10_band?: string | null;
  tomorrow_pm25_band?: string | null;
  tomorrow_so2_band?: string | null;
  updated_at: string;
}

/** Open duty case for a watched road that is not Good. */
export interface CityCorridorCase {
  case_id: string;
  road_id: string;
  name: string;
  severity: string;
  blind: boolean;
  fire_crossing: boolean;
  disruption_count: number;
  closure_count: number;
  camera_count: number;
  fresh_camera_count: number;
  dead_camera_count: number;
  disruptions: { disruption_id: string; road: string | null; severity: string | null; has_closures: boolean }[];
  cameras: { camera_id: string; common_name: string; freshness: FreshnessState }[];
  fire_ids: string[];
  envelope: [number, number][];
}

/** TfL watched-road corridor status. Envelope is [lon, lat] pairs. */
export interface CityRoadStatus {
  road_id: string;
  name: string;
  group: string | null;
  severity: string;
  severity_description: string | null;
  envelope: [number, number][];
  disrupted: boolean;
  ingested_at: string;
}

/** Cycle-hire dock current state (live occupancy). */
export interface CityBikeDock {
  dock_id: string;
  common_name: string;
  lat: number | null;
  lon: number | null;
  bikes: number | null;
  empty_docks: number | null;
  total_docks: number | null;
  installed: boolean;
  ingested_at: string;
}

/** TfL station car park. Bay counts are present only when occupancy answers. */
export interface CityCarPark {
  car_park_id: string;
  name: string;
  lat: number | null;
  lon: number | null;
  spaces: number | null;
  disabled_bays: number | null;
  open: boolean;
  free: number | null;
  occupied: number | null;
  occupancy_known: boolean;
  ingested_at: string;
}

/** One public charge location. Status is AVAILABLE, IN_USE, or BLOCKED. */
export interface CityChargePoint {
  charge_id: string;
  name: string;
  borough: string;
  lat: number;
  lon: number;
  status: string;
  busy_evses: number;
  total_evses: number;
  updated_at: string | null;
  ingested_at: string;
}

/** Transit line current status (tube/overground/DLR/Elizabeth/bus). */
export interface CityTransitLine {
  line_id: string;
  line_name: string;
  mode: string;
  status: string;
  reason: string | null;
  disrupted: boolean;
  ingested_at: string;
}

/** One TfL line disruption notice. Duplicate rows for the same text are collapsed. */
export interface CityLineDisruption {
  disruption_id: string;
  category: string;
  description: string;
  lines: string;
  active: boolean;
  ingested_at: string;
}

/** One station closure or interchange message. */
export interface CityStationDisruption {
  disruption_id: string;
  station: string;
  kind: string;
  mode: string;
  description: string;
  from_ts: string | null;
  to_ts: string | null;
  active: boolean;
  ingested_at: string;
}

/** Live bus on the map. Real GPS (source "bods", DfT SIRI-VM) or the
 *  arrivals-derived pseudo-GPS fallback (source "arrivals", stop-anchored). */
export interface CityBus {
  vehicle_id: string;
  line_id: string;
  destination: string;
  stop_id: string | null;
  stop_name: string | null;
  lat: number;
  lon: number;
  bearing: number | null;
  time_to_station_s: number | null;
  /** "bods" is a GPS fix. "arrivals" is the stop-anchored fallback. */
  source?: "bods" | "arrivals";
  timestamp: string;
}

/** Simulated fire appliance (LFB stand-in) GPS ping. */
export interface CityAppliance {
  appliance_id: string;
  call_sign: string;
  station: string;
  lat: number;
  lon: number;
  bearing: number;
  speed_kph: number;
  status: "available" | "en-route" | "on-scene" | "returning";
  incident_id: string | null;
  incident_type: string | null;
  /** Driving polyline for the assigned incident, [lon, lat]. Null when available. */
  route?: [number, number][] | null;
  timestamp: string;
}

/** Simulated LFB incident lifecycle record. */
export interface CityIncident {
  incident_id: string;
  type: string;
  address: string;
  lat: number;
  lon: number;
  assigned: string | null;
  status: "open" | "resolved";
  opened_at: string;
  resolved_at: string | null;
}

/** Rail line route geometry served once via /api/transit-geometry. */
export interface RailLine {
  line_id: string;
  line_name: string;
  color: string;
  paths: number[][][];
  timestamp: string;
}

/** Live train tracked near a rail interchange (arrivals-derived pseudo-GPS). */
export interface CityTrain {
  train_id: string;
  line_id: string;
  destination: string;
  station_id: string;
  station_name: string;
  lat: number;
  lon: number;
  platform: string | null;
  current_location: string | null;
  time_to_station_s: number | null;
  timestamp: string;
}

export interface StateSnapshot {
  cameras: CameraView[];
  stats: FleetStats;
  serverTime: string;
  freshnessSlaMs: number;
  disruptions: CityDisruption[];
  weather: CityWeather | null;
  air: CityAir | null;
  bikes: CityBikeDock[];
  transit: CityTransitLine[];
  lineDisruptions: CityLineDisruption[];
  stationDisruptions: CityStationDisruption[];
  carParks: CityCarPark[];
  roadStatus: CityRoadStatus[];
  cases: CityCorridorCase[];
  chargeAlerts: CityChargePoint[];
  chargeTotal: number;
  chargeAvailable: number;
  buses: CityBus[];
  trains: CityTrain[];
  appliances: CityAppliance[];
  incidents: CityIncident[];
}

/** UI-facing camera with derived freshness state. */
export interface CameraView extends CameraState {
  freshness: FreshnessState;
  ageMs: number | null;
}

export type AgentActionStatus = "PENDING_APPROVAL" | "EXECUTED" | "REJECTED";

/** One watchdog-agent recommendation flowing through the HITL gate. */
export interface AgentAction {
  action_id: string;
  camera_id: string;
  common_name: string;
  kind: string;
  /** JSON-encoded evidence bag (staleness, capture/ingest timestamps, SLA). */
  evidence: string;
  recommendation: string;
  status: AgentActionStatus;
  updated_ts: string;
  outcome?: string;
  /** BFF-side: a newer action for the same camera+kind replaced this one;
   *  decisions should go to the replacement. */
  superseded_by?: string;
  /** Policy decision for this action kind. Computed when the feed is served. */
  governance?: GovernanceStamp;
}

export interface GovernanceStamp {
  allow: boolean;
  effect: "allow" | "deny";
  policy_id: string;
  tags: string[];
  resource: string;
  operation: "read" | "write";
}

/** Payload of the BFF's /api/agent-events and SSE "agent" frames. */
export interface AgentEventsFrame {
  actions: AgentAction[];
  /** True while every arriving action holds at PENDING_APPROVAL for a human. */
  hitlEnforced: boolean;
}

/** Changed rows after the first full SSE snapshot. */
export interface StateDelta {
  serverTime: string;
  stats: FleetStats;
  freshnessSlaMs: number;
  cameras?: CameraView[];
  bikes?: CityBikeDock[];
  buses?: CityBus[];
  trains?: CityTrain[];
  disruptions?: CityDisruption[];
  weather?: CityWeather | null;
  air?: CityAir | null;
  transit?: CityTransitLine[];
  lineDisruptions?: CityLineDisruption[];
  stationDisruptions?: CityStationDisruption[];
  carParks?: CityCarPark[];
  roadStatus?: CityRoadStatus[];
  cases?: CityCorridorCase[];
  chargeAlerts?: CityChargePoint[];
  chargeTotal?: number;
  chargeAvailable?: number;
  appliances?: CityAppliance[];
  incidents?: CityIncident[];
  removed?: {
    cameras?: string[];
    bikes?: string[];
    buses?: string[];
    trains?: string[];
  };
}

/** Freshness heartbeat: ages move even when no entity row changed. */
export interface StateTick {
  serverTime: string;
  stats: FleetStats;
  cameras: { camera_id: string; freshness: FreshnessState; ageMs: number | null }[];
}

/** One Iceberg history row as returned by Flink SQL through the BFF. */
export type HistoryRow = Record<string, string>;

/** History panel beat: corridor post-mortem or approval audit. */
export interface HistoryBeat {
  beat?: string;
  question?: string;
  headline?: string;
  camera_id?: string;
  yesterday?: string;
  ossieRelationship?: string;
  ossieDataset?: string;
  ossieModel?: string;
  rows: HistoryRow[];
  error?: string;
}

/** Governed Ossie semantic model summary served by the BFF. */
export interface OssieSemantics {
  loaded: boolean;
  path: string | null;
  name?: string;
  version?: string;
  modelVersion?: string;
  description?: string;
  instructions?: string;
  freshnessSlaMs: number;
  staleFactor: number;
  gpsTtlMs?: number;
  visionFreshMs?: number;
  airPoorBands?: string[];
  groupLabels?: Record<string, string>;
  metricLabels?: Record<string, { displayName: string; desiredDirection?: string | null }>;
  relationships?: string[];
  datasets: string[];
  metrics: string[];
}

export interface OssieMetricValue {
  name: string;
  value: number | null;
  sql?: string;
  dataset?: string | null;
  scope?: string;
  ok?: boolean;
  error?: string;
}

export interface OssieMetricReport {
  ok: boolean;
  scope?: string;
  ossieModel?: string;
  freshnessSlaMs?: number;
  metrics: OssieMetricValue[];
  values?: Record<string, number | null>;
  evidence?: string;
  error?: string;
}
