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

export interface StateSnapshot {
  cameras: CameraView[];
  stats: FleetStats;
  serverTime: string;
  freshnessSlaMs: number;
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
}

/** Payload of the BFF's /api/agent-events and SSE "agent" frames. */
export interface AgentEventsFrame {
  actions: AgentAction[];
  /** True while every arriving action holds at PENDING_APPROVAL for a human. */
  hitlEnforced: boolean;
}
