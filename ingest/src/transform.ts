/**
 * Pure transform: TfL Unified API JamCam Place -> streamhouse observation event.
 *
 * The output field names are the contract with the Flink SQL job
 * (flink/sql/job.sql) — Flink JSON is case-sensitive; keep them in sync.
 */

export interface TfLAdditionalProperty {
  category: string;
  key: string;
  value: string;
  modified: string;
  sourceSystemKey?: string;
}

export interface TfLPlace {
  id: string;
  commonName: string;
  placeType: string;
  lat?: number;
  lon?: number;
  additionalProperties?: TfLAdditionalProperty[];
}

export interface ObservationEvent {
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

function props(place: TfLPlace): Map<string, TfLAdditionalProperty> {
  const map = new Map<string, TfLAdditionalProperty>();
  for (const p of place.additionalProperties ?? []) map.set(p.key, p);
  return map;
}

export function transformPlace(
  place: TfLPlace,
  ingestedAt: Date = new Date(),
): ObservationEvent | null {
  if (place.placeType !== "JamCam" || !place.id) return null;
  const p = props(place);
  const available = p.get("available");
  return {
    camera_id: place.id,
    common_name: place.commonName ?? place.id,
    lat: typeof place.lat === "number" ? place.lat : null,
    lon: typeof place.lon === "number" ? place.lon : null,
    available: available ? available.value === "true" : false,
    view: p.get("view")?.value ?? null,
    image_url: p.get("imageUrl")?.value ?? null,
    video_url: p.get("videoUrl")?.value ?? null,
    // TfL refreshes the property set on every capture; its `modified` stamp
    // is the closest thing to a capture timestamp the API exposes.
    capture_ts: available?.modified ?? null,
    ingested_at: ingestedAt.toISOString(),
  };
}

export function transformPlaces(
  places: TfLPlace[],
  ingestedAt: Date = new Date(),
): { observations: ObservationEvent[]; health: FleetHealthEvent } {
  const observations: ObservationEvent[] = [];
  for (const place of places) {
    const event = transformPlace(place, ingestedAt);
    if (event) observations.push(event);
  }
  const available = observations.filter((o) => o.available).length;
  return {
    observations,
    health: {
      ts: ingestedAt.toISOString(),
      total: observations.length,
      available,
      unavailable: observations.length - available,
    },
  };
}
