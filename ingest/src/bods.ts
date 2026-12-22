/**
 * DfT Bus Open Data Service (BODS) SIRI-VM poller: TRUE GPS positions for
 * London buses (lat/lon + bearing), replacing the arrivals-derived pseudo-GPS
 * when a BODS API key is configured. Free registration at
 * https://data.bus-data.dft.gov.uk/ — the SIRI-VM feed is XML.
 */

import { XMLParser } from "fast-xml-parser";

const BODS_FEED_URL =
  process.env.BODS_FEED_URL ?? "https://data.bus-data.dft.gov.uk/api/v1/datafeed";

/** Greater London bounding box: minLon, minLat, maxLon, maxLat. */
const BODS_BBOX =
  process.env.BODS_BBOX?.trim() || "-0.54,51.26,0.27,51.75";

export interface BodsVehicle {
  vehicle_id: string;
  line_id: string;
  destination: string;
  lat: number;
  lon: number;
  bearing: number | null;
  recorded_at: string;
}

type XmlNode = Record<string, unknown>;

function asArray(node: unknown): XmlNode[] {
  if (node === undefined || node === null) return [];
  return Array.isArray(node) ? (node as XmlNode[]) : [node as XmlNode];
}

function text(node: unknown): string {
  return typeof node === "string" ? node : node === undefined || node === null ? "" : String(node);
}

/** Parse the SIRI-VM XML payload into vehicle positions. */
export function parseSiriVm(xml: string): BodsVehicle[] {
  const parser = new XMLParser({ ignoreAttributes: true });
  let doc: XmlNode;
  try {
    doc = parser.parse(xml) as XmlNode;
  } catch {
    return [];
  }
  const delivery = (doc as XmlNode).Siri as XmlNode | undefined;
  const serviceDelivery = delivery?.ServiceDelivery as XmlNode | undefined;
  const vmDeliveries = asArray(serviceDelivery?.VehicleMonitoringDelivery);
  const out: BodsVehicle[] = [];
  for (const vmDelivery of vmDeliveries) {
    for (const activity of asArray(vmDelivery.VehicleActivity)) {
      const journey = activity.MonitoredVehicleJourney as XmlNode | undefined;
      if (!journey) continue;
      const location = journey.VehicleLocation as XmlNode | undefined;
      const latText = text(location?.Latitude).trim();
      const lonText = text(location?.Longitude).trim();
      const lat = Number(latText);
      const lon = Number(lonText);
      // Reject both absent locations and nonsense coordinates.
      if (!latText || !lonText || !Number.isFinite(lat) || !Number.isFinite(lon)) continue;
      if (Math.abs(lat) > 90 || Math.abs(lon) > 180) continue;
      const bearingText = text(journey.Bearing).trim();
      const bearing = Number(bearingText);
      const vehicleRef = text(journey.VehicleRef).trim();
      if (!vehicleRef) continue;
      // LineRef is the operator's internal id and collides with unrelated TfL
      // routes. PublishedLineName is the route number the bus is running.
      const published = text(journey.PublishedLineName).trim();
      const lineRef = text(journey.LineRef).trim();
      out.push({
        vehicle_id: vehicleRef,
        line_id: published || lineRef,
        destination: text(journey.DestinationName).trim(),
        lat,
        lon,
        bearing: bearingText && Number.isFinite(bearing) ? bearing : null,
        recorded_at: text(activity.RecordedAtTime).trim(),
      });
    }
  }
  return out;
}

/** One BODS poll: fetch the Greater London SIRI-VM feed and return vehicles.
 *  Returns null when the feed is unreachable (caller keeps previous state). */
export async function fetchBodsVehicles(): Promise<BodsVehicle[] | null> {
  const apiKey = process.env.BODS_API_KEY?.trim();
  if (!apiKey) return null;
  const params = new URLSearchParams({ api_key: apiKey, boundingBox: BODS_BBOX });
  // NB: no Accept header — BODS rejects `application/xml` with HTTP 406
  // and defaults to the SIRI-VM XML payload without it.
  const response = await fetch(`${BODS_FEED_URL}/?${params}`, {
    signal: AbortSignal.timeout(30_000),
  });
  if (!response.ok) {
    throw new Error(`BODS datafeed returned HTTP ${response.status}`);
  }
  return parseSiriVm(await response.text());
}
