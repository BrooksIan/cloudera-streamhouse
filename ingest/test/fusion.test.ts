import assert from "node:assert/strict";
import { test } from "node:test";
import {
  BUS_STOPS,
  parsePoint,
  pollBusGps,
  pollFusion,
  tombstonesFor,
  transformAir,
  transformBikeDocks,
  joinBusArrivals,
  keepFreshGps,
  transformBusGps,
  transformDisruptions,
  transformTransitLines,
  transformLineDisruptions,
  transformStationDisruptions,
  transformCarParks,
  transformChargePoints,
  transformRoadStatus,
  transformWeather,
  type BusGpsEvent,
} from "../src/fusion.js";

test("parsePoint reads TfL geo order (lon,lat)", () => {
  const p = parsePoint("[-0.15332,51.504823]");
  assert.equal(p.lon, -0.15332);
  assert.equal(p.lat, 51.504823);
  assert.deepEqual(parsePoint(undefined), { lat: null, lon: null });
  assert.deepEqual(parsePoint("junk"), { lat: null, lon: null });
});

test("transformDisruptions normalizes TfL fields", () => {
  const events = transformDisruptions([
    {
      id: "TIMS-1",
      point: "[-0.15,51.5]",
      severity: "Serious",
      category: "Planned events",
      subCategory: "Community event",
      location: "[A4202] PARK LANE (W1J) (Westminster)",
      startDateTime: "2026-12-01T00:00:00Z",
    },
    { id: undefined, point: "[0,0]" }, // dropped: no id
  ]);
  assert.equal(events.length, 1);
  const e = events[0];
  assert.equal(e.disruption_id, "TIMS-1");
  assert.equal(e.road, "[A4202] PARK LANE (W1J) (Westminster)");
  assert.equal(e.lat, 51.5);
  assert.equal(e.lon, -0.15);
  assert.equal(e.active, true);
  assert.equal(e.has_closures, false);
  assert.equal(e.level_of_interest, null);
});

test("transformDisruptions keeps registered-tier enrichment", () => {
  const events = transformDisruptions([
    {
      id: "TIMS-2",
      point: "[-0.12,51.51]",
      category: "Works",
      hasClosures: true,
      levelOfInterest: "High",
      isProvisional: false,
      url: "https://tfl.gov.uk/works/TIMS-2",
    },
  ]);
  const e = events[0];
  assert.equal(e.has_closures, true);
  assert.equal(e.level_of_interest, "High");
  assert.equal(e.is_provisional, false);
  assert.equal(e.url, "https://tfl.gov.uk/works/TIMS-2");
});

test("tombstonesFor marks vanished disruptions inactive", () => {
  const previous = new Set(["TIMS-1", "TIMS-2"]);
  const current = new Set(["TIMS-2"]);
  const tombstones = tombstonesFor(previous, current);
  assert.equal(tombstones.length, 1);
  assert.equal(tombstones[0].disruption_id, "TIMS-1");
  assert.equal(tombstones[0].active, false);
});

test("transformWeather keeps the open-meteo current block", () => {
  const w = transformWeather({
    current: { temperature_2m: 4.2, precipitation: 1.5, wind_speed_10m: 33, time: "2026-12-16T22:00" },
  });
  assert.equal(w.location, "london");
  assert.equal(w.temperature_c, 4.2);
  assert.equal(w.precipitation_mm, 1.5);
  assert.equal(w.wind_kph, 33);
});

test("transformAir takes the current forecast band", () => {
  const a = transformAir({ currentForecast: [{ forecastBand: "Moderate", forecastSummary: "Dirty air" }] });
  assert.equal(a.location, "london");
  assert.equal(a.forecast_band, "Moderate");
  assert.equal(a.forecast_summary, "Dirty air");
  assert.equal(transformAir({}).forecast_band, null);
  assert.equal(transformAir({}).forecast_summary, null);
  assert.equal(transformAir({}).no2_band, null);
});

test("transformAir keeps pollutant bands for today and tomorrow", () => {
  const a = transformAir({
    currentForecast: [
      {
        forecastType: "Current",
        forecastBand: "Low",
        forecastSummary: "Today",
        nO2Band: "Low",
        o3Band: "Low",
        pM10Band: "Moderate",
        pM25Band: "Low",
        sO2Band: "Low",
      },
      {
        forecastType: "Future",
        forecastBand: "Moderate",
        forecastSummary: "Tomorrow",
        nO2Band: "Moderate",
        o3Band: "Low",
        pM10Band: "Low",
        pM25Band: "Low",
        sO2Band: "Low",
      },
    ],
  });
  assert.equal(a.pm10_band, "Moderate");
  assert.equal(a.tomorrow_band, "Moderate");
  assert.equal(a.tomorrow_no2_band, "Moderate");
  assert.equal(a.tomorrow_summary, "Tomorrow");
});

test("transformRoadStatus marks a serious corridor and keeps its envelope", () => {
  const roads = transformRoadStatus([
    {
      id: "a10",
      displayName: "A10",
      statusSeverity: "Serious",
      statusSeverityDescription: "Serious",
      envelope: "[[-0.08703,51.52719],[-0.08703,51.68256],[-0.04999,51.68256],[-0.04999,51.52719],[-0.08703,51.52719]]",
    },
    {
      id: "a13",
      displayName: "A13",
      statusSeverity: "Good",
      statusSeverityDescription: "No Exceptional Delays",
      envelope: "[[-0.07,51.5],[-0.07,51.53],[0.23,51.53],[0.23,51.5],[-0.07,51.5]]",
    },
  ]);
  assert.equal(roads.length, 2);
  assert.equal(roads[0].disrupted, true);
  assert.equal(roads[0].envelope.length, 5);
  assert.equal(roads[1].disrupted, false);
});

test("transformBikeDocks reads occupancy from additionalProperties", () => {
  const docks = transformBikeDocks([
    {
      id: "BikePoints_1",
      commonName: "River Street , Clerkenwell",
      lat: 51.529,
      lon: -0.11,
      additionalProperties: [
        { key: "NbBikes", value: "12" },
        { key: "NbEmptyDocks", value: "3" },
        { key: "NbDocks", value: "15" },
        { key: "Installed", value: "true" },
      ],
    },
    { id: undefined }, // dropped
  ]);
  assert.equal(docks.length, 1);
  const d = docks[0];
  assert.equal(d.dock_id, "BikePoints_1");
  assert.equal(d.bikes, 12);
  assert.equal(d.empty_docks, 3);
  assert.equal(d.total_docks, 15);
  assert.equal(d.installed, true);
  assert.equal(d.lat, 51.529);
});

test("transformTransitLines flags non-Good-Service lines as disrupted", () => {
  const lines = transformTransitLines([
    {
      id: "victoria",
      name: "Victoria",
      modeName: "tube",
      lineStatuses: [
        {
          statusSeverity: 6,
          statusSeverityDescription: "Minor Delays",
          reason: "Signal failure at Brixton",
        },
      ],
    },
    {
      id: "central",
      name: "Central",
      modeName: "tube",
      lineStatuses: [{ statusSeverity: 10, statusSeverityDescription: "Good Service" }],
    },
    { id: undefined }, // dropped
  ]);
  assert.equal(lines.length, 2);
  const victoria = lines.find((l) => l.line_id === "victoria")!;
  assert.equal(victoria.status, "Minor Delays");
  assert.equal(victoria.disrupted, true);
  assert.equal(victoria.reason, "Signal failure at Brixton");
  const central = lines.find((l) => l.line_id === "central")!;
  assert.equal(central.disrupted, false);
});

test("transformLineDisruptions collapses repeated notices", () => {
  const events = transformLineDisruptions([
    { category: "RealTime", description: "Windrush Line: Minor delays", affectedRoutes: [] },
    { category: "RealTime", description: "Windrush Line: Minor delays", affectedRoutes: [] },
    { category: "Planned", description: "Weekend closure", affectedRoutes: [{ id: "central", name: "Central" }] },
    { category: "RealTime", description: "  " },
  ], new Date("2026-12-22T12:00:00Z"));
  assert.equal(events.length, 2);
  assert.equal(events[0].lines, "Windrush");
  assert.equal(events[1].category, "Planned");
  assert.equal(events[1].lines, "Central");
  assert.equal(events[0].disruption_id, transformLineDisruptions([
    { category: "RealTime", description: "Windrush Line: Minor delays" },
  ])[0].disruption_id);
  assert.deepEqual(
    transformLineDisruptions([{
      category: "RealTime",
      description: "No service between Paddington and Reading/Heathrow Airport and SEVERE DELAYS between Paddington and Abbey Wood. Please use the Piccadilly line.",
    }]).map((row) => row.lines),
    ["Elizabeth line"],
  );
});

test("transformStationDisruptions collapses duplicate stop rows", () => {
  const events = transformStationDisruptions([
    {
      stationAtcoCode: "HUBLST",
      commonName: "Liverpool Street",
      type: "Part Closure",
      mode: "tube",
      description: "Lift out of service",
      fromDate: "2026-12-01T00:00:00Z",
      toDate: "2027-02-15T00:00:00Z",
    },
    {
      atcoCode: "940GZZLULVT",
      stationAtcoCode: "HUBLST",
      commonName: "Liverpool Street",
      type: "Part Closure",
      description: "Lift out of service",
    },
    {
      stationAtcoCode: "910GLIVST",
      commonName: "London Liverpool Street Rail Station",
      type: "Part Closure",
      description: "Lift out of service",
    },
    { commonName: "Canada Water", type: "Information", description: "" },
  ]);
  assert.equal(events.length, 1);
  assert.equal(events[0].station, "Liverpool Street, London Liverpool Street Rail Station");
  assert.equal(events[0].kind, "Part Closure");
  assert.equal(events[0].to_ts, "2027-02-15T00:00:00Z");
});

test("transformCarParks keeps capacity when occupancy is missing", () => {
  const parks = transformCarParks([
    {
      id: "CarParks_1",
      commonName: "Barkingside Stn (LUL)",
      lat: 51.58,
      lon: 0.08,
      additionalProperties: [
        { key: "NumberOfSpaces", value: "46" },
        { key: "NumberOfDisabledBays", value: "2" },
        { key: "Open", value: "True" },
      ],
    },
  ]);
  assert.equal(parks.length, 1);
  assert.equal(parks[0].spaces, 46);
  assert.equal(parks[0].open, true);
  assert.equal(parks[0].occupancy_known, false);
  const joined = transformCarParks([
    { id: "CarParks_1", commonName: "Barkingside Stn (LUL)", additionalProperties: [] },
  ], [{ id: "CarParks_1", bays: [{ free: 4, occupied: 10 }, { free: 1, occupied: 1 }] }]);
  assert.equal(joined[0].free, 5);
  assert.equal(joined[0].occupied, 11);
  assert.equal(joined[0].occupancy_known, true);
});

test("transformChargePoints keeps London sites and flags a busy bay", () => {
  const points = transformChargePoints({
    groupsFull: [
      {
        uuid: "london-1",
        latitude: 51.578,
        longitude: -0.064,
        address: { city: "Haringey", street: "Grovelands Road" },
        locations: [{
          name: "Grovelands Road",
          evses: [
            { status: "EVSE_STATUS_ENUM_AVAILABLE" },
            { status: "EVSE_STATUS_ENUM_CHARGING", updateAt: "2026-12-22T12:00:00Z" },
          ],
        }],
      },
      {
        uuid: "outside-1",
        latitude: 51.81,
        longitude: -0.81,
        address: { city: "Buckinghamshire" },
        locations: [{ evses: [{ status: "EVSE_STATUS_ENUM_AVAILABLE" }] }],
      },
    ],
  });
  assert.equal(points.length, 1);
  assert.equal(points[0].status, "IN_USE");
  assert.equal(points[0].busy_evses, 1);
  assert.equal(points[0].borough, "Haringey");
});

test("pollFusion produces per-domain records and survives a failing feed", async () => {
  const produced: { topic: string; key: string; value: unknown }[] = [];
  // Three fetches, one will 500 via a bogus URL injection: run against the
  // real network is not unit-testable, so assert only the shape contract of
  // the produce callback with stubbed fetch.
  const originalFetch = globalThis.fetch;
  const responses: Record<string, unknown> = {
    "https://api.tfl.gov.uk/Road/all/disruption": [{ id: "TIMS-9", point: "[0,0]" }],
    "https://weather.test": { current: { temperature_2m: 3, precipitation: 0, wind_speed_10m: 10 } },
    "https://air.test": { currentForecast: [{ forecastBand: "Low" }] },
  };
  globalThis.fetch = (async (input: RequestInfo | URL) => {
    const url = String(input);
    const body = responses[url];
    if (body === undefined) throw new TypeError(`unmocked ${url}`);
    return new Response(JSON.stringify(body), { status: 200 });
  }) as typeof fetch;
  try {
    process.env.TFL_DISRUPTIONS_URL = "https://api.tfl.gov.uk/Road/all/disruption";
    process.env.WEATHER_URL = "https://weather.test";
    process.env.TFL_AIR_URL = "https://air.test";
    await pollFusion(async (records) => produced.push(...records));
  } finally {
    globalThis.fetch = originalFetch;
  }
  const topics = new Set(produced.map((r) => r.topic));
  assert.deepEqual([...topics].sort(), ["city.air", "city.disruptions", "city.weather"]);
  const weather = produced.find((r) => r.topic === "city.weather");
  assert.equal(weather?.key, "london");
  assert.equal((weather?.value as { temperature_c: number }).temperature_c, 3);
});

test("pollFusion keeps other domains alive when one feed fails", async () => {
  const produced: { topic: string; key: string }[] = [];
  const originalFetch = globalThis.fetch;
  globalThis.fetch = (async (input: RequestInfo | URL) => {
    if (String(input).includes("disruption")) return new Response("boom", { status: 500 });
    return new Response(JSON.stringify({ current: {}, currentForecast: [{}] }), { status: 200 });
  }) as typeof fetch;
  try {
    process.env.TFL_DISRUPTIONS_URL = "https://disruption.test";
    process.env.WEATHER_URL = "https://weather.test";
    process.env.TFL_AIR_URL = "https://air.test";
    await pollFusion(async (records) => produced.push(...records));
  } finally {
    globalThis.fetch = originalFetch;
  }
  const topics = new Set(produced.map((r) => r.topic));
  assert.ok(!topics.has("city.disruptions"));
  assert.ok(topics.has("city.weather") && topics.has("city.air"));
});

test("transformBusGps keeps the soonest arrival per vehicle", () => {
  const events = transformBusGps([
    { vehicleId: "LTZ1824", naptanId: BUS_STOPS[0].id, stationName: "Waterloo Station",
      lineId: "155", destinationName: "Elephant & Castle", timeToStation: 120, bearing: "180" },
    { vehicleId: "LTZ1824", naptanId: BUS_STOPS[1].id, stationName: "King's Cross Station",
      lineId: "155", destinationName: "Elephant & Castle", timeToStation: 30, bearing: "10" },
    { vehicleId: "LOST", naptanId: "unknown-stop", timeToStation: 5 },
  ]);
  assert.equal(events.length, 1);
  assert.equal(events[0].vehicle_id, "LTZ1824");
  assert.equal(events[0].stop_id, BUS_STOPS[1].id);
  assert.equal(events[0].time_to_station_s, 30);
  assert.equal(events[0].bearing, 10);
});

test("joinBusArrivals copies the countdown and keeps the GPS fix", () => {
  const arrivals = transformBusGps([
    { vehicleId: "bv23zzb", naptanId: BUS_STOPS[0].id, stationName: "Waterloo Station",
      lineId: "c10", destinationName: "Canada Water", timeToStation: 90, bearing: "90" },
  ]);
  const joined = joinBusArrivals([
    { vehicle_id: "BV23ZZB", stop_id: null, stop_name: null, time_to_station_s: null,
      lat: 51.49, lon: -0.12 },
    { vehicle_id: "OTHER", stop_id: null, stop_name: null, time_to_station_s: null,
      lat: 51.5, lon: -0.1 },
  ], arrivals);
  assert.equal(joined[0].time_to_station_s, 90);
  assert.equal(joined[0].stop_name, "Waterloo Station");
  assert.equal(joined[0].lat, 51.49);
  assert.equal(joined[1].time_to_station_s, null);
});

test("keepFreshGps drops fixes older than three minutes", () => {
  const now = Date.parse("2026-12-24T22:50:00Z");
  const kept = keepFreshGps([
    { vehicle_id: "LIVE", timestamp: "2026-12-24T22:48:30Z" },
    { vehicle_id: "STALE", timestamp: "2026-12-24T22:46:00Z" },
  ], now);
  assert.deepEqual(kept.map((row) => row.vehicle_id), ["LIVE"]);
});

test("pollBusGps produces to city.bus-gps and survives a failing stop", async () => {
  const produced: { topic: string; key: string; value: unknown }[] = [];
  const originalFetch = globalThis.fetch;
  globalThis.fetch = (async (input: RequestInfo | URL) => {
    if (String(input).includes(BUS_STOPS[0].id)) return new Response("boom", { status: 500 });
    return new Response(JSON.stringify([
      { vehicleId: "LA19JZX", naptanId: BUS_STOPS[1].id, stationName: "King's Cross Station",
        lineId: "214", destinationName: "Highgate Village", timeToStation: 45, bearing: "316" },
    ]), { status: 200 });
  }) as typeof fetch;
  try {
    await pollBusGps(async (records) => produced.push(...records));
  } finally {
    globalThis.fetch = originalFetch;
  }
  assert.equal(produced.length, 1);
  assert.equal(produced[0].topic, "city.bus-gps");
  assert.equal(produced[0].key, "LA19JZX");
  assert.equal((produced[0].value as BusGpsEvent).line_id, "214");
});
