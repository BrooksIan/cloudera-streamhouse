import assert from "node:assert/strict";
import { test } from "node:test";
import { parseSiriVm } from "../src/bods.js";
import { tflAuthParams as fusionAuth } from "../src/fusion.js";

const SAMPLE = `<?xml version="1.0" encoding="UTF-8"?>
<Siri xmlns="http://www.siri.org.uk/siri" version="2.0">
  <ServiceDelivery>
    <ResponseTimestamp>2026-12-17T09:00:00Z</ResponseTimestamp>
    <VehicleMonitoringDelivery>
      <ResponseTimestamp>2026-12-17T09:00:00Z</ResponseTimestamp>
      <VehicleActivity>
        <RecordedAtTime>2026-12-17T08:59:58Z</RecordedAtTime>
        <MonitoredVehicleJourney>
          <LineRef>901</LineRef>
          <PublishedLineName>155</PublishedLineName>
          <DestinationName>Elephant &amp; Castle</DestinationName>
          <VehicleLocation>
            <Longitude>-0.10523</Longitude>
            <Latitude>51.50441</Latitude>
          </VehicleLocation>
          <Bearing>182</Bearing>
          <VehicleRef>LTZ1824</VehicleRef>
        </MonitoredVehicleJourney>
      </VehicleActivity>
      <VehicleActivity>
        <RecordedAtTime>2026-12-17T08:59:57Z</RecordedAtTime>
        <MonitoredVehicleJourney>
          <LineRef>214</LineRef>
          <VehicleLocation>
            <Longitude>-0.12111</Longitude>
            <Latitude>51.53002</Latitude>
          </VehicleLocation>
          <VehicleRef>LA19JZX</VehicleRef>
        </MonitoredVehicleJourney>
      </VehicleActivity>
      <VehicleActivity>
        <RecordedAtTime>2026-12-17T08:59:56Z</RecordedAtTime>
        <MonitoredVehicleJourney>
          <LineRef>38</LineRef>
          <VehicleRef>NOLOC</VehicleRef>
        </MonitoredVehicleJourney>
      </VehicleActivity>
    </VehicleMonitoringDelivery>
  </ServiceDelivery>
</Siri>`;

test("parseSiriVm extracts vehicles with GPS, tolerating missing location", () => {
  const vehicles = parseSiriVm(SAMPLE);
  assert.equal(vehicles.length, 2);
  const first = vehicles.find((v) => v.vehicle_id === "LTZ1824")!;
  assert.equal(first.line_id, "155");
  assert.equal(first.destination, "Elephant & Castle");
  assert.ok(Math.abs(first.lat - 51.50441) < 1e-6);
  assert.ok(Math.abs(first.lon - -0.10523) < 1e-6);
  assert.equal(first.bearing, 182);
  assert.equal(first.recorded_at, "2026-12-17T08:59:58Z");
  const second = vehicles.find((v) => v.vehicle_id === "LA19JZX")!;
  assert.equal(second.bearing, null);
  assert.equal(second.line_id, "214");
});

test("parseSiriVm survives malformed XML", () => {
  assert.deepEqual(parseSiriVm("<not-xml"), []);
});

test("tflAuthParams appends registered credentials when configured", () => {
  const prevId = process.env.TFL_APP_ID;
  const prevKey = process.env.TFL_APP_KEY;
  try {
    delete process.env.TFL_APP_ID;
    delete process.env.TFL_APP_KEY;
    assert.equal(fusionAuth(), "");
    process.env.TFL_APP_KEY = "k-test";
    assert.equal(fusionAuth(), "?app_key=k-test");
    process.env.TFL_APP_ID = "i-test";
    assert.equal(fusionAuth(), "?app_id=i-test&app_key=k-test");
  } finally {
    if (prevId === undefined) delete process.env.TFL_APP_ID; else process.env.TFL_APP_ID = prevId;
    if (prevKey === undefined) delete process.env.TFL_APP_KEY; else process.env.TFL_APP_KEY = prevKey;
  }
});
