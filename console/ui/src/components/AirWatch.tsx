import type { CityAir } from "@streamhouse/types";

function band(value: string | null | undefined): string {
  return value?.trim() ? value : "—";
}

function pollutantLine(air: CityAir, tomorrow: boolean): string {
  const no2 = tomorrow ? air.tomorrow_no2_band : air.no2_band;
  const o3 = tomorrow ? air.tomorrow_o3_band : air.o3_band;
  const pm10 = tomorrow ? air.tomorrow_pm10_band : air.pm10_band;
  const pm25 = tomorrow ? air.tomorrow_pm25_band : air.pm25_band;
  const so2 = tomorrow ? air.tomorrow_so2_band : air.so2_band;
  return `NO2 ${band(no2)} · Ozone ${band(o3)} · PM10 ${band(pm10)} · PM2.5 ${band(pm25)} · SO2 ${band(so2)}`;
}

/** Today and tomorrow pollutant bands from the TfL AirQuality forecast. */
export function AirWatch({ air }: { air: CityAir | null }) {
  if (!air) {
    return (
      <aside className="semantics-banner air-watch">
        <strong>Air quality</strong>
        <p>Forecast not loaded.</p>
      </aside>
    );
  }
  return (
    <aside className="semantics-banner air-watch">
      <p>
        <strong>Today</strong>
        {" · "}
        {band(air.forecast_band)}
        {air.forecast_summary ? ` · ${air.forecast_summary}` : ""}
      </p>
      <p>{pollutantLine(air, false)}</p>
      <p>
        <strong>Tomorrow</strong>
        {" · "}
        {band(air.tomorrow_band)}
        {air.tomorrow_summary ? ` · ${air.tomorrow_summary}` : ""}
      </p>
      <p>{pollutantLine(air, true)}</p>
    </aside>
  );
}
