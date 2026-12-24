import type { CityDisruption } from "@streamhouse/types";

const FALLBACK_SCENE = {
  type: "Dwelling fire",
  address: "Shaftesbury Ave, West End",
  lat: 51.5120,
  lon: -0.1310,
};

/** TfL publishes LIVE 5.8 canary closures. Those labels are not scene names. */
export function isTestDisruption(row: {
  disruption_id?: string | null;
  road?: string | null;
}): boolean {
  const id = row.disruption_id ?? "";
  const road = (row.road ?? "").trim();
  return id.startsWith("TIMS-LIVE-") || /^LIVE\s+\d+(?:\.\d+)?\b/i.test(road);
}

/** Turn a TfL location string into a street name an officer can read. */
export function sceneRoadName(road: string | null | undefined): string {
  const raw = (road ?? "").trim();
  if (!raw || isTestDisruption({ road: raw })) return "nearby road";
  const withoutCode = raw.replace(/^\[[^\]]+\]\s*/, "");
  const street = withoutCode.split("(")[0]?.trim() ?? "";
  return street || raw;
}

function usableWorks(rows: CityDisruption[]): CityDisruption[] {
  return rows.filter((row) =>
    row.active
    && row.lat !== null
    && row.lon !== null
    && Boolean((row.road ?? "").trim())
    && !isTestDisruption(row));
}

/** Prefer a real closure so the corridor check still finds a blockage.
 *  If the live feed only has test closures, pin to real nearby works. */
export function pickInjectWorks(
  rows: CityDisruption[],
  random: () => number = Math.random,
): CityDisruption | null {
  const usable = usableWorks(rows);
  const closures = usable.filter((row) => row.has_closures);
  const pool = closures.length ? closures : usable;
  if (!pool.length) return null;
  return pool[Math.floor(random() * pool.length)] ?? null;
}

export function injectScene(rows: CityDisruption[], random: () => number = Math.random): {
  type: string;
  address: string;
  lat: number;
  lon: number;
  pinned_to_works: boolean;
} {
  const works = pickInjectWorks(rows, random);
  if (!works || works.lat === null || works.lon === null) {
    return { ...FALLBACK_SCENE, pinned_to_works: false };
  }
  return {
    type: "Dwelling fire",
    address: `${sceneRoadName(works.road)} (near works)`,
    lat: works.lat,
    lon: works.lon,
    pinned_to_works: true,
  };
}
