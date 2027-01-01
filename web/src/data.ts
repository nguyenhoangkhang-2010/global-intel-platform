// Everything between the API and the screen that can be tested without one.
export type { Alert, City, FloodRisk, Hour, Source } from "./api-types";
import type { Alert, City, Hour } from "./api-types";

export class ApiError extends Error {}

export async function get<T>(path: string, signal?: AbortSignal): Promise<T> {
  const response = await fetch(`/api${path}`, { signal });
  if (!response.ok) {
    const detail = await response.json().then((b) => b.detail, () => null);
    throw new ApiError(typeof detail === "string" ? detail : `the data service answered ${response.status}`);
  }
  return response.json();
}

// ------------------------------------------------------------------ names
// The API knows cities by id. Ids that do not turn into their name by themselves:
const NAMES: Record<string, string> = { hcmc: "Ho Chi Minh City", sao_paulo: "São Paulo", danang: "Da Nang" };

export function cityName(id: string): string {
  return NAMES[id] ?? id.split("_").map((w) => w.charAt(0).toUpperCase() + w.slice(1)).join(" ");
}

export function gaugeName(id: string): string {
  return `Gauge ${id.replace(/^[a-z]+:/, "")}`;
}

// ------------------------------------------------------------------ air
export const AIR = [
  { upTo: 50, key: "good", words: "Good" },
  { upTo: 100, key: "moderate", words: "Moderate" },
  { upTo: 150, key: "sensitive", words: "Unhealthy for sensitive people" },
  { upTo: 200, key: "unhealthy", words: "Unhealthy" },
  { upTo: 300, key: "very", words: "Very unhealthy" },
  { upTo: Infinity, key: "hazardous", words: "Hazardous" },
] as const;

export type AirLevel = (typeof AIR)[number];

export function air(aqi: number | null): AirLevel | null {
  return aqi === null ? null : (AIR.find((level) => Math.round(aqi) <= level.upTo) ?? AIR[5]);
}

// ------------------------------------------------------------------ hazards in words
const plural = (n: number, one: string, many = `${one}s`) => `${n} ${n === 1 ? one : many}`;

export function hazards(city: City): string[] {
  const list: string[] = [];
  if (city.flood_warnings_nearby) list.push(`${plural(city.flood_warnings_nearby, "flood alert")} within 50 km`);
  if (city.disaster_alerts_nearby) {
    const red = (city.worst_disaster_level ?? 0) >= 3;
    list.push(`${plural(city.disaster_alerts_nearby, red ? "disaster alert, up to red," : "orange disaster alert",
      red ? "disaster alerts, up to red," : "orange disaster alerts")} within 500 km`);
  }
  if (city.quakes_nearby) {
    const max = city.max_quake_magnitude === null ? "" : `, strongest magnitude ${city.max_quake_magnitude.toFixed(1)}`;
    list.push(`${plural(city.quakes_nearby, "earthquake")} within 300 km this week${max}`);
  }
  if (city.wildfires_nearby) list.push(`${plural(city.wildfires_nearby, "wildfire")} within 100 km`);
  if (city.road_disruptions_nearby) list.push(`${plural(city.road_disruptions_nearby, "road disruption")} within 5 km`);
  return list;
}

/** The page's headline: the worst thing first, in one sentence. */
export function headline(cities: City[]): string {
  const bad = cities.filter((c) => (c.aqi ?? 0) > 150).sort((a, b) => (b.aqi ?? 0) - (a.aqi ?? 0));
  const near = cities.filter((c) => c.flood_warnings_nearby + c.disaster_alerts_nearby + c.quakes_nearby + c.wildfires_nearby > 0);
  const worst = bad[0];
  const parts = [
    worst && (bad.length === 1 ? `The air is unhealthy in ${cityName(worst.city)}` : `The air is unhealthy in ${bad.length} cities, worst in ${cityName(worst.city)}`),
    near.length > 0 && `${near.length === 1 ? cityName(near[0]!.city) + " has" : near.length + " cities have"} a flood, storm, quake or fire nearby`,
  ].filter(Boolean);
  return parts.length ? `${parts.join(". ")}.` : `Nothing dangerous near the ${cities.length} cities right now.`;
}

const DISASTERS: Record<string, string> = { EQ: "Earthquake", TC: "Tropical cyclone", FL: "Flood", VO: "Volcano", DR: "Drought", WF: "Wildfire" };
const FLOOD_WORDS = ["", "Flood alert ended", "Flood alert", "Flood warning", "Severe flood warning"];

/** An alert as a person would say it; the rule's own message when the rule is not known here. */
export function alertTitle(a: Alert): string {
  switch (a.rule_id) {
    case "earthquake_major": return `Magnitude ${a.value.toFixed(1)} earthquake`;
    case "disaster_alert": {
      const kind = DISASTERS[a.station_id.split(":")[1] ?? ""] ?? "Disaster";
      return `${kind}, ${a.value >= 3 ? "red" : "orange"} alert`;
    }
    case "air_quality_unhealthy": return `Very unhealthy air in ${cityName(a.station_id)}, index ${Math.round(a.value)}`;
    case "flood_warning_official": return `${FLOOD_WORDS[Math.round(a.value)] ?? "Flood alert"} in England`;
    case "river_level_high": return "River above its normal range in England";
    case "river_discharge_high": return "River flow far above normal in the US";
    case "storm_severe": return "Severe storm";
    case "wildfire_large": return "Large wildfire";
    default: return a.message;
  }
}

// ------------------------------------------------------------------ time
export function ago(iso: string, now: number): string {
  const minutes = Math.max(0, Math.round((now - Date.parse(iso)) / 60_000));
  if (minutes < 1) return "just now";
  if (minutes < 60) return `${minutes} min ago`;
  const hours = Math.round(minutes / 60);
  return hours < 48 ? `${hours} h ago` : `${Math.round(hours / 24)} days ago`;
}

// ------------------------------------------------------------------ chart
/** Splits hourly values where hours are missing, so that a gap is drawn as a gap and not as a straight line. */
export function segments(hours: Hour[], maxGapHours = 3): Hour[][] {
  const out: Hour[][] = [];
  for (const hour of hours) {
    const last = out.at(-1)?.at(-1);
    if (last && Date.parse(hour.bucket) - Date.parse(last.bucket) <= maxGapHours * 3_600_000) out.at(-1)!.push(hour);
    else out.push([hour]);
  }
  return out;
}

/** Round axis steps covering min..max, three to six of them. */
export function ticks(min: number, max: number): number[] {
  const span = max - min || 1;
  const rough = span / 4;
  const power = 10 ** Math.floor(Math.log10(rough));
  const step = [1, 2, 5, 10].map((m) => m * power).find((s) => s >= rough)!;
  const first = Math.floor(min / step);
  return Array.from({ length: Math.ceil(max / step) - first + 1 }, (_, i) => Number(((first + i) * step).toPrecision(12)));
}

// ------------------------------------------------------------------ map
export type Placed<T> = { item: T; x: number; y: number };

/** Groups things that would be drawn on top of each other; each group sits at its first member. */
export function cluster<T>(points: Placed<T>[], distance: number): { x: number; y: number; items: T[] }[] {
  const groups: { x: number; y: number; items: T[] }[] = [];
  for (const p of points) {
    const near = groups.find((g) => Math.hypot(g.x - p.x, g.y - p.y) < distance);
    if (near) near.items.push(p.item);
    else groups.push({ x: p.x, y: p.y, items: [p.item] });
  }
  return groups;
}

export type Label = { dx: number; dy: number };

/** Places a label of w by h beside each point, in the order given (most important first), where it covers
 *  neither an earlier label nor any point, nor leaves a map `width` wide. null: there is no room, and only the point is drawn. */
export function placeLabels(points: { x: number; y: number }[], w: number, h: number, width = Infinity, gap = 6): (Label | null)[] {
  const taken: { x: number; y: number; w: number; h: number }[] = points.map((p) => ({ x: p.x - 3, y: p.y - 3, w: 6, h: 6 }));
  const spots: Label[] = [
    { dx: gap, dy: -h / 2 }, { dx: -gap - w, dy: -h / 2 }, { dx: -w / 2, dy: -gap - h }, { dx: -w / 2, dy: gap },
    { dx: gap, dy: -h - 2 }, { dx: gap, dy: 2 }, { dx: -gap - w, dy: -h - 2 }, { dx: -gap - w, dy: 2 },
  ];
  return points.map((p, i) => {
    const spot = spots.find((s) => {
      const box = { x: p.x + s.dx, y: p.y + s.dy, w, h };
      const inside = p.x < 0 || p.x > width || (box.x >= 0 && box.x + w <= width);
      return inside && taken.every((t, j) => j === i || box.x + box.w <= t.x || t.x + t.w <= box.x || box.y + box.h <= t.y || t.y + t.h <= box.y);
    });
    if (spot) taken.push({ x: p.x + spot.dx, y: p.y + spot.dy, w, h });
    return spot ?? null;
  });
}
