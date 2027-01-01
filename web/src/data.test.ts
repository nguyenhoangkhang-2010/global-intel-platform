import { describe, expect, it } from "vitest";
import { ago, air, alertTitle, cityName, cluster, gaugeName, hazards, headline, placeLabels, segments, ticks, type Alert, type City, type Hour } from "./data";

const city = (changes: Partial<City> = {}): City => ({
  city: "hanoi", lat: 21, lon: 105.8, aqi: 40, aqi_category: "good", aqi_time: "2027-01-01T12:00:00Z", quakes_nearby: 0,
  max_quake_magnitude: null, disaster_alerts_nearby: 0, worst_disaster_level: null, wildfires_nearby: 0, flood_warnings_nearby: 0,
  road_disruptions_nearby: 0, hazard_kinds_present: 0, computed_at: "2027-01-01T12:00:00Z", ...changes,
});
const alert = (rule_id: string, station_id: string, value: number): Alert => ({
  alert_id: "a", rule_id, severity: "warning", domain: "d", station_id, metric: "m", value, threshold: 1, lat: 0, lon: 0,
  event_time: "2027-01-01T12:00:00Z", detected_at: "2027-01-01T12:00:00Z", message: "as the rule put it",
});
const hour = (h: number, v = 1): Hour => ({ bucket: new Date(Date.UTC(2027, 0, 1, h)).toISOString(), avg_value: v, min_value: v, max_value: v, n: 1 });

describe("words", () => {
  it("names cities, also one added while the page is open", () => {
    expect([cityName("hcmc"), cityName("new_york"), cityName("hue")]).toEqual(["Ho Chi Minh City", "New York", "Hue"]);
    expect(gaugeName("ea:2301TH")).toBe("Gauge 2301TH");
  });
  it("puts each air level on the side of its boundary the index defines", () => {
    expect([50, 50.4, 51, 150, 151, 300, 301, 900].map((v) => air(v)!.key))
      .toEqual(["good", "good", "moderate", "sensitive", "unhealthy", "very", "hazardous", "hazardous"]);
    expect(air(null)).toBeNull();
  });
  it("lists only what is there, in the singular when it is one", () => {
    expect(hazards(city())).toEqual([]);
    expect(hazards(city({ flood_warnings_nearby: 1, quakes_nearby: 2, max_quake_magnitude: 5.64, disaster_alerts_nearby: 1, worst_disaster_level: 2 })))
      .toEqual(["1 flood alert within 50 km", "1 orange disaster alert within 500 km", "2 earthquakes within 300 km this week, strongest magnitude 5.6"]);
  });
  it("leads with the worst and does not invent trouble", () => {
    expect(headline([city(), city({ city: "hue" })])).toBe("Nothing dangerous near the 2 cities right now.");
    expect(headline([city({ aqi: null })])).toContain("Nothing dangerous");
    expect(headline([city({ aqi: 160 }), city({ city: "mumbai", aqi: 230, quakes_nearby: 1 })]))
      .toBe("The air is unhealthy in 2 cities, worst in Mumbai. Mumbai has a flood, storm, quake or fire nearby.");
  });
  it("says alerts plainly and falls back to the rule's message", () => {
    expect(alertTitle(alert("disaster_alert", "gdacs:TC:1001", 3))).toBe("Tropical cyclone, red alert");
    expect(alertTitle(alert("earthquake_major", "us7", 6))).toBe("Magnitude 6.0 earthquake");
    expect(alertTitle(alert("flood_warning_official", "ea:x", 4))).toBe("Severe flood warning in England");
    expect(alertTitle(alert("a_rule_added_later", "x", 1))).toBe("as the rule put it");
  });
  it("tells time, also when the clocks disagree", () => {
    const now = Date.UTC(2027, 0, 3, 12);
    const at = (minutes: number) => ago(new Date(now - minutes * 60_000).toISOString(), now);
    expect([at(-5), at(0.2), at(59), at(90), at(47 * 60), at(72 * 60)]).toEqual(["just now", "just now", "59 min ago", "2 h ago", "47 h ago", "3 days ago"]);
  });
});

describe("chart", () => {
  it("breaks the line where hours are missing", () => {
    expect(segments([hour(0), hour(1), hour(4), hour(9), hour(10)]).map((s) => s.length)).toEqual([3, 2]);
    expect(segments([])).toEqual([]);
  });
  it("covers the values with round steps, whatever their size", () => {
    for (const [min, max] of [[0, 230], [-7.3, 12.9], [0, 1], [21, 21], [0.02, 0.09]] as const) {
      const t = ticks(min, max);
      expect(t[0]).toBeLessThanOrEqual(min);
      expect(t.at(-1)).toBeGreaterThanOrEqual(max);
      expect(t.length).toBeLessThanOrEqual(7);
    }
    expect(ticks(0, 230)).toEqual([0, 100, 200, 300]);
  });
});

describe("map", () => {
  it("groups what would overlap", () => {
    expect(cluster([{ item: 1, x: 0, y: 0 }, { item: 2, x: 5, y: 0 }, { item: 3, x: 50, y: 0 }], 20).map((g) => g.items)).toEqual([[1, 2], [3]]);
  });
  it("never draws one label over another, and gives the first ones priority", () => {
    const points = Array.from({ length: 40 }, (_, i) => ({ x: 100 + (i % 7) * 15, y: 100 + Math.floor(i / 7) * 11 }));
    const boxes = placeLabels(points, 32, 19, 300).flatMap((l, i) => (l ? [{ x: points[i]!.x + l.dx, y: points[i]!.y + l.dy }] : []));
    expect(boxes.length).toBeGreaterThan(4);
    boxes.forEach((a, i) => boxes.slice(i + 1).forEach((b) => expect(Math.abs(a.x - b.x) >= 32 || Math.abs(a.y - b.y) >= 19).toBe(true)));
  });
  it("keeps a label at the edge on the map", () => {
    expect(placeLabels([{ x: 295, y: 50 }], 32, 19, 300)[0]!.dx).toBeLessThan(-30);
  });
});
