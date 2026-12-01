#!/usr/bin/env python3
"""Generate the use-case Grafana dashboards into grafana/dashboards/.

    python scripts/build_dashboards.py            write the JSON files
    python scripts/build_dashboards.py --check    fail if the files on disk differ from what this
                                                  script produces, or if a dashboard is malformed

The JSON is generated rather than hand-edited because five dashboards of 15-20 panels share colours,
thresholds and SQL fragments; a change made in one place must reach all of them. Edit this file, run
it, commit both. gip-overview.json is hand-written and is not touched.
"""
from __future__ import annotations

import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "grafana"))

from dashboardlib import (  # noqa: E402
    EPA_STEPS, RISK_STEPS, RISK_COLOURS, SEVERITY_COLOURS, Dashboard, colour_cells, colour_scale, steps, validate,
)

OUT = ROOT / "grafana" / "dashboards"

EPA = {"mode": "absolute", "steps": EPA_STEPS}
RISK = {"mode": "absolute", "steps": RISK_STEPS}
TFL_SEVERITY = steps(("green", None), ("yellow", 2), ("orange", 3), ("red", 4))
ALERT_LEVEL = steps(("green", None), ("orange", 2), ("red", 3))
CITIES = "SELECT city FROM analytics.mart_city_exposure ORDER BY aqi DESC NULLS LAST"
MART = "analytics.mart_city_exposure"
DEFAULT_CITIES = ["delhi", "london", "tokyo"]

# The latest reading of every station for one metric, inside a window. Used wherever a panel asks
# "what is true now" rather than "what happened over the time range".
def latest(metric_filter: str, window: str, cols: str = "station_id, lat, lon, value, event_time",
           key: str = "station_id") -> str:
    return (f"SELECT DISTINCT ON ({key}) {cols} FROM observations WHERE {metric_filter} "
            f"AND event_time > now() - interval '{window}' ORDER BY {key}, event_time DESC")


GDACS_LATEST_7D = latest("metric = 'disaster_alert_level'", "7 days")
GDACS_LATEST_30D = latest("metric = 'disaster_alert_level'", "30 days")
WARNING_LATEST_72H = latest("metric = 'flood_warning_level'", "72 hours")
POLLUTANTS_LATEST_6H = latest("metric IN ('pm2_5', 'pm10', 'no2', 'o3')", "6 hours", "station_id, metric, value",
                              key="station_id, metric")
GDACS_TYPE = ("CASE split_part(station_id, ':', 2) WHEN 'EQ' THEN 'Earthquake' WHEN 'TC' THEN 'Tropical cyclone' "
              "WHEN 'FL' THEN 'Flood' WHEN 'DR' THEN 'Drought' WHEN 'VO' THEN 'Volcano' WHEN 'WF' THEN 'Wildfire' "
              "ELSE 'Other' END")
TFL_LATEST_6H = latest("source = 'tfl' AND metric = 'road_disruption_severity'", "6 hours")

# One row per source: when we last stored something from it. Based on ingest_time (when the connector
# fetched it), not event_time: an upstream that stops publishing leaves old event times, which looks
# the same as a healthy source with slow-changing data. The scan is limited to the last 14 days of
# event time (chunk pruning keeps it at ~70 ms; an unbounded max(ingest_time) took 8 s), and every
# known source is listed explicitly, so one with nothing in 14 days shows as stale, not as absent.
SOURCES = ["eonet", "gdacs", "noaa", "open-meteo", "tfl", "uk-ea", "usgs", "usgs-nwis"]
FRESHNESS = ("SELECT k.source, to_char(f.last_ingested, 'MM-DD HH24:MI') AS last_ingested, "
             "round(extract(epoch FROM now() - f.last_ingested) / 60) AS minutes_ago, "
             "CASE WHEN now() - f.last_ingested < interval '3 hours' THEN 'live' "
             "WHEN now() - f.last_ingested < interval '24 hours' THEN 'lagging' ELSE 'stale' END AS status, "
             "coalesce(f.records, 0) AS records_14d FROM (VALUES " + ", ".join(f"('{x}')" for x in SOURCES) + ") k(source) "
             "LEFT JOIN (SELECT source, max(ingest_time) AS last_ingested, count(*) AS records FROM observations "
             "WHERE event_time > now() - interval '14 days' GROUP BY source) f USING (source) {where}"
             "ORDER BY minutes_ago DESC NULLS FIRST")
LEVEL_SERIES = {"normal": "green", "watch": "yellow", "elevated": "orange", "high": "red", "no_data": "text"}
TFL_SERIES = {"severity 1": "green", "severity 2": "yellow", "severity 3": "orange", "severity 4": "red"}
STATUS_COLOURS = {"live": "green", "lagging": "orange", "stale": "red"}

GAP_NOTE = ("**Gap in the data.** Nothing was ingested from about 2026-11-28 12:00 UTC to 2026-12-01 04:00 UTC because the stack "
            "was not running. Those hours appear as gaps in the charts and as no_data in the hourly flood index. Sources that serve "
            "only their latest value cannot be back-filled.")


def alerts_table(d: Dashboard, title: str, rules: list[str], x: int, y: int, w: int, h: int) -> None:
    rule_list = ", ".join(f"'{r}'" for r in rules)
    d.table(title,
            f"SELECT severity, rule_id, station_id, to_char(event_time, 'MM-DD HH24:MI') AS event, "
            f"round(value::numeric, 2) AS value, threshold, message FROM alerts "
            f"WHERE rule_id IN ({rule_list}) AND $__timeFilter(event_time) "
            f"ORDER BY severity_rank DESC, event_time DESC LIMIT 100",
            x, y, w, h, overrides=[colour_cells("severity", SEVERITY_COLOURS)],
            description="Alerts raised by the streaming job gip-alerts (flink/sql/40_alerts.sql) in the selected time range.")


# --------------------------------------------------------------------------------------------- flood
def flood() -> Dashboard:
    d = Dashboard("gip-flood", "GIP - Flood", tags=["flood", "use-case"])
    d.query_variable("gauge", "Gauge (relative level)",
                     "SELECT station_id FROM analytics.mart_flood_risk WHERE river_level_relative IS NOT NULL "
                     "ORDER BY risk_score DESC, river_level_relative DESC NULLS LAST LIMIT 40", multi=True)
    d.stat("Gauges monitored", "SELECT count(*) FROM analytics.mart_flood_risk WHERE risk_level <> 'no_data'", 0, 0,
           description="River gauges within 60 km of London that reported in the last 24 hours.")
    d.stat("At watch or above", "SELECT count(*) FROM analytics.mart_flood_risk WHERE risk_level IN ('watch', 'elevated', 'high')",
           4, 0, thresholds=steps(("green", None), ("yellow", 1)),
           description="Flood-risk index >= 1 (see the notes panel for how the index is built).")
    d.stat("Elevated or high", "SELECT count(*) FROM analytics.mart_flood_risk WHERE risk_level IN ('elevated', 'high')",
           8, 0, thresholds=steps(("green", None), ("red", 1)))
    d.stat("Official warnings now (level 2+)",
           f"SELECT count(*) FROM ({WARNING_LATEST_72H}) l WHERE value >= 2",
           12, 0, thresholds=steps(("green", None), ("orange", 1)),
           description="UK Environment Agency flood alerts (2), warnings (3) and severe warnings (4) whose latest update is under 72 hours old.")
    d.stat("Gauges with a stale reading", "SELECT count(*) FROM analytics.mart_flood_risk WHERE is_stale AND risk_level <> 'no_data'",
           16, 0, thresholds=steps(("green", None), ("orange", 1)), description="No reading for 6 hours or more.")
    d.stat("Gauges where rainfall counts", "SELECT count(*) FROM analytics.mart_flood_risk WHERE rain_data_ok", 20, 0,
           thresholds=steps(("red", None), ("green", 1)),
           description="Rainfall is scored only when at least 18 of the last 24 hours were observed. 0 means the index is running on water level and warnings alone.")

    d.geomap("Gauges by flood-risk score and active warnings", [
        {"name": "Gauges (score)", "size": 8, "color_field": "risk_score", "thresholds": RISK,
         "query": "SELECT station_id, lat, lon, risk_score FROM analytics.mart_flood_risk WHERE risk_level <> 'no_data'"},
        {"name": "Warning areas (level 2+)", "size": 12, "color_field": "warning_level", "thresholds": steps(("orange", None), ("red", 4)),
         "query": f"SELECT station_id, lat, lon, value AS warning_level FROM ({WARNING_LATEST_72H}) l WHERE value >= 2"},
    ], 0, 4, 12, 11, lat=51.5, lon=-0.3, zoom=8.3,
        description="Green to red = flood-risk score (0 normal, 1 watch, 3 elevated, 6 high). Large markers are official warning areas.")
    d.table("Highest-risk gauges",
            "SELECT station_id, risk_level, risk_score AS score, drivers, round(river_level_relative, 2) AS level_rel, "
            "rain_24h_mm AS rain_24h, warning_level AS warning, roads_disrupted AS roads "
            "FROM analytics.mart_flood_risk WHERE risk_level <> 'no_data' "
            "ORDER BY risk_score DESC, river_level_relative DESC NULLS LAST LIMIT 15",
            12, 4, 12, 11, overrides=[colour_cells("risk_level", RISK_COLOURS)],
            description="level_rel: 1 = top of the gauge's typical range. rain_24h is empty when too few hours were observed.")

    d.timeseries("Gauges by risk level, hourly", "SELECT hour AS time, risk_level AS metric, count(*) AS value "
                 "FROM analytics.mart_flood_risk_hourly WHERE $__timeFilter(hour) GROUP BY 1, 2 ORDER BY 1",
                 0, 15, 12, 8, stacked=True, bars=True, colours=LEVEL_SERIES,
                 description="mart_flood_risk_hourly replays the index over the last 14 days (no road component).")
    d.timeseries("Relative river level, selected gauges",
                 "SELECT bucket AS time, station_id AS metric, avg_value AS value FROM obs_hourly "
                 "WHERE metric = 'river_level_relative' AND station_id IN ($gauge) AND $__timeFilter(bucket) ORDER BY 1",
                 12, 15, 12, 8, threshold_lines=steps(("green", None), ("orange", 1.5), ("red", 2.0)), decimals=2,
                 description="Lines mark the alert thresholds of rule river_level_high (1.5 warning, 2.0 critical).")
    d.timeseries("Tide level, NOAA gauges (m, hourly mean)",
                 "SELECT bucket AS time, station_id AS metric, avg_value AS value FROM obs_hourly "
                 "WHERE metric = 'tide_level' AND station_id LIKE 'noaa:%' AND $__timeFilter(bucket) ORDER BY 1",
                 0, 23, 12, 8, unit="lengthm", decimals=2)
    d.timeseries("US river discharge relative to each gauge's range",
                 "SELECT bucket AS time, station_id AS metric, avg_value AS value FROM obs_hourly "
                 "WHERE metric = 'river_discharge_relative' AND $__timeFilter(bucket) ORDER BY 1",
                 12, 23, 12, 8, decimals=2)
    d.timeseries("Official warnings per day, by level",
                 "SELECT date_trunc('day', event_time) AS time, 'level ' || value::int AS metric, "
                 "count(DISTINCT station_id) AS value FROM observations WHERE metric = 'flood_warning_level' "
                 "AND $__timeFilter(event_time) GROUP BY 1, 2 ORDER BY 1", 0, 31, 8, 9, bars=True, stacked=True,
                 description="Warning history only exists since the warnings connector was added (2026-11-28).")
    alerts_table(d, "Flood alerts in range (uncorroborated river alerts are explained in the overview)",
                 ["river_level_high", "river_discharge_high", "flood_warning_official"], 8, 31, 16, 9)
    d.text("How to read this dashboard", (
        "**Index.** Water level (0-3) + official warning (0-4) + 24 h rainfall (0-3). Watch >= 1, elevated >= 3, high >= 6. "
        "It is a screening score from three public signals, not a forecast and not an official assessment.\n\n"
        "**Known limits.**\n"
        "- Rainfall comes from the Open-Meteo city grid; it is scored only when >= 18 of 24 hours exist. See the "
        "*Gauges where rainfall counts* tile.\n"
        "- Many gauges are lock and weir gauges whose normal range is a few centimetres, so a high relative level is not "
        "always a flood.\n"
        "- Tide gauges are shown but have no alert rule: on micro-tidal coasts the relative level is not usable.\n\n" + GAP_NOTE), 0, 40, 24, 6)
    return d


# --------------------------------------------------------------------------------------------- air
def air() -> Dashboard:
    d = Dashboard("gip-air", "GIP - Air quality", tags=["air", "use-case"])
    d.query_variable("city", "City", CITIES, default=DEFAULT_CITIES, multi=True)
    d.stat("Cities with an AQI", f"SELECT count(*) FROM {MART} WHERE aqi IS NOT NULL", 0, 0,
           description="Latest reading under 6 hours old.")
    d.stat("Median AQI", f"SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY aqi) FROM {MART}", 4, 0,
           thresholds=EPA, decimals=0, description="US EPA AQI: 0-50 good, 51-100 moderate, 101-150 unhealthy for sensitive groups, 151+ unhealthy.")
    d.stat("Cities at AQI 151+", f"SELECT count(*) FROM {MART} WHERE aqi >= 151", 8, 0,
           thresholds=steps(("green", None), ("red", 1)), description="Unhealthy for everyone, by the US EPA scale.")
    d.stat("Worst city", f"SELECT city || ' (' || round(aqi) || ')' FROM {MART} ORDER BY aqi DESC NULLS LAST LIMIT 1", 12, 0,
           thresholds=steps(("blue", None)), text_mode="value", strings=True)
    d.stat("Cleanest city", f"SELECT city || ' (' || round(aqi) || ')' FROM {MART} WHERE aqi IS NOT NULL ORDER BY aqi LIMIT 1", 16, 0,
           thresholds=steps(("blue", None)), text_mode="value", strings=True)
    d.stat("Newest reading (minutes ago)", f"SELECT round(extract(epoch FROM now() - max(aqi_time)) / 60) FROM {MART}", 20, 0,
           unit="m", thresholds=steps(("green", None), ("orange", 120), ("red", 360)))

    d.geomap("Latest AQI by city", [
        {"name": "AQI", "size_field": "aqi", "size": (6, 20), "color_field": "aqi", "thresholds": EPA,
         "query": f"SELECT city, lat, lon, aqi FROM {MART} WHERE aqi IS NOT NULL"}],
        0, 4, 12, 12, lat=20, lon=30, zoom=1.7, description="Marker colour follows the US EPA AQI scale.")
    d.bargauge("AQI ranking", f"SELECT city, aqi FROM {MART} WHERE aqi IS NOT NULL ORDER BY aqi DESC",
               12, 4, 12, 12, thresholds=EPA, max_value=350)

    d.timeseries("AQI, selected cities (hourly mean)",
                 "SELECT bucket AS time, station_id AS metric, avg_value AS value FROM obs_hourly "
                 "WHERE metric = 'aqi_us' AND station_id IN ($city) AND $__timeFilter(bucket) ORDER BY 1",
                 0, 16, 12, 8, threshold_lines=EPA, decimals=0)
    d.timeseries("Cities in unhealthy air, by hour",
                 "SELECT bucket AS time, count(*) FILTER (WHERE avg_value >= 151) AS \"AQI 151+\", "
                 "count(*) FILTER (WHERE avg_value >= 101 AND avg_value < 151) AS \"AQI 101-150\" "
                 "FROM obs_hourly WHERE metric = 'aqi_us' AND $__timeFilter(bucket) GROUP BY 1 ORDER BY 1",
                 12, 16, 12, 8, bars=True, stacked=True, colours={"AQI 151+": "red", "AQI 101-150": "orange"},
                 description="Number of the monitored cities in each band during each hour.")
    d.timeseries("PM2.5, selected cities (ug/m3)",
                 "SELECT bucket AS time, station_id AS metric, avg_value AS value FROM obs_hourly "
                 "WHERE metric = 'pm2_5' AND station_id IN ($city) AND $__timeFilter(bucket) ORDER BY 1",
                 0, 24, 12, 8, threshold_lines=steps(("green", None), ("red", 15)), decimals=1,
                 description="The red line is the WHO 2021 guideline for the 24-hour mean (15 ug/m3). Hourly values are compared to it only as a rough guide.")
    d.timeseries("NO2, selected cities (ug/m3)",
                 "SELECT bucket AS time, station_id AS metric, avg_value AS value FROM obs_hourly "
                 "WHERE metric = 'no2' AND station_id IN ($city) AND $__timeFilter(bucket) ORDER BY 1",
                 12, 24, 12, 8, threshold_lines=steps(("green", None), ("red", 25)), decimals=1,
                 description="The red line is the WHO 2021 guideline for the 24-hour mean (25 ug/m3).")
    d.table("Cities now",
            f"SELECT e.city, round(e.aqi) AS aqi, e.aqi_category AS category, round(p.pm2_5::numeric, 1) AS pm2_5, "
            f"round(p.pm10::numeric, 1) AS pm10, round(p.no2::numeric, 1) AS no2, round(p.o3::numeric, 1) AS o3 "
            f"FROM {MART} e LEFT JOIN (SELECT station_id, max(value) FILTER (WHERE metric = 'pm2_5') AS pm2_5, "
            f"max(value) FILTER (WHERE metric = 'pm10') AS pm10, max(value) FILTER (WHERE metric = 'no2') AS no2, "
            f"max(value) FILTER (WHERE metric = 'o3') AS o3 FROM ({POLLUTANTS_LATEST_6H}) l GROUP BY station_id) p "
            f"ON p.station_id = e.city ORDER BY e.aqi DESC NULLS LAST",
            0, 32, 16, 11, overrides=[colour_scale("aqi", EPA)],
            description="Pollutant concentrations in ug/m3, latest hour.")
    d.barchart("Cities per AQI category",
               f"SELECT aqi_category AS category, count(*) AS cities FROM {MART} WHERE aqi IS NOT NULL "
               f"GROUP BY 1 ORDER BY min(aqi)", 16, 32, 8, 11, x_field="category")
    d.table("Air-quality alerts per city in range",
            "SELECT station_id AS city, count(*) FILTER (WHERE severity = 'critical') AS critical, "
            "count(*) FILTER (WHERE severity = 'warning') AS warning, round(max(value)::numeric) AS peak_aqi, "
            "to_char(max(event_time), 'MM-DD HH24:MI') AS latest FROM alerts WHERE rule_id = 'air_quality_unhealthy' "
            "AND $__timeFilter(event_time) GROUP BY 1 ORDER BY 2 DESC, 3 DESC", 0, 43, 16, 8,
            description="Rule air_quality_unhealthy: warning at AQI 151, critical at 201. Alerts are de-duplicated per city and cool-down period.")
    d.text("What the numbers are", (
        "**Model, not sensors.** AQI and pollutants come from Open-Meteo's air-quality API, which serves the CAMS atmospheric "
        "model for the grid cell of each city. They are estimates for an area, not readings from a monitoring station, and can "
        "differ a lot from a street-level sensor.\n\n"
        "**AQI** is the US EPA index computed by the provider from the pollutant concentrations.\n\n"
        "Ground-sensor data (OpenAQ) is planned as an optional branch."), 16, 43, 8, 8)
    return d


# --------------------------------------------------------------------------------------------- traffic
def traffic() -> Dashboard:
    d = Dashboard("gip-traffic", "GIP - Traffic (London)", tags=["traffic", "use-case"])
    d.stat("Disruptions active now", f"SELECT count(*) FROM ({TFL_LATEST_6H}) l", 0, 0,
           description="Distinct TfL road disruptions with an update in the last 6 hours (latest reading each).")
    d.stat("Serious or severe (3+)", f"SELECT count(*) FROM ({TFL_LATEST_6H}) l WHERE value >= 3", 4, 0,
           thresholds=steps(("green", None), ("orange", 1), ("red", 5)))
    d.stat("Worst severity now", f"SELECT coalesce(max(value), 0) FROM ({TFL_LATEST_6H}) l", 8, 0,
           thresholds=TFL_SEVERITY, decimals=0, description="1 minimal, 2 moderate, 3 serious, 4 severe.")
    d.stat("First seen in the last hour",
           "SELECT count(*) FROM (SELECT station_id FROM observations WHERE source = 'tfl' AND metric = 'road_disruption_severity' "
           "AND event_time > now() - interval '30 days' GROUP BY 1 HAVING min(event_time) > now() - interval '1 hour') n", 12, 0,
           description="Disruptions whose first stored reading is under an hour old.")
    d.stat("Seen in the last 7 days",
           "SELECT count(DISTINCT station_id) FROM observations WHERE source = 'tfl' AND metric = 'road_disruption_severity' "
           "AND event_time > now() - interval '7 days'", 16, 0, description="History starts 2026-11-26, when the TfL connector began.")
    d.stat("Newest TfL reading (minutes ago)",
           "SELECT round(extract(epoch FROM now() - max(event_time)) / 60) FROM observations "
           "WHERE source = 'tfl' AND event_time > now() - interval '3 days'", 20, 0, unit="m",
           thresholds=steps(("green", None), ("orange", 120), ("red", 360)))

    d.geomap("Active road disruptions and flood-risk gauges", [
        {"name": "Disruptions (severity)", "size": 6, "color_field": "severity", "thresholds": TFL_SEVERITY,
         "query": f"SELECT station_id, lat, lon, value AS severity FROM ({TFL_LATEST_6H}) l"},
        {"name": "Gauges at watch or above", "size": 10, "color": "blue",
         "query": "SELECT station_id, lat, lon, risk_score FROM analytics.mart_flood_risk WHERE risk_level IN ('watch', 'elevated', 'high')"},
    ], 0, 4, 14, 12, lat=51.5, lon=-0.1, zoom=9.2,
        description="Dots: TfL disruptions, green to red by severity. Blue: river gauges the flood index puts at watch or above.")
    d.barchart("Disruptions by severity now",
               f"SELECT 'severity ' || value::int AS severity, count(*) AS disruptions FROM ({TFL_LATEST_6H}) l GROUP BY 1 ORDER BY 1",
               14, 4, 10, 6, x_field="severity")
    d.table("Gauges with disrupted roads within 3 km",
            "SELECT station_id, risk_level, roads_disrupted AS roads, severe_roads AS severe, round(river_level_relative, 2) AS level_rel "
            "FROM analytics.mart_flood_risk WHERE roads_disrupted > 0 ORDER BY severe_roads DESC, roads_disrupted DESC LIMIT 12",
            14, 10, 10, 6, overrides=[colour_cells("risk_level", RISK_COLOURS)],
            description="Where road disruption and river level coincide. Coincidence is not cause: most disruptions are works and events.")

    d.timeseries("Disruption updates per hour, by severity",
                 "SELECT time_bucket('1 hour', event_time) AS time, 'severity ' || value::int AS metric, "
                 "count(DISTINCT station_id) AS value FROM observations WHERE source = 'tfl' AND $__timeFilter(event_time) "
                 "GROUP BY 1, 2 ORDER BY 1", 0, 16, 24, 8, bars=True, stacked=True, colours=TFL_SERIES,
                 description="Counts disruptions that were updated in each hour, not disruptions that were open in it: the feed gives no end time.")
    d.timeseries("London rainfall (mm per hour)",
                 "SELECT bucket AS time, 'rain' AS metric, avg_value AS value FROM obs_hourly WHERE station_id = 'london' "
                 "AND metric = 'precipitation' AND $__timeFilter(bucket) ORDER BY 1", 0, 24, 12, 7, bars=True, decimals=1)
    d.timeseries("London wind speed (m/s)",
                 "SELECT bucket AS time, 'wind' AS metric, avg_value AS value FROM obs_hourly WHERE station_id = 'london' "
                 "AND metric = 'wind_speed' AND $__timeFilter(bucket) ORDER BY 1", 12, 24, 12, 7, decimals=1)
    d.text("Limits of this dashboard", (
        "- **London only.** The only open, keyless road feed integrated is TfL's road disruptions. Other cities have no traffic data here.\n"
        "- **Severity only.** The canonical record holds a 1-4 severity and a position. It does not hold the category (works, "
        "accident, event) or the street, so the dashboard cannot say what kind of disruption it is.\n"
        "- **Disruptions, not flow.** There is no speed or congestion measurement; free feeds for that do not exist at this scale.\n"
        "- **No end time.** A disruption is treated as active while it keeps being updated (6-hour window)."), 0, 31, 24, 5)
    return d


# --------------------------------------------------------------------------------------------- disasters
DISASTER_RULES = ["earthquake_major", "disaster_alert", "wildfire_large", "storm_severe"]


def disasters() -> Dashboard:
    d = Dashboard("gip-disasters", "GIP - Natural disasters", tags=["disasters", "use-case"])
    d.stat("Earthquakes M5+, 7 days", "SELECT count(*) FROM observations WHERE metric = 'quake_magnitude' AND value >= 5 "
           "AND event_time > now() - interval '7 days'", 0, 0, thresholds=steps(("green", None), ("yellow", 1)))
    d.stat("Largest quake, 30 days (Mw)", "SELECT max(value) FROM observations WHERE metric = 'quake_magnitude' "
           "AND event_time > now() - interval '30 days'", 4, 0, decimals=1,
           thresholds=steps(("green", None), ("yellow", 6), ("orange", 7), ("red", 8)))
    d.stat("GDACS Orange or Red events, 7 days", f"SELECT count(*) FROM ({GDACS_LATEST_7D}) l WHERE value >= 2", 8, 0,
           thresholds=steps(("green", None), ("orange", 1)), description="Latest alert level of each event, from the UN/EC GDACS feed.")
    d.stat("Wildfires reported, 7 days", "SELECT count(DISTINCT station_id) FROM observations WHERE metric = 'wildfire_area' "
           "AND event_time > now() - interval '7 days'", 12, 0, thresholds=steps(("blue", None)),
           description="From NASA EONET. Read together with the next tile: a 0 may only mean EONET stopped updating.")
    d.stat("EONET last ingested (hours ago)", "SELECT coalesce(round(extract(epoch FROM now() - max(ingest_time)) / 3600), 999) FROM observations "
           "WHERE source = 'eonet' AND event_time > now() - interval '14 days'", 16, 0, unit="h",
           thresholds=steps(("green", None), ("orange", 6), ("red", 24)),
           description="EONET stopped publishing events on 2026-11-28 while this was built (its API returned none).")
    d.stat("Critical disaster alerts, 24 h", "SELECT count(*) FROM alerts WHERE severity = 'critical' AND rule_id IN "
           "('earthquake_major', 'disaster_alert', 'wildfire_large', 'storm_severe') AND event_time > now() - interval '24 hours'",
           20, 0, thresholds=steps(("green", None), ("red", 1)))

    d.geomap("Earthquakes, GDACS Orange/Red events and wildfires, last 7 days", [
        {"name": "Earthquakes M4.5+ (size = magnitude)", "size_field": "magnitude", "size": (4, 16), "color": "orange",
         "query": "SELECT lat, lon, value AS magnitude FROM observations WHERE metric = 'quake_magnitude' AND value >= 4.5 "
                  "AND event_time > now() - interval '7 days'"},
        {"name": "GDACS Orange/Red events", "size": 9, "color_field": "alert_level", "thresholds": ALERT_LEVEL,
         "query": f"SELECT station_id, lat, lon, value AS alert_level FROM ({GDACS_LATEST_7D}) l WHERE value >= 2"},
        {"name": "Wildfires (EONET)", "size": 5, "color": "dark-red",
         "query": "SELECT DISTINCT ON (station_id) station_id, lat, lon FROM observations WHERE metric = 'wildfire_area' "
                  "AND event_time > now() - interval '7 days' ORDER BY station_id, event_time DESC"},
    ], 0, 4, 14, 12, lat=15, lon=20, zoom=1.6)
    d.table("GDACS Orange and Red events, 7 days",
            f"SELECT {GDACS_TYPE} AS type, CASE value WHEN 3 THEN 'Red' ELSE 'Orange' END AS level, station_id AS event, "
            f"to_char(event_time, 'MM-DD HH24:MI') AS updated FROM ({GDACS_LATEST_7D}) l WHERE value >= 2 "
            f"ORDER BY value DESC, event_time DESC LIMIT 30", 14, 4, 10, 12,
            overrides=[colour_cells("level", {"Red": "red", "Orange": "orange"})])

    d.timeseries("Earthquakes per day, by magnitude",
                 "SELECT date_trunc('day', event_time) AS time, CASE WHEN value >= 7 THEN 'M7+' WHEN value >= 6 THEN 'M6-6.9' "
                 "WHEN value >= 5 THEN 'M5-5.9' ELSE 'M4.5-4.9' END AS metric, count(*) AS value FROM observations "
                 "WHERE metric = 'quake_magnitude' AND value >= 4.5 AND $__timeFilter(event_time) GROUP BY 1, 2 ORDER BY 1",
                 0, 16, 12, 8, bars=True, stacked=True)
    d.barchart("GDACS events by type, 30 days",
               f"SELECT {GDACS_TYPE} AS type, count(*) AS events FROM ({GDACS_LATEST_30D}) l "
               f"GROUP BY 1 ORDER BY 2 DESC", 12, 16, 12, 8, x_field="type")
    d.table("Largest earthquakes, 30 days",
            "SELECT to_char(m.event_time, 'MM-DD HH24:MI') AS quake_time, m.value AS magnitude, round(dp.value::numeric) AS depth_km, "
            "round(m.lat::numeric, 1) AS lat, round(m.lon::numeric, 1) AS lon FROM observations m "
            "LEFT JOIN observations dp ON dp.station_id = m.station_id AND dp.metric = 'quake_depth' AND dp.event_time = m.event_time "
            "WHERE m.metric = 'quake_magnitude' AND m.event_time > now() - interval '30 days' "
            "ORDER BY m.value DESC LIMIT 15", 0, 24, 12, 8)
    alerts_table(d, "Disaster alerts in range", DISASTER_RULES, 12, 24, 12, 8)
    d.table("Source freshness (hazard sources)", FRESHNESS.format(where="WHERE k.source IN ('usgs', 'gdacs', 'eonet') "),
            0, 32, 12, 6, overrides=[colour_cells("status", STATUS_COLOURS)],
            description="Based on when the connector last stored a record. stale = no new record for 24 hours.")
    d.text("Limits of this dashboard", (
        "- **EONET has stalled** (see its freshness row). Wildfire and storm counts from it are frozen; GDACS covers part of the same ground.\n"
        "- **GDACS is flaky**: it answers HTTP 204 when it has no events, which the connector treats as 'none', not an error.\n"
        "- **USGS** is fed at M2.5+ and shown here at M4.5+; small quakes are in the database but not on the map.\n"
        "- Alert levels are the issuer's (GDACS Green, Orange, Red); this platform adds no assessment of its own."), 12, 32, 12, 6)
    return d


# --------------------------------------------------------------------------------------------- infrastructure
def infrastructure() -> Dashboard:
    d = Dashboard("gip-infrastructure", "GIP - Urban infrastructure and exposure", tags=["infrastructure", "use-case"])
    d.stat("Cities exposed to 2+ hazard kinds", f"SELECT count(*) FROM {MART} WHERE hazard_kinds_present >= 2", 0, 0,
           thresholds=steps(("green", None), ("orange", 1)),
           description="Hazard kinds: unhealthy air, earthquake M5+, GDACS Orange/Red, wildfire, flood warning, road disruption.")
    d.stat("Cities with unhealthy air", f"SELECT count(*) FROM {MART} WHERE aqi >= 151", 4, 0, thresholds=steps(("green", None), ("red", 1)))
    d.stat("Road disruptions near London", f"SELECT coalesce(max(road_disruptions_nearby), 0) FROM {MART} WHERE city = 'london'", 8, 0,
           description="TfL disruptions within 5 km of the London grid point.")
    d.stat("Gauges at watch or above", "SELECT count(*) FROM analytics.mart_flood_risk WHERE risk_level IN ('watch', 'elevated', 'high')",
           12, 0, thresholds=steps(("green", None), ("yellow", 1)))
    d.stat("Stations monitored", "SELECT count(*) FROM analytics.dim_station", 16, 0, thresholds=steps(("blue", None)),
           description="River and tide gauges, city grid cells and flood warning areas that reported in the last 3 days.")
    d.stat("Sources live", "SELECT count(*) FROM (SELECT source FROM observations WHERE event_time > now() - interval '14 days' "
           "GROUP BY source HAVING now() - max(ingest_time) < interval '3 hours') s", 20, 0,
           thresholds=steps(("red", None), ("orange", 7), ("green", 8)),
           description="Sources whose last record was stored under 3 hours ago, out of 8.")

    d.geomap("Cities by number of hazard kinds nearby", [
        {"name": "Hazard kinds present", "size": 11, "color_field": "kinds", "thresholds": steps(("green", None), ("yellow", 1), ("orange", 2), ("red", 3)),
         "query": f"SELECT city, lat, lon, hazard_kinds_present AS kinds FROM {MART}"},
        {"name": "GDACS Orange/Red events", "size": 7, "color": "purple",
         "query": f"SELECT station_id, lat, lon FROM ({GDACS_LATEST_7D}) l WHERE value >= 2"},
    ], 0, 4, 10, 12, lat=25, lon=20, zoom=1.4,
        description="Counts hazards near a city by distance. It does not say the city is harmed.")
    d.table("Exposure per city",
            f"SELECT city, round(aqi) AS aqi, quakes_nearby AS quakes, max_quake_magnitude AS max_mag, disaster_alerts_nearby AS gdacs, "
            f"wildfires_nearby AS fires, flood_warnings_nearby AS flood_warn, road_disruptions_nearby AS roads, "
            f"hazard_kinds_present AS kinds FROM {MART} ORDER BY hazard_kinds_present DESC, aqi DESC NULLS LAST",
            10, 4, 14, 12, overrides=[colour_scale("aqi", EPA), colour_scale("kinds", steps(("green", None), ("yellow", 1), ("orange", 2), ("red", 3)))],
            description="Radii: quakes 300 km, GDACS 500 km, wildfires 100 km, flood warnings 50 km, roads 5 km (dbt vars).")

    d.barchart("Cities with each hazard nearby",
               f"SELECT 'Unhealthy air' AS hazard, count(*) FILTER (WHERE aqi >= 151) AS cities FROM {MART} "
               f"UNION ALL SELECT 'Earthquake M5+', count(*) FILTER (WHERE quakes_nearby > 0) FROM {MART} "
               f"UNION ALL SELECT 'GDACS alert', count(*) FILTER (WHERE disaster_alerts_nearby > 0) FROM {MART} "
               f"UNION ALL SELECT 'Wildfire', count(*) FILTER (WHERE wildfires_nearby > 0) FROM {MART} "
               f"UNION ALL SELECT 'Flood warning', count(*) FILTER (WHERE flood_warnings_nearby > 0) FROM {MART} "
               f"UNION ALL SELECT 'Road disruption', count(*) FILTER (WHERE road_disruptions_nearby > 0) FROM {MART}",
               0, 16, 8, 8, x_field="hazard", color="orange")
    d.barchart("Stations by kind", "SELECT kind, count(*) AS stations FROM analytics.dim_station GROUP BY 1 ORDER BY 2 DESC",
               8, 16, 8, 8, x_field="kind")
    d.barchart("Flood-risk gauges by level",
               "SELECT risk_level, count(*) AS gauges FROM analytics.mart_flood_risk GROUP BY 1 ORDER BY min(risk_score)",
               16, 16, 8, 8, x_field="risk_level", color="green")
    d.table("Source freshness (all sources)", FRESHNESS.format(where=""), 0, 24, 14, 9,
            overrides=[colour_cells("status", STATUS_COLOURS)],
            description="Based on when the connector last stored a record. live < 3 h, lagging < 24 h, stale otherwise.")
    d.barchart("Records stored by source, last 24 h",
               "SELECT source, count(*) AS records FROM observations WHERE event_time > now() - interval '24 hours' "
               "GROUP BY 1 ORDER BY 2 DESC", 14, 24, 10, 9, x_field="source")
    d.text("What 'urban infrastructure' means here", (
        "No open, keyless feed exists for power grids, water networks or buildings, so this platform does not claim to monitor them. "
        "What it observes about the urban system is: the **road network** (TfL disruptions, London), the **rivers and tide gauges** "
        "that flood it, and the **air** over each city. This dashboard puts those next to every other hazard within reach of each of "
        "30 cities, and shows which data sources are alive, so a zero is not mistaken for 'all clear'.\n\n" + GAP_NOTE), 0, 33, 24, 5)
    return d


BUILDERS = [flood, air, traffic, disasters, infrastructure]


def render(dash: dict) -> str:
    return json.dumps(dash, indent=2, ensure_ascii=False) + "\n"


def main() -> int:
    built = [b().build() for b in BUILDERS]
    problems = validate(built)
    for p in problems:
        print("PROBLEM:", p)
    if "--check" in sys.argv:
        stale = [d["uid"] for d in built if not (OUT / f"{d['uid']}.json").exists()
                 or (OUT / f"{d['uid']}.json").read_text(encoding="utf-8") != render(d)]
        for uid in stale:
            print(f"OUT OF DATE: grafana/dashboards/{uid}.json (run python scripts/build_dashboards.py)")
        return 1 if problems or stale else 0
    for d in built:
        (OUT / f"{d['uid']}.json").write_text(render(d), encoding="utf-8", newline="\n")
        print(f"wrote {d['uid']}.json: {len(d['panels'])} panels")
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main())
