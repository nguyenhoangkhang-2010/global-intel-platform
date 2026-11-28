"""Connectors for the real public data sources.

Every function yields ``(kafka_key, record, event_ts_ms | None)``. Records deliberately keep each
source's own field names, units and time formats: normalizing them is the streaming layer's job,
and keeping the raw shape means history can always be re-processed with new logic.

Sources (all free, no API key):
  * Open-Meteo forecast / archive   - weather            (hourly + 15-min current)
  * Open-Meteo air-quality (CAMS)   - PM2.5, PM10, NO2, O3, US AQI
  * Open-Meteo flood (GloFAS)       - river discharge
  * USGS earthquake feeds           - natural hazard events (GeoJSON)
  * Transport for London disruption - road disruptions     (nested JSON)
"""
from __future__ import annotations

import datetime as dt
from typing import Iterator

from .common import City, Http, as_list, chunks

Record = tuple[str, dict, "int | None"]

OM_FORECAST = "https://api.open-meteo.com/v1/forecast"
OM_ARCHIVE = "https://archive-api.open-meteo.com/v1/archive"
OM_AIR = "https://air-quality-api.open-meteo.com/v1/air-quality"
OM_FLOOD = "https://flood-api.open-meteo.com/v1/flood"
USGS_LIVE = "https://earthquake.usgs.gov/earthquakes/feed/v1.0/summary/{feed}.geojson"
USGS_QUERY = "https://earthquake.usgs.gov/fdsnws/event/1/query"
TFL_DISRUPTION = "https://api.tfl.gov.uk/Road/all/Disruption"

WEATHER_VARS = ["temperature_2m", "relative_humidity_2m", "precipitation", "wind_speed_10m", "surface_pressure"]
AIR_VARS = ["pm10", "pm2_5", "nitrogen_dioxide", "ozone", "us_aqi"]

CITIES_PER_REQUEST = 25


def parse_ts_ms(value: str) -> int:
    """'2026-11-27T18:15' or '2026-11-27' (UTC) -> epoch milliseconds."""
    parsed = dt.datetime.fromisoformat(value)
    return int(parsed.replace(tzinfo=dt.timezone.utc).timestamp() * 1000)


def explode_columns(block: dict, base: dict, interval_s: int) -> Iterator[tuple[dict, int]]:
    """Open-Meteo returns {time: [...], var: [...]} (columnar). Turn it into one dict per timestamp."""
    times = block["time"]
    variables = [k for k in block if k != "time"]
    for i, t in enumerate(times):
        rec = dict(base)
        rec["time"] = t
        rec["interval"] = interval_s
        for v in variables:
            rec[v] = block[v][i]
        yield rec, parse_ts_ms(t)


def _location_params(cities: list[City]) -> dict:
    return {
        "latitude": ",".join(str(c.lat) for c in cities),
        "longitude": ",".join(str(c.lon) for c in cities),
        "timezone": "GMT",
    }


def _base(source: str, city: City, loc: dict) -> dict:
    return {
        "_source": source,
        "loc_id": city.id,
        "latitude": loc["latitude"],
        "longitude": loc["longitude"],
    }


# --------------------------------------------------------------------------- live
def _current(http: Http, url: str, source: str, variables: list[str], cities: list[City]) -> Iterator[Record]:
    for chunk in chunks(cities, CITIES_PER_REQUEST):
        params = {**_location_params(chunk), "current": ",".join(variables)}
        for city, loc in zip(chunk, as_list(http.get_json(url, params))):
            rec = {**_base(source, city, loc), **loc["current"]}  # carries time + interval + variables
            yield city.id, rec, None


def weather_live(http: Http, cities: list[City]) -> Iterator[Record]:
    yield from _current(http, OM_FORECAST, "open-meteo.forecast", WEATHER_VARS, cities)


def air_live(http: Http, cities: list[City]) -> Iterator[Record]:
    yield from _current(http, OM_AIR, "open-meteo.air-quality", AIR_VARS, cities)


def flood_live(http: Http, cities: list[City]) -> Iterator[Record]:
    for chunk in chunks(cities, CITIES_PER_REQUEST):
        params = {**_location_params(chunk), "daily": "river_discharge", "past_days": 1, "forecast_days": 1}
        for city, loc in zip(chunk, as_list(http.get_json(OM_FLOOD, params))):
            for rec, _ in explode_columns(loc["daily"], _base("open-meteo.flood", city, loc), 86400):
                yield city.id, rec, None


def _quake_record(feature: dict) -> Record:
    p, (lon, lat, depth) = feature["properties"], feature["geometry"]["coordinates"][:3]
    rec = {
        "_source": "usgs.earthquake",
        "id": feature["id"],
        "mag": p.get("mag"),
        "place": p.get("place"),
        "time": p.get("time"),
        "updated": p.get("updated"),
        "status": p.get("status"),
        "tsunami": p.get("tsunami"),
        "sig": p.get("sig"),
        "depth": depth,
        "lon": lon,
        "lat": lat,
    }
    return feature["id"], rec, p.get("time")


def quake_live(http: Http, feed: str = "all_hour") -> Iterator[Record]:
    for feature in http.get_json(USGS_LIVE.format(feed=feed))["features"]:
        yield _quake_record(feature)


def _point(item: dict) -> tuple[float | None, float | None]:
    geo = item.get("geography") or {}
    coords = geo.get("coordinates")
    if isinstance(coords, list) and len(coords) >= 2:
        return coords[1], coords[0]  # GeoJSON is [lon, lat]
    return None, None


def traffic_live(http: Http) -> Iterator[Record]:
    for item in http.get_json(TFL_DISRUPTION):
        lat, lon = _point(item)
        rec = {
            "_source": "tfl.road-disruption",
            "id": item.get("id"),
            "category": item.get("category"),
            "severity": item.get("severity"),
            "status": item.get("status"),
            "location": item.get("location"),
            "lat": lat,
            "lon": lon,
            "startDateTime": item.get("startDateTime"),
            "endDateTime": item.get("endDateTime"),
            "lastModifiedTime": item.get("lastModifiedTime"),
        }
        yield str(item.get("id")), rec, None


# --------------------------------------------------------------------------- history (backfill)
def _history(
    http: Http, url: str, source: str, block_key: str, variables: list[str],
    cities: list[City], start: dt.date, end: dt.date, interval_s: int,
) -> Iterator[Record]:
    for chunk in chunks(cities, CITIES_PER_REQUEST):
        params = {**_location_params(chunk), block_key: ",".join(variables),
                  "start_date": start.isoformat(), "end_date": end.isoformat()}
        for city, loc in zip(chunk, as_list(http.get_json(url, params))):
            for rec, ts in explode_columns(loc[block_key], _base(source, city, loc), interval_s):
                yield city.id, rec, ts


def weather_history(http: Http, cities: list[City], start: dt.date, end: dt.date) -> Iterator[Record]:
    yield from _history(http, OM_ARCHIVE, "open-meteo.archive", "hourly", WEATHER_VARS, cities, start, end, 3600)


def air_history(http: Http, cities: list[City], start: dt.date, end: dt.date) -> Iterator[Record]:
    yield from _history(http, OM_AIR, "open-meteo.air-quality", "hourly", AIR_VARS, cities, start, end, 3600)


def flood_history(http: Http, cities: list[City], start: dt.date, end: dt.date) -> Iterator[Record]:
    yield from _history(http, OM_FLOOD, "open-meteo.flood", "daily", ["river_discharge"], cities, start, end, 86400)


def quake_history(http: Http, start: dt.date, end: dt.date, min_magnitude: float = 2.5) -> Iterator[Record]:
    params = {
        "format": "geojson",
        "starttime": start.isoformat(),
        "endtime": (end + dt.timedelta(days=1)).isoformat(),
        "minmagnitude": min_magnitude,
        "orderby": "time-asc",
        "limit": 20000,
    }
    for feature in http.get_json(USGS_QUERY, params)["features"]:
        yield _quake_record(feature)
