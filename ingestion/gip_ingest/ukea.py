"""UK Environment Agency flood-monitoring API (Open Government Licence v3.0, no API key).

Two feeds:
  * river levels   - 15-minute readings from gauges (real sensors, unlike the modelled
                     Open-Meteo river discharge)
  * flood warnings - the Agency's official warnings and alerts, with a severity level

Records keep the API's own field names. The streaming layer normalizes them.
The API only retains roughly the last 30 days of readings, which bounds backfills.
"""
from __future__ import annotations

import datetime as dt
import logging
import os
import time
from dataclasses import dataclass
from typing import Any, Iterator
from urllib.parse import quote

import yaml

from .common import Http, as_list
from .sources import Record, parse_ts_ms

log = logging.getLogger("gip")

BASE = "https://environment.data.gov.uk/flood-monitoring"
LATEST_LEVELS = f"{BASE}/data/readings?latest&parameter=level&_limit=100000"


@dataclass(frozen=True)
class Gauge:
    measure: str  # e.g. 3400TH-level-stage-i-15_min-mASD
    station_ref: str  # e.g. 3400TH
    label: str
    river: str | None
    town: str | None
    lat: float
    lon: float
    unit: str | None


def _last(url: str) -> str:
    return url.rstrip("/").rsplit("/", 1)[-1]


def _num(value: Any) -> float | None:
    """Readings are usually a number but a few gauges report a list of values."""
    if isinstance(value, list):
        value = value[0] if value else None
    try:
        return float(value) if value is not None else None
    except (TypeError, ValueError):
        return None


def load_scope(path: str | None = None) -> list[str] | None:
    """River names to ingest, or None for every gauge in England."""
    path = path or os.environ.get("GIP_UKFLOOD_CONFIG", "config/uk_flood.yaml")
    with open(path, encoding="utf-8") as fh:
        cfg = yaml.safe_load(fh)
    scope = os.environ.get("GIP_UKEA_SCOPE") or cfg.get("scope", "london")
    return None if scope == "all" else list(cfg["rivers"])


# --------------------------------------------------------------------------- gauges
def _pick_measure(station: dict, live_ids: set[str]) -> dict | None:
    """A station can publish several level measures (different datums, upstream/downstream).
    Keep ONE time series per station: a 'Stage' measure that actually has readings, preferring
    height above ordnance datum. Without this, two measures of the same station would collapse
    onto the same obs_id downstream."""
    candidates = [
        m for m in as_list(station.get("measures") or [])
        if m.get("parameter") == "level" and m.get("qualifier") == "Stage" and _last(m["@id"]) in live_ids
    ]
    candidates.sort(key=lambda m: m.get("unitName") != "mAOD")
    return candidates[0] if candidates else None


def load_gauges(http: Http, rivers: list[str] | None) -> dict[str, Gauge]:
    live_ids = {_last(i["measure"]) for i in http.get_json(LATEST_LEVELS)["items"] if i.get("measure")}
    if rivers:
        urls = [f"{BASE}/id/stations?parameter=level&riverName={quote(r)}&_limit=500" for r in rivers]
    else:
        urls = [f"{BASE}/id/stations?parameter=level&_limit=10000"]

    gauges: dict[str, Gauge] = {}
    for url in urls:
        for station in http.get_json(url).get("items", []):
            lat, lon = station.get("lat"), station.get("long")
            measure = _pick_measure(station, live_ids)
            if lat is None or lon is None or measure is None:
                continue
            mid = _last(measure["@id"])
            gauges[mid] = Gauge(
                measure=mid,
                station_ref=station["stationReference"],
                label=station.get("label", station["stationReference"]),
                river=station.get("riverName"),
                town=station.get("town"),
                lat=lat,
                lon=lon,
                unit=measure.get("unitName"),
            )
    log.info("uk-ea: %d river-level gauges in scope (%s)", len(gauges), "all England" if not rivers else f"{len(rivers)} rivers")
    return gauges


class GaugeCache:
    """Station metadata changes rarely, so reload it once a day instead of on every poll."""

    def __init__(self, http: Http, rivers: list[str] | None = None, refresh_s: float = 86400.0) -> None:
        self._http, self._refresh_s = http, refresh_s
        self.rivers = load_scope() if rivers is None else rivers
        self._gauges: dict[str, Gauge] = {}
        self._loaded_at = 0.0

    def get(self) -> dict[str, Gauge]:
        if not self._gauges or time.time() - self._loaded_at > self._refresh_s:
            self._gauges = load_gauges(self._http, self.rivers)
            self._loaded_at = time.time()
        return self._gauges


def _reading(gauge: Gauge, date_time: str, value: float | None) -> dict:
    return {
        "_source": "uk-ea.river-level",
        "station_ref": gauge.station_ref,
        "label": gauge.label,
        "river": gauge.river,
        "town": gauge.town,
        "lat": gauge.lat,
        "lon": gauge.lon,
        "dateTime": date_time,
        "value": value,
        "unit": gauge.unit,
        "measure": gauge.measure,
    }


# --------------------------------------------------------------------------- river levels
def river_levels_live(http: Http, gauges: dict[str, Gauge]) -> Iterator[Record]:
    for item in http.get_json(LATEST_LEVELS)["items"]:
        gauge = gauges.get(_last(item.get("measure", "")))
        if gauge is None:
            continue
        yield gauge.station_ref, _reading(gauge, item["dateTime"], _num(item.get("value"))), None


def river_levels_history(http: Http, gauges: dict[str, Gauge], start: dt.date, end: dt.date) -> Iterator[Record]:
    """One request per gauge. startdate/enddate are inclusive; up to ~30 days of history exist."""
    for gauge in gauges.values():
        url = f"{BASE}/id/measures/{gauge.measure}/readings?startdate={start}&enddate={end}&_limit=10000"
        for item in http.get_json(url).get("items", []):
            ts = parse_ts_ms(item["dateTime"].rstrip("Z"))
            yield gauge.station_ref, _reading(gauge, item["dateTime"], _num(item.get("value"))), ts


# --------------------------------------------------------------------------- flood warnings
def _area_centre(http: Http, area_id: str) -> tuple[float | None, float | None]:
    try:
        items = http.get_json(f"{BASE}/id/floodAreas/{area_id}")["items"]
        item = items[0] if isinstance(items, list) else items
        return item.get("lat"), item.get("long")
    except Exception as exc:  # noqa: BLE001 - a missing centre must not drop the warning itself
        log.warning("uk-ea: no centre for flood area %s (%s)", area_id, exc)
        return None, None


def flood_warnings_live(http: Http, areas: dict[str, tuple[float | None, float | None]]) -> Iterator[Record]:
    """Current warnings. `areas` caches each flood area's centre point (one extra request per area)."""
    for item in http.get_json(f"{BASE}/id/floods").get("items", []):
        area_id = item.get("floodAreaID")
        if not area_id:
            continue
        if areas.get(area_id, (None, None))[0] is None:
            areas[area_id] = _area_centre(http, area_id)
        lat, lon = areas[area_id]
        area = item.get("floodArea") or {}
        rec = {
            "_source": "uk-ea.flood-warning",
            "floodAreaID": area_id,
            "description": item.get("description"),
            "severity": item.get("severity"),
            "severityLevel": item.get("severityLevel"),
            "riverOrSea": area.get("riverOrSea"),
            "county": area.get("county"),
            "isTidal": item.get("isTidal"),
            "timeSeverityChanged": item.get("timeSeverityChanged"),
            "timeRaised": item.get("timeRaised"),
            "lat": lat,
            "lon": lon,
        }
        yield area_id, rec, None
