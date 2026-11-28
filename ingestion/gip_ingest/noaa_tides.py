"""NOAA CO-OPS tide gauges: real coastal water-level sensors (public domain, no API key).

Water level is requested against MLLW (mean lower low water), so 0 is the average of the lowest
tide of each day. The station's tidal range (MHHW - MLLW, from the metadata API) is attached to
every reading so the streaming layer can express the level relative to the local tide.

Note the source's dialect: numbers arrive as JSON *strings* ("1.613"), and a gap is an empty string.
"""
from __future__ import annotations

import datetime as dt
import logging
import os
from typing import Iterator

import yaml

from .common import Http
from .sources import Record, parse_ts_ms

log = logging.getLogger("gip")

DATA = "https://api.tidesandcurrents.noaa.gov/api/prod/datagetter"
DATUMS = "https://api.tidesandcurrents.noaa.gov/mdapi/prod/webapi/stations/{station}/datums.json?units=metric"
DATUM = "MLLW"


def load_stations(path: str | None = None) -> list[str]:
    path = path or os.environ.get("GIP_TIDE_CONFIG", "config/tide_gauges.yaml")
    with open(path, encoding="utf-8") as fh:
        return [str(s["id"]) for s in yaml.safe_load(fh)["stations"]]


class TidalRanges:
    """MHHW - MLLW per station (metres). Cached for the life of the process: datums change over decades."""

    def __init__(self, http: Http) -> None:
        self._http = http
        self._ranges: dict[str, float | None] = {}

    def get(self, station: str) -> float | None:
        if station not in self._ranges:
            self._ranges[station] = self._fetch(station)
        return self._ranges[station]

    def _fetch(self, station: str) -> float | None:
        try:
            datums = {d["name"]: float(d["value"]) for d in self._http.get_json(DATUMS.format(station=station))["datums"]}
            return round(datums["MHHW"] - datums["MLLW"], 3)
        except Exception as exc:  # noqa: BLE001 - a missing range only disables the relative metric
            log.warning("noaa: no tidal range for station %s (%s)", station, exc)
            return None


def _records(station: str, payload: dict, tidal_range: float | None) -> Iterator[Record]:
    if "error" in payload:
        log.warning("noaa: station %s: %s", station, payload["error"].get("message", "error"))
        return
    meta = payload["metadata"]
    for item in payload.get("data", []):
        rec = {
            "_source": "noaa.tides",
            "station": meta["id"],
            "name": meta["name"],
            "lat": float(meta["lat"]),
            "lon": float(meta["lon"]),
            "t": item["t"],
            "v": item.get("v"),  # kept as the string NOAA sends
            "q": item.get("q"),  # p = preliminary, v = verified
            "datum": DATUM,
            "unit": "m",
            "tidal_range": tidal_range,
        }
        yield meta["id"], rec, parse_ts_ms(item["t"].replace(" ", "T"))


def tides_live(http: Http, stations: list[str], ranges: TidalRanges) -> Iterator[Record]:
    for station in stations:
        url = (f"{DATA}?product=water_level&application=gip&station={station}&date=latest"
               f"&datum={DATUM}&time_zone=gmt&units=metric&format=json")
        for key, rec, _ in _records(station, http.get_json(url), ranges.get(station)):
            yield key, rec, None


def tides_history(http: Http, stations: list[str], ranges: TidalRanges,
                  start: dt.date, end: dt.date) -> Iterator[Record]:
    """6-minute readings; the API allows at most 31 days per request, so keep --window-days <= 31."""
    for station in stations:
        url = (f"{DATA}?product=water_level&application=gip&station={station}"
               f"&begin_date={start:%Y%m%d}&end_date={end:%Y%m%d}"
               f"&datum={DATUM}&time_zone=gmt&units=metric&format=json")
        yield from _records(station, http.get_json(url), ranges.get(station))
