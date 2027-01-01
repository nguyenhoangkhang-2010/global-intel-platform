"""USGS National Water Information System: real stream gauges (public domain, no API key).

Two parameters per site: discharge (00060, ft3/s) and gage height (00065, ft). Records keep the
source's units and local-time stamps; the streaming layer converts to SI and UTC.

Context fields added at ingestion: the USGS daily statistics service publishes the 10th and 90th
percentile of discharge for every calendar day (decades of record). They are attached to each
discharge reading as p10/p90 so the streaming layer can express the reading on a scale that is
comparable across rivers. USGS publishes no such statistics for gage height.
"""
from __future__ import annotations

import datetime as dt
import logging
import os
import time
from typing import Any, Callable, Iterator

import yaml

from .common import Http, chunks
from .sources import Record

log = logging.getLogger("gip")

BASE_IV = "https://waterservices.usgs.gov/nwis/iv/"
BASE_STAT = "https://waterservices.usgs.gov/nwis/stat/"
PARAMETERS = {"00060": "ft3/s", "00065": "ft"}

Reference = dict[tuple[str, int, int], tuple[float | None, float | None]]


def load_sites(path: str | None = None) -> list[str]:
    path = path or os.environ.get("GIP_USGS_CONFIG", "config/us_gauges.yaml")
    with open(path, encoding="utf-8") as fh:
        return [str(s["id"]) for s in yaml.safe_load(fh)["sites"]]


def _float(text: Any) -> float | None:
    try:
        return float(text)
    except (TypeError, ValueError):
        return None


def to_utc(date_time: str) -> dt.datetime:
    """'2026-11-28T10:15:00.000-05:00' -> aware UTC datetime."""
    return dt.datetime.fromisoformat(date_time).astimezone(dt.timezone.utc)


def parse_stats_rdb(text: str) -> Reference:
    """USGS RDB: '#' comments, a header row, a column-format row, then tab-separated data."""
    rows = [line for line in text.splitlines() if line and not line.startswith("#")]
    if len(rows) < 3:
        return {}
    header = rows[0].split("\t")
    idx = {name: header.index(name) for name in ("site_no", "month_nu", "day_nu", "p10_va", "p90_va")}
    out: Reference = {}
    for line in rows[2:]:
        cols = line.split("\t")
        try:
            key = (cols[idx["site_no"]], int(cols[idx["month_nu"]]), int(cols[idx["day_nu"]]))
        except (ValueError, IndexError):
            continue
        out[key] = (_float(cols[idx["p10_va"]]), _float(cols[idx["p90_va"]]))
    return out


STAT_SITES_PER_REQUEST = 10  # the statistics service answers HTTP 400 beyond 10 sites


def load_reference(http: Http, sites: list[str]) -> Reference:
    ref: Reference = {}
    for batch in chunks(sites, STAT_SITES_PER_REQUEST):
        url = (f"{BASE_STAT}?format=rdb&sites={','.join(batch)}"
               "&statReportType=daily&statTypeCd=all&parameterCd=00060")
        ref.update(parse_stats_rdb(http.get_text(url)))
    log.info("usgs: daily discharge percentiles for %d site-days", len(ref))
    return ref


class ReferenceCache:
    """Percentiles change only as the record grows, so reload them once a day."""

    def __init__(self, http: Http, sites: list[str], refresh_s: float = 86400.0,
                 loader: Callable[[Http, list[str]], Reference] = load_reference) -> None:
        self._http, self._sites, self._refresh_s, self._loader = http, sites, refresh_s, loader
        self._ref: Reference = {}
        self._loaded_at = 0.0

    def get(self) -> Reference:
        if not self._ref or time.time() - self._loaded_at > self._refresh_s:
            self._ref = self._loader(self._http, self._sites)
            self._loaded_at = time.time()
        return self._ref


def parse_iv(payload: dict) -> Iterator[dict]:
    """Flatten the WaterML-JSON time series into one dict per reading."""
    for series in payload["value"]["timeSeries"]:
        info = series["sourceInfo"]
        variable = series["variable"]
        code = variable["variableCode"][0]["value"]
        if code not in PARAMETERS:
            continue
        geo = info["geoLocation"]["geogLocation"]
        no_data = _float(variable.get("noDataValue"))
        for block in series["values"]:
            for item in block["value"]:
                value = _float(item.get("value"))
                if value is not None and value == no_data:  # USGS marks gaps with -999999
                    value = None
                yield {
                    "site_no": info["siteCode"][0]["value"],
                    "site_name": info["siteName"],
                    "lat": geo["latitude"],
                    "lon": geo["longitude"],
                    "parameter_cd": code,
                    "unit": PARAMETERS[code],
                    "dateTime": item["dateTime"],
                    "value": value,
                    "qualifiers": ",".join(item.get("qualifiers") or []),
                }


def _record(reading: dict, reference: Reference) -> Record:
    utc = to_utc(reading["dateTime"])
    p10 = p90 = None
    if reading["parameter_cd"] == "00060":
        local = reading["dateTime"]  # percentiles are keyed by the gauge's local calendar day
        p10, p90 = reference.get((reading["site_no"], int(local[5:7]), int(local[8:10])), (None, None))
    rec = {
        "_source": "usgs.water",
        **reading,
        "dateTimeUtc": utc.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "p10": p10,
        "p90": p90,
    }
    return reading["site_no"], rec, int(utc.timestamp() * 1000)


def water_live(http: Http, sites: list[str], reference: Reference) -> Iterator[Record]:
    url = f"{BASE_IV}?format=json&sites={','.join(sites)}&parameterCd=00060,00065&siteStatus=active"
    for reading in parse_iv(http.get_json(url)):
        key, rec, _ = _record(reading, reference)
        yield key, rec, None


def water_history(http: Http, sites: list[str], reference: Reference,
                  start: dt.date, end: dt.date) -> Iterator[Record]:
    """Instantaneous values for a date range (the service allows up to 120 days per request)."""
    url = (f"{BASE_IV}?format=json&sites={','.join(sites)}&parameterCd=00060,00065"
           f"&startDT={start}&endDT={end}&siteStatus=all")
    for reading in parse_iv(http.get_json(url)):
        yield _record(reading, reference)
