"""Global disaster feeds, no API key.

  * GDACS (UN / European Commission): alert levels for earthquakes, tropical cyclones, floods,
    volcanoes, droughts and wildfires. Slow and sometimes answers HTTP 400 or times out, so every
    event type is fetched on its own and a failing type does not lose the others.
  * NASA EONET: natural events tracked from satellites and agencies (wildfires, storms, floods,
    volcanoes, sea ice). Each event carries a time series of geometries.

Records keep each source's field names, units and time formats; the streaming layer normalizes them.
"""
from __future__ import annotations

import datetime as dt
import logging
from typing import Any, Iterator

from .common import Http
from .sources import Record, parse_ts_ms

log = logging.getLogger("gip")

GDACS_SEARCH = "https://www.gdacs.org/gdacsapi/api/events/geteventlist/SEARCH"
GDACS_TYPES = ("EQ", "TC", "FL", "VO", "DR", "WF")
GDACS_PAGE_SIZE = 100  # the API returns at most 100 events per page
GDACS_RETRIES = 2
GDACS_TIMEOUT_S = 45.0
GDACS_HISTORY_RETRIES = 6
GDACS_HISTORY_TIMEOUT_S = 120.0

EONET = "https://eonet.gsfc.nasa.gov/api/v3/events"
DAY_MS = 86_400_000


# --------------------------------------------------------------------------- geometry
def _vertices(coords: Any) -> list[tuple[float, float]]:
    """All (lon, lat) pairs of a GeoJSON coordinate tree, whatever its nesting."""
    if isinstance(coords, (list, tuple)) and len(coords) >= 2 and all(isinstance(c, (int, float)) for c in coords[:2]):
        return [(float(coords[0]), float(coords[1]))]
    out: list[tuple[float, float]] = []
    for part in coords or []:
        out.extend(_vertices(part))
    return out


def centroid(geometry: dict | None) -> tuple[float | None, float | None]:
    """(lat, lon) of a Point, or the mean of the distinct vertices of a line or polygon.
    The vertex mean is an approximation of the true centroid, good enough to place an event."""
    try:
        pts = list(dict.fromkeys(_vertices((geometry or {}).get("coordinates"))))
    except (TypeError, ValueError):
        return None, None
    if not pts:
        return None, None
    lon = sum(p[0] for p in pts) / len(pts)
    lat = sum(p[1] for p in pts) / len(pts)
    return lat, lon


def _iso_ms(stamp: str) -> int:
    return parse_ts_ms(stamp.rstrip("Z"))


# --------------------------------------------------------------------------- GDACS
def _gdacs_record(feature: dict) -> Record:
    p = feature["properties"]
    sev = p.get("severitydata") or {}
    lat, lon = centroid(feature.get("geometry"))
    rec = {
        "_source": "gdacs",
        "eventtype": p.get("eventtype"),
        "eventid": p.get("eventid"),
        "episodeid": p.get("episodeid"),
        "name": p.get("name"),
        "alertlevel": p.get("alertlevel"),
        "alertscore": p.get("alertscore"),
        "iscurrent": p.get("iscurrent"),  # the string "true" / "false", as GDACS sends it
        "country": p.get("country"),
        "iso3": p.get("iso3"),
        "fromdate": p.get("fromdate"),
        "todate": p.get("todate"),
        "datemodified": p.get("datemodified"),
        "severity": sev.get("severity"),
        "severitytext": sev.get("severitytext"),
        "severityunit": sev.get("severityunit"),
        "lat": lat,
        "lon": lon,
    }
    modified = p.get("datemodified")
    return f"{p.get('eventtype')}:{p.get('eventid')}", rec, (parse_ts_ms(modified) if modified else None)


def _gdacs_features(http: Http, etype: str, start: dt.date, end: dt.date, max_pages: int,
                    retries: int = GDACS_RETRIES, timeout: float = GDACS_TIMEOUT_S) -> Iterator[dict]:
    for page in range(1, max_pages + 1):
        url = (f"{GDACS_SEARCH}?eventlist={etype}&fromdate={start}&todate={end}"
               f"&alertlevel=Green;Orange;Red&pagenumber={page}")
        # GDACS answers HTTP 204 with an empty body (not an empty list) when no event matches.
        # That is "nothing happened", not a failure, so it must not be retried or reported.
        payload = http.get_json(url, retries=retries, timeout=timeout)
        features = (payload or {}).get("features", [])
        yield from features
        if len(features) < GDACS_PAGE_SIZE:
            return
    log.warning("gdacs: %s reached the %d-page limit; older events in the window were skipped", etype, max_pages)


def gdacs_live(http: Http, today: dt.date | None = None, days: int = 3, max_pages: int = 3) -> Iterator[Record]:
    """Events updated in the last few days. A failing event type is logged and skipped; only if
    EVERY type fails is the poll reported as failed (so it is retried sooner)."""
    end = today or dt.date.today()
    failures = 0
    for etype in GDACS_TYPES:
        try:
            for feature in _gdacs_features(http, etype, end - dt.timedelta(days=days), end, max_pages):
                key, rec, _ = _gdacs_record(feature)
                yield key, rec, None
        except Exception as exc:  # noqa: BLE001 - GDACS is flaky; keep the other types
            failures += 1
            log.warning("gdacs: %s fetch failed (%s)", etype, exc)
    if failures == len(GDACS_TYPES):
        raise RuntimeError("gdacs: every event type failed")


def gdacs_history(http: Http, start: dt.date, end: dt.date, max_pages: int = 30,
                  failures: list[str] | None = None) -> Iterator[Record]:
    """A backfill is patient where the live poll is not: more retries and a longer timeout, because
    a gap in history is worse than a slow run.

    A type that still fails is appended to `failures` and the remaining types carry on, so one bad
    type does not throw away the others; the caller reports the gap. With no `failures` list the
    error is raised instead. Re-running is safe: every sink upserts on a deterministic key."""
    for etype in GDACS_TYPES:
        try:
            for feature in _gdacs_features(http, etype, start, end, max_pages,
                                           retries=GDACS_HISTORY_RETRIES, timeout=GDACS_HISTORY_TIMEOUT_S):
                yield _gdacs_record(feature)
        except Exception as exc:  # noqa: BLE001
            log.error("gdacs: %s history %s..%s failed (%s)", etype, start, end, exc)
            if failures is None:
                raise
            failures.append(etype)


# --------------------------------------------------------------------------- EONET
def _eonet_records(events: list[dict], since_ms: int, until_ms: int) -> Iterator[Record]:
    """One record per (event, geometry) inside the window, plus one closing record per closed event.

    `active` is 1 on every geometry (the event was alive then) and 0 on the closing record.
    EONET keeps an event's whole history, so the window also keeps a years-old iceberg track
    from being re-emitted on every poll.
    """
    for ev in events:
        category = (ev.get("categories") or [{}])[0].get("id", "unknown")
        key = f"{category}:{ev['id']}"
        base = {"_source": "nasa.eonet", "id": ev["id"], "title": ev.get("title"),
                "category": category, "closed": ev.get("closed")}
        last_lat = last_lon = None
        for geom in ev.get("geometry", []):
            ts = _iso_ms(geom["date"])
            last_lat, last_lon = centroid(geom)
            if since_ms <= ts < until_ms:
                yield key, {**base, "date": geom["date"], "geometryType": geom.get("type"),
                            "lat": last_lat, "lon": last_lon,
                            "magnitudeValue": geom.get("magnitudeValue"),
                            "magnitudeUnit": geom.get("magnitudeUnit"), "active": 1}, ts
        closed = ev.get("closed")
        if closed:
            ts = _iso_ms(closed)
            if since_ms <= ts < until_ms:
                yield key, {**base, "date": closed, "geometryType": None, "lat": last_lat, "lon": last_lon,
                            "magnitudeValue": None, "magnitudeUnit": None, "active": 0}, ts


def eonet_live(http: Http, now_ms: int, days: int = 2) -> Iterator[Record]:
    events = http.get_json(f"{EONET}?status=all&days={days}")["events"]
    for key, rec, _ in _eonet_records(events, now_ms - days * DAY_MS, now_ms + DAY_MS):
        yield key, rec, None


def eonet_history(http: Http, start: dt.date, end: dt.date) -> Iterator[Record]:
    events = http.get_json(f"{EONET}?status=all&start={start}&end={end}")["events"]
    since = _iso_ms(f"{start}T00:00:00")
    until = _iso_ms(f"{end + dt.timedelta(days=1)}T00:00:00")
    yield from _eonet_records(events, since, until)
