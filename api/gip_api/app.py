"""Read-only HTTP API over the serving database.

    GET /v1/cities            hazards near each monitored city
    GET /v1/stations          gauges, grid cells and warning areas, also by distance from a point
    GET /v1/observations      readings of one station and metric, newest first
    GET /v1/observations/hourly
    GET /v1/flood-risk        current risk per river gauge around London
    GET /v1/alerts            what the streaming rules raised
    GET /v1/sources           how fresh each public feed is

Documentation with every field: /docs. Lists that can be long are paged by cursor, not by offset: a
page costs the same at any depth, and rows that arrive meanwhile neither repeat nor hide others.
"""
from __future__ import annotations

import base64
import binascii
import time
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from typing import Annotated

from fastapi import FastAPI, HTTPException, Path, Query, Request, Response
from fastapi.responses import JSONResponse
from prometheus_client import CONTENT_TYPE_LATEST, CollectorRegistry, Counter, Histogram, generate_latest

from .db import Database, Unavailable
from .models import Alert, City, FloodRisk, Hour, Observation, Page, RiskLevel, Severity, Source, Station, StationKind

MAX_PAGE = 1000
MAX_HOURS = 24 * 366
RISK_ORDER = ["normal", "watch", "elevated", "high"]
SEVERITY_RANK = {"info": 1, "warning": 2, "critical": 3}

Name = Annotated[str, Query(min_length=1, max_length=100)]
Limit = Annotated[int, Query(ge=1, le=MAX_PAGE)]
Cursor = Annotated[str | None, Query(max_length=400, description="`next_cursor` of the previous page")]
Since = Annotated[datetime | None, Query(alias="from", description="inclusive; UTC if it has no offset")]
Until = Annotated[datetime | None, Query(alias="to", description="exclusive; UTC if it has no offset")]


def utc(when: datetime | None) -> datetime | None:
    return when.replace(tzinfo=timezone.utc) if when and when.tzinfo is None else when


def window(start: datetime | None, end: datetime | None, days: int) -> tuple[datetime, datetime]:
    """The time range asked for; without a start, the `days` before its end."""
    last = utc(end) or datetime.now(timezone.utc) + timedelta(days=1)
    first = utc(start) or min(last, datetime.now(timezone.utc)) - timedelta(days=days)
    if first >= last:
        raise HTTPException(422, "`from` must be before `to`")
    return first, last


def encode_cursor(when: datetime, key: str) -> str:
    return base64.urlsafe_b64encode(f"{when.isoformat()}|{key}".encode()).decode().rstrip("=")


def decode_cursor(cursor: str) -> tuple[datetime, str]:
    try:
        when, key = base64.urlsafe_b64decode(cursor + "=" * (-len(cursor) % 4)).decode().split("|", 1)
        parsed = datetime.fromisoformat(when)
        if parsed.tzinfo is None:
            raise ValueError("no offset")
        return parsed, key
    except (ValueError, binascii.Error) as exc:
        raise HTTPException(422, "`cursor` is not one this API gave out") from exc


def point(near: str) -> tuple[float, float]:
    try:
        lat, lon = (float(part) for part in near.split(","))
    except ValueError as exc:
        raise HTTPException(422, "`near` is 'lat,lon', for example 51.5,-0.12") from exc
    if not (-90 <= lat <= 90 and -180 <= lon <= 180):
        raise HTTPException(422, "`near` is outside the globe")
    return lat, lon


def page(db: Database, model: type, key: str, where: list[str], params: dict, cursor: str | None, limit: int) -> dict:
    """Newest first by (event_time, key), one row more than asked for to know whether there is a next page."""
    if cursor:
        params["cursor_time"], params["cursor_key"] = decode_cursor(cursor)
        where = [*where, f"(event_time, {key}) < (%(cursor_time)s, %(cursor_key)s)"]
    rows = db.rows(f"SELECT {model.columns()} FROM {model.relation} WHERE {' AND '.join(where)} "
                   f"ORDER BY event_time DESC, {key} DESC LIMIT %(limit)s", {**params, "limit": limit + 1})
    items = rows[:limit]
    more = len(rows) > limit
    return {"items": items, "next_cursor": encode_cursor(items[-1]["event_time"], items[-1][key]) if more else None}


def create_app(db: Database | None = None) -> FastAPI:
    db = db or Database()
    registry = CollectorRegistry()
    requests = Counter("gip_api_requests_total", "Requests", ["route", "status"], registry=registry)
    seconds = Histogram("gip_api_request_seconds", "Time to answer", ["route"], registry=registry,
                        buckets=(.005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5))

    @asynccontextmanager
    async def lifespan(_: FastAPI):
        db.open()
        yield
        db.close()

    app = FastAPI(title="Global Real-time Intelligence Platform", version="1.0.0", description=__doc__,
                  lifespan=lifespan, redoc_url=None)

    @app.middleware("http")
    async def measure(request: Request, call_next):
        started, status = time.perf_counter(), 500
        try:
            response = await call_next(request)
            status = response.status_code
        finally:
            # The route's template, not the URL: a label per station would never stop growing.
            route = getattr(request.scope.get("route"), "path", "unmatched")
            requests.labels(route, status).inc()
            seconds.labels(route).observe(time.perf_counter() - started)
        return response

    @app.exception_handler(Unavailable)
    async def unavailable(_: Request, exc: Unavailable) -> JSONResponse:
        headers = {"Retry-After": "5"} if exc.status == 503 else {}
        return JSONResponse({"detail": exc.detail}, exc.status, headers)

    @app.get("/health", tags=["operations"])
    def health() -> dict:
        """The process answers. Says nothing about the database: see /ready."""
        return {"status": "ok"}

    @app.get("/ready", tags=["operations"])
    def ready() -> dict:
        db.rows("SELECT 1 AS ok")
        return {"status": "ok"}

    @app.get("/metrics", include_in_schema=False)
    def metrics() -> Response:
        return Response(generate_latest(registry), media_type=CONTENT_TYPE_LATEST)

    @app.get("/v1/cities", tags=["cities"])
    def cities() -> list[City]:
        """All monitored cities, most exposed first."""
        return db.rows(f"SELECT {City.columns()} FROM {City.relation} "
                       "ORDER BY hazard_kinds_present DESC, aqi DESC NULLS LAST, city")

    @app.get("/v1/cities/{city}", tags=["cities"])
    def city(city: Annotated[str, Path(max_length=100)]) -> City:
        found = db.rows(f"SELECT {City.columns()} FROM {City.relation} WHERE city = %(city)s", {"city": city})
        if not found:
            raise HTTPException(404, f"no city {city!r}")
        return found[0]

    @app.get("/v1/stations", tags=["stations"])
    def stations(kind: StationKind | None = None, source: Name | None = None,
                 near: Annotated[str | None, Query(description="'lat,lon': nearest first, with distance_km")] = None,
                 radius_km: Annotated[float, Query(gt=0, le=2000)] = 50, limit: Limit = 500) -> list[Station]:
        where, params, distance, order = ["true"], {"limit": limit}, "NULL::float", "station_id"
        if kind:
            where.append("kind = %(kind)s")
            params["kind"] = kind
        if source:
            where.append("source = %(source)s")
            params["source"] = source
        if near:
            params["lat"], params["lon"] = point(near)
            params["metres"] = radius_km * 1000
            here = "ST_SetSRID(ST_MakePoint(%(lon)s, %(lat)s), 4326)::geography"
            where.append(f"ST_DWithin(geom, {here}, %(metres)s)")
            distance, order = f"round((ST_Distance(geom, {here}) / 1000)::numeric, 2)", "distance_km, station_id"
        return db.rows(f"SELECT {Station.columns()}, {distance} AS distance_km FROM {Station.relation} "
                       f"WHERE {' AND '.join(where)} ORDER BY {order} LIMIT %(limit)s", params)

    @app.get("/v1/observations", tags=["observations"])
    def observations(station_id: Name, metric: Name, start: Since = None, end: Until = None,
                     cursor: Cursor = None, limit: Limit = 100) -> Page[Observation]:
        """Readings of one station and metric, newest first. Without `from`, the last 7 days."""
        first, last = window(start, end, 7)
        return page(db, Observation, "obs_id",
                    ["station_id = %(station)s", "metric = %(metric)s", "event_time >= %(first)s", "event_time < %(last)s"],
                    {"station": station_id, "metric": metric, "first": first, "last": last}, cursor, limit)

    @app.get("/v1/observations/hourly", tags=["observations"])
    def hourly(station_id: Name, metric: Name, start: Since = None, end: Until = None) -> list[Hour]:
        """Hourly mean, minimum and maximum, oldest first: for charts. At most a year; without `from`, 7 days.
        Weather, air quality and river metrics only."""
        first, last = window(start, end, 7)
        if last - first > timedelta(hours=MAX_HOURS):
            raise HTTPException(422, "at most a year at a time")
        return db.rows(f"SELECT {Hour.columns()} FROM {Hour.relation} WHERE station_id = %(station)s "
                       "AND metric = %(metric)s AND bucket >= %(first)s AND bucket < %(last)s ORDER BY bucket",
                       {"station": station_id, "metric": metric, "first": first, "last": last})

    @app.get("/v1/flood-risk", tags=["floods"])
    def flood_risk(min_level: RiskLevel = "normal", include_stale: bool = True) -> list[FloodRisk]:
        """Gauges around London, highest risk first. Gauges without a reading are left out by `min_level`
        above normal."""
        levels = RISK_ORDER[RISK_ORDER.index(min_level):] + (["no_data"] if min_level == "normal" else [])
        return db.rows(f"SELECT {FloodRisk.columns()} FROM {FloodRisk.relation} WHERE risk_level = ANY(%(levels)s) "
                       "AND (%(stale)s OR NOT is_stale) "
                       "ORDER BY risk_score DESC, river_level_relative DESC NULLS LAST, station_id",
                       {"levels": levels, "stale": include_stale})

    @app.get("/v1/alerts", tags=["alerts"])
    def alerts(min_severity: Severity = "info", rule_id: Name | None = None, station_id: Name | None = None,
               start: Since = None, end: Until = None, cursor: Cursor = None, limit: Limit = 100) -> Page[Alert]:
        """Alerts by the time of the event, newest first. Without `from`, the last 7 days."""
        first, last = window(start, end, 7)
        where = ["event_time >= %(first)s", "event_time < %(last)s", "severity_rank >= %(rank)s"]
        params = {"first": first, "last": last, "rank": SEVERITY_RANK[min_severity]}
        for column, value in (("rule_id", rule_id), ("station_id", station_id)):
            if value:
                where.append(f"{column} = %({column})s")
                params[column] = value
        return page(db, Alert, "alert_id", where, params, cursor, limit)

    @app.get("/v1/sources", tags=["operations"])
    def sources() -> list[Source]:
        """Feeds that delivered an event of the last 7 days. One that is missing has been silent that long."""
        return db.rows("SELECT source, max(ingest_time) AS last_fetch, max(event_time) AS last_event, "
                       "round((extract(epoch FROM now() - max(ingest_time)) / 60)::numeric, 1) AS minutes_since_fetch, "
                       "count(*) FILTER (WHERE ingest_time > now() - interval '24 hours') AS observations_24h "
                       f"FROM {Observation.relation} WHERE event_time > now() - interval '7 days' "
                       "GROUP BY source ORDER BY source")

    return app
