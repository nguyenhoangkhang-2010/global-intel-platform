"""What the API returns. Each model names the relation it is read from, and the SELECT list is made of
its fields, so the documentation, the query and the response cannot disagree."""
from __future__ import annotations

from datetime import datetime
from typing import ClassVar, Generic, Literal, TypeVar

from pydantic import BaseModel, Field

Severity = Literal["info", "warning", "critical"]
RiskLevel = Literal["normal", "watch", "elevated", "high"]
StationKind = Literal["city_grid", "river_gauge", "tide_gauge", "flood_warning_area"]


class Row(BaseModel):
    relation: ClassVar[str]

    @classmethod
    def columns(cls) -> str:
        return ", ".join(name for name, f in cls.model_fields.items() if not f.exclude and name not in cls.computed())

    @classmethod
    def computed(cls) -> set[str]:
        """Fields the query itself works out."""
        return set()


class City(Row):
    """A monitored city and the hazards near it now."""
    relation: ClassVar[str] = "analytics.mart_city_exposure"
    city: str
    lat: float
    lon: float
    aqi: float | None = Field(description="US air quality index, None if the last reading is over 6 hours old")
    aqi_category: str | None
    aqi_time: datetime | None
    quakes_nearby: int = Field(description="magnitude 5 or more within 300 km, last 7 days")
    max_quake_magnitude: float | None
    disaster_alerts_nearby: int
    worst_disaster_level: float | None = Field(description="GDACS: 2 is Orange, 3 is Red")
    wildfires_nearby: int
    flood_warnings_nearby: int
    road_disruptions_nearby: int
    hazard_kinds_present: int
    computed_at: datetime


class Station(Row):
    """A fixed place that reports: a gauge, a city's grid cell or a flood warning area."""
    relation: ClassVar[str] = "analytics.dim_station"
    station_id: str
    kind: str
    source: str
    domain: str
    lat: float
    lon: float
    last_seen: datetime
    metrics: list[str]
    distance_km: float | None = Field(None, description="from the point asked for with `near`")

    @classmethod
    def computed(cls) -> set[str]:
        return {"distance_km"}


class FloodRisk(Row):
    """Current flood risk of a river gauge around London."""
    relation: ClassVar[str] = "analytics.mart_flood_risk"
    station_id: str
    lat: float
    lon: float
    risk_level: str
    risk_score: int
    drivers: str | None = Field(description="the signals that scored")
    reading_time: datetime | None
    is_stale: bool
    river_level_relative: float | None = Field(description="0 to 1 is the gauge's typical range")
    rel_change_3h: float | None
    rain_24h_mm: float | None
    rain_data_ok: bool | None
    warning_level: float | None
    roads_disrupted: int | None
    computed_at: datetime


class Observation(Row):
    relation: ClassVar[str] = "observations"
    obs_id: str
    source: str
    domain: str
    station_id: str
    metric: str
    value: float
    unit: str | None
    event_time: datetime


class Hour(Row):
    """One hour of a metric, complete also after late data."""
    relation: ClassVar[str] = "obs_hourly"
    bucket: datetime
    avg_value: float
    min_value: float
    max_value: float
    n: int


class Alert(Row):
    relation: ClassVar[str] = "alerts"
    alert_id: str
    rule_id: str
    severity: str
    domain: str
    station_id: str
    metric: str
    value: float
    threshold: float
    lat: float
    lon: float
    event_time: datetime
    detected_at: datetime
    message: str


class Source(BaseModel):
    """How fresh a public feed is."""
    source: str
    last_fetch: datetime
    last_event: datetime
    minutes_since_fetch: float
    observations_24h: int


T = TypeVar("T")


class Page(BaseModel, Generic[T]):
    items: list[T]
    next_cursor: str | None = Field(None, description="pass as `cursor` for the next page; None on the last one")
