"""Unit tests for the GDACS and NASA EONET connectors. No network."""
import datetime as dt

import pytest

from gip_ingest import disasters as d
from gip_ingest.sources import parse_ts_ms


class RoutedHttp:
    """Maps a URL substring to a payload, an exception, or a callable(url) -> payload."""

    def __init__(self, routes):
        self.routes, self.calls = routes, []

    def get_json(self, url, params=None, retries=6, timeout=None):
        self.calls.append({"url": url, "retries": retries, "timeout": timeout})
        for needle, payload in self.routes.items():
            if needle in url:
                if isinstance(payload, Exception):
                    raise payload
                return payload(url) if callable(payload) else payload
        raise AssertionError(f"unexpected URL {url}")


def feature(etype="EQ", eid=1, alert="Green", sev=5.01, unit="M", modified="2026-11-28T18:04:15", coords=(-118.46, 33.85)):
    return {"type": "Feature", "geometry": {"type": "Point", "coordinates": list(coords)},
            "properties": {"eventtype": etype, "eventid": eid, "episodeid": 7, "name": f"{etype} {eid}",
                           "alertlevel": alert, "alertscore": 1, "iscurrent": "true", "country": "Chile", "iso3": "CHL",
                           "fromdate": "2026-11-28T17:30:29", "todate": "2026-11-28T17:30:29", "datemodified": modified,
                           "severitydata": {"severity": sev, "severitytext": "x", "severityunit": unit}}}


# ------------------------------------------------------------------ geometry
def test_centroid_of_a_point_is_lat_lon_not_lon_lat():
    assert d.centroid({"type": "Point", "coordinates": [-79.79, 38.31]}) == (38.31, -79.79)


def test_centroid_of_a_polygon_is_the_mean_of_its_distinct_vertices():
    square = {"type": "Polygon", "coordinates": [[[0, 0], [2, 0], [2, 2], [0, 2], [0, 0]]]}  # ring closes on its start
    assert d.centroid(square) == (1.0, 1.0)


def test_centroid_tolerates_missing_or_empty_geometry():
    assert d.centroid(None) == (None, None)
    assert d.centroid({"type": "Point"}) == (None, None)
    assert d.centroid({"type": "Polygon", "coordinates": []}) == (None, None)


# ------------------------------------------------------------------ GDACS
def test_gdacs_record_keeps_the_sources_fields_and_uses_modified_time_as_the_timestamp():
    key, rec, ts = d._gdacs_record(feature("TC", 1001352, "Orange", 63.3, "km/h"))
    assert key == "TC:1001352" and rec["alertlevel"] == "Orange" and rec["iscurrent"] == "true"
    assert (rec["severity"], rec["severityunit"]) == (63.3, "km/h")
    assert (rec["lat"], rec["lon"]) == (33.85, -118.46)
    assert ts == parse_ts_ms("2026-11-28T18:04:15")


def test_gdacs_pagination_stops_at_the_first_short_page():
    page = lambda n: {"features": [feature(eid=i) for i in range(n)]}  # noqa: E731
    http = RoutedHttp({"pagenumber=1": page(100), "pagenumber=2": page(100), "pagenumber=3": page(7)})
    got = list(d._gdacs_features(http, "EQ", dt.date(2026, 11, 1), dt.date(2026, 11, 28), max_pages=10))
    assert len(got) == 207
    assert len(http.calls) == 3


def test_gdacs_pagination_respects_the_page_limit():
    http = RoutedHttp({"pagenumber=": {"features": [feature() for _ in range(100)]}})
    assert len(list(d._gdacs_features(http, "EQ", dt.date(2026, 11, 1), dt.date(2026, 11, 28), max_pages=2))) == 200


def test_gdacs_requests_use_short_timeouts_and_few_retries():
    http = RoutedHttp({"pagenumber=": {"features": []}})
    list(d._gdacs_features(http, "EQ", dt.date(2026, 11, 1), dt.date(2026, 11, 28), max_pages=1))
    assert http.calls[0]["retries"] == d.GDACS_RETRIES and http.calls[0]["timeout"] == d.GDACS_TIMEOUT_S


def test_gdacs_no_content_response_means_no_events_not_an_error():
    # real behaviour: HTTP 204 and an empty body when no event matches (Http.get_json returns None)
    http = RoutedHttp({"/SEARCH": None})
    assert list(d._gdacs_features(http, "VO", dt.date(2026, 11, 20), dt.date(2026, 11, 21), max_pages=3)) == []
    assert len(http.calls) == 1  # and it is not retried
    assert list(d.gdacs_live(http, today=dt.date(2026, 11, 28))) == []  # nor does it fail the poll
    failures: list[str] = []
    assert list(d.gdacs_history(http, dt.date(2026, 11, 1), dt.date(2026, 11, 28), failures=failures)) == []
    assert failures == []


def test_gdacs_live_survives_one_failing_event_type():
    def by_type(url):
        if "eventlist=FL" in url:
            raise RuntimeError("HTTP 400")
        return {"features": [feature("EQ" if "eventlist=EQ" in url else "TC", 5)]}

    http = RoutedHttp({"/SEARCH": by_type})
    out = list(d.gdacs_live(http, today=dt.date(2026, 11, 28)))
    assert {k.split(":")[0] for k, _, _ in out} >= {"EQ", "TC"}  # the other types still arrive
    assert all(ts is None for _, _, ts in out)


def test_gdacs_live_reports_failure_only_when_every_type_fails():
    http = RoutedHttp({"/SEARCH": RuntimeError("down")})
    with pytest.raises(RuntimeError, match="every event type failed"):
        list(d.gdacs_live(http, today=dt.date(2026, 11, 28)))


def test_gdacs_live_asks_for_the_last_few_days():
    http = RoutedHttp({"/SEARCH": {"features": []}})
    list(d.gdacs_live(http, today=dt.date(2026, 11, 28), days=3))
    assert "fromdate=2026-11-25&todate=2026-11-28" in http.calls[0]["url"]


def test_gdacs_history_is_more_patient_than_the_live_poll():
    http = RoutedHttp({"/SEARCH": {"features": []}})
    list(d.gdacs_history(http, dt.date(2026, 11, 1), dt.date(2026, 11, 28)))
    assert {c["retries"] for c in http.calls} == {d.GDACS_HISTORY_RETRIES}
    assert {c["timeout"] for c in http.calls} == {d.GDACS_HISTORY_TIMEOUT_S}
    assert d.GDACS_HISTORY_RETRIES > d.GDACS_RETRIES and d.GDACS_HISTORY_TIMEOUT_S > d.GDACS_TIMEOUT_S


def test_gdacs_history_keeps_the_good_types_when_one_fails_and_reports_which():
    def by_type(url):
        if "eventlist=TC" in url:
            raise ValueError("Expecting value: line 1 column 1 (char 0)")  # an empty body, as seen live
        return {"features": [feature("EQ" if "eventlist=EQ" in url else "DR", 3)]}

    failures: list[str] = []
    out = list(d.gdacs_history(RoutedHttp({"/SEARCH": by_type}), dt.date(2026, 11, 1), dt.date(2026, 11, 28), failures=failures))
    assert failures == ["TC"]
    assert {k.split(":")[0] for k, _, _ in out} >= {"EQ", "DR"}


def test_gdacs_history_without_a_failures_list_raises():
    http = RoutedHttp({"/SEARCH": ValueError("empty body")})
    with pytest.raises(ValueError):
        list(d.gdacs_history(http, dt.date(2026, 11, 1), dt.date(2026, 11, 28)))


def test_gdacs_history_keeps_event_time_from_the_modified_stamp():
    http = RoutedHttp({"/SEARCH": lambda url: {"features": [feature(eid=9)]} if "eventlist=EQ" in url else {"features": []}})
    (key, rec, ts), = d.gdacs_history(http, dt.date(2026, 11, 1), dt.date(2026, 11, 28))
    assert key == "EQ:9" and ts == parse_ts_ms("2026-11-28T18:04:15")


# ------------------------------------------------------------------ EONET
def event(eid="EONET_1", cat="wildfires", geoms=None, closed=None):
    return {"id": eid, "title": "T", "categories": [{"id": cat}], "closed": closed,
            "geometry": geoms if geoms is not None else
            [{"date": "2026-11-21T23:15:00Z", "type": "Point", "coordinates": [-79.8, 38.3],
              "magnitudeValue": 900.0, "magnitudeUnit": "acres"}]}


NOV = (parse_ts_ms("2026-11-01T00:00:00"), parse_ts_ms("2026-12-01T00:00:00"))


def test_eonet_emits_one_record_per_geometry_with_the_sources_units():
    ev = event(geoms=[{"date": "2026-11-16T18:00:00Z", "type": "Point", "coordinates": [86.8, 11.4], "magnitudeValue": 35.0, "magnitudeUnit": "kts"},
                      {"date": "2026-11-17T00:00:00Z", "type": "Point", "coordinates": [87.1, 11.9], "magnitudeValue": 40.0, "magnitudeUnit": "kts"}],
               cat="severeStorms")
    out = list(d._eonet_records([ev], *NOV))
    assert [r[0] for r in out] == ["severeStorms:EONET_1"] * 2
    assert [r[1]["magnitudeValue"] for r in out] == [35.0, 40.0]
    assert out[0][1]["magnitudeUnit"] == "kts" and out[0][1]["active"] == 1
    assert (out[0][1]["lat"], out[0][1]["lon"]) == (11.4, 86.8)


def test_eonet_window_drops_old_geometry_of_long_running_events():
    iceberg = event("EONET_2736", "seaLakeIce", geoms=[
        {"date": "2011-08-30T00:00:00Z", "type": "Point", "coordinates": [-108.5, -75.0], "magnitudeValue": None, "magnitudeUnit": None},
        {"date": "2026-11-20T00:00:00Z", "type": "Point", "coordinates": [-108.9, -75.2], "magnitudeValue": 3000.0, "magnitudeUnit": "NM^2"}])
    out = list(d._eonet_records([iceberg], *NOV))
    assert len(out) == 1 and out[0][1]["date"] == "2026-11-20T00:00:00Z"


def test_eonet_closed_event_gets_a_closing_record_with_active_zero():
    ev = event(closed="2026-11-27T00:00:00Z")
    out = list(d._eonet_records([ev], *NOV))
    assert [r[1]["active"] for r in out] == [1, 0]
    closing = out[1][1]
    assert closing["date"] == "2026-11-27T00:00:00Z" and closing["magnitudeValue"] is None
    assert (closing["lat"], closing["lon"]) == (38.3, -79.8)  # placed where the event was last seen


def test_eonet_closure_outside_the_window_is_not_emitted():
    assert [r[1]["active"] for r in d._eonet_records([event(closed="2026-12-05T00:00:00Z")], *NOV)] == [1]


def test_eonet_polygon_geometry_is_placed_at_its_centroid_and_has_no_magnitude():
    flood = event("EONET_26631", "floods", geoms=[{"date": "2026-11-21T20:00:00Z", "type": "Polygon",
                                                   "coordinates": [[[0, 0], [2, 0], [2, 2], [0, 2], [0, 0]]],
                                                   "magnitudeValue": None, "magnitudeUnit": None}])
    (key, rec, _), = d._eonet_records([flood], *NOV)
    assert (rec["lat"], rec["lon"], rec["geometryType"]) == (1.0, 1.0, "Polygon")
    assert rec["magnitudeValue"] is None


def test_eonet_live_uses_a_short_day_window_and_leaves_the_kafka_timestamp_to_ingestion_time():
    now = parse_ts_ms("2026-11-28T12:00:00")
    http = RoutedHttp({"/events": {"events": [
        event(geoms=[{"date": "2026-11-27T10:00:00Z", "type": "Point", "coordinates": [1, 2], "magnitudeValue": 5.0, "magnitudeUnit": "hectare"}]),
        event("EONET_OLD", geoms=[{"date": "2026-10-01T00:00:00Z", "type": "Point", "coordinates": [1, 2], "magnitudeValue": 5.0, "magnitudeUnit": "hectare"}]),
    ]}})
    out = list(d.eonet_live(http, now, days=2))
    assert [k for k, _, _ in out] == ["wildfires:EONET_1"] and out[0][2] is None
    assert "status=all&days=2" in http.calls[0]["url"]


def test_eonet_history_covers_whole_days_inclusive_and_sets_event_time():
    http = RoutedHttp({"/events": {"events": [
        event(geoms=[{"date": "2026-11-28T23:59:00Z", "type": "Point", "coordinates": [1, 2], "magnitudeValue": 1.0, "magnitudeUnit": "hectare"}])]}})
    (key, rec, ts), = d.eonet_history(http, dt.date(2026, 11, 1), dt.date(2026, 11, 28))
    assert ts == parse_ts_ms("2026-11-28T23:59:00")  # the last day is included in full
    assert "start=2026-11-01&end=2026-11-28" in http.calls[0]["url"]
