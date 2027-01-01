"""The API without a database: what it asks for, what it refuses and how it fails."""
from datetime import datetime, timedelta, timezone

import pytest
from fastapi.testclient import TestClient
from psycopg import errors
from psycopg_pool import PoolTimeout

from gip_api import app as a
from gip_api.db import Database, Unavailable

NOON = datetime(2027, 1, 1, 12, tzinfo=timezone.utc)


class FakeDb:
    def __init__(self, rows=(), error=None):
        self.result, self.error, self.calls = list(rows), error, []

    def open(self):
        pass

    def close(self):
        pass

    def rows(self, sql, params=None):
        self.calls.append((sql, params or {}))
        if self.error:
            raise self.error
        return self.result


def client(rows=(), error=None):
    db = FakeDb(rows, error)
    return TestClient(a.create_app(db)), db


def reading(minute, **changes):
    return {"obs_id": f"o{minute}", "source": "s", "domain": "d", "station_id": "hanoi", "metric": "pm2_5", "value": 1.0,
            "unit": None, "event_time": NOON - timedelta(minutes=minute), **changes}


READINGS = "/v1/observations?station_id=hanoi&metric=pm2_5"


def test_a_page_says_how_to_get_the_next_one():
    http, db = client([reading(0), reading(1), reading(2)])
    first = http.get(f"{READINGS}&limit=2").json()
    assert [r["obs_id"] for r in first["items"]] == ["o0", "o1"]
    assert db.calls[0][1]["limit"] == 3
    http.get(f"{READINGS}&limit=2&cursor={first['next_cursor']}")
    sql, params = db.calls[1]
    assert "(event_time, obs_id) < (%(cursor_time)s, %(cursor_key)s)" in sql
    assert (params["cursor_time"], params["cursor_key"]) == (NOON - timedelta(minutes=1), "o1")


def test_the_last_page_has_no_cursor():
    http, _ = client([reading(0), reading(1)])
    assert http.get(f"{READINGS}&limit=2").json()["next_cursor"] is None


def test_a_cursor_keeps_a_key_with_separators():
    key = "uk-ea|ea:1|river_level|20270101"
    assert a.decode_cursor(a.encode_cursor(NOON, key)) == (NOON, key)


def test_what_a_caller_sends_is_a_parameter_never_sql():
    http, db = client()
    evil = "x'; DROP TABLE observations; --"
    assert http.get("/v1/observations", params={"station_id": evil, "metric": evil}).status_code == 200
    assert http.get("/v1/alerts", params={"rule_id": evil, "station_id": evil}).status_code == 200
    assert http.get("/v1/stations", params={"source": evil}).status_code == 200
    assert all("DROP" not in sql for sql, _ in db.calls)
    assert all(evil in params.values() for _, params in db.calls)


@pytest.mark.parametrize("url", [
    "/v1/observations", "/v1/observations?station_id=hanoi", f"{READINGS}&limit=0", f"{READINGS}&limit=1001",
    f"{READINGS}&cursor=nonsense", f"{READINGS}&from=2027-01-02&to=2027-01-01", f"{READINGS}&from=yesterday",
    "/v1/observations/hourly?station_id=a&metric=b&from=2024-01-01&to=2026-01-01",
    "/v1/stations?near=here", "/v1/stations?near=91,0", "/v1/stations?near=nan,0", "/v1/stations?near=1,1&radius_km=0",
    "/v1/stations?kind=volcano", "/v1/flood-risk?min_level=terrible", "/v1/alerts?min_severity=fatal"])
def test_a_bad_request_is_refused_before_the_database_is_asked(url):
    http, db = client()
    assert http.get(url).status_code == 422
    assert db.calls == []


def test_a_time_without_an_offset_is_utc():
    http, db = client()
    http.get(f"{READINGS}&from=2027-01-01T12:00:00&to=2027-01-02T00:00:00%2B07:00")
    params = db.calls[0][1]
    assert params["first"] == NOON and params["last"] == datetime(2027, 1, 1, 17, tzinfo=timezone.utc)


def test_flood_risk_levels_go_upwards_and_a_silent_gauge_is_not_a_risk():
    http, db = client()
    http.get("/v1/flood-risk?min_level=elevated")
    http.get("/v1/flood-risk")
    assert db.calls[0][1]["levels"] == ["elevated", "high"]
    assert db.calls[1][1]["levels"] == ["normal", "watch", "elevated", "high", "no_data"]


def test_an_unknown_city_is_404():
    http, _ = client()
    assert http.get("/v1/cities/atlantis").status_code == 404


def test_without_the_database_the_api_is_alive_but_not_ready():
    http, _ = client(error=Unavailable(503, "the database is not available"))
    assert http.get("/health").status_code == 200
    answer = http.get("/ready")
    assert (answer.status_code, answer.headers["retry-after"]) == (503, "5")


@pytest.mark.parametrize("error,status", [(errors.QueryCanceled(), 504), (errors.UndefinedTable(), 503),
                                          (errors.AdminShutdown(), 503), (PoolTimeout(), 503)])
def test_database_errors_become_answers_without_details(error, status):
    class Pool:
        def connection(self):
            raise error

    with pytest.raises(Unavailable) as caught:
        Database(Pool()).rows("SELECT secret")
    assert caught.value.status == status and "secret" not in caught.value.detail


def test_metrics_are_counted_by_route_not_by_url():
    http, _ = client()
    for name in ("a", "b"):
        http.get(f"/v1/cities/{name}")
    http.get("/no/such/page")
    text = http.get("/metrics").text
    assert 'gip_api_requests_total{route="/v1/cities/{city}",status="404"} 2.0' in text
    assert 'route="unmatched",status="404"' in text
