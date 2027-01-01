"""Every endpoint against a real database with the project's schema (it may be empty). Runs when PGHOST is
set, as the role the API uses: a renamed column, a missing grant or a wrong type fails here."""
import os

import psycopg
import pytest
from fastapi.testclient import TestClient

from gip_api.app import create_app

pytestmark = pytest.mark.skipif(not os.environ.get("PGHOST"), reason="needs a database (PGHOST)")

URLS = ["/ready", "/v1/cities", "/v1/stations", "/v1/stations?near=51.5,-0.12&radius_km=20&kind=river_gauge&source=uk-ea",
        "/v1/observations?station_id=hanoi&metric=pm2_5", "/v1/observations/hourly?station_id=hanoi&metric=pm2_5",
        "/v1/flood-risk", "/v1/flood-risk?min_level=watch&include_stale=false",
        "/v1/alerts?min_severity=warning&rule_id=x&station_id=y", "/v1/alerts?from=2026-01-01", "/v1/sources"]


@pytest.fixture(scope="module")
def http():
    with TestClient(create_app()) as client:
        yield client


@pytest.mark.parametrize("url", URLS)
def test_the_query_runs_and_the_answer_fits_the_model(http, url):
    answer = http.get(url)
    assert answer.status_code == 200, answer.text


def test_pages_neither_repeat_nor_skip(http):
    url = "/v1/alerts?from=2026-01-01&limit=7"
    whole = [i["alert_id"] for i in http.get("/v1/alerts?from=2026-01-01&limit=60").json()["items"]]
    paged, cursor = [], None
    while len(paged) < len(whole):
        body = http.get(url + (f"&cursor={cursor}" if cursor else "")).json()
        paged += [i["alert_id"] for i in body["items"]]
        cursor = body["next_cursor"]
        if not cursor:
            break
    assert paged[:len(whole)] == whole


@pytest.mark.parametrize("sql", ["DELETE FROM alerts", "CREATE TABLE t (a int)", "SELECT * FROM dq_rejects",
                                 "SET default_transaction_read_only = off; DELETE FROM alerts",
                                 "SET default_transaction_read_only = off; CREATE TABLE t (a int)"])
def test_the_role_can_read_what_is_served_and_nothing_else(sql):
    with psycopg.connect(autocommit=True) as connection, pytest.raises(psycopg.Error) as caught:
        connection.execute(sql)
    assert caught.value.sqlstate in ("25006", "42501")      # read-only transaction, insufficient privilege
