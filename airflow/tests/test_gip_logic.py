"""Tests of the DAGs' decisions (no Airflow, no Docker)."""
import json
import threading
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, HTTPServer

import pytest

import gip_logic as g


# ---- backfill_command -------------------------------------------------------------------------
def test_a_valid_backfill_becomes_the_ingest_command_line():
    assert g.backfill_command("weather,air", "2024-07-27", "2024-09-26", 30) == [
        "python", "-m", "gip_ingest", "backfill", "--sources", "weather,air", "--start", "2024-07-27",
        "--end", "2024-09-26", "--cities", "30"]


@pytest.mark.parametrize("sources,start,end,cities,fragment", [
    ("", "2024-01-01", "2024-01-02", 5, "sources"),
    ("Weather", "2024-01-01", "2024-01-02", 5, "sources"),
    ("weather;rm -rf", "2024-01-01", "2024-01-02", 5, "sources"),
    ("weather,", "2024-01-01", "2024-01-02", 5, "sources"),
    ("weather", "", "2024-01-02", 5, "YYYY-MM-DD"),
    ("weather", "2024-13-01", "2024-01-02", 5, "YYYY-MM-DD"),
    ("weather", None, "2024-01-02", 5, "YYYY-MM-DD"),
    ("weather", "2024-02-01", "2024-01-02", 5, "after end"),
    ("weather", "2023-01-01", "2024-12-31", 5, "split it"),
    ("weather", "2024-01-01", "2024-01-02", 0, "cities"),
    ("weather", "2024-01-01", "2024-01-02", 61, "cities"),
    ("weather", "2024-01-01", "2024-01-02", True, "cities"),
    ("weather", "2024-01-01", "2024-01-02", "30", "cities"),
])
def test_a_backfill_that_would_be_a_mistake_is_refused_before_it_starts(sources, start, end, cities, fragment):
    with pytest.raises(ValueError, match=fragment):
        g.backfill_command(sources, start, end, cities)


def test_the_longest_allowed_window_is_accepted_and_one_day_longer_is_not():
    g.backfill_command("air", "2024-01-01", "2025-02-03", 1)          # 400 days
    with pytest.raises(ValueError):
        g.backfill_command("air", "2024-01-01", "2025-02-04", 1)      # 401


# ---- cut-off ------------------------------------------------------------------------------------
def test_cutoff_is_fifteen_minutes_before_the_interval_end_in_utc():
    end = datetime(2026, 12, 18, 13, 30, tzinfo=timezone.utc)
    assert g.ingest_cutoff(end) == datetime(2026, 12, 18, 13, 15, tzinfo=timezone.utc)
    assert g.ingest_cutoff(end.replace(tzinfo=None)) == g.ingest_cutoff(end)          # naive means UTC
    from datetime import timedelta
    plus7 = end.astimezone(timezone(timedelta(hours=7)))
    assert g.ingest_cutoff(plus7) == g.ingest_cutoff(end)                              # same instant


# ---- reading a command's result -------------------------------------------------------------------
def test_the_result_is_the_last_result_line_among_log_noise():
    lines = ["26/12/18 WARN something", 'RESULT {"total": 1}', "INFO more", 'RESULT {"total": 2, "domains": {"air": 2}}',
             "INFO trailing"]
    assert g.result_line(lines) == {"total": 2, "domains": {"air": 2}}


def test_no_result_line_is_an_error_not_an_empty_answer():
    with pytest.raises(ValueError, match="RESULT"):
        g.result_line(["WARN only noise"])


# ---- comparing the stores ---------------------------------------------------------------------------
def test_equal_counts_give_no_problems():
    assert g.compare_counts({"air": 5, "flood": 7}, {"flood": 7, "air": 5}) == []


def test_each_differing_domain_is_named_with_its_direction():
    problems = g.compare_counts({"air": 1000, "flood": 10, "hazard": 3}, {"air": 1000, "flood": 376, "weather": 4})
    assert problems == ["flood: postgres=10 lake=376 (-366, lake has more)",
                        "hazard: postgres=3 lake=0 (+3, postgres has more)",
                        "weather: postgres=0 lake=4 (-4, lake has more)"]


def test_a_domain_missing_from_one_side_counts_as_zero_rows():
    assert g.compare_counts({}, {}) == []
    assert g.compare_counts({"air": 0}, {}) == []


# ---- telling the alert sink ---------------------------------------------------------------------------
def test_the_alert_has_the_shape_of_a_grafana_webhook():
    p = g.alert_payload("lake_maintenance", "maintain", "scheduled__x", "x" * 1000)
    a = p["alerts"][0]
    assert p["status"] == a["status"] == "firing"
    assert a["labels"] == {"alertname": "airflow_lake_maintenance_failed", "severity": "critical",
                           "dag_id": "lake_maintenance", "task_id": "maintain", "run_id": "scheduled__x"}
    assert a["annotations"]["summary"] == "lake_maintenance.maintain failed"
    assert len(a["annotations"]["description"]) == 600


class _Sink(BaseHTTPRequestHandler):
    received: list = []

    def do_POST(self):  # noqa: N802
        _Sink.received.append((self.path, json.loads(self.rfile.read(int(self.headers["Content-Length"])))))
        self.send_response(200)
        self.end_headers()
        self.wfile.write(b"{}")

    def log_message(self, *args):
        pass


@pytest.fixture
def sink():
    _Sink.received = []
    server = HTTPServer(("127.0.0.1", 0), _Sink)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    yield f"http://127.0.0.1:{server.server_port}"
    server.shutdown()


def test_a_task_failure_reaches_the_alert_sink_with_its_reason(sink, monkeypatch):
    monkeypatch.setattr(g, "ALERT_SINK_URL", sink)
    ti = type("TI", (), {"dag_id": "consistency_check", "task_id": "compare", "run_id": "r1"})()
    g.on_failure({"task_instance": ti, "exception": RuntimeError("flood: postgres=10 lake=376")})
    path, body = _Sink.received[0]
    labels = body["alerts"][0]["labels"]
    assert path == "/alerts" and labels["dag_id"] == "consistency_check" and labels["task_id"] == "compare"
    assert "lake=376" in body["alerts"][0]["annotations"]["description"]


def test_an_unreachable_sink_does_not_hide_the_failure_being_reported():
    assert g.notify({"x": 1}, url="http://127.0.0.1:9", timeout=1) is False
    ti = type("TI", (), {"dag_id": "d", "task_id": "t", "run_id": "r"})()
    g.on_failure({"task_instance": ti, "exception": RuntimeError("boom")})             # must not raise
