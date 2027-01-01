"""Unit tests for the NOAA CO-OPS tide-gauge connector. No network."""
import datetime as dt

from gip_ingest import noaa_tides as nt
from gip_ingest.sources import parse_ts_ms

PAYLOAD = {
    "metadata": {"id": "8518750", "name": "The Battery", "lat": "40.7006", "lon": "-74.0142"},
    "data": [{"t": "2026-11-28 15:24", "v": "1.613", "s": "0.023", "f": "0,0,0,0", "q": "p"},
             {"t": "2026-11-28 15:30", "v": "", "s": "", "f": "1,0,0,0", "q": "p"}],
}
DATUMS = {"datums": [{"name": "MLLW", "value": 1.002}, {"name": "MSL", "value": 1.785}, {"name": "MHHW", "value": 2.543}]}


class RoutedHttp:
    def __init__(self, routes):
        self.routes, self.urls = routes, []

    def get_json(self, url, params=None, retries=6):
        self.urls.append(url)
        for needle, payload in self.routes.items():
            if needle in url:
                if isinstance(payload, Exception):
                    raise payload
                return payload
        raise AssertionError(f"unexpected URL {url}")


def test_tidal_range_is_mhhw_minus_mllw_and_cached():
    http = RoutedHttp({"/datums.json": DATUMS})
    ranges = nt.TidalRanges(http)
    assert ranges.get("8518750") == 1.541
    ranges.get("8518750")
    assert len(http.urls) == 1


def test_tidal_range_failure_disables_only_the_relative_metric():
    ranges = nt.TidalRanges(RoutedHttp({"/datums.json": RuntimeError("boom")}))
    assert ranges.get("x") is None


def test_tides_live_keeps_the_sources_string_values_and_adds_the_tidal_range():
    http = RoutedHttp({"/datums.json": DATUMS, "datagetter": PAYLOAD})
    out = list(nt.tides_live(http, ["8518750"], nt.TidalRanges(http)))
    assert len(out) == 2
    key, rec, ts = out[0]
    assert key == "8518750" and ts is None
    assert rec["v"] == "1.613"  # still a string: the streaming layer parses it
    assert out[1][1]["v"] == ""  # a gap stays a gap, so the DQ rules can reject it
    assert (rec["lat"], rec["lon"], rec["datum"], rec["unit"], rec["tidal_range"]) == (40.7006, -74.0142, "MLLW", "m", 1.541)
    data_url = next(u for u in http.urls if "datagetter" in u)
    assert "date=latest" in data_url and "datum=MLLW" in data_url and "time_zone=gmt" in data_url


def test_tides_history_uses_compact_dates_and_event_time():
    http = RoutedHttp({"/datums.json": DATUMS, "datagetter": PAYLOAD})
    out = list(nt.tides_history(http, ["8518750"], nt.TidalRanges(http), dt.date(2026, 11, 1), dt.date(2026, 11, 28)))
    assert out[0][2] == parse_ts_ms("2026-11-28T15:24")
    assert any("begin_date=20261101&end_date=20261128" in u for u in http.urls if "datagetter" in u)


def test_a_station_error_is_skipped_not_raised():
    http = RoutedHttp({"/datums.json": DATUMS, "datagetter": {"error": {"message": "No data was found"}}})
    assert list(nt.tides_live(http, ["8761724"], nt.TidalRanges(http))) == []
