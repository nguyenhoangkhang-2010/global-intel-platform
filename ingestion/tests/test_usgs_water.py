"""Unit tests for the USGS stream-gauge connector. No network."""
import datetime as dt

from gip_ingest import usgs_water as uw

RDB = """# comment line
# another comment
agency_cd\tsite_no\tparameter_cd\tts_id\tloc_web_ds\tmonth_nu\tday_nu\tbegin_yr\tend_yr\tcount_nu\tp05_va\tp10_va\tp50_va\tp90_va\tp95_va
5s\t15s\t5s\t12n\t15s\t3n\t3n\t4n\t4n\t8n\t12s\t12s\t12s\t12s\t12s
USGS\t01646500\t00060\t68478\t\t11\t28\t1931\t2026\t96\t1860\t2480\t8890\t26600\t53200
USGS\t01646500\t00060\t68478\t\t11\t29\t1931\t2026\t96\t1900\t\t9000\t27000\t54000
"""


def iv_payload(*series):
    return {"value": {"timeSeries": list(series)}}


def series(code="00060", site="01646500", values=None, no_data="-999999.0"):
    return {
        "sourceInfo": {"siteCode": [{"value": site}], "siteName": "POTOMAC RIVER",
                       "geoLocation": {"geogLocation": {"latitude": 38.95, "longitude": -77.13}}},
        "variable": {"variableCode": [{"value": code}], "noDataValue": no_data},
        "values": [{"value": values if values is not None else
                    [{"value": "10900", "qualifiers": ["P"], "dateTime": "2026-11-28T10:15:00.000-05:00"}]}],
    }


class FakeHttp:
    def __init__(self, json_payload=None, text=""):
        self.json_payload, self.text, self.urls = json_payload, text, []

    def get_json(self, url, params=None, retries=6):
        self.urls.append(url)
        return self.json_payload

    def get_text(self, url, params=None, retries=6):
        self.urls.append(url)
        return self.text


def test_to_utc_applies_the_offset():
    assert uw.to_utc("2026-11-28T10:15:00.000-05:00") == dt.datetime(2026, 11, 28, 15, 15, tzinfo=dt.timezone.utc)
    assert uw.to_utc("2026-07-01T00:00:00.000-04:00").hour == 4  # daylight saving offset


def test_parse_stats_rdb_skips_comments_and_format_row_and_keeps_gaps():
    ref = uw.parse_stats_rdb(RDB)
    assert ref[("01646500", 11, 28)] == (2480.0, 26600.0)
    assert ref[("01646500", 11, 29)] == (None, 27000.0)  # empty p10 becomes None


def test_parse_stats_rdb_of_nothing_is_empty():
    assert uw.parse_stats_rdb("# only comments\n") == {}


def test_parse_iv_turns_the_nodata_sentinel_into_none():
    values = [{"value": "-999999.0", "qualifiers": ["P", "Ice"], "dateTime": "2026-11-28T10:00:00.000-05:00"},
              {"value": "13600", "qualifiers": ["A"], "dateTime": "2026-11-28T10:15:00.000-05:00"}]
    out = list(uw.parse_iv(iv_payload(series(values=values))))
    assert [r["value"] for r in out] == [None, 13600.0]
    assert out[0]["qualifiers"] == "P,Ice" and out[0]["unit"] == "ft3/s"
    assert (out[0]["lat"], out[0]["lon"]) == (38.95, -77.13)


def test_parse_iv_ignores_unknown_parameters():
    assert list(uw.parse_iv(iv_payload(series(code="00010")))) == []  # water temperature: not requested


def test_water_live_attaches_percentiles_to_discharge_only():
    reference = {("01646500", 11, 28): (2480.0, 26600.0)}
    http = FakeHttp(iv_payload(series("00060"), series("00065", values=[
        {"value": "4.07", "qualifiers": ["P"], "dateTime": "2026-11-28T10:15:00.000-05:00"}])))
    out = list(uw.water_live(http, ["01646500"], reference))
    (k1, discharge, ts1), (k2, level, ts2) = out
    assert k1 == k2 == "01646500" and ts1 is None and ts2 is None
    assert (discharge["p10"], discharge["p90"]) == (2480.0, 26600.0)
    assert (level["p10"], level["p90"]) == (None, None)  # USGS has no percentiles for gage height
    assert discharge["dateTimeUtc"] == "2026-11-28T15:15:00Z" and discharge["dateTime"].endswith("-05:00")
    assert discharge["_source"] == "usgs.water"
    assert "sites=01646500" in http.urls[0] and "parameterCd=00060,00065" in http.urls[0]


def test_water_history_sets_event_time_in_utc_and_queries_the_range():
    http = FakeHttp(iv_payload(series()))
    (key, rec, ts), = uw.water_history(http, ["01646500"], {}, dt.date(2026, 11, 1), dt.date(2026, 11, 28))
    assert ts == int(dt.datetime(2026, 11, 28, 15, 15, tzinfo=dt.timezone.utc).timestamp() * 1000)
    assert "startDT=2026-11-01&endDT=2026-11-28" in http.urls[0]
    assert rec["p10"] is None  # no reference for that day: the field is present but empty


def test_load_reference_splits_sites_into_batches_the_service_accepts():
    sites = [f"{i:08d}" for i in range(23)]
    http = FakeHttp(text=RDB)
    uw.load_reference(http, sites)
    assert len(http.urls) == 3  # 10 + 10 + 3: the service rejects more than 10 sites with HTTP 400
    batch_sizes = [u.split("sites=")[1].split("&")[0].count(",") + 1 for u in http.urls]
    assert batch_sizes == [10, 10, 3]


def test_reference_cache_loads_once_until_it_expires():
    calls = []
    cache = uw.ReferenceCache(FakeHttp(), ["a"], refresh_s=3600, loader=lambda h, s: calls.append(1) or {("a", 1, 1): (1.0, 2.0)})
    assert cache.get() == cache.get()
    assert len(calls) == 1
