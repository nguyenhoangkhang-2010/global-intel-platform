"""Unit tests for the UK Environment Agency connector. No network."""
import datetime as dt

from gip_ingest import ukea
from gip_ingest.sources import parse_ts_ms

B = ukea.BASE


class RoutedHttp:
    """Returns the payload whose key is a substring of the requested URL."""

    def __init__(self, routes):
        self.routes, self.urls = routes, []

    def get_json(self, url, params=None, retries=6):
        self.urls.append(url)
        for needle, payload in self.routes.items():
            if needle in url:
                return payload
        raise AssertionError(f"unexpected URL {url}")


def measure(mid, unit="mAOD", qualifier="Stage"):
    return {"@id": f"{B}/id/measures/{mid}", "parameter": "level", "qualifier": qualifier, "unitName": unit}


def station(ref="3400TH", lat=51.4, long=-0.3, measures=None, river="River Thames"):
    return {"stationReference": ref, "label": "Kingston", "riverName": river, "town": "Kingston",
            "lat": lat, "long": long, "measures": measures if measures is not None else []}


def latest(*measure_ids, value=1.5):
    return {"items": [{"measure": f"{B}/id/measures/{m}", "dateTime": "2026-11-28T13:45:00Z", "value": value}
                      for m in measure_ids]}


def test_num_accepts_numbers_lists_and_junk():
    assert ukea._num(1) == 1.0
    assert ukea._num("2.5") == 2.5
    assert ukea._num([3.0, 4.0]) == 3.0
    assert ukea._num([]) is None
    assert ukea._num(None) is None
    assert ukea._num("n/a") is None


def test_pick_measure_needs_readings_and_prefers_aod():
    st = station(measures=[measure("K-mASD", "mASD"), measure("K-mAOD", "mAOD"), measure("K-down", "mASD", "Downstream")])
    assert ukea._pick_measure(st, {"K-mASD", "K-mAOD", "K-down"})["@id"].endswith("K-mAOD")
    # the mAOD measure publishes nothing: fall back to the one that does (real case: Kingston)
    assert ukea._pick_measure(st, {"K-mASD"})["@id"].endswith("K-mASD")
    assert ukea._pick_measure(st, set()) is None


def test_pick_measure_handles_a_single_measure_returned_as_object():
    st = station(measures=measure("K-only"))  # JSON-LD collapses one-element lists to an object
    assert ukea._pick_measure(st, {"K-only"})["@id"].endswith("K-only")


def test_load_gauges_keeps_one_series_per_station_and_skips_unusable_ones():
    http = RoutedHttp({
        "/data/readings?latest": latest("A-level-stage-i-15_min-mASD", "B-level-stage-i-15_min-mAOD"),
        "riverName=River%20Thames": {"items": [
            station("A", measures=[measure("A-level-stage-i-15_min-mASD", "mASD")]),
            station("B", measures=[measure("B-level-stage-i-15_min-mAOD")]),
            station("C", measures=[measure("C-level-stage-i-15_min-mAOD")]),            # no readings
            station("D", lat=None, measures=[measure("A-level-stage-i-15_min-mASD")]),   # no position
        ]},
    })
    gauges = ukea.load_gauges(http, ["River Thames"])
    assert sorted(g.station_ref for g in gauges.values()) == ["A", "B"]
    assert gauges["B-level-stage-i-15_min-mAOD"].unit == "mAOD"


def test_load_gauges_attaches_datum_and_typical_range_from_the_stage_scale():
    http = RoutedHttp({
        "/data/readings?latest": latest("A-level-stage-i-15_min-mASD"),
        "riverName=River%20Thames": {"items": [station("A", measures=[measure("A-level-stage-i-15_min-mASD", "mASD")])]},
        "/id/stations/A/stageScale": {"items": {"datum": 93.688, "typicalRangeLow": 0, "typicalRangeHigh": 0.99}},
    })
    (gauge,) = ukea.load_gauges(http, ["River Thames"]).values()
    assert (gauge.datum, gauge.typical_low, gauge.typical_high) == (93.688, 0.0, 0.99)


def test_a_missing_stage_scale_leaves_the_gauge_usable_without_reference_data():
    http = RoutedHttp({
        "/data/readings?latest": latest("A-m"),
        "riverName=River%20Thames": {"items": [station("A", measures=[measure("A-m")])]},
    })  # no stageScale route: the lookup fails and must not drop the gauge
    (gauge,) = ukea.load_gauges(http, ["River Thames"]).values()
    assert gauge.datum is None and gauge.typical_high is None


def test_reading_carries_the_reference_fields_the_flink_job_needs():
    gauge = ukea.Gauge("A-m", "A", "Alpha", None, None, 51.0, -0.1, "mASD", 93.688, 0.0, 0.99)
    rec = ukea._reading(gauge, "2026-11-28T13:45:00Z", 0.5)
    assert (rec["datum"], rec["typicalRangeLow"], rec["typicalRangeHigh"]) == (93.688, 0.0, 0.99)


def test_load_gauges_all_england_uses_one_unfiltered_request():
    http = RoutedHttp({"/data/readings?latest": latest("A-m"), "/id/stations?parameter=level&_limit=10000": {"items": [station("A", measures=[measure("A-m")])]}})
    assert list(ukea.load_gauges(http, None))
    assert not any("riverName" in u for u in http.urls)


def test_river_levels_live_emits_only_known_gauges_with_source_field_names():
    gauge = ukea.Gauge("A-m", "A", "Alpha", "River Thames", "Town", 51.0, -0.1, "mAOD")
    http = RoutedHttp({"/data/readings?latest": latest("A-m", "Z-unknown", value=[2.0, 9.0])})
    out = list(ukea.river_levels_live(http, {"A-m": gauge}))
    assert len(out) == 1
    key, rec, ts = out[0]
    assert key == "A" and ts is None
    assert rec["dateTime"] == "2026-11-28T13:45:00Z" and rec["value"] == 2.0
    assert (rec["lat"], rec["lon"], rec["unit"]) == (51.0, -0.1, "mAOD")


def test_river_levels_history_sets_event_time_and_queries_inclusive_dates():
    gauge = ukea.Gauge("A-m", "A", "Alpha", None, None, 51.0, -0.1, "mAOD")
    payload = {"items": [{"dateTime": "2026-11-20T00:00:00Z", "value": 1.0},
                         {"dateTime": "2026-11-20T00:15:00Z", "value": None}]}
    http = RoutedHttp({"/id/measures/A-m/readings": payload})
    out = list(ukea.river_levels_history(http, {"A-m": gauge}, dt.date(2026, 11, 20), dt.date(2026, 11, 21)))
    assert [r[2] for r in out] == [parse_ts_ms("2026-11-20T00:00:00"), parse_ts_ms("2026-11-20T00:15:00")]
    assert out[1][1]["value"] is None  # kept, so the DQ rules can reject it visibly
    assert "startdate=2026-11-20&enddate=2026-11-21" in http.urls[0]


def test_flood_warnings_live_adds_area_centre_and_caches_it():
    warning = {"floodAreaID": "113WABTW09", "description": "River Axe area", "severity": "Flood alert",
               "severityLevel": 3, "isTidal": False, "timeSeverityChanged": "2026-11-28T12:58:00",
               "timeRaised": "2026-11-28T12:58:08",
               "floodArea": {"riverOrSea": "River Coly", "county": "Devon"}}
    http = RoutedHttp({"/id/floods": {"items": [warning]},
                       "/id/floodAreas/113WABTW09": {"items": {"lat": 50.78, "long": -3.01}}})
    areas = {}
    first = list(ukea.flood_warnings_live(http, areas))
    key, rec, ts = first[0]
    assert key == "113WABTW09" and ts is None
    assert (rec["lat"], rec["lon"], rec["severityLevel"], rec["riverOrSea"]) == (50.78, -3.01, 3, "River Coly")

    list(ukea.flood_warnings_live(http, areas))
    assert sum("/id/floodAreas/" in u for u in http.urls) == 1  # centre fetched once, then cached


def test_flood_warning_survives_a_failing_area_lookup():
    class Boom(RoutedHttp):
        def get_json(self, url, params=None, retries=6):
            if "/id/floodAreas/" in url:
                raise RuntimeError("boom")
            return super().get_json(url, params, retries)

    http = Boom({"/id/floods": {"items": [{"floodAreaID": "X", "severityLevel": 2}]}})
    (_, rec, _), = ukea.flood_warnings_live(http, {})
    assert rec["floodAreaID"] == "X" and rec["lat"] is None  # the DQ rules will flag bad_geo
