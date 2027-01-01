"""The data contracts: every connector's records satisfy them, and a record or a change that does not
is caught. No network, no Kafka, no registry."""
import json

import httpx
import pytest

from gip_ingest import common, contracts, disasters, noaa_tides, sources, ukea, usgs_water

CITY = common.City("hanoi", "Hanoi", "VN", 21.0, 105.8)
CONTRACTS = contracts.Contracts()


class FakeHttp:
    def __init__(self, payload):
        self.payload = payload

    def get_json(self, url, params=None, retries=6, timeout=None):
        return self.payload


def check(topic, records):
    records = list(records)
    assert records, "the connector produced nothing to check"
    for _, record, _ in records:
        record["_ingested_at"] = common.now_ms()
        assert CONTRACTS.violation(topic, record) is None
    return records


def test_every_raw_topic_the_clean_topic_and_the_change_topic_have_a_contract():
    assert set(contracts.load_schemas()) == set(common.TOPICS.values()) | {"clean.observations", "cdc.public.monitored_cities"}


def test_contracts_are_closed_so_that_an_unannounced_field_is_noticed():
    assert all(s["additionalProperties"] is False for s in contracts.load_schemas().values())


def test_open_meteo_records_keep_the_contract():
    loc = {"latitude": 21.0, "longitude": 105.8,
           "current": {"time": "2027-01-01T00:00", "interval": 900, **{v: 1.0 for v in sources.WEATHER_VARS}}}
    check("raw.weather", sources.weather_live(FakeHttp(loc), [CITY]))
    loc["current"] = {"time": "2027-01-01T00:00", "interval": 3600, **{v: None for v in sources.AIR_VARS}}
    check("raw.air_quality", sources.air_live(FakeHttp(loc), [CITY]))
    daily = {"latitude": 21.0, "longitude": 105.8,
             "daily": {"time": ["2027-01-01"], "river_discharge": [12.5]}}
    check("raw.flood", sources.flood_live(FakeHttp(daily), [CITY]))


def test_quake_and_traffic_records_keep_the_contract():
    feature = {"id": "us1", "properties": {"mag": 4.5, "time": 1, "updated": 2},
               "geometry": {"coordinates": [105.0, 21.0, 10]}}
    check("raw.quake", sources.quake_live(FakeHttp({"features": [feature]})))
    item = {"id": "TIMS-1", "severity": "Minimal", "geography": {"coordinates": [-0.1, 51.5]}}
    check("raw.traffic", sources.traffic_live(FakeHttp([item])))


def test_environment_agency_records_keep_the_contract():
    gauge = ukea.Gauge("A-m", "A", "Alpha", None, None, 51.0, -0.1, "mASD", 93.688, 0.0, 0.99)
    reading = {"items": [{"measure": "http://x/A-m", "dateTime": "2027-01-01T00:00:00Z", "value": 0.5}]}
    check("raw.river_level", ukea.river_levels_live(FakeHttp(reading), {"A-m": gauge}))
    warning = {"items": [{"floodAreaID": "X1", "severityLevel": 3, "isTidal": False, "floodArea": {}}]}
    check("raw.flood_warning", ukea.flood_warnings_live(FakeHttp(warning), {"X1": (51.0, -0.1)}))


def test_us_gauge_and_tide_records_keep_the_contract():
    reading = {"site_no": "01", "site_name": "River", "lat": 38.0, "lon": -77.0, "parameter_cd": "00060",
               "unit": "ft3/s", "dateTime": "2027-01-01T00:00:00.000-05:00", "value": 10.0, "qualifiers": "P"}
    check("raw.usgs_water", [usgs_water._record(reading, {})])
    payload = {"metadata": {"id": "9414290", "name": "SF", "lat": "37.8", "lon": "-122.4"},
               "data": [{"t": "2027-01-01 00:00", "v": "1.613", "q": "p"}]}
    check("raw.tide_level", noaa_tides._records("9414290", payload, 1.78))


def test_disaster_records_keep_the_contract():
    feature = {"geometry": {"type": "Point", "coordinates": [105.0, 21.0]},
               "properties": {"eventtype": "TC", "eventid": 1, "alertlevel": "Orange", "iscurrent": "true",
                              "severitydata": {"severity": 120.0}}}
    check("raw.gdacs", [disasters._gdacs_record(feature)])
    event = {"id": "EONET_1", "categories": [{"id": "wildfires"}], "closed": "2027-01-02T00:00:00Z",
             "geometry": [{"date": "2027-01-01T00:00:00Z", "type": "Point", "coordinates": [105.0, 21.0]}]}
    assert len(check("raw.eonet", disasters._eonet_records([event], 0, 2**62))) == 2


def gauge_reading(**changes):
    record = {"_source": "t", "station_ref": "A", "lat": 51.0, "lon": -0.1,
              "dateTime": "2027-01-01T00:00:00Z", "value": 1.0}
    return {**record, **changes}


@pytest.mark.parametrize("bad", [gauge_reading(lat="north"), gauge_reading(surprise=1),
                                 {k: v for k, v in gauge_reading().items() if k != "value"}])
def test_a_record_that_breaks_the_contract_is_reported(bad):
    assert CONTRACTS.violation("raw.river_level", bad)


def test_a_topic_without_a_contract_is_not_checked():
    assert CONTRACTS.violation("replay.try1", {"anything": 1}) is None


def test_the_producer_sends_a_broken_record_to_the_dead_letter_topic(monkeypatch):
    sent = []

    class FakeProducer:
        def __init__(self, conf):
            pass

        def produce(self, topic, key, value, timestamp, on_delivery):
            sent.append((topic, json.loads(value)))

        def poll(self, timeout):
            return 0

    monkeypatch.setattr(common, "Producer", FakeProducer)
    out = common.KafkaOut("nowhere:9092")
    out.send("raw.river_level", "A", gauge_reading(), 5)
    out.send("raw.river_level", "A", gauge_reading(lat="north"), 5)
    assert [topic for topic, _ in sent] == ["raw.river_level", contracts.DLQ_TOPIC]
    assert sent[1][1]["topic"] == "raw.river_level" and "lat" in sent[1][1]["error"]
    assert sent[1][1]["record"]["lat"] == "north"
    assert (out.sent, out.rejected) == (2, 1)


def test_a_widened_type_is_a_problem_but_a_new_field_is_not():
    old = {"properties": {"v": {"type": ["number", "null"]}, "n": {"type": "number"}}}
    new = {"properties": {"v": {"type": ["number", "string", "null"]}, "n": {"type": "integer"},
                          "extra": {"type": "string"}}}
    assert contracts.widened_types(old, new) == ["field 'v' may now also be string"]


def registry(handler):
    return contracts.Registry(client=httpx.Client(transport=httpx.MockTransport(handler), base_url="http://r"))


def test_a_new_subject_has_nothing_to_break():
    assert registry(lambda request: httpx.Response(404)).problems("raw.x", {}) == []


def test_register_is_all_or_nothing(tmp_path):
    (tmp_path / "raw.a.json").write_text('{"properties": {}}')
    (tmp_path / "raw.b.json").write_text('{"properties": {}}')
    written = []

    def handler(request):
        if request.url.path.startswith("/compatibility/"):
            return httpx.Response(200, json={"is_compatible": "raw.a" in request.url.path})
        if request.method != "GET":
            written.append(request.url.path)
        return httpx.Response(200, json={"schema": '{"properties": {}}', "id": 1})

    reg = registry(handler)
    assert list(contracts.check_all(reg, contracts.load_schemas(tmp_path))) == ["raw.b"]
    original, contracts.Registry = contracts.Registry, lambda url: reg
    try:
        assert contracts.run("register", str(tmp_path), None, [], 0) == 1
    finally:
        contracts.Registry = original
    assert written == []
