"""Unit tests for the connectors' pure logic. No network, no Kafka."""
from gip_ingest import sources
from gip_ingest.common import City, chunks, as_list


class FakeHttp:
    """Stands in for common.Http and returns a canned payload."""

    def __init__(self, payload):
        self.payload = payload
        self.calls = []

    def get_json(self, url, params=None, retries=6):
        self.calls.append((url, params))
        return self.payload


def test_parse_ts_ms_handles_datetime_and_date_strings():
    assert sources.parse_ts_ms("2000-01-01T00:00") == 946_684_800_000
    assert sources.parse_ts_ms("1970-01-02") == 86_400_000


def test_explode_columns_turns_columnar_arrays_into_records():
    block = {
        "time": ["2026-01-01T00:00", "2026-01-01T01:00"],
        "temperature_2m": [20.5, None],
        "precipitation": [0.0, 1.2],
    }
    out = list(sources.explode_columns(block, {"loc_id": "x"}, 3600))
    assert len(out) == 2
    first, ts = out[0]
    assert first == {
        "loc_id": "x", "time": "2026-01-01T00:00", "interval": 3600,
        "temperature_2m": 20.5, "precipitation": 0.0,
    }
    assert ts == sources.parse_ts_ms("2026-01-01T00:00")
    assert out[1][0]["temperature_2m"] is None  # nulls are kept: the DQ rules reject them later


def test_chunks_splits_without_losing_items():
    assert list(chunks([1, 2, 3, 4, 5], 2)) == [[1, 2], [3, 4], [5]]


def test_as_list_wraps_single_object():
    assert as_list({"a": 1}) == [{"a": 1}]
    assert as_list([{"a": 1}]) == [{"a": 1}]


def test_point_reads_geojson_lon_lat_order():
    item = {"geography": {"type": "Point", "coordinates": [-0.1278, 51.5074]}}
    assert sources._point(item) == (51.5074, -0.1278)  # returns (lat, lon)


def test_point_tolerates_missing_geography():
    assert sources._point({}) == (None, None)
    assert sources._point({"geography": None}) == (None, None)


def test_quake_record_flattens_a_usgs_feature():
    feature = {
        "id": "us123",
        "properties": {"mag": 4.7, "place": "somewhere", "time": 1_700_000_000_000,
                       "updated": 1_700_000_100_000, "status": "reviewed", "tsunami": 0, "sig": 340},
        "geometry": {"coordinates": [100.5, 13.7, 10.0]},
    }
    key, rec, ts = sources._quake_record(feature)
    assert key == "us123" and ts == 1_700_000_000_000
    assert (rec["lon"], rec["lat"], rec["depth"]) == (100.5, 13.7, 10.0)
    assert rec["mag"] == 4.7 and rec["_source"] == "usgs.earthquake"


def test_weather_live_keys_records_by_city_and_keeps_source_fields():
    cities = [City("a", "A", "XX", 1.0, 2.0), City("b", "B", "XX", 3.0, 4.0)]
    payload = [
        {"latitude": 1.1, "longitude": 2.1,
         "current": {"time": "2026-11-27T18:15", "interval": 900, "temperature_2m": 26.5}},
        {"latitude": 3.1, "longitude": 4.1,
         "current": {"time": "2026-11-27T18:15", "interval": 900, "temperature_2m": 10.0}},
    ]
    http = FakeHttp(payload)
    out = list(sources.weather_live(http, cities))
    assert [k for k, _, _ in out] == ["a", "b"]
    key, rec, ts = out[0]
    assert ts is None  # live records use ingestion time, not event time
    assert rec["loc_id"] == "a" and rec["latitude"] == 1.1 and rec["time"] == "2026-11-27T18:15"
    assert len(http.calls) == 1  # both cities fit in a single request


def test_traffic_live_maps_tfl_disruption_fields():
    payload = [{
        "id": "TIMS-1", "category": "Works", "severity": "Serious", "status": "Active",
        "location": "A41", "startDateTime": "2026-10-01T04:00:00Z",
        "endDateTime": "2026-11-30T23:59:00Z", "lastModifiedTime": "2026-11-27T18:09:22Z",
        "geography": {"coordinates": [-0.21921, 51.577073]},
    }]
    out = list(sources.traffic_live(FakeHttp(payload)))
    key, rec, ts = out[0]
    assert key == "TIMS-1" and ts is None
    assert (rec["lat"], rec["lon"]) == (51.577073, -0.21921)
    assert rec["severity"] == "Serious" and rec["lastModifiedTime"] == "2026-11-27T18:09:22Z"
