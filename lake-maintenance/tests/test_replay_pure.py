"""Tests of the replay planning and encoding that need neither Spark nor Kafka."""
import json
from datetime import datetime, timezone

import pytest

import replay

UTC = timezone.utc


def at(text):
    return replay.parse_when(text)


@pytest.mark.parametrize("text, expected", [
    ("2026-12-05", datetime(2026, 12, 5, tzinfo=UTC)),
    ("2026-12-05T10:30", datetime(2026, 12, 5, 10, 30, tzinfo=UTC)),
    ("2026-12-05 10:30:15", datetime(2026, 12, 5, 10, 30, 15, tzinfo=UTC)),
    ("2026-12-05T10:30:15Z", datetime(2026, 12, 5, 10, 30, 15, tzinfo=UTC)),
    ("2026-12-05T17:30:15+07:00", datetime(2026, 12, 5, 10, 30, 15, tzinfo=UTC)),   # converted to UTC
])
def test_parse_when_reads_utc_by_default_and_converts_offsets(text, expected):
    assert at(text) == expected


def test_names_are_checked_because_they_end_up_inside_sql():
    assert replay.validate_names(["flood", " air_quality ", ""], "domain") == ["flood", "air_quality"]
    for bad in ("x'; DROP TABLE t; --", "a b", "a)"):
        with pytest.raises(ValueError):
            replay.validate_names([bad], "domain")


@pytest.mark.parametrize("topic", ["clean.observations", "alerts", "raw.weather", "raw.anything"])
def test_live_topics_are_protected(topic):
    with pytest.raises(ValueError, match="live topic"):
        replay.check_topic(topic)
    replay.check_topic(topic, allow_live=True)   # only when asked for explicitly


def test_replay_topics_are_fine_and_names_are_validated():
    replay.check_topic("replay.try1")
    with pytest.raises(ValueError):
        replay.check_topic("replay topic")


def test_window_months_end_is_exclusive():
    months = ["2026-09", "2026-10", "2026-11", "2026-12"]
    assert replay.window_months(months, at("2026-10-15"), at("2026-12-01")) == ["2026-10", "2026-11"]
    assert replay.window_months(months, at("2026-10-15"), at("2026-12-01T00:00:01")) == ["2026-10", "2026-11", "2026-12"]
    assert replay.window_months(months, None, None) == months
    assert replay.window_months(months, at("2027-01-01"), None) == []
    assert replay.window_months(months + months, None, at("2026-10-01")) == ["2026-09"]   # duplicates collapse


def meta(*snaps, current=None):
    return {"metadata": {"current-snapshot-id": current or snaps[-1][0],
                         "snapshots": [{"snapshot-id": i, "timestamp-ms": int(t.timestamp() * 1000)} for i, t in snaps]}}


def test_resolve_snapshot_current_by_id_and_as_of():
    m = meta((1, at("2026-12-01")), (2, at("2026-12-03")), (3, at("2026-12-05")))
    assert replay.resolve_snapshot(m) == (3, at("2026-12-05"))
    assert replay.resolve_snapshot(m, snapshot_id=2) == (2, at("2026-12-03"))
    assert replay.resolve_snapshot(m, as_of=at("2026-12-04"))[0] == 2      # latest at or before
    assert replay.resolve_snapshot(m, as_of=at("2026-12-03"))[0] == 2      # inclusive
    assert replay.resolve_snapshot(m, as_of=at("2030-01-01"))[0] == 3


def test_resolve_snapshot_explains_what_expiry_removed():
    m = meta((2, at("2026-12-03")), (3, at("2026-12-05")))
    with pytest.raises(ValueError, match="no snapshot was committed at or before 2026-12-01.*oldest retained"):
        replay.resolve_snapshot(m, as_of=at("2026-12-01"))
    with pytest.raises(ValueError, match="snapshot 1 is not in the table"):
        replay.resolve_snapshot(m, snapshot_id=1)


def test_month_query_prunes_by_partition_and_orders_the_output():
    q = replay.month_query("lake.gip.observations", 42, "2026-11", ["flood", "air_quality"], ["aqi_us"],
                           at("2026-11-10"), at("2026-11-20"))
    assert "FROM lake.gip.observations VERSION AS OF 42" in q
    assert "event_month = '2026-11'" in q
    assert "domain IN ('flood', 'air_quality')" in q and "metric IN ('aqi_us')" in q
    assert "event_time >= TIMESTAMP '2026-11-10 00:00:00.000000'" in q
    assert "event_time < TIMESTAMP '2026-11-20 00:00:00.000000'" in q
    assert q.endswith("ORDER BY event_time, obs_id")
    bare = replay.month_query("t", 1, "2026-11", [], [], None, None)
    assert "domain" not in bare.split("WHERE")[1] and "event_time >=" not in bare


ROW = {"obs_id": "tfl|T1|road_disruption_severity|20261127181354", "source": "tfl", "domain": "traffic",
       "station_id": "T1", "metric": "road_disruption_severity", "value": 3.0, "unit": "ordinal",
       "event_time": datetime(2026, 11, 27, 18, 13, 54), "lat": 51.504823, "lon": -0.15332,
       "ingest_time": datetime(2026, 11, 27, 18, 31, 11, 829000)}


def test_message_matches_what_gip_normalize_writes():
    key, value = replay.to_message(ROW)
    assert key == b"T1"                                     # keyed by station, like clean.observations
    doc = json.loads(value)
    assert list(doc) == list(replay.COLUMNS)                 # same fields, same order
    assert doc["event_time"] == "2026-11-27T18:13:54.000"    # ISO-8601 that Flink's JSON format parses
    assert doc["ingest_time"] == "2026-11-27T18:31:11.829"
    assert doc["value"] == 3.0 and b" " not in value         # compact separators


def test_a_missing_ingest_time_stays_null():
    _, value = replay.to_message({**ROW, "ingest_time": None})
    assert json.loads(value)["ingest_time"] is None


class FakeClock:
    def __init__(self):
        self.now, self.slept = 100.0, []

    def clock(self):
        return self.now

    def sleep(self, seconds):
        self.slept.append(seconds)
        self.now += seconds


def test_pacer_holds_event_time_to_the_requested_speed():
    c = FakeClock()
    pacer = replay.Pacer(3600, c.clock, c.sleep)     # one hour of history per second
    t0 = datetime(2026, 11, 1)
    assert pacer.wait(t0) == 0                        # the first record sets the origin
    pacer.wait(datetime(2026, 11, 1, 1))              # +1 h of event time
    pacer.wait(datetime(2026, 11, 1, 3))              # +2 h more
    assert c.slept == [1.0, 2.0]


def test_pacer_does_not_sleep_when_it_is_already_behind_or_unlimited():
    c = FakeClock()
    slow = replay.Pacer(3600, c.clock, c.sleep)
    slow.wait(datetime(2026, 11, 1))
    c.now += 10                                       # the consumer was slow: 10 s passed, 1 s was due
    assert slow.wait(datetime(2026, 11, 1, 1)) == 0
    unlimited = replay.Pacer(None, c.clock, c.sleep)
    assert unlimited.wait(datetime(2026, 11, 1)) == 0 and unlimited.wait(datetime(2030, 1, 1)) == 0
    with pytest.raises(ValueError):
        replay.Pacer(0)


def test_speed_parsing():
    assert replay.parse_speed("max") is None and replay.parse_speed("MAX") is None
    assert replay.parse_speed("3600") == 3600.0


def test_the_parser_requires_a_topic_and_rejects_two_time_travel_options():
    p = replay.build_parser()
    args = p.parse_args(["--topic", "replay.x", "--as-of", "2026-12-05", "--domain", "flood"])
    assert args.as_of == "2026-12-05" and args.domain == "flood"
    with pytest.raises(SystemExit):
        p.parse_args([])
    with pytest.raises(SystemExit):
        p.parse_args(["--topic", "t", "--as-of", "2026-12-05", "--snapshot-id", "3"])


def test_digest_ignores_order_but_not_content_or_duplicates():
    a, b, c = replay.Digest(), replay.Digest(), replay.Digest()
    msgs = [(b"k1", b"v1"), (b"k2", b"v2"), (b"k3", b"v3")]
    for m in msgs:
        a.add(*m)
    for m in reversed(msgs):
        b.add(*m)
    assert a.as_dict() == b.as_dict() and a.count == 3
    for m in msgs + [msgs[0]]:                      # one message delivered twice
        c.add(*m)
    assert c.as_dict() != a.as_dict()
    d = replay.Digest()
    for m in [(b"k1", b"v1"), (b"k2", b"v2"), (b"k3", b"v3!")]:   # one byte changed
        d.add(*m)
    assert d.as_dict() != a.as_dict()
    assert replay.Digest().as_dict() == {"count": 0, "checksum": "0000000000000000"}


def test_the_key_can_be_the_observation_id_for_even_partitions():
    key, value = replay.to_message(ROW, "obs_id")
    assert key == ROW["obs_id"].encode()
    assert json.loads(value)["station_id"] == "T1"          # the payload does not change, only the key
    assert replay.to_message(ROW)[0] == b"T1"               # default stays the station
    assert replay.build_parser().parse_args(["--topic", "t", "--key", "obs_id"]).key == "obs_id"
    with pytest.raises(SystemExit):
        replay.build_parser().parse_args(["--topic", "t", "--key", "value"])


def test_the_count_check_is_on_by_default_and_can_be_switched_off():
    assert replay.Plan(topic="replay.x", replay_id="x").count_check is True
    assert replay.build_parser().parse_args(["--topic", "t", "--no-count-check"]).no_count_check is True
