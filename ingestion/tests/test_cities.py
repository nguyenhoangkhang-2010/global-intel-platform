"""The monitored cities: the configuration with Debezium's changes laid over it. No Kafka."""
import json

import pytest

from gip_ingest import cities as c
from gip_ingest.common import City
from gip_ingest.scheduler import Scheduler

HANOI, HUE = City("hanoi", "Hanoi", "VN", 21.0, 105.8), City("hue", "Hue", "VN", 16.4, 107.6)
TOPIC = "cdc.public.monitored_cities"


def row(city, active=True, **changes):
    return {"id": city.id, "name": city.name, "country": city.country, "lat": city.lat, "lon": city.lon,
            "active": active, **changes}


def change(op, after=None, before=None, lsn=1):
    return {"op": op, "before": before, "after": after, "source": {"lsn": lsn}}


def after(*changes):
    cities = c.CityList([HANOI])
    for event in changes:
        cities.apply(event)
    return cities.current()


def test_without_changes_the_configuration_counts():
    assert after() == [HANOI]


def test_a_city_is_added_changed_and_removed():
    assert after(change("c", row(HUE))) == [HANOI, HUE]
    assert after(change("c", row(HUE)), change("u", row(HUE, name="Huế")))[1].name == "Huế"
    assert after(change("c", row(HUE)), change("u", row(HUE, active=False))) == [HANOI]
    assert after(change("c", row(HUE)), change("d", before=row(HUE))) == [HANOI]


def test_a_configured_city_can_be_switched_off_and_comes_back_when_the_row_goes():
    off = change("c", row(HANOI, active=False))
    assert after(off) == []
    assert after(off, change("d", before=row(HANOI))) == [HANOI]
    assert after(off, change("t")) == [HANOI]


def test_an_event_delivered_twice_changes_nothing():
    add, drop = change("c", row(HUE)), change("d", before=row(HUE))
    assert after(add, add) == after(add)
    assert after(add, drop, drop) == [HANOI]


def test_a_new_snapshot_replaces_the_rows_so_a_missed_delete_is_noticed():
    first = [change("r", row(HUE), lsn=5), change("r", row(HANOI, active=False), lsn=5)]
    assert after(*first) == [HUE]
    assert after(*first, change("r", row(HUE), lsn=9)) == [HANOI, HUE]


class Message:
    def __init__(self, offset, value):
        self._offset, self._value = offset, value if isinstance(value, bytes) else json.dumps(value).encode()

    def error(self):
        return None

    def offset(self):
        return self._offset

    def value(self):
        return self._value


class FakeConsumer:
    """`history` is on the topic before the start, `later` arrives afterwards."""

    def __init__(self, history, later=()):
        self._high = len(history)
        self._messages = [Message(i, v) for i, v in enumerate([*history, *later])]

    def get_watermark_offsets(self, part, timeout):
        return 0, self._high

    def assign(self, parts):
        assert parts[0].offset == 0

    def poll(self, timeout):
        return self._messages.pop(0) if self._messages else None


def test_the_feed_starts_from_the_history_and_then_reports_what_is_new():
    feed = c.CityFeed(TOPIC, [HANOI], FakeConsumer([change("c", row(HUE))], [change("d", before=row(HUE))]))
    assert feed.load() == [HANOI, HUE]
    assert not feed.changed.is_set()
    feed.step(0)
    assert feed.current() == [HANOI] and feed.changed.is_set()


@pytest.mark.parametrize("bad", [b"not json", change("c", row(HUE, lat="north")), change("x", row(HUE)), change("c")])
def test_an_unusable_event_is_skipped_and_the_next_one_counts(bad, caplog):
    feed = c.CityFeed(TOPIC, [HANOI], FakeConsumer([bad, change("c", row(HUE))]))
    assert feed.load() == [HANOI, HUE]
    assert "ignored" in caplog.text


def test_a_backfill_takes_the_named_cities_or_the_first_ones():
    assert c.select([HANOI, HUE], ["hue"], None) == [HUE]
    assert c.select([HANOI, HUE], None, 1) == [HANOI]
    with pytest.raises(SystemExit, match="atlantis"):
        c.select([HANOI], ["atlantis"], None)


def test_a_requested_source_is_due_now_or_right_after_its_running_poll():
    s = Scheduler({"weather": 900})
    s.started("weather", 100)
    s.request("weather")
    assert s.due(101, {"weather"}) == []
    assert s.due(102, set()) == ["weather"]
