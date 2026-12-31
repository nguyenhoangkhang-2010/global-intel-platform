"""Tests of the demo's choices and formatting (no Docker, no Kafka)."""
import sys
from datetime import datetime, timezone
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
import demo as d  # noqa: E402


def reading(ref="A1", value=0.5, low=0.0, high=1.0, at="2026-12-31T18:30:00Z"):
    return {"station_ref": ref, "value": value, "typicalRangeLow": low, "typicalRangeHigh": high, "dateTime": at}


def test_consumer_output_keeps_only_json_objects():
    out = '{"a": 1}\nProcessed a total of 2 messages\n{"b": 2}\n{broken\n'
    assert d.json_lines(out) == [{"a": 1}, {"b": 2}]


def test_relative_level_is_the_position_in_the_typical_range():
    assert d.relative_level(reading(value=0.319, low=0.068, high=0.257)) == pytest.approx(1.328, abs=1e-3)


@pytest.mark.parametrize("bad", [reading(value=None), reading(low=None), reading(low=1.0, high=1.0)])
def test_relative_level_needs_a_value_and_a_range(bad):
    assert d.relative_level(bad) is None


def test_obs_id_matches_the_normalize_job():
    when = d.parse_time("2026-12-31T18:30:00Z")
    assert d.obs_id("2301TH", "river_level", when) == "uk-ea|ea:2301TH|river_level|20261231183000"


def test_a_time_without_a_zone_is_utc():
    assert d.parse_time("2026-12-31 18:30:00") == datetime(2026, 12, 31, 18, 30, tzinfo=timezone.utc)


def test_mart_gauges_come_first_then_the_highest_level():
    records = [reading("OUTSIDE", value=3.0), reading("LOW", value=0.2), reading("HIGH", value=0.9)]
    picks = d.candidates(records, {"ea:LOW", "ea:HIGH"})
    assert [r["station_ref"] for r in picks] == ["HIGH", "LOW", "OUTSIDE"]


def test_old_unusable_and_repeated_readings_are_left_out():
    records = [reading("OLD", value=9.0, at="2026-12-17T19:15:00Z"), reading("NOREF", low=None),
               reading("bad'ref"), reading("OK"), reading("OK")]
    assert [r["station_ref"] for r in d.candidates(records, set())] == ["OK"]


def test_no_usable_reading_gives_no_candidate():
    assert d.candidates([reading(value=None)], set()) == []


def test_sql_list_escapes_quotes():
    assert d.sql_list(["a", "b'c"]) == "'a', 'b''c'"


def test_table_aligns_shortens_floats_and_marks_nulls():
    text = d.table([{"id": "x", "v": 1.32804, "n": None}, {"id": "longer", "v": 2.0, "n": "y" * 100}])
    lines = text.splitlines()
    assert lines[0].split() == ["id", "v", "n"]
    assert lines[2].split() == ["x", "1.328", "-"]
    assert lines[3].split()[:2] == ["longer", "2"]
    assert lines[3].endswith("...")


def test_empty_table():
    assert d.table([]) == "  (none)"


def test_start_leaves_a_running_stack_alone(monkeypatch):
    monkeypatch.setattr(d, "running_jobs", lambda: list(d.JOBS))
    monkeypatch.setattr(d, "compose", lambda *a, **k: pytest.fail("compose must not be called"))
    d.start_stack()


def test_a_failed_step_gives_exit_code_1(monkeypatch, capsys):
    monkeypatch.setattr(d, "running_jobs", lambda: ["gip-serve"])
    assert d.main([]) == 1
    assert "not running: gip-normalize, gip-lake, gip-alerts" in capsys.readouterr().err
