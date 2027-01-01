"""Replay from a real (throwaway) Iceberg table: time travel, windows, filters and a consistent read.

Uses a local Hadoop catalog and an in-memory sink, so no stack is needed. The Kafka producer itself
is not exercised here: the live run (docs/results.md) is what proves delivery to a broker.
"""
import json
import time
from dataclasses import replace
from datetime import datetime, timedelta, timezone

import pytest

pytest.importorskip("pyspark")

import maintain  # noqa: E402
import replay  # noqa: E402

pytestmark = pytest.mark.spark
UTC = timezone.utc


def row(obs_id, domain, metric, month, day, value=1.0):
    return (f"('{obs_id}', 'test', '{domain}', 'st-{obs_id}', '{metric}', {value}, 'x', "
            f"TIMESTAMP '{month}-{day:02d} 12:00:00', 10.0, 20.0, TIMESTAMP '{month}-{day:02d} 12:00:05', '{month}')")


def snapshots(spark):
    rows = spark.sql("SELECT snapshot_id, committed_at FROM local.db.rep.snapshots ORDER BY committed_at").collect()
    return [(r["snapshot_id"], r["committed_at"].replace(tzinfo=UTC)) for r in rows]


def meta_of(spark):
    snaps = snapshots(spark)
    return {"metadata": {"current-snapshot-id": snaps[-1][0],
                         "snapshots": [{"snapshot-id": i, "timestamp-ms": int(t.timestamp() * 1000)} for i, t in snaps]}}


@pytest.fixture(scope="module")
def lake(tmp_path_factory):
    warehouse = tmp_path_factory.mktemp("replay-warehouse")
    s = maintain.Settings(catalog="local", table="db.rep")
    spark = maintain.start_spark({
        "spark.sql.extensions": "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        "spark.sql.catalog.local": "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.local.type": "hadoop",
        "spark.sql.catalog.local.warehouse": str(warehouse)})
    spark.sql("CREATE NAMESPACE local.db")
    spark.sql("""CREATE TABLE local.db.rep (obs_id STRING, source STRING, domain STRING, station_id STRING,
        metric STRING, value DOUBLE, unit STRING, event_time TIMESTAMP, lat DOUBLE, lon DOUBLE,
        ingest_time TIMESTAMP, event_month STRING) USING iceberg PARTITIONED BY (domain, event_month)""")
    # Batch 1: five rows over three months and two domains. Written out of order on purpose.
    spark.sql("INSERT INTO local.db.rep VALUES " + ", ".join([
        row("b-nov", "flood", "river_level", "2026-11", 20), row("a-sep", "flood", "river_level", "2026-09", 3),
        row("c-oct", "air_quality", "aqi_us", "2026-10", 9), row("d-oct", "flood", "river_level", "2026-10", 2),
        row("e-nov", "air_quality", "aqi_us", "2026-11", 5)]))
    time.sleep(1.2)
    # Batch 2, a moment later: two more rows.
    spark.sql("INSERT INTO local.db.rep VALUES " + ", ".join([
        row("f-nov", "flood", "river_level", "2026-11", 25), row("g-dec", "air_quality", "aqi_us", "2026-12", 1)]))
    yield spark, s
    spark.stop()


def plan(**kw):
    return replay.Plan(topic="replay.test", replay_id="t", **kw)


def run(lake, **kw):
    spark, s = lake
    sink = replay.ListSink()
    summary = replay.replay(spark, s, plan(**kw), sink, meta=meta_of(spark), progress=lambda _m: None)
    return summary, [json.loads(v) for _, v in sink.messages], sink


def test_everything_comes_out_in_event_time_order_across_months(lake):
    summary, docs, sink = run(lake)
    assert [d["obs_id"] for d in docs] == ["a-sep", "d-oct", "c-oct", "e-nov", "b-nov", "f-nov", "g-dec"]
    times = [d["event_time"] for d in docs]
    assert times == sorted(times)
    assert summary["rows"] == 7 and summary["delivery_failures"] == 0
    assert summary["months"] == {"2026-09": 1, "2026-10": 2, "2026-11": 3, "2026-12": 1}
    assert summary["first_event_time"] == "2026-09-03T12:00:00.000"
    assert {k for k, _ in sink.messages} == {f"st-{d['obs_id']}".encode() for d in docs}   # keyed by station


def test_time_travel_replays_the_table_as_it_was(lake):
    spark, _ = lake
    first, second = snapshots(spark)[:2]
    by_id, docs_id, _ = run(lake, snapshot_id=first[0])
    assert by_id["rows"] == 5 and {d["obs_id"] for d in docs_id}.isdisjoint({"f-nov", "g-dec"})

    midway = first[1] + (second[1] - first[1]) / 2          # between the two commits
    by_time, docs_time, _ = run(lake, as_of=midway)
    assert by_time["snapshot_id"] == first[0] and [d["obs_id"] for d in docs_time] == [d["obs_id"] for d in docs_id]

    now, docs_now, _ = run(lake)
    assert now["snapshot_id"] == second[0] and now["rows"] == 7


def test_as_of_before_the_first_commit_is_refused_with_the_oldest_available(lake):
    spark, s = lake
    with pytest.raises(ValueError, match="oldest retained"):
        replay.replay(spark, s, plan(as_of=snapshots(spark)[0][1] - timedelta(days=1)), replay.ListSink(),
                      meta=meta_of(spark), progress=lambda _m: None)


def test_window_end_is_exclusive_and_start_inclusive(lake):
    _, docs, _ = run(lake, start=datetime(2026, 10, 9, 12, tzinfo=UTC), end=datetime(2026, 11, 20, 12, tzinfo=UTC))
    assert [d["obs_id"] for d in docs] == ["c-oct", "e-nov"]       # c-oct is AT the start, b-nov AT the end


def test_domain_and_metric_filters(lake):
    _, flood, _ = run(lake, domains=("flood",))
    assert {d["domain"] for d in flood} == {"flood"} and len(flood) == 4
    _, aqi, _ = run(lake, metrics=("aqi_us",))
    assert [d["obs_id"] for d in aqi] == ["c-oct", "e-nov", "g-dec"]
    _, none, _ = run(lake, domains=("flood",), metrics=("aqi_us",))
    assert none == []


def test_dry_run_counts_and_sends_nothing(lake):
    summary, docs, sink = run(lake, dry_run=True, domains=("flood",))
    assert summary["rows"] == 4 and summary["dry_run"] and docs == [] and sink.messages == []
    assert summary["months"]["2026-11"] == 2


def test_one_snapshot_is_read_even_if_the_table_changes_during_the_replay(lake):
    spark, s = lake

    class WritingSink(replay.ListSink):
        """Commits a new row into a month the replay has not reached yet, as the live job would."""
        wrote = False

        def send(self, key, value):
            super().send(key, value)
            if not self.wrote:
                self.wrote = True
                spark.sql("INSERT INTO local.db.rep VALUES " + row("late-dec", "flood", "river_level", "2026-12", 28))

    sink = WritingSink()
    summary = replay.replay(spark, s, plan(), sink, meta=meta_of(spark), progress=lambda _m: None)
    ids = [json.loads(v)["obs_id"] for _, v in sink.messages]
    assert sink.wrote and "late-dec" not in ids and summary["rows"] == 7
    # and the next replay does see it: it is committed, just not part of the snapshot that was pinned
    again, _, _ = run(lake)
    assert again["rows"] == 8


def test_two_replays_of_one_snapshot_have_the_same_digest(lake):
    spark, _ = lake
    snap = snapshots(spark)[0][0]
    first, _, _ = run(lake, snapshot_id=snap)
    second, _, _ = run(lake, snapshot_id=snap)
    assert first["digest"] == second["digest"] and first["digest"]["count"] == 5
    newer, _, _ = run(lake)
    assert newer["digest"] != first["digest"]


def test_keying_by_obs_id_changes_keys_but_not_the_content_set(lake):
    spark, s = lake
    sink = replay.ListSink()
    replay.replay(spark, s, plan(key="obs_id"), sink, meta=meta_of(spark), progress=lambda _m: None)
    assert {k for k, _ in sink.messages} == {json.loads(v)["obs_id"].encode() for _, v in sink.messages}
    assert len(sink.messages) == run(lake)[0]["rows"]


class CountsOneTooMany:
    """A Spark session whose row counts disagree with its reads: what an inconsistent snapshot read looks like."""

    def __init__(self, real):
        self.real = real

    def sql(self, query):
        result = self.real.sql(query)
        if query.startswith("SELECT count(*) FROM (SELECT"):
            class Counted:
                def first(self_inner):
                    return [result.first()[0] + 1]
            return Counted()
        return result


def test_a_month_whose_count_and_read_disagree_stops_the_replay(lake):
    spark, s = lake
    with pytest.raises(replay.InconsistentRead, match="counted .* but read .*delete that topic"):
        replay.replay(CountsOneTooMany(spark), s, plan(), replay.ListSink(), meta=meta_of(spark),
                      progress=lambda _m: None)
    # switching the check off sends the rows regardless
    sink = replay.ListSink()
    replay.replay(CountsOneTooMany(spark), s, plan(count_check=False), sink, meta=meta_of(spark),
                  progress=lambda _m: None)
    assert len(sink.messages) > 0
