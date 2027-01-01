"""End-to-end test of compaction, snapshot expiry and orphan removal on a throwaway Iceberg table.

The table lives in a local Hadoop catalog, so no stack is needed, but it is a real Iceberg table
with real Parquet, delete files and snapshots, maintained by the same code that runs on the lake.
Limit, stated plainly: Spark cannot write equality deletes (Flink does), so merge-on-read position
deletes stand in for them here. Folding equality deletes is covered by the live run on the real lake
(docs/results.md), not by this test.
"""
import os
import time
from dataclasses import replace
from datetime import datetime, timezone

import pytest

pytest.importorskip("pyspark")

import maintain  # noqa: E402

pytestmark = pytest.mark.spark

CLOSED = "2001-01"
HOT = datetime.now(timezone.utc).strftime("%Y-%m")
BATCHES, ROWS_PER_BATCH = 30, 5


@pytest.fixture(scope="module")
def lake(tmp_path_factory):
    warehouse = tmp_path_factory.mktemp("warehouse")
    settings = maintain.Settings(catalog="local", table="db.obs",
                                 retain_days=0, retain_last=1, orphan_age_hours=72)
    conf = {
        "spark.sql.extensions": "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        "spark.sql.catalog.local": "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.local.type": "hadoop",
        "spark.sql.catalog.local.warehouse": str(warehouse),
    }
    spark = maintain.start_spark(conf)
    spark.sql("CREATE NAMESPACE local.db")
    spark.sql("""
        CREATE TABLE local.db.obs (
          obs_id STRING, source STRING, domain STRING, station_id STRING, metric STRING, value DOUBLE,
          unit STRING, event_time TIMESTAMP, lat DOUBLE, lon DOUBLE, ingest_time TIMESTAMP, event_month STRING)
        USING iceberg PARTITIONED BY (domain, event_month)
        TBLPROPERTIES ('format-version' = '2', 'write.delete.mode' = 'merge-on-read',
                       'write.update.mode' = 'merge-on-read', 'write.merge.mode' = 'merge-on-read')""")
    # Many tiny commits into two partitions, like the checkpoint-per-commit streaming writer does.
    for batch in range(BATCHES):
        for month in (CLOSED, HOT):
            values = ", ".join(
                f"('o{batch}-{i}-{month}', 'test', 'air', 'st{i}', 'pm25', {batch + i / 10}, 'ug/m3', "
                f"TIMESTAMP '{month}-15 10:00:00', 51.5, -0.1, TIMESTAMP '{month}-15 10:00:05', '{month}')"
                for i in range(ROWS_PER_BATCH))
            spark.sql(f"INSERT INTO local.db.obs VALUES {values}")
    # Deletes and an update leave position-delete files behind.
    spark.sql("DELETE FROM local.db.obs WHERE obs_id LIKE 'o3-%' OR obs_id LIKE 'o7-%'")
    spark.sql("UPDATE local.db.obs SET value = value + 100 WHERE obs_id LIKE 'o5-0-%'")
    yield spark, settings, warehouse
    spark.stop()


def local_listing(root):
    """What the object store's listing is on S3: every file under the table, with its modified time."""
    def listing(_location):
        for dirpath, _, names in os.walk(root):
            for name in names:
                path = os.path.join(dirpath, name)
                yield path, datetime.fromtimestamp(os.stat(path).st_mtime, timezone.utc)
    return listing


def count(spark, sql):
    return spark.sql(sql).first()[0]


def file_counts(spark):
    rows = spark.sql("SELECT content, count(*) FROM local.db.obs.files GROUP BY content").collect()
    return {r[0]: r[1] for r in rows}


EXPECTED_ROWS = 2 * (BATCHES - 2) * ROWS_PER_BATCH  # two batches deleted, in both partitions


def test_the_fixture_really_is_fragmented(lake):
    spark, _, _ = lake
    counts = file_counts(spark)
    assert counts[0] >= 2 * BATCHES, counts            # a data file per commit per partition
    assert counts.get(1, 0) >= 1, counts               # and some delete files
    assert count(spark, "SELECT count(*) FROM local.db.obs") == EXPECTED_ROWS


def test_compaction_folds_files_and_deletes_without_changing_a_single_row(lake):
    spark, s, _ = lake
    before = maintain.fingerprint(spark, s, "9999-01")   # the whole table: nothing else is writing
    before_closed = maintain.fingerprint(spark, s, "2002-01")
    assert before["duplicate_keys"] == 0 and before["rows"] == EXPECTED_ROWS

    result = maintain.compact(spark, s)

    assert result["data"]["failed_data_files_count"] == 0
    counts = file_counts(spark)
    assert counts[0] == 2, counts                        # one file per partition
    assert maintain.fingerprint(spark, s, "9999-01") == before
    assert maintain.fingerprint(spark, s, "2002-01") == before_closed
    # Deletes written by the newest commit cannot be proven dead until the data they refer to has been
    # rewritten again, so at most one per partition survives the first pass. They apply to nothing.
    assert counts.get(1, 0) <= 2 and counts.get(2, 0) == 0, counts
    # In steady state the next commit lands in the partition, the next pass rewrites the pair, and
    # the leftover delete file goes with it.
    for month in (CLOSED, HOT):
        spark.sql(f"INSERT INTO local.db.obs VALUES ('late-{month}', 'test', 'air', 'st9', 'pm25', 1.0, 'ug/m3', "
                  f"TIMESTAMP '{month}-16 10:00:00', 51.5, -0.1, TIMESTAMP '{month}-16 10:00:05', '{month}')")
    maintain.compact(spark, s)
    assert file_counts(spark) == {0: 2}
    assert count(spark, "SELECT count(*) FROM local.db.obs") == EXPECTED_ROWS + 2


def test_expiry_keeps_the_newest_snapshot_and_the_data(lake):
    spark, s, warehouse = lake
    data_files_before = sum(len(f) for _, _, f in os.walk(warehouse / "db" / "obs" / "data"))
    snapshots_before = count(spark, "SELECT count(*) FROM local.db.obs.snapshots")
    assert snapshots_before > 10

    result = maintain.expire(spark, s)

    assert count(spark, "SELECT count(*) FROM local.db.obs.snapshots") == 1
    assert result["deleted_data_files_count"] > 0
    data_files_after = sum(len(f) for _, _, f in os.walk(warehouse / "db" / "obs" / "data"))
    assert data_files_after < data_files_before
    assert count(spark, "SELECT count(*) FROM local.db.obs") == EXPECTED_ROWS + 2  # the two late rows


def test_orphans_removes_only_old_unreferenced_files(lake):
    spark, s, warehouse = lake
    data = warehouse / "db" / "obs" / "data"
    old, fresh = data / "orphan-old.parquet", data / "orphan-in-flight.parquet"
    old.write_bytes(b"leftover of a failed commit")
    fresh.write_bytes(b"written a moment ago by a checkpoint that has not committed yet")
    five_days_ago = time.time() - 5 * 86400
    os.utime(old, (five_days_ago, five_days_ago))
    live = sum(len(f) for _, _, f in os.walk(data)) - 2

    dry = maintain.orphans(spark, s, dry_run=True, listing=local_listing(warehouse / "db" / "obs"))
    assert dry["orphan_files"] == 1 and old.exists(), dry          # reported, not deleted

    done = maintain.orphans(spark, s, dry_run=False, listing=local_listing(warehouse / "db" / "obs"))
    assert done["orphan_files"] == 1
    assert not old.exists()
    assert fresh.exists(), "a file younger than the age limit must survive"
    assert sum(len(f) for _, _, f in os.walk(data)) - 1 == live    # every referenced file still there
    assert count(spark, "SELECT count(*) FROM local.db.obs") == EXPECTED_ROWS + 2  # the two late rows


def test_orphans_refuses_an_age_that_would_hit_live_commits(lake):
    spark, s, _ = lake
    with pytest.raises(ValueError, match="in-flight"):
        maintain.orphans(spark, replace(s, orphan_age_hours=0.1), dry_run=False)


def test_healthy_properties_are_applied_once(lake):
    spark, s, _ = lake
    current = {}
    out = maintain.ensure_properties(spark, s, current)
    assert out["set"] == maintain.HEALTHY_PROPERTIES
    props = {r[0]: r[1] for r in spark.sql("SHOW TBLPROPERTIES local.db.obs").collect()}
    assert props["write.metadata.delete-after-commit.enabled"] == "true"
    assert maintain.ensure_properties(spark, s, props)["set"] == {}   # second time: nothing to do


# ---- compare_snapshots: telling a live writer's update from damage -------------------------------
def _row(obs_id, value, ingest="2001-01-15 10:00:05"):
    return (f"('{obs_id}', 'test', 'air', 'st1', 'pm25', {value}, 'ug/m3', TIMESTAMP '2001-01-15 10:00:00', "
            f"51.5, -0.1, TIMESTAMP '{ingest}', '2001-01')")


def _baseline(spark, table):
    row = spark.sql(f"SELECT snapshot_id, committed_at FROM {table}.snapshots ORDER BY committed_at DESC LIMIT 1").first()
    return row["snapshot_id"], row["committed_at"].replace(tzinfo=timezone.utc)


@pytest.fixture
def cmp_table(lake):
    spark, s, _ = lake
    spark.sql("DROP TABLE IF EXISTS local.db.cmp")
    spark.sql("CREATE TABLE local.db.cmp (obs_id STRING, source STRING, domain STRING, station_id STRING, "
              "metric STRING, value DOUBLE, unit STRING, event_time TIMESTAMP, lat DOUBLE, lon DOUBLE, "
              "ingest_time TIMESTAMP, event_month STRING) USING iceberg PARTITIONED BY (domain, event_month) "
              "TBLPROPERTIES ('format-version' = '2', 'write.update.mode' = 'merge-on-read', "
              "'write.delete.mode' = 'merge-on-read')")
    spark.sql("INSERT INTO local.db.cmp VALUES " + ", ".join(_row(f"k{i}", i) for i in range(6)))
    return spark, replace(s, table="db.cmp")


def test_compare_accepts_compaction_and_a_live_writers_upsert(cmp_table):
    spark, s = cmp_table
    sid, when = _baseline(spark, "local.db.cmp")
    spark.sql("INSERT INTO local.db.cmp VALUES " + _row("k99", 9))            # tiny files to compact
    spark.sql("DELETE FROM local.db.cmp WHERE obs_id = 'k99'")
    maintain.compact(spark, s)
    # a source re-delivered k0 after the baseline: same key, new ingest_time, revised value
    spark.sql("UPDATE local.db.cmp SET value = 42, ingest_time = current_timestamp() WHERE obs_id = 'k0'")
    spark.sql("INSERT INTO local.db.cmp VALUES " + _row("fresh", 1, ingest="2999-01-01 00:00:00"))

    v = maintain.compare_snapshots(spark, s, sid, when, "2002-01")

    assert v["ok"], v
    assert (v["unchanged"], v["updated_since"], v["added_since"]) == (5, 1, 1)
    assert (v["corrupted"], v["lost"], v["invented"], v["duplicate_keys"]) == (0, 0, 0, 0)


def test_compare_flags_damage_that_no_writer_could_have_done(cmp_table):
    spark, s = cmp_table
    sid, when = _baseline(spark, "local.db.cmp")
    spark.sql("UPDATE local.db.cmp SET value = 1234 WHERE obs_id = 'k1'")      # changed, ingest_time still old
    spark.sql("DELETE FROM local.db.cmp WHERE obs_id = 'k2'")                  # a row vanished
    spark.sql("INSERT INTO local.db.cmp VALUES " + _row("ghost", 7))           # a row appeared out of the past
    spark.sql("INSERT INTO local.db.cmp VALUES " + _row("k3", 3))              # a duplicate key

    v = maintain.compare_snapshots(spark, s, sid, when, "2002-01")

    assert not v["ok"]
    assert (v["corrupted"], v["lost"], v["invented"], v["duplicate_keys"]) == (1, 1, 1, 1), v


def test_counts_by_domain_pins_a_snapshot_and_cuts_on_ingest_time(cmp_table):
    spark, s = cmp_table
    snap, _ = _baseline(spark, "local.db.cmp")
    assert maintain.counts_by_domain(spark, s, snap) == {"air": 6}
    assert maintain.counts_by_domain(spark, s, snap, maintain.parse_utc("2001-01-15T10:00:06Z")) == {"air": 6}
    assert maintain.counts_by_domain(spark, s, snap, maintain.parse_utc("2001-01-15T10:00:05Z")) == {}
    spark.sql("INSERT INTO local.db.cmp VALUES " + _row("late", 1))          # a commit after the snapshot
    assert maintain.counts_by_domain(spark, s, snap) == {"air": 6}           # the pinned snapshot does not move


def test_an_observation_stored_twice_counts_once(cmp_table):
    spark, s = cmp_table
    spark.sql("INSERT INTO local.db.cmp VALUES " + _row("k0", 99).replace("2001-01-15 10:00:00", "2001-01-16 10:00:00"))
    assert count(spark, "SELECT count(*) FROM local.db.cmp") == 7            # two rows for k0 ...
    snap, _ = _baseline(spark, "local.db.cmp")
    assert maintain.counts_by_domain(spark, s, snap) == {"air": 6}           # ... one observation


def test_current_snapshot_reads_the_catalog_metadata():
    meta = {"metadata": {"current-snapshot-id": 2, "snapshots": [
        {"snapshot-id": 1, "timestamp-ms": 1_000}, {"snapshot-id": 2, "timestamp-ms": 1_765_000_000_000}]}}
    sid, when = maintain.current_snapshot(meta)
    assert sid == 2 and when == datetime.fromtimestamp(1_765_000_000, timezone.utc)
