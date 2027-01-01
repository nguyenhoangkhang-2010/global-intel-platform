"""Tests of the maintenance logic that needs neither Spark nor a running stack."""
from datetime import datetime, timedelta, timezone

import pytest

import maintain

NOW = datetime(2026, 12, 9, 12, 0, tzinfo=timezone.utc)
DATA = "warehouse/gip/observations/data/domain=air/event_month=2026-12/"
META = "warehouse/gip/observations/metadata/"


@pytest.mark.parametrize("key, kind", [
    (DATA + "00000-0-1f2e.parquet", "data"),
    (META + "00864-f08a86aa.metadata.json", "metadata_json"),
    (META + "snap-123-1-abc.avro", "manifest_list"),
    (META + "e9d1-m0.avro", "manifest"),
    (META + "version-hint.text", "metadata_other"),
    ("flink/checkpoints/abc/chk-1/_metadata", "other"),
])
def test_classify(key, kind):
    assert maintain.classify(key) == kind


def test_summarize_objects_counts_bytes_and_small_files():
    inv = maintain.summarize_objects([
        (DATA + "a.parquet", 40_000),
        (DATA + "b.parquet", 40_000),
        (DATA + "big.parquet", 200 * 1024 * 1024),
        (META + "x.metadata.json", 450_000),
    ])
    assert inv["kinds"]["data"] == {"files": 3, "bytes": 80_000 + 200 * 1024 * 1024}
    assert inv["kinds"]["metadata_json"] == {"files": 1, "bytes": 450_000}
    assert inv["small_data_objects"] == 2  # the 200 MB file is not small


def _meta(summary, properties=None):
    return {"metadata": {
        "snapshots": [{"snapshot-id": 1, "summary": {"total-data-files": "1"}},
                      {"snapshot-id": 2, "summary": summary}],
        "current-snapshot-id": 2,
        "location": "s3://lakehouse/warehouse/gip/observations",
        "properties": properties or {},
    }}


def test_health_reads_the_current_snapshot_not_the_first():
    meta = _meta({"total-data-files": "10", "total-delete-files": "12", "total-records": "1000",
                  "total-equality-deletes": "900", "total-position-deletes": "50"})
    inv = maintain.summarize_objects([(DATA + f"{i}.parquet", 40_000) for i in range(23)]
                                     + [(META + f"{i}.metadata.json", 400_000) for i in range(5)])
    h = maintain.health(meta, inv)
    assert (h["snapshots"], h["data_files"], h["delete_files"]) == (2, 10, 12)
    assert (h["recorded_rows"], h["equality_delete_records"], h["position_delete_records"]) == (1000, 900, 50)
    assert h["data_objects"] == 23
    # 23 listed, 22 in the current snapshot. Older retained snapshots may hold the difference (time
    # travel) or it may be orphans: only `orphans --dry-run` can tell which, so the name claims neither.
    assert h["objects_outside_current_snapshot"] == 1
    assert h["metadata_json_files"] == 5 and h["metadata_json_mb"] == 2.0
    assert h["avg_data_object_kb"] == 40.0


def test_health_of_an_empty_table_does_not_divide_by_zero():
    meta = {"metadata": {"snapshots": [], "location": "s3://b/w/gip/observations"}}
    h = maintain.health(meta, maintain.summarize_objects([]))
    assert h["data_files"] == 0 and h["avg_data_object_kb"] == 0.0


def test_format_health_names_every_figure():
    h = maintain.health(_meta({"total-data-files": "2", "total-delete-files": "3"}),
                        maintain.summarize_objects([(DATA + "a.parquet", 1000)]))
    text = maintain.format_health(h, "before")
    assert text.startswith("before\n")
    assert "data files / delete files" in text and "2 / 3" in text.replace(",", "")


def test_only_missing_or_different_properties_are_set():
    desired = maintain.HEALTHY_PROPERTIES
    assert maintain.missing_properties({}, desired) == desired
    assert maintain.missing_properties(dict(desired), desired) == {}
    wrong = {**desired, "write.metadata.previous-versions-max": "100"}
    assert maintain.missing_properties(wrong, desired) == {"write.metadata.previous-versions-max": "20"}


def test_orphan_cutoff_is_that_long_ago():
    assert maintain.orphan_cutoff(NOW, 72) == NOW - timedelta(hours=72)


@pytest.mark.parametrize("hours", [0, 0.5, -3])
def test_orphan_cutoff_refuses_ages_that_would_hit_in_flight_files(hours):
    with pytest.raises(ValueError, match="in-flight"):
        maintain.orphan_cutoff(NOW, hours)


@pytest.mark.parametrize("text", ["2026-12-18T10:00:00Z", "2026-12-18T10:00:00+00:00", "2026-12-18T10:00:00",
                                  "2026-12-18T17:00:00+07:00"])
def test_parse_utc_gives_the_same_instant_with_or_without_an_offset(text):
    assert maintain.parse_utc(text) == datetime(2026, 12, 18, 10, 0, tzinfo=timezone.utc)


def test_sql_literals():
    assert maintain.sql_literal("it's") == "'it\\'s'"
    assert maintain.sql_literal(True) == "true" and maintain.sql_literal(False) == "false"
    assert maintain.sql_literal(10) == "10"
    assert maintain.sql_literal(NOW) == "TIMESTAMP '2026-12-09 12:00:00.000000'"
    assert maintain.sql_literal({"a": "1", "b": "2"}) == "map('a', '1', 'b', '2')"


def test_timestamps_are_rendered_in_utc_whatever_their_zone():
    plus7 = datetime(2026, 12, 9, 19, 0, tzinfo=timezone(timedelta(hours=7)))
    assert maintain.sql_literal(plus7) == "TIMESTAMP '2026-12-09 12:00:00.000000'"


def test_call_sql_names_every_argument():
    sql = maintain.call_sql("lake", "expire_snapshots", table="gip.observations", older_than=NOW, retain_last=10)
    assert sql == ("CALL lake.system.expire_snapshots(table => 'gip.observations', "
                   "older_than => TIMESTAMP '2026-12-09 12:00:00.000000', retain_last => 10)")


def test_compaction_folds_deletes_and_commits_partial_progress():
    opts = maintain.compaction_options(maintain.Settings(target_file_mb=128))
    assert opts["target-file-size-bytes"] == str(128 * 1024 * 1024)
    assert opts["delete-file-threshold"] == "1"   # any file with a delete file attached is rewritten
    assert opts["remove-dangling-deletes"] == "true"   # and delete files nothing applies to are dropped
    assert opts["partial-progress.enabled"] == "true"
    assert all(isinstance(v, str) for v in opts.values())  # Iceberg's options map is string to string


def test_settings_come_from_the_environment():
    s = maintain.Settings.from_env({"LAKE_RETAIN_DAYS": "3", "LAKE_RETAIN_LAST": "5", "S3_ENDPOINT": "http://x:1",
                                    "LAKE_ORPHAN_AGE_HOURS": "48", "LAKE_TARGET_FILE_MB": "64"})
    assert (s.retain_days, s.retain_last, s.s3_endpoint, s.orphan_age_hours, s.target_file_mb) == (3.0, 5, "http://x:1", 48.0, 64)
    assert maintain.Settings.from_env({}) == maintain.Settings()


def test_table_name_must_have_a_one_level_namespace():
    assert maintain.Settings(table="gip.observations").namespace_and_name == ("gip", "observations")
    for bad in ("observations", "a.b.c"):
        with pytest.raises(ValueError):
            maintain.Settings(table=bad).namespace_and_name


def test_the_parser_accepts_each_command():
    p = maintain.build_parser()
    assert p.parse_args(["run", "--verify", "--dry-run", "--retain-days", "2"]).verify is True
    assert p.parse_args(["compact", "--where", "event_month < '2026-12'"]).where == "event_month < '2026-12'"
    assert p.parse_args(["orphans", "--dry-run"]).dry_run is True
    with pytest.raises(SystemExit):
        p.parse_args(["explode"])
