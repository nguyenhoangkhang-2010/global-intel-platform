#!/usr/bin/env python3
"""Keep the Iceberg lake healthy: compact small files, expire old snapshots, remove orphans.

    entrypoint.sh report                  table health, read straight from the catalog and S3 (no Spark)
    entrypoint.sh compact [--where SQL]   rewrite small data files and apply pending deletes
    entrypoint.sh expire                  drop snapshots older than the retention window
    entrypoint.sh orphans [--dry-run]     delete files that no snapshot references
    entrypoint.sh run [--verify]          all of the above in the safe order, with a before/after report

Why this exists: the streaming job (gip-lake) commits to Iceberg on every Flink checkpoint, and in
upsert mode each commit adds a data file AND an equality-delete file. Left alone the table grows
thousands of tiny files per day, every read has to apply every delete file, and the catalog writes a
new metadata.json per commit that lists all snapshots, so metadata ends up larger than the data.

Order matters. Compaction rewrites files (the old ones stay referenced by old snapshots), expiring
snapshots releases them, and only then are unreferenced files orphans. Orphan removal never touches
anything younger than the age limit, because a file written by an in-flight checkpoint looks exactly
like an orphan until its commit lands.

Everything here is safe to run while the streaming jobs are writing: Iceberg commits are optimistic,
a compaction that loses a race with a writer fails that file group and leaves the table unchanged.
"""
from __future__ import annotations

import argparse
import json
import os
import sys
import time
import urllib.request
from dataclasses import dataclass, replace
from datetime import datetime, timedelta, timezone
from typing import Callable, Iterable

# Without these two the catalog never deletes the metadata.json it writes on every commit; each one
# lists every live snapshot, so on the real lake 868 of them took 390 MB next to 178 MB of data.
HEALTHY_PROPERTIES = {
    "write.metadata.delete-after-commit.enabled": "true",
    "write.metadata.previous-versions-max": "20",
}
MIN_ORPHAN_AGE_HOURS = 1.0  # a checkpoint may legitimately take minutes to commit its files
SMALL_FILE_BYTES = 16 * 1024 * 1024
FINGERPRINT_COLUMNS = ("obs_id", "source", "domain", "station_id", "metric", "value", "unit",
                       "event_time", "lat", "lon", "ingest_time", "event_month")


# ----------------------------------------------------------------------------- configuration
@dataclass(frozen=True)
class Settings:
    catalog: str = "lake"
    table: str = "gip.observations"
    rest_uri: str = "http://iceberg-rest:8181"
    warehouse: str = "s3://lakehouse/warehouse"
    s3_endpoint: str = "http://s3:8333"
    s3_access_key: str = "gipaccess"
    s3_secret_key: str = "gipsecret"
    region: str = "us-east-1"
    target_file_mb: int = 128
    retain_days: float = 7.0
    retain_last: int = 10
    orphan_age_hours: float = 72.0

    @classmethod
    def from_env(cls, env: dict[str, str] | None = None) -> "Settings":
        e = os.environ if env is None else env
        d = cls()
        return cls(
            table=e.get("LAKE_TABLE", d.table),
            rest_uri=e.get("ICEBERG_URI", d.rest_uri),
            warehouse=e.get("LAKE_WAREHOUSE", d.warehouse),
            s3_endpoint=e.get("S3_ENDPOINT", d.s3_endpoint),
            s3_access_key=e.get("S3_ACCESS_KEY", d.s3_access_key),
            s3_secret_key=e.get("S3_SECRET_KEY", d.s3_secret_key),
            target_file_mb=int(e.get("LAKE_TARGET_FILE_MB", d.target_file_mb)),
            retain_days=float(e.get("LAKE_RETAIN_DAYS", d.retain_days)),
            retain_last=int(e.get("LAKE_RETAIN_LAST", d.retain_last)),
            orphan_age_hours=float(e.get("LAKE_ORPHAN_AGE_HOURS", d.orphan_age_hours)),
        )

    @property
    def ident(self) -> str:
        return f"{self.catalog}.{self.table}"

    @property
    def namespace_and_name(self) -> tuple[str, str]:
        namespace, _, name = self.table.rpartition(".")
        if not namespace or "." in namespace:
            raise ValueError(f"table must be '<namespace>.<name>' with a one-level namespace, got {self.table!r}")
        return namespace, name


def now_utc() -> datetime:
    return datetime.now(timezone.utc)


def log(message: str) -> None:
    print(f"{now_utc():%Y-%m-%dT%H:%M:%SZ} {message}", flush=True)


# ----------------------------------------------------------------------------- pure helpers
def classify(key: str) -> str:
    """What kind of Iceberg file an object key is."""
    name = key.rsplit("/", 1)[-1]
    if "/metadata/" in key:
        if name.endswith(".metadata.json"):
            return "metadata_json"
        if name.startswith("snap-") and name.endswith(".avro"):
            return "manifest_list"
        if name.endswith(".avro"):
            return "manifest"
        return "metadata_other"
    if "/data/" in key:
        return "data"
    return "other"


def summarize_objects(objects: Iterable[tuple[str, int]]) -> dict:
    """Group (key, size) pairs by file kind; also count data-directory files below the small-file mark."""
    kinds: dict[str, dict[str, int]] = {}
    small = 0
    for key, size in objects:
        kind = classify(key)
        entry = kinds.setdefault(kind, {"files": 0, "bytes": 0})
        entry["files"] += 1
        entry["bytes"] += size
        if kind == "data" and size < SMALL_FILE_BYTES:
            small += 1
    return {"kinds": kinds, "small_data_objects": small}


def health(meta: dict, inventory: dict) -> dict:
    """Table health from the catalog's table metadata and an object listing. No data files are read."""
    md = meta["metadata"]
    snapshots = md.get("snapshots", [])
    current = next((s for s in snapshots if s["snapshot-id"] == md.get("current-snapshot-id")), None)
    summary = current["summary"] if current else {}
    kinds = inventory["kinds"]
    zero = {"files": 0, "bytes": 0}
    data, meta_json = kinds.get("data", zero), kinds.get("metadata_json", zero)
    referenced = int(summary.get("total-data-files", 0)) + int(summary.get("total-delete-files", 0))
    return {
        "snapshots": len(snapshots),
        "data_files": int(summary.get("total-data-files", 0)),
        "delete_files": int(summary.get("total-delete-files", 0)),
        "recorded_rows": int(summary.get("total-records", 0)),
        "equality_delete_records": int(summary.get("total-equality-deletes", 0)),
        "position_delete_records": int(summary.get("total-position-deletes", 0)),
        "data_objects": data["files"],
        "data_mb": round(data["bytes"] / 1e6, 1),
        "avg_data_object_kb": round(data["bytes"] / max(data["files"], 1) / 1e3, 1),
        "small_data_objects": inventory["small_data_objects"],
        "objects_outside_current_snapshot": data["files"] - referenced,
        "metadata_json_files": meta_json["files"],
        "metadata_json_mb": round(meta_json["bytes"] / 1e6, 1),
        "manifest_files": kinds.get("manifest", zero)["files"],
        "manifest_list_files": kinds.get("manifest_list", zero)["files"],
        "metadata_mb": round(sum(kinds.get(k, zero)["bytes"] for k in
                                 ("metadata_json", "manifest", "manifest_list", "metadata_other")) / 1e6, 1),
    }


def format_health(h: dict, title: str) -> str:
    rows = [
        ("snapshots", h["snapshots"]),
        ("data files / delete files", f"{h['data_files']:,} / {h['delete_files']:,}"),
        ("rows in data files (deleted ones included)", f"{h['recorded_rows']:,}"),
        ("delete records, equality / position", f"{h['equality_delete_records']:,} / {h['position_delete_records']:,}"),
        ("objects in data/ (size, average)", f"{h['data_objects']:,} ({h['data_mb']} MB, {h['avg_data_object_kb']} KB)"),
        ("data objects under 16 MB", f"{h['small_data_objects']:,}"),
        ("objects not in the current snapshot", h["objects_outside_current_snapshot"]),
        ("metadata.json files (size)", f"{h['metadata_json_files']:,} ({h['metadata_json_mb']} MB)"),
        ("manifests / manifest lists", f"{h['manifest_files']:,} / {h['manifest_list_files']:,}"),
        ("all metadata", f"{h['metadata_mb']} MB"),
    ]
    width = max(len(label) for label, _ in rows)
    return "\n".join([title] + [f"  {label:<{width}}  {value}" for label, value in rows])


def missing_properties(current: dict[str, str], desired: dict[str, str]) -> dict[str, str]:
    return {k: v for k, v in desired.items() if current.get(k) != v}


def orphan_cutoff(now: datetime, age_hours: float) -> datetime:
    """Files newer than this are never orphan candidates. Refuses ages short enough to hit live commits."""
    if age_hours < MIN_ORPHAN_AGE_HOURS:
        raise ValueError(f"orphan age must be at least {MIN_ORPHAN_AGE_HOURS} h, got {age_hours}: "
                         "a file from an in-flight checkpoint looks like an orphan until its commit lands")
    return now - timedelta(hours=age_hours)


def sql_literal(value) -> str:
    """Render a Python value as a Spark SQL literal for a stored-procedure argument."""
    if isinstance(value, datetime):
        return f"TIMESTAMP '{value.astimezone(timezone.utc):%Y-%m-%d %H:%M:%S.%f}'"
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, (int, float)):
        return str(value)
    if isinstance(value, dict):
        return "map(" + ", ".join(f"{sql_literal(k)}, {sql_literal(v)}" for k, v in value.items()) + ")"
    return "'" + str(value).replace("\\", "\\\\").replace("'", "\\'") + "'"


def call_sql(catalog: str, procedure: str, **args) -> str:
    rendered = ", ".join(f"{name} => {sql_literal(value)}" for name, value in args.items())
    return f"CALL {catalog}.system.{procedure}({rendered})"


def compaction_options(s: Settings) -> dict[str, str]:
    return {
        "target-file-size-bytes": str(s.target_file_mb * 1024 * 1024),
        # rewrite any file group with 2+ files, and any file that has even one delete file attached:
        # that is what folds the equality deletes into the data
        "min-input-files": "2",
        "delete-file-threshold": "1",
        # once the data files they applied to are rewritten, the delete files are dead weight: drop them
        "remove-dangling-deletes": "true",
        # commit finished groups as they complete, so one conflicting group cannot lose the rest
        "partial-progress.enabled": "true",
        "partial-progress.max-commits": "10",
        "max-concurrent-file-group-rewrites": "2",
        "max-file-group-size-bytes": str(1024 * 1024 * 1024),
    }


# ----------------------------------------------------------------------------- catalog and S3 (no Spark)
def fetch_table_metadata(s: Settings) -> dict:
    namespace, name = s.namespace_and_name
    with urllib.request.urlopen(f"{s.rest_uri}/v1/namespaces/{namespace}/tables/{name}", timeout=30) as resp:
        return json.load(resp)


def _s3_pages(s: Settings, location: str):
    import boto3
    from botocore.config import Config

    bucket, _, prefix = location.removeprefix("s3://").partition("/")
    client = boto3.client("s3", endpoint_url=s.s3_endpoint, aws_access_key_id=s.s3_access_key,
                          aws_secret_access_key=s.s3_secret_key, region_name=s.region,
                          config=Config(s3={"addressing_style": "path"}))
    for page in client.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefix.rstrip("/") + "/"):
        for obj in page.get("Contents", []):
            yield bucket, obj


def list_objects(s: Settings, location: str) -> Iterable[tuple[str, int]]:
    """(key, size) of every object under the table location."""
    for _, obj in _s3_pages(s, location):
        yield obj["Key"], obj["Size"]


def list_files_with_times(s: Settings, location: str) -> Iterable[tuple[str, datetime]]:
    """(full s3:// path, last modified) of every object under the table location."""
    for bucket, obj in _s3_pages(s, location):
        yield f"s3://{bucket}/{obj['Key']}", obj["LastModified"]


def table_health(s: Settings) -> dict:
    meta = fetch_table_metadata(s)
    return health(meta, summarize_objects(list_objects(s, meta["metadata"]["location"])))


# ----------------------------------------------------------------------------- Spark
def catalog_conf(s: Settings) -> dict[str, str]:
    c = f"spark.sql.catalog.{s.catalog}"
    return {
        "spark.sql.extensions": "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        c: "org.apache.iceberg.spark.SparkCatalog",
        f"{c}.type": "rest",
        f"{c}.uri": s.rest_uri,
        f"{c}.warehouse": s.warehouse,
        f"{c}.io-impl": "org.apache.iceberg.aws.s3.S3FileIO",
        f"{c}.s3.endpoint": s.s3_endpoint,
        f"{c}.s3.path-style-access": "true",
        f"{c}.s3.access-key-id": s.s3_access_key,
        f"{c}.s3.secret-access-key": s.s3_secret_key,
        f"{c}.client.region": s.region,
    }


def start_spark(conf: dict[str, str]):
    from pyspark.sql import SparkSession

    builder = SparkSession.builder.appName("gip-lake-maintenance")
    for key, value in {**conf, "spark.sql.session.timeZone": "UTC", "spark.sql.shuffle.partitions": "4",
                       "spark.ui.enabled": "false"}.items():
        builder = builder.config(key, value)
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def procedure(spark, s: Settings, name: str, **args) -> list[dict]:
    return [row.asDict() for row in spark.sql(call_sql(s.catalog, name, **args)).collect()]


def ensure_properties(spark, s: Settings, current: dict[str, str]) -> dict:
    todo = missing_properties(current, HEALTHY_PROPERTIES)
    if todo:
        assignments = ", ".join(f"'{k}' = '{v}'" for k, v in todo.items())
        spark.sql(f"ALTER TABLE {s.ident} SET TBLPROPERTIES ({assignments})")
    return {"set": todo}


def compact(spark, s: Settings, where: str | None = None) -> dict:
    args = {"table": s.table, "strategy": "binpack", "options": compaction_options(s)}
    if where:
        args["where"] = where
    result = procedure(spark, s, "rewrite_data_files", **args)[0]
    manifests = procedure(spark, s, "rewrite_manifests", table=s.table)[0]
    return {"data": result, "manifests": manifests}


def expire(spark, s: Settings, now: datetime | None = None) -> dict:
    cutoff = (now or now_utc()) - timedelta(days=s.retain_days)
    result = procedure(spark, s, "expire_snapshots", table=s.table, older_than=cutoff,
                       retain_last=s.retain_last, stream_results=True)[0]
    return {"older_than": cutoff.isoformat(), "retain_last": s.retain_last, **result}


class _CollectOnly:
    """A Java Consumer<String> that records the path instead of deleting it: makes a dry run of the action."""

    def __init__(self):
        self.paths: list[str] = []

    def accept(self, path):
        self.paths.append(str(path))

    class Java:
        implements = ["java.util.function.Consumer"]


def orphans(spark, s: Settings, dry_run: bool, now: datetime | None = None,
            listing: Callable[[str], Iterable[tuple[str, datetime]]] | None = None) -> dict:
    """Delete (or with dry_run, list) files under the table location that no snapshot references.

    Iceberg decides which files are referenced and deletes through the table's own FileIO. What it
    cannot do in 1.9.2 is LIST an s3:// location: the SQL procedure lists through a Hadoop filesystem
    and the image has none for s3://. So the listing is supplied here (compareToFileList): the
    object store's own listing, with each object's last-modified time for the age limit.
    """
    from pyspark.sql.types import StringType, StructField, StructType, TimestampType

    cutoff = orphan_cutoff(now or now_utc(), s.orphan_age_hours)
    jvm = spark._jvm
    table = jvm.org.apache.iceberg.spark.Spark3Util.loadIcebergTable(spark._jsparkSession, s.ident)
    listed = (listing or (lambda location: list_files_with_times(s, location)))(str(table.location()))
    schema = StructType([StructField("file_path", StringType(), False), StructField("last_modified", TimestampType(), False)])
    files = spark.createDataFrame(list(listed), schema)
    action = (jvm.org.apache.iceberg.spark.actions.SparkActions.get(spark._jsparkSession)
              .deleteOrphanFiles(table)
              .olderThan(int(cutoff.timestamp() * 1000))
              .compareToFileList(files._jdf))
    if dry_run:
        action = action.deleteWith(_CollectOnly())
    locations = [str(path) for path in action.execute().orphanFileLocations()]
    by_kind: dict[str, int] = {}
    for location in locations:
        kind = classify(location)
        by_kind[kind] = by_kind.get(kind, 0) + 1
    return {"older_than": cutoff.isoformat(), "dry_run": dry_run, "orphan_files": len(locations),
            "by_kind": by_kind, "examples": locations[:3]}


def fingerprint(spark, s: Settings, before_month: str) -> dict:
    """Order-independent checksum of every row in months before `before_month` (a closed partition set).

    Compaction, snapshot expiry and orphan removal must not change what a query returns, so the
    fingerprint taken before a run must equal the one taken after. `duplicate_keys` counts rows beyond
    one per primary key: non-zero would mean an equality delete was not applied.
    """
    cols = ", ".join(f"`{c}`" for c in FINGERPRINT_COLUMNS)
    row = spark.sql(
        f"SELECT count(*) AS n_rows, count(DISTINCT obs_id, domain, event_month) AS n_keys, "
        f"sum(CAST(xxhash64({cols}) AS DECIMAL(38,0))) AS checksum "
        f"FROM {s.ident} WHERE event_month < '{before_month}'").first()
    return {"rows": row["n_rows"], "duplicate_keys": row["n_rows"] - row["n_keys"],
            "checksum": str(row["checksum"])}


def current_snapshot(meta: dict) -> tuple[int, datetime]:
    """(id, commit time) of the table's current snapshot, from the catalog's table metadata."""
    md = meta["metadata"]
    snap = next(x for x in md["snapshots"] if x["snapshot-id"] == md["current-snapshot-id"])
    return snap["snapshot-id"], datetime.fromtimestamp(snap["timestamp-ms"] / 1000, timezone.utc)


def parse_utc(text: str) -> datetime:
    """An ISO-8601 time as an aware UTC datetime; a time without an offset is taken as UTC."""
    when = datetime.fromisoformat(text.strip().replace("Z", "+00:00"))
    return when.replace(tzinfo=timezone.utc) if when.tzinfo is None else when.astimezone(timezone.utc)


def counts_by_domain(spark, s: Settings, snapshot_id: int, before: datetime | None = None) -> dict[str, int]:
    """Distinct observations (obs_id) per domain at one snapshot. With `before`, only rows ingested before
    it: both stores are filled by streaming jobs, so a count that includes the last minutes compares two
    moving targets. Distinct, because the serving table's key is (obs_id, event_time) and the lake's is
    (obs_id, domain, event_month): a source that changes an observation's event_time leaves two rows in
    one store and one in the other, so raw row counts differ for good."""
    where = f"WHERE ingest_time < {sql_literal(before)} " if before else ""
    rows = spark.sql(f"SELECT domain, count(DISTINCT obs_id) AS n FROM {s.catalog}.{s.table} VERSION AS OF {int(snapshot_id)} "
                     f"{where}GROUP BY domain").collect()
    return {r["domain"]: int(r["n"]) for r in rows}


def compare_snapshots(spark, s: Settings, snapshot_id: int, snapshot_time: datetime, before_month: str,
                      margin_minutes: float = 10.0) -> dict:
    """Is the table now what it was at `snapshot_id`, apart from changes the live writers made since?

    Comparing checksums of the whole table fails on a live lake: the streaming job keeps upserting, and a
    record re-polled from its source replaces its old row (new ingest_time, sometimes a revised value),
    even in months that are closed. So rows are matched by primary key and sorted into:
      unchanged       same row in both
      updated_since   changed AND its current version was ingested after the baseline: a writer did it
      added_since     new key, ingested after the baseline
      corrupted       changed although its current version is NOT newer than the baseline: damage
      lost            key present at the baseline, gone now
      invented        new key whose ingest_time is not newer than the baseline: damage
    `duplicate_keys` (rows beyond one per primary key now) is non-zero if an equality delete was missed.
    Only months before `before_month` are compared. `margin_minutes` covers the lag between a row's
    ingest_time and its commit, so a row ingested just before the baseline but committed just after is
    not mistaken for an invented one.
    """
    cols = ", ".join(f"`{c}`" for c in FINGERPRINT_COLUMNS)
    since = sql_literal(snapshot_time - timedelta(minutes=margin_minutes))
    pick = f"obs_id, domain, event_month, ingest_time AS t, xxhash64({cols}) AS h"
    row = spark.sql(f"""
        WITH a AS (SELECT {pick} FROM {s.ident} VERSION AS OF {int(snapshot_id)} WHERE event_month < '{before_month}'),
             b AS (SELECT {pick} FROM {s.ident} WHERE event_month < '{before_month}')
        SELECT
          count_if(a.h IS NOT NULL AND b.h IS NOT NULL AND a.h = b.h)                         AS unchanged,
          count_if(a.h IS NOT NULL AND b.h IS NOT NULL AND a.h <> b.h AND b.t >  {since})     AS updated_since,
          count_if(a.h IS NULL AND b.t >  {since})                                            AS added_since,
          count_if(a.h IS NOT NULL AND b.h IS NOT NULL AND a.h <> b.h AND b.t <= {since})     AS corrupted,
          count_if(a.h IS NOT NULL AND b.h IS NULL)                                           AS lost,
          count_if(a.h IS NULL AND b.t <= {since})                                            AS invented
        FROM a FULL OUTER JOIN b
          ON a.obs_id = b.obs_id AND a.domain = b.domain AND a.event_month = b.event_month""").first().asDict()
    dup = spark.sql(f"SELECT count(*) - count(DISTINCT obs_id, domain, event_month) FROM {s.ident} "
                    f"WHERE event_month < '{before_month}'").first()[0]
    row["duplicate_keys"] = dup
    row["ok"] = row["corrupted"] == row["lost"] == row["invented"] == dup == 0
    return row


# ----------------------------------------------------------------------------- orchestration
def timed(name: str, fn: Callable[[], dict], results: dict) -> bool:
    started = time.time()
    log(f">> {name}")
    try:
        out = fn()
        results[name] = {"ok": True, "seconds": round(time.time() - started, 1), **out}
        log(f"   {name} done in {results[name]['seconds']} s: {json.dumps(out, default=str)}")
        return True
    except Exception as exc:  # noqa: BLE001 - one failed step must not stop the others
        results[name] = {"ok": False, "seconds": round(time.time() - started, 1), "error": str(exc)[:600]}
        log(f"   {name} FAILED: {str(exc)[:600]}")
        return False


def run_all(spark, s: Settings, dry_run: bool, verify: bool, where: str | None) -> int:
    results: dict[str, dict] = {}
    meta = fetch_table_metadata(s)
    before = health(meta, summarize_objects(list_objects(s, meta["metadata"]["location"])))
    log("\n" + format_health(before, "before"))
    month = now_utc().strftime("%Y-%m")
    baseline = current_snapshot(meta) if verify else None
    if baseline:
        log(f"baseline snapshot {baseline[0]} committed {baseline[1]:%Y-%m-%dT%H:%M:%SZ}; compared again at the end")

    ok = True
    if dry_run:
        ok &= timed("orphans (dry run)", lambda: orphans(spark, s, dry_run=True), results)
    else:
        props = meta["metadata"].get("properties", {})
        ok &= timed("properties", lambda: ensure_properties(spark, s, props), results)
        ok &= timed("compact", lambda: compact(spark, s, where), results)
        ok &= timed("expire", lambda: expire(spark, s), results)
        ok &= timed("orphans", lambda: orphans(spark, s, dry_run=False), results)

    after = table_health(s)
    log("\n" + format_health(after, "after"))
    code = 0 if ok else 1
    if baseline and not dry_run:
        started = time.time()
        verdict = compare_snapshots(spark, s, baseline[0], baseline[1], month)
        verdict["seconds"] = round(time.time() - started, 1)
        results["verify"] = verdict
        log(f"compared with the baseline, months before {month}: {verdict} -> "
            f"{'NO ROW LOST OR DAMAGED' if verdict['ok'] else 'DAMAGE FOUND'}")
        if not verdict["ok"]:
            code = 2
    log("RESULT " + json.dumps({"before": before, "after": after, "steps": results}, default=str))
    return code


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = p.add_subparsers(dest="cmd", required=True)
    sub.add_parser("report", help="table health from the catalog and S3 (no Spark)")
    cn = sub.add_parser("count", help="distinct obs_id per domain at the current snapshot, as one RESULT json line")
    cn.add_argument("--before", help="ISO-8601 time (UTC if no offset): count only rows ingested before it")
    cp = sub.add_parser("compare", help="is the table what it was at a snapshot, apart from live writers' changes?")
    cp.add_argument("--snapshot-id", type=int, required=True)
    cp.add_argument("--before-month", default=None, help="compare months before this (default: the current month)")
    for name in ("compact", "expire", "orphans", "run"):
        sp = sub.add_parser(name)
        sp.add_argument("--retain-days", type=float)
        sp.add_argument("--retain-last", type=int)
        sp.add_argument("--orphan-age-hours", type=float)
        sp.add_argument("--target-file-mb", type=int)
        if name in ("compact", "run"):
            sp.add_argument("--where", help="only compact partitions matching this SQL predicate")
        if name in ("orphans", "run"):
            sp.add_argument("--dry-run", action="store_true", help="list orphans / change nothing")
        if name == "run":
            sp.add_argument("--verify", action="store_true",
                            help="fingerprint closed months before and after; exit 2 if they differ")
    return p


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    s = Settings.from_env()
    overrides = {k: v for k, v in {"retain_days": getattr(args, "retain_days", None),
                                   "retain_last": getattr(args, "retain_last", None),
                                   "orphan_age_hours": getattr(args, "orphan_age_hours", None),
                                   "target_file_mb": getattr(args, "target_file_mb", None)}.items() if v is not None}
    s = replace(s, **overrides)
    if args.cmd == "report":
        print(format_health(table_health(s), f"{s.table}"))
        return 0
    spark = start_spark(catalog_conf(s))
    try:
        if args.cmd == "run":
            return run_all(spark, s, args.dry_run, args.verify, args.where)
        if args.cmd == "count":
            snapshot_id, committed = current_snapshot(fetch_table_metadata(s))
            before = parse_utc(args.before) if args.before else None
            domains = counts_by_domain(spark, s, snapshot_id, before)
            print("RESULT " + json.dumps({"snapshot_id": snapshot_id, "snapshot_committed_at": committed.isoformat(),
                                          "before": before.isoformat() if before else None, "domains": domains,
                                          "total": sum(domains.values())}))
            return 0
        if args.cmd == "compare":
            meta = fetch_table_metadata(s)["metadata"]
            snap = next(x for x in meta["snapshots"] if x["snapshot-id"] == args.snapshot_id)
            when = datetime.fromtimestamp(snap["timestamp-ms"] / 1000, timezone.utc)
            verdict = compare_snapshots(spark, s, args.snapshot_id, when, args.before_month or now_utc().strftime("%Y-%m"))
            print(json.dumps(verdict, default=str))
            return 0 if verdict["ok"] else 2
        results: dict[str, dict] = {}
        steps = {"compact": lambda: compact(spark, s, args.where),
                 "expire": lambda: expire(spark, s),
                 "orphans": lambda: orphans(spark, s, args.dry_run)}
        return 0 if timed(args.cmd, steps[args.cmd], results) else 1
    finally:
        spark.stop()


if __name__ == "__main__":
    sys.exit(main())
