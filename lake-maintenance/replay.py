#!/usr/bin/env python3
"""Replay the Iceberg lake into a Kafka topic, optionally as the lake was at an earlier time.

    entrypoint.sh replay --topic replay.try1 [--from 2026-11-01] [--to 2026-12-01]
        [--domain flood,air_quality] [--metric river_level_relative]
        [--as-of 2026-12-05T00:00:00Z | --snapshot-id N]
        [--speed max | 3600] [--dry-run] [--replay-id ID]

Why replay from the lake rather than from Kafka: Kafka's retention is a policy (here it is infinite,
in most deployments it is days), the lake is the long-term record. Reading it back through Iceberg
gives three things the log cannot:
  * time travel: `--as-of` / `--snapshot-id` replays the table as it was when that snapshot was
    committed, so a model or rule can be evaluated on what the platform knew then, not on what it
    knows now. Snapshots are kept for LAKE_RETAIN_DAYS (7), so that is as far back as it reaches;
  * a consistent read: the whole replay reads ONE snapshot, even though the streaming job keeps
    committing while it runs;
  * pruning: domain and month filters skip partitions instead of scanning the log.

Records come out in event-time order (month by month, sorted inside each month), keyed by
station_id exactly as `clean.observations` is, so a consumer sees each station's readings in order.
`--speed N` paces the output at N seconds of event time per second of wall time (3600 = an hour of
history per second); `max` (default) sends as fast as the broker takes it.

Replays go to their own topic. The live topics are protected: re-sending history into
`clean.observations` would hand it to the running jobs.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import re
import sys
import time
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Callable, Iterable

import maintain

COLUMNS = ("obs_id", "source", "domain", "station_id", "metric", "value", "unit", "event_time", "lat", "lon",
           "ingest_time")
PROTECTED_TOPICS = ("clean.observations", "alerts")
PROTECTED_PREFIXES = ("raw.",)
NAME = re.compile(r"^[A-Za-z0-9_.\-]+$")


# ----------------------------------------------------------------------------- pure helpers
def parse_when(text: str) -> datetime:
    """'2026-12-05', '2026-12-05T10:30', '2026-12-05T10:30:15Z' or '...+07:00' -> aware UTC datetime.
    A time without a zone is read as UTC, like everything in the platform."""
    value = text.strip().replace(" ", "T")
    if value.endswith("Z"):
        value = value[:-1] + "+00:00"
    when = datetime.fromisoformat(value)
    return (when if when.tzinfo else when.replace(tzinfo=timezone.utc)).astimezone(timezone.utc)


def validate_names(values: Iterable[str], what: str) -> list[str]:
    names = [v.strip() for v in values if v.strip()]
    for name in names:
        if not NAME.match(name):
            raise ValueError(f"{what} {name!r} contains characters other than letters, digits, _ . -")
    return names


def check_topic(topic: str, allow_live: bool = False) -> None:
    if not NAME.match(topic):
        raise ValueError(f"topic {topic!r} contains characters other than letters, digits, _ . -")
    if not allow_live and (topic in PROTECTED_TOPICS or topic.startswith(PROTECTED_PREFIXES)):
        raise ValueError(f"{topic!r} is a live topic: replaying history into it would hand that history to the "
                         "running jobs. Use a replay topic such as 'replay.try1' (or --allow-live-topic).")


def window_months(existing: Iterable[str], start: datetime | None, end: datetime | None) -> list[str]:
    """The months of `existing` that can hold events in [start, end), oldest first. `end` is exclusive."""
    first = f"{start:%Y-%m}" if start else ""
    last = f"{end - timedelta(microseconds=1):%Y-%m}" if end else "9999-99"
    return sorted(m for m in set(existing) if first <= m <= last)


def resolve_snapshot(meta: dict, as_of: datetime | None = None, snapshot_id: int | None = None) -> tuple[int, datetime]:
    """Which snapshot to read: an explicit id, the latest committed at or before `as_of`, or the current one."""
    md = meta["metadata"]
    snaps = sorted(md.get("snapshots", []), key=lambda s: s["timestamp-ms"])
    if not snaps:
        raise ValueError("the table has no snapshots")

    def stamp(s):
        return datetime.fromtimestamp(s["timestamp-ms"] / 1000, timezone.utc)

    oldest = f"the oldest retained snapshot is {stamp(snaps[0]):%Y-%m-%d %H:%M:%S}Z (expiry keeps only recent ones)"
    if snapshot_id is not None:
        for s in snaps:
            if s["snapshot-id"] == snapshot_id:
                return snapshot_id, stamp(s)
        raise ValueError(f"snapshot {snapshot_id} is not in the table; {oldest}")
    if as_of is not None:
        eligible = [s for s in snaps if stamp(s) <= as_of]
        if not eligible:
            raise ValueError(f"no snapshot was committed at or before {as_of:%Y-%m-%d %H:%M:%S}Z; {oldest}")
        return eligible[-1]["snapshot-id"], stamp(eligible[-1])
    current = next(s for s in snaps if s["snapshot-id"] == md["current-snapshot-id"])
    return current["snapshot-id"], stamp(current)


def month_query(ident: str, snapshot_id: int, month: str, domains: list[str], metrics: list[str],
                start: datetime | None, end: datetime | None) -> str:
    """One month of the lake at one snapshot, in the order a consumer should see it."""
    where = [f"event_month = '{month}'"]
    if domains:
        where.append("domain IN (" + ", ".join(f"'{d}'" for d in domains) + ")")
    if metrics:
        where.append("metric IN (" + ", ".join(f"'{m}'" for m in metrics) + ")")
    if start:
        where.append(f"event_time >= {maintain.sql_literal(start)}")
    if end:
        where.append(f"event_time < {maintain.sql_literal(end)}")
    return (f"SELECT {', '.join(f'`{c}`' for c in COLUMNS)} FROM {ident} VERSION AS OF {int(snapshot_id)} "
            f"WHERE {' AND '.join(where)} ORDER BY event_time, obs_id")


def iso(value: datetime | None) -> str | None:
    return None if value is None else value.isoformat(timespec="milliseconds")


KEY_FIELDS = ("station_id", "obs_id")


def to_message(row, key_field: str = "station_id") -> tuple[bytes, bytes]:
    """(key, value) in the shape gip-normalize writes to clean.observations. The key is the station by
    default; `obs_id` spreads the records evenly over partitions (a handful of busy stations otherwise
    pile into a few partitions, which is what a scale-out test must not measure by accident)."""
    doc = {"obs_id": row["obs_id"], "source": row["source"], "domain": row["domain"],
           "station_id": row["station_id"], "metric": row["metric"], "value": row["value"], "unit": row["unit"],
           "event_time": iso(row["event_time"]), "lat": row["lat"], "lon": row["lon"],
           "ingest_time": iso(row["ingest_time"])}
    return str(row[key_field]).encode(), json.dumps(doc, separators=(",", ":")).encode()


class Pacer:
    """Holds the output to `speed` seconds of event time per second of wall time (None = no limit)."""

    def __init__(self, speed: float | None, clock: Callable[[], float] = time.monotonic,
                 sleep: Callable[[float], None] = time.sleep):
        if speed is not None and speed <= 0:
            raise ValueError("speed must be positive")
        self.speed, self.clock, self.sleep = speed, clock, sleep
        self._origin: tuple[float, datetime] | None = None

    def wait(self, event_time: datetime) -> float:
        """Sleep until `event_time` is due; returns the seconds slept."""
        if self.speed is None:
            return 0.0
        if self._origin is None:
            self._origin = (self.clock(), event_time)
            return 0.0
        wall0, event0 = self._origin
        due = wall0 + (event_time - event0).total_seconds() / self.speed
        delay = due - self.clock()
        if delay > 0:
            self.sleep(delay)
            return delay
        return 0.0


def parse_speed(text: str) -> float | None:
    return None if text.lower() in ("max", "0") else float(text)


class Digest:
    """Order-independent fingerprint of a set of messages: how many, and the sum of a 64-bit hash of
    each key+value. Two replays of the same snapshot give the same digest whatever the partitioning,
    and the digest of the topic read back equals the digest of what left the lake only if every
    message arrived intact, exactly once."""

    def __init__(self):
        self.count = 0
        self.total = 0

    def add(self, key: bytes, value: bytes) -> None:
        h = hashlib.blake2b(key + b"\x00" + value, digest_size=8).digest()
        self.count += 1
        self.total = (self.total + int.from_bytes(h, "big")) % (1 << 64)

    def as_dict(self) -> dict:
        return {"count": self.count, "checksum": f"{self.total:016x}"}


# ----------------------------------------------------------------------------- sinks
class ListSink:
    """Collects messages in memory: what the tests, and --dry-run with a sample, use instead of Kafka."""

    def __init__(self):
        self.messages: list[tuple[bytes, bytes]] = []

    def send(self, key: bytes, value: bytes) -> None:
        self.messages.append((key, value))

    def flush(self) -> int:
        return 0  # failures


class KafkaSink:
    def __init__(self, bootstrap: str, topic: str, replay_id: str, snapshot_id: int):
        from confluent_kafka import Producer

        self.topic = topic
        self.headers = [("replay-id", replay_id.encode()), ("snapshot-id", str(snapshot_id).encode())]
        self.failures = 0
        self._sent = 0
        # idempotent + acks=all: a retried batch cannot duplicate or reorder; lz4 like the live topics
        self.producer = Producer({"bootstrap.servers": bootstrap, "enable.idempotence": True, "acks": "all",
                                  "compression.type": "lz4", "linger.ms": 50, "batch.size": 262144,
                                  "queue.buffering.max.messages": 500000})

    def _delivered(self, err, _msg) -> None:
        if err is not None:
            self.failures += 1

    def send(self, key: bytes, value: bytes) -> None:
        while True:
            try:
                self.producer.produce(self.topic, key=key, value=value, headers=self.headers,
                                      on_delivery=self._delivered)
                break
            except BufferError:  # local queue full: let the broker catch up
                self.producer.poll(0.2)
        self._sent += 1
        if self._sent % 5000 == 0:
            self.producer.poll(0)

    def flush(self) -> int:
        self.producer.flush()
        return self.failures


def ensure_topic(bootstrap: str, topic: str, partitions: int = 6, retention_days: float = 7.0) -> bool:
    """Create the replay topic if it is missing; returns True if it was created. Retention is finite
    on purpose: a replay topic is scratch space, not a system of record."""
    from confluent_kafka.admin import AdminClient, NewTopic

    admin = AdminClient({"bootstrap.servers": bootstrap})
    if topic in admin.list_topics(timeout=20).topics:
        return False
    config = {"retention.ms": str(int(retention_days * 86400 * 1000)), "compression.type": "lz4"}
    for _, future in admin.create_topics([NewTopic(topic, partitions, 1, config=config)]).items():
        future.result()
    return True


def end_offsets(bootstrap: str, topic: str) -> dict[int, int]:
    """Current end offset of every partition of `topic`."""
    from confluent_kafka import Consumer, KafkaException, TopicPartition

    consumer = Consumer({"bootstrap.servers": bootstrap, "group.id": "gip-replay-offsets", "enable.auto.commit": False})
    try:
        for attempt in range(30):   # a topic created a moment ago has no leaders for a second or two
            try:
                partitions = consumer.list_topics(topic, timeout=20).topics[topic].partitions
                return {p: consumer.get_watermark_offsets(TopicPartition(topic, p), timeout=20)[1] for p in partitions}
            except KafkaException:
                if attempt == 29:
                    raise
                time.sleep(1)
    finally:
        consumer.close()


def digest_topic(bootstrap: str, topic: str, start: dict[int, int], end: dict[int, int],
                 timeout_s: float = 120.0) -> Digest:
    """Read back exactly what a replay wrote: offsets [start, end) of every partition."""
    from confluent_kafka import Consumer, TopicPartition

    consumer = Consumer({"bootstrap.servers": bootstrap, "group.id": f"gip-replay-verify-{time.time_ns()}",
                         "enable.auto.commit": False, "auto.offset.reset": "earliest",
                         "fetch.max.bytes": 52428800, "queued.max.messages.kbytes": 65536})
    digest, remaining = Digest(), {p for p in end if end[p] > start.get(p, 0)}
    try:
        consumer.assign([TopicPartition(topic, p, start.get(p, 0)) for p in remaining])
        deadline = time.time() + timeout_s
        while remaining and time.time() < deadline:
            msg = consumer.poll(1.0)
            if msg is None or msg.error():
                continue
            if msg.offset() < end[msg.partition()]:
                digest.add(msg.key() or b"", msg.value())
            if msg.offset() >= end[msg.partition()] - 1:
                remaining.discard(msg.partition())
                consumer.pause([TopicPartition(topic, msg.partition())])
    finally:
        consumer.close()
    return digest


# ----------------------------------------------------------------------------- the replay
class InconsistentRead(RuntimeError):
    """The lake returned a different number of rows than it counted for the same snapshot."""


@dataclass(frozen=True)
class Plan:
    topic: str
    replay_id: str
    start: datetime | None = None
    end: datetime | None = None
    domains: tuple[str, ...] = ()
    metrics: tuple[str, ...] = ()
    as_of: datetime | None = None
    snapshot_id: int | None = None
    speed: float | None = None
    dry_run: bool = False
    key: str = "station_id"
    count_check: bool = True


def replay(spark, s: maintain.Settings, plan: Plan, sink, meta: dict | None = None,
           progress: Callable[[str], None] = maintain.log) -> dict:
    """Read the lake at one snapshot and send it, month by month, to `sink`. Returns a summary."""
    started = time.time()
    meta = meta or maintain.fetch_table_metadata(s)
    snapshot_id, committed = resolve_snapshot(meta, plan.as_of, plan.snapshot_id)
    existing = [r[0] for r in spark.sql(
        f"SELECT DISTINCT event_month FROM {s.ident} VERSION AS OF {snapshot_id}").collect()]
    months = window_months(existing, plan.start, plan.end)
    progress(f"snapshot {snapshot_id} (committed {committed:%Y-%m-%d %H:%M:%S}Z); {len(months)} month(s) in the window")

    pacer = Pacer(plan.speed)
    rows, per_month, sent = 0, {}, Digest()
    first = last = None
    for month in months:
        query = month_query(s.ident, snapshot_id, month, list(plan.domains), list(plan.metrics), plan.start, plan.end)
        if plan.dry_run:
            n = spark.sql(f"SELECT count(*) FROM ({query})").first()[0]
            per_month[month] = n
            rows += n
            continue
        # Counted first, compared after: a read of one immutable snapshot must return as many rows as it
        # counts. Five times on this lake a read of a pinned snapshot did not (extra rows that the equality
        # deletes should have removed; it did not reproduce in 18 later repeats), and a replay that
        # silently sent them would be wrong without any sign of it.
        expected = spark.sql(f"SELECT count(*) FROM ({query})").first()[0] if plan.count_check else None
        n = 0
        for row in spark.sql(query).toLocalIterator():
            pacer.wait(row["event_time"])
            key, value = to_message(row, plan.key)
            sent.add(key, value)
            sink.send(key, value)
            n += 1
            if first is None:
                first = row["event_time"]
            last = row["event_time"]
        per_month[month] = n
        rows += n
        if expected is not None and n != expected:
            raise InconsistentRead(f"month {month} of snapshot {snapshot_id}: counted {expected:,} rows but read "
                                   f"{n:,}. The lake gave inconsistent answers for one snapshot; {n:,} rows were "
                                   f"already sent to {plan.topic}, so delete that topic and replay again.")
        progress(f"  {month}: {n:,} rows sent ({rows:,} so far)")
    failures = 0 if plan.dry_run else sink.flush()
    seconds = round(time.time() - started, 1)
    return {"replay_id": plan.replay_id, "topic": plan.topic, "dry_run": plan.dry_run, "snapshot_id": snapshot_id,
            "snapshot_committed_at": committed.isoformat(), "rows": rows, "delivery_failures": failures,
            "months": per_month, "digest": sent.as_dict(), "first_event_time": iso(first), "last_event_time": iso(last), "seconds": seconds,
            "rows_per_second": round(rows / seconds) if seconds and not plan.dry_run else None,
            "speed": plan.speed or "max", "key": plan.key, "domains": list(plan.domains), "metrics": list(plan.metrics)}


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--topic", required=True, help="Kafka topic to write to (created if missing)")
    p.add_argument("--replay-id", default=None, help="label carried in a message header (default: the topic)")
    p.add_argument("--from", dest="start", help="first event time to replay, inclusive (UTC)")
    p.add_argument("--to", dest="end", help="last event time to replay, EXCLUSIVE (UTC)")
    p.add_argument("--domain", default="", help="comma-separated domains")
    p.add_argument("--metric", default="", help="comma-separated metrics")
    when = p.add_mutually_exclusive_group()
    when.add_argument("--as-of", help="read the table as of this commit time (UTC): time travel")
    when.add_argument("--snapshot-id", type=int, help="read the table at exactly this snapshot")
    p.add_argument("--speed", default="max", help="'max', or N seconds of event time per wall second")
    p.add_argument("--partitions", type=int, default=6)
    p.add_argument("--key", choices=KEY_FIELDS, default="station_id",
                   help="message key: station_id (as clean.observations) or obs_id (even partitions)")
    p.add_argument("--retention-days", type=float, default=7.0)
    p.add_argument("--dry-run", action="store_true", help="count what would be sent; send nothing")
    p.add_argument("--no-count-check", action="store_true",
                   help="skip comparing each month's row count with the rows actually read")
    p.add_argument("--verify", action="store_true",
                   help="read the topic back afterwards and compare count and content digest with the lake")
    p.add_argument("--allow-live-topic", action="store_true", help="permit clean.observations, alerts, raw.*")
    return p


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    import os

    s = maintain.Settings.from_env()
    bootstrap = os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092")
    check_topic(args.topic, args.allow_live_topic)
    plan = Plan(topic=args.topic, replay_id=args.replay_id or args.topic,
                start=parse_when(args.start) if args.start else None, end=parse_when(args.end) if args.end else None,
                domains=tuple(validate_names(args.domain.split(","), "domain")),
                metrics=tuple(validate_names(args.metric.split(","), "metric")),
                as_of=parse_when(args.as_of) if args.as_of else None, snapshot_id=args.snapshot_id,
                speed=parse_speed(args.speed), dry_run=args.dry_run, key=args.key,
                count_check=not args.no_count_check)
    spark = maintain.start_spark(maintain.catalog_conf(s))
    spark.conf.set("spark.sql.shuffle.partitions", "16")  # small sort partitions: each is held in driver memory
    try:
        sink, before = ListSink(), {}
        if not plan.dry_run:
            created = ensure_topic(bootstrap, plan.topic, args.partitions, args.retention_days)
            maintain.log(f"topic {plan.topic} {'created' if created else 'already exists'}")
            snapshot_id, _ = resolve_snapshot(maintain.fetch_table_metadata(s), plan.as_of, plan.snapshot_id)
            sink = KafkaSink(bootstrap, plan.topic, plan.replay_id, snapshot_id)
            before = end_offsets(bootstrap, plan.topic)
        try:
            summary = replay(spark, s, plan, sink)
        except InconsistentRead as e:
            maintain.log(f"REPLAY FAILED: {e}")
            return 1
        if args.verify and not plan.dry_run:
            maintain.log("reading the topic back ...")
            back = digest_topic(bootstrap, plan.topic, before, end_offsets(bootstrap, plan.topic)).as_dict()
            summary["topic_digest"] = back
            summary["verified"] = back == summary["digest"]
            maintain.log(f"topic holds {back['count']:,} messages; lake sent {summary['digest']['count']:,}; "
                         f"{'IDENTICAL' if summary['verified'] else 'MISMATCH'}")
    finally:
        spark.stop()
    print("RESULT " + json.dumps(summary, default=str), flush=True)
    return 1 if summary["delivery_failures"] or summary.get("verified") is False else 0


if __name__ == "__main__":
    sys.exit(main())
