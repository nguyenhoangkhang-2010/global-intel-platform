#!/usr/bin/env python3
"""End-to-end demo of the flood use case: follow ONE real river reading through every layer.

    python scripts/demo.py               # on a running stack
    python scripts/demo.py --up          # start the stack first (base compose file)
    python scripts/demo.py --pause       # wait for Enter between the steps (for presenting)
    python scripts/demo.py --redeliver   # also send the same raw reading twice (appends to raw.river_level)
    python scripts/demo.py --skip-lake   # skip the Spark replay (about a minute)

It reads a recent gauge reading from the raw topic, finds it in the canonical stream, in TimescaleDB,
in the flood-risk mart and in the Iceberg lake, then shows what the platform concludes from it. It
invents no data and changes none: the one thing it writes is a scratch topic (demo.replay.*) that it
deletes again, unless --redeliver is given.

Exit code 0 means every step found what it should, so it also serves as a smoke test.
Standard library only; the logic is in pure functions (tests in scripts/tests).
"""
from __future__ import annotations

import argparse
import json
import re
import subprocess
import sys
import time
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
FLINK_URL = "http://localhost:8081"
JOBS = ("gip-normalize", "gip-serve", "gip-lake", "gip-alerts")
RAW_TOPIC, CLEAN_TOPIC = "raw.river_level", "clean.observations"
PARTITIONS = 6
METRICS = ("river_level", "river_level_relative", "river_level_aod")
STATION_REF = re.compile(r"^[A-Za-z0-9_.\-]+$")


class DemoError(RuntimeError):
    """A step did not find what it should."""


# ----------------------------------------------------------------------------- pure helpers
def parse_time(text: str) -> datetime:
    """ISO-8601 -> aware UTC datetime; a time without a zone is UTC, like everything in the platform."""
    value = text.strip().replace(" ", "T")
    if value.endswith("Z"):
        value = value[:-1] + "+00:00"
    when = datetime.fromisoformat(value)
    return (when if when.tzinfo else when.replace(tzinfo=timezone.utc)).astimezone(timezone.utc)


def json_lines(text: str) -> list[dict]:
    """The JSON objects among the lines of a console consumer's output (anything else is noise)."""
    records = []
    for line in text.splitlines():
        if not line.startswith("{"):
            continue
        try:
            records.append(json.loads(line))
        except ValueError:
            continue
    return records


def relative_level(record: dict) -> float | None:
    """Where the reading sits in the gauge's typical range: 0 bottom, 1 top (as gip-normalize computes it)."""
    value, low, high = record.get("value"), record.get("typicalRangeLow"), record.get("typicalRangeHigh")
    if value is None or low is None or high is None or high <= low:
        return None
    return (value - low) / (high - low)


def obs_id(station_ref: str, metric: str, event_time: datetime) -> str:
    return f"uk-ea|ea:{station_ref}|{metric}|{event_time:%Y%m%d%H%M%S}"


def candidates(records: list[dict], mart_stations: set[str], limit: int = 20) -> list[dict]:
    """Readings worth following, best first. Only readings with a relative level, from the last two hours
    of what the topic holds; gauges the flood mart covers come first, then the highest relative level."""
    usable = [r for r in records
              if relative_level(r) is not None and r.get("dateTime")
              and STATION_REF.match(str(r.get("station_ref", "")))]
    if not usable:
        return []
    newest = max(parse_time(r["dateTime"]) for r in usable)
    recent = [r for r in usable if newest - parse_time(r["dateTime"]) <= timedelta(hours=2)]
    recent.sort(key=lambda r: (f"ea:{r['station_ref']}" in mart_stations, relative_level(r),
                               parse_time(r["dateTime"])), reverse=True)
    unique: dict[tuple, dict] = {}
    for r in recent:
        unique.setdefault((r["station_ref"], r["dateTime"]), r)
    return list(unique.values())[:limit]


def sql_list(values: list[str]) -> str:
    return ", ".join("'" + v.replace("'", "''") + "'" for v in values)


def table(rows: list[dict], columns: list[str] | None = None) -> str:
    """Aligned plain-text table; None is '-', floats are shortened, long text is cut."""
    if not rows:
        return "  (none)"
    columns = columns or list(rows[0])

    def cell(value: object) -> str:
        if value is None:
            return "-"
        if isinstance(value, float):
            value = f"{value:.3f}".rstrip("0").rstrip(".")
        text = str(value)
        return text if len(text) <= 60 else text[:57] + "..."

    cells = [[cell(r.get(c)) for c in columns] for r in rows]
    widths = [max(len(c), *(len(row[i]) for row in cells)) for i, c in enumerate(columns)]

    def line(parts: list[str]) -> str:
        return "  " + "  ".join(p.ljust(w) for p, w in zip(parts, widths)).rstrip()

    return "\n".join([line(columns), line(["-" * w for w in widths]), *(line(row) for row in cells)])


# ----------------------------------------------------------------------------- talking to the stack
def compose(*args: str, stdin: str | None = None, timeout: float = 120) -> str:
    done = subprocess.run(["docker", "compose", *args], cwd=ROOT, input=stdin, capture_output=True,
                          encoding="utf-8", errors="replace", timeout=timeout)
    if done.returncode != 0:
        tail = "\n".join((done.stderr or done.stdout).strip().splitlines()[-8:])
        raise DemoError(f"docker compose {' '.join(args[:4])} ... failed ({done.returncode}):\n{tail}")
    return done.stdout


def query(sql: str) -> list[dict]:
    out = compose("exec", "-T", "postgres", "psql", "-U", "gip", "-d", "gip", "-v", "ON_ERROR_STOP=1", "-tAc",
                  f"SELECT coalesce(json_agg(q), '[]') FROM ({sql}) q")
    return json.loads(out)


def kafka(tool: str, *args: str, stdin: str | None = None) -> str:
    return compose("exec", "-T", "kafka", f"/opt/kafka/bin/{tool}", "--bootstrap-server", "localhost:9092",
                   *args, stdin=stdin)


def end_offsets(topic: str) -> dict[int, int]:
    out = kafka("kafka-get-offsets.sh", "--topic", topic)
    return {int(p): int(o) for _, p, o in (line.rsplit(":", 2) for line in out.split())}


def tail_topic(topic: str, per_partition: int) -> list[dict]:
    """The last messages of every partition of a topic (no consumer group is joined or moved)."""

    def read(item: tuple[int, int]) -> list[dict]:
        partition, end = item
        n = min(end, per_partition)
        if n == 0:
            return []
        # Retention or compaction can leave fewer messages than offsets suggest: the timeout ends the read.
        out = compose("exec", "-T", "kafka", "sh", "-c",
                      f"/opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 "
                      f"--topic {topic} --partition {partition} --offset {end - n} --max-messages {n} "
                      f"--timeout-ms 10000 2>/dev/null || true", timeout=180)
        return json_lines(out)

    with ThreadPoolExecutor(max_workers=PARTITIONS) as pool:
        return [r for part in pool.map(read, sorted(end_offsets(topic).items())) for r in part]


def running_jobs() -> list[str]:
    try:
        with urllib.request.urlopen(f"{FLINK_URL}/jobs/overview", timeout=10) as response:
            return [j["name"] for j in json.load(response)["jobs"] if j["state"] == "RUNNING"]
    except OSError:
        return []


# ----------------------------------------------------------------------------- the story
def heading(number: int, title: str, why: str) -> None:
    print(f"\n{'=' * 78}\n {number}. {title}\n    {why}\n{'=' * 78}", flush=True)


def mart_exists() -> bool:
    return query("SELECT to_regclass('analytics.mart_flood_risk') IS NOT NULL AS ok")[0]["ok"]


def ready() -> bool:
    """Everything the story needs: the jobs, a first river reading in the database and the first dbt run."""
    try:
        return (set(JOBS) <= set(running_jobs()) and mart_exists()
                and bool(query("SELECT 1 AS n FROM observations WHERE source = 'uk-ea' "
                               "AND metric = 'river_level_relative' LIMIT 1")))
    except DemoError:
        return False


def start_stack() -> None:
    if set(JOBS) <= set(running_jobs()):
        # `up` would recreate services that another compose file (Airflow) is running differently.
        print("the four Flink jobs are already running: leaving the stack as it is")
        return
    print("starting the stack (the first run builds images and takes a few minutes) ...", flush=True)
    compose("up", "-d", "--build", timeout=1800)
    deadline = time.time() + 600
    while time.time() < deadline:
        if ready():
            return
        time.sleep(10)
    raise DemoError("not ready after 10 minutes (four Flink jobs, a river reading, the flood mart): "
                    "docker compose logs flink-submit ingest dbt-refresh")


def step_platform() -> None:
    heading(1, "The platform is running", "Four streaming jobs, fed by live public APIs.")
    running = running_jobs()
    for job in JOBS:
        print(f"  {job:14} {'RUNNING' if job in running else 'NOT RUNNING'}")
    missing = [j for j in JOBS if j not in running]
    if missing:
        raise DemoError(f"not running: {', '.join(missing)}. Start the stack (--up) or see docs/runbook.md "
                        "before resubmitting on an existing lake.")
    print("\nWhat arrived in the last 24 hours:")
    print(table(query(
        "SELECT source, count(*) AS rows, count(DISTINCT station_id) AS stations, "
        "round(extract(epoch FROM now() - max(ingest_time)) / 60) AS minutes_since_last_fetch "
        "FROM observations WHERE ingest_time > now() - interval '24 hours' "
        "AND event_time > now() - interval '40 days' GROUP BY source ORDER BY source")))


def find_reading() -> dict:
    """A recent raw reading that has reached the serving database."""
    if not mart_exists():
        raise DemoError("the flood mart is not built yet: wait for dbt-refresh, or docker compose run --rm dbt build")
    mart = {r["station_id"] for r in query("SELECT station_id FROM analytics.mart_flood_risk")}
    records = tail_topic(RAW_TOPIC, 400)
    picks = candidates(records, mart)
    if not picks:
        raise DemoError(f"no usable reading in {RAW_TOPIC}: is the 'ingest' service fetching river levels?")
    ids = {obs_id(r["station_ref"], "river_level_relative", parse_time(r["dateTime"])): r for r in picks}
    for _ in range(12):   # a reading that was fetched seconds ago is still on its way
        stored = {r["obs_id"] for r in query(
            f"SELECT obs_id FROM observations WHERE obs_id IN ({sql_list(list(ids))}) "
            "AND event_time > now() - interval '40 days'")}
        for key, record in ids.items():
            if key in stored:
                return record
        time.sleep(5)
    raise DemoError("recent raw readings are not in the serving database: check the gip-normalize and gip-serve jobs")


def step_follow(record: dict) -> datetime:
    ref, when = record["station_ref"], parse_time(record["dateTime"])
    station = f"ea:{ref}"
    heading(2, f"Follow one reading: {record.get('label')} on the {record.get('river')}",
            f"Station {ref}, measured {when:%Y-%m-%d %H:%M} UTC by the UK Environment Agency.")

    print(f"a) As the source sent it, kept forever in {RAW_TOPIC}:")
    print("  " + json.dumps(record))

    ids = [obs_id(ref, m, when) for m in METRICS]
    print(f"\nb) Normalized by gip-normalize into {CLEAN_TOPIC}: one row per metric, canonical names and units,")
    print("   and a level made comparable between rivers (river_level_relative: 0..1 is the typical range).")
    clean = {r["obs_id"]: r for r in tail_topic(CLEAN_TOPIC, 3000) if r.get("obs_id") in ids}
    if clean:
        print(table(list(clean.values()), ["obs_id", "value", "unit"]))
    else:
        print("  (published earlier than the last 3,000 messages per partition that were searched)")

    print("\nc) Served by gip-serve in TimescaleDB + PostGIS, one row per deterministic obs_id:")
    rows = query(
        f"SELECT metric, value, unit, round(lat::numeric, 4) AS lat, round(lon::numeric, 4) AS lon, "
        f"round(extract(epoch FROM processed_at - ingest_time)::numeric, 1) AS seconds_fetch_to_stored "
        f"FROM observations WHERE obs_id IN ({sql_list(ids)}) AND event_time > now() - interval '40 days' "
        f"ORDER BY metric")
    print(table(rows))
    if not rows:
        raise DemoError(f"{station} is missing from the serving database")
    return when


def count_rows(record: dict, when: datetime) -> int:
    ids = [obs_id(record["station_ref"], m, when) for m in METRICS]
    return query(f"SELECT count(*) AS n FROM observations WHERE obs_id IN ({sql_list(ids)}) "
                 "AND event_time > now() - interval '40 days'")[0]["n"]


def step_quality(record: dict, when: datetime, redeliver: bool) -> None:
    heading(3, "Bad data and duplicates", "Rejected records are kept with a reason; a repeat changes nothing.")
    print("Rejected in the last 30 days:")
    print(table(query("SELECT reason, source, count(*) AS rows, max(rejected_at)::text AS last_seen FROM dq_rejects "
                      "WHERE rejected_at > now() - interval '30 days' GROUP BY reason, source "
                      "ORDER BY rows DESC LIMIT 8")))
    before = count_rows(record, when)
    print(f"\nRows stored for the traced reading: {before} (one per metric)")
    if not redeliver:
        print("(--redeliver sends the same raw reading again and counts them a second time.)")
        return
    kafka("kafka-console-producer.sh", "--topic", RAW_TOPIC, "--property", "parse.key=true",
          "--property", "key.separator=\t", stdin=f"{record['station_ref']}\t{json.dumps(record)}\n")
    print("sent the same reading to the raw topic again; waiting 20 s ...", flush=True)
    time.sleep(20)
    after = count_rows(record, when)
    print(f"Rows stored for it now: {after}")
    if after != before:
        raise DemoError(f"redelivery changed the row count: {before} -> {after}")


def step_answer(record: dict) -> None:
    heading(4, "The question the platform answers: where is flooding a risk right now?",
            "dbt joins gauges, rainfall, official warnings and road disruptions with PostGIS.")
    columns = ("station_id, risk_level, risk_score, river_level_relative, rain_24h_mm, warning_level, "
               "roads_disrupted, drivers")
    top = query(f"SELECT {columns} FROM analytics.mart_flood_risk "
                "ORDER BY risk_score DESC, river_level_relative DESC NULLS LAST LIMIT 5")
    if top:
        print("Gauges around London, highest risk first:")
        print(table(top))
        mine = query(f"SELECT {columns} FROM analytics.mart_flood_risk "
                     f"WHERE station_id IN ({sql_list(['ea:' + record['station_ref']])})")
        if mine:
            print("\nThe traced gauge:")
            print(table(mine))
    else:
        print("  The mart is empty: it is rebuilt every 5 minutes from recent readings (dbt-refresh).")

    print("\nAlerts raised by gip-alerts in the last 7 days:")
    print(table(query("SELECT rule_id, severity, count(*) AS alerts, count(DISTINCT station_id) AS stations, "
                      "max(event_time)::text AS latest FROM alerts WHERE event_time > now() - interval '7 days' "
                      "GROUP BY rule_id, severity ORDER BY rule_id, severity")))


def step_lake(record: dict, when: datetime) -> None:
    heading(5, "The long-term copy: replay the reading from the lake",
            "gip-lake wrote it to Apache Iceberg; Spark reads it back into a scratch topic and checks it.")
    topic = f"demo.replay.{int(time.time())}"
    wanted = obs_id(record["station_ref"], "river_level_relative", when)
    stamp = "%Y-%m-%dT%H:%M:%SZ"
    try:
        print(f"replaying {when:%Y-%m-%d %H:%M} flood/river_level_relative into {topic} (about a minute) ...",
              flush=True)
        out = compose("run", "--rm", "--no-deps", "-T", "lake-maintenance", "replay", "--topic", topic,
                      "--from", when.strftime(stamp), "--to", (when + timedelta(seconds=1)).strftime(stamp),
                      "--domain", "flood", "--metric", "river_level_relative", "--retention-days", "1",
                      "--verify", timeout=900)
        result = [line for line in out.splitlines() if line.startswith("RESULT ")]
        if not result:
            raise DemoError("the replay printed no result")
        summary = json.loads(result[-1][len("RESULT "):])
        found = [r for r in tail_topic(topic, 2000) if r.get("obs_id") == wanted]
        count = summary.get("digest", {}).get("count")
        print(f"messages replayed: {count}; read back identical to the lake: {summary.get('verified')}")
        if not found:
            raise DemoError(f"{wanted} is not in the lake yet (gip-lake commits at each checkpoint): run again")
        print("The traced reading, as the lake holds it:")
        print("  " + json.dumps(found[0]))
    finally:
        try:
            kafka("kafka-topics.sh", "--delete", "--if-exists", "--topic", topic)
        except DemoError as e:
            print(f"could not delete the scratch topic {topic}: {e}", file=sys.stderr)


def step_links() -> None:
    heading(6, "Where to look", "The same data, live.")
    for name, url in (("Web page", "http://localhost:3000"), ("Flood dashboard", "http://localhost:3001/d/gip-flood"),
                      ("Platform overview", "http://localhost:3001/d/gip-overview"),
                      ("Flink jobs and checkpoints", FLINK_URL), ("Kafka topics", "http://localhost:8085")):
        print(f"  {name:28} {url}")
    print("\nMore that can be shown: ./scripts/chaos-kill-taskmanager.ps1 (recovery), "
          "docs/results.md (measurements).")


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--up", action="store_true", help="docker compose up -d --build first, then wait for the jobs")
    p.add_argument("--pause", action="store_true", help="wait for Enter between the steps")
    p.add_argument("--redeliver", action="store_true", help="send the traced raw reading to Kafka again")
    p.add_argument("--skip-lake", action="store_true", help="skip the replay from the lake")
    return p


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    sys.stdout.reconfigure(errors="replace")   # river names on a console that is not UTF-8

    def pause() -> None:
        if args.pause:
            input("\n[Enter] ")

    try:
        if args.up:
            start_stack()
        step_platform()
        pause()
        record = find_reading()
        when = step_follow(record)
        pause()
        step_quality(record, when, args.redeliver)
        pause()
        step_answer(record)
        pause()
        if not args.skip_lake:
            step_lake(record, when)
            pause()
        step_links()
    except (DemoError, subprocess.TimeoutExpired) as e:
        print(f"\nDEMO FAILED: {e}", file=sys.stderr)
        return 1
    except KeyboardInterrupt:
        return 130
    return 0


if __name__ == "__main__":
    sys.exit(main())
