"""The decisions in the GIP DAGs, with no Airflow and no Docker in them, so they are tested without either.

What lives here: checking a backfill request before it touches an API, choosing the cut-off two
stores are compared at, comparing their counts, and telling the project's alert sink that a task
failed. The DAG files only wire these to Airflow and to docker exec (gip_exec.py).
"""
from __future__ import annotations

import json
import os
import re
import urllib.request
from datetime import date, datetime, timedelta, timezone

# Both stores are filled by streaming jobs, so rows from the last minutes are in flight. A count that
# includes them compares two moving targets; one that stops this long ago compares settled data.
LAG_MINUTES = 15
ALERT_SINK_URL = os.environ.get("ALERT_SINK_URL", "http://alert-sink:8088")
SOURCES = re.compile(r"^[a-z][a-z_]*(,[a-z][a-z_]*)*$")
MAX_CITIES = 60
MAX_DAYS = 400


def backfill_command(sources: str, start: str, end: str, cities: int) -> list[str]:
    """The `ingest backfill` command line, after refusing what would be a costly mistake.

    The dates are required (no default window): a backfill hits public APIs for every city and day, and
    one started with the wrong dates cannot be taken back, only waited out.
    """
    if not SOURCES.match(sources or ""):
        raise ValueError(f"sources must be comma-separated names like 'weather,air', got {sources!r}")
    try:
        first, last = date.fromisoformat(start), date.fromisoformat(end)
    except (TypeError, ValueError) as e:
        raise ValueError(f"start and end must be YYYY-MM-DD, got {start!r} and {end!r}") from e
    if first > last:
        raise ValueError(f"start {start} is after end {end}")
    if (last - first).days + 1 > MAX_DAYS:
        raise ValueError(f"{(last - first).days + 1} days is more than {MAX_DAYS}; split it into several runs")
    if not isinstance(cities, int) or isinstance(cities, bool) or not 1 <= cities <= MAX_CITIES:
        raise ValueError(f"cities must be a whole number from 1 to {MAX_CITIES}, got {cities!r}")
    return ["python", "-m", "gip_ingest", "backfill", "--sources", sources, "--start", start, "--end", end,
            "--cities", str(cities)]


def ingest_cutoff(data_interval_end: datetime, lag_minutes: float = LAG_MINUTES) -> datetime:
    """The instant both stores are counted up to: rows ingested before it, as UTC."""
    if data_interval_end.tzinfo is None:
        data_interval_end = data_interval_end.replace(tzinfo=timezone.utc)
    return data_interval_end.astimezone(timezone.utc) - timedelta(minutes=lag_minutes)


def result_line(lines: list[str], prefix: str = "RESULT ") -> dict:
    """The JSON a maintenance command prints as its last 'RESULT {...}' line, among Spark's log noise."""
    for line in reversed(lines):
        if line.startswith(prefix):
            return json.loads(line[len(prefix):])
    raise ValueError(f"no line starting with {prefix!r} in {len(lines)} lines of output")


def compare_counts(postgres: dict, lake: dict) -> list[str]:
    """One problem per domain whose row counts differ. Empty means the stores agree."""
    problems = []
    for domain in sorted(set(postgres) | set(lake)):
        a, b = int(postgres.get(domain, 0)), int(lake.get(domain, 0))
        if a != b:
            who = "postgres has more" if a > b else "lake has more"
            problems.append(f"{domain}: postgres={a:,} lake={b:,} ({a - b:+,}, {who})")
    return problems


def alert_payload(dag_id: str, task_id: str, run_id: str, message: str, severity: str = "critical") -> dict:
    """A Grafana-style webhook body, the shape the project's alert sink (and a real receiver) takes."""
    now = datetime.now(timezone.utc).isoformat(timespec="seconds")
    return {"receiver": "airflow", "status": "firing", "alerts": [{
        "status": "firing", "startsAt": now,
        "labels": {"alertname": f"airflow_{dag_id}_failed", "severity": severity, "dag_id": dag_id,
                   "task_id": task_id, "run_id": run_id},
        "annotations": {"summary": f"{dag_id}.{task_id} failed", "description": message[:600]}}]}


def notify(payload: dict, url: str | None = None, timeout: float = 10) -> bool:
    """POST an alert. Never raises: an unreachable sink must not hide the failure being reported."""
    try:
        req = urllib.request.Request((url or ALERT_SINK_URL).rstrip("/") + "/alerts", data=json.dumps(payload).encode(),
                                     headers={"Content-Type": "application/json"}, method="POST")
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return 200 <= resp.status < 300
    except Exception:  # noqa: BLE001 - see docstring
        return False


def on_failure(context: dict) -> None:
    """Airflow's on_failure_callback: tell the alert sink which task of which run failed, and why."""
    ti = context["task_instance"]
    reason = str(context.get("exception") or "no exception text")
    notify(alert_payload(ti.dag_id, ti.task_id, ti.run_id, reason))
