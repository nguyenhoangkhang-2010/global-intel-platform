#!/usr/bin/env python3
"""Lineage of the parts of the platform that no OpenLineage integration covers, sent to Marquez.

dbt (`dbt-ol`) and Airflow (its OpenLineage provider) report themselves. This reports the rest, read
from the files that define it, so the graph cannot drift from the code:

    connector -> raw topic                 SOURCES below and schemas/
    Flink jobs, topic or table in and out  flink/sql/*.sql (through every view)
    views and the continuous aggregate     db/init/*.sql
    dashboard <- tables                    grafana/dashboards/*.json
    HTTP API <- tables                     api/gip_api/models.py

The Flink jobs also get real runs: the cluster is polled, and a job that stops shows as stopped.

    gip_lineage.py emit                       # loop: definitions, then job states every 30 s
    gip_lineage.py graph                      # print what the files say (no services needed)
    gip_lineage.py impact raw.river_level     # what depends on it (asks Marquez, so dbt is included)
    gip_lineage.py impact --upstream gip-flood

Job level, not column level: the graph says which datasets a job reads, not which fields.
Standard library only.
"""
from __future__ import annotations

import argparse
import json
import os
import re
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(os.environ.get("GIP_ROOT") or Path(__file__).resolve().parent.parent)
NAMESPACE = "gip"
PRODUCER = "https://github.com/nguyenhoangkhang-2010/global-intel-platform/tree/main/lineage"
SPEC = "https://openlineage.io/spec/2-0-2/OpenLineage.json"
KAFKA = "kafka://kafka:9092"
POSTGRES = "postgres://postgres:5432"     # the names dbt-ol gives the same database
DATABASE = "gip"
POLL_S = 30
REFRESH_S = 6 * 3600                      # repeated, so that Marquez's retention never ages them out

# Where each raw topic comes from: (API host, dataset). The only hand-written part of the graph; a test
# keeps it in step with the connectors' topics.
SOURCES = {
    "raw.weather": ("https://api.open-meteo.com", "weather"),
    "raw.air_quality": ("https://air-quality-api.open-meteo.com", "air-quality"),
    "raw.flood": ("https://flood-api.open-meteo.com", "river-discharge"),
    "raw.quake": ("https://earthquake.usgs.gov", "earthquakes"),
    "raw.traffic": ("https://api.tfl.gov.uk", "road-disruptions"),
    "raw.river_level": ("https://environment.data.gov.uk", "flood-monitoring/readings"),
    "raw.flood_warning": ("https://environment.data.gov.uk", "flood-monitoring/floods"),
    "raw.usgs_water": ("https://waterservices.usgs.gov", "nwis/iv"),
    "raw.tide_level": ("https://api.tidesandcurrents.noaa.gov", "water-level"),
    "raw.gdacs": ("https://www.gdacs.org", "events"),
    "raw.eonet": ("https://eonet.gsfc.nasa.gov", "events"),
}
DLQ = "dlq.raw"
CITY_TABLE, CITY_CHANGES = "monitored_cities", "cdc.public.monitored_cities"   # through Debezium
CITY_TOPICS = ("raw.weather", "raw.air_quality", "raw.flood")

Dataset = tuple[str, str]                 # (namespace, name)


class LineageError(RuntimeError):
    """A definition refers to something that could not be resolved."""


@dataclass
class Job:
    name: str
    kind: str                             # CONNECTOR, JOB, VIEW, DASHBOARD or SERVICE
    integration: str
    inputs: set[Dataset] = field(default_factory=set)
    outputs: set[Dataset] = field(default_factory=set)
    streaming: bool = False


def topic(name: str) -> Dataset:
    return KAFKA, name


def table(name: str) -> Dataset:
    """'alerts', 'public.alerts' or 'analytics.mart_x' -> the PostgreSQL dataset."""
    return POSTGRES, f"{DATABASE}.{name if '.' in name else 'public.' + name}"


# ----------------------------------------------------------------------------- reading SQL
def strip_comments(sql: str) -> str:
    return re.sub(r"--[^\n]*|/\*.*?\*/", "", sql, flags=re.S)


def statements(sql: str) -> list[str]:
    return [s.strip() for s in strip_comments(sql).split(";") if s.strip()]


def references(sql: str) -> set[str]:
    """Names after FROM, JOIN or TABLE, without the CTEs the query defines itself."""
    sql = re.sub(r"\bEXTRACT\s*\(\s*\w+\s+FROM\b", "(", strip_comments(sql), flags=re.I)
    ctes = {m.lower() for m in re.findall(r"(?:\bWITH|,)\s+(?:RECURSIVE\s+)?(\w+)\s+AS\s*\(", sql, flags=re.I)}
    names = {m.replace("`", "") for m in re.findall(r"\b(?:FROM|JOIN|TABLE)\s+([A-Za-z_`][\w.`]*)(?!\s*\()(?![\w.])",
                                                    sql, flags=re.I)}
    return {n for n in names if n.lower() not in ctes | {"lateral", "unnest", "table"}}


def _options(statement: str) -> dict[str, str]:
    return dict(re.findall(r"'([^']+)'\s*=\s*'([^']*)'", statement))


def flink_job(sql: str) -> Job:
    """One SQL file is one job: what its INSERTs write, and what they read once views are followed."""
    name, catalogs, tables, views, inserts = None, {}, {}, {}, []
    for statement in statements(sql):
        statement = re.sub(r"^(EXECUTE\s+STATEMENT\s+SET|BEGIN)\s+", "", statement, flags=re.I)
        statement = re.sub(r"^BEGIN\s+", "", statement, flags=re.I)
        if m := re.match(r"SET\s+'pipeline\.name'\s*=\s*'([^']+)'", statement, flags=re.I):
            name = m[1]
        elif m := re.match(r"CREATE\s+CATALOG\s+(\w+)", statement, flags=re.I):
            catalogs[m[1]] = _options(statement).get("warehouse", "")
        elif m := re.match(r"CREATE\s+(?:TEMPORARY\s+)?TABLE\s+(?:IF\s+NOT\s+EXISTS\s+)?([\w.]+)", statement, flags=re.I):
            tables[m[1]] = _flink_table(m[1], _options(statement), catalogs)
        elif m := re.match(r"CREATE\s+(?:TEMPORARY\s+)?VIEW\s+(\w+)\s+AS\b(.*)", statement, flags=re.I | re.S):
            views[m[1]] = m[2]
        elif m := re.match(r"INSERT\s+INTO\s+([\w.]+)(.*)", statement, flags=re.I | re.S):
            inserts.append((m[1], m[2]))
    if not name or not inserts:
        raise LineageError("not a pipeline: no pipeline.name or no INSERT")

    def resolve(body: str, seen: frozenset[str]) -> set[Dataset]:
        found: set[Dataset] = set()
        for ref in references(body):
            if ref in tables:
                found.add(tables[ref])
            elif ref in views and ref not in seen:
                found |= resolve(views[ref], seen | {ref})
            elif ref not in views:
                raise LineageError(f"{name}: unknown table {ref!r}")
        return found

    job = Job(name, "JOB", "FLINK", streaming=True)
    for target, body in inserts:
        if target not in tables:
            raise LineageError(f"{name}: INSERT INTO unknown table {target!r}")
        job.outputs.add(tables[target])
        job.inputs |= resolve(body, frozenset())
    return job


def _flink_table(name: str, options: dict[str, str], catalogs: dict[str, str]) -> Dataset:
    if options.get("connector") == "kafka":
        return topic(options["topic"])
    if options.get("connector") == "jdbc":
        return table(options["table-name"])
    catalog, _, path = name.partition(".")
    if catalog in catalogs:               # an Iceberg table is named by its location, as the spec asks
        bucket = urllib.parse.urlparse(catalogs[catalog])
        return f"{bucket.scheme}://{bucket.netloc}", f"{bucket.path.strip('/')}/{path.replace('.', '/')}"
    raise LineageError(f"table {name!r}: connector {options.get('connector')!r} is not known here")


def view_jobs(sql: str) -> list[Job]:
    """Views and continuous aggregates of the serving database."""
    jobs = []
    for statement in statements(sql):
        m = re.match(r"CREATE\s+(?:OR\s+REPLACE\s+)?(?:MATERIALIZED\s+)?VIEW\s+(?:IF\s+NOT\s+EXISTS\s+)?([\w.]+)(.*)",
                     statement, flags=re.I | re.S)
        if m:
            jobs.append(Job(f"postgres.{m[1]}", "VIEW", "POSTGRES", {table(r) for r in references(m[2])}, {table(m[1])}))
    return jobs


def _values(node: object, key: str) -> list[str]:
    if isinstance(node, dict):
        return [v for k, v in node.items() if k == key and isinstance(v, str)] + \
               [found for v in node.values() for found in _values(v, key)]
    return [found for v in node for found in _values(v, key)] if isinstance(node, list) else []


def dashboard_job(dashboard: dict) -> Job:
    queries = _values(dashboard, "rawSql") + _values(dashboard.get("templating", {}), "query")
    return Job(f"grafana.{dashboard['uid']}", "DASHBOARD", "GRAFANA",
               {table(r) for q in queries for r in references(q)})


def api_job(models: str) -> Job:
    """The API's models name the relation each of them is read from."""
    relations = re.findall(r'relation: ClassVar\[str\] = "([\w.]+)"', models)
    if not relations:
        raise LineageError("the API's models name no relation")
    return Job("gip-api", "SERVICE", "PYTHON", {table(r) for r in relations})


def connector_jobs() -> list[Job]:
    jobs = [Job(f"ingest.{t.removeprefix('raw.')}", "CONNECTOR", "PYTHON", {source}, {topic(t), topic(DLQ)}, True)
            for t, source in SOURCES.items()]
    for job in jobs:
        if job.outputs & {topic(t) for t in CITY_TOPICS}:
            job.inputs.add(topic(CITY_CHANGES))
    return [*jobs, Job("debezium.monitored_cities", "CONNECTOR", "DEBEZIUM", {table(CITY_TABLE)}, {topic(CITY_CHANGES)}, True)]


def read_jobs(root: Path = ROOT) -> list[Job]:
    def text(pattern: str) -> list[str]:
        found = [p.read_text(encoding="utf-8") for p in sorted(root.glob(pattern))]
        if not found:
            raise LineageError(f"nothing matches {root / pattern}")
        return found

    return (connector_jobs() + [flink_job(s) for s in text("flink/sql/*.sql")]
            + [j for s in text("db/init/*.sql") for j in view_jobs(s)]
            + [dashboard_job(json.loads(s)) for s in text("grafana/dashboards/*.json")]
            + [api_job(s) for s in text("api/gip_api/models.py")])


def dbt_models(root: Path = ROOT) -> set[Dataset]:
    return {table(f"analytics.{p.stem}") for p in root.glob("dbt/models/**/*.sql")}


def unproduced(jobs: list[Job], known: set[Dataset]) -> dict[str, set[str]]:
    """Datasets a job reads that nothing writes: a renamed table, or a dashboard left behind."""
    made = known.union(*(j.outputs for j in jobs))
    return {j.name: {n for _, n in missing} for j in jobs
            if j.kind != "CONNECTOR" and (missing := j.inputs - made)}


# ----------------------------------------------------------------------------- OpenLineage events
def topic_fields(root: Path = ROOT) -> dict[Dataset, list[dict]]:
    """Columns of the topics, from their contracts."""
    out = {}
    for path in sorted(root.glob("schemas/*.json")):
        schema = json.loads(path.read_text(encoding="utf-8"))
        out[topic(path.stem)] = [
            {"name": k, "type": v["type"] if isinstance(v["type"], str) else "|".join(v["type"])}
            for k, v in schema["properties"].items()]
    return out


def _facet(name: str, version: str, **content: object) -> dict:
    return {"_producer": PRODUCER, "_schemaURL": f"https://openlineage.io/spec/facets/{version}/{name}.json", **content}


def _dataset(ds: Dataset, fields: dict[Dataset, list[dict]]) -> dict:
    facets = {"schema": _facet("SchemaDatasetFacet", "1-1-1", fields=fields[ds])} if ds in fields else {}
    return {"namespace": ds[0], "name": ds[1], "facets": facets}


def event(job: Job, fields: dict, now: str, run: tuple[str, str] | None = None) -> dict:
    """A job definition, or with `run` = (event type, run id) a state change of one of its runs."""
    job_type = _facet("JobTypeJobFacet", "2-0-3", processingType="STREAMING" if job.streaming else "BATCH",
                      integration=job.integration, jobType=job.kind)
    body = {"eventTime": now, "producer": PRODUCER,
            "schemaURL": f"{SPEC}#/$defs/{'RunEvent' if run else 'JobEvent'}",
            "job": {"namespace": NAMESPACE, "name": job.name, "facets": {"jobType": job_type}},
            "inputs": [_dataset(d, fields) for d in sorted(job.inputs)],
            "outputs": [_dataset(d, fields) for d in sorted(job.outputs)]}
    if run:
        body |= {"eventType": run[0], "run": {"runId": run[1], "facets": {}}}
    return body


def run_id(flink_jid: str) -> str:
    """The same Flink job always maps to the same run, so a restarted emitter repeats, never duplicates."""
    return str(uuid.uuid5(uuid.NAMESPACE_URL, f"flink:{flink_jid}"))


FLINK_STATES = {"RUNNING": "RUNNING", "FINISHED": "COMPLETE", "FAILED": "FAIL", "CANCELED": "ABORT"}


def state_changes(overview: list[dict], names: set[str], sent: dict[str, str],
                  open_runs: dict[str, set[str]]) -> list[tuple[str, str, str, int | None]]:
    """(job, event type, run id, when in epoch ms or None for now) to send. `sent` is what was sent before, `open_runs` the runs Marquez
    still believes are running: one the cluster no longer knows (it lost its memory in a restart) is
    closed as ABORT."""
    changes, present = [], set()
    for flink in overview:
        if flink["name"] not in names:
            continue
        rid, kind = run_id(flink["jid"]), FLINK_STATES.get(flink["state"])
        present.add(rid)
        if kind and sent.get(rid) != kind:       # RESTARTING and the like are not an end
            if kind == "RUNNING" and rid not in sent:
                changes.append((flink["name"], "START", rid, flink["start-time"]))
            changes.append((flink["name"], kind, rid, None))
    gone = [(job, "ABORT", rid, None) for job, rids in open_runs.items() for rid in sorted(rids - present)]
    return gone + changes


# ----------------------------------------------------------------------------- services
def _http(url: str, body: dict | None = None) -> object:
    request = urllib.request.Request(url, data=None if body is None else json.dumps(body).encode(),
                                     headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(request, timeout=20) as response:
        raw = response.read()
    return json.loads(raw) if raw else None


def marquez_url() -> str:
    return os.environ.get("OPENLINEAGE_URL", "http://localhost:5005").rstrip("/")


def _open_runs(names: set[str]) -> dict[str, set[str]]:
    out = {}
    for name in names:
        try:
            runs = _http(f"{marquez_url()}/api/v1/namespaces/{NAMESPACE}/jobs/{urllib.parse.quote(name)}/runs?limit=20")
        except urllib.error.HTTPError as exc:
            if exc.code == 404:
                continue
            raise
        out[name] = {r["id"] for r in runs["runs"] if r["state"] == "RUNNING"}
    return out


def _now(at_ms: int | None = None) -> str:
    when = datetime.now(timezone.utc) if at_ms is None else datetime.fromtimestamp(at_ms / 1000, timezone.utc)
    return when.isoformat(timespec="milliseconds").replace("+00:00", "Z")


def emit(once: bool = False) -> int:
    jobs, fields = {j.name: j for j in read_jobs()}, topic_fields()
    flink = os.environ.get("FLINK_URL", "http://localhost:8081").rstrip("/")
    flink_names = {n for n, j in jobs.items() if j.integration == "FLINK"}
    sent: dict[str, str] = {}
    defined_at = None
    while True:
        try:
            if defined_at is None or time.monotonic() - defined_at > REFRESH_S:
                for job in jobs.values():
                    _http(f"{marquez_url()}/api/v1/lineage", event(job, fields, _now()))
                defined_at = time.monotonic()
                sent.clear()
                print(f"{_now()} {len(jobs)} job definitions sent", flush=True)
            overview = _http(f"{flink}/jobs/overview")["jobs"]
            for name, kind, rid, at in state_changes(overview, flink_names, sent, _open_runs(flink_names)):
                _http(f"{marquez_url()}/api/v1/lineage", event(jobs[name], fields, _now(at), (kind, rid)))
                sent[rid] = kind
                print(f"{_now()} {name} {kind} {rid}", flush=True)
        except (OSError, ValueError) as exc:      # a service that is down is retried, nothing is marked sent
            print(f"{_now()} retrying in {POLL_S} s: {exc}", file=sys.stderr, flush=True)
            if once:
                return 1
        if once:
            return 0
        time.sleep(POLL_S)


# ----------------------------------------------------------------------------- questions
def reach(graph: list[dict], start: str, upstream: bool = False) -> list[tuple[int, str]]:
    """(distance, node id) of everything that depends on `start`, or that it depends on."""
    step = {n["id"]: [e["origin"] if upstream else e["destination"] for e in n["inEdges" if upstream else "outEdges"]]
            for n in graph}
    seen, frontier, out, distance = {start}, [start], [], 0
    while frontier:
        distance += 1
        frontier = sorted({n for f in frontier for n in step.get(f, [])} - seen)
        seen |= set(frontier)
        out += [(distance, n) for n in frontier]
    return out


def find_node(what: str) -> str:
    """Node id of a job or dataset given by its full name or its last part."""
    hits = []
    for job in _http(f"{marquez_url()}/api/v1/jobs?limit=1000")["jobs"]:
        if what in (job["name"], job["name"].rsplit(".", 1)[-1]):
            hits.append(f"job:{job['namespace']}:{job['name']}")
    for space in _http(f"{marquez_url()}/api/v1/namespaces?limit=1000")["namespaces"]:
        quoted = urllib.parse.quote(space["name"], safe="")
        for ds in _http(f"{marquez_url()}/api/v1/namespaces/{quoted}/datasets?limit=1000")["datasets"]:
            if what == ds["name"] or ds["name"].endswith("." + what):
                hits.append(f"dataset:{ds['namespace']}:{ds['name']}")
    datasets = [h for h in hits if h.startswith("dataset:")]
    if len(datasets) == 1:                # a dbt model shares its name with the table it makes
        return datasets[0]
    if len(hits) != 1:
        raise LineageError(f"{what!r} matches " + (", ".join(hits) if hits else "nothing in Marquez"))
    return hits[0]


def impact(what: str, upstream: bool) -> int:
    node = find_node(what)
    graph = _http(f"{marquez_url()}/api/v1/lineage?depth=50&nodeId={urllib.parse.quote(node, safe='')}")["graph"]
    found = reach(graph, node, upstream)
    print(f"{node} {'depends on' if upstream else 'is used by'}:")
    for kind in ("job", "dataset"):
        names = [(distance, n.split(":", 1)[1]) for distance, n in found if n.startswith(kind + ":")]
        print(f"  {len(names)} {kind}s (steps away)")
        for distance, name in names:
            print(f"    {distance:2}  {name}")
    return 0


def show(jobs: list[Job]) -> int:
    for job in jobs:
        print(f"{job.name}\n    reads   {', '.join(sorted(n for _, n in job.inputs)) or '-'}"
              f"\n    writes  {', '.join(sorted(n for _, n in job.outputs)) or '-'}")
    missing = unproduced(jobs, dbt_models())
    for name, tables in missing.items():
        print(f"PROBLEM {name} reads what nothing writes: {', '.join(sorted(tables))}", file=sys.stderr)
    return 1 if missing else 0


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = p.add_subparsers(dest="cmd", required=True)
    e = sub.add_parser("emit", help="send definitions and job states to Marquez, forever")
    e.add_argument("--once", action="store_true", help="one round, exit 1 if it failed")
    sub.add_parser("graph", help="print the lineage the files define; exit 1 if something is read but never written")
    i = sub.add_parser("impact", help="what depends on a dataset or job")
    i.add_argument("name")
    i.add_argument("--upstream", action="store_true", help="what it depends on instead")
    args = p.parse_args(argv)
    try:
        if args.cmd == "emit":
            return emit(args.once)
        return show(read_jobs()) if args.cmd == "graph" else impact(args.name, args.upstream)
    except (LineageError, OSError) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
