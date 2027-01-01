"""Lineage read from the project's own files, and the events made of it. No services needed."""
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
import gip_lineage as g  # noqa: E402

JOBS = {j.name: j for j in g.read_jobs()}


def names(datasets):
    return {name for _, name in datasets}


# ------------------------------------------------------------------ the real project
def test_normalize_reads_every_raw_topic_and_writes_the_clean_one():
    assert JOBS["gip-normalize"].inputs == {g.topic(t) for t in g.SOURCES}
    assert names(JOBS["gip-normalize"].outputs) == {"clean.observations", "gip.public.dq_rejects"}


def test_the_other_flink_jobs():
    assert all(names(JOBS[j].inputs) == {"clean.observations"} for j in ("gip-serve", "gip-lake", "gip-alerts"))
    assert names(JOBS["gip-serve"].outputs) == {"gip.public.observations", "gip.public.obs_1h", "gip.public.anomalies"}
    assert JOBS["gip-lake"].outputs == {("s3://lakehouse", "warehouse/gip/observations")}
    assert names(JOBS["gip-alerts"].outputs) == {"alerts", "gip.public.alerts"}


def test_the_connectors_match_the_topics_of_the_contracts():
    contracts = {p.stem for p in (g.ROOT / "schemas").glob("raw.*.json")}
    assert set(g.SOURCES) == contracts


def test_the_city_table_reaches_the_connectors_that_poll_by_city():
    changes = g.topic("cdc.public.monitored_cities")
    assert JOBS["debezium.monitored_cities"].outputs == {changes}
    assert {n for n, j in JOBS.items() if changes in j.inputs} == {"ingest.weather", "ingest.air_quality", "ingest.flood"}


def test_the_api_is_a_reader_like_a_dashboard():
    assert {"gip.analytics.mart_flood_risk", "gip.public.alerts"} <= names(JOBS["gip-api"].inputs)


def test_nothing_reads_a_table_that_nothing_writes():
    assert g.unproduced(list(JOBS.values()), g.dbt_models()) == {}


def test_a_dashboard_left_behind_by_a_rename_is_noticed():
    models = g.dbt_models() - {g.table("analytics.mart_flood_risk")}
    assert "gip.analytics.mart_flood_risk" in g.unproduced(list(JOBS.values()), models)["grafana.gip-flood"]


# ------------------------------------------------------------------ reading SQL
def test_references_skip_comments_ctes_functions_and_extract():
    sql = """WITH recent AS (SELECT * FROM a), other AS (SELECT 1 FROM recent)
             SELECT extract(epoch FROM now() - t) FROM public.b b -- FROM commented
             JOIN other USING (x) CROSS JOIN LATERAL (SELECT 1 FROM c) n
             CROSS JOIN UNNEST(ARRAY[1]) AS u, generate_series(1, 2)"""
    assert g.references(sql) == {"a", "public.b", "c"}


PIPELINE = """SET 'pipeline.name' = 'p';
CREATE TABLE src (a INT) WITH ('connector' = 'kafka', 'topic' = 't.in');
CREATE TABLE dst (a INT) WITH ('connector' = 'jdbc', 'table-name' = 'public.out');
CREATE TEMPORARY VIEW v1 AS SELECT * FROM src;
CREATE TEMPORARY VIEW v2 AS SELECT * FROM v1;
EXECUTE STATEMENT SET
BEGIN
  INSERT INTO dst SELECT * FROM v2;
END;"""


def test_inputs_are_found_through_nested_views():
    job = g.flink_job(PIPELINE)
    assert (job.name, job.inputs, job.outputs) == ("p", {g.topic("t.in")}, {g.table("out")})


@pytest.mark.parametrize("old,new", [("FROM v2", "FROM nowhere"), ("INTO dst", "INTO nowhere"),
                                     ("'jdbc'", "'mystery'"), ("SET 'pipeline.name' = 'p';", "")])
def test_what_cannot_be_resolved_is_an_error_not_a_gap(old, new):
    with pytest.raises(g.LineageError):
        g.flink_job(PIPELINE.replace(old, new))


# ------------------------------------------------------------------ events
def test_a_definition_has_no_run_and_a_state_change_has_one():
    job = g.Job("j", "JOB", "FLINK", {g.topic("raw.quake")}, {g.topic("x")}, True)
    definition = g.event(job, g.topic_fields(), "2027-01-01T00:00:00Z")
    assert "run" not in definition and definition["schemaURL"].endswith("JobEvent")
    fields = definition["inputs"][0]["facets"]["schema"]["fields"]
    assert {"name": "mag", "type": "number|null"} in fields
    running = g.event(job, {}, "2027-01-01T00:00:00Z", ("START", "id"))
    assert (running["eventType"], running["run"]["runId"]) == ("START", "id")


def flink(jid, state, name="p"):
    return {"jid": jid, "name": name, "state": state, "start-time": 1000}


def test_a_new_flink_job_starts_when_flink_started_it():
    rid = g.run_id("a")
    assert g.state_changes([flink("a", "RUNNING")], {"p"}, {}, {}) == [("p", "START", rid, 1000), ("p", "RUNNING", rid, None)]
    assert g._now(1000) == "1970-01-01T00:00:01.000Z"


def test_only_changes_are_sent_and_a_restart_is_not_an_end():
    sent = {g.run_id("a"): "RUNNING"}
    assert g.state_changes([flink("a", "RUNNING"), flink("b", "RUNNING", "not-ours")], {"p"}, sent, {}) == []
    assert g.state_changes([flink("a", "RESTARTING")], {"p"}, sent, {}) == []
    assert g.state_changes([flink("a", "FAILED")], {"p"}, sent, {}) == [("p", "FAIL", g.run_id("a"), None)]


def test_a_run_the_cluster_forgot_is_closed():
    changes = g.state_changes([flink("new", "RUNNING")], {"p"}, {g.run_id("new"): "RUNNING"},
                              {"p": {g.run_id("old"), g.run_id("new")}})
    assert changes == [("p", "ABORT", g.run_id("old"), None)]


def test_reach_follows_the_graph_both_ways():
    def node(name, before, after):
        return {"id": name, "inEdges": [{"origin": b, "destination": name} for b in before],
                "outEdges": [{"origin": name, "destination": a} for a in after]}
    graph = [node("a", [], ["b"]), node("b", ["a"], ["c", "d"]), node("c", ["b"], []), node("d", ["b"], [])]
    assert g.reach(graph, "a") == [(1, "b"), (2, "c"), (2, "d")]
    assert g.reach(graph, "d", upstream=True) == [(1, "b"), (2, "a")]
