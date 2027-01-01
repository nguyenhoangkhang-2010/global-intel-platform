"""The DAG files load in Airflow and are scheduled as intended. Needs Airflow (run in its image)."""
from pathlib import Path

import pytest

pytest.importorskip("airflow")
from airflow.models import DagBag  # noqa: E402

DAGS = Path(__file__).resolve().parent.parent / "dags"


@pytest.fixture(scope="module")
def bag():
    return DagBag(dag_folder=str(DAGS), bundle_path=DAGS, bundle_name="gip")


def test_every_dag_file_imports(bag):
    assert bag.import_errors == {}


def test_the_expected_dags_exist(bag):
    assert set(bag.dag_ids) == {"dbt_refresh", "lake_maintenance", "backfill", "consistency_check"}


@pytest.mark.parametrize("dag_id,schedule", [
    ("dbt_refresh", "*/5 * * * *"),
    ("lake_maintenance", "@hourly"),
    ("consistency_check", "30 * * * *"),
])
def test_schedules_match_the_loops_they_replace(bag, dag_id, schedule):
    dag = bag.dags[dag_id]
    assert dag.schedule == schedule
    assert dag.catchup is False and dag.max_active_runs == 1


def test_backfill_only_runs_when_triggered_and_requires_its_dates(bag):
    dag = bag.dags["backfill"]
    assert dag.schedule is None and dag.max_active_runs == 1
    assert {"sources", "start", "end", "cities"} == set(dag.params.keys())
    assert dag.default_args["retries"] == 0           # a rerun is a decision, not a reflex


def test_every_dag_reports_failures_to_the_alert_sink(bag):
    from gip_logic import on_failure

    for dag in bag.dags.values():
        assert dag.default_args["on_failure_callback"] is on_failure, dag.dag_id


def test_the_consistency_check_compares_after_both_counts(bag):
    dag = bag.dags["consistency_check"]
    compare = dag.get_task("compare")
    assert {t.task_id for t in compare.upstream_list} == {"cutoff", "postgres_counts", "lake_counts"}
