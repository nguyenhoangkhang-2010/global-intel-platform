"""Keeps the Iceberg lake healthy: compacts small files and folds the equality deletes, expires old
snapshots and removes orphaned files, then reports the table's health.

Replaces the hourly loop of the `lake-maintenance` container. `gip-lake` commits on every checkpoint
and, in upsert mode, adds an equality-delete file with each data file, so without this the table
collects thousands of tiny files a day and a metadata.json per commit (docs/results.md, Lake
maintenance). Set the `verify` parameter to also fingerprint the closed months before and after and
fail if anything but a live writer's update changed them (slower).

Runs in the idle `lake-maintenance` container (see docker-compose.airflow.yml).
"""
from __future__ import annotations

from datetime import timedelta

import pendulum
from airflow.sdk import DAG, Param, get_current_context, task
from gip_exec import run_in_service
from gip_logic import on_failure

ENTRYPOINT = ["bash", "/app/entrypoint.sh"]

with DAG(
    dag_id="lake_maintenance",
    description="compact, expire snapshots, remove orphans; hourly",
    schedule="@hourly",
    start_date=pendulum.datetime(2026, 12, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,      # two Spark runs on one table would fight over its files
    params={"verify": Param(False, type="boolean", description="fingerprint closed months before and after")},
    default_args={"retries": 1, "retry_delay": timedelta(minutes=2), "on_failure_callback": on_failure},
    tags=["gip", "lake"],
    doc_md=__doc__,
) as dag:

    @task(execution_timeout=timedelta(minutes=41))
    def maintain() -> None:
        verify = bool(get_current_context()["params"].get("verify"))
        run_in_service("lake-maintenance", [*ENTRYPOINT, "run", *(["--verify"] if verify else [])],
                       timeout_s=2400, lock="spark")

    @task(execution_timeout=timedelta(minutes=5))
    def health() -> None:
        run_in_service("lake-maintenance", [*ENTRYPOINT, "report"], timeout_s=240)

    maintain() >> health()
