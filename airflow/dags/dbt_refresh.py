"""Keeps the dbt marts current by running `dbt run` every five minutes.

Replaces the `dbt-refresh` timer loop of docker-compose.yml. It runs `dbt run`, not `dbt build`: a
failing data test would otherwise skip the downstream marts and leave them silently stale. Tests stay
a deliberate step (`docker compose run --rm dbt build`, and CI).

The command runs in the idle `dbt-refresh` container (see docker-compose.airflow.yml), which has the
dbt project mounted and the database login in its environment.
"""
from __future__ import annotations

from datetime import timedelta

import pendulum
from airflow.sdk import DAG, task
from gip_exec import run_in_service
from gip_logic import on_failure

with DAG(
    dag_id="dbt_refresh",
    description="dbt run every 5 minutes (the marts the dashboards read)",
    schedule="*/5 * * * *",
    start_date=pendulum.datetime(2026, 12, 1, tz="UTC"),
    catchup=False,          # a missed refresh is not worth catching up: the next one covers it
    max_active_runs=1,      # never two dbt runs on the same tables at once
    dagrun_timeout=timedelta(minutes=4),
    default_args={"retries": 1, "retry_delay": timedelta(seconds=30), "on_failure_callback": on_failure},
    tags=["gip", "dbt"],
    doc_md=__doc__,
) as dag:

    @task(execution_timeout=timedelta(minutes=3, seconds=40))
    def dbt_run() -> None:
        run_in_service("dbt-refresh", ["sh", "/dbt/run.sh"], timeout_s=200)

    dbt_run()
