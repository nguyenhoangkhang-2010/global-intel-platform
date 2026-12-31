"""Compares the serving database with the lake: do both hold the same observations per domain?

Both stores are filled from the same Kafka topic by different jobs, so they should agree. The check
counts distinct obs_id ingested before a cut-off 15 minutes ago (rows from the last minutes are
still in flight), PostgreSQL by SQL and the lake at one pinned Iceberg snapshot, and fails with the
domains that differ. Distinct, not rows: the two stores key a row differently, so a source that
changes an observation's event_time gives PostgreSQL two rows and the lake one (hazard: 202 such). A failure is sent to the alert sink like any other alert.

This is what would have caught the dead lake job of 2026-12-12 within the hour (docs/results.md, Hard
stop of the Docker engine). It does not compare row contents, only counts: use
`scripts/verify-consistency.ps1` or `lake-maintenance compare` for that.
"""
from __future__ import annotations

from datetime import datetime, timedelta, timezone

import pendulum
from airflow.sdk.exceptions import AirflowFailException
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.sdk import DAG, get_current_context, task
from gip_exec import run_in_service
from gip_logic import compare_counts, ingest_cutoff, on_failure, result_line

with DAG(
    dag_id="consistency_check",
    description="PostgreSQL and the lake hold the same rows per domain; hourly at :30",
    schedule="30 * * * *",
    start_date=pendulum.datetime(2026, 12, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=2), "on_failure_callback": on_failure},
    tags=["gip", "quality"],
    doc_md=__doc__,
) as dag:

    @task
    def cutoff() -> str:
        ctx = get_current_context()
        # A manual run has no data interval in Airflow 3: fall back to its logical date, then to now.
        end = ctx.get("data_interval_end") or ctx.get("logical_date") or datetime.now(timezone.utc)
        return ingest_cutoff(end).isoformat()

    @task
    def postgres_counts(before: str) -> dict:
        rows = PostgresHook(postgres_conn_id="gip_postgres").get_records(
            "SELECT domain, count(DISTINCT obs_id) FROM observations WHERE ingest_time < %s GROUP BY domain", parameters=(before,))
        return {domain: int(n) for domain, n in rows}

    @task(execution_timeout=timedelta(minutes=16))
    def lake_counts(before: str) -> dict:
        lines = run_in_service("lake-maintenance", ["bash", "/app/entrypoint.sh", "count", "--before", before],
                               timeout_s=900, lock="spark")
        return result_line(lines)["domains"]

    @task
    def compare(postgres: dict, lake: dict, before: str) -> None:
        problems = compare_counts(postgres, lake)
        if problems:
            # AirflowFailException: a retry would compare the same two numbers.
            raise AirflowFailException(f"observations ingested before {before} differ between the stores:\n"
                                       + "\n".join(problems))
        print(f"agree on {sum(postgres.values()):,} observations ingested before {before} ({len(postgres)} domains)")

    before = cutoff()
    pg, lk = postgres_counts(before), lake_counts(before)
    compare(pg, lk, before)
