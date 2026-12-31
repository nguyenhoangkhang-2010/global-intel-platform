"""Loads real history from the public APIs into the raw Kafka topics: `ingest backfill`, on demand.

Trigger it by hand (it has no schedule) and fill in the window. The dates are required on purpose:
a backfill calls an API for every city and day, and one started with the wrong dates can only be
waited out. It is idempotent (deterministic obs_id, upserting sinks), so running a window twice
changes nothing but the time it takes.

Source names are those of `python -m gip_ingest backfill --help`: weather, air, flood, quake,
river_level, usgs_water, tide_level, eonet, gdacs. Some APIs keep only about 30 days (river_level,
usgs_water, tide_level). Runs in the live `ingest` container, so its CPU shows in the stack's metrics.
The hourly `consistency_check` compares the stores once the new rows have settled.
"""
from __future__ import annotations

from datetime import timedelta

import pendulum
from airflow.sdk import DAG, Param, get_current_context, task
from gip_exec import run_in_service
from gip_logic import MAX_CITIES, backfill_command, on_failure

SIX_HOURS = 6 * 3600

with DAG(
    dag_id="backfill",
    description="ingest backfill for a window you choose (manual)",
    schedule=None,
    start_date=pendulum.datetime(2026, 12, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,      # one backfill at a time: they share the APIs' rate limits
    params={
        "sources": Param("weather,air", type="string", pattern=r"^[a-z][a-z_]*(,[a-z][a-z_]*)*$",
                         description="comma-separated: weather,air,flood,quake,..."),
        "start": Param(type="string", format="date", description="first day, YYYY-MM-DD (required)"),
        "end": Param(type="string", format="date", description="last day, YYYY-MM-DD (required)"),
        "cities": Param(30, type="integer", minimum=1, maximum=MAX_CITIES, description="the first N cities"),
    },
    default_args={"retries": 0, "on_failure_callback": on_failure},   # a rerun is a decision, not a reflex
    tags=["gip", "ingest", "manual"],
    doc_md=__doc__,
) as dag:

    @task(execution_timeout=timedelta(seconds=SIX_HOURS + 120))
    def backfill() -> None:
        p = get_current_context()["params"]
        cmd = backfill_command(p["sources"], p["start"], p["end"], p["cities"])
        run_in_service("ingest", cmd, timeout_s=SIX_HOURS)

    backfill()
