"""UrbanFlow monthly pipeline: ingest bronze, gate quality, build dbt marts.

Modern Airflow patterns on show: dynamic task mapping over months for backfills,
a time limit on the build, exponential-backoff retries, and a quality gate that fails
the run before dbt writes the gold layer.
"""
from __future__ import annotations

import os
from datetime import datetime, timedelta

from airflow.decorators import dag, task
from airflow.models.param import Param
from airflow.operators.bash import BashOperator

DEFAULT_ARGS = {
    "owner": "urbanflow",
    "retries": 3,
    "retry_delay": timedelta(minutes=2),
    "retry_exponential_backoff": True,
}


@dag(
    dag_id="urbanflow_pipeline",
    schedule="@monthly",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    default_args=DEFAULT_ARGS,
    tags=["urbanflow", "lakehouse"],
    # Which TLC months to load. Trigger with {"months": ["2024-02"]} to backfill;
    # ingestion replaces a month on re-run, so scheduled runs are idempotent. 2024-01
    # and 2024-02 load together; a month whose TLC columns or types differ from the bronze
    # table needs normalising first, which is not built.
    params={
        "months": Param(
            os.getenv("TLC_MONTHS", "2024-01").split(),
            type="array",
            items={"type": "string", "pattern": "^[0-9]{4}-(0[1-9]|1[0-2])$"},
        ),
    },
)
def urbanflow_pipeline():
    @task
    def months_to_load(params: dict | None = None) -> list[str]:
        # Dynamic mapping fans out one ingest task per requested month.
        return list((params or {}).get("months") or [])

    @task
    def ingest_trips(month: str) -> str:
        from ingestion.tlc import ingest

        ingest("yellow", [month])
        return month

    @task
    def ingest_weather(month: str) -> str:
        from ingestion.weather import ingest

        ingest(40.7128, -74.0060, [month])
        return month

    @task
    def quality_gate(months: list[str]) -> None:
        # Fails the DAG before dbt runs if a Great Expectations suite fails.
        # Checks only the months this run loaded.
        from quality.run_checks import run_all

        run_all(months)

    months = months_to_load()
    trips = ingest_trips.expand(month=months)
    weather = ingest_weather.expand(month=months)

    gate = quality_gate(months)

    dbt_build = BashOperator(
        task_id="dbt_build",
        # dbt_utils is needed by the tests; fetch it once if the mount lacks it.
        bash_command=(
            "cd /opt/airflow/dbt/urbanflow && "
            "{ [ -d dbt_packages/dbt_utils ] || dbt deps; } && "
            # The fact replaces the months this run loaded, whether new or corrected.
            # The Param pattern above allows only YYYY-MM, so this is safe to put in a shell.
            "dbt build --target local --vars '{{ {\"months\": params.months} | tojson }}'"
        ),
        # a hung build fails (and retries) instead of waiting forever
        execution_timeout=timedelta(hours=2),
    )

    [trips, weather] >> gate >> dbt_build


urbanflow_pipeline()
