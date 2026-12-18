"""
### NYC taxi trips: monthly file -> raw -> staging -> marts

One run = one month (the data interval). Every step is idempotent: a rerun or
a backfill replaces the month instead of adding to it.

1. **extract**: download the TLC Parquet file of the month (reused if present)
2. **load_raw**: drop the month's partition in `raw.trips`, insert the file
3. **build_staging**: clean and deduplicate into `stg.trips`
4. **audit_staging**: data quality checks; a failed check stops the run here
5. **publish_marts**: build each mart in its `__staging` twin, audit it,
   swap the partition in (write - audit - publish)

Backfill any period: `airflow dags backfill -s 2024-01-01 -e 2024-06-01 taxi_trips`
"""

from datetime import date
from pathlib import Path
from typing import Any

import pendulum
from airflow.decorators import dag, task
from airflow.exceptions import AirflowFailException

from platform_lite import alerts
from platform_lite.clickhouse import apply_ddl, client
from platform_lite.extract import download, load_month
from platform_lite.metrics import track
from platform_lite.models import CHECKS, MARTS, build_staging, publish_mart
from platform_lite.quality import QualityError, load_suite, run_suite
from platform_lite.settings import get_settings

DAG_ID = "taxi_trips"


def month_of(context: dict[str, Any]) -> date:
    """The month a run processes.

    Scheduled runs and backfills: the logical date is the start of the data
    interval, i.e. the month. A manual run (and `airflow dags test taxi_trips
    2024-01-01`) gets a data interval that *ends* at its logical date, so the
    logical date is used, not data_interval_start. The `month` param overrides.
    """
    override = context["params"].get("month")
    if override:
        return date.fromisoformat(override).replace(day=1)
    return context["logical_date"].date().replace(day=1)


@dag(
    dag_id=DAG_ID,
    schedule="@monthly",
    start_date=pendulum.datetime(2024, 1, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    default_args={
        "retries": 2,
        "retry_delay": pendulum.duration(minutes=2),
        "on_failure_callback": alerts.on_failure,
    },
    params={"month": None},  # "2024-03-01" to process a specific month in a manual run
    tags=["taxi", "clickhouse"],
    doc_md=__doc__,
)
def taxi_trips() -> None:
    @task
    def extract(**context: Any) -> str:
        settings = get_settings()
        apply_ddl(client(settings))
        return str(download(month_of(context), settings.data_dir / "tlc"))

    @task
    def load_raw(path: str, **context: Any) -> int:
        ch, month = client(get_settings()), month_of(context)
        with track(
            ch, run_id=context["run_id"], dag_id=DAG_ID, task_id="load_raw", partition=str(month)
        ) as run:
            run.rows = load_month(ch, Path(path), month)
        return run.rows

    @task
    def stage(raw_rows: int, **context: Any) -> int:
        ch, month = client(get_settings()), month_of(context)
        with track(
            ch, run_id=context["run_id"], dag_id=DAG_ID, task_id="build_staging", partition=str(month)
        ) as run:
            run.rows = build_staging(ch, month)
        return run.rows

    @task
    def audit_staging(stg_rows: int, **context: Any) -> int:
        ch, month = client(get_settings()), month_of(context)
        try:
            run_suite(ch, load_suite(CHECKS / "stg_trips.yml"), month=month,  # type: ignore[arg-type]
                      run_id=context["run_id"], dag_id=DAG_ID)  # fmt: skip
        except QualityError as exc:
            # No retries: the data will not get better by trying again.
            raise AirflowFailException(str(exc)) from exc
        return stg_rows

    @task
    def publish_marts(_: int, **context: Any) -> dict[str, int]:
        ch, month = client(get_settings()), month_of(context)
        published = {}
        for mart in MARTS:
            with track(
                ch, run_id=context["run_id"], dag_id=DAG_ID, task_id=f"publish_{mart}", partition=str(month)
            ) as run:
                try:
                    run.rows = publish_mart(ch, mart, month, run_id=context["run_id"], dag_id=DAG_ID)
                except QualityError as exc:
                    raise AirflowFailException(str(exc)) from exc
            published[mart] = run.rows
        return published

    publish_marts(audit_staging(stage(load_raw(extract()))))


taxi_trips()
