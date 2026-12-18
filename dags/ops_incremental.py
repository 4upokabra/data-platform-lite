"""
### Operational Postgres -> ClickHouse, incremental

Every 15 minutes: zones changed since the last watermark (`updated_at`) go to
`raw.zones` (ReplacingMergeTree, latest version wins). A small overlap window
catches late-committing transactions; reloading a row is harmless.
"""

from typing import Any

import pendulum
import psycopg2
from airflow.decorators import dag, task
from airflow.exceptions import AirflowFailException

from platform_lite import alerts
from platform_lite.clickhouse import apply_ddl, client
from platform_lite.incremental import sync_zones
from platform_lite.metrics import track
from platform_lite.models import CHECKS
from platform_lite.quality import QualityError, load_suite, run_suite
from platform_lite.settings import get_settings

DAG_ID = "ops_incremental"


@dag(
    dag_id=DAG_ID,
    schedule="*/15 * * * *",
    start_date=pendulum.datetime(2024, 1, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    default_args={
        "retries": 3,
        "retry_delay": pendulum.duration(minutes=1),
        "on_failure_callback": alerts.on_failure,
    },
    tags=["ops", "incremental"],
    doc_md=__doc__,
)
def ops_incremental() -> None:
    @task
    def sync(**context: Any) -> int:
        settings = get_settings()
        ch = client(settings)
        apply_ddl(ch)
        with (
            track(
                ch, run_id=context["run_id"], dag_id=DAG_ID, task_id="sync_zones", partition="zones"
            ) as run,
            psycopg2.connect(settings.ops_dsn) as conn,
            conn.cursor() as cursor,
        ):
            run.rows, _ = sync_zones(cursor, ch)
        return run.rows

    @task
    def audit(_: int, **context: Any) -> None:
        ch = client(get_settings())
        try:
            run_suite(ch, load_suite(CHECKS / "zones.yml"), month=None,  # type: ignore[arg-type]
                      run_id=context["run_id"], dag_id=DAG_ID)  # fmt: skip
        except QualityError as exc:
            raise AirflowFailException(str(exc)) from exc

    audit(sync())


ops_incremental()
