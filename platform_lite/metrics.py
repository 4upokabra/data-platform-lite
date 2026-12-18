import time
from collections.abc import Iterator
from contextlib import contextmanager

from clickhouse_connect.driver.client import Client


class TaskRun:
    rows: int = 0


@contextmanager
def track(ch: Client, *, run_id: str, dag_id: str, task_id: str, partition: str) -> Iterator[TaskRun]:
    """Records rows and duration of a task in meta.task_runs (Grafana panels)."""
    run = TaskRun()
    started = time.monotonic()
    yield run
    ch.insert(
        "meta.task_runs",
        [[run_id, dag_id, task_id, partition, run.rows, time.monotonic() - started]],
        column_names=["run_id", "dag_id", "task_id", "partition", "rows", "duration_s"],
    )
