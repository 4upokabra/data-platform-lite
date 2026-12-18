"""DAG integrity: runs where Airflow is installed (the Docker image in CI)."""

import pytest

airflow = pytest.importorskip("airflow")

from airflow.models import DagBag  # noqa: E402


@pytest.fixture(scope="module")
def dagbag():
    return DagBag(dag_folder="dags", include_examples=False)


def test_no_import_errors(dagbag):
    assert dagbag.import_errors == {}


def test_taxi_trips_order(dagbag):
    dag = dagbag.dags["taxi_trips"]  # get_dag() would query the metadata DB
    order = [t.task_id for t in dag.topological_sort()]
    assert order == ["extract", "load_raw", "stage", "audit_staging", "publish_marts"]
    assert not dag.catchup
    assert dag.max_active_runs == 1


def test_ops_incremental(dagbag):
    dag = dagbag.dags["ops_incremental"]
    assert dag.schedule_interval == "*/15 * * * *"
    assert [t.task_id for t in dag.topological_sort()] == ["sync", "audit"]
