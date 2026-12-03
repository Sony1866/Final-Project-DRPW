"""DAG tests: the DAG file imports without errors and has the expected structure."""

from pathlib import Path

import pytest

pytest.importorskip("airflow")

DAG_DIR = Path(__file__).resolve().parents[2] / "dags"


@pytest.fixture(scope="module")
def dag():
    from airflow.models import DagBag

    bag = DagBag(dag_folder=str(DAG_DIR), include_examples=False)
    assert bag.import_errors == {}, bag.import_errors
    return bag.get_dag("online_retail_pipeline")


def test_dag_loaded(dag):
    assert dag is not None
    assert dag.schedule_interval == "0 2 * * *"
    assert dag.catchup is False and dag.max_active_runs == 1


def test_tasks_present(dag):
    assert set(dag.task_ids) == {
        "prepare",
        "ingest_retail",
        "ingest_fx",
        "validate",
        "transform",
        "load_warehouse",
        "warehouse_checks",
        "build_marts",
        "segmentation",
        "eda_report",
        "health_report",
        "end",
    }


def test_dependencies(dag):
    up = lambda t: set(dag.get_task(t).upstream_task_ids)  # noqa: E731
    assert up("ingest_retail") == {"prepare"} and up("ingest_fx") == {"prepare"}
    assert up("validate") == {"ingest_retail", "ingest_fx"}
    chain = [
        "validate",
        "transform",
        "load_warehouse",
        "warehouse_checks",
        "build_marts",
        "segmentation",
        "eda_report",
        "health_report",
        "end",
    ]
    for a, b in zip(chain, chain[1:], strict=False):
        assert up(b) == {a}


def test_no_cycles_and_single_root(dag):
    assert [t.task_id for t in dag.roots] == ["prepare"]
    assert [t.task_id for t in dag.leaves] == ["end"]


def test_retries_and_alerting_configured(dag):
    for task in dag.tasks:
        if task.task_id == "end":
            continue
        assert task.retries == 2
        assert task.retry_exponential_backoff
        assert task.on_failure_callback is not None
