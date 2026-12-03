"""Airflow DAG: Online Retail II end-to-end pipeline.

prepare ─┬─> ingest_retail ─┐
         └─> ingest_fx ─────┴─> validate -> transform -> load_warehouse -> warehouse_checks -> build_marts
                                                  -> segmentation -> eda_report -> health_report

* Scheduled daily (02:00 UTC). Each run only processes months after the watermark,
  so scheduled runs without new data are cheap no-ops for the heavy tasks.
* Manual run: Airflow UI "Trigger DAG w/ config" or
  ``airflow dags trigger online_retail_pipeline --conf '{"until_month": "2010-12"}'``.
* Every task is idempotent (partition overwrite, delete+insert, watermarks advance only
  after a successful load), so retries and re-runs never duplicate data.
"""

from __future__ import annotations

import re
import sys
from datetime import datetime, timedelta
from pathlib import Path

from airflow import DAG
from airflow.models.param import Param
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import PythonOperator

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))


def _run_id(context) -> str:
    return re.sub(r"[^A-Za-z0-9_.-]", "_", context["run_id"])


def _alert_failure(context) -> None:
    from src.common.alerting import send_alert

    ti = context["task_instance"]
    send_alert(
        "ERROR",
        f"Airflow task failed: {ti.dag_id}.{ti.task_id}",
        {
            "run_id": context["run_id"],
            "try_number": ti.try_number,
            "exception": str(context.get("exception"))[:1000],
            "log_url": ti.log_url,
        },
    )


def _alert_retry(context) -> None:
    from src.common.alerting import send_alert

    ti = context["task_instance"]
    send_alert(
        "WARNING",
        f"Airflow task retrying: {ti.dag_id}.{ti.task_id}",
        {"run_id": context["run_id"], "try_number": ti.try_number, "exception": str(context.get("exception"))[:500]},
    )


def _call(step_name: str):
    def _callable(**context):
        from src import pipeline

        params = context["params"]
        run_id = _run_id(context)
        if step_name == "prepare":
            if params.get("full_refresh"):
                pipeline.full_refresh()
                return {"full_refresh": True}
            return {"full_refresh": False}
        if step_name == "ingest_retail":
            return pipeline.step_ingest_retail(
                run_id,
                until_month=params.get("until_month") or None,
                force_download=bool(params.get("force_download")),
            )
        return pipeline.STEPS[step_name](run_id)

    return _callable


default_args = {
    "owner": "data-engineering",
    "retries": 2,
    "retry_delay": timedelta(minutes=1),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=10),
    "execution_timeout": timedelta(minutes=30),
    "on_failure_callback": _alert_failure,
    "on_retry_callback": _alert_retry,
}

with DAG(
    dag_id="online_retail_pipeline",
    description="Online Retail II: ingestion -> validation -> star schema -> RFM segmentation",
    start_date=datetime(2026, 11, 1),
    schedule="0 2 * * *",
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    tags=["final-project", "retail", "duckdb"],
    params={
        "until_month": Param("", type="string", description="Ingest months up to YYYY-MM (empty = all)"),
        "full_refresh": Param(False, type="boolean", description="Rebuild every layer from landing"),
        "force_download": Param(False, type="boolean", description="Re-download the source file"),
    },
    doc_md=__doc__,
) as dag:
    prepare = PythonOperator(task_id="prepare", python_callable=_call("prepare"))
    end = EmptyOperator(task_id="end")

    t = {
        name: PythonOperator(task_id=name, python_callable=_call(name))
        for name in (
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
        )
    }
    prepare >> [t["ingest_retail"], t["ingest_fx"]] >> t["validate"]
    (
        t["validate"]
        >> t["transform"]
        >> t["load_warehouse"]
        >> t["warehouse_checks"]
        >> t["build_marts"]
        >> t["segmentation"]
        >> t["eda_report"]
        >> t["health_report"]
        >> end
    )
